package sim

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// Topology decides the peers of an anti-entropy round (tech.md §8.4).
type Topology uint8

// Topologies.
const (
	// Star: devices talk only to the relay, and the relay to the devices
	// that are online.
	Star Topology = iota + 1
	// Gossip: every round goes to Fanout random devices that are online and
	// in the same partition group; there is no relay.
	Gossip
)

// Config holds the run parameters. All times are model milliseconds.
type Config struct {
	Topology       Topology
	LatencyBase    int64   // fixed part of the message latency
	LatencyJitter  int64   // mean of the exponential part of the latency
	Loss           float64 // probability that a message is lost
	Dup            float64 // probability that a delivered message arrives twice
	SyncInterval   int64   // period of a replica's anti-entropy timer, ±10% jitter
	Fanout         int     // peers per gossip round
	SampleInterval int64   // period of metric samples and convergence checks
	HealMax        int64   // time after the last op to reach convergence
	HealClean      bool    // the heal phase runs without loss and duplication

	// Short disconnects (tech.md §8.3): every device alternates online and
	// offline periods with these exponential means. FlapOfflineMean 0 turns
	// them off.
	FlapOnlineMean  int64
	FlapOfflineMean int64
	// Long offline: round(LongOfflineFraction × devices) devices are
	// offline during [LongOfflineStart, LongOfflineStart+LongOfflineDuration).
	LongOfflineFraction float64
	LongOfflineStart    int64
	LongOfflineDuration int64
	// Partitions in ascending time order, not overlapping.
	Partitions []Partition
}

// Partition splits the nodes into groups during [From, To): a message
// between nodes of different groups is lost. The nodes listed in no group,
// the relay (ID 0) included unless listed, form one more group.
type Partition struct {
	From, To int64
	Groups   [][]clock.ReplicaID
}

// Result is the outcome of one run.
type Result struct {
	// Converged reports whether every device matched the oracle at a sample
	// after the last op, before the heal timeout.
	Converged bool
	// EndMs is the model time the run stopped at.
	EndMs int64
	// Summary holds the end-of-run metrics, sorted by name.
	Summary []metrics.Point
	// Series holds the samples, in time order.
	Series []metrics.Point
}

// Run executes the trace on the devices and returns the metrics. A star run
// gets its relay in devices, as the replica with ID 0; a gossip run has none
// (tech.md §8.1). The relay is always online, takes no ops and is not
// checked against the oracle. The run has
// two phases (tech.md §8.5): work, until the last op of the trace at t_heal,
// with every configured fault, and heal, from t_heal on, with every device
// online and no partition, which ends at the first sample where every device
// matches the oracle or after HealMax. Run is deterministic in its arguments.
//
// Every message passes the network model of tech.md §8.2: it is lost across
// partition groups, lost with probability Loss, delayed by LatencyBase plus
// an exponential jitter, duplicated with probability Dup, and lost if its
// receiver is offline when it arrives.
func Run(cfg Config, devices []repl.Replica, oracle repl.Oracle, trace []workload.Op, seed uint64) (Result, error) {
	if err := cfg.validate(); err != nil {
		return Result{}, err
	}
	s := &run{
		cfg:     cfg,
		nodes:   devices,
		relay:   -1,
		index:   make(map[clock.ReplicaID]int, len(devices)),
		oracle:  oracle,
		trace:   trace,
		network: Stream(seed, "network"),
		timers:  Stream(seed, "timers"),
		offline: Stream(seed, "offline"),
	}
	for i, d := range devices {
		if _, dup := s.index[d.ID()]; dup {
			return Result{}, fmt.Errorf("sim: duplicate replica ID %d", d.ID())
		}
		s.index[d.ID()] = i
		if d.ID() == 0 {
			s.relay = i
		}
	}
	if err := s.checkTopology(); err != nil {
		return Result{}, err
	}
	for i, op := range trace {
		if _, ok := s.index[op.Replica]; !ok || op.Replica == 0 {
			return Result{}, fmt.Errorf("sim: op %d targets replica %d, which is not a device", op.ID, op.Replica)
		}
		s.queue.push(event{at: op.At, kind: evOp, op: i})
	}
	if len(trace) > 0 {
		s.heal = trace[len(trace)-1].At
	}
	if err := s.scheduleFaults(); err != nil {
		return Result{}, err
	}
	for i := range s.nodes {
		s.queue.push(event{at: s.timers.Int64N(cfg.SyncInterval), kind: evTimer, node: i})
	}
	s.queue.push(event{at: 0, kind: evSample})

	deadline := s.heal + cfg.HealMax
	end := deadline
	converged := false
	for s.queue.len() > 0 {
		ev := s.queue.pop()
		if ev.at > deadline {
			break
		}
		if ev.kind == evSample {
			s.sample(ev.at)
			if s.opsDone == len(trace) && s.converged() {
				converged, end = true, ev.at
				break
			}
			s.queue.push(event{at: ev.at + cfg.SampleInterval, kind: evSample})
			continue
		}
		if err := s.handle(ev); err != nil {
			return Result{}, err
		}
	}
	return Result{Converged: converged, EndMs: end, Summary: s.summary(converged, end), Series: s.series}, nil
}

func (c Config) validate() error {
	switch {
	case c.Topology != Star && c.Topology != Gossip:
		return fmt.Errorf("sim: unknown topology %d", c.Topology)
	case c.SyncInterval <= 0, c.SampleInterval <= 0:
		return errors.New("sim: sync and sample intervals must be positive")
	case c.Fanout < 1:
		return errors.New("sim: fanout must be at least 1")
	case c.LatencyBase < 0, c.LatencyJitter < 0, c.HealMax < 0:
		return errors.New("sim: latency and heal timeout must not be negative")
	case !(c.Loss >= 0 && c.Loss <= 1), !(c.Dup >= 0 && c.Dup <= 1):
		return errors.New("sim: loss and dup must be probabilities in [0, 1]")
	}
	return c.validateFaults()
}

type run struct {
	cfg     Config
	nodes   []repl.Replica          // the devices and, in a star run, the relay
	relay   int                     // index of the relay in nodes; -1 in a gossip run
	index   map[clock.ReplicaID]int // lookup only; never iterated
	oracle  repl.Oracle
	trace   []workload.Op
	network *rand.Rand // peer choice, loss, duplication and latency
	timers  *rand.Rand // timer phase and jitter
	offline *rand.Rand // long-offline choice and flap durations

	heal    int64   // t_heal: the time of the last op, where the heal phase starts
	flapOff []bool  // per node: in a flap-offline period
	longOff []bool  // per node: in its long-offline period
	groups  [][]int // per partition: the group of every node
	group   []int   // groups of the active partition; nil when there is none

	// M3 catch-up: the long-offline devices, the time they are back online
	// and the bytes they exchanged from then on.
	longDevice   []bool // per node: chosen for the long-offline period
	catchup      bool   // some device has a long-offline period
	back         int64  // t_back: the end of that period, or t_heal if earlier
	catchupBytes int64

	queue      queue
	opsDone    int   // ops executed, applied or skipped
	healMsgs   int64 // messages created from t_heal on
	healRounds int   // device rounds run from t_heal on
	applied    int
	skipped    int
	traffic    metrics.Traffic
	series     []metrics.Point
}

func (s *run) handle(ev event) error {
	switch ev.kind {
	case evOp:
		op := s.trace[ev.op]
		s.opsDone++
		effect, err := s.nodes[s.index[op.Replica]].Local(op)
		if errors.Is(err, repl.ErrNoop) {
			s.skipped++
			return nil
		}
		if err != nil {
			return fmt.Errorf("sim: op %d on replica %d: %w", op.ID, op.Replica, err)
		}
		s.applied++
		if err := s.oracle.Absorb(effect); err != nil {
			return fmt.Errorf("sim: op %d: %w", op.ID, err)
		}
	case evTimer:
		// An offline device skips the round but keeps its timer schedule,
		// so offline periods do not shift its later rounds.
		if s.online(ev.node, ev.at) {
			if ev.node != s.relay && ev.at >= s.heal {
				s.healRounds++
			}
			d := s.nodes[ev.node]
			if err := s.send(ev.at, ev.node, d.OnTimer(ev.at, s.peers(ev.node, ev.at))); err != nil {
				return err
			}
		}
		s.queue.push(event{at: ev.at + s.timerPeriod(), kind: evTimer, node: ev.node})
	case evDeliver:
		if !s.online(ev.node, ev.at) {
			return nil // step 6 of §8.2: the receiver is offline, the message is lost
		}
		d := s.nodes[ev.node]
		replies, err := d.Receive(ev.at, ev.from, ev.payload)
		if err != nil {
			return fmt.Errorf("sim: deliver to replica %d: %w", d.ID(), err)
		}
		return s.send(ev.at, ev.node, replies)
	case evConn:
		s.connect(ev)
	case evPartition:
		s.group = nil
		if ev.part >= 0 {
			s.group = s.groups[ev.part]
		}
	}
	return nil
}

// timerPeriod draws the gap to a device's next anti-entropy round, uniform
// in SyncInterval ± 10%: the jitter keeps devices out of lockstep. It draws
// from the timers stream only, so round times do not depend on the network.
func (s *run) timerPeriod() int64 {
	jitter := 1 + (s.timers.Float64()*0.2 - 0.1)
	return max(int64(float64(s.cfg.SyncInterval)*jitter), 1)
}

// converged reports whether every device matches the oracle. The relay is
// not a device: in op mode it holds no value at all (D12).
func (s *run) converged() bool {
	want := s.oracle.ValueBytes()
	for i, d := range s.nodes {
		if i != s.relay && !bytes.Equal(d.ValueBytes(), want) {
			return false
		}
	}
	return true
}

// deviceMeans returns the M1 and M4 metrics of the devices at this moment,
// each the mean over the devices (tech.md §10), sorted by name. The relay
// is not a device.
func (s *run) deviceMeans(now int64) []metrics.Point {
	var overhead, stateOverhead, tombstones, tombstoneBytes, ratio float64
	for i, d := range s.nodes {
		if i == s.relay {
			continue
		}
		st := d.Stats()
		sz := metrics.Sizes{
			State: st.StateBytes, Buffer: st.BufferBytes, Clock: st.ClockBytes, Payload: st.PayloadBytes, Live: st.Live,
			Tombstones: st.Tombstones, TombstoneBytes: st.TombstoneBytes,
		}
		overhead += sz.OverheadPerElem()
		stateOverhead += sz.StateOverheadPerElem()
		tombstones += float64(sz.Tombstones)
		tombstoneBytes += float64(sz.TombstoneBytes)
		ratio += sz.TombstoneRatio()
	}
	n := float64(s.devices())
	return []metrics.Point{
		{Metric: "overhead_per_elem", Value: overhead / n, T: now},
		{Metric: "state_overhead_per_elem", Value: stateOverhead / n, T: now},
		{Metric: "tombstone_bytes", Value: tombstoneBytes / n, T: now},
		{Metric: "tombstone_ratio", Value: ratio / n, T: now},
		{Metric: "tombstones", Value: tombstones / n, T: now},
	}
}

// sample records the series of tech.md §10: M1 overhead_per_elem, the M4
// tombstone metrics and the cumulative M2 traffic.
func (s *run) sample(now int64) {
	for _, p := range s.deviceMeans(now) {
		if p.Metric != "state_overhead_per_elem" {
			s.series = append(s.series, p)
		}
	}
	s.series = append(s.series,
		metrics.Point{Metric: "traffic_bytes", Value: float64(s.traffic.Bytes()), T: now},
		metrics.Point{Metric: "traffic_msgs", Value: float64(s.traffic.Msgs()), T: now},
	)
}

// summary returns the end-of-run metrics sorted by name (tech.md §10): M1
// and M4 at the end; M5 converged and heal_msgs always, convergence_ms and
// convergence_rounds, the device rounds per device from t_heal on, only for
// a run that converged at end; M3 catchup_ms and catchup_bytes only for a
// converged run with a long-offline device.
func (s *run) summary(converged bool, end int64) []metrics.Point {
	ok := 0.0
	if converged {
		ok = 1
	}
	pts := []metrics.Point{
		{Metric: "converged", Value: ok},
		{Metric: "heal_msgs", Value: float64(s.healMsgs)},
		{Metric: "skipped_ops", Value: float64(s.skipped)},
	}
	for _, p := range s.deviceMeans(0) {
		pts = append(pts, metrics.Point{Metric: p.Metric, Value: p.Value})
	}
	if converged {
		pts = append(pts,
			metrics.Point{Metric: "convergence_ms", Value: float64(end - s.heal)},
			metrics.Point{Metric: "convergence_rounds", Value: float64(s.healRounds) / float64(s.devices())})
	}
	if converged && s.catchup {
		pts = append(pts,
			metrics.Point{Metric: "catchup_bytes", Value: float64(s.catchupBytes)},
			metrics.Point{Metric: "catchup_ms", Value: float64(end - s.back)})
	}
	pts = append(pts, s.traffic.Summary(s.applied)...)
	slices.SortFunc(pts, func(a, b metrics.Point) int { return strings.Compare(a.Metric, b.Metric) })
	return pts
}
