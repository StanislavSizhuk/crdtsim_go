package sim

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/metrics"
	"github.com/StanislavSizhuk/crdtsim_go/repl"
	"github.com/StanislavSizhuk/crdtsim_go/workload"
)

type Topology uint8

const (
	Star Topology = iota + 1
	Gossip
)

type Config struct {
	Topology       Topology
	LatencyBase    int64
	LatencyJitter  int64
	Loss           float64
	Dup            float64
	SyncInterval   int64
	Fanout         int
	SampleInterval int64
	HealMax        int64
	HealClean      bool

	FlapOnlineMean      int64
	FlapOfflineMean     int64
	LongOfflineFraction float64
	LongOfflineStart    int64
	LongOfflineDuration int64
	Partitions          []Partition
}

type Partition struct {
	From, To int64
	Groups   [][]clock.ReplicaID
}

type Result struct {
	Converged bool
	EndMs     int64
	Summary   []metrics.Point
	Series    []metrics.Point
}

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
	nodes   []repl.Replica
	relay   int
	index   map[clock.ReplicaID]int // lookup only, never iterated
	oracle  repl.Oracle
	trace   []workload.Op
	network *rand.Rand
	timers  *rand.Rand
	offline *rand.Rand

	heal    int64
	flapOff []bool
	longOff []bool
	groups  [][]int
	group   []int

	longDevice   []bool
	catchup      bool
	back         int64
	catchupBytes int64

	queue      queue
	opsDone    int
	healMsgs   int64
	healRounds int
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
		// an offline device skips the round but keeps its timer schedule, so offline
		// periods do not shift its later rounds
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
			return nil // the receiver is offline, the message is lost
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

func (s *run) timerPeriod() int64 {
	jitter := 1 + (s.timers.Float64()*0.2 - 0.1)
	return max(int64(float64(s.cfg.SyncInterval)*jitter), 1)
}

func (s *run) converged() bool {
	want := s.oracle.ValueBytes()
	for i, d := range s.nodes {
		if i != s.relay && !bytes.Equal(d.ValueBytes(), want) {
			return false
		}
	}
	return true
}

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
