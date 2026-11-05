package sim

import (
	"bytes"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// Topology decides the peers of an anti-entropy round (tech.md §8.4).
type Topology uint8

// Topologies.
const (
	// Star: devices talk only to the relay.
	Star Topology = iota + 1
	// Gossip: every round goes to Fanout random devices; there is no relay.
	Gossip
)

// Config holds the run parameters. All times are model milliseconds.
type Config struct {
	Topology       Topology
	LatencyBase    int64 // fixed part of the message latency
	LatencyJitter  int64 // mean of the exponential part of the latency
	SyncInterval   int64 // period of a replica's anti-entropy timer, ±10% jitter
	Fanout         int   // peers per gossip round
	SampleInterval int64 // period of metric samples and convergence checks
	HealMax        int64 // time after the last op to reach convergence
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

// Stream returns the random stream name of a run with the given seed. Each
// source of randomness has its own stream, so changing how one is used does
// not shift the others: new network parameters keep the same trace
// (tech.md §8.1).
func Stream(seed uint64, name string) *rand.Rand {
	h := fnv.New64a()
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], seed)
	h.Write(b[:])
	h.Write([]byte(name))
	s := h.Sum64()
	return rand.New(rand.NewPCG(s, splitmix(s)))
}

// splitmix scrambles the first PCG seed into the second, so streams whose
// hashes differ in few bits still start far apart.
func splitmix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// Run executes the trace on the devices and returns the metrics. The run has
// two phases (tech.md §8.5): work, until the last op of the trace, and heal,
// which ends at the first sample where every device matches the oracle or
// after HealMax. Run is deterministic in its arguments.
//
// The network is fault-free: every message is delivered once after its
// latency.
func Run(cfg Config, devices []repl.Replica, oracle repl.Oracle, trace []workload.Op, seed uint64) (Result, error) {
	if err := cfg.validate(); err != nil {
		return Result{}, err
	}
	if len(devices) == 0 {
		return Result{}, errors.New("sim: no devices")
	}
	s := &run{
		cfg:     cfg,
		devices: devices,
		index:   make(map[clock.ReplicaID]int, len(devices)),
		oracle:  oracle,
		trace:   trace,
		network: Stream(seed, "network"),
		timers:  Stream(seed, "timers"),
	}
	for i, d := range devices {
		if _, dup := s.index[d.ID()]; dup {
			return Result{}, fmt.Errorf("sim: duplicate replica ID %d", d.ID())
		}
		s.index[d.ID()] = i
	}
	for i, op := range trace {
		if _, ok := s.index[op.Replica]; !ok {
			return Result{}, fmt.Errorf("sim: op %d targets unknown replica %d", op.ID, op.Replica)
		}
		s.push(event{at: op.At, kind: evOp, op: i})
	}
	for i := range devices {
		s.push(event{at: s.timers.Int64N(cfg.SyncInterval), kind: evTimer, node: i})
	}
	s.push(event{at: 0, kind: evSample})

	var heal int64
	if len(trace) > 0 {
		heal = trace[len(trace)-1].At
	}
	deadline := heal + cfg.HealMax
	end := deadline
	converged := false
	for s.queue.Len() > 0 {
		ev := heap.Pop(&s.queue).(event)
		if ev.at > deadline {
			break
		}
		if ev.kind == evSample {
			s.sample(ev.at)
			if s.opsDone == len(trace) && s.converged() {
				converged, end = true, ev.at
				break
			}
			s.push(event{at: ev.at + cfg.SampleInterval, kind: evSample})
			continue
		}
		if err := s.handle(ev); err != nil {
			return Result{}, err
		}
	}
	return Result{Converged: converged, EndMs: end, Summary: s.summary(), Series: s.series}, nil
}

func (c Config) validate() error {
	switch {
	case c.Topology == Star:
		return errors.New("sim: star topology is not supported yet")
	case c.Topology != Gossip:
		return fmt.Errorf("sim: unknown topology %d", c.Topology)
	case c.SyncInterval <= 0, c.SampleInterval <= 0:
		return errors.New("sim: sync and sample intervals must be positive")
	case c.Fanout < 1:
		return errors.New("sim: fanout must be at least 1")
	case c.LatencyBase < 0, c.LatencyJitter < 0, c.HealMax < 0:
		return errors.New("sim: latency and heal timeout must not be negative")
	}
	return nil
}

type eventKind uint8

const (
	evOp eventKind = iota + 1
	evTimer
	evDeliver
	evSample
)

type event struct {
	at      int64
	seq     uint64 // push order: the deterministic tie-break of equal times
	kind    eventKind
	op      int             // evOp: index into the trace
	node    int             // evTimer, evDeliver: index of the target device
	from    clock.ReplicaID // evDeliver
	payload []byte          // evDeliver
}

// queue is a min-heap of events by (at, seq).
type queue []event

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(event)) }
func (q *queue) Pop() any {
	old := *q
	ev := old[len(old)-1]
	*q = old[:len(old)-1]
	return ev
}

type run struct {
	cfg     Config
	devices []repl.Replica
	index   map[clock.ReplicaID]int // lookup only; never iterated
	oracle  repl.Oracle
	trace   []workload.Op
	network *rand.Rand // peer choice and latency
	timers  *rand.Rand // timer phase and jitter

	queue   queue
	seq     uint64
	opsDone int // ops executed, applied or skipped
	applied int
	skipped int
	traffic metrics.Traffic
	series  []metrics.Point
}

func (s *run) push(ev event) {
	ev.seq = s.seq
	s.seq++
	heap.Push(&s.queue, ev)
}

func (s *run) handle(ev event) error {
	switch ev.kind {
	case evOp:
		op := s.trace[ev.op]
		s.opsDone++
		effect, err := s.devices[s.index[op.Replica]].Local(op)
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
		d := s.devices[ev.node]
		if err := s.send(ev.at, d.ID(), d.OnTimer(ev.at, s.peers(ev.node))); err != nil {
			return err
		}
		jitter := 1 + (s.timers.Float64()*0.2 - 0.1)
		next := ev.at + max(int64(float64(s.cfg.SyncInterval)*jitter), 1)
		s.push(event{at: next, kind: evTimer, node: ev.node})
	case evDeliver:
		d := s.devices[ev.node]
		replies, err := d.Receive(ev.at, ev.from, ev.payload)
		if err != nil {
			return fmt.Errorf("sim: deliver to replica %d: %w", d.ID(), err)
		}
		return s.send(ev.at, d.ID(), replies)
	}
	return nil
}

// peers picks Fanout distinct random devices other than node, by a partial
// Fisher-Yates shuffle of the devices in index order.
func (s *run) peers(node int) []clock.ReplicaID {
	cand := make([]clock.ReplicaID, 0, len(s.devices)-1)
	for i, d := range s.devices {
		if i != node {
			cand = append(cand, d.ID())
		}
	}
	k := min(s.cfg.Fanout, len(cand))
	for i := range k {
		j := i + s.network.IntN(len(cand)-i)
		cand[i], cand[j] = cand[j], cand[i]
	}
	return cand[:k]
}

// send counts every created message and schedules its delivery after
// LatencyBase plus an exponential jitter, so messages reorder naturally.
func (s *run) send(now int64, from clock.ReplicaID, envs []repl.Envelope) error {
	for _, env := range envs {
		to, ok := s.index[env.To]
		if !ok {
			return fmt.Errorf("sim: replica %d sent to unknown replica %d", from, env.To)
		}
		if len(env.Payload) == 0 {
			return fmt.Errorf("sim: replica %d sent an empty payload", from)
		}
		s.traffic.Add(repl.MsgKind(env.Payload[0]).String(), len(env.Payload))
		latency := s.cfg.LatencyBase + int64(s.network.ExpFloat64()*float64(s.cfg.LatencyJitter))
		s.push(event{at: now + latency, kind: evDeliver, node: to, from: from, payload: env.Payload})
	}
	return nil
}

func (s *run) converged() bool {
	want := s.oracle.ValueBytes()
	for _, d := range s.devices {
		if !bytes.Equal(d.ValueBytes(), want) {
			return false
		}
	}
	return true
}

// overhead returns M1 averaged over the devices.
func (s *run) overhead() (total, state float64) {
	for _, d := range s.devices {
		st := d.Stats()
		sz := metrics.Sizes{State: st.StateBytes, Buffer: st.BufferBytes, Clock: st.ClockBytes, Payload: st.PayloadBytes, Live: st.Live}
		total += sz.OverheadPerElem()
		state += sz.StateOverheadPerElem()
	}
	n := float64(len(s.devices))
	return total / n, state / n
}

func (s *run) sample(now int64) {
	total, _ := s.overhead()
	s.series = append(s.series,
		metrics.Point{Metric: "overhead_per_elem", Value: total, T: now},
		metrics.Point{Metric: "traffic_bytes", Value: float64(s.traffic.Bytes()), T: now},
		metrics.Point{Metric: "traffic_msgs", Value: float64(s.traffic.Msgs()), T: now},
	)
}

func (s *run) summary() []metrics.Point {
	total, state := s.overhead()
	pts := []metrics.Point{
		{Metric: "overhead_per_elem", Value: total},
		{Metric: "skipped_ops", Value: float64(s.skipped)},
		{Metric: "state_overhead_per_elem", Value: state},
	}
	return append(pts, s.traffic.Summary(s.applied)...)
}
