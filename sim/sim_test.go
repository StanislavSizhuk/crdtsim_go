package sim_test

import (
	"bytes"
	"math"
	"reflect"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/sim"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

var baseCfg = sim.Config{
	Topology:       sim.Gossip,
	LatencyBase:    50,
	LatencyJitter:  100,
	SyncInterval:   10_000,
	Fanout:         2,
	SampleInterval: 5_000,
	HealMax:        600_000,
}

type setup struct {
	kind    crdt.Kind
	devices []repl.Replica
	oracle  repl.Oracle
	trace   []workload.Op
}

// gcounterSetup builds G-Counter devices 1..replicas in state mode and their
// oracle; withRelay adds the relay of a star run.
func gcounterSetup(t interface{ Fatalf(string, ...any) }, replicas, opsPerReplica int, seed uint64) setup {
	return counterSetup(t, crdt.KindGCounter, map[workload.OpKind]float64{workload.OpInc: 1}, replicas, opsPerReplica, seed)
}

// counterSetup builds devices 1..replicas of a counter kind in state mode,
// their oracle and a trace of the op mix.
func counterSetup(t interface{ Fatalf(string, ...any) }, kind crdt.Kind, mix map[workload.OpKind]float64, replicas, opsPerReplica int, seed uint64) setup {
	s := setup{kind: kind}
	for id := 1; id <= replicas; id++ {
		r, err := repl.New(kind, repl.ModeState, clock.ReplicaID(id), repl.Config{})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		s.devices = append(s.devices, r)
	}
	o, err := repl.NewOracle(kind, repl.ModeState, repl.Config{})
	if err != nil {
		t.Fatalf("NewOracle: %v", err)
	}
	s.oracle = o
	s.trace = workload.Generate(workload.Params{
		Kind: kind, Replicas: replicas, OpsPerReplica: opsPerReplica,
		Duration: 120_000, Mix: mix,
	}, sim.Stream(seed, "workload"))
	return s
}

// nodeIDs returns the IDs 0..replicas: the relay and the devices.
func nodeIDs(replicas int) []clock.ReplicaID {
	ids := make([]clock.ReplicaID, replicas+1)
	for i := range ids {
		ids[i] = clock.ReplicaID(i)
	}
	return ids
}

// withRelay returns the devices of s and the relay of a star run.
func (s setup) withRelay(t interface{ Fatalf(string, ...any) }) []repl.Replica {
	r, err := repl.NewRelay(s.kind, repl.ModeState, repl.Config{})
	if err != nil {
		t.Fatalf("NewRelay: %v", err)
	}
	return append([]repl.Replica{r}, s.devices...)
}

func decodeCounter(t interface{ Fatalf(string, ...any) }, b []byte) uint64 {
	r := codec.NewReader(b)
	v := r.Uvarint()
	if err := r.Finish(); err != nil {
		t.Fatalf("counter value %x: %v", b, err)
	}
	return v
}

// counterValue decodes the value of a counter kind: a uvarint for the
// G-Counter, a varint for the PN-Counter (tech.md §5.4).
func counterValue(t interface{ Fatalf(string, ...any) }, kind crdt.Kind, b []byte) int64 {
	if kind == crdt.KindGCounter {
		return int64(decodeCounter(t, b))
	}
	r := codec.NewReader(b)
	v := r.Varint()
	if err := r.Finish(); err != nil {
		t.Fatalf("counter value %x: %v", b, err)
	}
	return v
}

// T20: for the G-Counter and the PN-Counter, the oracle value equals the
// exact sum of all Inc minus all Dec in the trace, and every replica matches
// the oracle when the run ends (D13), also when the network loses,
// duplicates and reorders messages and devices go offline or get
// partitioned: the heal phase lets them catch up, in both topologies.
func TestT20CounterMatchesTraceSum(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		replicas := rapid.IntRange(1, 8).Draw(t, "replicas")
		ops, seed := rapid.IntRange(0, 30).Draw(t, "ops"), rapid.Uint64().Draw(t, "seed")
		s := gcounterSetup(t, replicas, ops, seed)
		if rapid.Bool().Draw(t, "pncounter") {
			s = counterSetup(t, crdt.KindPNCounter, map[workload.OpKind]float64{workload.OpInc: 1, workload.OpDec: 1}, replicas, ops, seed)
		}
		cfg := baseCfg
		cfg.Loss = rapid.Float64Range(0, 0.5).Draw(t, "loss")
		cfg.Dup = rapid.Float64Range(0, 0.5).Draw(t, "dup")
		if rapid.Bool().Draw(t, "flaps") {
			cfg.FlapOnlineMean = rapid.Int64Range(1, 60_000).Draw(t, "online mean")
			cfg.FlapOfflineMean = rapid.Int64Range(1, 60_000).Draw(t, "offline mean")
		}
		cfg.LongOfflineFraction = rapid.Float64Range(0, 1).Draw(t, "long offline fraction")
		cfg.LongOfflineStart = rapid.Int64Range(0, 120_000).Draw(t, "long offline start")
		cfg.LongOfflineDuration = rapid.Int64Range(0, 200_000).Draw(t, "long offline duration")
		var from int64
		for range rapid.IntRange(0, 3).Draw(t, "partitions") {
			from += rapid.Int64Range(0, 30_000).Draw(t, "gap")
			to := from + rapid.Int64Range(1, 60_000).Draw(t, "length")
			ids := rapid.Permutation(nodeIDs(replicas)).Draw(t, "nodes")
			cut := rapid.IntRange(0, len(ids)).Draw(t, "cut")
			cfg.Partitions = append(cfg.Partitions, sim.Partition{From: from, To: to, Groups: [][]clock.ReplicaID{ids[:cut]}})
			from = to
		}
		nodes := s.devices
		if rapid.Bool().Draw(t, "star") {
			cfg.Topology = sim.Star
			nodes = s.withRelay(t)
		}
		res, err := sim.Run(cfg, nodes, s.oracle, s.trace, 1)
		if err != nil {
			t.Fatal(err)
		}
		if !res.Converged {
			t.Fatalf("run did not converge by %d ms", res.EndMs)
		}
		var sum int64
		for _, op := range s.trace {
			switch op.Kind {
			case workload.OpInc:
				sum += op.N
			case workload.OpDec:
				sum -= op.N
			}
		}
		if got := counterValue(t, s.kind, s.oracle.ValueBytes()); got != sum {
			t.Fatalf("oracle value %d, trace sum %d", got, sum)
		}
		for _, d := range s.devices {
			if !bytes.Equal(d.ValueBytes(), s.oracle.ValueBytes()) {
				t.Fatalf("replica %d value %x, oracle %x", d.ID(), d.ValueBytes(), s.oracle.ValueBytes())
			}
		}
	})
}

// Determinism at the simulator level (D10, T16): the same inputs and seed
// give the same result.
func TestRunDeterministic(t *testing.T) {
	a := gcounterSetup(t, 6, 20, 7)
	b := gcounterSetup(t, 6, 20, 7)
	ra, err := sim.Run(baseCfg, a.devices, a.oracle, a.trace, 3)
	if err != nil {
		t.Fatal(err)
	}
	rb, err := sim.Run(baseCfg, b.devices, b.oracle, b.trace, 3)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ra, rb) {
		t.Fatal("two runs with the same inputs differ")
	}
	if len(ra.Series) == 0 || len(ra.Summary) == 0 {
		t.Fatal("run produced no metrics")
	}
}

func summaryValue(t *testing.T, res sim.Result, metric string) float64 {
	t.Helper()
	for _, p := range res.Summary {
		if p.Metric == metric {
			return p.Value
		}
	}
	t.Fatalf("summary has no %s", metric)
	return 0
}

// M2 counts every message: in state mode all of them are StateMsg, and a
// gossip round sends Fanout of them.
func TestTrafficIsCounted(t *testing.T) {
	s := gcounterSetup(t, 4, 10, 1)
	res, err := sim.Run(baseCfg, s.devices, s.oracle, s.trace, 1)
	if err != nil {
		t.Fatal(err)
	}
	msgs, bytes := summaryValue(t, res, "traffic_msgs"), summaryValue(t, res, "traffic_bytes")
	if msgs == 0 || msgs != summaryValue(t, res, "traffic_msgs_state") || bytes != summaryValue(t, res, "traffic_bytes_state") {
		t.Fatalf("traffic: %v msgs, %v bytes; all should be StateMsg", msgs, bytes)
	}
	if got, want := summaryValue(t, res, "traffic_per_op"), bytes/40; got != want {
		t.Fatalf("traffic_per_op = %v, want %v", got, want)
	}
	if int(msgs)%baseCfg.Fanout != 0 {
		t.Fatalf("%v messages is not a multiple of fanout %d", msgs, baseCfg.Fanout)
	}
	last := res.Series[len(res.Series)-1]
	for _, p := range res.Series {
		if p.T > res.EndMs || p.T < 0 {
			t.Fatalf("sample at %d outside [0, %d]", p.T, res.EndMs)
		}
	}
	if last.T != res.EndMs {
		t.Fatalf("last sample at %d, run ended at %d", last.T, res.EndMs)
	}
}

// Without anti-entropy before the deadline the replicas cannot match the
// oracle, and the run reports it instead of claiming convergence.
func TestNoConvergenceBeforeDeadline(t *testing.T) {
	s := gcounterSetup(t, 3, 5, 1)
	cfg := baseCfg
	cfg.SyncInterval = 10_000_000
	cfg.HealMax = 1_000
	res, err := sim.Run(cfg, s.devices, s.oracle, s.trace, 1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Converged {
		t.Fatal("run converged without any exchange")
	}
}

func TestRunRejectsBadInput(t *testing.T) {
	s := gcounterSetup(t, 2, 1, 1)
	star := baseCfg
	star.Topology = sim.Star
	noFanout := baseCfg
	noFanout.Fanout = 0
	if _, err := sim.Run(star, s.devices, s.oracle, s.trace, 1); err == nil {
		t.Error("star run without a relay accepted")
	}
	if _, err := sim.Run(noFanout, s.devices, s.oracle, s.trace, 1); err == nil {
		t.Error("fanout 0 accepted")
	}
	for _, p := range []float64{-0.1, 1.5, math.NaN()} {
		lossy, dupy := baseCfg, baseCfg
		lossy.Loss, dupy.Dup = p, p
		if _, err := sim.Run(lossy, s.devices, s.oracle, s.trace, 1); err == nil {
			t.Errorf("loss %v accepted", p)
		}
		if _, err := sim.Run(dupy, s.devices, s.oracle, s.trace, 1); err == nil {
			t.Errorf("dup %v accepted", p)
		}
	}
	if _, err := sim.Run(baseCfg, nil, s.oracle, nil, 1); err == nil {
		t.Error("run without devices accepted")
	}
	bad := append([]workload.Op{}, s.trace...)
	bad[0].Replica = 99
	if _, err := sim.Run(baseCfg, s.devices, s.oracle, bad, 1); err == nil {
		t.Error("op of an unknown replica accepted")
	}
	if _, err := sim.Run(baseCfg, []repl.Replica{s.devices[0], s.devices[0]}, s.oracle, nil, 1); err == nil {
		t.Error("duplicate replica IDs accepted")
	}
}

// Streams are reproducible per (seed, name) and differ between names and
// seeds.
func TestStreams(t *testing.T) {
	draw := func(seed uint64, name string) [4]uint64 {
		r := sim.Stream(seed, name)
		return [4]uint64{r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64()}
	}
	first, again := draw(1, "network"), draw(1, "network")
	if first != again {
		t.Error("same seed and name give different streams")
	}
	if first == draw(1, "timers") || first == draw(2, "network") {
		t.Error("different names or seeds give the same stream")
	}
}
