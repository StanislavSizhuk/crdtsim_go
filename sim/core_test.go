package sim_test

import (
	"math"
	"reflect"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/sim"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// probeCfg is the base config of probe runs. Samples never come after the
// first one, and neverOracle never matches, so the deadline ends every run.
var probeCfg = sim.Config{
	Topology:       sim.Gossip,
	LatencyBase:    50,
	LatencyJitter:  100,
	SyncInterval:   1_000,
	Fanout:         2,
	SampleInterval: 1 << 50,
	HealMax:        100_000,
}

// Ops with equal times run in trace order, which is their push order: the
// queue breaks ties by Seq (tech.md §8.1).
func TestEqualTimesRunInPushOrder(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		replicas := rapid.IntRange(1, 4).Draw(t, "replicas")
		n := rapid.IntRange(0, 60).Draw(t, "ops")
		// Whole seconds collide with each other and with timer rounds.
		times := rapid.SliceOfN(rapid.Int64Range(0, 5), n, n).Draw(t, "seconds")
		slices.Sort(times)
		trace := make([]workload.Op, n)
		want := make([]opCall, n)
		for i := range trace {
			r := clock.ReplicaID(rapid.IntRange(1, replicas).Draw(t, "replica"))
			trace[i] = workload.Op{ID: uint64(i + 1), At: times[i] * 1_000, Replica: r, Kind: workload.OpInc, N: 1}
			want[i] = opCall{ID: trace[i].ID, Replica: r}
		}
		devices, log := newProbes(replicas, 1<<50)
		if _, err := sim.Run(probeCfg, devices, neverOracle{}, trace, rapid.Uint64().Draw(t, "seed")); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(log.ops, want) {
			t.Fatalf("ops ran as %v, want %v", log.ops, want)
		}
	})
}

// A device's first round is at U[0, SyncInterval) and every next one follows
// after SyncInterval ± 10% (tech.md §8.1).
func TestTimerJitter(t *testing.T) {
	const interval, rounds = 10_000, 2_000
	cfg := probeCfg
	cfg.SyncInterval = interval
	cfg.HealMax = rounds * interval
	devices, log := newProbes(5, 0)
	if _, err := sim.Run(cfg, devices, neverOracle{}, nil, 1); err != nil {
		t.Fatal(err)
	}
	phases := map[int64]bool{}
	for _, d := range devices {
		times := log.rounds[d.ID()]
		if len(times) < rounds*9/10 {
			t.Fatalf("replica %d ran %d rounds in %d intervals", d.ID(), len(times), rounds)
		}
		if times[0] < 0 || times[0] >= interval {
			t.Errorf("replica %d: first round at %d, want [0, %d)", d.ID(), times[0], interval)
		}
		phases[times[0]] = true
		gaps := map[int64]bool{}
		var sum int64
		for i := 1; i < len(times); i++ {
			gap := times[i] - times[i-1]
			if gap < interval*9/10 || gap > interval*11/10 {
				t.Fatalf("replica %d: gap %d outside %d ± 10%%", d.ID(), gap, interval)
			}
			gaps[gap] = true
			sum += gap
		}
		// A uniform ±10% jitter has standard deviation 0.2/√12 of the
		// interval; the extra millisecond covers flooring to whole ms.
		n := float64(len(times) - 1)
		sd := 0.2 / math.Sqrt(12) * interval / math.Sqrt(n)
		if mean := float64(sum) / n; math.Abs(mean-interval) > 3*sd+1 {
			t.Errorf("replica %d: mean gap %.1f, want %d within %.1f", d.ID(), mean, interval, 3*sd+1)
		}
		if len(gaps) < 100 {
			t.Errorf("replica %d: only %d distinct gaps; the jitter is missing", d.ID(), len(gaps))
		}
	}
	if len(phases) < 2 {
		t.Error("all devices start their rounds at the same time")
	}
}

// The timers, the offline schedule and the network draw from separate
// streams (tech.md §8.1). Other latencies, fanouts, loss, duplication or
// partitions change which messages exist and when they arrive, but not when
// rounds and ops run, also while devices flap and go offline for long.
func TestNetworkDoesNotShiftRoundsOrOps(t *testing.T) {
	const replicas = 6
	trace := workload.Generate(workload.Params{
		Kind: crdt.KindGCounter, Replicas: replicas, OpsPerReplica: 50, Duration: 60_000,
		Mix: map[workload.OpKind]float64{workload.OpInc: 1},
	}, sim.Stream(1, "workload"))
	run := func(cfg sim.Config) *ledger {
		t.Helper()
		devices, log := newProbes(replicas, cfg.HealMax)
		if _, err := sim.Run(cfg, devices, neverOracle{}, trace, 1); err != nil {
			t.Fatal(err)
		}
		return log
	}
	offline := probeCfg
	offline.FlapOnlineMean, offline.FlapOfflineMean = 10_000, 3_000
	offline.LongOfflineFraction, offline.LongOfflineStart, offline.LongOfflineDuration = 0.3, 5_000, 30_000
	base := run(offline)
	variants := map[string]func(*sim.Config){
		"latency base":   func(c *sim.Config) { c.LatencyBase = 3_000 },
		"latency jitter": func(c *sim.Config) { c.LatencyJitter = 2_500 },
		"fanout":         func(c *sim.Config) { c.Fanout = 4 },
		"loss":           func(c *sim.Config) { c.Loss = 0.3 },
		"dup":            func(c *sim.Config) { c.Dup = 0.2 },
		"partitions": func(c *sim.Config) {
			c.Partitions = []sim.Partition{{From: 0, To: 40_000, Groups: [][]clock.ReplicaID{{1, 2, 3}}}}
		},
	}
	for name, change := range variants {
		t.Run(name, func(t *testing.T) {
			cfg := offline
			change(&cfg)
			got := run(cfg)
			if reflect.DeepEqual(got.sent, base.sent) && reflect.DeepEqual(got.arrived, base.arrived) {
				t.Fatal("the change did not affect the network")
			}
			if !reflect.DeepEqual(got.rounds, base.rounds) {
				t.Error("round times changed with the network")
			}
			if !slices.Equal(got.ops, base.ops) {
				t.Error("op order changed with the network")
			}
		})
	}
}

// Streams of different names or seeds are independent: the sample
// correlation of their draws is within the noise of independent sequences,
// which is N(0, 1/n).
func TestStreamsUncorrelated(t *testing.T) {
	const n = 20_000
	type source struct {
		seed uint64
		name string
	}
	draws := func(s source) []float64 {
		r := sim.Stream(s.seed, s.name)
		v := make([]float64, n)
		for i := range v {
			v[i] = r.Float64()
		}
		return v
	}
	pairs := [][2]source{
		{{1, "network"}, {1, "timers"}},
		{{1, "workload"}, {1, "offline"}},
		{{1, "network"}, {2, "network"}},
		{{0, "timers"}, {1 << 63, "timers"}},
	}
	for _, p := range pairs {
		if r := correlation(draws(p[0]), draws(p[1])); math.Abs(r) > 4/math.Sqrt(n) {
			t.Errorf("streams %v and %v: correlation %.4f", p[0], p[1], r)
		}
	}
}

func correlation(x, y []float64) float64 {
	n := float64(len(x))
	var sx, sy float64
	for i := range x {
		sx += x[i]
		sy += y[i]
	}
	mx, my := sx/n, sy/n
	var cov, vx, vy float64
	for i := range x {
		dx, dy := x[i]-mx, y[i]-my
		cov += dx * dy
		vx += dx * dx
		vy += dy * dy
	}
	return cov / math.Sqrt(vx*vy)
}
