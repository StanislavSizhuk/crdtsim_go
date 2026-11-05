package sim_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/sim"
)

func hasMetric(res sim.Result, metric string) bool {
	return slices.ContainsFunc(res.Summary, func(p metrics.Point) bool { return p.Metric == metric })
}

// m5Run runs n probes, plus a relay probe in a star run, that send to their
// peers every second, with t_heal at heal and samples every 10 s.
func m5Run(t *testing.T, cfg sim.Config, n int, heal int64, oracle repl.Oracle) (*ledger, sim.Result) {
	t.Helper()
	cfg.SampleInterval = 10_000
	devices, log := newProbes(n, 1<<50)
	if cfg.Topology == sim.Star {
		devices = append(devices, newRelayProbe(log))
	}
	res, err := sim.Run(cfg, devices, oracle, healAt(heal), 1)
	if err != nil {
		t.Fatal(err)
	}
	return log, res
}

// M5 from its definitions (tech.md §10): the run ends at the first sample
// after t_heal where every device matches the oracle; convergence_ms is the
// time from t_heal to that sample, convergence_rounds the device rounds
// from t_heal on per device, the relay's left out, and heal_msgs every
// message created from t_heal on, the relay's, lost ones and duplicates
// included.
func TestM5Converged(t *testing.T) {
	const n, heal = 4, 25_500
	for _, topo := range []sim.Topology{sim.Gossip, sim.Star} {
		// A lost message gets no duplicate, so the two faults are checked
		// apart: lost messages count once, duplicated ones twice.
		for _, f := range []struct{ loss, dup float64 }{{0.3, 0}, {0, 1}} {
			dup := f.dup
			t.Run(fmt.Sprintf("topology=%d,loss=%v,dup=%v", topo, f.loss, dup), func(t *testing.T) {
				cfg := probeCfg
				cfg.Topology, cfg.Loss, cfg.Dup = topo, f.loss, dup
				log, res := m5Run(t, cfg, n, heal, nilOracle{})
				if !res.Converged || res.EndMs != 30_000 {
					t.Fatalf("converged %v at %d ms, want the first sample after t_heal, 30000", res.Converged, res.EndMs)
				}
				rounds, created := 0, 0
				for id := clock.ReplicaID(1); id <= n; id++ {
					rounds += log.roundsIn(id, heal, 1<<50)
				}
				for id := clock.ReplicaID(0); id <= n; id++ {
					created += log.sentIn(id, heal, 1<<50)
				}
				if rounds < 3*n {
					t.Fatalf("only %d device rounds after t_heal", rounds)
				}
				want := map[string]float64{
					"converged":          1,
					"convergence_ms":     float64(res.EndMs - heal),
					"convergence_rounds": float64(rounds) / n,
					"heal_msgs":          float64(created) * (1 + dup),
				}
				for m, v := range want {
					if got := summaryValue(t, res, m); got != v {
						t.Errorf("%s = %v, want %v", m, got, v)
					}
				}
			})
		}
	}
}

// A run that does not converge reports converged 0 and heal_msgs, but no
// convergence time or rounds (tech.md §10).
func TestM5NotConverged(t *testing.T) {
	const n, heal = 4, 25_500
	cfg := probeCfg
	cfg.HealMax = 10_000
	log, res := m5Run(t, cfg, n, heal, neverOracle{})
	if res.Converged || res.EndMs != heal+cfg.HealMax {
		t.Fatalf("converged %v at %d ms, want a timeout at %d", res.Converged, res.EndMs, heal+cfg.HealMax)
	}
	created := 0
	for id := clock.ReplicaID(1); id <= n; id++ {
		created += log.sentIn(id, heal, 1<<50)
	}
	if got := summaryValue(t, res, "converged"); got != 0 {
		t.Errorf("converged = %v, want 0", got)
	}
	if got := summaryValue(t, res, "heal_msgs"); got != float64(created) || created == 0 {
		t.Errorf("heal_msgs = %v, want %d", got, created)
	}
	for _, m := range []string{"convergence_ms", "convergence_rounds"} {
		if hasMetric(res, m) {
			t.Errorf("a run without convergence has %s", m)
		}
	}
}

// A real run: the devices match the oracle when the run ends, and its
// convergence time and rounds agree with the sync interval: a device runs
// one round per SyncInterval ± 10%, so the rounds per device lie within the
// convergence time divided by 1.1 and 0.9 intervals, give or take one.
func TestM5GCounter(t *testing.T) {
	s := gcounterSetup(t, 6, 20, 2)
	cfg := faultyCfg(baseCfg)
	res, err := sim.Run(cfg, s.devices, s.oracle, s.trace, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Converged || summaryValue(t, res, "converged") != 1 {
		t.Fatalf("run did not converge by %d ms", res.EndMs)
	}
	heal := s.trace[len(s.trace)-1].At
	ms := summaryValue(t, res, "convergence_ms")
	if ms != float64(res.EndMs-heal) || ms < 0 || ms > float64(cfg.HealMax) {
		t.Errorf("convergence_ms = %v, run from t_heal %d to %d", ms, heal, res.EndMs)
	}
	rounds := summaryValue(t, res, "convergence_rounds")
	lo, hi := ms/(1.1*float64(cfg.SyncInterval))-1, ms/(0.9*float64(cfg.SyncInterval))+1
	if rounds < lo || rounds > hi {
		t.Errorf("convergence_rounds = %v, want within [%.2f, %.2f]", rounds, lo, hi)
	}
	names := make([]string, len(res.Summary))
	for i, p := range res.Summary {
		names[i] = p.Metric
	}
	if !slices.IsSortedFunc(names, strings.Compare) {
		t.Errorf("summary is not sorted by metric: %v", names)
	}
}
