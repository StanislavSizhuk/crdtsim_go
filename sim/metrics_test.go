package sim_test

import (
	"fmt"
	"math"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/sim"
)

// M4 from its definition (tech.md §10): tombstones, tombstone_bytes and
// tombstone_ratio are means over the devices, every sample and at the end;
// the ratio is the mean of the device ratios, not the ratio of the sums,
// and a device with neither live elements nor tombstones has ratio 0. The
// relay is not a device.
func TestM4Tombstones(t *testing.T) {
	stats := []crdt.Stats{
		{Live: 1, Tombstones: 3, TombstoneBytes: 30},
		{Live: 9, Tombstones: 1, TombstoneBytes: 6},
		{},
	}
	want := map[string]float64{
		"tombstones":      4.0 / 3,
		"tombstone_bytes": 12,
		"tombstone_ratio": (0.75 + 0.1 + 0) / 3,
	}
	for _, topo := range []sim.Topology{sim.Gossip, sim.Star} {
		t.Run(fmt.Sprintf("topology=%d", topo), func(t *testing.T) {
			cfg := probeCfg
			cfg.Topology, cfg.SampleInterval = topo, 10_000
			devices, log := newProbes(len(stats), 1<<50)
			for i, st := range stats {
				devices[i].(*probe).stats = repl.ReplicaStats{Stats: st}
			}
			if topo == sim.Star {
				relay := newRelayProbe(log)
				relay.(*probe).stats = repl.ReplicaStats{Stats: crdt.Stats{Tombstones: 100, TombstoneBytes: 1000}}
				devices = append(devices, relay)
			}
			res, err := sim.Run(cfg, devices, nilOracle{}, healAt(25_500), 1)
			if err != nil {
				t.Fatal(err)
			}
			samples := map[int64]int{}
			for _, p := range res.Series {
				if w, ok := want[p.Metric]; ok {
					samples[p.T]++
					if math.Abs(p.Value-w) > 1e-12 {
						t.Errorf("series %s at %d = %v, want %v", p.Metric, p.T, p.Value, w)
					}
				}
			}
			for at := int64(0); at <= res.EndMs; at += cfg.SampleInterval {
				if samples[at] != len(want) {
					t.Errorf("sample at %d has %d tombstone metrics, want %d", at, samples[at], len(want))
				}
			}
			for m, w := range want {
				if got := summaryValue(t, res, m); math.Abs(got-w) > 1e-12 {
					t.Errorf("summary %s = %v, want %v", m, got, w)
				}
			}
		})
	}
}

// M3 from its definition (tech.md §10): t_back is the end of the long
// offline period, or t_heal if the heal phase brings the device back
// earlier; catchup_ms runs from t_back to convergence, and catchup_bytes
// counts every message created from t_back on to or from the device,
// lost ones once and duplicates twice.
func TestM3Catchup(t *testing.T) {
	const n, heal, sample = 5, 195_500, 10_000
	tests := []struct {
		name            string
		start, duration int64
		back            int64
	}{
		{"back before t_heal", 50_000, 60_000, 110_000},
		{"back at t_heal", 150_000, 100_000, heal},
	}
	for _, topo := range []sim.Topology{sim.Gossip, sim.Star} {
		for _, tt := range tests {
			for _, f := range []struct{ loss, dup float64 }{{0.3, 0}, {0, 1}} {
				t.Run(fmt.Sprintf("topology=%d/%s/loss=%v,dup=%v", topo, tt.name, f.loss, f.dup), func(t *testing.T) {
					cfg := probeCfg
					cfg.Topology, cfg.SampleInterval = topo, sample
					cfg.Loss, cfg.Dup = f.loss, f.dup
					cfg.LongOfflineFraction = 0.2 // one of five devices
					cfg.LongOfflineStart, cfg.LongOfflineDuration = tt.start, tt.duration
					devices, log := newProbes(n, 1<<50)
					if topo == sim.Star {
						devices = append(devices, newRelayProbe(log))
					}
					res, err := sim.Run(cfg, devices, nilOracle{}, healAt(heal), 1)
					if err != nil {
						t.Fatal(err)
					}
					if !res.Converged || res.EndMs != 200_000 {
						t.Fatalf("converged %v at %d, want the first sample after t_heal", res.Converged, res.EndMs)
					}
					silent := log.silentIn(n, tt.start, tt.back)
					if len(silent) != 1 {
						t.Fatalf("devices silent while offline: %v, want one", silent)
					}
					x := silent[0]
					created := 0
					for _, m := range log.sent {
						if m.At >= tt.back && (m.From == x || m.To == x) {
							created++
						}
					}
					if created == 0 {
						t.Fatal("no message to or from the device after it came back")
					}
					if got, want := summaryValue(t, res, "catchup_bytes"), float64(9*created)*(1+f.dup); got != want {
						t.Errorf("catchup_bytes = %v, want %v", got, want)
					}
					if got, want := summaryValue(t, res, "catchup_ms"), float64(res.EndMs-tt.back); got != want {
						t.Errorf("catchup_ms = %v, want %v", got, want)
					}
				})
			}
		}
	}
}

// M3 needs a device that was long-offline and a run that converged.
func TestM3OnlyAfterLongOffline(t *testing.T) {
	const heal = 25_500
	run := func(t *testing.T, cfg sim.Config, oracle repl.Oracle) sim.Result {
		t.Helper()
		cfg.SampleInterval = 10_000
		devices, _ := newProbes(5, 1<<50)
		res, err := sim.Run(cfg, devices, oracle, healAt(heal), 1)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	offline := probeCfg
	offline.LongOfflineFraction, offline.LongOfflineStart, offline.LongOfflineDuration = 0.2, 5_000, 10_000
	late := offline
	late.LongOfflineStart = heal // starts in the heal phase: never offline
	none := offline
	none.LongOfflineFraction = 0.05 // round(0.05 × 5) = 0 devices
	cases := []struct {
		name   string
		cfg    sim.Config
		oracle repl.Oracle
		want   bool
	}{
		{"long offline, converged", offline, nilOracle{}, true},
		{"no long offline", probeCfg, nilOracle{}, false},
		{"period after t_heal", late, nilOracle{}, false},
		{"no device chosen", none, nilOracle{}, false},
		{"not converged", offline, neverOracle{}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res := run(t, c.cfg, c.oracle)
			for _, m := range []string{"catchup_bytes", "catchup_ms"} {
				if hasMetric(res, m) != c.want {
					t.Errorf("has %s = %v, want %v", m, !c.want, c.want)
				}
			}
		})
	}
}
