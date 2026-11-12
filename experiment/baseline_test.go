package experiment_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/experiment"
)

const recordMix = "add_record: 3, delete_record: 1, edit_field: 4, move_record: 1"

// withBaseline adds the baseline section to a config source.
func withBaseline(src, granularity, maxSkew string) string {
	return src + fmt.Sprintf("baseline:\n  granularity: %s\n  max_skew: %s\n", granularity, maxSkew)
}

// sparseConfig is a fault-free config of the given kinds with ops far
// apart compared with the time a change needs to reach every device: 4
// devices issue 15 ops each in 4 hours, one op every 4 minutes on average,
// and sync every 2 s.
func sparseConfig(t *testing.T, kinds, granularity, maxSkew string) *experiment.Config {
	t.Helper()
	src := withKind(t, string(mustRead(t, smokePath)), kinds, recordMix)
	for _, r := range [][2]string{
		{"replicas: 8", "replicas: 4"},
		{"interval: 10s", "interval: 2s"},
		{"ops_per_replica: 100", "ops_per_replica: 15"},
		{"duration: 10m", "duration: 4h"},
		{"max: 10m", "max: 30m"},
		{"sample_interval: 10s", "sample_interval: 1m"},
	} {
		if !strings.Contains(src, r[0]) {
			t.Fatalf("smoke config has no %q", r[0])
		}
		src = strings.Replace(src, r[0], r[1], 1)
	}
	c, err := experiment.Load(strings.NewReader(withBaseline(src, granularity, maxSkew)))
	if err != nil {
		t.Fatal(err)
	}
	c.Topology = []string{"star", "gossip"}
	return c
}

// lostUpdateRate returns the mean lost_update_rate of the baseline rows of
// seeds 1..seeds and checks where the metric and the skew_ms column appear.
func lostUpdateRate(t *testing.T, c *experiment.Config, seeds uint64) float64 {
	t.Helper()
	var sum float64
	n := 0
	for seed := uint64(1); seed <= seeds; seed++ {
		out, err := experiment.RunSeed(c, seed)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range out.Summary {
			wantSkew := ""
			if r.Kind == "baseline" {
				wantSkew = fmt.Sprint(int64(c.Baseline.MaxSkew))
			}
			if r.SkewMs != wantSkew {
				t.Fatalf("%s row has skew_ms %q, want %q", r.Kind, r.SkewMs, wantSkew)
			}
			if r.Metric != "lost_update_rate" {
				continue
			}
			if r.Kind != "baseline" {
				t.Fatalf("lost_update_rate on a %s row", r.Kind)
			}
			if r.Value < 0 || r.Value > 1 {
				t.Fatalf("lost_update_rate %v outside [0, 1]", r.Value)
			}
			sum += r.Value
			n++
		}
	}
	if want := int(seeds) * len(c.Topology); n != want {
		t.Fatalf("%d lost_update_rate rows, want one per baseline run, %d", n, want)
	}
	return sum / float64(n)
}

// T4.3 criteria (tech.md §19): with max_skew = 0 and no offline periods
// the baseline loses almost nothing, and its losses grow with the skew.
func TestLostUpdateRateGrowsWithSkew(t *testing.T) {
	seeds, topos := uint64(3), []string{"star", "gossip"}
	if testing.Short() {
		seeds, topos = 1, []string{"star"}
	}
	for _, g := range []string{"document", "record"} {
		t.Run(g, func(t *testing.T) {
			var rates []float64
			for _, skew := range []string{"0s", "2m", "1h"} {
				c := sparseConfig(t, "baseline", g, skew)
				c.Topology = topos
				rate := lostUpdateRate(t, c, seeds)
				t.Logf("max_skew %s: lost_update_rate %.3f", skew, rate)
				rates = append(rates, rate)
			}
			if rates[0] > 0.05 {
				t.Errorf("lost_update_rate %v without skew, want close to 0 (at most 0.05)", rates[0])
			}
			if !(rates[0] <= rates[1] && rates[1] < rates[2]) || rates[2] < rates[0]+0.1 {
				t.Errorf("lost_update_rate %v does not grow with the skew 0, 2m, 1h", rates)
			}
		})
	}
}

// E0 for the baseline (tech.md §19, T4.3; short in go test -short, T18):
// with loss, duplication, flaps, a long-offline device, a partition and a
// skewed clock, every baseline run converges to its oracle, in both
// granularities and topologies.
func TestE0Baseline(t *testing.T) {
	seeds := uint64(10)
	if testing.Short() {
		seeds = 2
	}
	for _, g := range []string{"document", "record"} {
		t.Run(g, func(t *testing.T) {
			src := withBaseline(withKind(t, faultySmoke(t), "baseline", recordMix), g, "30s")
			c, err := experiment.Load(strings.NewReader(src))
			if err != nil {
				t.Fatal(err)
			}
			c.Topology = []string{"star", "gossip"}
			for seed := uint64(1); seed <= seeds; seed++ {
				out, err := experiment.RunSeed(c, seed)
				if err != nil {
					t.Fatalf("seed %d: %v", seed, err)
				}
				converged := 0
				for _, r := range out.Summary {
					if r.Metric == "converged" {
						converged += int(r.Value)
					}
				}
				if converged != 2 {
					t.Fatalf("seed %d: %d of 2 runs converged", seed, converged)
				}
			}
		})
	}
}

// Config rules of the baseline (tech.md §12.1): state mode in the mode
// list, a granularity, and no baseline settings without the baseline.
func TestLoadBaseline(t *testing.T) {
	smoke := string(mustRead(t, smokePath))
	src := withKind(t, smoke, "listdoc, baseline", recordMix)
	for name, good := range map[string]string{
		"state mode":       withBaseline(src, "record", "1s"),
		"every mode":       strings.Replace(withBaseline(src, "record", "0s"), "mode: [state]", "mode: [state, delta, op]", 1),
		"document records": withBaseline(src, "document", "0s"),
	} {
		if _, err := experiment.Load(strings.NewReader(good)); err != nil {
			t.Errorf("%s: valid baseline config: %v", name, err)
		}
	}
	for name, bad := range map[string]string{
		"no state mode":  strings.Replace(withBaseline(src, "document", "0s"), "mode: [state]", "mode: [delta, op]", 1),
		"no granularity": src,
		"counter ops":    withBaseline(withKind(t, smoke, "baseline", "inc: 1"), "record", "0s"),
	} {
		if _, err := experiment.Load(strings.NewReader(bad)); !errors.Is(err, experiment.ErrConfig) {
			t.Errorf("%s: Load = %v, want ErrConfig", name, err)
		}
	}
}

// T16 with the baseline: the clock skews come from their own stream, so the
// same seed gives the same CSV. Only baseline rows carry skew_ms.
func TestT16DeterminismBaseline(t *testing.T) {
	c := sparseConfig(t, "listdoc, baseline", "record", "1h")
	c.Workload.Duration = experiment.Duration(3_600_000)
	a, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range a.Summary {
		if want := map[string]string{"listdoc": "", "baseline": "3600000"}[r.Kind]; r.SkewMs != want {
			t.Fatalf("%s row has skew_ms %q, want %q", r.Kind, r.SkewMs, want)
		}
	}
	b, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(csvBytes(t, a.Summary), csvBytes(t, b.Summary)) || !bytes.Equal(csvBytes(t, a.Series), csvBytes(t, b.Series)) {
		t.Fatal("two runs of seed 1 differ")
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
