package experiment_test

import (
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/experiment"
	"github.com/StanislavSizhuk/crdtsim/metrics"
)

// untilBack is the smoke config with one long-offline device from 10m on,
// a window that ends when it returns and 6 ops per replica and hour.
func untilBack(t *testing.T) string {
	t.Helper()
	src := smokeSource(t)
	for _, r := range [][2]string{
		{"  ops_per_replica: 100\n  duration: 10m\n", "  ops_per_hour: 6\n  until_back: true\n"},
		{"sample_interval: 10s", "sample_interval: 10s\noffline:\n  long_offline_fraction: 0.125\n  long_offline_start: 10m\n  long_offline_duration: 1h"},
	} {
		if !strings.Contains(src, r[0]) {
			t.Fatalf("smoke config has no %q", r[0])
		}
		src = strings.Replace(src, r[0], r[1], 1)
	}
	return src
}

// §12.1: until_back ends the window when the long-offline device returns,
// and ops_per_hour gives every replica round(rate × window) ops; both
// follow every sweep point, and n holds the resolved count.
func TestUntilBackOpsPerHour(t *testing.T) {
	c := load(t, withSweep(untilBack(t), "  long_offline_duration: [1h, 3h]\n"))
	ops := trace(t, c, "gcounter", 1)
	// First point: a window of 1h10m, 7 ops on each of 8 replicas.
	if len(ops) != 8*7 {
		t.Errorf("first point: %d ops, want 8 × 7", len(ops))
	}
	for _, op := range ops {
		if op.At >= 70*60_000 {
			t.Fatalf("op at %d ms, after the device returned at 70 min", op.At)
		}
	}
	out, err := experiment.Sweep(c, experiment.SweepOptions{Seeds: []uint64{1}})
	if err != nil {
		t.Fatal(err)
	}
	got := countBy(out.Summary, func(l metrics.Labels) string { return l.OfflineMs + "/" + l.N })
	// 6 ops/h over 1h10m and 3h10m.
	if len(got) != 2 || got["3600000/7"] != 1 || got["10800000/19"] != 1 {
		t.Fatalf("runs by offline_ms/n %v, want 3600000/7 and 10800000/19", got)
	}
	for _, r := range out.Summary {
		if r.Metric == "catchup_ms" && r.Value < 0 {
			t.Errorf("catch-up time %v", r.Value)
		}
	}
}

// §12.1: the rules of until_back, ops_per_hour and series.
func TestLoadFreezeRejects(t *testing.T) {
	ub := untilBack(t)
	smoke := smokeSource(t)
	tests := map[string]string{
		"both op counts":               strings.Replace(ub, "ops_per_hour: 6", "ops_per_hour: 6\n  ops_per_replica: 5", 1),
		"swept op count with a rate":   withSweep(ub, "  ops_per_replica: [5, 10]\n"),
		"negative rate":                strings.Replace(ub, "ops_per_hour: 6", "ops_per_hour: -1", 1),
		"not a number":                 strings.Replace(ub, "ops_per_hour: 6", "ops_per_hour: .nan", 1),
		"until_back with a duration":   strings.Replace(ub, "until_back: true", "until_back: true\n  duration: 1h", 1),
		"until_back without offline":   strings.Replace(smoke, "  duration: 10m\n", "  until_back: true\n", 1),
		"unknown series":               smoke + "series: [traffic]\n",
		"series twice":                 smoke + "series: [traffic_bytes, traffic_bytes]\n",
		"chart of an unwritten series": smoke + "series: [tombstones]\nreport:\n  charts:\n    - {id: a, metric: traffic_bytes, x: t, title: t, x_label: x, y_label: y}\n",
		"chart of a series with none":  smoke + "series: []\nreport:\n  charts:\n    - {id: a, metric: traffic_bytes, x: t, title: t, x_label: x, y_label: y}\n",
	}
	for name, src := range tests {
		if _, err := experiment.Load(strings.NewReader(src)); !errors.Is(err, experiment.ErrConfig) {
			t.Errorf("%s: Load = %v, want ErrConfig", name, err)
		}
	}
	ok := smoke + "series: []\nreport:\n  charts:\n    - {id: a, metric: traffic_bytes, x: replicas, title: t, x_label: x, y_label: y}\n"
	if _, err := experiment.Load(strings.NewReader(ok)); err != nil {
		t.Errorf("summary chart without series: %v", err)
	}
}

// §12.1: series picks the series metrics of series.csv; [] writes none,
// and the summary does not change.
func TestSeriesField(t *testing.T) {
	all, err := experiment.RunSeed(load(t, smokeSource(t)), 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		field string
		want  []string
	}{{"series: [traffic_bytes, tombstones]\n", []string{"tombstones", "traffic_bytes"}}, {"series: []\n", nil}} {
		out, err := experiment.RunSeed(load(t, smokeSource(t)+tt.field), 1)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, r := range out.Series {
			if !slices.Contains(got, r.Metric) {
				got = append(got, r.Metric)
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, tt.want) {
			t.Errorf("%s: series metrics %v, want %v", strings.TrimSpace(tt.field), got, tt.want)
		}
		if !slices.Equal(csvBytes(t, out.Summary), csvBytes(t, all.Summary)) {
			t.Errorf("%s changed the summary", strings.TrimSpace(tt.field))
		}
	}
}

// §11: frozen results carry their seed list: seeds.txt of sweep and verify
// lists the seeds, one per line.
func TestSeedsFile(t *testing.T) {
	c := load(t, smokeSource(t))
	c.Seeds = 3
	out, err := experiment.Sweep(c, experiment.SweepOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, write := range []func(string) error{out.WriteSweepFiles, out.WriteVerifyFiles} {
		dir := t.TempDir()
		if err := write(dir); err != nil {
			t.Fatal(err)
		}
		if got := string(mustRead(t, filepath.Join(dir, experiment.SeedsFile))); got != "1\n2\n3\n" {
			t.Errorf("seeds.txt = %q, want 1, 2, 3", got)
		}
	}
}
