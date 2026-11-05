package experiment_test

import (
	"bytes"
	"errors"
	"image/png"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/experiment"
	"github.com/StanislavSizhuk/crdtsim/metrics"
)

const smokePath = "../experiments/e0-smoke.yaml"

func loadSmoke(t *testing.T) *experiment.Config {
	t.Helper()
	c, err := experiment.LoadFile(smokePath)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// Durations are Go duration strings plus the d suffix for days (§12.1).
func TestParseDuration(t *testing.T) {
	ok := map[string]int64{"0": 0, "50ms": 50, "90s": 90_000, "10m": 600_000, "72h": 259_200_000, "3d": 259_200_000, "1d12h": 129_600_000}
	for s, want := range ok {
		if got, err := experiment.ParseDuration(s); err != nil || got != want {
			t.Errorf("ParseDuration(%q) = %d, %v; want %d", s, got, err, want)
		}
	}
	for _, s := range []string{"", "5", "-5m", "-1d", "xd", "1d5", "d"} {
		if _, err := experiment.ParseDuration(s); err == nil {
			t.Errorf("ParseDuration(%q) accepted", s)
		}
	}
}

func TestLoadSmokeConfig(t *testing.T) {
	c := loadSmoke(t)
	if c.Name != "e0-smoke" || c.Replicas != 8 || c.Sync.Interval != 10_000 || c.Network.Latency.Jitter != 100 || c.Heal.Max != 600_000 {
		t.Fatalf("unexpected smoke config: %+v", c)
	}
}

// Config errors wrap ErrConfig: unknown keys (KnownFields), bad values and
// parts of the schema the simulator does not support yet.
func TestLoadRejects(t *testing.T) {
	smoke, err := os.ReadFile(smokePath)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct{ name, old, new string }{
		{"unknown key", "seeds: 1", "seeds: 1\nseedz: 2"},
		{"unknown kind", "kind: [gcounter]", "kind: [gcounterz]"},
		{"unsupported kind", "kind: [gcounter]", "kind: [orset]"},
		{"unsupported mode", "mode: [state]", "mode: [delta]"},
		{"unsupported topology", "topology: [gossip]", "topology: [star]"},
		{"duplicate mode", "mode: [state]", "mode: [state, state]"},
		{"empty kind", "kind: [gcounter]", "kind: []"},
		{"no seeds", "seeds: 1", "seeds: 0"},
		{"sweep", "seeds: 1", "seeds: 1\nsweep:\n  replicas: [4, 8]"},
		{"loss with clean heal", "loss: 0", "loss: 0.1"},
		{"dup with clean heal", "dup: 0", "dup: 0.1"},
		{"partitions", "partitions: []", "partitions: [{from: 1m, to: 2m, groups: [[1, 2], [3, 4]]}]"},
		{"offline", "sample_interval: 10s", "sample_interval: 10s\noffline:\n  long_offline_fraction: 0.5"},
		{"bad duration", "interval: 10s", "interval: 10"},
		{"zero interval", "interval: 10s", "interval: 0s"},
		{"zero fanout", "fanout: 2", "fanout: 0"},
		{"op of another kind", "mix: {inc: 1}", "mix: {inc: 1, dec: 1}"},
		{"unknown op", "mix: {inc: 1}", "mix: {incr: 1}"},
		{"negative weight", "mix: {inc: 1}", "mix: {inc: -1}"},
		{"zero mix", "mix: {inc: 1}", "mix: {inc: 0}"},
		{"no replicas", "replicas: 8", "replicas: 0"},
		{"bad granularity", "seeds: 1", "seeds: 1\nbaseline: {granularity: field}"},
		{"no name", "name: e0-smoke", "name: \"\""},
		{"empty document", string(smoke), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !strings.Contains(string(smoke), tt.old) {
				t.Fatalf("smoke config has no %q", tt.old)
			}
			src := strings.Replace(string(smoke), tt.old, tt.new, 1)
			if _, err := experiment.Load(strings.NewReader(src)); !errors.Is(err, experiment.ErrConfig) {
				t.Fatalf("Load = %v, want ErrConfig", err)
			}
		})
	}
	if _, err := experiment.LoadFile("does-not-exist.yaml"); !errors.Is(err, experiment.ErrConfig) {
		t.Fatalf("LoadFile(missing) = %v, want ErrConfig", err)
	}
}

// lossySmoke is the smoke config on a network that loses and duplicates
// messages also in the heal phase.
const lossySmoke = `
  loss: 0.3
  dup: 0.1
`

func loadLossySmoke(t *testing.T) string {
	t.Helper()
	smoke, err := os.ReadFile(smokePath)
	if err != nil {
		t.Fatal(err)
	}
	src := strings.Replace(string(smoke), "\n  loss: 0\n  dup: 0\n", lossySmoke, 1)
	src = strings.Replace(src, "clean: true", "clean: false", 1)
	if !strings.Contains(src, "loss: 0.3") || !strings.Contains(src, "clean: false") {
		t.Fatal("smoke config no longer has the expected network and heal lines")
	}
	return src
}

// Loss and duplication are probabilities (tech.md §8.2); a value outside
// [0, 1] is a config error.
func TestLoadNetworkFaults(t *testing.T) {
	src := loadLossySmoke(t)
	c, err := experiment.Load(strings.NewReader(src))
	if err != nil {
		t.Fatal(err)
	}
	if c.Network.Loss != 0.3 || c.Network.Dup != 0.1 || c.Heal.Clean {
		t.Fatalf("network %+v, heal %+v", c.Network, c.Heal)
	}
	bad := []struct{ old, new string }{
		{"loss: 0.3", "loss: 1.5"},
		{"loss: 0.3", "loss: -0.1"},
		{"loss: 0.3", "loss: .nan"},
		{"dup: 0.1", "dup: 2"},
		{"dup: 0.1", "dup: -1"},
		{"clean: false", "clean: true"},
	}
	for _, tt := range bad {
		if _, err := experiment.Load(strings.NewReader(strings.Replace(src, tt.old, tt.new, 1))); !errors.Is(err, experiment.ErrConfig) {
			t.Errorf("%s: Load = %v, want ErrConfig", tt.new, err)
		}
	}
}

func csvBytes(t *testing.T, rows []metrics.Row) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := metrics.WriteCSV(&buf, rows); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// T16: the same config and seed give byte-identical summary.csv and
// series.csv.
func TestT16Determinism(t *testing.T) {
	c := loadSmoke(t)
	a, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(csvBytes(t, a.Summary), csvBytes(t, b.Summary)) {
		t.Error("summary.csv differs between two runs of one seed")
	}
	if !bytes.Equal(csvBytes(t, a.Series), csvBytes(t, b.Series)) {
		t.Error("series.csv differs between two runs of one seed")
	}
	other, err := experiment.RunSeed(c, 2)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(csvBytes(t, a.Series), csvBytes(t, other.Series)) {
		t.Error("seeds 1 and 2 gave identical series; the seed is not used")
	}
}

// The trace comes from its own stream (tech.md §8.1): changing the network,
// sync, offline or heal settings keeps it, while the seed and the workload
// change it. Loss, duplication, partitions and offline periods need not run
// yet for the trace to be checked.
func TestTraceIgnoresNetwork(t *testing.T) {
	c := loadSmoke(t)
	base, err := experiment.Trace(c, "gcounter", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(base) == 0 {
		t.Fatal("smoke trace is empty")
	}
	same := []struct {
		name   string
		change func(*experiment.Config)
	}{
		{"loss", func(c *experiment.Config) { c.Network.Loss = 0.3 }},
		{"dup", func(c *experiment.Config) { c.Network.Dup = 0.1 }},
		{"latency", func(c *experiment.Config) { c.Network.Latency = experiment.Latency{Base: 1, Jitter: 5_000} }},
		{"partitions", func(c *experiment.Config) {
			c.Network.Partitions = []experiment.Partition{{From: 0, To: 60_000, Groups: [][]int{{1, 2}, {3, 4}}}}
		}},
		{"sync", func(c *experiment.Config) { c.Sync = experiment.Sync{Interval: 1_000, Fanout: 5} }},
		{"offline", func(c *experiment.Config) {
			c.Offline = experiment.Offline{FlapOnlineMean: 60_000, FlapOfflineMean: 5_000}
		}},
		{"heal", func(c *experiment.Config) { c.Heal = experiment.Heal{Clean: false, Max: 1} }},
	}
	for _, tt := range same {
		t.Run(tt.name, func(t *testing.T) {
			changed := *c
			tt.change(&changed)
			got, err := experiment.Trace(&changed, "gcounter", 1)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, base) {
				t.Errorf("changing %s changed the trace", tt.name)
			}
		})
	}
	other, err := experiment.Trace(c, "gcounter", 2)
	if err != nil {
		t.Fatal(err)
	}
	longer := *c
	longer.Workload.OpsPerReplica++
	more, err := experiment.Trace(&longer, "gcounter", 1)
	if err != nil {
		t.Fatal(err)
	}
	if reflect.DeepEqual(other, base) || reflect.DeepEqual(more, base) {
		t.Error("the trace ignores the seed or the workload")
	}
	if _, err := experiment.Trace(c, "gcounterz", 1); !errors.Is(err, experiment.ErrConfig) {
		t.Errorf("Trace of an unknown kind = %v, want ErrConfig", err)
	}
}

// T16 on a lossy network: loss and duplication draw from the seeded network
// stream, so one seed still gives byte-identical CSVs, and the faults show in
// the output.
func TestT16DeterminismWithFaults(t *testing.T) {
	c, err := experiment.Load(strings.NewReader(loadLossySmoke(t)))
	if err != nil {
		t.Fatal(err)
	}
	a, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(csvBytes(t, a.Summary), csvBytes(t, b.Summary)) || !bytes.Equal(csvBytes(t, a.Series), csvBytes(t, b.Series)) {
		t.Error("a lossy run of one seed is not reproducible")
	}
	for _, r := range a.Summary {
		if r.Loss != "0.3" || r.Dup != "0.1" {
			t.Fatalf("row labels loss %q, dup %q", r.Loss, r.Dup)
		}
	}
	clean, err := experiment.RunSeed(loadSmoke(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	values := func(o experiment.Output) []float64 {
		var v []float64
		for _, r := range o.Summary {
			v = append(v, r.Value)
		}
		return v
	}
	if slices.Equal(values(a), values(clean)) {
		t.Error("loss and dup did not change the run")
	}
}

func TestRunSeedRows(t *testing.T) {
	out, err := experiment.RunSeed(loadSmoke(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	metricsSeen := map[string]bool{}
	for _, r := range out.Summary {
		if r.Series || r.Exp != "e0-smoke" || r.Kind != "gcounter" || r.Mode != "state" || r.Topo != "gossip" || r.Replicas != "8" || r.Seed != 1 {
			t.Fatalf("bad summary row %+v", r)
		}
		metricsSeen[r.Metric] = true
	}
	for _, m := range []string{"overhead_per_elem", "state_overhead_per_elem", "traffic_bytes", "traffic_msgs", "traffic_per_op", "traffic_bytes_state", "skipped_ops"} {
		if !metricsSeen[m] {
			t.Errorf("summary has no %s", m)
		}
	}
	for _, r := range out.Series {
		if !r.Series {
			t.Fatalf("series row without t_ms: %+v", r)
		}
	}
}

func TestRunSeedNoConvergence(t *testing.T) {
	c := loadSmoke(t)
	c.Sync.Interval = experiment.Duration(100 * 24 * 3_600_000)
	c.Heal.Max = 1
	out, err := experiment.RunSeed(c, 1)
	if !errors.Is(err, experiment.ErrNoConvergence) {
		t.Fatalf("RunSeed = %v, want ErrNoConvergence", err)
	}
	if len(out.Summary) == 0 {
		t.Fatal("a failed run returned no rows to write")
	}
}

func TestWriteFiles(t *testing.T) {
	out, err := experiment.RunSeed(loadSmoke(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "smoke")
	if err := out.WriteFiles(dir); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string][]byte{
		experiment.SummaryFile: csvBytes(t, out.Summary),
		experiment.SeriesFile:  csvBytes(t, out.Series),
	} {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s: err %v, content matches %v", name, err, bytes.Equal(got, want))
		}
	}
	f, err := os.Open(filepath.Join(dir, experiment.TrafficPNG))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := png.Decode(f); err != nil {
		t.Fatalf("%s is not a PNG: %v", experiment.TrafficPNG, err)
	}
}
