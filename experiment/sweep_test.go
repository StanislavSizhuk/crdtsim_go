package experiment_test

import (
	"bytes"
	"encoding/csv"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/experiment"
	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// withSweep appends a sweep section to a config source.
func withSweep(src, sweep string) string {
	return src + "sweep:\n" + sweep
}

func load(t *testing.T, src string) *experiment.Config {
	t.Helper()
	c, err := experiment.Load(strings.NewReader(src))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func smokeSource(t *testing.T) string {
	t.Helper()
	return string(mustRead(t, smokePath))
}

// countBy counts the converged rows, one per run, by a key of their labels.
func countBy(rows []metrics.Row, key func(metrics.Labels) string) map[string]int {
	n := map[string]int{}
	for _, r := range rows {
		if r.Metric == "converged" {
			n[key(r.Labels)]++
		}
	}
	return n
}

// §12.1: the points of a sweep are the cartesian product of its lists, and
// every row carries the values of its point in the label columns.
func TestSweepPoints(t *testing.T) {
	c := load(t, withSweep(smokeSource(t), "  replicas: [4, 8]\n  loss: [0, 0.1]\n"))
	out, err := experiment.Sweep(c, experiment.SweepOptions{Seeds: []uint64{1}})
	if err != nil {
		t.Fatal(err)
	}
	got := countBy(out.Summary, func(l metrics.Labels) string { return l.Replicas + "/" + l.Loss + "/" + l.N })
	want := map[string]int{"4/0/100": 1, "4/0.1/100": 1, "8/0/100": 1, "8/0.1/100": 1}
	if len(got) != len(want) {
		t.Fatalf("runs by replicas/loss/n %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("runs by replicas/loss/n %v, want %v", got, want)
		}
	}
}

// §12.1: every key and value of a sweep is checked, and every point must
// pass every config rule; the error names the point.
func TestSweepRejects(t *testing.T) {
	smoke := smokeSource(t)
	listdoc := kindConfig(t, "listdoc", recordMix)
	tests := []struct{ name, src, msg string }{
		{"unknown key", withSweep(smoke, "  replica: [4]\n"), "replica"},
		{"empty list", withSweep(smoke, "  replicas: []\n"), "replicas"},
		{"same value twice", withSweep(smoke, "  loss: [0.1, 0.10]\n"), "twice"},
		{"bad value", withSweep(smoke, "  replicas: [four]\n"), "four"},
		{"bad duration", withSweep(smoke, "  max_skew: [5]\n"), "max_skew"},
		{"point breaks a rule", withSweep(smoke, "  loss: [0, 1.5]\n"), "sweep point loss=1.5"},
		{"negative buffer", withSweep(smoke, "  delta_buffer_max_bytes: [-1]\n"), "delta_buffer_max_bytes"},
		{"counter has no removing op", withSweep(smoke, "  delete_ratio: [0.2]\n"), "removing"},
		{"ratio above 1", withSweep(listdoc, "  delete_ratio: [1.5]\n"), "delete_ratio"},
		{"ratios above 1 together", withSweep(listdoc, "  delete_ratio: [0.6]\n  move_ratio: [0.6]\n"), "more than 1"},
		{"set has no move op", withSweep(kindConfig(t, "orset", "add: 2, remove: 1"), "  move_ratio: [0.1]\n"), "move"},
		{"granularity without baseline", withSweep(smoke, "  granularity: [record]\n"), "baseline"},
		{"skew without baseline", withSweep(smoke, "  max_skew: [1s]\n"), "baseline"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := experiment.Load(strings.NewReader(tt.src))
			if !errors.Is(err, experiment.ErrConfig) || !strings.Contains(err.Error(), tt.msg) {
				t.Fatalf("Load = %v, want ErrConfig mentioning %q", err, tt.msg)
			}
		})
	}
}

// §12.1: a key that does not apply to a kind or mode leaves its column
// empty, so its values give one run, not one per value; the baseline runs
// only in state mode. The progress callback sees every run once.
func TestSweepRunsOnce(t *testing.T) {
	c := load(t, withSweep(strings.Replace(smokeSource(t), "mode: [state]", "mode: [state, delta]", 1),
		"  delta_buffer_max_bytes: [0, 64]\n"))
	var calls []int
	out, err := experiment.Sweep(c, experiment.SweepOptions{
		Seeds:    []uint64{1, 2},
		Workers:  3,
		Progress: func(done, total int) { calls = append(calls, done, total) },
	})
	if err != nil {
		t.Fatal(err)
	}
	got := countBy(out.Summary, func(l metrics.Labels) string { return l.Mode + "/" + l.BufferMax })
	want := map[string]int{"state/": 2, "delta/0": 2, "delta/64": 2}
	if len(got) != len(want) || got["state/"] != 2 || got["delta/0"] != 2 || got["delta/64"] != 2 {
		t.Fatalf("runs by mode/buffer_max %v, want %v", got, want)
	}
	for i := 0; i < len(calls); i += 2 {
		if calls[i] != i/2+1 || calls[i+1] != 6 {
			t.Fatalf("progress calls %v, want 1..6 of 6", calls)
		}
	}
	if len(calls) != 12 {
		t.Fatalf("progress calls %v, want 1..6 of 6", calls)
	}

	src := withBaseline(withKind(t, smokeSource(t), "listdoc, baseline", recordMix), "record", "0s")
	src = strings.Replace(src, "mode: [state]", "mode: [state, delta]", 1)
	c = load(t, withSweep(src, "  granularity: [document, record]\n"))
	out, err = experiment.Sweep(c, experiment.SweepOptions{Seeds: []uint64{1}})
	if err != nil {
		t.Fatal(err)
	}
	got = countBy(out.Summary, func(l metrics.Labels) string { return l.Kind + "/" + l.Mode + "/" + l.Granularity })
	want = map[string]int{"listdoc/state/": 1, "listdoc/delta/": 1, "baseline/state/document": 1, "baseline/state/record": 1}
	if len(got) != len(want) {
		t.Fatalf("runs by kind/mode/granularity %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("runs by kind/mode/granularity %v, want %v", got, want)
		}
	}
}

// opShares returns the share of every op kind in a trace.
func opShares(ops []workload.Op) map[workload.OpKind]float64 {
	s := map[workload.OpKind]float64{}
	for _, op := range ops {
		s[op.Kind] += 1 / float64(len(ops))
	}
	return s
}

// §12.1: delete_ratio and move_ratio give the removing and the move ops of
// every kind's mix that share of the trace, the other ops the rest in
// their written proportions, and the rows of the point carry the ratios.
func TestSweepRatios(t *testing.T) {
	// 800 ops: 3σ of a share near 0.5 is about 0.053.
	const tol = 0.06
	near := func(t *testing.T, name string, got, want float64) {
		t.Helper()
		if math.Abs(got-want) > tol {
			t.Errorf("%s share %v, want %v ± %v", name, got, want, tol)
		}
	}
	two := strings.Replace(kindConfig(t, "orset", "add: 1, remove: 1, insert: 3, delete_at: 1, move: 1"), "kind: [orset]", "kind: [orset, rga]", 1)
	for _, r := range []float64{0, 0.3, 1} {
		c := load(t, withSweep(two, "  delete_ratio: ["+strconv.FormatFloat(r, 'f', -1, 64)+"]\n"))
		set := opShares(trace(t, c, "orset", 1))
		near(t, "orset remove", set[workload.OpRemove], r)
		list := opShares(trace(t, c, "rga", 1))
		near(t, "rga delete_at", list[workload.OpDeleteAt], r)
		// insert:move stays 3:1 in the rest.
		near(t, "rga insert", list[workload.OpInsert], (1-r)*0.75)
		near(t, "rga move", list[workload.OpMove], (1-r)*0.25)
		if r == 0 && set[workload.OpRemove] != 0 || r == 1 && set[workload.OpAdd] != 0 {
			t.Errorf("delete_ratio %v: orset shares %v", r, set)
		}
	}
	c := load(t, withSweep(kindConfig(t, "rga", "insert: 3, delete_at: 1, move: 1"), "  delete_ratio: [0.2]\n  move_ratio: [0.5]\n"))
	list := opShares(trace(t, c, "rga", 1))
	near(t, "insert", list[workload.OpInsert], 0.3)
	near(t, "delete_at", list[workload.OpDeleteAt], 0.2)
	near(t, "move", list[workload.OpMove], 0.5)
	out, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range out.Summary {
		if r.DeleteRatio != "0.2" || r.MoveRatio != "0.5" {
			t.Fatalf("row with delete_ratio %q and move_ratio %q, want 0.2 and 0.5", r.DeleteRatio, r.MoveRatio)
		}
	}
	plain, err := experiment.RunSeed(load(t, kindConfig(t, "rga", "insert: 3, delete_at: 1, move: 1")), 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range plain.Summary {
		if r.DeleteRatio != "" || r.MoveRatio != "" {
			t.Fatalf("row of a config without ratios has delete_ratio %q, move_ratio %q", r.DeleteRatio, r.MoveRatio)
		}
	}
}

// writeSweep runs a sweep and writes its files into a new directory.
func writeSweep(t *testing.T, c *experiment.Config, opt experiment.SweepOptions) string {
	t.Helper()
	out, err := experiment.Sweep(c, opt)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := out.WriteSweepFiles(dir); err != nil {
		t.Fatal(err)
	}
	return dir
}

// T16 for sweeps: the files do not depend on the number of workers (§12).
func TestSweepWorkersDeterminism(t *testing.T) {
	c := load(t, withSweep(faultySmoke(t), "  replicas: [4, 8]\n"))
	c.Mode = []string{"state", "delta", "op"}
	c.Seeds = 3
	one := writeSweep(t, c, experiment.SweepOptions{Workers: 1})
	four := writeSweep(t, c, experiment.SweepOptions{Workers: 4})
	for _, name := range []string{experiment.SummaryFile, experiment.SeriesFile, experiment.AggregateFile} {
		a, b := mustRead(t, filepath.Join(one, name)), mustRead(t, filepath.Join(four, name))
		if !bytes.Equal(a, b) {
			t.Errorf("%s differs between 1 and 4 workers", name)
		}
	}
	seeds := map[uint64]bool{}
	for _, r := range readSummary(t, one) {
		seeds[r.Seed] = true
	}
	if len(seeds) != 3 || !seeds[1] || !seeds[3] {
		t.Errorf("seeds %v, want 1..3 from the config", seeds)
	}
}

func readSummary(t *testing.T, dir string) []metrics.Row {
	t.Helper()
	rows, err := metrics.ReadCSV(bytes.NewReader(mustRead(t, filepath.Join(dir, experiment.SummaryFile))))
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// The T5.1 criterion: recomputing the mean ± 95% CI from summary.csv gives
// the numbers of aggregate.csv. The recomputation here is independent of
// Aggregate: it reads the file as plain CSV and takes t(0.975, k−1) from
// its closed forms for k ≤ 3. The report computes from the CSV through
// Aggregate, which must give aggregate.csv byte for byte.
func TestAggregateRecomputedFromCSV(t *testing.T) {
	c := load(t, faultySmoke(t))
	c.Mode = []string{"state", "delta", "op"}
	c.Topology = []string{"star", "gossip"}
	c.Seeds = 3
	dir := writeSweep(t, c, experiment.SweepOptions{Workers: 2})

	tq := map[int]float64{1: math.Tan(0.475 * math.Pi), 2: math.Sqrt(2 * 0.95 * 0.95 / (1 - 0.95*0.95))}
	values := map[string][]float64{}
	recs := readCSVFile(t, filepath.Join(dir, experiment.SummaryFile))
	seed, metric, value := slices.Index(recs[0], "seed"), slices.Index(recs[0], "metric"), slices.Index(recs[0], "value")
	for _, r := range recs[1:] {
		key := strings.Join(append(r[:seed:seed], r[metric]), ",") // labels without seed, metric
		v, err := strconv.ParseFloat(r[value], 64)
		if err != nil {
			t.Fatal(err)
		}
		values[key] = append(values[key], v)
	}
	agg := readCSVFile(t, filepath.Join(dir, experiment.AggregateFile))
	if strings.Join(agg[0], ",") != metrics.AggregateHeader {
		t.Fatalf("aggregate header %q", agg[0])
	}
	if len(agg)-1 != len(values) {
		t.Fatalf("aggregate.csv has %d rows, summary.csv %d label sets", len(agg)-1, len(values))
	}
	eq := func(a, b float64) bool { return math.Abs(a-b) <= 1e-12*math.Max(1, math.Abs(b)) }
	seedsCol := slices.Index(agg[0], "seeds")
	for _, r := range agg[1:] {
		key := strings.Join(r[:seedsCol], ",")
		r := r[seedsCol:] // seeds, mean, ci95
		vals := values[key]
		k := len(vals)
		var sum float64
		for _, v := range vals {
			sum += v
		}
		mean := sum / float64(k)
		seeds, _ := strconv.Atoi(r[0])
		gotMean, _ := strconv.ParseFloat(r[1], 64)
		if seeds != k || !eq(gotMean, mean) {
			t.Fatalf("%s: seeds %d, mean %v; recomputed %d, %v", key, seeds, gotMean, k, mean)
		}
		if k == 1 {
			if r[2] != "" {
				t.Fatalf("%s: ci95 %q for one seed", key, r[2])
			}
			continue
		}
		var sq float64
		for _, v := range vals {
			sq += (v - mean) * (v - mean)
		}
		ci := tq[k-1] * math.Sqrt(sq/float64(k-1)) / math.Sqrt(float64(k))
		gotCI, err := strconv.ParseFloat(r[2], 64)
		if err != nil || !eq(gotCI, ci) {
			t.Fatalf("%s: ci95 %q, recomputed %v", key, r[2], ci)
		}
	}

	var again bytes.Buffer
	if err := metrics.WriteAggregateCSV(&again, experiment.Aggregate(readSummary(t, dir))); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(again.Bytes(), mustRead(t, filepath.Join(dir, experiment.AggregateFile))) {
		t.Fatal("aggregates of summary.csv differ from aggregate.csv")
	}
}

func readCSVFile(t *testing.T, path string) [][]string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	recs, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	return recs
}

// E0 (T18; full E0 is make verify): experiments/e0.yaml puts every kind in
// every mode and both topologies, the baseline in state mode only, and
// every run of a few seeds converges to its oracle.
func TestE0Config(t *testing.T) {
	c, err := experiment.LoadFile("../experiments/e0.yaml")
	if err != nil {
		t.Fatal(err)
	}
	seeds := []uint64{1, 2, 3}
	if testing.Short() {
		seeds = []uint64{1}
	}
	out, err := experiment.Sweep(c, experiment.SweepOptions{Seeds: seeds, Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	runs := countBy(out.Summary, func(l metrics.Labels) string { return l.Kind + "/" + l.Mode + "/" + l.Topo })
	// Seven kinds of the library in three modes, the baseline in one, two
	// topologies each.
	if len(runs) != (7*3+1)*2 {
		t.Fatalf("%d combinations, want %d: %v", len(runs), (7*3+1)*2, runs)
	}
	for _, r := range out.Summary {
		if r.Metric == "converged" && r.Value != 1 {
			t.Errorf("%s/%s/%s seed %d did not converge", r.Kind, r.Mode, r.Topo, r.Seed)
		}
	}
}
