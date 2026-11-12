package experiment_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/experiment"
	"github.com/StanislavSizhuk/crdtsim/metrics"
)

// benchOutput imitates make bench: every M6 benchmark of every kind at
// every size, runs times, with the names of the bench_test.go files.
func benchOutput(runs int) string {
	var b strings.Builder
	benches := []string{"JoinFull", "JoinDelta", "ApplyOp", "MarshalBinary", "UnmarshalBinary"}
	for _, kind := range []string{"gcounter", "pncounter", "lwwreg", "orset", "ormap", "rga", "listdoc"} {
		fmt.Fprintf(&b, "pkg: github.com/StanislavSizhuk/crdtsim/crdt/%s\n", kind)
		for _, bench := range benches {
			for i, n := range []int{100, 1_000, 10_000, 100_000} {
				for r := range runs {
					fmt.Fprintf(&b, "Benchmark%s/n=%d \t 1000\t %d ns/op\t %d B/op\t %d allocs/op\n", bench, n, (i+1)*100+r, n, i)
				}
			}
		}
		b.WriteString("PASS\n")
	}
	b.WriteString("pkg: github.com/StanislavSizhuk/crdtsim/baseline\n")
	for _, bench := range []string{"JoinFull", "JoinDelta", "MarshalBinary", "UnmarshalBinary"} {
		for _, g := range []string{"document", "record"} {
			for _, n := range []int{100, 1_000} {
				for r := range runs {
					fmt.Fprintf(&b, "Benchmark%s/%s/n=%d \t 100\t %d ns/op\t 10 B/op\t 1 allocs/op\n", bench, g, n, 500+r)
				}
			}
		}
	}
	return b.String()
}

// benchDir writes a results directory with e6/bench.csv of benchOutput and
// a copy of experiments/e6.yaml, as make exp-final does.
func benchDir(t *testing.T) string {
	t.Helper()
	rows, err := metrics.ParseBench(strings.NewReader(benchOutput(3)), "e6")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	dir := filepath.Join(root, "e6")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := metrics.WriteCSV(&buf, rows); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, experiment.BenchFile), buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "e6.yaml"), mustRead(t, "../experiments/e6.yaml"), 0o644); err != nil {
		t.Fatal(err)
	}
	return root
}

// T5.3: bench.csv is a report section like summary.csv: experiments/e6.yaml
// draws every chart from the benchmarks of make bench, and the table holds
// ns_op, b_op and allocs_op of every kind, benchmark and size.
func TestReportBench(t *testing.T) {
	root := benchDir(t)
	htmlPath, figs := filepath.Join(root, "report.html"), filepath.Join(root, "fig")
	if err := experiment.Report(root, htmlPath, figs); err != nil {
		t.Fatal(err)
	}
	html := string(mustRead(t, htmlPath))
	for _, want := range []string{
		"<th>операція</th>", "<th>ns_op</th><th>b_op</th><th>allocs_op</th>",
		"Join(повний, повний)", "Join(стан, дельта)", "baseline LWW", "запис",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("report has no %q", want)
		}
	}
	if strings.Contains(html, "Збіжність") {
		t.Error("benchmarks got a convergence table")
	}
	c, err := experiment.LoadBench(bytes.NewReader(mustRead(t, "../experiments/e6.yaml")))
	if err != nil {
		t.Fatal(err)
	}
	for _, ch := range c.Report.Charts {
		if _, err := os.Stat(filepath.Join(figs, "e6-"+ch.ID+".png")); err != nil {
			t.Errorf("chart %s: %v", ch.ID, err)
		}
	}
}

// A benchmark config has only name, description and report; a directory
// with both rows files is ambiguous.
func TestLoadBenchRejects(t *testing.T) {
	for name, src := range map[string]string{
		"run key":     "name: e6\nkind: [orset]\n",
		"no name":     "description: x\n",
		"bad chart":   "name: e6\nreport:\n  charts:\n    - {id: a, metric: ns_op, x: kind, title: t, x_label: x, y_label: y}\n",
		"not a yaml":  "name: [e6\n",
		"unknown key": "name: e6\nreprot: {}\n",
	} {
		if _, err := experiment.LoadBench(strings.NewReader(src)); !errors.Is(err, experiment.ErrConfig) {
			t.Errorf("%s: LoadBench = %v, want ErrConfig", name, err)
		}
	}
	root := benchDir(t)
	if err := os.WriteFile(filepath.Join(root, "e6", experiment.SummaryFile), []byte(metrics.Header+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := experiment.Report(root, filepath.Join(root, "r.html"), ""); err == nil || !strings.Contains(err.Error(), "both") {
		t.Errorf("Report of a directory with both files = %v, want an error", err)
	}
}
