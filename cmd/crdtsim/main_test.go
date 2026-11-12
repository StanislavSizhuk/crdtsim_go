package main

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/workload"
)

const smokeConfig = "../../experiments/e0-smoke.yaml"

// T0.1: `crdtsim version` prints the commit and the Go version of the build.
func TestVersionPrintsCommitAndGoVersion(t *testing.T) {
	saved := commit
	commit = "abc1234"
	t.Cleanup(func() { commit = saved })

	var stdout, stderr bytes.Buffer
	if code := run([]string{"version"}, &stdout, &stderr); code != exitOK {
		t.Fatalf("exit code = %d, want %d; stderr: %q", code, exitOK, stderr.String())
	}
	out := stdout.String()
	for _, want := range []string{"commit=abc1234", "go=" + runtime.Version()} {
		if !strings.Contains(out, want) {
			t.Errorf("version output %q does not contain %q", out, want)
		}
	}
}

// tech.md §12: exit code 0 is success and 2 is a config error, which covers
// a malformed command line.
func TestExitCodes(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want int
	}{
		{name: "no command", args: nil, want: exitConfig},
		{name: "unknown command", args: []string{"frobnicate"}, want: exitConfig},
		{name: "version with extra argument", args: []string{"version", "extra"}, want: exitConfig},
		{name: "help", args: []string{"help"}, want: exitOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if got := run(tt.args, &stdout, &stderr); got != tt.want {
				t.Errorf("run(%q) = %d, want %d", tt.args, got, tt.want)
			}
			if tt.want != exitOK && stderr.Len() == 0 {
				t.Errorf("run(%q) failed without a message on stderr", tt.args)
			}
		})
	}
}

// T0.3: run writes summary.csv, series.csv and a PNG and exits with 0.
func TestRunSmoke(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "smoke")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"run", "-config", smokeConfig, "-seed", "1", "-out", dir}, &stdout, &stderr); code != exitOK {
		t.Fatalf("exit code = %d, want %d; stderr: %s", code, exitOK, stderr.String())
	}
	for _, name := range []string{"summary.csv", "series.csv", "traffic.png"} {
		if fi, err := os.Stat(filepath.Join(dir, name)); err != nil || fi.Size() == 0 {
			t.Errorf("%s missing or empty: %v", name, err)
		}
	}
}

// tech.md §12: 1 runtime error, 2 config error, 3 no convergence.
func TestRunExitCodes(t *testing.T) {
	tmp := t.TempDir()
	smoke, err := os.ReadFile(smokeConfig)
	if err != nil {
		t.Fatal(err)
	}
	// Anti-entropy far beyond the heal timeout: replicas cannot converge.
	stuck := filepath.Join(tmp, "stuck.yaml")
	src := strings.Replace(string(smoke), "interval: 10s", "interval: 1000d", 1)
	if err := os.WriteFile(stuck, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	// A network that loses everything also in the heal phase: the heal
	// timeout ends the run.
	lossy := filepath.Join(tmp, "lossy.yaml")
	src = strings.Replace(string(smoke), "loss: 0\n", "loss: 1\n", 1)
	src = strings.Replace(src, "clean: true", "clean: false", 1)
	if err := os.WriteFile(lossy, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	notDir := filepath.Join(tmp, "file")
	if err := os.WriteFile(notDir, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		args []string
		want int
	}{
		{"no flags", []string{"run"}, exitConfig},
		{"no output", []string{"run", "-config", smokeConfig}, exitConfig},
		{"unknown flag", []string{"run", "-config", smokeConfig, "-out", tmp, "-x"}, exitConfig},
		{"extra argument", []string{"run", "-config", smokeConfig, "-out", tmp, "extra"}, exitConfig},
		{"missing config", []string{"run", "-config", filepath.Join(tmp, "none.yaml"), "-out", tmp}, exitConfig},
		{"output is a file", []string{"run", "-config", smokeConfig, "-out", notDir}, exitRuntime},
		{"no convergence", []string{"run", "-config", stuck, "-out", filepath.Join(tmp, "stuck")}, exitNoConvergence},
		{"heal timeout", []string{"run", "-config", lossy, "-out", filepath.Join(tmp, "lossy")}, exitNoConvergence},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if got := run(tt.args, &stdout, &stderr); got != tt.want {
				t.Errorf("exit code = %d, want %d; stderr: %s", got, tt.want, stderr.String())
			}
			if stderr.Len() == 0 {
				t.Error("failure without a message on stderr")
			}
		})
	}
	if _, err := os.Stat(filepath.Join(tmp, "stuck", "summary.csv")); err != nil {
		t.Errorf("rows of a run without convergence were not written: %v", err)
	}
}

// tech.md §12: trace writes the JSONL trace of a config for one seed; the
// same seed writes the same file, and the file reads back as a trace.
func TestTrace(t *testing.T) {
	dir := t.TempDir()
	write := func(name, seed string) []byte {
		t.Helper()
		path := filepath.Join(dir, name)
		var stdout, stderr bytes.Buffer
		if code := run([]string{"trace", "-config", smokeConfig, "-seed", seed, "-out", path}, &stdout, &stderr); code != exitOK {
			t.Fatalf("exit code = %d, want %d; stderr: %s", code, exitOK, stderr.String())
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	a, b, other := write("a.jsonl", "1"), write("b.jsonl", "1"), write("c.jsonl", "2")
	if !bytes.Equal(a, b) {
		t.Error("two traces of seed 1 differ")
	}
	if bytes.Equal(a, other) {
		t.Error("seeds 1 and 2 wrote the same trace")
	}
	ops, err := workload.ReadJSONL(bytes.NewReader(a))
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 8*100 {
		t.Errorf("trace has %d ops, want the smoke config's 8 × 100", len(ops))
	}
}

func TestTraceExitCodes(t *testing.T) {
	tmp := t.TempDir()
	tests := []struct {
		name string
		args []string
		want int
	}{
		{"no flags", []string{"trace"}, exitConfig},
		{"no output", []string{"trace", "-config", smokeConfig}, exitConfig},
		{"extra argument", []string{"trace", "-config", smokeConfig, "-out", filepath.Join(tmp, "t"), "x"}, exitConfig},
		{"missing config", []string{"trace", "-config", filepath.Join(tmp, "none.yaml"), "-out", filepath.Join(tmp, "t")}, exitConfig},
		{"output is a directory", []string{"trace", "-config", smokeConfig, "-out", tmp}, exitRuntime},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if got := run(tt.args, &stdout, &stderr); got != tt.want {
				t.Errorf("exit code = %d, want %d; stderr: %s", got, tt.want, stderr.String())
			}
			if stderr.Len() == 0 {
				t.Error("failure without a message on stderr")
			}
		})
	}
}

// writeConfig writes the smoke config with the replacements and extra
// lines into dir and returns its path.
func writeConfig(t *testing.T, dir, name string, extra string, repl ...string) string {
	t.Helper()
	smoke, err := os.ReadFile(smokeConfig)
	if err != nil {
		t.Fatal(err)
	}
	src := strings.NewReplacer(repl...).Replace(string(smoke)) + extra
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// tech.md §12: sweep runs every point with the seeds 1..seeds and writes
// summary.csv, series.csv and aggregate.csv; the files do not depend on
// -workers.
func TestSweepCommand(t *testing.T) {
	tmp := t.TempDir()
	cfg := writeConfig(t, tmp, "sweep.yaml", "sweep:\n  replicas: [4, 8]\n", "seeds: 1", "seeds: 2")
	files := map[string][]byte{}
	for _, workers := range []string{"1", "3"} {
		dir := filepath.Join(tmp, "w"+workers)
		var stdout, stderr bytes.Buffer
		if code := run([]string{"sweep", "-config", cfg, "-out", dir, "-workers", workers}, &stdout, &stderr); code != exitOK {
			t.Fatalf("exit code = %d, want %d; stderr: %s", code, exitOK, stderr.String())
		}
		for _, name := range []string{"summary.csv", "series.csv", "aggregate.csv"} {
			data, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil || len(data) == 0 {
				t.Fatalf("%s missing or empty: %v", name, err)
			}
			if prev, ok := files[name]; ok && !bytes.Equal(prev, data) {
				t.Errorf("%s differs between -workers 1 and 3", name)
			}
			files[name] = data
		}
	}
	// Two points, one combination each, two seeds: four runs.
	if got := strings.Count(string(files["summary.csv"]), ",converged,"); got != 4 {
		t.Errorf("summary.csv has %d converged rows, want 4", got)
	}
	if !strings.Contains(string(files["aggregate.csv"]), ",converged,2,1,0\n") {
		t.Errorf("aggregate.csv has no converged row with 2 seeds and mean 1:\n%s", files["aggregate.csv"])
	}
}

// tech.md §12: verify runs a config with -seeds replacing its seeds and
// writes summary.csv and aggregate.csv, whose converged rows are the
// pass/fail table; no series.
func TestVerifyCommand(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "e0")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"verify", "-config", smokeConfig, "-seeds", "3", "-out", dir, "-workers", "2"}, &stdout, &stderr); code != exitOK {
		t.Fatalf("exit code = %d, want %d; stderr: %s", code, exitOK, stderr.String())
	}
	agg, err := os.ReadFile(filepath.Join(dir, "aggregate.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(agg), "e0-smoke,gcounter,state,gossip,,8,100,0,0,,,,,,,converged,3,1,0\n") {
		t.Errorf("aggregate.csv has no passing converged row of 3 seeds:\n%s", agg)
	}
	if _, err := os.Stat(filepath.Join(dir, "series.csv")); !os.IsNotExist(err) {
		t.Errorf("verify wrote series.csv: %v", err)
	}
}

// Exit codes of sweep and verify (§12): flag and config errors give 2, a
// run without convergence 3 with its rows written.
func TestSweepExitCodes(t *testing.T) {
	tmp := t.TempDir()
	stuck := writeConfig(t, tmp, "stuck.yaml", "", "interval: 10s", "interval: 1000d")
	badPoint := writeConfig(t, tmp, "bad.yaml", "sweep:\n  loss: [0, 2]\n")
	out := filepath.Join(tmp, "out")
	tests := []struct {
		name string
		args []string
		want int
	}{
		{"no output", []string{"sweep", "-config", smokeConfig}, exitConfig},
		{"no config", []string{"sweep", "-out", out}, exitConfig},
		{"zero workers", []string{"sweep", "-config", smokeConfig, "-out", out, "-workers", "0"}, exitConfig},
		{"extra argument", []string{"sweep", "-config", smokeConfig, "-out", out, "x"}, exitConfig},
		{"seeds is a verify flag", []string{"sweep", "-config", smokeConfig, "-out", out, "-seeds", "2"}, exitConfig},
		{"bad sweep point", []string{"sweep", "-config", badPoint, "-out", out}, exitConfig},
		{"negative seeds", []string{"verify", "-config", smokeConfig, "-out", out, "-seeds", "-1"}, exitConfig},
		{"missing default config", []string{"verify", "-out", out}, exitConfig},
		{"no convergence", []string{"sweep", "-config", stuck, "-out", filepath.Join(tmp, "stuck")}, exitNoConvergence},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if got := run(tt.args, &stdout, &stderr); got != tt.want {
				t.Errorf("exit code = %d, want %d; stderr: %s", got, tt.want, stderr.String())
			}
			if stderr.Len() == 0 {
				t.Error("failure without a message on stderr")
			}
		})
	}
	for _, name := range []string{"summary.csv", "aggregate.csv"} {
		if _, err := os.Stat(filepath.Join(tmp, "stuck", name)); err != nil {
			t.Errorf("%s of a sweep without convergence was not written: %v", name, err)
		}
	}
}

// tech.md §12: trace -kind picks the kind whose trace to write; a kind
// outside the config is a config error.
func TestTraceKind(t *testing.T) {
	tmp := t.TempDir()
	cfg := writeConfig(t, tmp, "two.yaml", "", "kind: [gcounter]", "kind: [gcounter, pncounter]", "mix: {inc: 1}", "mix: {inc: 1, dec: 1}")
	decs := map[string]int{}
	for _, kind := range []string{"gcounter", "pncounter"} {
		path := filepath.Join(tmp, kind+".jsonl")
		var stdout, stderr bytes.Buffer
		if code := run([]string{"trace", "-config", cfg, "-kind", kind, "-out", path}, &stdout, &stderr); code != exitOK {
			t.Fatalf("%s: exit code = %d; stderr: %s", kind, code, stderr.String())
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		decs[kind] = strings.Count(string(data), `"kind":"dec"`)
	}
	if decs["gcounter"] != 0 || decs["pncounter"] == 0 {
		t.Errorf("dec ops by kind %v, want none for gcounter", decs)
	}
	var stdout, stderr bytes.Buffer
	if code := run([]string{"trace", "-config", cfg, "-kind", "orset", "-out", filepath.Join(tmp, "x")}, &stdout, &stderr); code != exitConfig {
		t.Errorf("kind outside the config: exit code = %d, want %d", code, exitConfig)
	}
}

// tech.md §12: report writes the HTML and the PNG charts of a results
// directory; 2 for flag and config errors, 1 for other errors.
func TestReportCommand(t *testing.T) {
	tmp := t.TempDir()
	cfg := writeConfig(t, tmp, "e.yaml", `report:
  charts:
    - {id: traffic, metric: traffic_bytes, x: replicas, title: Трафік, x_label: Реплік, y_label: "Трафік, Б"}
`, "seeds: 1", "seeds: 2", "replicas: 8", "replicas: 4")
	results := filepath.Join(tmp, "results")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"sweep", "-config", cfg, "-out", filepath.Join(results, "e1")}, &stdout, &stderr); code != exitOK {
		t.Fatalf("sweep: exit code %d; stderr: %s", code, stderr.String())
	}
	if err := os.Rename(cfg, filepath.Join(results, "e1", "e1.yaml")); err != nil {
		t.Fatal(err)
	}
	html, fig := filepath.Join(tmp, "report.html"), filepath.Join(tmp, "fig")
	if code := run([]string{"report", "-in", results, "-html", html, "-png", fig}, &stdout, &stderr); code != exitOK {
		t.Fatalf("report: exit code %d; stderr: %s", code, stderr.String())
	}
	for _, path := range []string{html, filepath.Join(fig, "e1-traffic.png")} {
		if fi, err := os.Stat(path); err != nil || fi.Size() == 0 {
			t.Errorf("%s missing or empty: %v", path, err)
		}
	}
	badDir := filepath.Join(tmp, "bad")
	if err := os.MkdirAll(filepath.Join(badDir, "e1"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"summary.csv"} {
		if err := os.WriteFile(filepath.Join(badDir, "e1", name), mustReadFile(t, filepath.Join(results, "e1", name)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(badDir, "e1", "e1.yaml"), []byte("name: x\nsurprise: 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		args []string
		want int
	}{
		{"no flags", []string{"report"}, exitConfig},
		{"no html", []string{"report", "-in", results}, exitConfig},
		{"extra argument", []string{"report", "-in", results, "-html", html, "x"}, exitConfig},
		{"missing input", []string{"report", "-in", filepath.Join(tmp, "none"), "-html", html}, exitRuntime},
		{"bad config in input", []string{"report", "-in", badDir, "-html", html}, exitConfig},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if got := run(tt.args, &stdout, &stderr); got != tt.want {
				t.Errorf("exit code = %d, want %d; stderr: %s", got, tt.want, stderr.String())
			}
		})
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// tech.md §12: benchcsv turns go test -bench output into bench.csv; a parse
// or flag error exits with 2, a file error with 1.
func TestBenchCSVCommand(t *testing.T) {
	tmp := t.TempDir()
	in := filepath.Join(tmp, "bench.txt")
	out := `goos: linux
pkg: github.com/StanislavSizhuk/crdtsim/crdt/rga
BenchmarkJoinFull/n=100 	 100	 5000 ns/op	 64 B/op	 2 allocs/op
PASS
`
	if err := os.WriteFile(in, []byte(out), 0o644); err != nil {
		t.Fatal(err)
	}
	csvPath := filepath.Join(tmp, "bench.csv")
	var stdout, stderr bytes.Buffer
	if code := run([]string{"benchcsv", "-in", in, "-out", csvPath}, &stdout, &stderr); code != exitOK {
		t.Fatalf("exit code %d; stderr: %s", code, stderr.String())
	}
	got := string(mustReadFile(t, csvPath))
	if !strings.Contains(got, "e6,rga,,,join_full,,100,,,,,,,,,1,,ns_op,5000\n") {
		t.Errorf("bench.csv:\n%s", got)
	}
	bad := filepath.Join(tmp, "bad.txt")
	if err := os.WriteFile(bad, []byte("BenchmarkJoinFull/n=100 	 100	 5000 ns/op	 64 B/op	 2 allocs/op\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(tmp, "empty.txt")
	if err := os.WriteFile(empty, []byte("PASS\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		args []string
		want int
	}{
		{"no flags", []string{"benchcsv"}, exitConfig},
		{"empty exp", []string{"benchcsv", "-in", in, "-out", csvPath, "-exp", ""}, exitConfig},
		{"missing input", []string{"benchcsv", "-in", filepath.Join(tmp, "none"), "-out", csvPath}, exitRuntime},
		{"benchmark before pkg", []string{"benchcsv", "-in", bad, "-out", csvPath}, exitConfig},
		{"no results", []string{"benchcsv", "-in", empty, "-out", csvPath}, exitConfig},
		{"output is a directory", []string{"benchcsv", "-in", in, "-out", tmp}, exitRuntime},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if got := run(tt.args, &stdout, &stderr); got != tt.want {
				t.Errorf("exit code = %d, want %d; stderr: %s", got, tt.want, stderr.String())
			}
		})
	}
}
