package main

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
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
