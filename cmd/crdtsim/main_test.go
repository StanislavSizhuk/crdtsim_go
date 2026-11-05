package main

import (
	"bytes"
	"runtime"
	"strings"
	"testing"
)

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
