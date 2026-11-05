package main

import (
	"fmt"
	"io"
	"os"
	"runtime"
)

// commit is the VCS revision of the build. The Docker build stage sets it with
// -ldflags "-X main.commit=<sha>" because .git is not in the build context.
var commit = "unknown"

// Exit codes from tech.md §12.
const (
	exitOK     = 0
	exitConfig = 2
)

const usageText = `usage: crdtsim <command> [flags]

commands:
  version  print the commit and the Go version of this build
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run executes one command and returns the process exit code. It takes the
// streams as arguments so tests can drive the CLI without a subprocess.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usageText)
		return exitConfig
	}
	switch args[0] {
	case "version":
		return runVersion(args[1:], stdout, stderr)
	case "help", "-h", "-help", "--help":
		fmt.Fprint(stdout, usageText)
		return exitOK
	default:
		fmt.Fprintf(stderr, "crdtsim: unknown command %q\n\n%s", args[0], usageText)
		return exitConfig
	}
}

// runVersion prints the commit and the toolchain version, which identify the
// image a result came from (tech.md §15.6).
func runVersion(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		fmt.Fprintf(stderr, "crdtsim version: unexpected arguments %q\n", args)
		return exitConfig
	}
	fmt.Fprintf(stdout, "crdtsim commit=%s go=%s platform=%s/%s\n",
		commit, runtime.Version(), runtime.GOOS, runtime.GOARCH)
	return exitOK
}
