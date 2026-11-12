package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"

	"github.com/StanislavSizhuk/crdtsim/experiment"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// commit is the VCS revision of the build. The Docker build stage sets it with
// -ldflags "-X main.commit=<sha>" because .git is not in the build context.
var commit = "unknown"

// Exit codes from tech.md §12.
const (
	exitOK            = 0
	exitRuntime       = 1
	exitConfig        = 2
	exitNoConvergence = 3
)

const usageText = `usage: crdtsim <command> [flags]

commands:
  run      run every kind × mode × topology of a config with one seed
  trace    write the JSONL workload trace of a config for one seed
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
	case "run":
		return runRun(args[1:], stdout, stderr)
	case "trace":
		return runTrace(args[1:], stdout, stderr)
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

// runRun executes one seed of a config and writes summary.csv, series.csv
// and traffic.png. Rows of runs that did not converge are written too, so the
// failure can be inspected, and the exit code is 3.
func runRun(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "experiment config `file` (YAML)")
	seed := fs.Uint64("seed", 1, "seed of the run")
	out := fs.String("out", "", "output `directory`")
	if err := fs.Parse(args); err != nil {
		return exitConfig
	}
	if *cfgPath == "" || *out == "" || fs.NArg() > 0 {
		fmt.Fprintln(stderr, "usage: crdtsim run -config <file> [-seed <n>] -out <directory>")
		return exitConfig
	}
	cfg, err := experiment.LoadFile(*cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "crdtsim run: %v\n", err)
		return exitConfig
	}
	res, runErr := experiment.RunSeed(cfg, *seed)
	if runErr != nil && !errors.Is(runErr, experiment.ErrNoConvergence) {
		fmt.Fprintf(stderr, "crdtsim run: %v\n", runErr)
		return exitRuntime
	}
	if err := res.WriteFiles(*out); err != nil {
		fmt.Fprintf(stderr, "crdtsim run: %v\n", err)
		return exitRuntime
	}
	if runErr != nil {
		fmt.Fprintf(stderr, "crdtsim run: %v\n", runErr)
		return exitNoConvergence
	}
	fmt.Fprintf(stdout, "crdtsim run: %s seed %d: %d summary rows, %d series rows in %s\n",
		cfg.Name, *seed, len(res.Summary), len(res.Series), *out)
	return exitOK
}

// runTrace writes the JSONL trace of a config for one seed and kind
// (tech.md §7, §12): the ops every run of that kind and seed executes, in a
// form other CRDT libraries can replay.
func runTrace(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("trace", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "experiment config `file` (YAML)")
	seed := fs.Uint64("seed", 1, "seed of the trace")
	kind := fs.String("kind", "", "kind whose trace to write (default: the first kind of the config)")
	out := fs.String("out", "", "output `file` (JSON Lines)")
	if err := fs.Parse(args); err != nil {
		return exitConfig
	}
	if *cfgPath == "" || *out == "" || fs.NArg() > 0 {
		fmt.Fprintln(stderr, "usage: crdtsim trace -config <file> [-seed <n>] [-kind <name>] -out <file>")
		return exitConfig
	}
	cfg, err := experiment.LoadFile(*cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "crdtsim trace: %v\n", err)
		return exitConfig
	}
	if *kind == "" {
		*kind = cfg.Kind[0]
	}
	ops, err := experiment.Trace(cfg, *kind, *seed)
	if err != nil {
		fmt.Fprintf(stderr, "crdtsim trace: %v\n", err)
		return exitConfig
	}
	if err := writeTrace(*out, ops); err != nil {
		fmt.Fprintf(stderr, "crdtsim trace: %v\n", err)
		return exitRuntime
	}
	fmt.Fprintf(stdout, "crdtsim trace: %s kind %s seed %d: %d ops in %s\n", cfg.Name, *kind, *seed, len(ops), *out)
	return exitOK
}

func writeTrace(path string, ops []workload.Op) (err error) {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := f.Close(); err == nil {
			err = cerr
		}
	}()
	return workload.WriteJSONL(f, ops)
}
