package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"

	"github.com/StanislavSizhuk/crdtsim/experiment"
	"github.com/StanislavSizhuk/crdtsim/metrics"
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
  run      run every sweep point × kind × mode × topology of a config with one seed
  sweep    run every sweep point × kind × mode × topology of a config with every seed
  verify   run the E0 correctness config with many seeds
  report   write the HTML report and the PNG charts of a results directory
  trace    write the JSONL workload trace of a config for one seed and kind
  benchcsv convert go test -bench -benchmem output into bench.csv
  version  print the commit and the Go version of this build
`

// defaultE0 is the config verify runs (tech.md §12).
const defaultE0 = "experiments/e0.yaml"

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
	case "sweep":
		return runSweep("sweep", args[1:], stdout, stderr)
	case "verify":
		return runSweep("verify", args[1:], stdout, stderr)
	case "report":
		return runReport(args[1:], stdout, stderr)
	case "trace":
		return runTrace(args[1:], stdout, stderr)
	case "benchcsv":
		return runBenchCSV(args[1:], stdout, stderr)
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

// runRun executes every sweep point of a config with one seed and writes summary.csv, series.csv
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
		if errors.Is(runErr, experiment.ErrConfig) {
			return exitConfig
		}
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

// runSweep executes sweep or verify (tech.md §12): every combination of
// the config with the seeds 1..seeds, written as summary.csv, series.csv
// and aggregate.csv. verify reads the E0 config by default, can replace its
// seed count and writes no series. Rows of runs that did not converge are written too, and
// the exit code is 3.
func runSweep(cmd string, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	defConfig, usage := "", "usage: crdtsim sweep -config <file> -out <directory> [-workers <n>]"
	if cmd == "verify" {
		defConfig, usage = defaultE0, "usage: crdtsim verify [-config <file>] [-seeds <n>] -out <directory> [-workers <n>]"
	}
	cfgPath := fs.String("config", defConfig, "experiment config `file` (YAML)")
	seeds := 0
	if cmd == "verify" {
		fs.IntVar(&seeds, "seeds", 0, "number of seeds, replacing the config's seeds when positive")
	}
	out := fs.String("out", "", "output `directory`")
	workers := fs.Int("workers", 1, "number of runs executed in parallel")
	if err := fs.Parse(args); err != nil {
		return exitConfig
	}
	if *cfgPath == "" || *out == "" || fs.NArg() > 0 || *workers < 1 || seeds < 0 {
		fmt.Fprintln(stderr, usage)
		return exitConfig
	}
	cfg, err := experiment.LoadFile(*cfgPath)
	if err != nil {
		fmt.Fprintf(stderr, "crdtsim %s: %v\n", cmd, err)
		return exitConfig
	}
	if seeds > 0 {
		cfg.Seeds = seeds
	}
	res, runErr := experiment.Sweep(cfg, experiment.SweepOptions{
		Workers:  *workers,
		Progress: progressPrinter(stderr, "crdtsim "+cmd),
	})
	if runErr != nil && !errors.Is(runErr, experiment.ErrNoConvergence) {
		fmt.Fprintf(stderr, "crdtsim %s: %v\n", cmd, runErr)
		if errors.Is(runErr, experiment.ErrConfig) {
			return exitConfig
		}
		return exitRuntime
	}
	write := res.WriteSweepFiles
	if cmd == "verify" {
		write = res.WriteVerifyFiles
	}
	if err := write(*out); err != nil {
		fmt.Fprintf(stderr, "crdtsim %s: %v\n", cmd, err)
		return exitRuntime
	}
	if runErr != nil {
		fmt.Fprintf(stderr, "crdtsim %s: %v\n", cmd, runErr)
		return exitNoConvergence
	}
	series := fmt.Sprintf(", %d series rows", len(res.Series))
	if cmd == "verify" {
		series = ""
	}
	fmt.Fprintf(stdout, "crdtsim %s: %s, %d seeds: %d summary rows%s in %s\n",
		cmd, cfg.Name, cfg.Seeds, len(res.Summary), series, *out)
	return exitOK
}

// runReport writes the HTML report of a results directory and its charts
// as PNG files (tech.md §12.2). An invalid config in the directory is a
// config error, anything else a runtime error.
func runReport(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("report", flag.ContinueOnError)
	fs.SetOutput(stderr)
	in := fs.String("in", "", "results `directory`, one subdirectory per experiment")
	html := fs.String("html", "", "output HTML `file`")
	png := fs.String("png", "", "output `directory` of the PNG charts (optional)")
	if err := fs.Parse(args); err != nil {
		return exitConfig
	}
	if *in == "" || *html == "" || fs.NArg() > 0 {
		fmt.Fprintln(stderr, "usage: crdtsim report -in <directory> -html <file> [-png <directory>]")
		return exitConfig
	}
	if err := experiment.Report(*in, *html, *png); err != nil {
		fmt.Fprintf(stderr, "crdtsim report: %v\n", err)
		if errors.Is(err, experiment.ErrConfig) {
			return exitConfig
		}
		return exitRuntime
	}
	fmt.Fprintf(stdout, "crdtsim report: %s\n", *html)
	return exitOK
}

// progressPrinter reports every 5% of finished runs on w, so a sweep that
// takes hours shows that it moves.
func progressPrinter(w io.Writer, prefix string) func(done, total int) {
	last := -1
	return func(done, total int) {
		if step := done * 20 / total; step != last {
			last = step
			fmt.Fprintf(w, "%s: %d/%d runs\n", prefix, done, total)
		}
	}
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

// runBenchCSV converts the output of go test -bench -benchmem into
// bench.csv (tech.md §10), so E6 is aggregated and reported like the other
// experiments. A parse or flag error exits with 2, a file error with 1.
func runBenchCSV(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("benchcsv", flag.ContinueOnError)
	fs.SetOutput(stderr)
	in := fs.String("in", "", "go test -bench output `file`")
	out := fs.String("out", "", "output `file` (bench.csv)")
	exp := fs.String("exp", "e6", "value of the exp column")
	if err := fs.Parse(args); err != nil {
		return exitConfig
	}
	if *in == "" || *out == "" || *exp == "" || fs.NArg() > 0 {
		fmt.Fprintln(stderr, "usage: crdtsim benchcsv -in <file> -out <file> [-exp <name>]")
		return exitConfig
	}
	data, err := os.ReadFile(*in)
	if err != nil {
		fmt.Fprintf(stderr, "crdtsim benchcsv: %v\n", err)
		return exitRuntime
	}
	rows, err := metrics.ParseBench(bytes.NewReader(data), *exp)
	if err != nil {
		fmt.Fprintf(stderr, "crdtsim benchcsv: %s: %v\n", *in, err)
		return exitConfig
	}
	if len(rows) == 0 {
		fmt.Fprintf(stderr, "crdtsim benchcsv: %s has no benchmark results\n", *in)
		return exitConfig
	}
	var buf bytes.Buffer
	if err := metrics.WriteCSV(&buf, rows); err != nil {
		fmt.Fprintf(stderr, "crdtsim benchcsv: %v\n", err)
		return exitRuntime
	}
	if err := os.WriteFile(*out, buf.Bytes(), 0o644); err != nil {
		fmt.Fprintf(stderr, "crdtsim benchcsv: %v\n", err)
		return exitRuntime
	}
	fmt.Fprintf(stdout, "crdtsim benchcsv: %d rows in %s\n", len(rows), *out)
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
