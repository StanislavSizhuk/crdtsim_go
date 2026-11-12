package experiment

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/report"
	"github.com/StanislavSizhuk/crdtsim/sim"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// ErrNoConvergence is wrapped when a run ends without every device matching
// the oracle. The CLI maps it to exit code 3.
var ErrNoConvergence = errors.New("no convergence")

// Output holds the CSV rows of one or more runs.
type Output struct {
	Summary []metrics.Row
	Series  []metrics.Row
	Seeds   []uint64 // the seeds every combination ran, ascending
}

// File names in an output directory.
const (
	SummaryFile   = "summary.csv"
	SeriesFile    = "series.csv"
	AggregateFile = "aggregate.csv"
	SeedsFile     = "seeds.txt"
	TrafficPNG    = "traffic.png"
)

// trafficChart is the figure of a run directory: cumulative traffic over
// model time.
var trafficChart = report.Line{
	Metric: "traffic_bytes",
	Title:  "Накопичений трафік",
	X:      "Модельний час, хв",
	Y:      "Трафік, КіБ",
	XScale: 60_000,
	YScale: 1024,
}

// RunSeed runs every sweep point × kind × mode × topology combination of c
// with one seed: Sweep with that seed and one worker. Every mode of a kind
// gets the same trace, so modes are compared on the same operations.
func RunSeed(c *Config, seed uint64) (Output, error) {
	return Sweep(c, SweepOptions{Seeds: []uint64{seed}, Workers: 1})
}

// SweepOptions controls Sweep.
type SweepOptions struct {
	// Seeds of every combination; nil means 1..c.Seeds (tech.md §12.1).
	Seeds []uint64
	// Workers is the number of runs executed in parallel; below 1 means 1.
	Workers int
	// Progress, if not nil, is called by the goroutine that called Sweep
	// after every finished run.
	Progress func(done, total int)
}

// job is one run: a combination of a sweep point with one seed.
type job struct {
	p                *Config
	kind, mode, topo string
	labels           metrics.Labels // with the seed
}

// result is what a job returns.
type result struct {
	res sim.Result
	err error
}

// Sweep runs every sweep point × kind × mode × topology combination of c
// with every seed, in a pool of independent single-threaded runs. The rows
// do not depend on the number of workers: each run reads only its own
// config and seed, and the CSV writers sort. If some runs do not converge,
// it returns every row together with an error wrapping ErrNoConvergence;
// if a run fails, the error of the first failed run in combination order.
func Sweep(c *Config, opt SweepOptions) (Output, error) {
	seeds := opt.Seeds
	if seeds == nil {
		for s := range c.Seeds {
			seeds = append(seeds, uint64(s+1))
		}
	}
	jobs, err := c.jobs(seeds)
	if err != nil {
		return Output{}, fmt.Errorf("experiment: %w: %w", ErrConfig, err)
	}
	results := runJobs(jobs, max(opt.Workers, 1), opt.Progress)

	out := Output{Seeds: slices.Sorted(slices.Values(seeds))}
	var failed []string
	for i, j := range jobs {
		r := results[i]
		if r.err != nil {
			return Output{}, fmt.Errorf("experiment: %s seed %d: %w", j.name(), j.labels.Seed, r.err)
		}
		for _, p := range r.res.Summary {
			out.Summary = append(out.Summary, metrics.Row{Labels: j.labels, Point: p})
		}
		for _, p := range r.res.Series {
			if j.p.keepsSeries(p.Metric) {
				out.Series = append(out.Series, metrics.Row{Labels: j.labels, Point: p, Series: true})
			}
		}
		if !r.res.Converged {
			failed = append(failed, fmt.Sprintf("%s seed %d at %d ms", j.name(), j.labels.Seed, r.res.EndMs))
		}
	}
	if len(failed) > 0 {
		return out, fmt.Errorf("experiment: %w: %s", ErrNoConvergence, strings.Join(failed, ", "))
	}
	return out, nil
}

// name identifies the combination of a job in messages.
func (j job) name() string {
	n := j.kind + "/" + j.mode + "/" + j.topo
	if j.p.point != "" {
		n += " (" + j.p.point + ")"
	}
	return n
}

// jobs lists the runs of c in combination order, then seed order. A
// combination whose labels repeat those of an earlier one is the same run,
// because a key that does not apply to a kind or mode leaves its column
// empty, so it runs once; the baseline runs only in state mode (§12.1).
func (c *Config) jobs(seeds []uint64) ([]job, error) {
	pts, err := c.points()
	if err != nil {
		return nil, err
	}
	seen := map[metrics.Labels]bool{}
	var combos []job
	for _, p := range pts {
		for _, kind := range p.Kind {
			for _, mode := range p.Mode {
				if kindNames[kind] == crdt.KindBaselineLWW && modeNames[mode] != repl.ModeState {
					continue
				}
				for _, topo := range p.Topology {
					l := p.labels(kind, mode, topo)
					if seen[l] {
						continue
					}
					seen[l] = true
					combos = append(combos, job{p: p, kind: kind, mode: mode, topo: topo, labels: l})
				}
			}
		}
	}
	jobs := make([]job, 0, len(combos)*len(seeds))
	for _, cb := range combos {
		for _, s := range seeds {
			j := cb
			j.labels.Seed = s
			jobs = append(jobs, j)
		}
	}
	return jobs, nil
}

// runJobs executes the jobs on the given number of goroutines and returns
// their results by job index. Runs share no mutable state: each builds its
// own replicas, trace and streams from its config and seed.
func runJobs(jobs []job, workers int, progress func(done, total int)) []result {
	results := make([]result, len(jobs))
	next := make(chan int)
	done := make(chan struct{})
	var wg sync.WaitGroup
	for range min(workers, len(jobs)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				j := jobs[i]
				res, err := runCombination(j.p, j.kind, j.mode, j.topo, j.labels.Seed)
				results[i] = result{res: res, err: err}
				done <- struct{}{}
			}
		}()
	}
	go func() {
		for i := range jobs {
			next <- i
		}
		close(next)
		wg.Wait()
		close(done)
	}()
	n := 0
	for range done {
		n++
		if progress != nil {
			progress(n, len(jobs))
		}
	}
	return results
}

// labels are the CSV label columns of a combination of the point c, without
// the seed (tech.md §10).
func (c *Config) labels(kind, mode, topo string) metrics.Labels {
	return metrics.Labels{
		Exp: c.Name, Kind: kind, Mode: mode, Topo: topo,
		Replicas:    strconv.Itoa(c.Replicas),
		N:           strconv.Itoa(c.Workload.OpsPerReplica),
		Loss:        metrics.FormatValue(c.Network.Loss),
		Dup:         metrics.FormatValue(c.Network.Dup),
		OfflineMs:   c.offlineLabel(),
		DeleteRatio: c.deleteRatio.label(),
		MoveRatio:   c.moveRatio.label(),
		SkewMs:      c.skewLabel(kind),
		Granularity: c.granularityLabel(kind),
		BufferMax:   c.bufferMaxLabel(mode),
	}
}

// Trace returns the workload trace of a kind of c, a config returned by
// Load, for a seed: the ops every run of that kind and seed executes. With
// a sweep it is the trace of the first point. The trace reads only the
// workload section, the replica count and the "workload" stream, so every
// mode, topology and network setting runs on the same ops (tech.md §8.1);
// kinds with the same op set share it (§7).
func Trace(c *Config, kind string, seed uint64) ([]workload.Op, error) {
	if !slices.Contains(c.Kind, kind) {
		return nil, fmt.Errorf("experiment: %w: kind %q is not in the config", ErrConfig, kind)
	}
	pts, err := c.points()
	if err != nil {
		return nil, fmt.Errorf("experiment: %w: %w", ErrConfig, err)
	}
	return pts[0].trace(kind, seed)
}

// trace generates the trace of a kind of the point c from the mix that
// kind runs (§12.1).
func (c *Config) trace(kind string, seed uint64) ([]workload.Op, error) {
	mix, err := c.kindMix(kind)
	if err != nil {
		return nil, fmt.Errorf("experiment: %w: %w", ErrConfig, err)
	}
	if len(mix) == 0 {
		return nil, fmt.Errorf("experiment: %w: kind %s accepts no op of the mix", ErrConfig, kind)
	}
	return workload.Generate(workload.Params{
		Kind:          kindNames[kind],
		Replicas:      c.Replicas,
		OpsPerReplica: c.Workload.OpsPerReplica,
		Duration:      int64(c.Workload.Duration),
		Mix:           mix,
		KeySpace:      c.Workload.KeySpace,
		ValueSize:     c.Workload.ValueSize,
	}, sim.Stream(seed, "workload")), nil
}

// runCombination runs one combination of c. A baseline run also gets M7,
// which compares its final value with that of a listdoc run in state mode
// on the same trace, topology and seed: both modes send one StateMsg per
// peer and round, so the two runs see the same network events
// (tech.md §10).
func runCombination(c *Config, kind, mode, topo string, seed uint64) (sim.Result, error) {
	res, value, err := runOne(c, kind, mode, topo, seed)
	if err != nil || kindNames[kind] != crdt.KindBaselineLWW {
		return res, err
	}
	_, ref, err := runOne(c, "listdoc", "state", topo, seed)
	if err != nil {
		return sim.Result{}, fmt.Errorf("listdoc run for M7: %w", err)
	}
	rate, err := metrics.LostUpdateRate(ref, value)
	if err != nil {
		return sim.Result{}, err
	}
	res.Summary = append(res.Summary, metrics.Point{Metric: "lost_update_rate", Value: rate})
	return res, nil
}

// runOne runs one combination of c and returns its result and the final
// value of its oracle, which every device holds once the run converges.
func runOne(c *Config, kindName, modeName, topoName string, seed uint64) (sim.Result, []byte, error) {
	kind, mode := kindNames[kindName], modeNames[modeName]
	trace, err := c.trace(kindName, seed)
	if err != nil {
		return sim.Result{}, nil, err
	}
	skews := clockSkews(c, seed)

	shared := repl.Config{DeltaBufferMaxBytes: c.Sync.DeltaBufferMaxBytes, BaselineGranularity: c.Baseline.Granularity}
	devices := make([]repl.Replica, c.Replicas)
	for i := range devices {
		cfg := shared
		cfg.ClockSkewMs = skews[i]
		r, err := repl.New(kind, mode, clock.ReplicaID(i+1), cfg)
		if err != nil {
			return sim.Result{}, nil, err
		}
		devices[i] = r
	}
	if topoNames[topoName] == sim.Star {
		// The relay issues no ops, so it needs no clock skew.
		relay, err := repl.NewRelay(kind, mode, shared)
		if err != nil {
			return sim.Result{}, nil, err
		}
		devices = append([]repl.Replica{relay}, devices...)
	}
	oracle, err := repl.NewOracle(kind, mode, shared)
	if err != nil {
		return sim.Result{}, nil, err
	}
	res, err := sim.Run(c.simConfig(topoNames[topoName]), devices, oracle, trace, seed)
	if err != nil {
		return sim.Result{}, nil, err
	}
	if err := addMoveDuplicates(&res, trace, oracle); err != nil {
		return sim.Result{}, nil, err
	}
	return res, oracle.ValueBytes(), nil
}

// clockSkews returns the physical clock skew of the devices 1..replicas,
// device r at index r−1: uniform whole milliseconds in [−max_skew,
// +max_skew] from the "skew" stream, fixed for the run (tech.md §9). With
// no skew nothing is drawn. Only baseline replicas read it.
func clockSkews(c *Config, seed uint64) []int64 {
	skews := make([]int64, c.Replicas)
	maxSkew := int64(c.Baseline.MaxSkew)
	if maxSkew == 0 {
		return skews
	}
	rng := sim.Stream(seed, "skew")
	for i := range skews {
		skews[i] = rng.Int64N(2*maxSkew+1) - maxSkew
	}
	return skews
}

// addMoveDuplicates adds M8 move_duplicates to the summary of a run whose
// trace has MoveRecord ops. It reads the oracle's final value, which every
// device holds once the run converges, in the ListDoc layout (tech.md §10).
func addMoveDuplicates(res *sim.Result, trace []workload.Op, oracle repl.Oracle) error {
	moves := 0
	for _, op := range trace {
		if op.Kind == workload.OpMoveRecord {
			moves++
		}
	}
	if moves == 0 {
		return nil
	}
	v, err := metrics.MoveDuplicates(oracle.ValueBytes(), moves)
	if err != nil {
		return err
	}
	res.Summary = append(res.Summary, metrics.Point{Metric: "move_duplicates", Value: v})
	return nil
}

// simConfig converts the network, offline, sync and heal sections.
func (c *Config) simConfig(topo sim.Topology) sim.Config {
	parts := make([]sim.Partition, len(c.Network.Partitions))
	for i, p := range c.Network.Partitions {
		groups := make([][]clock.ReplicaID, len(p.Groups))
		for k, g := range p.Groups {
			for _, id := range g {
				groups[k] = append(groups[k], clock.ReplicaID(id))
			}
		}
		parts[i] = sim.Partition{From: int64(p.From), To: int64(p.To), Groups: groups}
	}
	return sim.Config{
		Topology:            topo,
		LatencyBase:         int64(c.Network.Latency.Base),
		LatencyJitter:       int64(c.Network.Latency.Jitter),
		Loss:                c.Network.Loss,
		Dup:                 c.Network.Dup,
		SyncInterval:        int64(c.Sync.Interval),
		Fanout:              c.Sync.Fanout,
		SampleInterval:      int64(c.SampleInterval),
		HealMax:             int64(c.Heal.Max),
		HealClean:           c.Heal.Clean,
		FlapOnlineMean:      int64(c.Offline.FlapOnlineMean),
		FlapOfflineMean:     int64(c.Offline.FlapOfflineMean),
		LongOfflineFraction: c.Offline.LongOfflineFraction,
		LongOfflineStart:    int64(c.Offline.LongOfflineStart),
		LongOfflineDuration: int64(c.Offline.LongOfflineDuration),
		Partitions:          parts,
	}
}

// offlineLabel is the offline_ms column: the long-offline duration, when
// some devices go offline for long (tech.md §10).
func (c *Config) offlineLabel() string {
	if c.Offline.LongOfflineFraction == 0 {
		return ""
	}
	return strconv.FormatInt(int64(c.Offline.LongOfflineDuration), 10)
}

// skewLabel is the skew_ms column: the maximal clock skew, which only the
// baseline has (tech.md §10).
func (c *Config) skewLabel(kind string) string {
	if kindNames[kind] != crdt.KindBaselineLWW {
		return ""
	}
	return strconv.FormatInt(int64(c.Baseline.MaxSkew), 10)
}

// granularityLabel is the granularity column: the record grouping of the
// baseline (tech.md §10).
func (c *Config) granularityLabel(kind string) string {
	if kindNames[kind] != crdt.KindBaselineLWW {
		return ""
	}
	return c.Baseline.Granularity
}

// bufferMaxLabel is the buffer_max column: the delta buffer limit, which
// only the delta mode has (tech.md §10).
func (c *Config) bufferMaxLabel(mode string) string {
	if modeNames[mode] != repl.ModeDelta {
		return ""
	}
	return strconv.Itoa(c.Sync.DeltaBufferMaxBytes)
}

// outFile is one file of an output directory.
type outFile struct {
	name  string
	write func(io.Writer) error
}

// WriteFiles writes the files of crdtsim run, summary.csv, series.csv and
// traffic.png, into dir, creating it if needed.
func (o Output) WriteFiles(dir string) error {
	return writeFiles(dir, []outFile{
		{SummaryFile, func(w io.Writer) error { return metrics.WriteCSV(w, o.Summary) }},
		{SeriesFile, func(w io.Writer) error { return metrics.WriteCSV(w, o.Series) }},
		{TrafficPNG, func(w io.Writer) error { return trafficChart.PNG(w, o.Series) }},
	})
}

// WriteSweepFiles writes the files of crdtsim sweep, summary.csv,
// series.csv, aggregate.csv and seeds.txt, into dir, creating it if needed. The
// aggregates are computed from the summary rows exactly as from
// summary.csv, whose values read back to the same floats.
func (o Output) WriteSweepFiles(dir string) error {
	return writeFiles(dir, []outFile{
		{SummaryFile, func(w io.Writer) error { return metrics.WriteCSV(w, o.Summary) }},
		{SeriesFile, func(w io.Writer) error { return metrics.WriteCSV(w, o.Series) }},
		{AggregateFile, func(w io.Writer) error { return metrics.WriteAggregateCSV(w, Aggregate(o.Summary)) }},
		{SeedsFile, o.writeSeeds},
	})
}

// writeSeeds writes the seeds of the runs, one per line: the seed list of
// frozen results (tech.md §11).
func (o Output) writeSeeds(w io.Writer) error {
	for _, s := range o.Seeds {
		if _, err := fmt.Fprintln(w, s); err != nil {
			return err
		}
	}
	return nil
}

// WriteVerifyFiles writes the files of crdtsim verify, summary.csv,
// aggregate.csv and seeds.txt, into dir: E0 is a pass/fail table and needs
// no series (tech.md §12).
func (o Output) WriteVerifyFiles(dir string) error {
	return writeFiles(dir, []outFile{
		{SummaryFile, func(w io.Writer) error { return metrics.WriteCSV(w, o.Summary) }},
		{AggregateFile, func(w io.Writer) error { return metrics.WriteAggregateCSV(w, Aggregate(o.Summary)) }},
		{SeedsFile, o.writeSeeds},
	})
}

func writeFiles(dir string, files []outFile) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("experiment: %w", err)
	}
	for _, f := range files {
		if err := writeFile(filepath.Join(dir, f.name), f.write); err != nil {
			return err
		}
	}
	return nil
}

func writeFile(path string, write func(io.Writer) error) (err error) {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("experiment: %w", err)
	}
	defer func() {
		if cerr := f.Close(); err == nil && cerr != nil {
			err = fmt.Errorf("experiment: %w", cerr)
		}
	}()
	if err := write(f); err != nil {
		return fmt.Errorf("experiment: %s: %w", path, err)
	}
	return nil
}
