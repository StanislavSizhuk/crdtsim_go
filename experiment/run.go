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

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/metrics"
	"github.com/StanislavSizhuk/crdtsim_go/repl"
	"github.com/StanislavSizhuk/crdtsim_go/report"
	"github.com/StanislavSizhuk/crdtsim_go/sim"
	"github.com/StanislavSizhuk/crdtsim_go/workload"
)

var ErrNoConvergence = errors.New("no convergence")

type Output struct {
	Summary []metrics.Row
	Series  []metrics.Row
	Seeds   []uint64
}

const (
	SummaryFile   = "summary.csv"
	SeriesFile    = "series.csv"
	AggregateFile = "aggregate.csv"
	SeedsFile     = "seeds.txt"
	TrafficPNG    = "traffic.png"
)

var trafficChart = report.Line{
	Metric: "traffic_bytes",
	Title:  "Накопичений трафік",
	X:      "Модельний час, хв",
	Y:      "Трафік, КіБ",
	XScale: 60_000,
	YScale: 1024,
}

func RunSeed(c *Config, seed uint64) (Output, error) {
	return Sweep(c, SweepOptions{Seeds: []uint64{seed}, Workers: 1})
}

type SweepOptions struct {
	Seeds    []uint64
	Workers  int
	Progress func(done, total int)
}

type job struct {
	p                *Config
	kind, mode, topo string
	labels           metrics.Labels
}

type result struct {
	res sim.Result
	err error
}

// Sweep runs the combinations in a pool of independent single-threaded runs.
// The rows do not depend on the number of workers: every run reads only its
// own config and seed, and the writers sort.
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

func (j job) name() string {
	n := j.kind + "/" + j.mode + "/" + j.topo
	if j.p.point != "" {
		n += " (" + j.p.point + ")"
	}
	return n
}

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

func runCombination(c *Config, kind, mode, topo string, seed uint64) (sim.Result, error) {
	res, value, err := runOne(c, kind, mode, topo, seed)
	if err != nil || kindNames[kind] != crdt.KindBaselineLWW {
		return res, err
	}
	_, ref, err := runOne(c, "listdoc", "state", topo, seed)
	if err != nil {
		return sim.Result{}, fmt.Errorf("listdoc run for lost_update_rate: %w", err)
	}
	rate, err := metrics.LostUpdateRate(ref, value)
	if err != nil {
		return sim.Result{}, err
	}
	res.Summary = append(res.Summary, metrics.Point{Metric: "lost_update_rate", Value: rate})
	return res, nil
}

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

func (c *Config) offlineLabel() string {
	if c.Offline.LongOfflineFraction == 0 {
		return ""
	}
	return strconv.FormatInt(int64(c.Offline.LongOfflineDuration), 10)
}

func (c *Config) skewLabel(kind string) string {
	if kindNames[kind] != crdt.KindBaselineLWW {
		return ""
	}
	return strconv.FormatInt(int64(c.Baseline.MaxSkew), 10)
}

func (c *Config) granularityLabel(kind string) string {
	if kindNames[kind] != crdt.KindBaselineLWW {
		return ""
	}
	return c.Baseline.Granularity
}

func (c *Config) bufferMaxLabel(mode string) string {
	if modeNames[mode] != repl.ModeDelta {
		return ""
	}
	return strconv.Itoa(c.Sync.DeltaBufferMaxBytes)
}

type outFile struct {
	name  string
	write func(io.Writer) error
}

func (o Output) WriteFiles(dir string) error {
	return writeFiles(dir, []outFile{
		{SummaryFile, func(w io.Writer) error { return metrics.WriteCSV(w, o.Summary) }},
		{SeriesFile, func(w io.Writer) error { return metrics.WriteCSV(w, o.Series) }},
		{TrafficPNG, func(w io.Writer) error { return trafficChart.PNG(w, o.Series) }},
	})
}

func (o Output) WriteSweepFiles(dir string) error {
	return writeFiles(dir, []outFile{
		{SummaryFile, func(w io.Writer) error { return metrics.WriteCSV(w, o.Summary) }},
		{SeriesFile, func(w io.Writer) error { return metrics.WriteCSV(w, o.Series) }},
		{AggregateFile, func(w io.Writer) error { return metrics.WriteAggregateCSV(w, Aggregate(o.Summary)) }},
		{SeedsFile, o.writeSeeds},
	})
}

func (o Output) writeSeeds(w io.Writer) error {
	for _, s := range o.Seeds {
		if _, err := fmt.Fprintln(w, s); err != nil {
			return err
		}
	}
	return nil
}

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
