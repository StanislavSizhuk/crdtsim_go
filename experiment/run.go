package experiment

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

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
}

// File names in an output directory.
const (
	SummaryFile = "summary.csv"
	SeriesFile  = "series.csv"
	TrafficPNG  = "traffic.png"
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

// RunSeed runs every kind × mode × topology combination of c with one seed.
// Every combination gets the same trace, so modes and kinds are compared on
// the same operations. If some runs do not converge, it returns their rows
// together with an error wrapping ErrNoConvergence.
func RunSeed(c *Config, seed uint64) (Output, error) {
	var out Output
	var failed []string
	for _, kind := range c.Kind {
		for _, mode := range c.Mode {
			for _, topo := range c.Topology {
				res, err := runCombination(c, kind, mode, topo, seed)
				if err != nil {
					return Output{}, fmt.Errorf("experiment: %s/%s/%s seed %d: %w", kind, mode, topo, seed, err)
				}
				labels := metrics.Labels{
					Exp: c.Name, Kind: kind, Mode: mode, Topo: topo,
					Replicas:  strconv.Itoa(c.Replicas),
					Loss:      metrics.FormatValue(c.Network.Loss),
					Dup:       metrics.FormatValue(c.Network.Dup),
					OfflineMs: c.offlineLabel(),
					SkewMs:    c.skewLabel(kind),
					BufferMax: c.bufferMaxLabel(mode),
					Seed:      seed,
				}
				for _, p := range res.Summary {
					out.Summary = append(out.Summary, metrics.Row{Labels: labels, Point: p})
				}
				for _, p := range res.Series {
					out.Series = append(out.Series, metrics.Row{Labels: labels, Point: p, Series: true})
				}
				if !res.Converged {
					failed = append(failed, fmt.Sprintf("%s/%s/%s at %d ms", kind, mode, topo, res.EndMs))
				}
			}
		}
	}
	if len(failed) > 0 {
		return out, fmt.Errorf("experiment: seed %d: %w: %s", seed, ErrNoConvergence, strings.Join(failed, ", "))
	}
	return out, nil
}

// Trace returns the workload trace of c, a config returned by Load, for a
// seed. It reads only the workload section, the replica count and the
// "workload" stream, so every mode, topology and network setting runs on
// the same ops (tech.md §8.1). The trace does not depend on the kind
// either (§7): every kind of c runs on it, and crdtsim trace writes it.
func Trace(c *Config, seed uint64) []workload.Op {
	mix := make(map[workload.OpKind]float64, len(c.Workload.Mix))
	for name, w := range c.Workload.Mix {
		// Load has checked every name.
		op, _ := workload.ParseOpKind(name)
		mix[op] = w
	}
	return workload.Generate(workload.Params{
		Kind:          kindNames[c.Kind[0]],
		Replicas:      c.Replicas,
		OpsPerReplica: c.Workload.OpsPerReplica,
		Duration:      int64(c.Workload.Duration),
		Mix:           mix,
		KeySpace:      c.Workload.KeySpace,
		ValueSize:     c.Workload.ValueSize,
	}, sim.Stream(seed, "workload"))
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
	trace := Trace(c, seed)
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

// bufferMaxLabel is the buffer_max column: the delta buffer limit, which
// only the delta mode has (tech.md §10).
func (c *Config) bufferMaxLabel(mode string) string {
	if modeNames[mode] != repl.ModeDelta {
		return ""
	}
	return strconv.Itoa(c.Sync.DeltaBufferMaxBytes)
}

// WriteFiles writes summary.csv, series.csv and traffic.png into dir,
// creating it if needed.
func (o Output) WriteFiles(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("experiment: %w", err)
	}
	files := []struct {
		name  string
		write func(io.Writer) error
	}{
		{SummaryFile, func(w io.Writer) error { return metrics.WriteCSV(w, o.Summary) }},
		{SeriesFile, func(w io.Writer) error { return metrics.WriteCSV(w, o.Series) }},
		{TrafficPNG, func(w io.Writer) error { return trafficChart.PNG(w, o.Series) }},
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
