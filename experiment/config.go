package experiment

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/report"
	"github.com/StanislavSizhuk/crdtsim/sim"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// ErrConfig is wrapped by every error caused by the experiment config. The
// CLI maps it to exit code 2.
var ErrConfig = errors.New("invalid config")

// Config is an experiment config (tech.md §12.1).
type Config struct {
	Name           string              `yaml:"name"`
	Description    string              `yaml:"description"`
	Kind           []string            `yaml:"kind"`
	Mode           []string            `yaml:"mode"`
	Topology       []string            `yaml:"topology"`
	Seeds          int                 `yaml:"seeds"`
	Sweep          map[string][]string `yaml:"sweep"` // key → values; points are the cartesian product
	Replicas       int                 `yaml:"replicas"`
	Network        Network             `yaml:"network"`
	Offline        Offline             `yaml:"offline"`
	Sync           Sync                `yaml:"sync"`
	Workload       Workload            `yaml:"workload"`
	Baseline       Baseline            `yaml:"baseline"`
	Heal           Heal                `yaml:"heal"`
	SampleInterval Duration            `yaml:"sample_interval"`
	// Series lists the series metrics written to series.csv; nil means
	// all of them (tech.md §12.1).
	Series *[]string `yaml:"series"`
	// Report is read only by crdtsim report (tech.md §12.2).
	Report report.Spec `yaml:"report"`

	// Set by the sweep keys of the same names, which have no config field
	// (tech.md §12.1).
	deleteRatio, moveRatio ratio
	// point names the values of a sweep point, "replicas=4 loss=0.1"; empty
	// for a config without sweep.
	point string
}

// ratio is the share of a group of ops in each kind's mix, set by a sweep
// point.
type ratio struct {
	set bool
	v   float64
}

// label is the CSV column of the ratio: empty unless a sweep point set it.
func (r ratio) label() string {
	if !r.set {
		return ""
	}
	return metrics.FormatValue(r.v)
}

// Network is the network model of section 8.2.
type Network struct {
	Latency    Latency     `yaml:"latency"`
	Loss       float64     `yaml:"loss"`
	Dup        float64     `yaml:"dup"`
	Partitions []Partition `yaml:"partitions"`
}

// Latency is base + Exp(jitter) per message.
type Latency struct {
	Base   Duration `yaml:"base"`
	Jitter Duration `yaml:"jitter"`
}

// Partition splits the nodes into groups during [From, To). Groups list node
// IDs, 0 being the relay; the unlisted nodes form one more group (§8.3).
type Partition struct {
	From   Duration `yaml:"from"`
	To     Duration `yaml:"to"`
	Groups [][]int  `yaml:"groups"`
}

// Offline holds the disconnect model of section 8.3.
type Offline struct {
	FlapOnlineMean      Duration `yaml:"flap_online_mean"`
	FlapOfflineMean     Duration `yaml:"flap_offline_mean"`
	LongOfflineFraction float64  `yaml:"long_offline_fraction"`
	LongOfflineStart    Duration `yaml:"long_offline_start"`
	LongOfflineDuration Duration `yaml:"long_offline_duration"`
}

// Sync holds the anti-entropy parameters.
type Sync struct {
	Interval            Duration `yaml:"interval"`
	Fanout              int      `yaml:"fanout"`
	DeltaBufferMaxBytes int      `yaml:"delta_buffer_max_bytes"`
}

// Workload holds the trace parameters of section 7.
type Workload struct {
	OpsPerReplica int `yaml:"ops_per_replica"`
	// OpsPerHour, if positive, replaces OpsPerReplica by a constant rate
	// over the window (tech.md §12.1).
	OpsPerHour float64  `yaml:"ops_per_hour"`
	Duration   Duration `yaml:"duration"`
	// UntilBack ends the window when the long-offline devices return.
	UntilBack bool               `yaml:"until_back"`
	Mix       map[string]float64 `yaml:"mix"`
	KeySpace  int                `yaml:"key_space"`
	ValueSize int                `yaml:"value_size"`
}

// Baseline holds the parameters of the naive LWW baseline (section 9).
type Baseline struct {
	Granularity string   `yaml:"granularity"` // document | record
	MaxSkew     Duration `yaml:"max_skew"`
}

// Heal holds the heal phase parameters of section 8.5.
type Heal struct {
	Clean bool     `yaml:"clean"`
	Max   Duration `yaml:"max"`
}

// Duration is a non-negative model duration in milliseconds, written as a Go
// duration string with an optional leading day count: "90s", "72h", "3d",
// "1d12h", or "0".
type Duration int64

// UnmarshalYAML parses a duration scalar.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: duration must be a scalar", n.Line)
	}
	ms, err := ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	*d = Duration(ms)
	return nil
}

// ParseDuration parses a duration as in Duration and returns milliseconds.
func ParseDuration(s string) (int64, error) {
	var days int64
	rest := s
	if i := strings.IndexByte(s, 'd'); i >= 0 {
		n, err := strconv.ParseInt(s[:i], 10, 64)
		if err != nil || n < 0 || n > 100_000 {
			return 0, fmt.Errorf("bad day count in duration %q", s)
		}
		days, rest = n, s[i+1:]
		if rest == "" {
			return days * 24 * 3_600_000, nil
		}
	}
	d, err := time.ParseDuration(rest)
	if err != nil {
		return 0, fmt.Errorf("bad duration %q: %w", s, err)
	}
	if d < 0 {
		return 0, fmt.Errorf("negative duration %q", s)
	}
	return days*24*3_600_000 + d.Milliseconds(), nil
}

// LoadFile reads and validates the config at path.
func LoadFile(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("experiment: %w: %w", ErrConfig, err)
	}
	defer f.Close()
	c, err := Load(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// Load reads and validates a config. Unknown keys are errors, so a typo
// cannot silently fall back to a default.
func Load(r io.Reader) (*Config, error) {
	dec := yaml.NewDecoder(r)
	dec.KnownFields(true)
	var c Config
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("experiment: %w: %w", ErrConfig, err)
	}
	if err := c.validate(); err != nil {
		return nil, fmt.Errorf("experiment: %w: %w", ErrConfig, err)
	}
	return &c, nil
}

// Names of kinds, modes, topologies and op kinds as written in configs and
// in the CSV columns.
var (
	kindNames = map[string]crdt.Kind{
		"gcounter": crdt.KindGCounter, "pncounter": crdt.KindPNCounter, "lwwreg": crdt.KindLWWRegister,
		"orset": crdt.KindORSet, "ormap": crdt.KindORMap, "rga": crdt.KindRGA,
		"listdoc": crdt.KindListDoc, "baseline": crdt.KindBaselineLWW,
	}
	modeNames = map[string]repl.Mode{"state": repl.ModeState, "delta": repl.ModeDelta, "op": repl.ModeOp}
	topoNames = map[string]sim.Topology{"star": sim.Star, "gossip": sim.Gossip}
	// kindOps lists the op kinds each implemented CRDT kind accepts.
	kindOps = map[crdt.Kind][]workload.OpKind{
		crdt.KindGCounter:    {workload.OpInc},
		crdt.KindPNCounter:   {workload.OpInc, workload.OpDec},
		crdt.KindLWWRegister: {workload.OpSet},
		crdt.KindORSet:       {workload.OpAdd, workload.OpRemove},
		crdt.KindORMap:       {workload.OpPut, workload.OpDelete},
		crdt.KindRGA:         {workload.OpInsert, workload.OpDeleteAt, workload.OpMove},
		crdt.KindListDoc:     {workload.OpAddRecord, workload.OpDeleteRecord, workload.OpEditField, workload.OpMoveRecord},
		crdt.KindBaselineLWW: {workload.OpAddRecord, workload.OpDeleteRecord, workload.OpEditField, workload.OpMoveRecord},
	}
)

// Implemented so far; the rest of the schema is parsed and rejected with a
// clear message until the simulator supports it.
var (
	supportedModes = []string{"state", "delta", "op"}
	supportedTopos = []string{"star", "gossip"}
)

// validate checks every sweep point of c against every config rule, so a
// sweep never starts a run that a config error would stop halfway.
func (c *Config) validate() error {
	if err := c.Report.Validate(); err != nil {
		return err
	}
	if err := c.checkSeries(); err != nil {
		return err
	}
	w := c.Workload
	switch {
	case !(w.OpsPerHour >= 0) || math.IsInf(w.OpsPerHour, 0):
		return fmt.Errorf("workload.ops_per_hour %v is not a finite non-negative number", w.OpsPerHour)
	case w.OpsPerHour > 0 && (w.OpsPerReplica != 0 || c.Sweep["ops_per_replica"] != nil):
		return errors.New("workload.ops_per_hour replaces ops_per_replica, which must be 0 and not swept")
	case w.UntilBack && w.Duration != 0:
		return errors.New("workload.until_back sets the window, so workload.duration must be absent")
	}
	pts, err := c.points()
	if err != nil {
		return err
	}
	for _, p := range pts {
		if err := p.validatePoint(); err != nil {
			if p.point != "" {
				return fmt.Errorf("sweep point %s: %w", p.point, err)
			}
			return err
		}
	}
	return nil
}

// sweepKey is one key of the sweep table of tech.md §12.1: how a value is
// parsed and which part of the config it sets.
type sweepKey struct {
	name  string
	parse func(string) (any, error)
	apply func(*Config, any)
}

// sweepKeys is in the order of the table, which is the order points are
// enumerated in.
var sweepKeys = []sweepKey{
	{"replicas", parseInt, func(c *Config, v any) { c.Replicas = v.(int) }},
	{"ops_per_replica", parseInt, func(c *Config, v any) { c.Workload.OpsPerReplica = v.(int) }},
	{"loss", parseFloat, func(c *Config, v any) { c.Network.Loss = v.(float64) }},
	{"dup", parseFloat, func(c *Config, v any) { c.Network.Dup = v.(float64) }},
	{"long_offline_duration", parseDuration, func(c *Config, v any) { c.Offline.LongOfflineDuration = v.(Duration) }},
	{"delete_ratio", parseFloat, func(c *Config, v any) { c.deleteRatio = ratio{set: true, v: v.(float64)} }},
	{"move_ratio", parseFloat, func(c *Config, v any) { c.moveRatio = ratio{set: true, v: v.(float64)} }},
	{"max_skew", parseDuration, func(c *Config, v any) { c.Baseline.MaxSkew = v.(Duration) }},
	{"granularity", func(s string) (any, error) { return s, nil }, func(c *Config, v any) { c.Baseline.Granularity = v.(string) }},
	{"delta_buffer_max_bytes", parseInt, func(c *Config, v any) { c.Sync.DeltaBufferMaxBytes = v.(int) }},
}

func parseInt(s string) (any, error)   { return strconv.Atoi(s) }
func parseFloat(s string) (any, error) { return strconv.ParseFloat(s, 64) }
func parseDuration(s string) (any, error) {
	ms, err := ParseDuration(s)
	return Duration(ms), err
}

// points returns the sweep points of c: the cartesian product of the sweep
// lists, keys in table order, values in the listed order. Each point is a
// copy of c with its values applied and no sweep. It is computed from the
// current fields, so a config changed after Load sweeps its new values.
func (c *Config) points() ([]*Config, error) {
	for _, name := range slices.Sorted(maps.Keys(c.Sweep)) {
		if !slices.ContainsFunc(sweepKeys, func(k sweepKey) bool { return k.name == name }) {
			return nil, fmt.Errorf("sweep: unknown key %q", name)
		}
	}
	base := *c
	base.Sweep = nil
	pts := []*Config{&base}
	for _, k := range sweepKeys {
		vals, ok := c.Sweep[k.name]
		if !ok {
			continue
		}
		if len(vals) == 0 {
			return nil, fmt.Errorf("sweep.%s is empty", k.name)
		}
		parsed := make([]any, len(vals))
		for i, v := range vals {
			x, err := k.parse(v)
			if err != nil {
				return nil, fmt.Errorf("sweep.%s: bad value %q", k.name, v)
			}
			if slices.Contains(parsed[:i], x) {
				return nil, fmt.Errorf("sweep.%s: value %q is listed twice", k.name, v)
			}
			parsed[i] = x
		}
		next := make([]*Config, 0, len(pts)*len(vals))
		for _, p := range pts {
			for i, x := range parsed {
				q := *p
				k.apply(&q, x)
				q.point = strings.TrimSpace(p.point + " " + k.name + "=" + vals[i])
				next = append(next, &q)
			}
		}
		pts = next
	}
	for _, p := range pts {
		p.resolveWorkload()
	}
	return pts, nil
}

// seriesMetrics are the series of tech.md §10 that the simulator samples.
var seriesMetrics = []string{"overhead_per_elem", "tombstone_bytes", "tombstone_ratio", "tombstones", "traffic_bytes", "traffic_msgs"}

// checkSeries requires known, distinct series metrics, and every chart over
// model time to draw a metric that is written.
func (c *Config) checkSeries() error {
	if c.Series != nil {
		for i, m := range *c.Series {
			if !slices.Contains(seriesMetrics, m) {
				return fmt.Errorf("series: %q is not a series metric", m)
			}
			if slices.Contains((*c.Series)[:i], m) {
				return fmt.Errorf("series: %q is listed twice", m)
			}
		}
	}
	for _, ch := range c.Report.Charts {
		if ch.X == report.TimeX && !c.keepsSeries(ch.Metric) {
			return fmt.Errorf("report chart %s draws series %s, which series does not write", ch.ID, ch.Metric)
		}
	}
	return nil
}

// keepsSeries reports whether series.csv gets the series metric m.
func (c *Config) keepsSeries(m string) bool {
	return c.Series == nil || slices.Contains(*c.Series, m)
}

// resolveWorkload sets the window and the op count of a sweep point from
// until_back and ops_per_hour, after its sweep values are applied.
func (c *Config) resolveWorkload() {
	if c.Workload.UntilBack {
		c.Workload.Duration = c.Offline.LongOfflineStart + c.Offline.LongOfflineDuration
	}
	if c.Workload.OpsPerHour > 0 {
		c.Workload.OpsPerReplica = int(math.Round(c.Workload.OpsPerHour * float64(c.Workload.Duration) / 3_600_000))
	}
}

// validatePoint checks one sweep point, or a config without sweep.
func (c *Config) validatePoint() error {
	if c.Name == "" {
		return errors.New("name is empty")
	}
	if err := checkNames("kind", c.Kind, kindNames, func(n string) bool { return kindOps[kindNames[n]] != nil }); err != nil {
		return err
	}
	if err := checkNames("mode", c.Mode, modeNames, func(n string) bool { return slices.Contains(supportedModes, n) }); err != nil {
		return err
	}
	if err := checkNames("topology", c.Topology, topoNames, func(n string) bool { return slices.Contains(supportedTopos, n) }); err != nil {
		return err
	}
	switch {
	case c.Seeds < 1:
		return errors.New("seeds must be at least 1")
	case c.Replicas < 1:
		return errors.New("replicas must be at least 1")
	case !(c.Network.Loss >= 0 && c.Network.Loss <= 1):
		return fmt.Errorf("network.loss %v is not a probability", c.Network.Loss)
	case !(c.Network.Dup >= 0 && c.Network.Dup <= 1):
		return fmt.Errorf("network.dup %v is not a probability", c.Network.Dup)
	case c.Sync.Interval <= 0:
		return errors.New("sync.interval must be positive")
	case c.Sync.Fanout < 1:
		return errors.New("sync.fanout must be at least 1")
	case c.Sync.DeltaBufferMaxBytes < 0:
		return errors.New("sync.delta_buffer_max_bytes must not be negative")
	case c.Workload.OpsPerReplica < 0:
		return errors.New("workload.ops_per_replica must not be negative")
	case c.Workload.UntilBack && c.Offline.LongOfflineFraction == 0:
		return errors.New("workload.until_back needs a positive offline.long_offline_fraction")
	case c.Workload.Duration <= 0:
		return errors.New("workload.duration must be positive")
	case c.Workload.KeySpace < 0, c.Workload.ValueSize < 0:
		return errors.New("workload.key_space and workload.value_size must not be negative")
	case c.Baseline.Granularity != "" && c.Baseline.Granularity != "document" && c.Baseline.Granularity != "record":
		return fmt.Errorf("baseline.granularity %q is not document or record", c.Baseline.Granularity)
	case c.Heal.Max <= 0:
		return errors.New("heal.max must be positive")
	case c.SampleInterval <= 0:
		return errors.New("sample_interval must be positive")
	case c.deleteRatio.set && !(c.deleteRatio.v >= 0 && c.deleteRatio.v <= 1):
		return fmt.Errorf("delete_ratio %v is not in [0, 1]", c.deleteRatio.v)
	case c.moveRatio.set && !(c.moveRatio.v >= 0 && c.moveRatio.v <= 1):
		return fmt.Errorf("move_ratio %v is not in [0, 1]", c.moveRatio.v)
	case c.deleteRatio.v+c.moveRatio.v > 1:
		return fmt.Errorf("delete_ratio %v and move_ratio %v add up to more than 1", c.deleteRatio.v, c.moveRatio.v)
	}
	if err := c.checkBaseline(); err != nil {
		return err
	}
	if err := c.checkOffline(); err != nil {
		return err
	}
	if err := c.checkPartitions(); err != nil {
		return err
	}
	return c.checkMix()
}

// checkBaseline requires the baseline (tech.md §9) to have state mode in
// the mode list, its only mode, and a granularity, and its settings to have
// a baseline to apply to. Its combinations with other modes are skipped.
func (c *Config) checkBaseline() error {
	has := slices.Contains(c.Kind, "baseline")
	switch {
	case has && !slices.Contains(c.Mode, "state"):
		return errors.New("kind baseline runs only in mode state, which the mode list lacks")
	case has && c.Baseline.Granularity == "":
		return errors.New("kind baseline needs baseline.granularity")
	case !has && c.Baseline.Granularity != "":
		return errors.New("baseline.granularity needs kind baseline")
	case !has && c.Baseline.MaxSkew > 0:
		return errors.New("baseline.max_skew needs kind baseline")
	}
	return nil
}

// checkOffline validates the disconnect model of §8.3. A parameter that
// would have no effect is an error too, so a config never runs with a
// setting silently ignored.
func (c *Config) checkOffline() error {
	o := c.Offline
	switch {
	case o.FlapOfflineMean > 0 && o.FlapOnlineMean == 0:
		return errors.New("offline.flap_offline_mean needs a positive flap_online_mean")
	case o.FlapOnlineMean > 0 && o.FlapOfflineMean == 0:
		return errors.New("offline.flap_online_mean needs a positive flap_offline_mean")
	case !(o.LongOfflineFraction >= 0 && o.LongOfflineFraction <= 1):
		return fmt.Errorf("offline.long_offline_fraction %v is not in [0, 1]", o.LongOfflineFraction)
	case o.LongOfflineFraction > 0 && o.LongOfflineDuration == 0:
		return errors.New("offline.long_offline_fraction needs a positive long_offline_duration")
	case o.LongOfflineFraction == 0 && (o.LongOfflineStart > 0 || o.LongOfflineDuration > 0):
		return errors.New("offline.long_offline_start and long_offline_duration need a positive long_offline_fraction")
	}
	return nil
}

// checkPartitions requires non-empty intervals in ascending order without
// overlaps, and groups of node IDs 0..replicas (0 is the relay) with no ID
// listed twice in one partition (§8.3).
func (c *Config) checkPartitions() error {
	for i, p := range c.Network.Partitions {
		if p.From >= p.To {
			return fmt.Errorf("network.partitions[%d]: from must be before to", i)
		}
		if i > 0 && p.From < c.Network.Partitions[i-1].To {
			return fmt.Errorf("network.partitions[%d] starts before partitions[%d] ends", i, i-1)
		}
		seen := map[int]bool{}
		for _, g := range p.Groups {
			for _, id := range g {
				if id < 0 || id > c.Replicas {
					return fmt.Errorf("network.partitions[%d]: node %d is not in 0..%d", i, id, c.Replicas)
				}
				if seen[id] {
					return fmt.Errorf("network.partitions[%d]: node %d is listed twice", i, id)
				}
				seen[id] = true
			}
		}
	}
	return nil
}

// checkMix requires known op names, finite non-negative weights with a
// positive total, a configured kind for every op with a positive weight, an
// op for every kind, the groups the ratios of the point rescale, and a key
// space for the ops that draw an element or key from it (tech.md §7, §12.1).
func (c *Config) checkMix() error {
	var total float64
	for _, name := range slices.Sorted(maps.Keys(c.Workload.Mix)) {
		w := c.Workload.Mix[name]
		op, err := workload.ParseOpKind(name)
		if err != nil {
			return fmt.Errorf("workload.mix: unknown op %q", name)
		}
		if !(w >= 0) || math.IsInf(w, 0) {
			return fmt.Errorf("workload.mix: weight %v of %q is not a finite non-negative number", w, name)
		}
		if w > 0 && (op == workload.OpAdd || op == workload.OpPut) && c.Workload.KeySpace < 1 {
			return fmt.Errorf("workload.mix: op %q needs a key_space of at least 1", name)
		}
		total += w
		if w > 0 && !slices.ContainsFunc(c.Kind, func(k string) bool { return slices.Contains(kindOps[kindNames[k]], op) }) {
			return fmt.Errorf("workload.mix: op %q applies to no configured kind", name)
		}
	}
	if total <= 0 {
		return errors.New("workload.mix needs a positive weight")
	}
	for _, k := range c.Kind {
		mix, err := c.kindMix(k)
		if err != nil {
			return err
		}
		if len(mix) == 0 {
			return fmt.Errorf("workload.mix: kind %s accepts no op with a positive weight", k)
		}
	}
	return nil
}

// Op groups whose share in a kind's mix a sweep point can set (§12.1).
const (
	restOps = iota
	removingOps
	moveOps
)

func opGroup(op workload.OpKind) int {
	switch op {
	case workload.OpRemove, workload.OpDelete, workload.OpDeleteAt, workload.OpDeleteRecord:
		return removingOps
	case workload.OpMove, workload.OpMoveRecord:
		return moveOps
	}
	return restOps
}

// kindMix returns the mix a kind runs: the ops of workload.mix with a
// positive weight that the kind accepts. If the point sets delete_ratio or
// move_ratio, the removing or move ops get that total weight and the ops of
// no set group the rest, each group keeping its relative weights (§12.1).
// Without a ratio the weights stay as written, so a kind that accepts every
// op of the mix runs the trace of the whole mix.
func (c *Config) kindMix(kind string) (map[workload.OpKind]float64, error) {
	accepts := kindOps[kindNames[kind]]
	mix := map[workload.OpKind]float64{}
	for name, w := range c.Workload.Mix {
		op, err := workload.ParseOpKind(name)
		if err == nil && w > 0 && slices.Contains(accepts, op) {
			mix[op] = w
		}
	}
	if !c.deleteRatio.set && !c.moveRatio.set {
		return mix, nil
	}
	group := func(op workload.OpKind) int {
		switch g := opGroup(op); {
		case g == removingOps && c.deleteRatio.set, g == moveOps && c.moveRatio.set:
			return g
		}
		return restOps
	}
	// An unset ratio is 0, and the rest is computed like the sum that
	// validatePoint bounds by 1, so it is never negative.
	share := [3]float64{
		restOps:     1 - (c.deleteRatio.v + c.moveRatio.v),
		removingOps: c.deleteRatio.v,
		moveOps:     c.moveRatio.v,
	}
	// Summed in op order: a float sum must not depend on map iteration.
	var weight [3]float64
	for _, op := range slices.Sorted(maps.Keys(mix)) {
		weight[group(op)] += mix[op]
	}
	names := [3]string{restOps: "other", removingOps: "removing", moveOps: "move"}
	for g := range share {
		if share[g] > 0 && weight[g] == 0 {
			return nil, fmt.Errorf("workload.mix: kind %s has no %s op with a positive weight to take the share %v", kind, names[g], share[g])
		}
	}
	scaled := make(map[workload.OpKind]float64, len(mix))
	for op, w := range mix {
		if g := group(op); share[g] > 0 {
			scaled[op] = w / weight[g] * share[g]
		}
	}
	return scaled, nil
}

func checkNames[V any](field string, names []string, known map[string]V, supported func(string) bool) error {
	if len(names) == 0 {
		return fmt.Errorf("%s is empty", field)
	}
	for i, n := range names {
		if _, ok := known[n]; !ok {
			return fmt.Errorf("%s: unknown value %q", field, n)
		}
		if !supported(n) {
			return fmt.Errorf("%s: %s is not supported yet", field, n)
		}
		if slices.Contains(names[:i], n) {
			return fmt.Errorf("%s: %s is listed twice", field, n)
		}
	}
	return nil
}
