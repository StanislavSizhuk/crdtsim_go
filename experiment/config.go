package experiment

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/repl"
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
	Sweep          map[string][]string `yaml:"sweep"` // exactly one parameter
	Replicas       int                 `yaml:"replicas"`
	Network        Network             `yaml:"network"`
	Offline        Offline             `yaml:"offline"`
	Sync           Sync                `yaml:"sync"`
	Workload       Workload            `yaml:"workload"`
	Baseline       Baseline            `yaml:"baseline"`
	Heal           Heal                `yaml:"heal"`
	SampleInterval Duration            `yaml:"sample_interval"`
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
	OpsPerReplica int                `yaml:"ops_per_replica"`
	Duration      Duration           `yaml:"duration"`
	Mix           map[string]float64 `yaml:"mix"`
	KeySpace      int                `yaml:"key_space"`
	ValueSize     int                `yaml:"value_size"`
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

func (c *Config) validate() error {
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
	case len(c.Sweep) > 0:
		return errors.New("sweep is not supported yet")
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

// checkBaseline requires the baseline (tech.md §9) to run in state mode
// with a granularity, and its settings to have a baseline to apply to.
func (c *Config) checkBaseline() error {
	has := slices.Contains(c.Kind, "baseline")
	switch {
	case has && slices.ContainsFunc(c.Mode, func(m string) bool { return m != "state" }):
		return errors.New("kind baseline runs only with mode state")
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

// checkMix requires known op names, non-negative weights with a positive
// total, only op kinds that every configured CRDT kind accepts, and a key
// space for the ops that draw an element or key from it (tech.md §7).
func (c *Config) checkMix() error {
	var total float64
	for _, name := range slices.Sorted(maps.Keys(c.Workload.Mix)) {
		w := c.Workload.Mix[name]
		op, err := workload.ParseOpKind(name)
		if err != nil {
			return fmt.Errorf("workload.mix: unknown op %q", name)
		}
		if w < 0 {
			return fmt.Errorf("workload.mix: negative weight of %q", name)
		}
		if w > 0 && (op == workload.OpAdd || op == workload.OpPut) && c.Workload.KeySpace < 1 {
			return fmt.Errorf("workload.mix: op %q needs a key_space of at least 1", name)
		}
		total += w
		for _, k := range c.Kind {
			if w > 0 && !slices.Contains(kindOps[kindNames[k]], op) {
				return fmt.Errorf("workload.mix: op %q does not apply to kind %s", name, k)
			}
		}
	}
	if total <= 0 {
		return errors.New("workload.mix needs a positive weight")
	}
	return nil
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
