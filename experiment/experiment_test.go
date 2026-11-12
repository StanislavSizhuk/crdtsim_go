package experiment_test

import (
	"bytes"
	"errors"
	"fmt"
	"image/png"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/experiment"
	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

const smokePath = "../experiments/e0-smoke.yaml"

func loadSmoke(t *testing.T) *experiment.Config {
	t.Helper()
	c, err := experiment.LoadFile(smokePath)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// Durations are Go duration strings plus the d suffix for days (§12.1).
func TestParseDuration(t *testing.T) {
	ok := map[string]int64{"0": 0, "50ms": 50, "90s": 90_000, "10m": 600_000, "72h": 259_200_000, "3d": 259_200_000, "1d12h": 129_600_000}
	for s, want := range ok {
		if got, err := experiment.ParseDuration(s); err != nil || got != want {
			t.Errorf("ParseDuration(%q) = %d, %v; want %d", s, got, err, want)
		}
	}
	for _, s := range []string{"", "5", "-5m", "-1d", "xd", "1d5", "d"} {
		if _, err := experiment.ParseDuration(s); err == nil {
			t.Errorf("ParseDuration(%q) accepted", s)
		}
	}
}

func TestLoadSmokeConfig(t *testing.T) {
	c := loadSmoke(t)
	if c.Name != "e0-smoke" || c.Replicas != 8 || c.Sync.Interval != 10_000 || c.Network.Latency.Jitter != 100 || c.Heal.Max != 600_000 {
		t.Fatalf("unexpected smoke config: %+v", c)
	}
}

// Config errors wrap ErrConfig: unknown keys (KnownFields), bad values and
// parts of the schema the simulator does not support yet.
func TestLoadRejects(t *testing.T) {
	smoke, err := os.ReadFile(smokePath)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct{ name, old, new string }{
		{"unknown key", "seeds: 1", "seeds: 1\nseedz: 2"},
		{"unknown kind", "kind: [gcounter]", "kind: [gcounterz]"},
		{"counter op on baseline", "kind: [gcounter]", "kind: [baseline]"},
		{"granularity without baseline", "seeds: 1", "seeds: 1\nbaseline: {granularity: record}"},
		{"max_skew without baseline", "seeds: 1", "seeds: 1\nbaseline: {max_skew: 1s}"},
		{"duplicate mode", "mode: [state]", "mode: [state, state]"},
		{"empty kind", "kind: [gcounter]", "kind: []"},
		{"no seeds", "seeds: 1", "seeds: 0"},
		{"unknown sweep key", "seeds: 1", "seeds: 1\nsweep:\n  replica: [4, 8]"},
		{"flap online mean only", "sample_interval: 10s", "sample_interval: 10s\noffline:\n  flap_online_mean: 30m"},
		{"flap offline mean only", "sample_interval: 10s", "sample_interval: 10s\noffline:\n  flap_offline_mean: 5m"},
		{"long offline without duration", "sample_interval: 10s", "sample_interval: 10s\noffline:\n  long_offline_fraction: 0.5"},
		{"long offline fraction above 1", "sample_interval: 10s", "sample_interval: 10s\noffline:\n  long_offline_fraction: 1.5\n  long_offline_duration: 1h"},
		{"long offline without fraction", "sample_interval: 10s", "sample_interval: 10s\noffline:\n  long_offline_duration: 1h"},
		{"empty partition", "partitions: []", "partitions: [{from: 2m, to: 2m, groups: [[1]]}]"},
		{"overlapping partitions", "partitions: []", "partitions: [{from: 1m, to: 3m, groups: [[1]]}, {from: 2m, to: 4m, groups: [[2]]}]"},
		{"partition node above replicas", "partitions: []", "partitions: [{from: 1m, to: 2m, groups: [[9]]}]"},
		{"negative partition node", "partitions: []", "partitions: [{from: 1m, to: 2m, groups: [[-1]]}]"},
		{"partition node twice", "partitions: []", "partitions: [{from: 1m, to: 2m, groups: [[1, 2], [2]]}]"},
		{"bad duration", "interval: 10s", "interval: 10"},
		{"zero interval", "interval: 10s", "interval: 0s"},
		{"zero fanout", "fanout: 2", "fanout: 0"},
		{"op of another kind", "mix: {inc: 1}", "mix: {inc: 1, dec: 1}"},
		{"unknown op", "mix: {inc: 1}", "mix: {incr: 1}"},
		{"negative weight", "mix: {inc: 1}", "mix: {inc: -1}"},
		{"zero mix", "mix: {inc: 1}", "mix: {inc: 0}"},
		{"no replicas", "replicas: 8", "replicas: 0"},
		{"bad granularity", "seeds: 1", "seeds: 1\nbaseline: {granularity: field}"},
		{"no name", "name: e0-smoke", "name: \"\""},
		{"empty document", string(smoke), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !strings.Contains(string(smoke), tt.old) {
				t.Fatalf("smoke config has no %q", tt.old)
			}
			src := strings.Replace(string(smoke), tt.old, tt.new, 1)
			if _, err := experiment.Load(strings.NewReader(src)); !errors.Is(err, experiment.ErrConfig) {
				t.Fatalf("Load = %v, want ErrConfig", err)
			}
		})
	}
	if _, err := experiment.LoadFile("does-not-exist.yaml"); !errors.Is(err, experiment.ErrConfig) {
		t.Fatalf("LoadFile(missing) = %v, want ErrConfig", err)
	}
}

// lossySmoke is the smoke config on a network that loses and duplicates
// messages also in the heal phase.
const lossySmoke = `
  loss: 0.3
  dup: 0.1
`

func loadLossySmoke(t *testing.T) string {
	t.Helper()
	smoke, err := os.ReadFile(smokePath)
	if err != nil {
		t.Fatal(err)
	}
	src := strings.Replace(string(smoke), "\n  loss: 0\n  dup: 0\n", lossySmoke, 1)
	src = strings.Replace(src, "clean: true", "clean: false", 1)
	if !strings.Contains(src, "loss: 0.3") || !strings.Contains(src, "clean: false") {
		t.Fatal("smoke config no longer has the expected network and heal lines")
	}
	return src
}

// Loss and duplication are probabilities (tech.md §8.2); a value outside
// [0, 1] is a config error.
func TestLoadNetworkFaults(t *testing.T) {
	src := loadLossySmoke(t)
	c, err := experiment.Load(strings.NewReader(src))
	if err != nil {
		t.Fatal(err)
	}
	if c.Network.Loss != 0.3 || c.Network.Dup != 0.1 || c.Heal.Clean {
		t.Fatalf("network %+v, heal %+v", c.Network, c.Heal)
	}
	bad := []struct{ old, new string }{
		{"loss: 0.3", "loss: 1.5"},
		{"loss: 0.3", "loss: -0.1"},
		{"loss: 0.3", "loss: .nan"},
		{"dup: 0.1", "dup: 2"},
		{"dup: 0.1", "dup: -1"},
	}
	for _, tt := range bad {
		if _, err := experiment.Load(strings.NewReader(strings.Replace(src, tt.old, tt.new, 1))); !errors.Is(err, experiment.ErrConfig) {
			t.Errorf("%s: Load = %v, want ErrConfig", tt.new, err)
		}
	}
}

func csvBytes(t *testing.T, rows []metrics.Row) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := metrics.WriteCSV(&buf, rows); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// T16: the same config and seed give byte-identical summary.csv and
// series.csv.
func TestT16Determinism(t *testing.T) {
	c := loadSmoke(t)
	a, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(csvBytes(t, a.Summary), csvBytes(t, b.Summary)) {
		t.Error("summary.csv differs between two runs of one seed")
	}
	if !bytes.Equal(csvBytes(t, a.Series), csvBytes(t, b.Series)) {
		t.Error("series.csv differs between two runs of one seed")
	}
	other, err := experiment.RunSeed(c, 2)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(csvBytes(t, a.Series), csvBytes(t, other.Series)) {
		t.Error("seeds 1 and 2 gave identical series; the seed is not used")
	}
}

func trace(t *testing.T, c *experiment.Config, kind string, seed uint64) []workload.Op {
	t.Helper()
	ops, err := experiment.Trace(c, kind, seed)
	if err != nil {
		t.Fatal(err)
	}
	return ops
}

// The trace comes from its own stream (tech.md §8.1): changing the network,
// sync, offline or heal settings keeps it, while the seed and the workload
// change it.
func TestTraceIgnoresNetwork(t *testing.T) {
	c := loadSmoke(t)
	base := trace(t, c, "gcounter", 1)
	if len(base) == 0 {
		t.Fatal("smoke trace is empty")
	}
	same := []struct {
		name   string
		change func(*experiment.Config)
	}{
		{"loss", func(c *experiment.Config) { c.Network.Loss = 0.3 }},
		{"dup", func(c *experiment.Config) { c.Network.Dup = 0.1 }},
		{"latency", func(c *experiment.Config) { c.Network.Latency = experiment.Latency{Base: 1, Jitter: 5_000} }},
		{"partitions", func(c *experiment.Config) {
			c.Network.Partitions = []experiment.Partition{{From: 0, To: 60_000, Groups: [][]int{{1, 2}, {3, 4}}}}
		}},
		{"sync", func(c *experiment.Config) { c.Sync = experiment.Sync{Interval: 1_000, Fanout: 5} }},
		{"offline", func(c *experiment.Config) {
			c.Offline = experiment.Offline{FlapOnlineMean: 60_000, FlapOfflineMean: 5_000}
		}},
		{"heal", func(c *experiment.Config) { c.Heal = experiment.Heal{Clean: false, Max: 1} }},
		// Section 7: kinds that run the same ops of the mix share one trace.
		{"kind", func(c *experiment.Config) { c.Kind = []string{"pncounter", "gcounter"} }},
	}
	for _, tt := range same {
		t.Run(tt.name, func(t *testing.T) {
			changed := *c
			tt.change(&changed)
			if got := trace(t, &changed, "gcounter", 1); !reflect.DeepEqual(got, base) {
				t.Errorf("changing %s changed the trace", tt.name)
			}
		})
	}
	both := *c
	both.Kind = []string{"pncounter", "gcounter"}
	if got := trace(t, &both, "pncounter", 1); !reflect.DeepEqual(got, base) {
		t.Error("pncounter runs inc only, like gcounter, but got another trace")
	}
	other := trace(t, c, "gcounter", 2)
	longer := *c
	longer.Workload.OpsPerReplica++
	more := trace(t, &longer, "gcounter", 1)
	if reflect.DeepEqual(other, base) || reflect.DeepEqual(more, base) {
		t.Error("the trace ignores the seed or the workload")
	}
}

// faultySmoke is the lossy smoke config with flaps, one long-offline
// device and a partition that splits devices 1-3 off from the rest.
func faultySmoke(t *testing.T) string {
	t.Helper()
	src := strings.Replace(loadLossySmoke(t), "  partitions: []\n",
		"  partitions: [{from: 1m, to: 4m, groups: [[1, 2, 3]]}]\n", 1)
	src = strings.Replace(src, "sample_interval: 10s", `sample_interval: 10s
offline:
  flap_online_mean: 2m
  flap_offline_mean: 30s
  long_offline_fraction: 0.125
  long_offline_start: 1m
  long_offline_duration: 1h`, 1)
	if !strings.Contains(src, "groups: [[1, 2, 3]]") || !strings.Contains(src, "long_offline_duration") {
		t.Fatal("smoke config no longer has the expected partitions and sample lines")
	}
	return src
}

// Offline periods and partitions are parsed as in §12.1: durations in ms,
// groups of node IDs.
func TestLoadOfflineAndPartitions(t *testing.T) {
	c, err := experiment.Load(strings.NewReader(faultySmoke(t)))
	if err != nil {
		t.Fatal(err)
	}
	want := experiment.Offline{FlapOnlineMean: 120_000, FlapOfflineMean: 30_000, LongOfflineFraction: 0.125, LongOfflineStart: 60_000, LongOfflineDuration: 3_600_000}
	if c.Offline != want {
		t.Errorf("offline %+v, want %+v", c.Offline, want)
	}
	parts := []experiment.Partition{{From: 60_000, To: 240_000, Groups: [][]int{{1, 2, 3}}}}
	if !reflect.DeepEqual(c.Network.Partitions, parts) {
		t.Errorf("partitions %+v, want %+v", c.Network.Partitions, parts)
	}
	relay := strings.Replace(faultySmoke(t), "groups: [[1, 2, 3]]", "groups: [[0, 1], [2]]}, {from: 4m, to: 5m, groups: [[8]]", 1)
	if _, err := experiment.Load(strings.NewReader(relay)); err != nil {
		t.Errorf("the relay in a group and adjacent partitions rejected: %v", err)
	}
}

// heal.clean turns loss off in the heal phase (§8.5): on a network that
// loses everything, only a clean heal phase converges.
func TestHealCleanConverges(t *testing.T) {
	src := strings.Replace(loadLossySmoke(t), "loss: 0.3", "loss: 1", 1)
	for _, clean := range []bool{true, false} {
		c, err := experiment.Load(strings.NewReader(strings.Replace(src, "clean: false", fmt.Sprintf("clean: %v", clean), 1)))
		if err != nil {
			t.Fatal(err)
		}
		_, err = experiment.RunSeed(c, 1)
		if clean && err != nil {
			t.Errorf("clean heal: %v", err)
		}
		if !clean && !errors.Is(err, experiment.ErrNoConvergence) {
			t.Errorf("lossy heal: RunSeed = %v, want ErrNoConvergence", err)
		}
	}
}

// T16 with every fault: loss, duplication, offline periods and partitions
// draw from seeded streams, so one seed still gives byte-identical CSVs, and
// the faults show in the output.
func TestT16DeterminismWithFaults(t *testing.T) {
	c, err := experiment.Load(strings.NewReader(faultySmoke(t)))
	if err != nil {
		t.Fatal(err)
	}
	a, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(csvBytes(t, a.Summary), csvBytes(t, b.Summary)) || !bytes.Equal(csvBytes(t, a.Series), csvBytes(t, b.Series)) {
		t.Error("a lossy run of one seed is not reproducible")
	}
	for _, r := range a.Summary {
		if r.Loss != "0.3" || r.Dup != "0.1" || r.OfflineMs != "3600000" {
			t.Fatalf("row labels loss %q, dup %q, offline_ms %q", r.Loss, r.Dup, r.OfflineMs)
		}
	}
	clean, err := experiment.RunSeed(loadSmoke(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	values := func(o experiment.Output) []float64 {
		var v []float64
		for _, r := range o.Summary {
			v = append(v, r.Value)
		}
		return v
	}
	if slices.Equal(values(a), values(clean)) {
		t.Error("loss and dup did not change the run")
	}
}

func TestRunSeedRows(t *testing.T) {
	out, err := experiment.RunSeed(loadSmoke(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	metricsSeen := map[string]bool{}
	for _, r := range out.Summary {
		if r.Series || r.OfflineMs != "" || r.Exp != "e0-smoke" || r.Kind != "gcounter" || r.Mode != "state" || r.Topo != "gossip" || r.Replicas != "8" || r.Seed != 1 {
			t.Fatalf("bad summary row %+v", r)
		}
		metricsSeen[r.Metric] = true
	}
	for _, m := range []string{"overhead_per_elem", "state_overhead_per_elem", "traffic_bytes", "traffic_msgs", "traffic_per_op", "traffic_bytes_state", "skipped_ops",
		"converged", "convergence_ms", "convergence_rounds", "heal_msgs"} {
		if !metricsSeen[m] {
			t.Errorf("summary has no %s", m)
		}
	}
	for _, r := range out.Series {
		if !r.Series {
			t.Fatalf("series row without t_ms: %+v", r)
		}
	}
}

// A star run builds the relay and converges like gossip; both topologies of
// one seed get rows of their own.
func TestRunSeedStar(t *testing.T) {
	c := loadSmoke(t)
	c.Topology = []string{"star", "gossip"}
	out, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	topos := map[string]bool{}
	for _, r := range out.Summary {
		topos[r.Topo] = true
	}
	if !topos["star"] || !topos["gossip"] {
		t.Errorf("summary topologies %v, want star and gossip", topos)
	}
}

// kindConfig is the smoke config for another kind and op mix.
func kindConfig(t *testing.T, kind, mix string) string {
	t.Helper()
	smoke, err := os.ReadFile(smokePath)
	if err != nil {
		t.Fatal(err)
	}
	return withKind(t, string(smoke), kind, mix)
}

// withKind sets the kind and the mix of a smoke config, with a key space
// and a value size for the kinds that draw elements and values (tech.md §7).
func withKind(t *testing.T, src, kind, mix string) string {
	t.Helper()
	for _, r := range [][2]string{
		{"kind: [gcounter]", "kind: [" + kind + "]"},
		{"mix: {inc: 1}", "mix: {" + mix + "}"},
		{"key_space: 0", "key_space: 20"},
		{"value_size: 0", "value_size: 8"},
	} {
		if !strings.Contains(src, r[0]) {
			t.Fatalf("smoke config has no %q", r[0])
		}
		src = strings.Replace(src, r[0], r[1], 1)
	}
	return src
}

// Each implemented kind accepts its op kinds (tech.md §12.1) and its runs
// converge in both topologies; an op of another kind is a config error.
func TestRunSeedKinds(t *testing.T) {
	tests := []struct{ kind, mix, foreign string }{
		{"pncounter", "inc: 1, dec: 1", "set: 1"},
		{"lwwreg", "set: 1", "inc: 1"},
		{"orset", "add: 2, remove: 1", "dec: 1"},
		{"ormap", "put: 2, delete: 1", "add: 1"},
		{"rga", "insert: 2, delete_at: 1, move: 1", "put: 1"},
		{"listdoc", "add_record: 2, delete_record: 1, edit_field: 2, move_record: 1", "insert: 1"},
	}
	for _, tt := range tests {
		t.Run(tt.kind, func(t *testing.T) {
			c, err := experiment.Load(strings.NewReader(kindConfig(t, tt.kind, tt.mix)))
			if err != nil {
				t.Fatal(err)
			}
			c.Topology = []string{"star", "gossip"}
			out, err := experiment.RunSeed(c, 1)
			if err != nil {
				t.Fatal(err)
			}
			converged := 0
			for _, r := range out.Summary {
				if r.Kind != tt.kind {
					t.Fatalf("row of kind %q", r.Kind)
				}
				if r.Metric == "converged" && r.Value == 1 {
					converged++
				}
			}
			if converged != 2 {
				t.Errorf("%d of 2 runs converged", converged)
			}
			if _, err := experiment.Load(strings.NewReader(kindConfig(t, tt.kind, tt.mix+", "+tt.foreign))); !errors.Is(err, experiment.ErrConfig) {
				t.Errorf("mix with %s: Load = %v, want ErrConfig", tt.foreign, err)
			}
		})
	}
	// Each kind runs only the mix ops it accepts (§12.1): dec is fine next
	// to a gcounter, which never sees it.
	c, err := experiment.Load(strings.NewReader(kindConfig(t, "pncounter, gcounter", "inc: 1, dec: 1")))
	if err != nil {
		t.Fatalf("dec with a gcounter: Load = %v", err)
	}
	decs := map[string]int{}
	for _, kind := range c.Kind {
		for _, op := range trace(t, c, kind, 1) {
			if op.Kind == workload.OpDec {
				decs[kind]++
			}
		}
	}
	if decs["gcounter"] != 0 || decs["pncounter"] == 0 {
		t.Errorf("dec ops by kind %v, want none for gcounter and some for pncounter", decs)
	}
}

// Add and put draw their element or key from the key space, so a mix that
// gives them weight needs key_space ≥ 1 (tech.md §12.1).
func TestLoadKeySpace(t *testing.T) {
	for _, tt := range []struct{ kind, mix string }{{"orset", "add: 1, remove: 1"}, {"ormap", "put: 1"}} {
		src := strings.Replace(kindConfig(t, tt.kind, tt.mix), "key_space: 20", "key_space: 0", 1)
		if _, err := experiment.Load(strings.NewReader(src)); !errors.Is(err, experiment.ErrConfig) || !strings.Contains(err.Error(), "key_space") {
			t.Errorf("%s with key_space 0: Load = %v, want ErrConfig about key_space", tt.kind, err)
		}
	}
	src := strings.Replace(kindConfig(t, "orset", "add: 0, remove: 1"), "key_space: 20", "key_space: 0", 1)
	if _, err := experiment.Load(strings.NewReader(src)); err != nil {
		t.Errorf("remove only with key_space 0: Load = %v, want nil", err)
	}
}

// With T4.1 the trace fills op.Field, so edit_field runs: listdoc records
// get fields other than name, in every mode.
func TestEditFieldRuns(t *testing.T) {
	c, err := experiment.Load(strings.NewReader(kindConfig(t, "listdoc", "add_record: 1, edit_field: 3")))
	if err != nil {
		t.Fatal(err)
	}
	edits := 0
	for _, op := range trace(t, c, "listdoc", 1) {
		if op.Field != "" {
			edits++
		}
	}
	if edits == 0 {
		t.Fatal("the trace has no edit_field op with a field")
	}
	c.Mode = []string{"state", "delta", "op"}
	out, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range out.Summary {
		if r.Metric == "skipped_ops" && r.Value >= float64(edits) {
			t.Errorf("%s: %v of %d edits skipped", r.Mode, r.Value, edits)
		}
	}
}

// Delta mode runs next to state mode on the same trace; its rows carry
// the delta buffer limit in buffer_max, which stays empty for the state
// mode, and its traffic is delta and ack messages (tech.md §6.2, §10).
func TestRunSeedDeltaMode(t *testing.T) {
	c := loadSmoke(t)
	c.Mode = []string{"state", "delta"}
	c.Sync.DeltaBufferMaxBytes = 4096
	out, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	metricsOf := map[string]map[string]float64{}
	for _, r := range out.Summary {
		want := map[string]string{"state": "", "delta": "4096"}[r.Mode]
		if r.BufferMax != want {
			t.Fatalf("%s row buffer_max %q, want %q", r.Mode, r.BufferMax, want)
		}
		if metricsOf[r.Mode] == nil {
			metricsOf[r.Mode] = map[string]float64{}
		}
		metricsOf[r.Mode][r.Metric] = r.Value
	}
	delta := metricsOf["delta"]
	if delta["converged"] != 1 || metricsOf["state"]["converged"] != 1 {
		t.Fatalf("converged: state %v, delta %v", metricsOf["state"]["converged"], delta["converged"])
	}
	if delta["traffic_msgs_delta"] == 0 || delta["traffic_msgs_ack"] == 0 {
		t.Errorf("delta mode traffic %v, want delta and ack messages", delta)
	}
	if _, ok := delta["traffic_msgs_state"]; ok {
		t.Error("delta mode sent state messages")
	}
}

// Delta mode sends changes, not states (tech.md §6.3, BP and RR; the E2
// hypothesis): on the listdoc smoke run it needs at most a quarter of the
// state mode's traffic in both topologies. Without BP a device echoes the
// relay's deltas back and the star intervals grow to the full state;
// without RR received deltas are forwarded whole and gossip intervals do.
func TestDeltaTrafficBelowState(t *testing.T) {
	c, err := experiment.Load(strings.NewReader(kindConfig(t, "listdoc", "add_record: 2, delete_record: 1, move_record: 1")))
	if err != nil {
		t.Fatal(err)
	}
	c.Mode = []string{"state", "delta"}
	c.Topology = []string{"star", "gossip"}
	out, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	traffic := map[string]float64{} // by mode/topology
	for _, r := range out.Summary {
		if r.Metric == "traffic_bytes" {
			traffic[r.Mode+"/"+r.Topo] = r.Value
		}
	}
	for _, topo := range c.Topology {
		if d, s := traffic["delta/"+topo], traffic["state/"+topo]; d == 0 || d > s/4 {
			t.Errorf("%s: delta mode sent %v bytes, state mode %v; want at most a quarter", topo, d, s)
		}
	}
}

// T16 in delta mode with every fault and a truncating buffer: one seed
// gives byte-identical CSVs.
func TestT16DeterminismDeltaMode(t *testing.T) {
	src := strings.Replace(faultySmoke(t), "mode: [state]", "mode: [delta]", 1)
	src = strings.Replace(src, "delta_buffer_max_bytes: 0", "delta_buffer_max_bytes: 64", 1)
	c, err := experiment.Load(strings.NewReader(src))
	if err != nil {
		t.Fatal(err)
	}
	if c.Mode[0] != "delta" || c.Sync.DeltaBufferMaxBytes != 64 {
		t.Fatal("smoke config no longer has the expected mode and sync lines")
	}
	a, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(csvBytes(t, a.Summary), csvBytes(t, b.Summary)) || !bytes.Equal(csvBytes(t, a.Series), csvBytes(t, b.Series)) {
		t.Error("a delta run of one seed is not reproducible")
	}
}

// Op mode runs next to state mode on the same trace; its traffic is ops and
// digest messages only, and the delta buffer limit stays out of its rows
// (tech.md §6.2, §10).
func TestRunSeedOpMode(t *testing.T) {
	c := loadSmoke(t)
	c.Mode = []string{"state", "op"}
	c.Topology = []string{"star", "gossip"}
	out, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	op := map[string]map[string]float64{} // by topology
	for _, r := range out.Summary {
		if r.BufferMax != "" {
			t.Fatalf("%s row buffer_max %q, want empty", r.Mode, r.BufferMax)
		}
		if r.Mode != "op" {
			continue
		}
		if op[r.Topo] == nil {
			op[r.Topo] = map[string]float64{}
		}
		op[r.Topo][r.Metric] = r.Value
	}
	for topo, m := range op {
		if m["converged"] != 1 || m["traffic_msgs_ops"] == 0 || m["traffic_msgs_digest"] == 0 {
			t.Errorf("op mode, %s: %v, want convergence with ops and digest messages", topo, m)
		}
		for _, k := range []string{"state", "delta", "ack"} {
			if _, ok := m["traffic_msgs_"+k]; ok {
				t.Errorf("op mode, %s, sent %s messages", topo, k)
			}
		}
	}
	if len(op) != 2 {
		t.Fatalf("op rows for topologies %v, want star and gossip", op)
	}
}

// T16 in op mode with every fault: one seed gives byte-identical CSVs.
func TestT16DeterminismOpMode(t *testing.T) {
	c, err := experiment.Load(strings.NewReader(strings.Replace(faultySmoke(t), "mode: [state]", "mode: [op]", 1)))
	if err != nil {
		t.Fatal(err)
	}
	c.Topology = []string{"star", "gossip"}
	a, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(csvBytes(t, a.Summary), csvBytes(t, b.Summary)) || !bytes.Equal(csvBytes(t, a.Series), csvBytes(t, b.Series)) {
		t.Error("an op run of one seed is not reproducible")
	}
}

// e0Kinds are the kinds with an op mix for E0 runs.
var e0Kinds = []struct{ kind, mix string }{
	{"gcounter", "inc: 1"},
	{"pncounter", "inc: 1, dec: 1"},
	{"lwwreg", "set: 1"},
	{"orset", "add: 2, remove: 1"},
	{"ormap", "put: 2, delete: 1"},
	{"rga", "insert: 2, delete_at: 1, move: 1"},
	{"listdoc", "add_record: 2, delete_record: 1, edit_field: 2, move_record: 1"},
}

// Full E0 (T3.4; short in go test -short, T18): with loss 0.3 in the heal
// phase too, dup 0.1, flaps, a long-offline device and a partition, every
// kind converges to the oracle in all three modes and both topologies.
// Delta mode with a truncating buffer is TestE0DeltaMode.
func TestE0AllModes(t *testing.T) {
	seeds := uint64(10)
	if testing.Short() {
		seeds = 2
	}
	faulty := faultySmoke(t)
	for _, k := range e0Kinds {
		t.Run(k.kind, func(t *testing.T) {
			src := withKind(t, faulty, k.kind, k.mix)
			c, err := experiment.Load(strings.NewReader(src))
			if err != nil {
				t.Fatal(err)
			}
			if c.Network.Loss != 0.3 || c.Heal.Clean {
				t.Fatal("the faulty smoke config no longer loses 30% in the heal phase")
			}
			c.Mode = []string{"state", "delta", "op"}
			c.Topology = []string{"star", "gossip"}
			for seed := uint64(1); seed <= seeds; seed++ {
				out, err := experiment.RunSeed(c, seed)
				if err != nil {
					t.Fatalf("seed %d: %v", seed, err)
				}
				converged := 0
				for _, r := range out.Summary {
					if r.Metric == "converged" {
						converged += int(r.Value)
					}
				}
				if converged != 6 {
					t.Fatalf("seed %d: %d of 6 runs converged", seed, converged)
				}
			}
		})
	}
}

// E0 in delta mode (T3.1; short in go test -short, T18): with loss 0.3,
// dup 0.1, flaps, a long-offline device and a partition, every run of every
// kind in both topologies converges to the oracle, with an unlimited delta
// buffer and with one small enough to fall back to full states, which
// changes the traffic.
func TestE0DeltaMode(t *testing.T) {
	seeds := uint64(10)
	if testing.Short() {
		seeds = 2
	}
	faulty := faultySmoke(t)
	for _, k := range e0Kinds {
		t.Run(k.kind, func(t *testing.T) {
			src := withKind(t, faulty, k.kind, k.mix)
			c, err := experiment.Load(strings.NewReader(src))
			if err != nil {
				t.Fatal(err)
			}
			c.Mode = []string{"delta"}
			c.Topology = []string{"star", "gossip"}
			traffic := map[int]float64{} // by buffer limit, over all runs
			for seed := uint64(1); seed <= seeds; seed++ {
				for _, limit := range []int{0, 64} {
					c.Sync.DeltaBufferMaxBytes = limit
					out, err := experiment.RunSeed(c, seed)
					if err != nil {
						t.Fatalf("seed %d, buffer %d: %v", seed, limit, err)
					}
					converged := 0
					for _, r := range out.Summary {
						switch r.Metric {
						case "converged":
							converged += int(r.Value)
						case "traffic_bytes":
							traffic[limit] += r.Value
						}
					}
					if converged != 2 {
						t.Fatalf("seed %d, buffer %d: %d of 2 runs converged", seed, limit, converged)
					}
				}
			}
			// A register's full state is the join of any of its deltas, so
			// the fallback costs the same bytes there.
			if k.kind != "lwwreg" && traffic[0] == traffic[64] {
				t.Errorf("the 64-byte buffer limit did not change the traffic (%v bytes)", traffic[0])
			}
		})
	}
}

func TestRunSeedNoConvergence(t *testing.T) {
	c := loadSmoke(t)
	c.Sync.Interval = experiment.Duration(100 * 24 * 3_600_000)
	c.Heal.Max = 1
	out, err := experiment.RunSeed(c, 1)
	if !errors.Is(err, experiment.ErrNoConvergence) {
		t.Fatalf("RunSeed = %v, want ErrNoConvergence", err)
	}
	if len(out.Summary) == 0 {
		t.Fatal("a failed run returned no rows to write")
	}
	// M5 (tech.md §10): a failed run says so and has no convergence time.
	for _, r := range out.Summary {
		switch r.Metric {
		case "converged":
			if r.Value != 0 {
				t.Errorf("converged = %v, want 0", r.Value)
			}
		case "convergence_ms", "convergence_rounds":
			t.Errorf("a run without convergence has %s", r.Metric)
		}
	}
}

func TestWriteFiles(t *testing.T) {
	out, err := experiment.RunSeed(loadSmoke(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "smoke")
	if err := out.WriteFiles(dir); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string][]byte{
		experiment.SummaryFile: csvBytes(t, out.Summary),
		experiment.SeriesFile:  csvBytes(t, out.Series),
	} {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s: err %v, content matches %v", name, err, bytes.Equal(got, want))
		}
	}
	f, err := os.Open(filepath.Join(dir, experiment.TrafficPNG))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := png.Decode(f); err != nil {
		t.Fatalf("%s is not a PNG: %v", experiment.TrafficPNG, err)
	}
}
