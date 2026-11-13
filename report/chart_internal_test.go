package report

import (
	"slices"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/metrics"
)

// §12.2: lines are numbered once for the whole chart, so a line keeps its
// color and marker in every panel, also when a panel lacks some lines;
// modes and topologies come in display order, numbers as numbers.
func TestPrepareOrderAndColors(t *testing.T) {
	c := Chart{ID: "c", Metric: "m", X: "replicas", Lines: []string{"mode"}, Panels: "topo", Title: "t", XLabel: "x", YLabel: "y"}
	s := func(mode, topo, replicas string) metrics.Stat {
		return metrics.Stat{Labels: metrics.Labels{Mode: mode, Topo: topo, Replicas: replicas}, Metric: "m", Seeds: 1, Mean: 1}
	}
	// star has state and op, gossip has delta and op.
	d, err := c.prepare([]metrics.Stat{
		s("op", "gossip", "16"), s("delta", "gossip", "4"), s("op", "star", "4"),
		s("state", "star", "16"), s("state", "star", "4"), s("op", "gossip", "4"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"зірка", "gossip (P2P)"}; !slices.Equal(d.panels, want) {
		t.Errorf("panels %q, want %q", d.panels, want)
	}
	if want := []string{"стан", "дельта", "операції"}; !slices.Equal(d.lines, want) {
		t.Errorf("lines %q, want %q", d.lines, want)
	}
	op := slices.Index(d.lines, "операції")
	for panel := range d.panels {
		if _, ok := d.points[[2]int{panel, op}]; !ok {
			t.Errorf("panel %d has no points of op under line %d", panel, op)
		}
	}
	if _, ok := d.points[[2]int{0, 1}]; ok {
		t.Error("star has points of delta")
	}
	if pts := d.points[[2]int{0, 0}]; len(pts) != 2 || pts[0].x != 4 || pts[1].x != 16 {
		t.Errorf("state on star at %+v, want x 4 then 16", pts)
	}
}

// Legends name kinds, modes, topologies and granularities in Ukrainian and
// numeric columns as "<name>: <value>", durations in their largest whole
// unit and the delta buffer in bytes, 0 being no limit (§12.2).
func TestDescribe(t *testing.T) {
	l := metrics.Labels{Kind: "baseline", Mode: "delta", Topo: "star", Granularity: "record", BufferMax: "65536", SkewMs: ""}
	got := describe(l, []string{"kind", "mode", "topo", "granularity", "buffer_max", "skew_ms"})
	if want := "baseline LWW, дельта, зірка, запис, буфер: 64 КіБ"; got != want {
		t.Errorf("describe = %q, want %q", got, want)
	}
	for _, tt := range []struct{ col, v, want string }{
		{"offline_ms", "3600000", "1 год"}, {"offline_ms", "259200000", "72 год"}, {"offline_ms", "600000", "10 хв"},
		{"skew_ms", "100", "100 мс"}, {"skew_ms", "60000", "1 хв"}, {"skew_ms", "0", "0"}, {"skew_ms", "1500", "1500 мс"},
		{"buffer_max", "0", "без обмеження"}, {"buffer_max", "1048576", "1 МіБ"}, {"buffer_max", "100", "100 Б"},
		{"replicas", "16", "16"}, {"loss", "0.3", "0.3"}, {"mode", "op", "операції"}, {"kind", "crdt", "crdt"},
	} {
		if got := display(tt.col, tt.v); got != tt.want {
			t.Errorf("display(%s, %s) = %q, want %q", tt.col, tt.v, got, tt.want)
		}
	}
}

// Log axes label 1, 2 and 5 times the powers of ten in plain numbers, and
// only the powers on an axis wider than 2.5 decades.
func TestLogTicks(t *testing.T) {
	labels := func(lo, hi float64) []string {
		var l []string
		for _, tk := range (logTicks{}).Ticks(lo, hi) {
			if tk.Label != "" {
				l = append(l, tk.Label)
			}
		}
		return l
	}
	if got, want := labels(4, 64), []string{"5", "10", "20", "50"}; !slices.Equal(got, want) {
		t.Errorf("4..64: %q, want %q", got, want)
	}
	if got, want := labels(0.05, 2), []string{"0.05", "0.1", "0.2", "0.5", "1", "2"}; !slices.Equal(got, want) {
		t.Errorf("0.05..2: %q, want %q", got, want)
	}
	if got, want := labels(10, 1e8), []string{"10", "100", "1000", "10000", "100000", "1e+06", "1e+07", "1e+08"}; !slices.Equal(got, want) {
		t.Errorf("10..1e8: %q, want %q", got, want)
	}
	// E6 sizes, three decades: dense labels collided there.
	if got, want := labels(100, 100_000), []string{"100", "1000", "10000", "100000"}; !slices.Equal(got, want) {
		t.Errorf("100..1e5: %q, want %q", got, want)
	}
	// E1 op counts, two decades: still dense.
	if got, want := labels(104, 10_000), []string{"200", "500", "1000", "2000", "5000", "10000"}; !slices.Equal(got, want) {
		t.Errorf("104..1e4: %q, want %q", got, want)
	}
}
