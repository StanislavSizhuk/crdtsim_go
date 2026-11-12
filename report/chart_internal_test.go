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
// numeric columns as "<name>: <value>".
func TestDescribe(t *testing.T) {
	l := metrics.Labels{Kind: "baseline", Mode: "delta", Topo: "star", Granularity: "record", BufferMax: "65536", SkewMs: ""}
	got := describe(l, []string{"kind", "mode", "topo", "granularity", "buffer_max", "skew_ms"})
	if want := "baseline LWW, дельта, зірка, запис, буфер, Б: 65536"; got != want {
		t.Errorf("describe = %q, want %q", got, want)
	}
}
