package report_test

import (
	"bytes"
	"encoding/binary"
	"image/png"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/report"
)

// trafficChart draws traffic over the replica count, a line per mode and a
// panel per topology.
var trafficChart = report.Chart{
	ID: "traffic", Metric: "traffic_bytes", X: "replicas", Lines: []string{"mode"}, Panels: "topo",
	Title: "Трафік від кількості реплік", XLabel: "Кількість реплік", YLabel: "Трафік, КіБ", YScale: 1024,
}

// stat is a summary stat of one label set.
func stat(kind, mode, topo, replicas, metric string, mean, ci float64) metrics.Stat {
	return metrics.Stat{
		Labels: metrics.Labels{Exp: "e2", Kind: kind, Mode: mode, Topo: topo, Replicas: replicas, Loss: "0", Dup: "0"},
		Metric: metric, Seeds: 10, Mean: mean, CI95: ci,
	}
}

// grid returns traffic stats for every mode, topology and replica count.
func grid(topos ...string) []metrics.Stat {
	var stats []metrics.Stat
	for _, topo := range topos {
		for i, mode := range []string{"state", "delta", "op"} {
			for _, n := range []string{"4", "16", "64"} {
				stats = append(stats, stat("orset", mode, topo, n, "traffic_bytes", float64(1000*(i+1)*len(n)), 50))
			}
		}
	}
	return stats
}

// pngInfo decodes a PNG and returns its size and its pHYs density in pixels
// per metre (0 without the chunk).
func pngInfo(t *testing.T, b []byte) (w, h int, ppm uint32) {
	t.Helper()
	img, err := png.Decode(bytes.NewReader(b))
	if err != nil {
		t.Fatalf("output is not a PNG: %v", err)
	}
	if i := bytes.Index(b, []byte("pHYs")); i >= 0 {
		x, y := binary.BigEndian.Uint32(b[i+4:]), binary.BigEndian.Uint32(b[i+8:])
		if x != y || b[i+12] != 1 {
			t.Fatalf("pHYs %d×%d unit %d, want square pixels per metre", x, y, b[i+12])
		}
		ppm = x
	}
	return img.Bounds().Dx(), img.Bounds().Dy(), ppm
}

// T5.2 criterion: the PNG is 300 dpi, by its size, 16 cm wide and 10 cm per
// row of two panels, and by its pHYs chunk.
func TestChartPNG300DPI(t *testing.T) {
	for _, tt := range []struct {
		topos []string
		rows  int
	}{{[]string{"star"}, 1}, {[]string{"star", "gossip"}, 1}, {[]string{"star", "gossip", "mesh"}, 2}} {
		var buf bytes.Buffer
		if err := trafficChart.PNG(&buf, grid(tt.topos...)); err != nil {
			t.Fatal(err)
		}
		w, h, ppm := pngInfo(t, buf.Bytes())
		wantH := 1181 * tt.rows // 10 cm at 300 dpi
		if w < 1885 || w > 1895 || h < wantH-3 || h > wantH+3 {
			t.Errorf("%d panels: %d×%d px, want about 1890×%d", len(tt.topos), w, h, wantH)
		}
		if ppm != 11811 { // 300 dpi = 11811 px/m
			t.Errorf("pHYs %d px/m, want 11811", ppm)
		}
	}
	var line bytes.Buffer
	rows := []metrics.Row{{Labels: metrics.Labels{Kind: "gcounter", Seed: 1}, Point: metrics.Point{Metric: "traffic_bytes", Value: 1}, Series: true}}
	if err := chart.PNG(&line, rows); err != nil {
		t.Fatal(err)
	}
	if _, _, ppm := pngInfo(t, line.Bytes()); ppm != 11811 {
		t.Errorf("traffic.png pHYs %d px/m, want 11811", ppm)
	}
}

// Series charts draw the mean over model time from series stats.
func TestChartSeries(t *testing.T) {
	c := report.Chart{ID: "tomb", Metric: "tombstones", X: "t", Lines: []string{"mode"}, Title: "Надгробки", XLabel: "Час, хв", YLabel: "Надгробків", XScale: 60_000}
	var stats []metrics.Stat
	for _, mode := range []string{"state", "op"} {
		for i := range 5 {
			s := stat("orset", mode, "star", "8", "tombstones", float64(i*10), 2)
			s.Series, s.T = true, int64(i)*60_000
			stats = append(stats, s)
		}
	}
	var buf bytes.Buffer
	if err := c.PNG(&buf, stats); err != nil {
		t.Fatal(err)
	}
	if err := c.PNG(&buf, grid("star")); err == nil {
		t.Error("a series chart drew summary stats")
	}
}

// §12.2: a chart never averages or hides runs silently. Label sets that
// differ outside x, lines, panels and where, a row without a numeric x, no
// rows, too many lines and non-positive values on a log axis are errors.
func TestChartErrors(t *testing.T) {
	twoLoss := grid("star")
	for _, s := range grid("star") {
		s.Loss = "0.1"
		twoLoss = append(twoLoss, s)
	}
	noX := append(grid("star"), stat("orset", "state", "star", "", "traffic_bytes", 1, 0))
	var nine []metrics.Stat
	for i := range 9 {
		nine = append(nine, stat("orset", "state", "star", "4", "traffic_bytes", 1, 0))
		nine[i].Kind = string(rune('a' + i))
	}
	byKind := trafficChart
	byKind.Lines = []string{"kind"}
	logY := trafficChart
	logY.LogY = true
	zero := grid("star")
	zero[0].Mean = 0
	tests := []struct {
		name  string
		c     report.Chart
		stats []metrics.Stat
		msg   string
	}{
		{"another column differs", trafficChart, twoLoss, "loss"},
		{"empty x", trafficChart, noX, "x replicas"},
		{"no rows", trafficChart, grid("star")[:0], "no rows"},
		{"other metric only", trafficChart, []metrics.Stat{stat("orset", "state", "star", "4", "traffic_msgs", 1, 0)}, "no rows"},
		{"nine lines", byKind, nine, "lines"},
		{"zero on a log axis", logY, zero, "logarithmic"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			err := tt.c.PNG(&buf, tt.stats)
			if err == nil || !strings.Contains(err.Error(), tt.msg) {
				t.Fatalf("PNG = %v, want an error mentioning %q", err, tt.msg)
			}
		})
	}
	where := trafficChart
	where.Where = map[string]string{"loss": "0.1"}
	var buf bytes.Buffer
	if err := where.PNG(&buf, twoLoss); err != nil {
		t.Errorf("where that picks one loss: %v", err)
	}
}

// The SVG is an element for inline use: no XML prolog, a width that follows
// the page and the proportions kept by the view box.
func TestChartSVG(t *testing.T) {
	var buf bytes.Buffer
	if err := trafficChart.SVG(&buf, grid("star", "gossip")); err != nil {
		t.Fatal(err)
	}
	svg := buf.String()
	head := svg[:strings.IndexByte(svg, '>')]
	if !strings.HasPrefix(svg, "<svg") || !strings.Contains(head, `width="100%"`) || !strings.Contains(head, "viewBox=") ||
		strings.Contains(head, "height=") || strings.Count(head, "width=") != 1 {
		t.Fatalf("svg head %q", head)
	}
	for _, want := range []string{"Трафік від кількості реплік", "зірка", "gossip (P2P)", "стан", "дельта", "операції"} {
		if !strings.Contains(svg, want) {
			t.Errorf("svg has no text %q", want)
		}
	}
	if !strings.HasSuffix(strings.TrimSpace(svg), "</svg>") {
		t.Error("svg is not closed")
	}
}

// §12.1: what the report cannot draw is a config error.
func TestSpecValidate(t *testing.T) {
	ok := report.Spec{Table: []string{"traffic_bytes", "convergence_ms"}, Charts: []report.Chart{trafficChart}}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid spec: %v", err)
	}
	if err := (report.Spec{}).Validate(); err != nil {
		t.Fatalf("empty spec: %v", err)
	}
	change := func(f func(*report.Chart)) report.Spec {
		c := trafficChart
		c.Lines = append([]string(nil), c.Lines...)
		f(&c)
		return report.Spec{Charts: []report.Chart{c}}
	}
	bad := map[string]report.Spec{
		"metric twice in table": {Table: []string{"a", "a"}},
		"empty table metric":    {Table: []string{""}},
		"id used twice":         {Charts: []report.Chart{trafficChart, trafficChart}},
		"bad id":                change(func(c *report.Chart) { c.ID = "Traffic chart" }),
		"no metric":             change(func(c *report.Chart) { c.Metric = "" }),
		"x unknown":             change(func(c *report.Chart) { c.X = "nodes" }),
		"x not numeric":         change(func(c *report.Chart) { c.X = "kind" }),
		"lines unknown":         change(func(c *report.Chart) { c.Lines = []string{"colour"} }),
		"x in lines":            change(func(c *report.Chart) { c.Lines = []string{"replicas"} }),
		"line twice":            change(func(c *report.Chart) { c.Lines = []string{"mode", "mode"} }),
		"panels in lines":       change(func(c *report.Chart) { c.Panels = "mode" }),
		"panels unknown":        change(func(c *report.Chart) { c.Panels = "colour" }),
		"where unknown":         change(func(c *report.Chart) { c.Where = map[string]string{"colour": "red"} }),
		"no title":              change(func(c *report.Chart) { c.Title = "" }),
		"no y label":            change(func(c *report.Chart) { c.YLabel = "" }),
		"negative scale":        change(func(c *report.Chart) { c.YScale = -1 }),
	}
	for name, s := range bad {
		if err := s.Validate(); err == nil {
			t.Errorf("%s: Validate accepted %+v", name, s)
		}
	}
}

// Numbers of the tables have 4 significant digits in plain notation.
func TestFormatNumber(t *testing.T) {
	for v, want := range map[float64]string{
		0: "0", 2.5: "2.500", 1234567: "1234567", 1234.4: "1234", 0.012345: "0.01235",
		-12.3456: "-12.35", 100: "100.0",
	} {
		if got := report.FormatNumber(v); got != want {
			t.Errorf("FormatNumber(%v) = %q, want %q", v, got, want)
		}
	}
}
