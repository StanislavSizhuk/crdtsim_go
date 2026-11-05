package report

import (
	"cmp"
	"fmt"
	"io"
	"maps"
	"slices"

	"gonum.org/v1/plot"
	"gonum.org/v1/plot/plotter"
	"gonum.org/v1/plot/plotutil"
	"gonum.org/v1/plot/vg"
	"gonum.org/v1/plot/vg/draw"
	"gonum.org/v1/plot/vg/vgimg"

	"github.com/StanislavSizhuk/crdtsim/metrics"
)

// DPI of the PNG figures that go into the report (tech.md §12.2).
const DPI = 300

// Line describes a line chart of one series metric: one line per run
// (kind, mode, topology, replicas, seed).
type Line struct {
	Metric string
	// Title and axis labels are in Ukrainian with units, like the report.
	Title, X, Y string
	// XScale and YScale divide t_ms and the value, to plot minutes or KiB.
	XScale, YScale float64
}

// PNG draws the chart from the series rows of l.Metric and writes it as a
// 16×10 cm PNG at DPI. Lines are ordered by name, so the image does not
// depend on row order.
func (l Line) PNG(w io.Writer, rows []metrics.Row) error {
	lines := map[string]plotter.XYs{}
	for _, r := range rows {
		if !r.Series || r.Metric != l.Metric {
			continue
		}
		name := fmt.Sprintf("%s / %s / %s, n=%s, seed %d", r.Kind, r.Mode, r.Topo, r.Replicas, r.Seed)
		lines[name] = append(lines[name], plotter.XY{X: float64(r.T) / l.XScale, Y: r.Value / l.YScale})
	}
	if len(lines) == 0 {
		return fmt.Errorf("report: no series rows of metric %q", l.Metric)
	}

	p := plot.New()
	p.Title.Text = l.Title
	p.X.Label.Text = l.X
	p.Y.Label.Text = l.Y
	p.Add(plotter.NewGrid())
	p.Legend.Top = true
	p.Legend.Left = true
	for i, name := range slices.Sorted(maps.Keys(lines)) {
		xy := lines[name]
		slices.SortStableFunc(xy, func(a, b plotter.XY) int { return cmp.Compare(a.X, b.X) })
		line, err := plotter.NewLine(xy)
		if err != nil {
			return fmt.Errorf("report: line %s: %w", name, err)
		}
		line.Color = plotutil.Color(i)
		line.Width = vg.Points(1.2)
		p.Add(line)
		p.Legend.Add(name, line)
	}

	c := vgimg.NewWith(vgimg.UseWH(16*vg.Centimeter, 10*vg.Centimeter), vgimg.UseDPI(DPI))
	p.Draw(draw.New(c))
	if _, err := (vgimg.PngCanvas{Canvas: c}).WriteTo(w); err != nil {
		return fmt.Errorf("report: write png: %w", err)
	}
	return nil
}
