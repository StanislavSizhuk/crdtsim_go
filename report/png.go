package report

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"math"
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

// Line describes a line chart of one series metric: one line per run, that
// is per label set with its seed.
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
	runs := map[metrics.Labels]plotter.XYs{}
	for _, r := range rows {
		if !r.Series || r.Metric != l.Metric {
			continue
		}
		runs[r.Labels] = append(runs[r.Labels], plotter.XY{X: float64(r.T) / l.XScale, Y: r.Value / l.YScale})
	}
	if len(runs) == 0 {
		return fmt.Errorf("report: no series rows of metric %q", l.Metric)
	}
	lines := map[string]plotter.XYs{}
	names := legendNames(slices.Collect(maps.Keys(runs)))
	for run, xy := range runs {
		lines[names[run]] = xy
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
	return writePNG(w, vgimg.PngCanvas{Canvas: c})
}

// writePNG encodes the canvas and adds a pHYs chunk of DPI right after the
// header, so word processors place the figure at its size in centimetres
// instead of assuming 72 or 96 dpi.
func writePNG(w io.Writer, c vgimg.PngCanvas) error {
	var buf bytes.Buffer
	if _, err := c.WriteTo(&buf); err != nil {
		return fmt.Errorf("report: write png: %w", err)
	}
	b := buf.Bytes()
	// The signature (8 bytes) and the IHDR chunk (4 length, 4 type, 13
	// data, 4 CRC) always come first.
	const afterIHDR = 8 + 4 + 4 + 13 + 4
	if len(b) < afterIHDR || string(b[12:16]) != "IHDR" {
		return errors.New("report: png without an IHDR header")
	}
	ppm := uint32(math.Round(DPI / 0.0254)) // pixels per metre
	chunk := binary.BigEndian.AppendUint32(nil, 9)
	chunk = append(chunk, "pHYs"...)
	chunk = binary.BigEndian.AppendUint32(chunk, ppm)
	chunk = binary.BigEndian.AppendUint32(chunk, ppm)
	chunk = append(chunk, 1) // unit: metre
	chunk = binary.BigEndian.AppendUint32(chunk, crc32.ChecksumIEEE(chunk[4:]))
	for _, part := range [][]byte{b[:afterIHDR], chunk, b[afterIHDR:]} {
		if _, err := w.Write(part); err != nil {
			return fmt.Errorf("report: write png: %w", err)
		}
	}
	return nil
}

// legendNames names every run by kind, mode and topology, the parameter
// columns whose values differ between the runs, and the seed, so the runs
// of different sweep points never share a line.
func legendNames(runs []metrics.Labels) map[metrics.Labels]string {
	params := func(l metrics.Labels) [][2]string {
		return [][2]string{
			{"exp", l.Exp}, {"replicas", l.Replicas}, {"n", l.N}, {"loss", l.Loss}, {"dup", l.Dup},
			{"offline_ms", l.OfflineMs}, {"delete_ratio", l.DeleteRatio}, {"move_ratio", l.MoveRatio},
			{"skew_ms", l.SkewMs}, {"granularity", l.Granularity}, {"buffer_max", l.BufferMax},
		}
	}
	varies := make([]bool, len(params(metrics.Labels{})))
	for _, r := range runs {
		for i, p := range params(r) {
			varies[i] = varies[i] || p[1] != params(runs[0])[i][1]
		}
	}
	names := make(map[metrics.Labels]string, len(runs))
	for _, r := range runs {
		name := fmt.Sprintf("%s / %s / %s", r.Kind, r.Mode, r.Topo)
		for i, p := range params(r) {
			if varies[i] && p[1] != "" {
				name += fmt.Sprintf(", %s=%s", p[0], p[1])
			}
		}
		names[r] = name + fmt.Sprintf(", seed %d", r.Seed)
	}
	return names
}
