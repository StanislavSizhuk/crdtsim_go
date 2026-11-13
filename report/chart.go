package report

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"image/color"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"gonum.org/v1/plot"
	"gonum.org/v1/plot/plotter"
	"gonum.org/v1/plot/plotutil"
	"gonum.org/v1/plot/vg"
	"gonum.org/v1/plot/vg/draw"
	"gonum.org/v1/plot/vg/vgimg"
	"gonum.org/v1/plot/vg/vgsvg"

	"github.com/StanislavSizhuk/crdtsim/metrics"
)

// palette is the categorical palette of the dataviz guide in its fixed
// order (tech.md §12.2). A line keeps its color in every panel.
var palette = []color.RGBA{
	{0x2a, 0x78, 0xd6, 0xff}, // blue
	{0xeb, 0x68, 0x34, 0xff}, // orange
	{0x1b, 0xaf, 0x7a, 0xff}, // aqua
	{0xed, 0xa1, 0x00, 0xff}, // yellow
	{0xe8, 0x7b, 0xa4, 0xff}, // magenta
	{0x00, 0x83, 0x00, 0xff}, // green
	{0x62, 0x50, 0xd6, 0xff}, // violet
	{0xe3, 0x49, 0x48, 0xff}, // red
}

var (
	inkColor  = color.RGBA{0x0b, 0x0b, 0x0b, 0xff}
	gridColor = color.RGBA{0xe1, 0xe0, 0xd9, 0xff}
)

// Chart sizes of tech.md §12.2.
const (
	chartWidth   = 16 * vg.Centimeter
	rowHeight    = 10 * vg.Centimeter
	titleHeight  = 1 * vg.Centimeter
	panelsPerRow = 2
)

// point is one mean of a line, with its interval, in chart units.
type point struct {
	x, y, ci float64
	seeds    int
}

// chartData is a chart ready to draw: panels and lines in display order
// and the points of every line in every panel, sorted by x.
type chartData struct {
	panels []string // names; one unnamed panel without panels
	lines  []string // names; colors and shapes follow this order
	points map[[2]int][]point
}

// prepare selects the stats of the chart and checks that every drawn point
// stands for exactly one label set (tech.md §12.2).
func (c Chart) prepare(stats []metrics.Stat) (chartData, error) {
	series := c.X == TimeX
	xScale, yScale := orOne(c.XScale), orOne(c.YScale)
	type cellKey struct{ panel, line, x string }
	cells := map[cellKey]metrics.Stat{}
	panelOf, lineOf := map[string]metrics.Labels{}, map[string]metrics.Labels{}
	for _, s := range stats {
		if s.Metric != c.Metric || s.Series != series || !c.matches(s.Labels) {
			continue
		}
		x := strconv.FormatInt(s.T, 10)
		if !series {
			x = value(s.Labels, c.X)
			if _, err := strconv.ParseFloat(x, 64); err != nil {
				return chartData{}, fmt.Errorf("report: chart %s: a row of %s has x %s = %q", c.ID, c.Metric, c.X, x)
			}
		}
		k := cellKey{panel: key(s.Labels, panelCols(c.Panels)), line: key(s.Labels, c.Lines), x: x}
		if prev, ok := cells[k]; ok {
			return chartData{}, fmt.Errorf("report: chart %s: label sets differ in %s, which is not x, lines, panels or where",
				c.ID, strings.Join(differing(prev.Labels, s.Labels), ", "))
		}
		cells[k] = s
		panelOf[k.panel], lineOf[k.line] = s.Labels, s.Labels
	}
	if len(cells) == 0 {
		return chartData{}, fmt.Errorf("report: chart %s: no rows of metric %s", c.ID, c.Metric)
	}
	panelKeys := sortedKeys(panelOf, panelCols(c.Panels))
	lineKeys := sortedKeys(lineOf, c.Lines)
	if len(lineKeys) > len(palette) {
		return chartData{}, fmt.Errorf("report: chart %s has %d lines, at most %d", c.ID, len(lineKeys), len(palette))
	}
	d := chartData{points: map[[2]int][]point{}}
	for _, k := range panelKeys {
		d.panels = append(d.panels, describe(panelOf[k], panelCols(c.Panels)))
	}
	for _, k := range lineKeys {
		d.lines = append(d.lines, describe(lineOf[k], c.Lines))
	}
	for k, s := range cells {
		x, _ := strconv.ParseFloat(k.x, 64)
		p := point{x: x / xScale, y: s.Mean / yScale, ci: s.CI95 / yScale, seeds: s.Seeds}
		if c.LogX && p.x <= 0 || c.LogY && p.y <= 0 {
			return chartData{}, fmt.Errorf("report: chart %s: value %v at x %v on a logarithmic axis", c.ID, p.y, p.x)
		}
		at := [2]int{slices.Index(panelKeys, k.panel), slices.Index(lineKeys, k.line)}
		d.points[at] = append(d.points[at], p)
	}
	for _, pts := range d.points {
		slices.SortFunc(pts, func(a, b point) int { return cmp.Compare(a.x, b.x) })
	}
	return d, nil
}

func orOne(v float64) float64 {
	if v == 0 {
		return 1
	}
	return v
}

func panelCols(panels string) []string {
	if panels == "" {
		return nil
	}
	return []string{panels}
}

// matches reports whether a label set passes the where filter.
func (c Chart) matches(l metrics.Labels) bool {
	for col, v := range c.Where {
		if value(l, col) != v {
			return false
		}
	}
	return true
}

// key joins the values of columns; the unit separator never occurs in a
// label.
func key(l metrics.Labels, cols []string) string {
	vals := make([]string, len(cols))
	for i, col := range cols {
		vals[i] = value(l, col)
	}
	return strings.Join(vals, "\x1f")
}

// sortedKeys orders keys by their column values (compareColumn).
func sortedKeys(of map[string]metrics.Labels, cols []string) []string {
	keys := slices.Collect(maps.Keys(of))
	slices.SortFunc(keys, func(a, b string) int {
		for _, col := range cols {
			if c := compareColumn(col, value(of[a], col), value(of[b], col)); c != 0 {
				return c
			}
		}
		return strings.Compare(a, b)
	})
	return keys
}

// Display orders of kinds, modes, topologies and benchmarks: the order of
// the name lists of tech.md §12.1 and of the dictionary of §12.2.
var displayOrder = map[string][]string{
	"kind":  {"gcounter", "pncounter", "lwwreg", "orset", "ormap", "rga", "listdoc", "baseline"},
	"mode":  {"state", "delta", "op"},
	"topo":  {"star", "gossip"},
	"bench": {"join_full", "join_delta", "apply_op", "marshal_binary", "unmarshal_binary"},
}

// compareColumn orders two values of a column: kinds, modes, topologies and
// benchmarks in display order, other values like CSV labels, numbers as numbers.
func compareColumn(col, a, b string) int {
	order := displayOrder[col]
	ia, ib := slices.Index(order, a), slices.Index(order, b)
	switch {
	case ia >= 0 && ib >= 0:
		return cmp.Compare(ia, ib)
	case ia >= 0:
		return -1
	case ib >= 0:
		return 1
	}
	return compareValues(a, b)
}

func compareValues(a, b string) int {
	x, errA := strconv.ParseFloat(a, 64)
	y, errB := strconv.ParseFloat(b, 64)
	if errA == nil && errB == nil {
		if c := cmp.Compare(x, y); c != 0 {
			return c
		}
	}
	return strings.Compare(a, b)
}

// differing lists the label columns, exp included, whose values differ.
func differing(a, b metrics.Labels) []string {
	var cols []string
	if a.Exp != b.Exp {
		cols = append(cols, "exp")
	}
	for _, col := range columns {
		if col.get(a) != col.get(b) {
			cols = append(cols, col.name)
		}
	}
	return cols
}

// PNG draws the chart from summary stats, or from series stats when x is t,
// and writes it as a PNG of 16 cm width at 300 dpi.
func (c Chart) PNG(w io.Writer, stats []metrics.Stat) error {
	d, err := c.prepare(stats)
	if err != nil {
		return err
	}
	canvas := vgimg.NewWith(vgimg.UseWH(chartWidth, c.height(d)), vgimg.UseDPI(DPI))
	if err := c.draw(draw.New(canvas), d); err != nil {
		return err
	}
	return writePNG(w, vgimg.PngCanvas{Canvas: canvas})
}

// SVG draws the chart like PNG as an SVG element for inline use: no XML
// prolog, and a width that follows the page while the view box keeps the
// proportions.
func (c Chart) SVG(w io.Writer, stats []metrics.Stat) error {
	d, err := c.prepare(stats)
	if err != nil {
		return err
	}
	canvas := vgsvg.New(chartWidth, c.height(d))
	if err := c.draw(draw.New(canvas), d); err != nil {
		return err
	}
	var buf bytes.Buffer
	if _, err := canvas.WriteTo(&buf); err != nil {
		return fmt.Errorf("report: write svg: %w", err)
	}
	svg := buf.String()
	start := strings.Index(svg, "<svg")
	if start < 0 {
		return errors.New("report: svg output without an svg element")
	}
	svg = svg[start:]
	end := strings.IndexByte(svg, '>')
	head := svg[:end]
	for _, attr := range []string{"width", "height"} {
		head = dropAttr(head, attr)
	}
	_, err = io.WriteString(w, head+` width="100%"`+svg[end:])
	return err
}

// dropAttr removes attr="…" from an element head.
func dropAttr(head, attr string) string {
	i := strings.Index(head, " "+attr+`="`)
	if i < 0 {
		return head
	}
	j := strings.IndexByte(head[i+len(attr)+3:], '"')
	return head[:i] + head[i+len(attr)+3+j+1:]
}

func (c Chart) height(d chartData) vg.Length {
	return rowHeight * vg.Length((len(d.panels)+panelsPerRow-1)/panelsPerRow)
}

// draw lays out the title on top, the legend on the right when there are
// several lines, and the panels, up to two per row, in the rest.
func (c Chart) draw(dc draw.Canvas, d chartData) error {
	dc.SetColor(color.White)
	dc.Fill(dc.Rectangle.Path())

	title := plot.New().Title.TextStyle
	title.Color = inkColor
	title.Font.Size = vg.Points(11)
	title.XAlign = draw.XCenter
	title.YAlign = draw.YCenter
	dc.FillText(title, vg.Point{X: (dc.Min.X + dc.Max.X) / 2, Y: dc.Max.Y - titleHeight/2}, c.Title)
	area := dc
	area.Max.Y -= titleHeight

	if len(d.lines) > 1 {
		all := c.legend(d, nil)
		width := legendWidth(all, d.lines)
		if width <= maxSideLegend {
			lc := area
			lc.Min.X = area.Max.X - width
			all.Draw(lc)
			area.Max.X -= width
		} else {
			area.Min.Y += c.bottomLegend(area, d, width)
		}
	}

	rows, cols := (len(d.panels)+panelsPerRow-1)/panelsPerRow, min(len(d.panels), panelsPerRow)
	plots := make([][]*plot.Plot, rows)
	for r := range plots {
		plots[r] = make([]*plot.Plot, cols)
	}
	xr, yr := c.ranges(d)
	for i, name := range d.panels {
		p, err := c.panel(d, i, name)
		if err != nil {
			return err
		}
		// Small multiples share their axes, so panels compare at a glance.
		p.X.Min, p.X.Max, p.Y.Min, p.Y.Max = xr[0], xr[1], yr[0], yr[1]
		plots[i/cols][i%cols] = p
	}
	tiles := draw.Tiles{Rows: rows, Cols: cols, PadX: vg.Millimeter * 4, PadY: vg.Millimeter * 4, PadRight: vg.Millimeter * 2}
	canvases := plot.Align(plots, tiles, area)
	for r := range plots {
		for col, p := range plots[r] {
			if p != nil {
				p.Draw(canvases[r][col])
			}
		}
	}
	return nil
}

// ranges returns the x and y ranges of all panels, intervals included. A
// linear y axis of values that are never negative starts at zero, so the
// heights of lines compare honestly.
func (c Chart) ranges(d chartData) (x, y [2]float64) {
	x = [2]float64{math.Inf(1), math.Inf(-1)}
	y = x
	for _, pts := range d.points {
		for _, p := range pts {
			low := p.y - p.ci
			if c.LogY {
				low = max(low, p.y*0.01)
			}
			x = [2]float64{min(x[0], p.x), max(x[1], p.x)}
			y = [2]float64{min(y[0], low), max(y[1], p.y+p.ci)}
		}
	}
	if !c.LogY && y[0] >= 0 {
		y[0] = 0
	}
	if y[0] == y[1] {
		y[1] = y[0] + 1
	}
	if x[0] == x[1] {
		x[0], x[1] = x[0]-0.5, x[1]+0.5
	}
	return x, y
}

// plainTicks are the default ticks with labels without trailing zeros:
// "250", not "250.00".
type plainTicks struct{}

func (plainTicks) Ticks(lo, hi float64) []plot.Tick {
	ticks := plot.DefaultTicks{}.Ticks(lo, hi)
	for i, t := range ticks {
		if strings.Contains(t.Label, ".") {
			ticks[i].Label = strings.TrimRight(strings.TrimRight(t.Label, "0"), ".")
		}
	}
	return ticks
}

// logTicks mark 1, 2 and 5 times the powers of ten, labelled in plain
// numbers ("20", "0.5", "1e+06" only from a million on), with minor ticks
// at the other multiples. On an axis wider than 2.5 decades only the powers
// of ten get labels: over the three decades of E6, "50000" and "100000"
// collide.
type logTicks struct{}

func (logTicks) Ticks(lo, hi float64) []plot.Tick {
	if lo <= 0 || hi < lo {
		return nil
	}
	first, last := math.Floor(math.Log10(lo)), math.Ceil(math.Log10(hi))
	dense := math.Log10(hi/lo) <= 2.5
	var ticks []plot.Tick
	for e := first; e <= last; e++ {
		p := math.Pow(10, e)
		for m := 1; m <= 9; m++ {
			v := float64(m) * p
			if v < lo*(1-1e-9) || v > hi*(1+1e-9) {
				continue
			}
			t := plot.Tick{Value: v}
			if m == 1 || dense && (m == 2 || m == 5) {
				t.Label = strconv.FormatFloat(v, 'g', -1, 64)
			}
			ticks = append(ticks, t)
		}
	}
	return ticks
}

// panel builds the plot of one panel.
func (c Chart) panel(d chartData, i int, name string) (*plot.Plot, error) {
	p := plot.New()
	p.BackgroundColor = color.Transparent
	p.Title.Text = name
	p.Title.TextStyle.Font.Size = vg.Points(10)
	p.X.Label.Text, p.Y.Label.Text = c.XLabel, c.YLabel
	for _, a := range []*plot.Axis{&p.X, &p.Y} {
		a.Label.TextStyle.Color = inkColor
		a.Tick.Label.Color = inkColor
		a.Color = inkColor
		a.Tick.Color = inkColor
	}
	p.X.Tick.Marker, p.Y.Tick.Marker = plainTicks{}, plainTicks{}
	if c.LogX {
		p.X.Scale, p.X.Tick.Marker = plot.LogScale{}, logTicks{}
	}
	if c.LogY {
		p.Y.Scale, p.Y.Tick.Marker = plot.LogScale{}, logTicks{}
	}
	grid := plotter.NewGrid()
	grid.Vertical.Color, grid.Horizontal.Color = gridColor, gridColor
	grid.Vertical.Width, grid.Horizontal.Width = vg.Points(0.5), vg.Points(0.5)
	p.Add(grid)
	// All bands go below all lines, so no band covers another line.
	if c.X == TimeX {
		for l := range d.lines {
			if err := c.addBand(p, d.points[[2]int{i, l}], l); err != nil {
				return nil, err
			}
		}
	}
	for l := range d.lines {
		pts, ok := d.points[[2]int{i, l}]
		if !ok {
			continue
		}
		if err := c.addLine(p, pts, l); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// addBand adds the translucent ± ci95 band of a series line.
func (c Chart) addBand(p *plot.Plot, pts []point, l int) error {
	band := c.band(pts)
	if band == nil {
		return nil
	}
	poly, err := plotter.NewPolygon(band)
	if err != nil {
		return fmt.Errorf("report: chart %s: %w", c.ID, err)
	}
	col := palette[l]
	// NRGBA: color.RGBA would need premultiplied components.
	poly.Color = color.NRGBA{R: col.R, G: col.G, B: col.B, A: 0x40}
	poly.LineStyle.Width = 0
	p.Add(poly)
	return nil
}

// addLine adds one line: a dashed or solid mean for a series, markers and
// error bars for a summary chart.
func (c Chart) addLine(p *plot.Plot, pts []point, l int) error {
	xys := make(plotter.XYs, len(pts))
	for i, pt := range pts {
		xys[i] = plotter.XY{X: pt.x, Y: pt.y}
	}
	col := palette[l]
	if c.X == TimeX {
		line, err := plotter.NewLine(xys)
		if err != nil {
			return fmt.Errorf("report: chart %s: %w", c.ID, err)
		}
		line.Color, line.Width, line.Dashes = col, vg.Points(1.5), plotutil.Dashes(l)
		p.Add(line)
		return nil
	}
	line, scatter, err := plotter.NewLinePoints(xys)
	if err != nil {
		return fmt.Errorf("report: chart %s: %w", c.ID, err)
	}
	line.Color, line.Width = col, vg.Points(1.5)
	scatter.Color, scatter.Shape, scatter.Radius = col, plotutil.Shape(l), vg.Points(3)
	errs := errorBars{XYs: xys, YErrors: make(plotter.YErrors, len(pts))}
	for i, pt := range pts {
		low := pt.ci
		if c.LogY {
			low = min(low, pt.y*0.99)
		}
		errs.YErrors[i].Low, errs.YErrors[i].High = low, pt.ci
	}
	bars, err := plotter.NewYErrorBars(errs)
	if err != nil {
		return fmt.Errorf("report: chart %s: %w", c.ID, err)
	}
	bars.Color, bars.Width, bars.CapWidth = col, vg.Points(1), vg.Points(5)
	p.Add(line, bars, scatter)
	return nil
}

// errorBars pairs the means with their ± ci95 for plotter.YErrorBars.
type errorBars struct {
	plotter.XYs
	plotter.YErrors
}

// band returns the polygon mean ± ci95 of a series line, or nil if every
// interval is zero.
func (c Chart) band(pts []point) plotter.XYs {
	if !slices.ContainsFunc(pts, func(p point) bool { return p.ci > 0 }) {
		return nil
	}
	poly := make(plotter.XYs, 0, 2*len(pts))
	for _, p := range pts {
		poly = append(poly, plotter.XY{X: p.x, Y: p.y + p.ci})
	}
	for i := len(pts) - 1; i >= 0; i-- {
		low := pts[i].y - pts[i].ci
		if c.LogY {
			low = max(low, pts[i].y*0.01)
		}
		poly = append(poly, plotter.XY{X: pts[i].x, Y: low})
	}
	return poly
}

// maxSideLegend is the widest legend kept as a column on the right; a
// wider one goes below the panels, so it does not squeeze them.
const maxSideLegend = 4 * vg.Centimeter

// bottomLegend draws the legend in a grid of equal cells at the bottom of
// area and returns the height it takes.
func (c Chart) bottomLegend(area draw.Canvas, d chartData, cell vg.Length) vg.Length {
	cols := max(1, int((area.Max.X-area.Min.X)/cell))
	rows := (len(d.lines) + cols - 1) / cols
	probe := c.legend(d, nil)
	rowH := probe.TextStyle.Height("Ag") + 2*vg.Millimeter
	for l := range d.lines {
		lc := area
		lc.Min.X = area.Min.X + vg.Length(l%cols)*cell
		lc.Max.X = lc.Min.X + cell
		lc.Max.Y = area.Min.Y + vg.Length(rows-l/cols)*rowH
		lc.Min.Y = lc.Max.Y - rowH
		one := c.legend(d, []int{l})
		one.Draw(lc)
	}
	return vg.Length(rows)*rowH + 2*vg.Millimeter
}

// legend lists the given lines of the chart, all for nil, with their color
// and marker or dash pattern, so it is the key of all panels.
func (c Chart) legend(d chartData, only []int) plot.Legend {
	legend := plot.NewLegend()
	legend.Top, legend.Left = true, true
	legend.TextStyle.Color = inkColor
	legend.TextStyle.Font.Size = vg.Points(9)
	legend.Padding = vg.Millimeter
	for l, name := range d.lines {
		if only != nil && !slices.Contains(only, l) {
			continue
		}
		thumb := draw.LineStyle{Color: palette[l], Width: vg.Points(1.5)}
		if c.X == TimeX {
			thumb.Dashes = plotutil.Dashes(l)
			legend.Add(name, lineThumb{thumb})
			continue
		}
		legend.Add(name, lineThumb{thumb}, glyphThumb{draw.GlyphStyle{Color: palette[l], Shape: plotutil.Shape(l), Radius: vg.Points(3)}})
	}
	return legend
}

// legendWidth is the width of the legend column: the longest name, the
// thumbnail and some space around.
func legendWidth(l plot.Legend, names []string) vg.Length {
	var w vg.Length
	for _, n := range names {
		w = max(w, l.TextStyle.Width(n))
	}
	return w + l.ThumbnailWidth + l.Padding + 4*vg.Millimeter
}

// lineThumb and glyphThumb draw legend thumbnails.
type lineThumb struct{ draw.LineStyle }

func (t lineThumb) Thumbnail(c *draw.Canvas) {
	y := c.Center().Y
	c.StrokeLine2(t.LineStyle, c.Min.X, y, c.Max.X, y)
}

type glyphThumb struct{ draw.GlyphStyle }

func (t glyphThumb) Thumbnail(c *draw.Canvas) {
	c.DrawGlyph(t.GlyphStyle, c.Center())
}
