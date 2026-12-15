package report

import (
	"bytes"
	_ "embed"
	"fmt"
	"html/template"
	"io"
	"math"
	"slices"
	"strconv"

	"github.com/StanislavSizhuk/crdtsim_go/metrics"
)

type Meta struct {
	Commit        string `json:"commit"`
	ImageID       string `json:"image_id"`
	GoVersion     string `json:"go_version"`
	CPUModel      string `json:"cpu_model"`
	CPUCores      int    `json:"cpu_cores"`
	RAMBytes      int64  `json:"ram_bytes"`
	HostOS        string `json:"host_os"`
	DockerVersion string `json:"docker_version"`
	Date          string `json:"date"`
}

type Section struct {
	Dir         string
	Name        string
	Description string
	Config      string
	Spec        Spec
	Summary     []metrics.Stat
	Series      []metrics.Stat
}

//go:embed report.html.tmpl
var pageSource string

var page = template.Must(template.New("report").Parse(pageSource))

type pageData struct {
	Meta     *Meta
	RAMGiB   string
	Sections []sectionData
}

type sectionData struct {
	Section
	Convergence *convergenceTable
	Table       *summaryTable
	Charts      []figure
}

type figure struct {
	Title string
	SVG   template.HTML
}

type convergenceTable struct {
	Columns []string
	Rows    []convergenceRow
}

type convergenceRow struct {
	Kind  string
	Cells []convergenceCell
}

type convergenceCell struct {
	Text string
	OK   bool
}

type summaryTable struct {
	Headers []string
	Rows    [][]tableCell
}

type tableCell struct {
	Text, Title string
}

func WriteHTML(w io.Writer, meta *Meta, sections []Section) error {
	data := pageData{Meta: meta}
	if meta != nil && meta.RAMBytes > 0 {
		data.RAMGiB = strconv.FormatFloat(float64(meta.RAMBytes)/(1<<30), 'f', 1, 64)
	}
	for _, s := range sections {
		sd := sectionData{Section: s, Convergence: convergence(s.Summary), Table: summary(s.Summary, s.Spec.Table)}
		for _, c := range s.Spec.Charts {
			stats := s.Summary
			if c.X == TimeX {
				stats = s.Series
			}
			var buf bytes.Buffer
			if err := c.SVG(&buf, stats); err != nil {
				return fmt.Errorf("report: %s: %w", s.Dir, err)
			}
			sd.Charts = append(sd.Charts, figure{Title: c.Title, SVG: template.HTML(buf.String())})
		}
		data.Sections = append(data.Sections, sd)
	}
	if err := page.Execute(w, data); err != nil {
		return fmt.Errorf("report: write html: %w", err)
	}
	return nil
}

func ordered(vals []string, col string) []string {
	slices.SortFunc(vals, func(a, b string) int { return compareColumn(col, a, b) })
	return slices.Compact(vals)
}

func convergence(stats []metrics.Stat) *convergenceTable {
	type cell struct{ converged, runs int }
	cells := map[[3]string]*cell{}
	var kinds, modes, topos []string
	for _, s := range stats {
		if s.Series || s.Metric != "converged" {
			continue
		}
		k := [3]string{s.Kind, s.Mode, s.Topo}
		if cells[k] == nil {
			cells[k] = &cell{}
		}
		cells[k].converged += int(math.Round(s.Mean * float64(s.Seeds)))
		cells[k].runs += s.Seeds
		kinds, modes, topos = append(kinds, s.Kind), append(modes, s.Mode), append(topos, s.Topo)
	}
	if len(cells) == 0 {
		return nil
	}
	kinds, modes, topos = ordered(kinds, "kind"), ordered(modes, "mode"), ordered(topos, "topo")
	t := &convergenceTable{}
	for _, m := range modes {
		for _, tp := range topos {
			t.Columns = append(t.Columns, name(m)+", "+name(tp))
		}
	}
	for _, kd := range kinds {
		row := convergenceRow{Kind: name(kd)}
		for _, m := range modes {
			for _, tp := range topos {
				c := cells[[3]string{kd, m, tp}]
				if c == nil {
					row.Cells = append(row.Cells, convergenceCell{Text: "—", OK: true})
					continue
				}
				row.Cells = append(row.Cells, convergenceCell{
					Text: fmt.Sprintf("%d/%d", c.converged, c.runs),
					OK:   c.converged == c.runs,
				})
			}
		}
		t.Rows = append(t.Rows, row)
	}
	return t
}

func name(v string) string {
	if n, ok := valueNames[v]; ok {
		return n
	}
	return v
}

func summary(stats []metrics.Stat, table []string) *summaryTable {
	if len(table) == 0 {
		return nil
	}
	type row struct {
		labels metrics.Labels
		cells  map[string]metrics.Stat
	}
	var rows []*row
	for _, s := range stats { // sorted by labels, so a label set is contiguous
		if s.Series || !slices.Contains(table, s.Metric) {
			continue
		}
		if len(rows) == 0 || rows[len(rows)-1].labels != s.Labels {
			rows = append(rows, &row{labels: s.Labels, cells: map[string]metrics.Stat{}})
		}
		rows[len(rows)-1].cells[s.Metric] = s
	}
	if len(rows) == 0 {
		return nil
	}
	slices.SortStableFunc(rows, func(a, b *row) int {
		for _, col := range columns {
			if c := compareColumn(col.name, col.get(a.labels), col.get(b.labels)); c != 0 {
				return c
			}
		}
		return 0
	})
	var shown []column
	for _, col := range columns {
		if slices.ContainsFunc(rows, func(r *row) bool { return col.get(r.labels) != col.get(rows[0].labels) }) {
			shown = append(shown, col)
		}
	}
	t := &summaryTable{}
	for _, col := range shown {
		t.Headers = append(t.Headers, col.uk)
	}
	t.Headers = append(t.Headers, table...)
	for _, r := range rows {
		var cells []tableCell
		for _, col := range shown {
			if v := col.get(r.labels); v != "" {
				cells = append(cells, tableCell{Text: display(col.name, v)})
			} else {
				cells = append(cells, tableCell{})
			}
		}
		for _, m := range table {
			s, ok := r.cells[m]
			if !ok {
				cells = append(cells, tableCell{Text: "—"})
				continue
			}
			text := FormatNumber(s.Mean)
			if s.Seeds >= 2 {
				text += " ± " + FormatNumber(s.CI95)
			}
			cells = append(cells, tableCell{
				Text:  text,
				Title: fmt.Sprintf("mean %s, ci95 %s, seeds %d", metrics.FormatValue(s.Mean), metrics.FormatValue(s.CI95), s.Seeds),
			})
		}
		t.Rows = append(t.Rows, cells)
	}
	return t
}

// FormatNumber finds the digits by exact scaling, not a logarithm, so the
// text is the same on every CPU.
func FormatNumber(v float64) string {
	if v == 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return metrics.FormatValue(v)
	}
	a, exp := math.Abs(v), 0
	for a >= 10 {
		a /= 10
		exp++
	}
	for a < 1 {
		a *= 10
		exp--
	}
	return strconv.FormatFloat(v, 'f', max(3-exp, 0), 64)
}
