package report

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/StanislavSizhuk/crdtsim/metrics"
)

// Spec is the report section of an experiment config (tech.md §12.1): the
// metrics of the summary table and the charts of the experiment.
type Spec struct {
	Table  []string `yaml:"table"`
	Charts []Chart  `yaml:"charts"`
}

// Chart describes one chart of an experiment: a summary metric over a
// numeric label column, or a series metric over model time (x = "t").
type Chart struct {
	ID     string            `yaml:"id"`
	Metric string            `yaml:"metric"`
	X      string            `yaml:"x"`
	Lines  []string          `yaml:"lines"`
	Panels string            `yaml:"panels"`
	Where  map[string]string `yaml:"where"`
	Title  string            `yaml:"title"`
	XLabel string            `yaml:"x_label"`
	YLabel string            `yaml:"y_label"`
	// XScale and YScale divide x and y, to plot minutes or MiB; 0 means 1.
	XScale float64 `yaml:"x_scale"`
	YScale float64 `yaml:"y_scale"`
	LogX   bool    `yaml:"log_x"`
	LogY   bool    `yaml:"log_y"`
}

// TimeX is the x of a series chart: model time of the samples, in ms.
const TimeX = "t"

var chartID = regexp.MustCompile(`^[a-z0-9_-]+$`)

// Validate checks the spec against the rules of tech.md §12.1, so a config
// with a chart the report cannot draw fails before its sweep runs.
func (s Spec) Validate() error {
	for i, m := range s.Table {
		if m == "" {
			return errors.New("report.table: empty metric name")
		}
		if slices.Contains(s.Table[:i], m) {
			return fmt.Errorf("report.table: metric %q is listed twice", m)
		}
	}
	for i, c := range s.Charts {
		if err := c.validate(); err != nil {
			return fmt.Errorf("report.charts[%d]: %w", i, err)
		}
		if slices.ContainsFunc(s.Charts[:i], func(o Chart) bool { return o.ID == c.ID }) {
			return fmt.Errorf("report.charts[%d]: id %q is used twice", i, c.ID)
		}
	}
	return nil
}

func (c Chart) validate() error {
	switch {
	case !chartID.MatchString(c.ID):
		return fmt.Errorf("id %q is not [a-z0-9_-]+", c.ID)
	case c.Metric == "":
		return errors.New("metric is empty")
	case c.X != TimeX && !numericColumn(c.X):
		return fmt.Errorf("x %q is neither t nor a numeric label column", c.X)
	case c.Title == "" || c.XLabel == "" || c.YLabel == "":
		return errors.New("title, x_label and y_label are required")
	case c.XScale < 0 || c.YScale < 0:
		return errors.New("x_scale and y_scale must not be negative")
	}
	used := []string{c.X}
	for _, col := range c.Lines {
		if !isColumn(col) {
			return fmt.Errorf("lines: %q is not a label column", col)
		}
		if slices.Contains(used, col) {
			return fmt.Errorf("lines: column %q is used twice", col)
		}
		used = append(used, col)
	}
	if c.Panels != "" {
		if !isColumn(c.Panels) {
			return fmt.Errorf("panels: %q is not a label column", c.Panels)
		}
		if slices.Contains(used, c.Panels) {
			return fmt.Errorf("panels: column %q is used twice", c.Panels)
		}
	}
	for col := range c.Where {
		if !isColumn(col) {
			return fmt.Errorf("where: %q is not a label column", col)
		}
	}
	return nil
}

// column is a label column of tech.md §10 with its Ukrainian name (§12.2).
type column struct {
	name, uk string
	numeric  bool
	get      func(metrics.Labels) string
}

// columns are the label columns without exp and seed, in CSV order.
var columns = []column{
	{"kind", "тип", false, func(l metrics.Labels) string { return l.Kind }},
	{"mode", "режим", false, func(l metrics.Labels) string { return l.Mode }},
	{"topo", "топологія", false, func(l metrics.Labels) string { return l.Topo }},
	{"bench", "операція", false, func(l metrics.Labels) string { return l.Bench }},
	{"replicas", "реплік", true, func(l metrics.Labels) string { return l.Replicas }},
	{"n", "n", true, func(l metrics.Labels) string { return l.N }},
	{"loss", "втрати", true, func(l metrics.Labels) string { return l.Loss }},
	{"dup", "дублювання", true, func(l metrics.Labels) string { return l.Dup }},
	{"offline_ms", "офлайн", true, func(l metrics.Labels) string { return l.OfflineMs }},
	{"delete_ratio", "частка видалень", true, func(l metrics.Labels) string { return l.DeleteRatio }},
	{"move_ratio", "частка переміщень", true, func(l metrics.Labels) string { return l.MoveRatio }},
	{"skew_ms", "зсув годинника", true, func(l metrics.Labels) string { return l.SkewMs }},
	{"granularity", "гранулярність", false, func(l metrics.Labels) string { return l.Granularity }},
	{"buffer_max", "буфер", true, func(l metrics.Labels) string { return l.BufferMax }},
}

func columnIndex(name string) int {
	return slices.IndexFunc(columns, func(c column) bool { return c.name == name })
}

func isColumn(name string) bool { return columnIndex(name) >= 0 }

func numericColumn(name string) bool {
	i := columnIndex(name)
	return i >= 0 && columns[i].numeric
}

// value returns the value of a label column; the column must exist.
func value(l metrics.Labels, column string) string {
	return columns[columnIndex(column)].get(l)
}

// valueNames are the Ukrainian names of the values of the text columns.
var valueNames = map[string]string{
	"gcounter": "G-Counter", "pncounter": "PN-Counter", "lwwreg": "LWW-Register",
	"orset": "OR-Set", "ormap": "OR-Map", "rga": "RGA", "listdoc": "ListDoc",
	"baseline": "baseline LWW",
	"state":    "стан", "delta": "дельта", "op": "операції",
	"star": "зірка", "gossip": "gossip (P2P)",
	"document": "документ", "record": "запис",
	"join_full": "Join(повний, повний)", "join_delta": "Join(стан, дельта)", "apply_op": "ApplyOp",
	"marshal_binary": "MarshalBinary", "unmarshal_binary": "UnmarshalBinary",
}

// describe names the values of some columns of a label set as a legend or
// panel title reads them: a text value by its name, a numeric one as
// "<column name>: <value>"; empty values are left out.
func describe(l metrics.Labels, cols []string) string {
	var parts []string
	for _, col := range cols {
		v := value(l, col)
		switch {
		case v == "":
		case columns[columnIndex(col)].numeric:
			parts = append(parts, columns[columnIndex(col)].uk+": "+display(col, v))
		default:
			parts = append(parts, display(col, v))
		}
	}
	return strings.Join(parts, ", ")
}

// display shows a column value as people read it (tech.md §12.2): the name
// of a text value, durations of the ms columns in their largest whole unit,
// the delta buffer in bytes with 0 as no limit.
func display(col, v string) string {
	if n, ok := valueNames[v]; ok && !columns[columnIndex(col)].numeric {
		return n
	}
	x, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return v
	}
	units := map[string][]struct {
		size int64
		name string
	}{
		"offline_ms": {{3_600_000, "год"}, {60_000, "хв"}, {1_000, "с"}, {1, "мс"}},
		"skew_ms":    {{3_600_000, "год"}, {60_000, "хв"}, {1_000, "с"}, {1, "мс"}},
		"buffer_max": {{1 << 20, "МіБ"}, {1 << 10, "КіБ"}, {1, "Б"}},
	}[col]
	switch {
	case units == nil:
		return v
	case x == 0 && col == "buffer_max":
		return "без обмеження"
	case x == 0:
		return "0"
	}
	for _, u := range units {
		if x%u.size == 0 {
			return strconv.FormatInt(x/u.size, 10) + " " + u.name
		}
	}
	return v
}
