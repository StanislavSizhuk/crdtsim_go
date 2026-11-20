package metrics

import (
	"cmp"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
)

const Header = "exp,kind,mode,topo,bench,replicas,n,loss,dup,offline_ms,delete_ratio,move_ratio,skew_ms,granularity,buffer_max,seed,t_ms,metric,value"

const labelColumns = 15

type Sizes struct {
	State, Buffer, Clock, Payload, Live int
	Tombstones, TombstoneBytes          int
}

func (s Sizes) TombstoneRatio() float64 {
	if s.Live+s.Tombstones == 0 {
		return 0
	}
	return float64(s.Tombstones) / float64(s.Live+s.Tombstones)
}

func (s Sizes) OverheadPerElem() float64 {
	return float64(s.State+s.Buffer+s.Clock-s.Payload) / float64(max(s.Live, 1))
}

func (s Sizes) StateOverheadPerElem() float64 {
	return float64(s.State-s.Payload) / float64(max(s.Live, 1))
}

type Traffic struct {
	bytes, msgs int64
	byKind      map[string]*[2]int64
}

func (t *Traffic) Add(kind string, size int) {
	if t.byKind == nil {
		t.byKind = map[string]*[2]int64{}
	}
	c := t.byKind[kind]
	if c == nil {
		c = &[2]int64{}
		t.byKind[kind] = c
	}
	c[0] += int64(size)
	c[1]++
	t.bytes += int64(size)
	t.msgs++
}

func (t *Traffic) Bytes() int64 { return t.bytes }

func (t *Traffic) Msgs() int64 { return t.msgs }

func (t *Traffic) Summary(ops int) []Point {
	pts := []Point{
		{Metric: "traffic_bytes", Value: float64(t.bytes)},
		{Metric: "traffic_msgs", Value: float64(t.msgs)},
		{Metric: "traffic_per_op", Value: float64(t.bytes) / float64(max(ops, 1))},
	}
	for kind, c := range t.byKind {
		pts = append(pts,
			Point{Metric: "traffic_bytes_" + kind, Value: float64(c[0])},
			Point{Metric: "traffic_msgs_" + kind, Value: float64(c[1])})
	}
	slices.SortFunc(pts, func(a, b Point) int { return strings.Compare(a.Metric, b.Metric) })
	return pts
}

type Point struct {
	Metric string
	Value  float64
	T      int64
}

type Labels struct {
	Exp, Kind, Mode, Topo string
	Bench                 string
	Replicas              string
	N                     string
	Loss, Dup             string
	OfflineMs             string
	DeleteRatio           string
	MoveRatio             string
	SkewMs                string
	Granularity           string
	BufferMax             string
	Seed                  uint64
}

func (l Labels) columns() []string {
	return []string{
		l.Exp, l.Kind, l.Mode, l.Topo, l.Bench, l.Replicas, l.N, l.Loss, l.Dup, l.OfflineMs,
		l.DeleteRatio, l.MoveRatio, l.SkewMs, l.Granularity, l.BufferMax,
	}
}

func labelsOf(c []string) Labels {
	return Labels{
		Exp: c[0], Kind: c[1], Mode: c[2], Topo: c[3], Bench: c[4], Replicas: c[5], N: c[6], Loss: c[7], Dup: c[8],
		OfflineMs: c[9], DeleteRatio: c[10], MoveRatio: c[11], SkewMs: c[12], Granularity: c[13], BufferMax: c[14],
	}
}

type Row struct {
	Labels
	Point
	Series bool
}

func FormatValue(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func WriteCSV(w io.Writer, rows []Row) error {
	sorted := slices.Clone(rows)
	SortRows(sorted)
	cw := csv.NewWriter(w)
	if err := cw.Write(strings.Split(Header, ",")); err != nil {
		return fmt.Errorf("metrics: write csv: %w", err)
	}
	for _, r := range sorted {
		t := ""
		if r.Series {
			t = strconv.FormatInt(r.T, 10)
		}
		rec := append(r.columns(), strconv.FormatUint(r.Seed, 10), t, r.Metric, FormatValue(r.Value))
		if err := cw.Write(rec); err != nil {
			return fmt.Errorf("metrics: write csv: %w", err)
		}
	}
	cw.Flush()
	if err := cw.Error(); err != nil {
		return fmt.Errorf("metrics: write csv: %w", err)
	}
	return nil
}

func SortRows(rows []Row) {
	slices.SortStableFunc(rows, compareRows)
}

func compareRows(a, b Row) int {
	return cmp.Or(
		compareLabels(a.Labels, b.Labels),
		cmp.Compare(a.Seed, b.Seed),
		compareBool(a.Series, b.Series),
		cmp.Compare(a.T, b.T),
		strings.Compare(a.Metric, b.Metric),
		cmp.Compare(a.Value, b.Value),
	)
}

func compareLabels(a, b Labels) int {
	la, lb := a.columns(), b.columns()
	for i := range la {
		if c := compareLabel(la[i], lb[i]); c != 0 {
			return c
		}
	}
	return 0
}

func ReadCSV(r io.Reader) ([]Row, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = labelColumns + 4
	head, err := cr.Read()
	if err == io.EOF {
		return nil, errors.New("metrics: read csv: no header")
	}
	if err != nil {
		return nil, fmt.Errorf("metrics: read csv: %w", err)
	}
	if strings.Join(head, ",") != Header {
		return nil, fmt.Errorf("metrics: read csv: header %q, want %q", strings.Join(head, ","), Header)
	}
	var rows []Row
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			return rows, nil
		}
		if err != nil {
			return nil, fmt.Errorf("metrics: read csv: %w", err)
		}
		row, err := parseRow(rec)
		if err != nil {
			line, _ := cr.FieldPos(0)
			return nil, fmt.Errorf("metrics: read csv: line %d: %w", line, err)
		}
		rows = append(rows, row)
	}
}

func parseRow(rec []string) (Row, error) {
	row := Row{Labels: labelsOf(rec)}
	seed, t, metric, value := rec[labelColumns], rec[labelColumns+1], rec[labelColumns+2], rec[labelColumns+3]
	var err error
	if row.Seed, err = strconv.ParseUint(seed, 10, 64); err != nil || strconv.FormatUint(row.Seed, 10) != seed {
		return Row{}, fmt.Errorf("bad seed %q", seed)
	}
	if t != "" {
		row.Series = true
		if row.T, err = strconv.ParseInt(t, 10, 64); err != nil || strconv.FormatInt(row.T, 10) != t {
			return Row{}, fmt.Errorf("bad t_ms %q", t)
		}
	}
	if metric == "" {
		return Row{}, errors.New("empty metric")
	}
	row.Metric = metric
	if row.Value, err = strconv.ParseFloat(value, 64); err != nil || FormatValue(row.Value) != value {
		return Row{}, fmt.Errorf("bad value %q", value)
	}
	return row, nil
}

func compareLabel(a, b string) int {
	x, errA := strconv.ParseFloat(a, 64)
	y, errB := strconv.ParseFloat(b, 64)
	if errA == nil && errB == nil {
		if c := cmp.Compare(x, y); c != 0 {
			return c
		}
	}
	return strings.Compare(a, b)
}

func compareBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case !a:
		return -1
	default:
		return 1
	}
}
