package metrics

import (
	"cmp"
	"encoding/csv"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
)

// Header is the fixed column list of every CSV file (tech.md §10).
const Header = "exp,kind,mode,topo,replicas,loss,dup,offline_ms,delete_ratio,skew_ms,buffer_max,seed,t_ms,metric,value"

// Sizes are the per-replica sizes metrics M1 and M4 are computed from.
type Sizes struct {
	State, Buffer, Clock, Payload, Live int
	Tombstones, TombstoneBytes          int
}

// TombstoneRatio is the M4 tombstone_ratio of one replica: the share of
// tombstones among live elements and tombstones, 0 when there are neither.
func (s Sizes) TombstoneRatio() float64 {
	if s.Live+s.Tombstones == 0 {
		return 0
	}
	return float64(s.Tombstones) / float64(s.Live+s.Tombstones)
}

// OverheadPerElem is M1 overhead_per_elem: all metadata bytes, protocol
// buffers and clocks included, per live element.
func (s Sizes) OverheadPerElem() float64 {
	return float64(s.State+s.Buffer+s.Clock-s.Payload) / float64(max(s.Live, 1))
}

// StateOverheadPerElem is M1 state_overhead_per_elem: the metadata of the
// CRDT state alone, per live element.
func (s Sizes) StateOverheadPerElem() float64 {
	return float64(s.State-s.Payload) / float64(max(s.Live, 1))
}

// Traffic accumulates metric M2 over all created messages, lost ones and
// duplicates included. The zero value is ready to use.
type Traffic struct {
	bytes, msgs int64
	byKind      map[string]*[2]int64 // kind name → {bytes, msgs}
}

// Add records one created message of the given kind and payload size.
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

// Bytes returns the total payload bytes so far.
func (t *Traffic) Bytes() int64 { return t.bytes }

// Msgs returns the number of messages so far.
func (t *Traffic) Msgs() int64 { return t.msgs }

// Summary returns traffic_bytes, traffic_msgs, traffic_per_op (bytes per
// executed op) and the per-kind traffic_bytes_<kind> and traffic_msgs_<kind>,
// sorted by metric name.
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

// Point is one metric value. T is the model time in ms of a series sample
// and is unused in a summary.
type Point struct {
	Metric string
	Value  float64
	T      int64
}

// Labels are the parameter columns of a row. A parameter that does not apply
// to the run stays empty.
type Labels struct {
	Exp, Kind, Mode, Topo string
	Replicas              string
	Loss, Dup             string
	OfflineMs             string
	DeleteRatio           string
	SkewMs                string
	BufferMax             string
	Seed                  uint64
}

// Row is one CSV line. t_ms is written only for series rows.
type Row struct {
	Labels
	Point
	Series bool
}

// FormatValue formats a number in plain decimal notation with the fewest
// digits that read back exactly, so equal values always print the same.
func FormatValue(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// WriteCSV sorts a copy of rows and writes them with the header. The output
// depends only on the set of rows, never on the order they were produced in
// (D10).
func WriteCSV(w io.Writer, rows []Row) error {
	sorted := slices.Clone(rows)
	slices.SortStableFunc(sorted, compareRows)
	cw := csv.NewWriter(w)
	if err := cw.Write(strings.Split(Header, ",")); err != nil {
		return fmt.Errorf("metrics: write csv: %w", err)
	}
	for _, r := range sorted {
		t := ""
		if r.Series {
			t = strconv.FormatInt(r.T, 10)
		}
		rec := []string{
			r.Exp, r.Kind, r.Mode, r.Topo, r.Replicas, r.Loss, r.Dup, r.OfflineMs,
			r.DeleteRatio, r.SkewMs, r.BufferMax, strconv.FormatUint(r.Seed, 10),
			t, r.Metric, FormatValue(r.Value),
		}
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

// compareRows orders rows by the label columns, then summary before series,
// time, metric and value. Numeric labels compare as numbers, so replicas
// 4 < 16.
func compareRows(a, b Row) int {
	la := []string{a.Exp, a.Kind, a.Mode, a.Topo, a.Replicas, a.Loss, a.Dup, a.OfflineMs, a.DeleteRatio, a.SkewMs, a.BufferMax}
	lb := []string{b.Exp, b.Kind, b.Mode, b.Topo, b.Replicas, b.Loss, b.Dup, b.OfflineMs, b.DeleteRatio, b.SkewMs, b.BufferMax}
	for i := range la {
		if c := compareLabel(la[i], lb[i]); c != 0 {
			return c
		}
	}
	return cmp.Or(
		cmp.Compare(a.Seed, b.Seed),
		compareBool(a.Series, b.Series),
		cmp.Compare(a.T, b.T),
		strings.Compare(a.Metric, b.Metric),
		cmp.Compare(a.Value, b.Value),
	)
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
