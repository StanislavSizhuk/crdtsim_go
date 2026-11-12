package metrics_test

import (
	"bytes"
	"encoding/csv"
	"reflect"
	"slices"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/metrics"
)

// M1 by its definition: (StateBytes + BufferBytes + ClockBytes − PayloadBytes)
// / max(Live, 1), and the same without buffers and clocks.
func TestOverheadExamples(t *testing.T) {
	tests := []struct {
		name         string
		s            metrics.Sizes
		total, state float64
	}{
		{"empty state", metrics.Sizes{State: 3}, 3, 3},
		{"payload is not overhead", metrics.Sizes{State: 100, Payload: 40, Live: 4}, 15, 15},
		{"buffers and clocks count", metrics.Sizes{State: 100, Buffer: 30, Clock: 10, Payload: 40, Live: 4}, 25, 15},
		{"no live elements", metrics.Sizes{State: 10, Buffer: 5, Live: 0}, 15, 10},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.s.OverheadPerElem(); got != tt.total {
				t.Errorf("OverheadPerElem() = %v, want %v", got, tt.total)
			}
			if got := tt.s.StateOverheadPerElem(); got != tt.state {
				t.Errorf("StateOverheadPerElem() = %v, want %v", got, tt.state)
			}
		})
	}
}

// M2: totals and the per-kind breakdown of every created message.
func TestTrafficSummary(t *testing.T) {
	var tr metrics.Traffic
	tr.Add("state", 10)
	tr.Add("ack", 2)
	tr.Add("state", 30)
	if tr.Bytes() != 42 || tr.Msgs() != 3 {
		t.Fatalf("Bytes, Msgs = %d, %d; want 42, 3", tr.Bytes(), tr.Msgs())
	}
	got := map[string]float64{}
	var names []string
	for _, p := range tr.Summary(4) {
		got[p.Metric] = p.Value
		names = append(names, p.Metric)
	}
	want := map[string]float64{
		"traffic_bytes": 42, "traffic_msgs": 3, "traffic_per_op": 10.5,
		"traffic_bytes_state": 40, "traffic_msgs_state": 2,
		"traffic_bytes_ack": 2, "traffic_msgs_ack": 1,
	}
	if len(got) != len(want) {
		t.Fatalf("metrics = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v", k, got[k], v)
		}
	}
	if !slices.IsSorted(names) {
		t.Errorf("summary not sorted by metric: %v", names)
	}
	var empty metrics.Traffic
	if p := empty.Summary(0); len(p) != 3 || p[2].Metric != "traffic_per_op" || p[2].Value != 0 {
		t.Errorf("empty traffic summary = %+v", p)
	}
}

func readCSV(t interface{ Fatalf(string, ...any) }, rows []metrics.Row) []byte {
	var buf bytes.Buffer
	if err := metrics.WriteCSV(&buf, rows); err != nil {
		t.Fatalf("WriteCSV: %v", err)
	}
	return buf.Bytes()
}

// Section 10: fixed columns; t_ms filled only for series rows; parameters
// that do not apply stay empty; values in plain decimal notation.
func TestWriteCSVFormat(t *testing.T) {
	l := metrics.Labels{Exp: "e0", Kind: "gcounter", Mode: "state", Topo: "gossip", Replicas: "8", N: "100", Loss: "0", Dup: "0", Seed: 1}
	out := readCSV(t, []metrics.Row{
		{Labels: l, Point: metrics.Point{Metric: "traffic_bytes", Value: 12345678}},
		{Labels: l, Point: metrics.Point{Metric: "traffic_bytes", Value: 0.5, T: 60000}, Series: true},
	})
	want := metrics.Header + "\n" +
		"e0,gcounter,state,gossip,,8,100,0,0,,,,,,,1,,traffic_bytes,12345678\n" +
		"e0,gcounter,state,gossip,,8,100,0,0,,,,,,,1,60000,traffic_bytes,0.5\n"
	if string(out) != want {
		t.Fatalf("csv =\n%s\nwant\n%s", out, want)
	}
	recs, err := csv.NewReader(bytes.NewReader(out)).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(recs[0], ","); got != "exp,kind,mode,topo,bench,replicas,n,loss,dup,offline_ms,delete_ratio,move_ratio,skew_ms,granularity,buffer_max,seed,t_ms,metric,value" {
		t.Fatalf("header = %q", got)
	}
}

// The output does not depend on the order rows are produced in (D10), and
// numeric labels sort as numbers.
func TestWriteCSVOrderIndependent(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(0, 20).Draw(t, "n")
		rows := make([]metrics.Row, n)
		for i := range rows {
			rows[i] = metrics.Row{
				Labels: metrics.Labels{
					Exp:      "e2",
					Replicas: rapid.SampledFrom([]string{"4", "16", "64"}).Draw(t, "replicas"),
					Seed:     rapid.Uint64Range(1, 3).Draw(t, "seed"),
				},
				Point: metrics.Point{
					Metric: rapid.SampledFrom([]string{"a", "b"}).Draw(t, "metric"),
					Value:  float64(rapid.IntRange(0, 3).Draw(t, "value")),
					T:      rapid.Int64Range(0, 2).Draw(t, "t"),
				},
				Series: rapid.Bool().Draw(t, "series"),
			}
		}
		shuffled := rapid.Permutation(rows).Draw(t, "shuffled")
		if !bytes.Equal(readCSV(t, rows), readCSV(t, shuffled)) {
			t.Fatal("output depends on row order")
		}
	})
	out := string(readCSV(t, []metrics.Row{
		{Labels: metrics.Labels{Replicas: "16"}},
		{Labels: metrics.Labels{Replicas: "4"}},
	}))
	if strings.Index(out, ",4,") > strings.Index(out, ",16,") {
		t.Fatalf("replicas 16 sorted before 4:\n%s", out)
	}
}

func TestFormatValue(t *testing.T) {
	for v, want := range map[float64]string{0: "0", 1e7: "10000000", 0.25: "0.25", -3: "-3", 1.0 / 3: "0.3333333333333333"} {
		if got := metrics.FormatValue(v); got != want {
			t.Errorf("FormatValue(%v) = %q, want %q", v, got, want)
		}
	}
}

// rowGen draws rows over every label column, with values that need many
// digits, so a round trip through the text form is a real check.
func rowGen() *rapid.Generator[metrics.Row] {
	label := func(name string, vals ...string) *rapid.Generator[string] {
		return rapid.SampledFrom(append([]string{""}, vals...))
	}
	return rapid.Custom(func(t *rapid.T) metrics.Row {
		r := metrics.Row{
			Labels: metrics.Labels{
				Exp:         rapid.SampledFrom([]string{"e1", "e2"}).Draw(t, "exp"),
				Kind:        label("kind", "orset", "listdoc", "baseline").Draw(t, "kind"),
				Mode:        label("mode", "state", "delta", "op").Draw(t, "mode"),
				Topo:        label("topo", "star", "gossip").Draw(t, "topo"),
				Bench:       label("bench", "join_full", "apply_op").Draw(t, "bench"),
				Replicas:    label("replicas", "4", "16").Draw(t, "replicas"),
				N:           label("n", "100", "1000").Draw(t, "n"),
				Loss:        label("loss", "0", "0.05", "0.5").Draw(t, "loss"),
				Dup:         label("dup", "0", "0.1").Draw(t, "dup"),
				OfflineMs:   label("offline", "3600000").Draw(t, "offline"),
				DeleteRatio: label("delete", "0.1", "0.7").Draw(t, "delete"),
				MoveRatio:   label("move", "0.2").Draw(t, "move"),
				SkewMs:      label("skew", "0", "100").Draw(t, "skew"),
				Granularity: label("granularity", "document", "record").Draw(t, "granularity"),
				BufferMax:   label("buffer", "0", "65536").Draw(t, "buffer"),
				Seed:        rapid.Uint64().Draw(t, "seed"),
			},
			Point: metrics.Point{
				Metric: rapid.SampledFrom([]string{"converged", "traffic_bytes", "tombstone_ratio"}).Draw(t, "metric"),
				Value:  rapid.Float64Range(-1e12, 1e12).Draw(t, "value"),
			},
			Series: rapid.Bool().Draw(t, "series"),
		}
		if r.Series {
			r.T = rapid.Int64Range(0, 1<<40).Draw(t, "t")
		}
		return r
	})
}

// ReadCSV is the inverse of WriteCSV: reading a written file gives back
// every row, in the order of the file.
func TestReadCSVRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		rows := rapid.SliceOfN(rowGen(), 0, 30).Draw(t, "rows")
		got, err := metrics.ReadCSV(bytes.NewReader(readCSV(t, rows)))
		if err != nil {
			t.Fatalf("ReadCSV: %v", err)
		}
		want := slices.Clone(rows)
		metrics.SortRows(want)
		if len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
			t.Fatalf("ReadCSV(WriteCSV(rows)) =\n%+v\nwant\n%+v", got, want)
		}
	})
}

// ReadCSV accepts only what WriteCSV writes, so the report never computes a
// number from a damaged or foreign file.
func TestReadCSVRejects(t *testing.T) {
	const row = "e0,gcounter,state,gossip,,8,100,0,0,,,,,,,1,,traffic_bytes,42"
	tests := []struct{ name, in string }{
		{"empty input", ""},
		{"old header", "exp,kind,mode,topo,replicas,loss,dup,offline_ms,delete_ratio,skew_ms,buffer_max,seed,t_ms,metric,value\n"},
		{"missing column", metrics.Header + "\ne0,gcounter,state,gossip,8,100,0,0,,,,,,,1,,traffic_bytes,42\n"},
		{"extra column", metrics.Header + "\n" + row + ",1\n"},
		{"bad seed", metrics.Header + "\n" + strings.Replace(row, ",1,,", ",x,,", 1) + "\n"},
		{"seed with a leading zero", metrics.Header + "\n" + strings.Replace(row, ",1,,", ",01,,", 1) + "\n"},
		{"fractional t_ms", metrics.Header + "\n" + strings.Replace(row, ",1,,", ",1,1.5,", 1) + "\n"},
		{"empty metric", metrics.Header + "\n" + strings.Replace(row, "traffic_bytes", "", 1) + "\n"},
		{"value with an exponent", metrics.Header + "\n" + strings.Replace(row, ",42", ",4.2e1", 1) + "\n"},
		{"value with a trailing zero", metrics.Header + "\n" + strings.Replace(row, ",42", ",42.0", 1) + "\n"},
		{"not a number", metrics.Header + "\n" + strings.Replace(row, ",42", ",many", 1) + "\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if rows, err := metrics.ReadCSV(strings.NewReader(tt.in)); err == nil {
				t.Fatalf("ReadCSV accepted %q: %+v", tt.in, rows)
			}
		})
	}
	rows, err := metrics.ReadCSV(strings.NewReader(metrics.Header + "\n" + row + "\n"))
	if err != nil || len(rows) != 1 || rows[0].Series || rows[0].Value != 42 || rows[0].N != "100" {
		t.Fatalf("ReadCSV(valid row) = %+v, %v", rows, err)
	}
}

// Section 10: aggregate.csv has the label columns without seed, then
// metric, seeds, mean and ci95; ci95 is empty for a single seed; rows sort
// like summary rows.
func TestWriteAggregateCSV(t *testing.T) {
	l := metrics.Labels{Exp: "e2", Kind: "orset", Mode: "delta", Topo: "star", Replicas: "16", N: "300", Loss: "0.05", Dup: "0", BufferMax: "0", Seed: 7}
	l4 := l
	l4.Replicas = "4"
	stats := []metrics.Stat{
		{Labels: l, Metric: "traffic_bytes", Seeds: 10, Mean: 1234.5, CI95: 12.25},
		{Labels: l, Metric: "converged", Seeds: 1, Mean: 1, CI95: 0},
		{Labels: l4, Metric: "traffic_bytes", Seeds: 2, Mean: 10, CI95: 0},
	}
	var buf bytes.Buffer
	if err := metrics.WriteAggregateCSV(&buf, stats); err != nil {
		t.Fatal(err)
	}
	want := metrics.AggregateHeader + "\n" +
		"e2,orset,delta,star,,4,300,0.05,0,,,,,,0,traffic_bytes,2,10,0\n" +
		"e2,orset,delta,star,,16,300,0.05,0,,,,,,0,converged,1,1,\n" +
		"e2,orset,delta,star,,16,300,0.05,0,,,,,,0,traffic_bytes,10,1234.5,12.25\n"
	if buf.String() != want {
		t.Fatalf("aggregate csv =\n%s\nwant\n%s", buf.String(), want)
	}
	if metrics.AggregateHeader != "exp,kind,mode,topo,bench,replicas,n,loss,dup,offline_ms,delete_ratio,move_ratio,skew_ms,granularity,buffer_max,metric,seeds,mean,ci95" {
		t.Fatalf("aggregate header = %q", metrics.AggregateHeader)
	}
	if err := metrics.WriteAggregateCSV(&buf, []metrics.Stat{{Labels: l, Metric: "traffic_bytes", Series: true, T: 60_000, Seeds: 3}}); err == nil {
		t.Fatal("WriteAggregateCSV accepted a series stat")
	}
}
