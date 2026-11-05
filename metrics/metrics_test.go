package metrics_test

import (
	"bytes"
	"encoding/csv"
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
	l := metrics.Labels{Exp: "e0", Kind: "gcounter", Mode: "state", Topo: "gossip", Replicas: "8", Loss: "0", Dup: "0", Seed: 1}
	out := readCSV(t, []metrics.Row{
		{Labels: l, Point: metrics.Point{Metric: "traffic_bytes", Value: 12345678}},
		{Labels: l, Point: metrics.Point{Metric: "traffic_bytes", Value: 0.5, T: 60000}, Series: true},
	})
	want := metrics.Header + "\n" +
		"e0,gcounter,state,gossip,8,0,0,,,,,1,,traffic_bytes,12345678\n" +
		"e0,gcounter,state,gossip,8,0,0,,,,,1,60000,traffic_bytes,0.5\n"
	if string(out) != want {
		t.Fatalf("csv =\n%s\nwant\n%s", out, want)
	}
	recs, err := csv.NewReader(bytes.NewReader(out)).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(recs[0], ","); got != "exp,kind,mode,topo,replicas,loss,dup,offline_ms,delete_ratio,skew_ms,buffer_max,seed,t_ms,metric,value" {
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
