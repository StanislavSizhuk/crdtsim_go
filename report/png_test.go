package report_test

import (
	"bytes"
	"image/png"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/report"
)

var chart = report.Line{
	Metric: "traffic_bytes",
	Title:  "Накопичений трафік",
	X:      "Модельний час, хв",
	Y:      "Трафік, КіБ",
	XScale: 60_000,
	YScale: 1024,
}

func series(metric string, values ...float64) []metrics.Row {
	var rows []metrics.Row
	for i, v := range values {
		rows = append(rows, metrics.Row{
			Labels: metrics.Labels{Kind: "gcounter", Mode: "state", Topo: "gossip", Replicas: "4", Seed: 1},
			Point:  metrics.Point{Metric: metric, Value: v, T: int64(i) * 60_000},
			Series: true,
		})
	}
	return rows
}

// The figure is a PNG of 16×10 cm at 300 dpi (tech.md §12.2).
func TestLinePNG(t *testing.T) {
	var buf bytes.Buffer
	rows := append(series("traffic_bytes", 0, 2048, 4096), series("traffic_msgs", 1, 2)...)
	if err := chart.PNG(&buf, rows); err != nil {
		t.Fatal(err)
	}
	img, err := png.Decode(&buf)
	if err != nil {
		t.Fatalf("output is not a PNG: %v", err)
	}
	// 16 cm and 10 cm at 300 dpi, allowing for rounding.
	if w, h := img.Bounds().Dx(), img.Bounds().Dy(); w < 1885 || w > 1895 || h < 1177 || h > 1185 {
		t.Fatalf("image is %d×%d px, want about 1890×1181", w, h)
	}
}

func TestLinePNGWithoutData(t *testing.T) {
	var buf bytes.Buffer
	if err := chart.PNG(&buf, series("traffic_msgs", 1)); err == nil {
		t.Fatal("chart without rows of its metric was drawn")
	}
}

// Runs of different sweep points get their own lines, named by the
// parameter that differs: two lines here, not one merged line.
func TestLinePNGSweepPoints(t *testing.T) {
	var rows []metrics.Row
	for _, loss := range []string{"0", "0.3"} {
		for _, r := range series("traffic_bytes", 0, 2048, 4096) {
			r.Loss = loss
			rows = append(rows, r)
		}
	}
	var buf bytes.Buffer
	if err := chart.PNG(&buf, rows); err != nil {
		t.Fatal(err)
	}
	if _, err := png.Decode(&buf); err != nil {
		t.Fatalf("output is not a PNG: %v", err)
	}
}
