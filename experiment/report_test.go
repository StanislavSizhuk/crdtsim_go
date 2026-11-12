package experiment_test

import (
	"bytes"
	"errors"
	"image/png"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/experiment"
	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/report"
)

// reportSection gives the smoke config a summary chart, traffic over the
// replica count, and a series chart, cumulative traffic over model time.
const reportSection = `report:
  table: [traffic_bytes, convergence_ms]
  charts:
    - id: traffic
      metric: traffic_bytes
      x: replicas
      lines: [mode]
      title: Трафік від кількості реплік
      x_label: Кількість реплік
      y_label: Трафік, КіБ
      y_scale: 1024
    - id: traffic-time
      metric: traffic_bytes
      x: t
      lines: [mode]
      where: {replicas: "4"}
      title: Накопичений трафік
      x_label: Модельний час, хв
      y_label: Трафік, КіБ
      x_scale: 60000
      y_scale: 1024
`

// sweepDir runs a two-point sweep of the smoke config with a report section
// and writes it like make exp-final does: the CSV files and the config copy
// in <root>/e1, meta.json in root.
func sweepDir(t *testing.T) (root, src string) {
	t.Helper()
	src = withSweep(strings.Replace(smokeSource(t), "mode: [state]", "mode: [state, delta]", 1), "  replicas: [4, 8]\n") + reportSection
	c := load(t, src)
	c.Seeds = 2
	out, err := experiment.Sweep(c, experiment.SweepOptions{Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	root = t.TempDir()
	dir := filepath.Join(root, "e1")
	if err := out.WriteSweepFiles(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "e1.yaml"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	meta := `{"commit": "abc1234", "image_id": "sha256:42", "go_version": "1.26.10", "cpu_model": "cpu", "cpu_cores": 4, "ram_bytes": 8589934592, "host_os": "Linux", "docker_version": "29.2.1", "date": "2026-11-12T10:00:00Z"}`
	if err := os.WriteFile(filepath.Join(root, experiment.MetaFile), []byte(meta), 0o644); err != nil {
		t.Fatal(err)
	}
	return root, src
}

// T5.2 end to end: the report of a results directory holds the section of
// every experiment with its numbers from the CSV files, and every chart is
// a 300 dpi PNG named <dir>-<id>.png.
func TestReport(t *testing.T) {
	root, _ := sweepDir(t)
	htmlPath, figs := filepath.Join(root, "out", "report.html"), filepath.Join(root, "fig")
	if err := experiment.Report(root, htmlPath, figs); err != nil {
		t.Fatal(err)
	}
	html := string(mustRead(t, htmlPath))
	rows, err := metrics.ReadCSV(bytes.NewReader(mustRead(t, filepath.Join(root, "e1", experiment.SummaryFile))))
	if err != nil {
		t.Fatal(err)
	}
	var mean string
	for _, s := range experiment.Aggregate(rows) {
		if s.Metric == "traffic_bytes" && s.Mode == "delta" && s.Replicas == "8" {
			mean = report.FormatNumber(s.Mean)
		}
	}
	for _, want := range []string{"e0-smoke", "abc1234", ">" + mean + " ± ", "Накопичений трафік", `<td class="ok">4/4</td>`} {
		if !strings.Contains(html, want) {
			t.Errorf("report has no %q", want)
		}
	}
	for _, id := range []string{"traffic", "traffic-time"} {
		b := mustRead(t, filepath.Join(figs, "e1-"+id+".png"))
		img, err := png.Decode(bytes.NewReader(b))
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		if w := img.Bounds().Dx(); w < 1885 || w > 1895 || !bytes.Contains(b, []byte("pHYs")) {
			t.Errorf("%s: %d px wide, pHYs %v; want 16 cm at 300 dpi", id, w, bytes.Contains(b, []byte("pHYs")))
		}
	}
	again := filepath.Join(root, "again.html")
	if err := experiment.Report(root, again, ""); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mustRead(t, again), []byte(html)) {
		t.Error("two reports of the same files differ")
	}
}

// The numbers of the report are those of the files (T5.1): an
// aggregate.csv that disagrees with summary.csv stops the report, and so
// do a broken directory, config or meta.json.
func TestReportRejects(t *testing.T) {
	tests := []struct {
		name   string
		break_ func(t *testing.T, root string)
		config bool
	}{
		{"aggregate disagrees", func(t *testing.T, root string) {
			path := filepath.Join(root, "e1", experiment.AggregateFile)
			b := mustRead(t, path)
			if err := os.WriteFile(path, bytes.Replace(b, []byte(",converged,2,1,0"), []byte(",converged,2,0.5,0.5"), 1), 0o644); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"two configs", func(t *testing.T, root string) {
			if err := os.WriteFile(filepath.Join(root, "e1", "other.yaml"), mustRead(t, smokePath), 0o644); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"bad chart", func(t *testing.T, root string) {
			path := filepath.Join(root, "e1", "e1.yaml")
			if err := os.WriteFile(path, bytes.Replace(mustRead(t, path), []byte("x: replicas"), []byte("x: kind"), 1), 0o644); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"meta with an unknown key", func(t *testing.T, root string) {
			if err := os.WriteFile(filepath.Join(root, experiment.MetaFile), []byte(`{"comit": "x"}`), 0o644); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"broken summary", func(t *testing.T, root string) {
			if err := os.WriteFile(filepath.Join(root, "e1", experiment.SummaryFile), []byte("exp\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root, _ := sweepDir(t)
			tt.break_(t, root)
			err := experiment.Report(root, filepath.Join(root, "r.html"), "")
			if err == nil {
				t.Fatal("Report accepted the broken directory")
			}
			if errors.Is(err, experiment.ErrConfig) != tt.config {
				t.Errorf("Report = %v; config error %v, want %v", err, errors.Is(err, experiment.ErrConfig), tt.config)
			}
		})
	}
	if err := experiment.Report(t.TempDir(), filepath.Join(t.TempDir(), "r.html"), ""); err == nil {
		t.Error("Report of a directory without experiments succeeded")
	}
}

// §12.1: run and sweep validate the report section, so a chart the report
// cannot draw fails before the sweep starts.
func TestLoadReportSection(t *testing.T) {
	src := smokeSource(t) + strings.Replace(reportSection, "lines: [mode]", "lines: [colour]", 1)
	if _, err := experiment.Load(strings.NewReader(src)); !errors.Is(err, experiment.ErrConfig) {
		t.Fatalf("Load = %v, want ErrConfig", err)
	}
	c := load(t, smokeSource(t)+reportSection)
	if len(c.Report.Charts) != 2 || c.Report.Charts[1].XScale != 60_000 || c.Report.Charts[1].Where["replicas"] != "4" {
		t.Fatalf("report section %+v", c.Report)
	}
}
