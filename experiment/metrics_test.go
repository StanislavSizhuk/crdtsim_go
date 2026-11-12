package experiment_test

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/experiment"
	"github.com/StanislavSizhuk/crdtsim/metrics"
)

// readRows reads a CSV file of an output directory.
func readRows(t *testing.T, dir, name string) [][]string {
	t.Helper()
	f, err := os.Open(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return rows
}

// T4.2 criterion: both files have exactly the columns of tech.md §10, and
// t_ms is filled in every row of series.csv and in none of summary.csv. A
// listdoc run with a long-offline device and moves writes M1–M5 and M8.
func TestCSVColumns(t *testing.T) {
	c, err := experiment.Load(strings.NewReader(withKind(t, faultySmoke(t), "listdoc",
		"add_record: 2, delete_record: 1, edit_field: 2, move_record: 1")))
	if err != nil {
		t.Fatal(err)
	}
	c.Mode = []string{"state", "delta", "op"}
	c.Topology = []string{"star", "gossip"}
	out, err := experiment.RunSeed(c, 1)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := out.WriteFiles(dir); err != nil {
		t.Fatal(err)
	}
	const tms, metric = 15, 16 // indices of t_ms and metric in the header
	header := strings.Split(metrics.Header, ",")
	if header[tms] != "t_ms" || header[metric] != "metric" || len(header) != 18 {
		t.Fatalf("header %q", metrics.Header)
	}
	metricsOf := map[string]map[string]bool{}
	for _, file := range []string{experiment.SummaryFile, experiment.SeriesFile} {
		rows := readRows(t, dir, file)
		if strings.Join(rows[0], ",") != metrics.Header {
			t.Fatalf("%s header %q, want %q", file, rows[0], metrics.Header)
		}
		if len(rows) < 2 {
			t.Fatalf("%s has no rows", file)
		}
		metricsOf[file] = map[string]bool{}
		for i, r := range rows[1:] {
			if len(r) != len(header) {
				t.Fatalf("%s row %d has %d columns", file, i+1, len(r))
			}
			if (r[tms] != "") != (file == experiment.SeriesFile) {
				t.Fatalf("%s row %d: t_ms %q", file, i+1, r[tms])
			}
			metricsOf[file][r[metric]] = true
		}
	}
	for file, want := range map[string][]string{
		experiment.SummaryFile: {
			"overhead_per_elem", "state_overhead_per_elem", // M1
			"traffic_bytes", "traffic_msgs", "traffic_per_op", // M2
			"catchup_bytes", "catchup_ms", // M3
			"tombstones", "tombstone_bytes", "tombstone_ratio", // M4
			"converged", "convergence_ms", "convergence_rounds", "heal_msgs", // M5
			"move_duplicates", // M8
			"skipped_ops",
		},
		experiment.SeriesFile: {
			"overhead_per_elem", "traffic_bytes", "traffic_msgs",
			"tombstones", "tombstone_bytes", "tombstone_ratio",
		},
	} {
		for _, m := range want {
			if !metricsOf[file][m] {
				t.Errorf("%s has no %s rows", file, m)
			}
		}
	}
}

// M8 is written for every run whose trace has MoveRecord ops, and only
// then; the RGA move is not a record move (tech.md §10).
func TestMoveDuplicatesRows(t *testing.T) {
	for _, tt := range []struct {
		kind, mix string
		want      bool
	}{
		{"listdoc", "add_record: 2, move_record: 1", true},
		{"listdoc", "add_record: 2, delete_record: 1", false},
		{"rga", "insert: 2, move: 1", false},
	} {
		c, err := experiment.Load(strings.NewReader(kindConfig(t, tt.kind, tt.mix)))
		if err != nil {
			t.Fatal(err)
		}
		c.Mode = []string{"state", "op"}
		out, err := experiment.RunSeed(c, 1)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, r := range out.Summary {
			if r.Metric == "move_duplicates" {
				n++
				if r.Value < 0 {
					t.Errorf("%s: move_duplicates %v", tt.kind, r.Value)
				}
			}
		}
		if want := map[bool]int{true: 2, false: 0}[tt.want]; n != want {
			t.Errorf("%s with %s: %d move_duplicates rows, want %d", tt.kind, tt.mix, n, want)
		}
	}
}
