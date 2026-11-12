package experiment

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/report"
)

// MetaFile is the description of frozen results in a results directory
// (tech.md §15.6).
const MetaFile = "meta.json"

// Report reads the experiment directories of in and writes the HTML report
// to htmlPath and, if pngDir is not empty, every chart as a 300 dpi PNG
// named <dir>-<id>.png (tech.md §12.2). Every number is aggregated from the
// CSV files; an aggregate.csv that disagrees with summary.csv is an error.
// An invalid config in a directory wraps ErrConfig.
func Report(in, htmlPath, pngDir string) error {
	meta, err := readMeta(filepath.Join(in, MetaFile))
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(in)
	if err != nil {
		return fmt.Errorf("experiment: report: %w", err)
	}
	var sections []report.Section
	for _, e := range entries { // ReadDir sorts by name
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(in, e.Name())
		data, err := dataFile(dir)
		if err != nil {
			return err
		}
		if data == "" {
			continue
		}
		s, err := readSection(dir, data)
		if err != nil {
			return err
		}
		sections = append(sections, s)
	}
	if len(sections) == 0 {
		return fmt.Errorf("experiment: report: no directory with %s or %s in %s", SummaryFile, BenchFile, in)
	}
	if pngDir != "" {
		if err := os.MkdirAll(pngDir, 0o755); err != nil {
			return fmt.Errorf("experiment: report: %w", err)
		}
		for _, s := range sections {
			for _, c := range s.Spec.Charts {
				stats := s.Summary
				if c.X == report.TimeX {
					stats = s.Series
				}
				path := filepath.Join(pngDir, s.Dir+"-"+c.ID+".png")
				if err := writeFile(path, func(w io.Writer) error { return c.PNG(w, stats) }); err != nil {
					return fmt.Errorf("experiment: report: %s: %w", s.Dir, err)
				}
			}
		}
	}
	if dir := filepath.Dir(htmlPath); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("experiment: report: %w", err)
		}
	}
	return writeFile(htmlPath, func(w io.Writer) error { return report.WriteHTML(w, meta, sections) })
}

// readMeta reads meta.json; a missing file means the data was not frozen.
func readMeta(path string) (*report.Meta, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("experiment: report: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var m report.Meta
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("experiment: report: %s: %w", path, err)
	}
	return &m, nil
}

// dataFile returns the rows file of an experiment directory: summary.csv
// of a run, or bench.csv of the benchmarks; "" if it has neither.
func dataFile(dir string) (string, error) {
	var found []string
	for _, name := range []string{SummaryFile, BenchFile} {
		_, err := os.Stat(filepath.Join(dir, name))
		switch {
		case err == nil:
			found = append(found, name)
		case !errors.Is(err, fs.ErrNotExist):
			return "", fmt.Errorf("experiment: report: %w", err)
		}
	}
	switch len(found) {
	case 0:
		return "", nil
	case 1:
		return found[0], nil
	}
	return "", fmt.Errorf("experiment: report: %s has both %s and %s", dir, SummaryFile, BenchFile)
}

// readSection reads one experiment directory: its config, if any, and the
// aggregates of its rows file.
func readSection(dir, data string) (report.Section, error) {
	s := report.Section{Dir: filepath.Base(dir), Name: filepath.Base(dir)}
	configs, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return s, fmt.Errorf("experiment: report: %w", err)
	}
	slices.Sort(configs)
	switch len(configs) {
	case 0:
	case 1:
		text, err := os.ReadFile(configs[0])
		if err != nil {
			return s, fmt.Errorf("experiment: report: %w", err)
		}
		var name, description string
		var spec report.Spec
		if data == BenchFile {
			b, err := LoadBench(bytes.NewReader(text))
			if err != nil {
				return s, fmt.Errorf("%s: %w", configs[0], err)
			}
			name, description, spec = b.Name, b.Description, b.Report
		} else {
			c, err := Load(bytes.NewReader(text))
			if err != nil {
				return s, fmt.Errorf("%s: %w", configs[0], err)
			}
			name, description, spec = c.Name, c.Description, c.Report
		}
		s.Name, s.Description, s.Config, s.Spec = name, strings.TrimSpace(description), string(text), spec
	default:
		return s, fmt.Errorf("experiment: report: %s has %d configs, want one", dir, len(configs))
	}

	summary, err := readRows(filepath.Join(dir, data))
	if err != nil {
		return s, err
	}
	s.Summary = Aggregate(summary)
	if err := checkAggregate(filepath.Join(dir, AggregateFile), s.Summary); err != nil {
		return s, err
	}
	if slices.ContainsFunc(s.Spec.Charts, func(c report.Chart) bool { return c.X == report.TimeX }) {
		series, err := readRows(filepath.Join(dir, SeriesFile))
		if err != nil {
			return s, err
		}
		s.Series = Aggregate(series)
	}
	return s, nil
}

func readRows(path string) ([]metrics.Row, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("experiment: report: %w", err)
	}
	defer f.Close()
	rows, err := metrics.ReadCSV(f)
	if err != nil {
		return nil, fmt.Errorf("experiment: report: %s: %w", path, err)
	}
	return rows, nil
}

// checkAggregate compares aggregate.csv, if the directory has one, with the
// aggregates recomputed from summary.csv: the numbers of the report are the
// numbers of the files (T5.1).
func checkAggregate(path string, stats []metrics.Stat) error {
	want, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("experiment: report: %w", err)
	}
	var got bytes.Buffer
	if err := metrics.WriteAggregateCSV(&got, stats); err != nil {
		return fmt.Errorf("experiment: report: %w", err)
	}
	if !bytes.Equal(got.Bytes(), want) {
		return fmt.Errorf("experiment: report: %s differs from the aggregates of %s", path, SummaryFile)
	}
	return nil
}
