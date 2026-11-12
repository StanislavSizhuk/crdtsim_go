package metrics

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// benchKinds are the packages with M6 benchmarks: the kinds of the library
// and the baseline (tech.md §10).
var benchKinds = []string{"gcounter", "pncounter", "lwwreg", "orset", "ormap", "rga", "listdoc", "baseline"}

// benchUnits maps the units of go test -benchmem to the M6 metric names.
var benchUnits = map[string]string{"ns/op": "ns_op", "B/op": "b_op", "allocs/op": "allocs_op"}

var (
	benchLine  = regexp.MustCompile(`^Benchmark(\S+)\s+\d+\s+(.*)$`)
	benchProcs = regexp.MustCompile(`-\d+$`)
)

// ParseBench converts the output of go test -bench -benchmem into bench.csv
// rows (tech.md §10): one row per run and unit, the runs of a benchmark
// numbered 1, 2, … in the seed column, so they aggregate like seeds. It is
// strict, so a benchmark that is not M6 never enters the report unnoticed.
func ParseBench(r io.Reader, exp string) ([]Row, error) {
	var rows []Row
	kind := ""
	runs := map[string]uint64{} // runs per kind and benchmark name
	sc := bufio.NewScanner(r)
	for line := 1; sc.Scan(); line++ {
		text := strings.TrimSpace(sc.Text())
		if pkg, ok := strings.CutPrefix(text, "pkg: "); ok {
			kind = pkg[strings.LastIndexByte(pkg, '/')+1:]
			if !slices.Contains(benchKinds, kind) {
				return nil, fmt.Errorf("metrics: bench line %d: package %s is not a kind", line, pkg)
			}
			continue
		}
		m := benchLine.FindStringSubmatch(text)
		if m == nil {
			continue
		}
		if kind == "" {
			return nil, fmt.Errorf("metrics: bench line %d: benchmark before any pkg line", line)
		}
		labels, err := benchLabels(exp, kind, benchProcs.ReplaceAllString(m[1], ""))
		if err != nil {
			return nil, fmt.Errorf("metrics: bench line %d: %w", line, err)
		}
		values, err := benchValues(m[2])
		if err != nil {
			return nil, fmt.Errorf("metrics: bench line %d: %w", line, err)
		}
		id := kind + "/" + m[1]
		runs[id]++
		labels.Seed = runs[id]
		for _, u := range []string{"ns/op", "B/op", "allocs/op"} {
			rows = append(rows, Row{Labels: labels, Point: Point{Metric: benchUnits[u], Value: values[u]}})
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("metrics: read bench output: %w", err)
	}
	return rows, nil
}

// benchLabels reads a benchmark name such as JoinFull/n=1000 or, for the
// baseline, JoinFull/record/n=1000.
func benchLabels(exp, kind, name string) (Labels, error) {
	parts := strings.Split(name, "/")
	l := Labels{Exp: exp, Kind: kind, Bench: snakeCase(parts[0])}
	for _, p := range parts[1:] {
		switch v, isN := strings.CutPrefix(p, "n="); {
		case isN && l.N == "":
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || strconv.Itoa(n) != v {
				return Labels{}, fmt.Errorf("benchmark %s: bad size %q", name, p)
			}
			l.N = v
		case kind == "baseline" && (p == "document" || p == "record") && l.Granularity == "":
			l.Granularity = p
		default:
			return Labels{}, fmt.Errorf("benchmark %s: unexpected part %q", name, p)
		}
	}
	if l.N == "" {
		return Labels{}, fmt.Errorf("benchmark %s has no n= part", name)
	}
	if kind == "baseline" && l.Granularity == "" {
		return Labels{}, fmt.Errorf("benchmark %s has no granularity", name)
	}
	return l, nil
}

// benchValues reads the "<value> <unit>" pairs of a benchmark line; the
// three units of -benchmem are required, others are ignored.
func benchValues(text string) (map[string]float64, error) {
	f := strings.Fields(text)
	if len(f)%2 != 0 {
		return nil, errors.New("measurements are not value-unit pairs")
	}
	values := map[string]float64{}
	for i := 0; i < len(f); i += 2 {
		v, err := strconv.ParseFloat(f[i], 64)
		if err != nil {
			return nil, fmt.Errorf("bad value %q", f[i])
		}
		values[f[i+1]] = v
	}
	for _, u := range []string{"ns/op", "B/op", "allocs/op"} {
		if _, ok := values[u]; !ok {
			return nil, fmt.Errorf("no %s (run with -benchmem)", u)
		}
	}
	return values, nil
}

// snakeCase turns a Go benchmark name into the bench column: JoinFull →
// join_full, ApplyOp → apply_op.
func snakeCase(name string) string {
	var b strings.Builder
	for i, r := range name {
		if unicode.IsUpper(r) {
			if i > 0 {
				b.WriteByte('_')
			}
			r = unicode.ToLower(r)
		}
		b.WriteRune(r)
	}
	return b.String()
}
