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

// AggregateHeader is the column list of aggregate.csv (tech.md §10): the
// label columns without seed, then the metric and its statistics over seeds.
const AggregateHeader = "exp,kind,mode,topo,bench,replicas,n,loss,dup,offline_ms,delete_ratio,move_ratio,skew_ms,granularity,buffer_max,metric,seeds,mean,ci95"

// Stat is one metric of one label set aggregated over the seeds that
// recorded it.
type Stat struct {
	Labels // Seed is unused
	Metric string
	Series bool
	T      int64 // model time of a series sample; unused in a summary
	Seeds  int   // number of values
	Mean   float64
	// CI95 is the half-width of the 95% confidence interval of the mean,
	// 0 when Seeds < 2, where it is not defined.
	CI95 float64
}

// SortStats sorts stats like rows: by the label columns, then summary
// before series, time and metric.
func SortStats(stats []Stat) {
	slices.SortStableFunc(stats, func(a, b Stat) int {
		return cmp.Or(
			compareLabels(a.Labels, b.Labels),
			compareBool(a.Series, b.Series),
			cmp.Compare(a.T, b.T),
			strings.Compare(a.Metric, b.Metric),
		)
	})
}

// WriteAggregateCSV writes summary stats as aggregate.csv, sorted, so the
// output depends only on the set of stats. ci95 stays empty for a single
// value, where the interval is not defined. Series stats are an error: the
// file holds run summaries only.
func WriteAggregateCSV(w io.Writer, stats []Stat) error {
	if slices.ContainsFunc(stats, func(s Stat) bool { return s.Series }) {
		return errors.New("metrics: aggregate csv holds summary stats only")
	}
	sorted := slices.Clone(stats)
	SortStats(sorted)
	cw := csv.NewWriter(w)
	if err := cw.Write(strings.Split(AggregateHeader, ",")); err != nil {
		return fmt.Errorf("metrics: write aggregate csv: %w", err)
	}
	for _, s := range sorted {
		ci := ""
		if s.Seeds >= 2 {
			ci = FormatValue(s.CI95)
		}
		rec := append(s.columns(), s.Metric, strconv.Itoa(s.Seeds), FormatValue(s.Mean), ci)
		if err := cw.Write(rec); err != nil {
			return fmt.Errorf("metrics: write aggregate csv: %w", err)
		}
	}
	cw.Flush()
	if err := cw.Error(); err != nil {
		return fmt.Errorf("metrics: write aggregate csv: %w", err)
	}
	return nil
}
