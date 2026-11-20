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

const AggregateHeader = "exp,kind,mode,topo,bench,replicas,n,loss,dup,offline_ms,delete_ratio,move_ratio,skew_ms,granularity,buffer_max,metric,seeds,mean,ci95"

type Stat struct {
	Labels
	Metric string
	Series bool
	T      int64
	Seeds  int
	Mean   float64
	CI95   float64
}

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
