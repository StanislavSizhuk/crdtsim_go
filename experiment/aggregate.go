package experiment

import (
	"fmt"
	"math"
	"slices"

	"github.com/StanislavSizhuk/crdtsim/metrics"
)

// Aggregate groups rows by their labels without the seed, by summary or
// series, sample time and metric, and returns the mean and the half-width
// of the 95% confidence interval of every group, sorted (tech.md §10). The
// result depends only on the set of rows: each group is summed in
// ascending seed order. The report computes its numbers with this function
// from the CSV files, which read back to the same values.
func Aggregate(rows []metrics.Row) []metrics.Stat {
	type key struct {
		labels metrics.Labels // Seed zero
		series bool
		t      int64
		metric string
	}
	sorted := slices.Clone(rows)
	metrics.SortRows(sorted)
	groups := map[key][]float64{}
	var order []key
	for _, r := range sorted {
		k := key{labels: r.Labels, series: r.Series, metric: r.Metric}
		k.labels.Seed = 0
		if r.Series {
			k.t = r.T
		}
		if _, ok := groups[k]; !ok {
			order = append(order, k)
		}
		groups[k] = append(groups[k], r.Value)
	}
	stats := make([]metrics.Stat, 0, len(order))
	for _, k := range order {
		mean, ci := meanCI(groups[k])
		stats = append(stats, metrics.Stat{
			Labels: k.labels, Metric: k.metric, Series: k.series, T: k.t,
			Seeds: len(groups[k]), Mean: mean, CI95: ci,
		})
	}
	metrics.SortStats(stats)
	return stats
}

// meanCI returns the arithmetic mean of xs and the half-width
// t(0.975, k−1) · s / √k of its 95% confidence interval, s being the sample
// standard deviation; the half-width is 0 for a single value.
func meanCI(xs []float64) (mean, ci float64) {
	k := len(xs)
	var sum float64
	for _, x := range xs {
		sum += x
	}
	mean = sum / float64(k)
	if k < 2 {
		return mean, 0
	}
	var sq float64
	for _, x := range xs {
		sq += (x - mean) * (x - mean)
	}
	s := math.Sqrt(sq / float64(k-1))
	return mean, TQuantile975(k-1) * s / math.Sqrt(float64(k))
}

// TQuantile975 returns t(0.975, df), the 0.975 quantile of Student's t
// distribution with df ≥ 1 degrees of freedom: the factor of a two-sided
// 95% confidence interval. It inverts the exact distribution function by
// bisection. The function uses only arithmetic, square roots and atan,
// which Go computes in software, so the result is the same on every CPU and
// aggregate.csv stays byte-identical (D10). It panics if df < 1.
func TQuantile975(df int) float64 {
	if df < 1 {
		panic(fmt.Sprintf("experiment: t quantile with %d degrees of freedom", df))
	}
	// P(|T| < t) = 0.95 at the quantile; t(0.975, 1) ≈ 12.71 is the largest.
	lo, hi := 0.0, 16.0
	for {
		mid := lo + (hi-lo)/2
		if mid <= lo || mid >= hi {
			return hi
		}
		if tCentral(mid, df) < 0.95 {
			lo = mid
		} else {
			hi = mid
		}
	}
}

// tCentral returns P(|T| < t) for Student's t with df degrees of freedom,
// t ≥ 0, by the finite series of Abramowitz & Stegun 26.7.3 (odd df) and
// 26.7.4 (even df) with θ = atan(t/√df).
func tCentral(t float64, df int) float64 {
	nu := float64(df)
	r := t*t + nu
	sin := t / math.Sqrt(r) // sin θ
	cos2 := nu / r          // cos² θ
	if df%2 == 0 {
		// sin θ · (1 + ½cos²θ + (1·3)/(2·4)cos⁴θ + … + (1·3…(ν−3))/(2·4…(ν−2))cos^(ν−2)θ)
		term, sum := 1.0, 1.0
		for k := 2; k <= df-2; k += 2 {
			term *= cos2 * float64(k-1) / float64(k)
			sum += term
		}
		return sin * sum
	}
	theta := math.Atan(t / math.Sqrt(nu))
	if df == 1 {
		return 2 * theta / math.Pi
	}
	// 2/π · (θ + sin θ · cos θ · (1 + ⅔cos²θ + (2·4)/(3·5)cos⁴θ + … + (2·4…(ν−3))/(3·5…(ν−2))cos^(ν−3)θ))
	term, sum := 1.0, 1.0
	for k := 3; k <= df-2; k += 2 {
		term *= cos2 * float64(k-1) / float64(k)
		sum += term
	}
	return 2 / math.Pi * (theta + sin*math.Sqrt(cos2)*sum)
}
