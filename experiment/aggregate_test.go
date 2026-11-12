package experiment_test

import (
	"math"
	"reflect"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/experiment"
	"github.com/StanislavSizhuk/crdtsim/metrics"
)

// t(0.975, df) against closed forms and published tables. With one degree
// of freedom T is Cauchy, so t = tan(0.475π); with two, P(|T| < t) =
// t/√(t²+2), so t = √(2·0.95²/(1−0.95²)). The rest are the three-decimal
// values of the standard t table.
func TestTQuantile975(t *testing.T) {
	exact := map[int]float64{
		1: math.Tan(0.475 * math.Pi),
		2: math.Sqrt(2 * 0.95 * 0.95 / (1 - 0.95*0.95)),
	}
	for df, want := range exact {
		if got := experiment.TQuantile975(df); math.Abs(got-want) > 1e-9*want {
			t.Errorf("t(0.975, %d) = %v, want %v", df, got, want)
		}
	}
	table := map[int]float64{
		3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228,
		15: 2.131, 20: 2.086, 25: 2.060, 30: 2.042, 40: 2.021, 60: 2.000, 120: 1.980,
	}
	for df, want := range table {
		if got := experiment.TQuantile975(df); math.Abs(got-want) > 5e-4 {
			t.Errorf("t(0.975, %d) = %v, want %v", df, got, want)
		}
	}
	// The quantile falls with df towards the normal z(0.975).
	const z = 1.959963984540054
	prev := math.Inf(1)
	for df := 1; df <= 400; df++ {
		q := experiment.TQuantile975(df)
		if !(q < prev && q > z) {
			t.Fatalf("t(0.975, %d) = %v after %v, want a value falling towards %v", df, q, prev, z)
		}
		prev = q
	}
	// For large df the Cornish–Fisher expansion of the t quantile around z
	// is accurate to O(df⁻³).
	for _, df := range []int{100, 200, 400} {
		nu := float64(df)
		cf := z + (z*z*z+z)/(4*nu) + (5*math.Pow(z, 5)+16*z*z*z+3*z)/(96*nu*nu)
		if got := experiment.TQuantile975(df); math.Abs(got-cf) > 1e-5 {
			t.Errorf("t(0.975, %d) = %v, Cornish–Fisher gives %v", df, got, cf)
		}
	}
	defer func() {
		if recover() == nil {
			t.Error("t(0.975, 0) did not panic")
		}
	}()
	experiment.TQuantile975(0)
}

// Section 10 by example: the mean over the seeds of one label set and the
// half-width t(0.975, k−1)·s/√k; one seed has no interval; the seed is not
// a label, and series samples are grouped by time.
func TestAggregateExample(t *testing.T) {
	l := metrics.Labels{Exp: "e2", Kind: "orset", Mode: "state", Topo: "star", Replicas: "4"}
	l16 := l
	l16.Replicas = "16"
	row := func(l metrics.Labels, seed uint64, metric string, v float64) metrics.Row {
		l.Seed = seed
		return metrics.Row{Labels: l, Point: metrics.Point{Metric: metric, Value: v}}
	}
	sample := func(seed uint64, at int64, v float64) metrics.Row {
		r := row(l, seed, "traffic_bytes", v)
		r.Series, r.T = true, at
		return r
	}
	rows := []metrics.Row{
		row(l, 3, "traffic_bytes", 3), row(l, 1, "traffic_bytes", 1),
		row(l, 4, "traffic_bytes", 4), row(l, 2, "traffic_bytes", 2),
		row(l16, 1, "traffic_bytes", 10),
		sample(1, 60_000, 5), sample(2, 60_000, 7), sample(1, 0, 1),
	}
	got := experiment.Aggregate(rows)
	// s of 1..4 is √(5/3); t(0.975, 3) = 3.182446305284263.
	ci4 := 3.182446305284263 * math.Sqrt(5.0/3) / 2
	// s of 5, 7 is √2; t(0.975, 1) = tan(0.475π).
	ci2 := math.Tan(0.475*math.Pi) * math.Sqrt2 / math.Sqrt2
	want := []metrics.Stat{
		{Labels: l, Metric: "traffic_bytes", Seeds: 4, Mean: 2.5, CI95: ci4},
		{Labels: l, Metric: "traffic_bytes", Series: true, T: 0, Seeds: 1, Mean: 1},
		{Labels: l, Metric: "traffic_bytes", Series: true, T: 60_000, Seeds: 2, Mean: 6, CI95: ci2},
		{Labels: l16, Metric: "traffic_bytes", Seeds: 1, Mean: 10},
	}
	if len(got) != len(want) {
		t.Fatalf("Aggregate = %+v, want %+v", got, want)
	}
	for i := range want {
		g, w := got[i], want[i]
		ciOK := math.Abs(g.CI95-w.CI95) <= 1e-9*math.Max(1, w.CI95)
		g.CI95, w.CI95 = 0, 0
		if g != w || !ciOK {
			t.Errorf("stat %d = %+v (ci %v), want %+v (ci %v)", i, got[i], got[i].CI95, want[i], want[i].CI95)
		}
	}
}

// The aggregates depend only on the set of rows (D10), every row counts in
// exactly one group, the mean lies within the values and the interval is
// never negative.
func TestAggregateLaws(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(0, 40).Draw(t, "n")
		rows := make([]metrics.Row, n)
		for i := range rows {
			rows[i] = metrics.Row{
				Labels: metrics.Labels{
					Mode:     rapid.SampledFrom([]string{"state", "op"}).Draw(t, "mode"),
					Replicas: rapid.SampledFrom([]string{"4", "16"}).Draw(t, "replicas"),
					Seed:     uint64(i + 1),
				},
				Point: metrics.Point{
					Metric: rapid.SampledFrom([]string{"a", "b"}).Draw(t, "metric"),
					Value:  rapid.Float64Range(-1e6, 1e6).Draw(t, "value"),
				},
			}
		}
		stats := experiment.Aggregate(rows)
		if !reflect.DeepEqual(stats, experiment.Aggregate(rapid.Permutation(rows).Draw(t, "shuffled"))) {
			t.Fatal("aggregates depend on row order")
		}
		total := 0
		for _, s := range stats {
			total += s.Seeds
			var vals []float64
			for _, r := range rows {
				if r.Mode == s.Mode && r.Replicas == s.Replicas && r.Metric == s.Metric {
					vals = append(vals, r.Value)
				}
			}
			if len(vals) != s.Seeds {
				t.Fatalf("%+v counts %d seeds, the rows have %d", s, s.Seeds, len(vals))
			}
			lo, hi := slices.Min(vals), slices.Max(vals)
			if eps := 1e-9 * math.Max(math.Abs(lo), math.Abs(hi)); s.Mean < lo-eps || s.Mean > hi+eps {
				t.Fatalf("mean %v outside [%v, %v]", s.Mean, lo, hi)
			}
			if s.CI95 < 0 || (s.Seeds == 1 && s.CI95 != 0) {
				t.Fatalf("ci95 %v with %d seeds", s.CI95, s.Seeds)
			}
		}
		if total != n {
			t.Fatalf("the groups count %d rows, want %d", total, n)
		}
	})
}
