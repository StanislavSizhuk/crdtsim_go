package metrics_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim_go/metrics"
)

const benchOutput = `goos: linux
goarch: amd64
pkg: github.com/StanislavSizhuk/crdtsim_go/baseline
cpu: Some CPU @ 3.00GHz
BenchmarkJoinFull/record/n=100         	   10000	    101500 ns/op	   24576 B/op	     301 allocs/op
BenchmarkJoinFull/record/n=100         	   10000	    103500 ns/op	   24576 B/op	     301 allocs/op
PASS
ok  	github.com/StanislavSizhuk/crdtsim_go/baseline	5.1s
goos: linux
goarch: amd64
pkg: github.com/StanislavSizhuk/crdtsim_go/crdt/orset
BenchmarkJoinDelta/n=1000-8   	 9000000	       120.5 ns/op	       0 B/op	       0 allocs/op	   3.2 MB/s
BenchmarkApplyOp/n=1000       	  500000	      2400 ns/op	     480 B/op	       9 allocs/op
BenchmarkJoinDelta/n=1000-8   	 9000000	       121.5 ns/op	       0 B/op	       0 allocs/op
PASS
`

func TestParseBench(t *testing.T) {
	rows, err := metrics.ParseBench(strings.NewReader(benchOutput), "e6")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := metrics.WriteCSV(&buf, rows); err != nil {
		t.Fatal(err)
	}
	want := metrics.Header + "\n" +
		"e6,baseline,,,join_full,,100,,,,,,,record,,1,,allocs_op,301\n" +
		"e6,baseline,,,join_full,,100,,,,,,,record,,1,,b_op,24576\n" +
		"e6,baseline,,,join_full,,100,,,,,,,record,,1,,ns_op,101500\n" +
		"e6,baseline,,,join_full,,100,,,,,,,record,,2,,allocs_op,301\n" +
		"e6,baseline,,,join_full,,100,,,,,,,record,,2,,b_op,24576\n" +
		"e6,baseline,,,join_full,,100,,,,,,,record,,2,,ns_op,103500\n" +
		"e6,orset,,,apply_op,,1000,,,,,,,,,1,,allocs_op,9\n" +
		"e6,orset,,,apply_op,,1000,,,,,,,,,1,,b_op,480\n" +
		"e6,orset,,,apply_op,,1000,,,,,,,,,1,,ns_op,2400\n" +
		"e6,orset,,,join_delta,,1000,,,,,,,,,1,,allocs_op,0\n" +
		"e6,orset,,,join_delta,,1000,,,,,,,,,1,,b_op,0\n" +
		"e6,orset,,,join_delta,,1000,,,,,,,,,1,,ns_op,120.5\n" +
		"e6,orset,,,join_delta,,1000,,,,,,,,,2,,allocs_op,0\n" +
		"e6,orset,,,join_delta,,1000,,,,,,,,,2,,b_op,0\n" +
		"e6,orset,,,join_delta,,1000,,,,,,,,,2,,ns_op,121.5\n"
	if buf.String() != want {
		t.Fatalf("bench.csv =\n%s\nwant\n%s", buf.String(), want)
	}
}

func TestParseBenchRejects(t *testing.T) {
	const pkg = "pkg: github.com/StanislavSizhuk/crdtsim_go/crdt/rga\n"
	const ok = "BenchmarkJoinFull/n=100 	 100	 5 ns/op	 0 B/op	 0 allocs/op\n"
	tests := map[string]string{
		"benchmark before pkg":          ok,
		"package that is not a kind":    "pkg: github.com/StanislavSizhuk/crdtsim_go/sim\n" + ok,
		"no n":                          pkg + "BenchmarkJoinFull 	 100	 5 ns/op	 0 B/op	 0 allocs/op\n",
		"bad n":                         pkg + "BenchmarkJoinFull/n=1e3 	 100	 5 ns/op	 0 B/op	 0 allocs/op\n",
		"n twice":                       pkg + "BenchmarkJoinFull/n=1/n=2 	 100	 5 ns/op	 0 B/op	 0 allocs/op\n",
		"other part":                    pkg + "BenchmarkJoinFull/big/n=100 	 100	 5 ns/op	 0 B/op	 0 allocs/op\n",
		"granularity of a library kind": pkg + "BenchmarkJoinFull/record/n=100 	 100	 5 ns/op	 0 B/op	 0 allocs/op\n",
		"baseline without granularity":  "pkg: github.com/StanislavSizhuk/crdtsim_go/baseline\n" + ok,
		"no benchmem":                   pkg + "BenchmarkJoinFull/n=100 	 100	 5 ns/op\n",
		"bad value":                     pkg + "BenchmarkJoinFull/n=100 	 100	 x ns/op	 0 B/op	 0 allocs/op\n",
	}
	for name, in := range tests {
		if rows, err := metrics.ParseBench(strings.NewReader(in), "e6"); err == nil {
			t.Errorf("%s: ParseBench accepted %q: %+v", name, in, rows)
		}
	}
	rows, err := metrics.ParseBench(strings.NewReader(pkg+ok), "e6")
	if err != nil || len(rows) != 3 || rows[0].Bench != "join_full" || rows[0].Kind != "rga" {
		t.Fatalf("ParseBench(valid) = %+v, %v", rows, err)
	}
}
