package baseline_test

import (
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/baseline"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
)

// Benchmarks in the shape of metric M6 (tech.md §10) for the baseline. n is
// the number of records ever added; every tenth is deleted again. A Document
// write copies the whole list, so building one is quadratic and the sizes
// stop at 10³: the naive baseline is not part of E6.
var benchSizes = []int{100, 1_000}

var benchValue = make([]byte, 16)

// doc returns a list of n added records written by replica r. Record lists
// are built from add deltas, all at key 0 and so in ID order, which keeps
// the setup linear.
func doc(g baseline.Granularity, n int, r clock.ReplicaID) *baseline.LWWDoc {
	s := baseline.New(g)
	live := 0
	for i := range n {
		at := baseline.TS{Phys: int64(i), Dot: clock.Dot{Replica: r, Counter: uint64(i + 1)}}
		if g == baseline.Record {
			s.Join(baseline.New(g).AddRecord(0, benchValue, at))
		} else {
			s.AddRecord(live, benchValue, at)
		}
		live++
		if i%10 == 9 {
			s.DeleteRecord(live-1, baseline.TS{Phys: int64(i), Dot: clock.Dot{Replica: r, Counter: uint64(n + i + 1)}})
			live--
		}
	}
	return s
}

func forSizes(b *testing.B, fn func(b *testing.B, g baseline.Granularity, n int)) {
	for _, g := range []baseline.Granularity{baseline.Document, baseline.Record} {
		for _, n := range benchSizes {
			b.Run(fmt.Sprintf("%v/n=%d", g, n), func(b *testing.B) { fn(b, g, n) })
		}
	}
}

// Join(full, full) of two replicas that built lists of their own.
func BenchmarkJoinFull(b *testing.B) {
	forSizes(b, func(b *testing.B, g baseline.Granularity, n int) {
		dst, src := doc(g, n, 1), doc(g, n, 2)
		for b.Loop() {
			dst.Join(src)
		}
	})
}

// Join(state, delta): one AddRecord delta into a full state.
func BenchmarkJoinDelta(b *testing.B) {
	forSizes(b, func(b *testing.B, g baseline.Granularity, n int) {
		dst := doc(g, n, 1)
		delta := doc(g, 0, 2).AddRecord(0, benchValue, baseline.TS{Phys: int64(n), Dot: clock.Dot{Replica: 2, Counter: 1}})
		for b.Loop() {
			dst.Join(delta)
		}
	})
}

func BenchmarkMarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, g baseline.Granularity, n int) {
		s := doc(g, n, 1)
		for b.Loop() {
			if _, err := s.MarshalBinary(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkUnmarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, g baseline.Granularity, n int) {
		data, _ := doc(g, n, 1).MarshalBinary()
		for b.Loop() {
			var s baseline.LWWDoc
			if err := s.UnmarshalBinary(data); err != nil {
				b.Fatal(err)
			}
		}
	})
}
