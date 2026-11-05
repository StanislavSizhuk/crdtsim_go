package pncounter_test

import (
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/pncounter"
)

// Benchmarks for metric M6 (tech.md §10). For a counter, n is the number of
// replicas with entries in both P and N, the only thing its state grows with.
var benchSizes = []int{100, 1_000, 10_000, 100_000}

// counter returns a state with n entries in P and in N; offset shifts the
// counts so two states differ in every entry.
func counter(n int, offset uint64) *pncounter.State {
	s := pncounter.New()
	for i := range n {
		r := clock.ReplicaID(i + 1)
		s.Inc(r, uint64(i)%7+1+offset)
		s.Dec(r, uint64(i)%5+1+offset)
	}
	return s
}

func forSizes(b *testing.B, fn func(b *testing.B, n int)) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) { fn(b, n) })
	}
}

// Join(full, full). After the first iteration the receiver already contains
// the argument; Join still visits and compares every entry, so the cost per
// iteration stays the same.
func BenchmarkJoinFull(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst, src := counter(n, 0), counter(n, 1)
		for b.Loop() {
			dst.Join(src)
		}
	})
}

// Join(state, delta): one Dec delta into a full state.
func BenchmarkJoinDelta(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst := counter(n, 0)
		delta := counter(n, 1).Dec(1, 1)
		for b.Loop() {
			dst.Join(delta)
		}
	})
}

func BenchmarkMarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		s := counter(n, 0)
		for b.Loop() {
			if _, err := s.MarshalBinary(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkUnmarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		data, _ := counter(n, 0).MarshalBinary()
		for b.Loop() {
			var s pncounter.State
			if err := s.UnmarshalBinary(data); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// ApplyOp of one addition after n others: the op variant keeps only the
// value, so the cost does not grow with n.
func BenchmarkApplyOp(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		c := pncounter.NewOpCounter()
		for i := range n {
			if err := c.ApplyOp(c.Add(int64(i%3) - 1)); err != nil {
				b.Fatal(err)
			}
		}
		body := c.Add(1)
		for b.Loop() {
			if err := c.ApplyOp(body); err != nil {
				b.Fatal(err)
			}
		}
	})
}
