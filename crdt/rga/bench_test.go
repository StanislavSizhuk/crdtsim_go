package rga_test

import (
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/rga"
)

// Benchmarks for metric M6 (tech.md §10). n is the number of elements ever
// inserted. The list is typed front to back, every tenth insert goes before
// the last element, so origins also get several children, and every tenth
// element is deleted again, so the state carries tombstones.
var benchSizes = []int{100, 1_000, 10_000, 100_000}

var benchValue = make([]byte, 16)

// typed returns a list of n inserted elements, with IDs of replica r.
func typed(n int, r clock.ReplicaID) *rga.State {
	s := rga.New()
	for i := range n {
		at := s.Len()
		if i%10 == 3 && at > 0 {
			at--
		}
		s.InsertAt(at, benchValue, clock.Lamport{Time: uint64(i + 1), Replica: r})
		if i%10 == 7 {
			s.DeleteAt(s.Len() - 1)
		}
	}
	return s
}

func forSizes(b *testing.B, fn func(b *testing.B, n int)) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) { fn(b, n) })
	}
}

// Join(full, full) of two replicas that typed lists of their own. After the
// first iteration the receiver already contains the argument; Join still
// visits every node, so the cost per iteration stays the same.
func BenchmarkJoinFull(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst, src := typed(n, 1), typed(n, 2)
		for b.Loop() {
			dst.Join(src)
		}
	})
}

// Join(state, delta): one insert delta into a full state.
func BenchmarkJoinDelta(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst := typed(n, 1)
		delta := rga.New().InsertAt(0, benchValue, clock.Lamport{Time: uint64(n + 1), Replica: 2})
		for b.Loop() {
			dst.Join(delta)
		}
	})
}

func BenchmarkMarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		s := typed(n, 1)
		for b.Loop() {
			if _, err := s.MarshalBinary(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkUnmarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		data, _ := typed(n, 1).MarshalBinary()
		for b.Loop() {
			var s rga.State
			if err := s.UnmarshalBinary(data); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// ApplyOp of an insert at the end and the delete of it into a list typed
// as in typed. Every iteration needs a fresh ID, so it also encodes the two
// bodies; the visible list keeps its length, the tombstones grow by one.
func BenchmarkApplyOp(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		l := rga.NewOpList()
		for i := range n {
			at := l.Len()
			if i%10 == 3 && at > 0 {
				at--
			}
			if err := l.ApplyOp(l.InsertAt(at, benchValue, clock.Lamport{Time: uint64(i + 1), Replica: 1})); err != nil {
				b.Fatal(err)
			}
			if i%10 == 7 {
				if err := l.ApplyOp(l.DeleteAt(l.Len() - 1)); err != nil {
					b.Fatal(err)
				}
			}
		}
		for b.Loop() {
			at := l.Len()
			if err := l.ApplyOp(l.InsertAt(at, benchValue, clock.Lamport{Time: l.MaxTime() + 1, Replica: 2})); err != nil {
				b.Fatal(err)
			}
			if err := l.ApplyOp(l.DeleteAt(at)); err != nil {
				b.Fatal(err)
			}
		}
	})
}
