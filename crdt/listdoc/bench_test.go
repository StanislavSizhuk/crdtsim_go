package listdoc_test

import (
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
)

// Benchmarks for metric M6 (tech.md §10). n is the number of records ever
// added, front to back, each with its name field; every tenth is deleted
// again, so both parts carry tombstones. The setup stays clear of
// EditField, which finds its record in O(n) and would make it quadratic.
var benchSizes = []int{100, 1_000, 10_000, 100_000}

var benchValue = make([]byte, 16)

// doc returns a list of n added records, written by replica r.
func doc(n int, r clock.ReplicaID) *listdoc.State {
	s := listdoc.New()
	live := 0
	for i := range n {
		c := uint64(i + 1)
		s.AddRecord(live, benchValue, clock.Dot{Replica: r, Counter: c}, clock.Lamport{Time: c, Replica: r})
		live++
		if i%10 == 9 {
			s.DeleteRecord(live - 1)
			live--
		}
	}
	return s
}

func forSizes(b *testing.B, fn func(b *testing.B, n int)) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) { fn(b, n) })
	}
}

// Join(full, full) of two replicas that built lists of their own. After the
// first iteration the receiver already contains the argument; Join still
// visits every node and write, so the cost per iteration stays the same.
func BenchmarkJoinFull(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst, src := doc(n, 1), doc(n, 2)
		for b.Loop() {
			dst.Join(src)
		}
	})
}

// Join(state, delta): one AddRecord delta into a full state.
func BenchmarkJoinDelta(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst := doc(n, 1)
		next := clock.Lamport{Time: dst.MaxTime() + 1, Replica: 2}
		delta := listdoc.New().AddRecord(0, benchValue, clock.Dot{Replica: 2, Counter: 1}, next)
		for b.Loop() {
			dst.Join(delta)
		}
	})
}

func BenchmarkMarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		s := doc(n, 1)
		for b.Loop() {
			if _, err := s.MarshalBinary(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkUnmarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		data, _ := doc(n, 1).MarshalBinary()
		for b.Loop() {
			var s listdoc.State
			if err := s.UnmarshalBinary(data); err != nil {
				b.Fatal(err)
			}
		}
	})
}
