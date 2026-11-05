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

// ApplyOp of an added record at the end and the delete of it into a list
// built as in doc. Every iteration needs a fresh dot and ID, so it also
// encodes the two bodies; the visible list keeps its length.
func BenchmarkApplyOp(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		d := listdoc.NewOpDoc()
		live := 0
		for i := range n {
			c := uint64(i + 1)
			if err := d.ApplyOp(d.AddRecord(live, benchValue, clock.Dot{Replica: 1, Counter: c}, clock.Lamport{Time: c, Replica: 1})); err != nil {
				b.Fatal(err)
			}
			live++
			if i%10 == 9 {
				if err := d.ApplyOp(d.DeleteRecord(live - 1)); err != nil {
					b.Fatal(err)
				}
				live--
			}
		}
		var c uint64
		for b.Loop() {
			c++
			ts := clock.Lamport{Time: d.MaxTime() + 1, Replica: 2}
			if err := d.ApplyOp(d.AddRecord(live, benchValue, clock.Dot{Replica: 2, Counter: c}, ts)); err != nil {
				b.Fatal(err)
			}
			if err := d.ApplyOp(d.DeleteRecord(live)); err != nil {
				b.Fatal(err)
			}
		}
	})
}
