package orset_test

import (
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/orset"
)

// Benchmarks for metric M6 (tech.md §10). n is the number of elements ever
// added; every tenth one is removed again, so the state also carries
// tombstones, as it does under a workload with removals.
var benchSizes = []int{100, 1_000, 10_000, 100_000}

// set returns a state with n added elements, tagged by replica r.
func set(b *testing.B, n int, r clock.ReplicaID) *orset.State {
	s := orset.New()
	for i := range n {
		e := fmt.Sprintf("e%06d", i)
		s.Add(e, clock.Dot{Replica: r, Counter: uint64(i + 1)})
		if i%10 == 0 {
			if _, err := s.Remove(e); err != nil {
				b.Fatal(err)
			}
		}
	}
	return s
}

func forSizes(b *testing.B, fn func(b *testing.B, n int)) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) { fn(b, n) })
	}
}

// Join(full, full) of two replicas that added the same elements with tags
// of their own. After the first iteration the receiver already contains the
// argument; Join still visits every tag, so the cost per iteration stays
// the same.
func BenchmarkJoinFull(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst, src := set(b, n, 1), set(b, n, 2)
		for b.Loop() {
			dst.Join(src)
		}
	})
}

// Join(state, delta): one Add delta into a full state.
func BenchmarkJoinDelta(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst := set(b, n, 1)
		delta := orset.New().Add("new", clock.Dot{Replica: 2, Counter: 1})
		for b.Loop() {
			dst.Join(delta)
		}
	})
}

func BenchmarkMarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		s := set(b, n, 1)
		for b.Loop() {
			if _, err := s.MarshalBinary(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkUnmarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		data, _ := set(b, n, 1).MarshalBinary()
		for b.Loop() {
			var s orset.State
			if err := s.UnmarshalBinary(data); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// ApplyOp of an add of a new element and the remove of it into a set of n
// added elements, every tenth removed; the pair leaves the set as it was.
func BenchmarkApplyOp(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		s := orset.NewOpSet()
		for i := range n {
			e := fmt.Sprintf("e%06d", i)
			if err := s.ApplyOp(s.Add(e, clock.Dot{Replica: 1, Counter: uint64(i + 1)})); err != nil {
				b.Fatal(err)
			}
			if i%10 == 0 {
				rm, err := s.Remove(e)
				if err == nil {
					err = s.ApplyOp(rm)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		}
		add := s.Add("new", clock.Dot{Replica: 2, Counter: 1})
		rm, _ := orset.RemoveOp{Elem: "new", Dots: []clock.Dot{{Replica: 2, Counter: 1}}}.MarshalBinary()
		for b.Loop() {
			if err := s.ApplyOp(add); err != nil {
				b.Fatal(err)
			}
			if err := s.ApplyOp(rm); err != nil {
				b.Fatal(err)
			}
		}
	})
}
