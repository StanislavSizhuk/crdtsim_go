package orset_test

import (
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/orset"
)

var benchSizes = []int{100, 1_000, 10_000, 100_000}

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

func BenchmarkJoinFull(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst, src := set(b, n, 1), set(b, n, 2)
		for b.Loop() {
			dst.Join(src)
		}
	})
}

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
