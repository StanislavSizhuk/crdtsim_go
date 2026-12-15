package rga_test

import (
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/rga"
)

var benchSizes = []int{100, 1_000, 10_000, 100_000}

var benchValue = make([]byte, 16)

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

func BenchmarkJoinFull(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst, src := typed(n, 1), typed(n, 2)
		for b.Loop() {
			dst.Join(src)
		}
	})
}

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
