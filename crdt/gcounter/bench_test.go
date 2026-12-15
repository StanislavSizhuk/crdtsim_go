package gcounter_test

import (
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/gcounter"
)

var benchSizes = []int{100, 1_000, 10_000, 100_000}

func counter(n int, offset uint64) *gcounter.State {
	s := gcounter.New()
	for i := range n {
		s.Inc(clock.ReplicaID(i+1), uint64(i)%7+1+offset)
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
		dst, src := counter(n, 0), counter(n, 1)
		for b.Loop() {
			dst.Join(src)
		}
	})
}

func BenchmarkJoinDelta(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst := counter(n, 0)
		delta := counter(n, 1).Inc(1, 1)
		for b.Loop() {
			dst.Join(delta)
		}
	})
}

func BenchmarkApplyOp(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		c := gcounter.NewOpCounter()
		for range n {
			if err := c.ApplyOp(c.Inc(1)); err != nil {
				b.Fatal(err)
			}
		}
		body := c.Inc(1)
		for b.Loop() {
			if err := c.ApplyOp(body); err != nil {
				b.Fatal(err)
			}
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
			var s gcounter.State
			if err := s.UnmarshalBinary(data); err != nil {
				b.Fatal(err)
			}
		}
	})
}
