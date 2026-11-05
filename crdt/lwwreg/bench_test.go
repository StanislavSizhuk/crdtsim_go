package lwwreg_test

import (
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/lwwreg"
)

// Benchmarks for metric M6 (tech.md §10). A register holds one value, so n
// is the value size in bytes, the only thing its state grows with.
var benchSizes = []int{100, 1_000, 10_000, 100_000}

func register(n int, time uint64) *lwwreg.State {
	v := make([]byte, n)
	for i := range v {
		v[i] = byte(i)
	}
	s := lwwreg.New()
	s.Set(v, clock.Lamport{Time: time, Replica: 1})
	return s
}

func forSizes(b *testing.B, fn func(b *testing.B, n int)) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) { fn(b, n) })
	}
}

// Join(full, full) of two equal registers: the worst case, as Join compares
// the values to catch a timestamp tie with different values.
func BenchmarkJoinFull(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst, src := register(n, 1), register(n, 1)
		for b.Loop() {
			dst.Join(src)
		}
	})
}

// Join(state, delta): a newer write replaces the value. Each iteration joins
// into a fresh copy, which is measured too, so the replacement happens every
// time.
func BenchmarkJoinDelta(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst, delta := register(n, 1), register(n, 2)
		for b.Loop() {
			dst.Clone().Join(delta)
		}
	})
}

func BenchmarkMarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		s := register(n, 1)
		for b.Loop() {
			if _, err := s.MarshalBinary(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkUnmarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		data, _ := register(n, 1).MarshalBinary()
		for b.Loop() {
			var s lwwreg.State
			if err := s.UnmarshalBinary(data); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// ApplyOp of the write the register holds, the worst case as in
// BenchmarkJoinFull: it decodes the n-byte value and compares it.
func BenchmarkApplyOp(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		r := lwwreg.NewOpRegister()
		v, _ := register(n, 1).Value()
		body := r.Set(v, clock.Lamport{Time: 1, Replica: 1})
		for b.Loop() {
			if err := r.ApplyOp(body); err != nil {
				b.Fatal(err)
			}
		}
	})
}
