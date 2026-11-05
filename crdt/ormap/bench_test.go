package ormap_test

import (
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/ormap"
)

// Benchmarks for metric M6 (tech.md §10). n is the number of keys ever put;
// every tenth one is overwritten and every tenth deleted, so the state also
// carries tombstones, as it does under a workload with edits and deletes.
var benchSizes = []int{100, 1_000, 10_000, 100_000}

var benchValue = make([]byte, 16)

// table returns a state with n keys, written by replica r.
func table(b *testing.B, n int, r clock.ReplicaID) *ormap.State {
	s := ormap.New()
	var c uint64
	put := func(k string) {
		c++
		s.Put(k, benchValue, clock.Dot{Replica: r, Counter: c}, clock.Lamport{Time: c, Replica: r})
	}
	for i := range n {
		k := fmt.Sprintf("k%06d", i)
		put(k)
		switch i % 10 {
		case 0:
			put(k)
		case 5:
			if _, err := s.Delete(k); err != nil {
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

// Join(full, full) of two replicas that wrote the same keys with dots of
// their own. After the first iteration the receiver already contains the
// argument; Join still visits every write, so the cost per iteration stays
// the same.
func BenchmarkJoinFull(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst, src := table(b, n, 1), table(b, n, 2)
		for b.Loop() {
			dst.Join(src)
		}
	})
}

// Join(state, delta): one Put delta into a full state.
func BenchmarkJoinDelta(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		dst := table(b, n, 1)
		delta := ormap.New().Put("new", benchValue, clock.Dot{Replica: 2, Counter: 1}, clock.Lamport{Time: 1, Replica: 2})
		for b.Loop() {
			dst.Join(delta)
		}
	})
}

func BenchmarkMarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		s := table(b, n, 1)
		for b.Loop() {
			if _, err := s.MarshalBinary(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkUnmarshalBinary(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		data, _ := table(b, n, 1).MarshalBinary()
		for b.Loop() {
			var s ormap.State
			if err := s.UnmarshalBinary(data); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// ApplyOp of a put of a new key and the delete of it into a map of n keys
// built as in table; the pair leaves the map as it was.
func BenchmarkApplyOp(b *testing.B) {
	forSizes(b, func(b *testing.B, n int) {
		m := ormap.NewOpMap()
		var c uint64
		put := func(k string) {
			c++
			if err := m.ApplyOp(m.Put(k, benchValue, clock.Dot{Replica: 1, Counter: c}, clock.Lamport{Time: c, Replica: 1})); err != nil {
				b.Fatal(err)
			}
		}
		for i := range n {
			k := fmt.Sprintf("k%06d", i)
			put(k)
			switch i % 10 {
			case 0:
				put(k)
			case 5:
				del, err := m.Delete(k)
				if err == nil {
					err = m.ApplyOp(del)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		}
		d := clock.Dot{Replica: 2, Counter: 1}
		add := m.Put("new", benchValue, d, clock.Lamport{Time: c + 1, Replica: 2})
		del, _ := ormap.DeleteOp{Key: "new", Dots: []clock.Dot{d}}.MarshalBinary()
		for b.Loop() {
			if err := m.ApplyOp(add); err != nil {
				b.Fatal(err)
			}
			if err := m.ApplyOp(del); err != nil {
				b.Fatal(err)
			}
		}
	})
}
