package gcounter

import (
	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

var (
	_ crdt.Lattice[*State] = (*State)(nil)
	_ crdt.Differ[*State]  = (*State)(nil)
)

// State is the G-Counter lattice: the number of increments of every replica.
// The zero value is the empty counter (bottom).
type State struct {
	// counts never holds a zero entry: a zero means "no increments" and is
	// left out, so equal counters have equal maps and equal encodings. The
	// map has the shape of a version vector, so Join and Leq reuse its
	// pointwise operations.
	counts clock.VersionVector
}

// New returns the empty counter.
func New() *State {
	return &State{counts: clock.VersionVector{}}
}

// Inc adds n to the entry of replica r, which only r may do, and returns the
// delta {r: new value}. Joining the delta into any older copy of the state
// reproduces the increment.
func (s *State) Inc(r clock.ReplicaID, n uint64) *State {
	v := s.counts.Get(r) + n
	if v < n {
		// Unreachable in practice; a wrapped entry would make Inc deflationary.
		panic("gcounter: increment overflows the entry of the replica")
	}
	delta := New()
	if v > 0 {
		s.init()
		s.counts[r] = v
		delta.counts[r] = v
	}
	return delta
}

// Value returns the sum of all entries, modulo 2^64.
func (s *State) Value() uint64 {
	var sum uint64
	for _, v := range s.counts {
		sum += v
	}
	return sum
}

// Join sets s to the pointwise maximum of s and other.
func (s *State) Join(other *State) {
	s.init()
	s.counts.Merge(other.counts)
}

// Leq reports whether every entry of s is at most the entry of other.
func (s *State) Leq(other *State) bool {
	o := s.counts.Compare(other.counts)
	return o == clock.Equal || o == clock.Before
}

// Clone returns a deep copy of s.
func (s *State) Clone() *State {
	return &State{counts: s.counts.Clone()}
}

// ValueBytes returns the sum as a uvarint, the canonical form of an unsigned
// integer (tech.md §5.2). The op variant encodes its value the same way, so
// both modes compare equal (D3).
func (s *State) ValueBytes() []byte {
	return valueBytes(s.Value())
}

// Stats reports the sizes of s. The counter is one user-visible value, so
// Live is 1; it has no tombstones and no user payload.
func (s *State) Stats() crdt.Stats {
	b, _ := s.MarshalBinary()
	return crdt.Stats{Live: 1, StateBytes: len(b)}
}

func (s *State) init() {
	if s.counts == nil {
		s.counts = clock.VersionVector{}
	}
}

func valueBytes(v uint64) []byte {
	var w codec.Writer
	w.Uvarint(v)
	return w.Data()
}

// Diff returns the entries of s above those of x: the part of s that x
// lacks (crdt.Differ).
func (s *State) Diff(x *State) *State {
	return &State{counts: above(s.counts, x.counts)}
}

// above returns the entries of v larger than those of w.
func above(v, w clock.VersionVector) clock.VersionVector {
	d := clock.VersionVector{}
	for r, n := range v {
		if n > w.Get(r) {
			d[r] = n
		}
	}
	return d
}
