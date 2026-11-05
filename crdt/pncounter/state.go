package pncounter

import (
	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

var (
	_ crdt.Lattice[*State] = (*State)(nil)
	_ crdt.Differ[*State]  = (*State)(nil)
)

// State is the PN-Counter lattice: a grow-only counter P of increments and
// one N of decrements. Both only grow, so the pair is a lattice even though
// the value goes down. The zero value is the empty counter (bottom).
type State struct {
	// p and n never hold a zero entry: a zero means "no increments" (or
	// decrements) and is left out, so equal counters have equal maps and
	// equal encodings. The maps have the shape of version vectors, so Join
	// and Leq reuse their pointwise operations.
	p, n clock.VersionVector
}

// New returns the empty counter.
func New() *State {
	return &State{p: clock.VersionVector{}, n: clock.VersionVector{}}
}

// Inc adds n to the P entry of replica r, which only r may do, and returns
// the delta {P: {r: new value}}.
func (s *State) Inc(r clock.ReplicaID, n uint64) *State {
	delta := New()
	raise(&s.p, delta.p, r, n)
	return delta
}

// Dec adds n to the N entry of replica r, which only r may do, and returns
// the delta {N: {r: new value}}. A decrement grows N, so Dec is inflationary
// like Inc.
func (s *State) Dec(r clock.ReplicaID, n uint64) *State {
	delta := New()
	raise(&s.n, delta.n, r, n)
	return delta
}

// raise adds n to the entry of r in *v and records the new entry in delta.
// The delta carries the total, not the step, so joining it twice or late
// is harmless.
func raise(v *clock.VersionVector, delta clock.VersionVector, r clock.ReplicaID, n uint64) {
	x := v.Get(r) + n
	if x < n {
		// Unreachable in practice; a wrapped entry would make the mutator
		// deflationary.
		panic("pncounter: mutator overflows the entry of the replica")
	}
	if x > 0 {
		if *v == nil {
			*v = clock.VersionVector{}
		}
		(*v)[r] = x
		delta[r] = x
	}
}

// Value returns sum(P) − sum(N). The sums and the difference wrap modulo
// 2^64, so the op variant, which adds signed deltas, shows the same value.
func (s *State) Value() int64 {
	return int64(sum(s.p) - sum(s.n))
}

func sum(v clock.VersionVector) uint64 {
	var total uint64
	for _, x := range v {
		total += x
	}
	return total
}

// Join sets s to the componentwise join: the pointwise maximum of P and of N.
func (s *State) Join(other *State) {
	s.init()
	s.p.Merge(other.p)
	s.n.Merge(other.n)
}

// Leq reports whether s ⊑ other in both components.
func (s *State) Leq(other *State) bool {
	return leq(s.p, other.p) && leq(s.n, other.n)
}

func leq(a, b clock.VersionVector) bool {
	o := a.Compare(b)
	return o == clock.Equal || o == clock.Before
}

// Clone returns a deep copy of s.
func (s *State) Clone() *State {
	return &State{p: s.p.Clone(), n: s.n.Clone()}
}

// ValueBytes returns the value as a varint, the canonical form of a signed
// integer (tech.md §5.2), so both variants compare equal (D3).
func (s *State) ValueBytes() []byte {
	var w codec.Writer
	w.Varint(s.Value())
	return w.Data()
}

// Stats reports the sizes of s. The counter is one user-visible value, so
// Live is 1; it has no tombstones and no user payload.
func (s *State) Stats() crdt.Stats {
	b, _ := s.MarshalBinary()
	return crdt.Stats{Live: 1, StateBytes: len(b)}
}

func (s *State) init() {
	if s.p == nil {
		s.p = clock.VersionVector{}
	}
	if s.n == nil {
		s.n = clock.VersionVector{}
	}
}

// Diff returns the entries of P and N of s above those of x: the part of s
// that x lacks (crdt.Differ).
func (s *State) Diff(x *State) *State {
	return &State{p: above(s.p, x.p), n: above(s.n, x.n)}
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
