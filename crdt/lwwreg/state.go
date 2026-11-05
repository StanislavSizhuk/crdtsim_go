package lwwreg

import (
	"bytes"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

var (
	_ crdt.Lattice[*State] = (*State)(nil)
	_ crdt.Differ[*State]  = (*State)(nil)
	_ crdt.Clocked         = (*State)(nil)
)

// State is the LWW-Register lattice: a value and the Lamport timestamp of the
// write that produced it. Timestamps are totally ordered, so the join keeps
// the write with the larger one. The zero value is the unset register
// (bottom), the only state with the zero timestamp.
type State struct {
	value []byte
	ts    clock.Lamport
}

// New returns the unset register.
func New() *State {
	return &State{}
}

// Set writes v with timestamp ts and returns the delta {v, ts}. The register
// keeps v only if ts is larger than its timestamp; a replica passes a fresh
// LamportClock.Tick(), which is larger than every timestamp it has merged,
// so its own write always wins locally. Set copies v.
func (s *State) Set(v []byte, ts clock.Lamport) *State {
	if ts.IsZero() {
		// The zero timestamp marks the unset register; a write with it
		// would be a second encoding of bottom with a value.
		panic("lwwreg: Set with the zero timestamp")
	}
	delta := &State{value: bytes.Clone(v), ts: ts}
	s.Join(delta)
	return delta
}

// Value returns a copy of the value and whether the register is set.
func (s *State) Value() ([]byte, bool) {
	return bytes.Clone(s.value), !s.ts.IsZero()
}

// TS returns the timestamp of the current value, zero while unset.
func (s *State) TS() clock.Lamport {
	return s.ts
}

// MaxTime returns the Lamport time of the current value. The replica moves
// its clock past it after every merge, so its next write wins over every
// write it has seen.
func (s *State) MaxTime() uint64 {
	return s.ts.Time
}

// Join keeps the write with the larger timestamp. Lamport timestamps are
// unique per event, so equal timestamps with different values mean a broken
// clock: Join panics on them.
func (s *State) Join(other *State) {
	switch {
	case s.ts.Less(other.ts):
		s.value, s.ts = bytes.Clone(other.value), other.ts
	case s.ts == other.ts && !bytes.Equal(s.value, other.value):
		panic("lwwreg: equal timestamps with different values")
	}
}

// Leq reports whether the timestamp of s is at most that of other.
func (s *State) Leq(other *State) bool {
	return !other.ts.Less(s.ts)
}

// Clone returns a deep copy of s.
func (s *State) Clone() *State {
	return &State{value: bytes.Clone(s.value), ts: s.ts}
}

// ValueBytes returns Bool(set), then the value as length-prefixed bytes if
// set, so an unset register differs from one set to an empty value
// (tech.md §5.4).
func (s *State) ValueBytes() []byte {
	var w codec.Writer
	set := !s.ts.IsZero()
	w.Bool(set)
	if set {
		w.Bytes(s.value)
	}
	return w.Data()
}

// Stats reports the sizes of s. A set register shows one value; an
// overwritten value is not retained, so there are no tombstones.
func (s *State) Stats() crdt.Stats {
	b, _ := s.MarshalBinary()
	st := crdt.Stats{StateBytes: len(b), PayloadBytes: len(s.value)}
	if !s.ts.IsZero() {
		st.Live = 1
	}
	return st
}

// Diff returns a copy of s if its write is newer than that of x, else the
// unset register (crdt.Differ).
func (s *State) Diff(x *State) *State {
	if x.ts.Less(s.ts) {
		return s.Clone()
	}
	return New()
}
