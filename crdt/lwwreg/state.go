package lwwreg

import (
	"bytes"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

var (
	_ crdt.Lattice[*State] = (*State)(nil)
	_ crdt.Differ[*State]  = (*State)(nil)
	_ crdt.Clocked         = (*State)(nil)
)

type State struct {
	value []byte
	ts    clock.Lamport
}

func New() *State {
	return &State{}
}

func (s *State) Set(v []byte, ts clock.Lamport) *State {
	if ts.IsZero() {
		// the zero timestamp marks the unset register; a write with it would be a
		// second encoding of bottom with a value
		panic("lwwreg: Set with the zero timestamp")
	}
	delta := &State{value: bytes.Clone(v), ts: ts}
	s.Join(delta)
	return delta
}

func (s *State) Value() ([]byte, bool) {
	return bytes.Clone(s.value), !s.ts.IsZero()
}

func (s *State) TS() clock.Lamport {
	return s.ts
}

func (s *State) MaxTime() uint64 {
	return s.ts.Time
}

func (s *State) Join(other *State) {
	switch {
	case s.ts.Less(other.ts):
		s.value, s.ts = bytes.Clone(other.value), other.ts
	case s.ts == other.ts && !bytes.Equal(s.value, other.value):
		panic("lwwreg: equal timestamps with different values")
	}
}

func (s *State) Leq(other *State) bool {
	return !other.ts.Less(s.ts)
}

func (s *State) Clone() *State {
	return &State{value: bytes.Clone(s.value), ts: s.ts}
}

func (s *State) ValueBytes() []byte {
	var w codec.Writer
	set := !s.ts.IsZero()
	w.Bool(set)
	if set {
		w.Bytes(s.value)
	}
	return w.Data()
}

func (s *State) Stats() crdt.Stats {
	b, _ := s.MarshalBinary()
	st := crdt.Stats{StateBytes: len(b), PayloadBytes: len(s.value)}
	if !s.ts.IsZero() {
		st.Live = 1
	}
	return st
}

func (s *State) Diff(x *State) *State {
	if x.ts.Less(s.ts) {
		return s.Clone()
	}
	return New()
}
