package gcounter

import (
	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

var (
	_ crdt.Lattice[*State] = (*State)(nil)
	_ crdt.Differ[*State]  = (*State)(nil)
)

type State struct {
	counts clock.VersionVector
}

func New() *State {
	return &State{counts: clock.VersionVector{}}
}

func (s *State) Inc(r clock.ReplicaID, n uint64) *State {
	v := s.counts.Get(r) + n
	if v < n {
		// unreachable in practice; a wrapped entry would make Inc deflationary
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

func (s *State) Value() uint64 {
	var sum uint64
	for _, v := range s.counts {
		sum += v
	}
	return sum
}

func (s *State) Join(other *State) {
	s.init()
	s.counts.Merge(other.counts)
}

func (s *State) Leq(other *State) bool {
	o := s.counts.Compare(other.counts)
	return o == clock.Equal || o == clock.Before
}

func (s *State) Clone() *State {
	return &State{counts: s.counts.Clone()}
}

func (s *State) ValueBytes() []byte {
	return valueBytes(s.Value())
}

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

func (s *State) Diff(x *State) *State {
	return &State{counts: above(s.counts, x.counts)}
}

func above(v, w clock.VersionVector) clock.VersionVector {
	d := clock.VersionVector{}
	for r, n := range v {
		if n > w.Get(r) {
			d[r] = n
		}
	}
	return d
}
