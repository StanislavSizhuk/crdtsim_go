package pncounter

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
	p, n clock.VersionVector
}

func New() *State {
	return &State{p: clock.VersionVector{}, n: clock.VersionVector{}}
}

func (s *State) Inc(r clock.ReplicaID, n uint64) *State {
	delta := New()
	raise(&s.p, delta.p, r, n)
	return delta
}

func (s *State) Dec(r clock.ReplicaID, n uint64) *State {
	delta := New()
	raise(&s.n, delta.n, r, n)
	return delta
}

// raise puts the new total into delta, not the step, so joining it twice or
// late is harmless.
func raise(v *clock.VersionVector, delta clock.VersionVector, r clock.ReplicaID, n uint64) {
	x := v.Get(r) + n
	if x < n {
		// unreachable in practice; a wrapped entry would make the mutator
		// deflationary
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

func (s *State) Join(other *State) {
	s.init()
	s.p.Merge(other.p)
	s.n.Merge(other.n)
}

func (s *State) Leq(other *State) bool {
	return leq(s.p, other.p) && leq(s.n, other.n)
}

func leq(a, b clock.VersionVector) bool {
	o := a.Compare(b)
	return o == clock.Equal || o == clock.Before
}

func (s *State) Clone() *State {
	return &State{p: s.p.Clone(), n: s.n.Clone()}
}

func (s *State) ValueBytes() []byte {
	var w codec.Writer
	w.Varint(s.Value())
	return w.Data()
}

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

func (s *State) Diff(x *State) *State {
	return &State{p: above(s.p, x.p), n: above(s.n, x.n)}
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
