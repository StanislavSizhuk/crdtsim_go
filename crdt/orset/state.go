package orset

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

var (
	_ crdt.Lattice[*State] = (*State)(nil)
	_ crdt.Differ[*State]  = (*State)(nil)
)

type dots = map[clock.Dot]struct{}

type State struct {
	adds    map[string]dots
	removed dots
}

func New() *State {
	return &State{adds: map[string]dots{}, removed: dots{}}
}

func (s *State) Add(e string, dot clock.Dot) *State {
	if dot.Counter == 0 {
		panic("orset: Add with a zero dot counter")
	}
	delta := New()
	delta.adds[e] = dots{dot: {}}
	s.Join(delta)
	return delta
}

func (s *State) Remove(e string) (*State, error) {
	delta := New()
	for d := range s.adds[e] {
		if _, gone := s.removed[d]; !gone {
			delta.removed[d] = struct{}{}
		}
	}
	if len(delta.removed) == 0 {
		return nil, fmt.Errorf("orset: remove %q: %w", e, crdt.ErrNoop)
	}
	s.Join(delta)
	return delta, nil
}

func (s *State) Contains(e string) bool {
	for d := range s.adds[e] {
		if _, gone := s.removed[d]; !gone {
			return true
		}
	}
	return false
}

func (s *State) Elems() []string {
	var out []string
	for _, e := range codec.SortedKeys(s.adds) {
		if s.Contains(e) {
			out = append(out, e)
		}
	}
	return out
}

func (s *State) Join(other *State) {
	s.init()
	for e, ds := range other.adds {
		if len(ds) == 0 {
			continue
		}
		mine := s.adds[e]
		if mine == nil {
			mine = make(dots, len(ds))
			s.adds[e] = mine
		}
		maps.Copy(mine, ds)
	}
	maps.Copy(s.removed, other.removed)
}

func (s *State) Leq(other *State) bool {
	for e, ds := range s.adds {
		if !subset(ds, other.adds[e]) {
			return false
		}
	}
	return subset(s.removed, other.removed)
}

func subset(a, b dots) bool {
	if len(a) > len(b) {
		return false
	}
	for d := range a {
		if _, ok := b[d]; !ok {
			return false
		}
	}
	return true
}

func (s *State) Clone() *State {
	c := &State{adds: make(map[string]dots, len(s.adds)), removed: maps.Clone(s.removed)}
	if c.removed == nil {
		c.removed = dots{}
	}
	for e, ds := range s.adds {
		c.adds[e] = maps.Clone(ds)
	}
	return c
}

func (s *State) ValueBytes() []byte {
	elems := s.Elems()
	var w codec.Writer
	w.Count(len(elems))
	for _, e := range elems {
		w.Text(e)
	}
	return w.Data()
}

func (s *State) Stats() crdt.Stats {
	b, _ := s.MarshalBinary()
	st := crdt.Stats{Tombstones: len(s.removed), StateBytes: len(b), TombstoneBytes: len(b) - s.liveSize()}
	for _, e := range s.Elems() {
		st.Live++
		st.PayloadBytes += len(e)
	}
	return st
}

func (s *State) init() {
	if s.adds == nil {
		s.adds = map[string]dots{}
	}
	if s.removed == nil {
		s.removed = dots{}
	}
}

func sortedDots(ds dots) []clock.Dot {
	return slices.SortedFunc(maps.Keys(ds), compareDots)
}

func compareDots(a, b clock.Dot) int {
	return cmp.Or(cmp.Compare(a.Replica, b.Replica), cmp.Compare(a.Counter, b.Counter))
}

func (s *State) Diff(x *State) *State {
	d := New()
	for e, ds := range s.adds {
		for t := range ds {
			if _, ok := x.adds[e][t]; ok {
				continue
			}
			if d.adds[e] == nil {
				d.adds[e] = dots{}
			}
			d.adds[e][t] = struct{}{}
		}
	}
	for t := range s.removed {
		if _, ok := x.removed[t]; !ok {
			d.removed[t] = struct{}{}
		}
	}
	return d
}
