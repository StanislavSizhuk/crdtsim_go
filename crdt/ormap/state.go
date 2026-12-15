package ormap

import (
	"bytes"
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
	_ crdt.Clocked         = (*State)(nil)
)

type entry struct {
	value []byte
	ts    clock.Lamport
}

func (e entry) clone() entry {
	return entry{value: bytes.Clone(e.value), ts: e.ts}
}

type writes = map[clock.Dot]entry

type dots = map[clock.Dot]struct{}

type State struct {
	entries map[string]writes
	removed dots
}

func New() *State {
	return &State{entries: map[string]writes{}, removed: dots{}}
}

func (s *State) Put(k string, v []byte, dot clock.Dot, ts clock.Lamport) *State {
	switch {
	case dot.Counter == 0:
		panic("ormap: Put with a zero dot counter")
	case ts.Time == 0:
		panic("ormap: Put with a zero timestamp")
	}
	delta := New()
	delta.entries[k] = writes{dot: {value: bytes.Clone(v), ts: ts}}
	s.liveDots(k, delta.removed)
	s.Join(delta)
	return delta
}

func (s *State) Delete(k string) (*State, error) {
	delta := New()
	s.liveDots(k, delta.removed)
	if len(delta.removed) == 0 {
		return nil, fmt.Errorf("ormap: delete %q: %w", k, crdt.ErrNoop)
	}
	s.Join(delta)
	return delta, nil
}

func (s *State) liveDots(k string, out dots) {
	for d := range s.entries[k] {
		if _, gone := s.removed[d]; !gone {
			out[d] = struct{}{}
		}
	}
}

func (s *State) Get(k string) ([]byte, bool) {
	e, ok := s.winner(k)
	return bytes.Clone(e.value), ok
}

// winner breaks a timestamp tie by dot, so the value never depends on map
// order.
func (s *State) winner(k string) (entry, bool) {
	var best entry
	var bestDot clock.Dot
	found := false
	for d, e := range s.entries[k] {
		if _, gone := s.removed[d]; gone {
			continue
		}
		if !found || best.ts.Less(e.ts) || (best.ts == e.ts && compareDots(bestDot, d) < 0) {
			best, bestDot, found = e, d, true
		}
	}
	return best, found
}

func (s *State) Keys() []string {
	var out []string
	for _, k := range codec.SortedKeys(s.entries) {
		if _, ok := s.winner(k); ok {
			out = append(out, k)
		}
	}
	return out
}

func (s *State) MaxTime() uint64 {
	var t uint64
	for _, ws := range s.entries {
		for _, e := range ws {
			t = max(t, e.ts.Time)
		}
	}
	return t
}

func (s *State) Join(other *State) {
	s.init()
	for k, ws := range other.entries {
		if len(ws) == 0 {
			continue
		}
		mine := s.entries[k]
		if mine == nil {
			mine = make(writes, len(ws))
			s.entries[k] = mine
		}
		for d, e := range ws {
			if have, ok := mine[d]; ok {
				if have.ts != e.ts || !bytes.Equal(have.value, e.value) {
					panic(fmt.Sprintf("ormap: dot %v carries two different writes", d))
				}
				continue
			}
			mine[d] = e.clone()
		}
	}
	maps.Copy(s.removed, other.removed)
}

func (s *State) Leq(other *State) bool {
	for k, ws := range s.entries {
		theirs := other.entries[k]
		if len(ws) > len(theirs) {
			return false
		}
		for d := range ws {
			if _, ok := theirs[d]; !ok {
				return false
			}
		}
	}
	if len(s.removed) > len(other.removed) {
		return false
	}
	for d := range s.removed {
		if _, ok := other.removed[d]; !ok {
			return false
		}
	}
	return true
}

func (s *State) Clone() *State {
	c := &State{entries: make(map[string]writes, len(s.entries)), removed: maps.Clone(s.removed)}
	if c.removed == nil {
		c.removed = dots{}
	}
	for k, ws := range s.entries {
		cw := make(writes, len(ws))
		for d, e := range ws {
			cw[d] = e.clone()
		}
		c.entries[k] = cw
	}
	return c
}

func (s *State) ValueBytes() []byte {
	keys := s.Keys()
	var w codec.Writer
	w.Count(len(keys))
	for _, k := range keys {
		e, _ := s.winner(k)
		w.Text(k)
		w.Bytes(e.value)
	}
	return w.Data()
}

func (s *State) Stats() crdt.Stats {
	b, _ := s.MarshalBinary()
	st := crdt.Stats{Tombstones: len(s.removed), StateBytes: len(b), TombstoneBytes: len(b) - s.liveSize()}
	for _, k := range s.Keys() {
		e, _ := s.winner(k)
		st.Live++
		st.PayloadBytes += len(k) + len(e.value)
	}
	return st
}

func (s *State) init() {
	if s.entries == nil {
		s.entries = map[string]writes{}
	}
	if s.removed == nil {
		s.removed = dots{}
	}
}

func sortedDots[V any](m map[clock.Dot]V) []clock.Dot {
	return slices.SortedFunc(maps.Keys(m), compareDots)
}

func compareDots(a, b clock.Dot) int {
	return cmp.Or(cmp.Compare(a.Replica, b.Replica), cmp.Compare(a.Counter, b.Counter))
}

func (s *State) Diff(x *State) *State {
	d := New()
	for k, ws := range s.entries {
		for t, e := range ws {
			if _, ok := x.entries[k][t]; ok {
				continue
			}
			if d.entries[k] == nil {
				d.entries[k] = writes{}
			}
			d.entries[k][t] = e.clone()
		}
	}
	for t := range s.removed {
		if _, ok := x.removed[t]; !ok {
			d.removed[t] = struct{}{}
		}
	}
	return d
}

// Restrict keeps the writes of r and every tombstone. The relay stores only
// this part of a push, so nobody can write in another replica's name.
func (s *State) Restrict(r clock.ReplicaID) *State {
	d := &State{entries: map[string]writes{}, removed: make(dots, len(s.removed))}
	for k, ws := range s.entries {
		for t, e := range ws {
			if t.Replica != r || e.ts.Replica != r {
				continue
			}
			if d.entries[k] == nil {
				d.entries[k] = writes{}
			}
			d.entries[k][t] = e.clone()
		}
	}
	maps.Copy(d.removed, s.removed)
	return d
}

func (s *State) MaxCounter(r clock.ReplicaID) uint64 {
	var c uint64
	for _, ws := range s.entries {
		for t := range ws {
			if t.Replica == r {
				c = max(c, t.Counter)
			}
		}
	}
	for t := range s.removed {
		if t.Replica == r {
			c = max(c, t.Counter)
		}
	}
	return c
}
