package orset

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

var (
	_ crdt.Lattice[*State] = (*State)(nil)
	_ crdt.Differ[*State]  = (*State)(nil)
)

// dots is a set of add tags.
type dots = map[clock.Dot]struct{}

// State is the add-wins OR-Set lattice. Every add tags its element with a
// fresh dot; a remove turns the tags it has observed into tombstones. A
// concurrent add carries a tag the remove has not seen, so it survives: add
// wins. Both parts only grow, so Join is the union of each. The zero value
// is the empty set (bottom).
type State struct {
	// adds maps an element to every tag ever added for it, live or removed.
	// No element maps to an empty set, so equal states have equal maps.
	adds map[string]dots
	// removed holds the tombstones: the tags of removed adds, kept apart from
	// adds so tombstone garbage collection can be added without changing how
	// live data is stored (tech.md §1.4). A tag may arrive before its add,
	// since a remove delta carries only tags; it masks the add on arrival.
	removed dots
}

// New returns the empty set.
func New() *State {
	return &State{adds: map[string]dots{}, removed: dots{}}
}

// Add tags e with dot and returns the delta {Adds: {e: {dot}}}. The dot must
// be fresh, from the issuing replica's own sequence, so it tags no other
// element: two adds of e are two tags, and a remove of one keeps the other.
func (s *State) Add(e string, dot clock.Dot) *State {
	if dot.Counter == 0 {
		// Dot counters start at 1 (tech.md §5.1); a zero one is not a tag.
		panic("orset: Add with a zero dot counter")
	}
	delta := New()
	delta.adds[e] = dots{dot: {}}
	s.Join(delta)
	return delta
}

// Remove turns every live tag of e observed by s into a tombstone and
// returns the delta {Removed: those tags}. Tags added concurrently elsewhere
// are not in it, so their adds survive. Without a live tag of e it returns
// an error wrapping crdt.ErrNoop and changes nothing.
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

// Contains reports whether e has a live tag.
func (s *State) Contains(e string) bool {
	for d := range s.adds[e] {
		if _, gone := s.removed[d]; !gone {
			return true
		}
	}
	return false
}

// Elems returns the visible elements, the ones with a live tag, sorted.
func (s *State) Elems() []string {
	var out []string
	for _, e := range codec.SortedKeys(s.adds) {
		if s.Contains(e) {
			out = append(out, e)
		}
	}
	return out
}

// Join sets s to the union of the adds and the union of the tombstones.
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

// Leq reports whether the adds and the tombstones of s are subsets of those
// of other.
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

// Clone returns a deep copy of s.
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

// ValueBytes returns the visible elements as a collection of strings in
// ascending order (tech.md §5.4).
func (s *State) ValueBytes() []byte {
	elems := s.Elems()
	var w codec.Writer
	w.Count(len(elems))
	for _, e := range elems {
		w.Text(e)
	}
	return w.Data()
}

// Stats reports the sizes of s. Every visible element is a live value; every
// removed tag is a tombstone, which keeps an entry in both adds and removed.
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

// sortedDots returns the dots of a set in canonical order.
func sortedDots(ds dots) []clock.Dot {
	return slices.SortedFunc(maps.Keys(ds), compareDots)
}

// compareDots orders dots by replica, then counter, the order of their
// encoding fields.
func compareDots(a, b clock.Dot) int {
	return cmp.Or(cmp.Compare(a.Replica, b.Replica), cmp.Compare(a.Counter, b.Counter))
}

// Diff returns the tags and tombstones of s that x lacks (crdt.Differ).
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
