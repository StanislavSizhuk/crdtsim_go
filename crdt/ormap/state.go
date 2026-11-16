package ormap

import (
	"bytes"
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
	_ crdt.Clocked         = (*State)(nil)
)

// entry is one write of a key: the value and the Lamport timestamp of the
// write.
type entry struct {
	value []byte
	ts    clock.Lamport
}

func (e entry) clone() entry {
	return entry{value: bytes.Clone(e.value), ts: e.ts}
}

// writes maps the dot of every write of one key to that write.
type writes = map[clock.Dot]entry

// dots is a set of write dots.
type dots = map[clock.Dot]struct{}

// State is the OR-Map lattice: add-wins keys with one entry per write. A put
// tags its write with a fresh dot and turns the writes of the key it has
// observed into tombstones; a delete does the same without a new write. A
// concurrent put carries a dot the other side has not seen, so it survives
// a delete (add wins), and among the surviving writes of a key the largest
// timestamp gives the value. Both parts only grow, so Join is the union of
// each. The zero value is the empty map (bottom).
//
// One entry per dot, rather than one register per key, keeps the state and
// op variants equal under Put ∥ Delete (tech.md §5.4, D3, D5).
type State struct {
	// entries maps a key to every write ever made to it, live or removed.
	// No key maps to an empty set, so equal states have equal maps.
	entries map[string]writes
	// removed holds the tombstones: the dots of overwritten and deleted
	// writes, kept apart from entries so tombstone garbage collection can be
	// added without changing how live data is stored (tech.md §1.4). A dot
	// may arrive before its write, since a delta carries only the dots it
	// removes; it masks the write on arrival.
	removed dots
}

// New returns the empty map.
func New() *State {
	return &State{entries: map[string]writes{}, removed: dots{}}
}

// Put writes v to k with dot and timestamp ts and returns the delta
// {Entries: {k: {dot: {v, ts}}}, Removed: the live dots of k}. An overwrite
// thus leaves a tombstone for every write it replaces. The dot must be
// fresh, from the issuing replica's own sequence; ts orders the write
// against concurrent ones, so a replica passes a fresh LamportClock.Tick().
// Put copies v.
func (s *State) Put(k string, v []byte, dot clock.Dot, ts clock.Lamport) *State {
	switch {
	case dot.Counter == 0:
		// Dot counters start at 1 (tech.md §5.1); a zero one is not a tag.
		panic("ormap: Put with a zero dot counter")
	case ts.Time == 0:
		// Every Tick is at least 1; time 0 would sort below every write.
		panic("ormap: Put with a zero timestamp")
	}
	delta := New()
	delta.entries[k] = writes{dot: {value: bytes.Clone(v), ts: ts}}
	s.liveDots(k, delta.removed)
	s.Join(delta)
	return delta
}

// Delete turns every live write of k observed by s into a tombstone and
// returns the delta {Removed: those dots}. Writes made concurrently
// elsewhere are not in it, so they survive. Without a live write of k it
// returns an error wrapping crdt.ErrNoop and changes nothing.
func (s *State) Delete(k string) (*State, error) {
	delta := New()
	s.liveDots(k, delta.removed)
	if len(delta.removed) == 0 {
		return nil, fmt.Errorf("ormap: delete %q: %w", k, crdt.ErrNoop)
	}
	s.Join(delta)
	return delta, nil
}

// liveDots adds the dots of the live writes of k to out.
func (s *State) liveDots(k string, out dots) {
	for d := range s.entries[k] {
		if _, gone := s.removed[d]; !gone {
			out[d] = struct{}{}
		}
	}
}

// Get returns a copy of the value of k and whether k is visible. The value
// is the live write with the largest timestamp.
func (s *State) Get(k string) ([]byte, bool) {
	e, ok := s.winner(k)
	return bytes.Clone(e.value), ok
}

// winner returns the live write of k with the largest timestamp. Two writes
// with one timestamp would need two events with one Lamport time, which no
// replica makes; the dot order still decides them, so the value never
// depends on map iteration order.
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

// Keys returns the visible keys, the ones with a live write, sorted.
func (s *State) Keys() []string {
	var out []string
	for _, k := range codec.SortedKeys(s.entries) {
		if _, ok := s.winner(k); ok {
			out = append(out, k)
		}
	}
	return out
}

// MaxTime returns the largest Lamport time of any write, removed ones
// included. The replica moves its clock past it after every merge, so its
// next put wins over every write it has seen (tech.md §5.1).
func (s *State) MaxTime() uint64 {
	var t uint64
	for _, ws := range s.entries {
		for _, e := range ws {
			t = max(t, e.ts.Time)
		}
	}
	return t
}

// Join sets s to the union of the writes and the union of the tombstones.
// One dot is one event, so it carries one write: Join panics on a dot with
// two different writes, which only a broken clock or dot source makes. Join
// copies values, so s retains nothing of other.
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

// Leq reports whether the writes and the tombstones of s are subsets of
// those of other. A dot carries one write, so comparing dots suffices.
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

// Clone returns a deep copy of s.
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

// ValueBytes returns the visible keys in ascending order, each followed by
// its value (tech.md §5.4).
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

// Stats reports the sizes of s. Every visible key with its value is a live
// element; every removed write is a tombstone, which keeps its entry in
// entries and its dot in removed. Concurrent writes that lose to a larger
// timestamp are metadata, not payload.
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

// sortedDots returns the dots of a map in canonical order.
func sortedDots[V any](m map[clock.Dot]V) []clock.Dot {
	return slices.SortedFunc(maps.Keys(m), compareDots)
}

// compareDots orders dots by replica, then counter, the order of their
// encoding fields.
func compareDots(a, b clock.Dot) int {
	return cmp.Or(cmp.Compare(a.Replica, b.Replica), cmp.Compare(a.Counter, b.Counter))
}

// Diff returns the writes and tombstones of s that x lacks (crdt.Differ).
// A dot carries one write, so comparing dots suffices.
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

// Restrict returns the part of s that replica r created: the writes whose
// dot and timestamp are both from r, and every tombstone, since deleting or
// overwriting another replica's write is an edit of r too (tech.md §22.9).
// The relay keeps only this part of a push, so no replica can write in
// another's name: the real author's write with that dot would look known
// and be dropped. The result shares nothing with s.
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

// MaxCounter returns the largest counter of a dot of replica r in s, of a
// write or a tombstone, or 0 if there is none. A replica that restores its
// dot counter from storage checks it against this, since a reused dot
// would carry two different writes (tech.md §22.9).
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
