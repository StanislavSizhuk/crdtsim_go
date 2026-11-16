package rga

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

// node is one inserted element: the ID of the element it was inserted
// after and its value.
type node struct {
	origin clock.Lamport // the zero Lamport is the list head
	value  []byte
}

// ids is a set of node IDs.
type ids = map[clock.Lamport]struct{}

// State is the RGA lattice. Every insert adds a node that hangs off the
// element it was inserted after (its origin); the list is the depth-first
// traversal of that tree from the head, children of one origin in
// descending ID order. A delete only marks the node: it stays as an anchor
// for inserts that refer to it. Both parts only grow, so Join is the union
// of each. The zero value is the empty list (bottom).
//
// Read methods may rebuild the cached view, so a State is not safe for
// concurrent use even by readers; the simulator is single-threaded (D11).
type State struct {
	nodes map[clock.Lamport]node
	// deleted holds the tombstones: the IDs of deleted nodes, kept apart from
	// nodes so tombstone garbage collection can be added without changing
	// how live data is stored (tech.md §1.4). An ID may arrive before its
	// node, since a delete delta carries only the ID.
	deleted ids
	// maxTime is the largest Time of an ID in nodes or deleted. Both sets
	// only grow, so it is kept up to date as they do.
	maxTime uint64
	// view caches the IDs of the visible nodes in list order while valid is
	// set. Local mutators update it in place; a Join that adds anything
	// clears valid, and the next read rebuilds the view.
	view  []clock.Lamport
	valid bool
}

// New returns the empty list.
func New() *State {
	return &State{nodes: map[clock.Lamport]node{}, deleted: ids{}, view: []clock.Lamport{}, valid: true}
}

// InsertAt inserts v so that it becomes visible element i, after element
// i-1 or at the head for i == 0, and returns the delta {Nodes: {id: {origin,
// v}}}. id must be larger than every ID s holds, id.Time > MaxTime(): a
// replica passes LamportClock.Tick() and observes MaxTime() after every
// merge. Then the node is the largest child of its origin and lands right
// after it; with a smaller ID it would land after other children of the
// origin, at someone else's position (tech.md §5.4). InsertAt panics if
// i is outside [0, Len()] or id breaks that rule. It copies v.
func (s *State) InsertAt(i int, v []byte, id clock.Lamport) *State {
	view := s.visible()
	if i < 0 || i > len(view) {
		panic(fmt.Sprintf("rga: insert at %d outside [0, %d]", i, len(view)))
	}
	s.checkID(id)
	delta := &State{nodes: map[clock.Lamport]node{id: {origin: insertOrigin(view, i), value: bytes.Clone(v)}}, deleted: ids{}, maxTime: id.Time}
	s.Join(delta)
	// The new node follows its origin directly, so the view only shifts.
	s.view, s.valid = slices.Insert(view, i, id), true
	return delta
}

// DeleteAt marks visible element i as deleted and returns the delta
// {Deleted: {its ID}}. It panics if i is outside [0, Len()).
func (s *State) DeleteAt(i int) *State {
	view := s.visible()
	if i < 0 || i >= len(view) {
		panic(fmt.Sprintf("rga: delete at %d outside [0, %d)", i, len(view)))
	}
	delta := &State{nodes: map[clock.Lamport]node{}, deleted: ids{view[i]: {}}, maxTime: view[i].Time}
	s.Join(delta)
	s.view, s.valid = slices.Delete(view, i, i+1), true
	return delta
}

// Move deletes visible element from and inserts its value again so that
// it becomes visible element to, and returns both changes as one delta
// (D6). A move is thus a delete and an insert: two concurrent moves of one
// element leave two copies of it. id is the ID of the new node, under the
// rule of InsertAt. Move panics if from or to is outside [0, Len()).
func (s *State) Move(from, to int, id clock.Lamport) *State {
	view := s.visible()
	if from < 0 || from >= len(view) || to < 0 || to >= len(view) {
		panic(fmt.Sprintf("rga: move from %d to %d outside [0, %d)", from, to, len(view)))
	}
	s.checkID(id)
	moved := view[from]
	delta := &State{
		nodes:   map[clock.Lamport]node{id: {origin: moveOrigin(view, from, to), value: bytes.Clone(s.nodes[moved].value)}},
		deleted: ids{moved: {}},
		maxTime: id.Time,
	}
	s.Join(delta)
	view = slices.Delete(view, from, from+1)
	s.view, s.valid = slices.Insert(view, to, id), true
	return delta
}

// insertOrigin returns the origin of an insert at visible index i: element
// i-1, or the head for i == 0.
func insertOrigin(view []clock.Lamport, i int) clock.Lamport {
	if i == 0 {
		return clock.Lamport{}
	}
	return view[i-1]
}

// moveOrigin returns the origin of the node a move from visible index from
// to index to inserts: element to-1 of the view without the moved element.
func moveOrigin(view []clock.Lamport, from, to int) clock.Lamport {
	switch {
	case to == 0:
		return clock.Lamport{}
	case to-1 < from:
		return view[to-1]
	default:
		return view[to]
	}
}

// addNode adds one node, as a join of a delta with that node does, and
// keeps the cached view where it can: a node with an ID above every ID of s
// is the first child of its origin and has no children, so it lands right
// after the origin. A node whose origin is not visible invalidates the
// view. The caller has checked that the ID names no other node.
func (s *State) addNode(id, origin clock.Lamport, v []byte) {
	s.init()
	if _, ok := s.nodes[id]; ok {
		return
	}
	fresh := id.Time > s.maxTime
	s.nodes[id] = node{origin: origin, value: v}
	s.maxTime = max(s.maxTime, id.Time)
	if !s.valid {
		return
	}
	k := -1
	if !origin.IsZero() {
		k = slices.Index(s.view, origin)
	}
	if !fresh || (k < 0 && !origin.IsZero()) {
		s.valid = false
		return
	}
	s.view = slices.Insert(s.view, k+1, id)
}

// addTombstone deletes node id, as a join of a delta with that tombstone
// does, and drops the node from the cached view: a tombstone hides only
// its own node.
func (s *State) addTombstone(id clock.Lamport) {
	s.init()
	if _, ok := s.deleted[id]; ok {
		return
	}
	s.deleted[id] = struct{}{}
	s.maxTime = max(s.maxTime, id.Time)
	if s.valid {
		if k := slices.Index(s.view, id); k >= 0 {
			s.view = slices.Delete(s.view, k, k+1)
		}
	}
}

// conflicts reports whether id already names a node other than {origin, v}.
func (s *State) conflicts(id, origin clock.Lamport, v []byte) bool {
	have, ok := s.nodes[id]
	return ok && (have.origin != origin || !bytes.Equal(have.value, v))
}

// checkID panics unless id is above every ID of s. That also rules out the
// head and an ID that is already taken.
func (s *State) checkID(id clock.Lamport) {
	if id.Time <= s.maxTime {
		panic(fmt.Sprintf("rga: insert ID %v not above the largest time %d (tech.md §5.4 Lamport rule)", id, s.maxTime))
	}
}

// Len returns the number of visible elements.
func (s *State) Len() int {
	return len(s.visible())
}

// At returns a copy of the value of visible element i. It panics if i is
// outside [0, Len()).
func (s *State) At(i int) []byte {
	view := s.visible()
	if i < 0 || i >= len(view) {
		panic(fmt.Sprintf("rga: element %d outside [0, %d)", i, len(view)))
	}
	return bytes.Clone(s.nodes[view[i]].value)
}

// Values returns copies of the visible values in list order.
func (s *State) Values() [][]byte {
	view := s.visible()
	out := make([][]byte, len(view))
	for i, id := range view {
		out[i] = bytes.Clone(s.nodes[id].value)
	}
	return out
}

// MaxTime returns the largest Lamport time of any ID in s, of deleted nodes
// and orphans too. The replica moves its clock past it after every merge,
// so its next insert ID is above all of them (tech.md §5.4).
func (s *State) MaxTime() uint64 {
	return s.maxTime
}

// visible returns the IDs of the visible nodes in list order, rebuilding
// the cache if a Join has made it stale.
func (s *State) visible() []clock.Lamport {
	if !s.valid {
		s.view, s.valid = s.traverse(), true
	}
	return s.view
}

// traverse walks the tree depth-first from the head, children of one origin
// in descending ID order, and returns the visible nodes. A node whose origin
// has not arrived is not reached, nor is anything below it: an orphan stays
// invisible until its origin arrives. Every origin is older than its node
// (Origin.Time < ID.Time), so the tree has no cycles. The walk keeps its own
// stack, since a list typed front to back is one long chain.
func (s *State) traverse() []clock.Lamport {
	children := make(map[clock.Lamport][]clock.Lamport, len(s.nodes))
	for id, n := range s.nodes {
		children[n.origin] = append(children[n.origin], id)
	}
	for _, c := range children {
		// Ascending, so the largest child is on top of the stack.
		slices.SortFunc(c, compareIDs)
	}
	view := make([]clock.Lamport, 0, len(s.nodes))
	stack := slices.Clone(children[clock.Lamport{}])
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = append(stack[:len(stack)-1], children[id]...)
		if _, gone := s.deleted[id]; !gone {
			view = append(view, id)
		}
	}
	return view
}

// Join sets s to the union of the nodes and the union of the tombstones.
// An ID is one event, so it names one node: Join panics on an ID with two
// different nodes, which only a broken clock makes. Join copies values, so
// s retains nothing of other.
func (s *State) Join(other *State) {
	s.init()
	changed := false
	for id, n := range other.nodes {
		if have, ok := s.nodes[id]; ok {
			if have.origin != n.origin || !bytes.Equal(have.value, n.value) {
				panic(fmt.Sprintf("rga: ID %v names two different nodes", id))
			}
			continue
		}
		s.nodes[id] = node{origin: n.origin, value: bytes.Clone(n.value)}
		s.maxTime = max(s.maxTime, id.Time)
		changed = true
	}
	for id := range other.deleted {
		if _, ok := s.deleted[id]; !ok {
			s.deleted[id] = struct{}{}
			s.maxTime = max(s.maxTime, id.Time)
			changed = true
		}
	}
	if changed {
		s.valid = false
	}
}

// Leq reports whether the nodes and the tombstones of s are subsets of
// those of other. An ID names one node, so comparing IDs suffices.
func (s *State) Leq(other *State) bool {
	if len(s.nodes) > len(other.nodes) || len(s.deleted) > len(other.deleted) {
		return false
	}
	for id := range s.nodes {
		if _, ok := other.nodes[id]; !ok {
			return false
		}
	}
	for id := range s.deleted {
		if _, ok := other.deleted[id]; !ok {
			return false
		}
	}
	return true
}

// Clone returns a deep copy of s.
func (s *State) Clone() *State {
	c := &State{
		nodes:   make(map[clock.Lamport]node, len(s.nodes)),
		deleted: maps.Clone(s.deleted),
		maxTime: s.maxTime,
		view:    slices.Clone(s.view),
		valid:   s.valid,
	}
	if c.deleted == nil {
		c.deleted = ids{}
	}
	for id, n := range s.nodes {
		c.nodes[id] = node{origin: n.origin, value: bytes.Clone(n.value)}
	}
	return c
}

// ValueBytes returns the visible values in list order (tech.md §5.4).
func (s *State) ValueBytes() []byte {
	view := s.visible()
	var w codec.Writer
	w.Count(len(view))
	for _, id := range view {
		w.Bytes(s.nodes[id].value)
	}
	return w.Data()
}

// Stats reports the sizes of s. Every visible node is a live element; every
// deleted node is a tombstone that keeps its node as an anchor. Orphans are
// neither until their origin arrives.
func (s *State) Stats() crdt.Stats {
	b, _ := s.MarshalBinary()
	view := s.visible()
	st := crdt.Stats{Live: len(view), Tombstones: len(s.deleted), StateBytes: len(b), TombstoneBytes: len(b) - s.liveSize()}
	for _, id := range view {
		st.PayloadBytes += len(s.nodes[id].value)
	}
	return st
}

func (s *State) init() {
	if s.nodes == nil {
		s.nodes = map[clock.Lamport]node{}
	}
	if s.deleted == nil {
		s.deleted = ids{}
	}
}

// compareIDs orders IDs as Lamport.Less does: by time, then by replica.
func compareIDs(a, b clock.Lamport) int {
	return cmp.Or(cmp.Compare(a.Time, b.Time), cmp.Compare(a.Replica, b.Replica))
}

// Diff returns the nodes and tombstones of s that x lacks (crdt.Differ).
// An ID names one node, so comparing IDs suffices.
func (s *State) Diff(x *State) *State {
	d := &State{nodes: map[clock.Lamport]node{}, deleted: ids{}}
	for id, n := range s.nodes {
		if _, ok := x.nodes[id]; !ok {
			d.nodes[id] = node{origin: n.origin, value: bytes.Clone(n.value)}
			d.maxTime = max(d.maxTime, id.Time)
		}
	}
	for id := range s.deleted {
		if _, ok := x.deleted[id]; !ok {
			d.deleted[id] = struct{}{}
			d.maxTime = max(d.maxTime, id.Time)
		}
	}
	return d
}

// Restrict returns the part of s that replica r created: the nodes whose ID
// is from r, and every tombstone, since deleting another replica's node is
// an edit of r too (tech.md §22.9). The relay keeps only this part of a
// push, so no replica can create a node in another's name: the real
// author's node with that ID would look known and be dropped. The result
// shares nothing with s.
func (s *State) Restrict(r clock.ReplicaID) *State {
	d := &State{nodes: map[clock.Lamport]node{}, deleted: make(ids, len(s.deleted))}
	for id, n := range s.nodes {
		if id.Replica == r {
			d.nodes[id] = node{origin: n.origin, value: bytes.Clone(n.value)}
			d.maxTime = max(d.maxTime, id.Time)
		}
	}
	for id := range s.deleted {
		d.deleted[id] = struct{}{}
		d.maxTime = max(d.maxTime, id.Time)
	}
	return d
}
