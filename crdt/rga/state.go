package rga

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

type node struct {
	origin clock.Lamport
	value  []byte
}

type ids = map[clock.Lamport]struct{}

// State is an RGA: every node hangs off the node it was inserted after (its
// origin). The list is a depth-first walk from the head, children of one
// origin in descending ID order. A delete only marks the node, so it stays
// an anchor for later inserts.
type State struct {
	nodes   map[clock.Lamport]node
	deleted ids
	maxTime uint64
	view    []clock.Lamport
	valid   bool
}

func New() *State {
	return &State{nodes: map[clock.Lamport]node{}, deleted: ids{}, view: []clock.Lamport{}, valid: true}
}

func (s *State) InsertAt(i int, v []byte, id clock.Lamport) *State {
	view := s.visible()
	if i < 0 || i > len(view) {
		panic(fmt.Sprintf("rga: insert at %d outside [0, %d]", i, len(view)))
	}
	s.checkID(id)
	delta := &State{nodes: map[clock.Lamport]node{id: {origin: insertOrigin(view, i), value: bytes.Clone(v)}}, deleted: ids{}, maxTime: id.Time}
	s.Join(delta)
	// the new node follows its origin directly, so the view only shifts
	s.view, s.valid = slices.Insert(view, i, id), true
	return delta
}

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

func insertOrigin(view []clock.Lamport, i int) clock.Lamport {
	if i == 0 {
		return clock.Lamport{}
	}
	return view[i-1]
}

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

// addNode keeps the cached view when it can: a node with an ID above all
// others is the first child of its origin and lands right after it.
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

func (s *State) conflicts(id, origin clock.Lamport, v []byte) bool {
	have, ok := s.nodes[id]
	return ok && (have.origin != origin || !bytes.Equal(have.value, v))
}

func (s *State) checkID(id clock.Lamport) {
	if id.Time <= s.maxTime {
		panic(fmt.Sprintf("rga: insert ID %v not above the largest time %d (lamport rule)", id, s.maxTime))
	}
}

func (s *State) Len() int {
	return len(s.visible())
}

func (s *State) At(i int) []byte {
	view := s.visible()
	if i < 0 || i >= len(view) {
		panic(fmt.Sprintf("rga: element %d outside [0, %d)", i, len(view)))
	}
	return bytes.Clone(s.nodes[view[i]].value)
}

func (s *State) Values() [][]byte {
	view := s.visible()
	out := make([][]byte, len(view))
	for i, id := range view {
		out[i] = bytes.Clone(s.nodes[id].value)
	}
	return out
}

func (s *State) MaxTime() uint64 {
	return s.maxTime
}

func (s *State) visible() []clock.Lamport {
	if !s.valid {
		s.view, s.valid = s.traverse(), true
	}
	return s.view
}

// traverse skips nodes whose origin has not arrived yet, with everything
// below them: an orphan stays invisible until its origin shows up.
func (s *State) traverse() []clock.Lamport {
	children := make(map[clock.Lamport][]clock.Lamport, len(s.nodes))
	for id, n := range s.nodes {
		children[n.origin] = append(children[n.origin], id)
	}
	for _, c := range children {
		// ascending, so the largest child is on top of the stack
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

func (s *State) ValueBytes() []byte {
	view := s.visible()
	var w codec.Writer
	w.Count(len(view))
	for _, id := range view {
		w.Bytes(s.nodes[id].value)
	}
	return w.Data()
}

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

func compareIDs(a, b clock.Lamport) int {
	return cmp.Or(cmp.Compare(a.Time, b.Time), cmp.Compare(a.Replica, b.Replica))
}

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
