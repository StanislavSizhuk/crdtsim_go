package rga

import (
	"fmt"
	"maps"
	"slices"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// Encoding of State: kind, version, then the nodes as a collection of (ID,
// origin, value) by ascending ID, then the tombstones as a collection of
// IDs in ascending order. IDs are in Lamport order: time, then replica.

// minNodeSize is the smallest encoded node: an ID and an origin of two
// one-byte uvarints each, and an empty value.
const minNodeSize = 5

// MarshalBinary encodes s canonically. It never fails.
func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindRGA))
	w.Count(len(s.nodes))
	for _, id := range sortedIDs(s.nodes) {
		n := s.nodes[id]
		w.Lamport(id)
		w.Lamport(n.origin)
		w.Bytes(n.value)
	}
	w.Count(len(s.deleted))
	for _, id := range sortedIDs(s.deleted) {
		w.Lamport(id)
	}
	return w.Data(), nil
}

// UnmarshalBinary replaces s with the decoded state. Only the canonical
// encoding of a state that some history can reach is accepted: no ID with
// time 0, and every origin is the head or older than its node, since an
// insert ID is ticked after its origin was seen. That also rules out
// cycles. Orphans and tombstones without their node are valid: delta mode
// delivers them. On error s is unchanged.
func (s *State) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindRGA))
	n := r.Count(minNodeSize)
	nodes := make(map[clock.Lamport]node, n)
	var maxTime uint64
	var prev clock.Lamport
	for i := 0; i < n && r.Err() == nil; i++ {
		id := r.Lamport()
		origin := r.Lamport()
		v := r.Bytes()
		switch {
		case r.Err() != nil:
		case id.Time == 0:
			r.Fail("node ID with time 0")
		case origin.Time == 0 && origin.Replica != 0:
			r.Fail("origin %v with time 0 is not the head", origin)
		case origin.Time >= id.Time:
			r.Fail("origin %v not older than node %v", origin, id)
		case i > 0 && compareIDs(prev, id) >= 0:
			r.Fail("node IDs not strictly ascending")
		}
		nodes[id] = node{origin: origin, value: v}
		maxTime = max(maxTime, id.Time)
		prev = id
	}
	m := r.Count(2)
	deleted := make(ids, m)
	for i := 0; i < m && r.Err() == nil; i++ {
		id := r.Lamport()
		switch {
		case r.Err() != nil:
		case id.Time == 0:
			r.Fail("deleted ID with time 0")
		case i > 0 && compareIDs(prev, id) >= 0:
			r.Fail("deleted IDs not strictly ascending")
		}
		deleted[id] = struct{}{}
		maxTime = max(maxTime, id.Time)
		prev = id
	}
	if err := r.Finish(); err != nil {
		return fmt.Errorf("rga: decode state: %w", err)
	}
	*s = State{nodes: nodes, deleted: deleted, maxTime: maxTime}
	return nil
}

// sortedIDs returns the IDs of a map in canonical order.
func sortedIDs[V any](m map[clock.Lamport]V) []clock.Lamport {
	return slices.SortedFunc(maps.Keys(m), compareIDs)
}
