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
	return s.encode(false), nil
}

// liveSize returns the length of the encoding of s without its tombstones:
// without the deleted nodes and the tombstone set (tech.md §5.3,
// TombstoneBytes). Children of deleted nodes stay, as orphans.
func (s *State) liveSize() int {
	return len(s.encode(true))
}

// encode writes s, or with liveOnly only its nodes that are not deleted
// and no tombstones.
func (s *State) encode(liveOnly bool) []byte {
	ns := sortedIDs(s.nodes)
	if liveOnly {
		ns = slices.DeleteFunc(ns, func(id clock.Lamport) bool {
			_, gone := s.deleted[id]
			return gone
		})
	}
	var w codec.Writer
	w.Header(uint8(crdt.KindRGA))
	w.Count(len(ns))
	for _, id := range ns {
		n := s.nodes[id]
		w.Lamport(id)
		w.Lamport(n.origin)
		w.Bytes(n.value)
	}
	if liveOnly {
		w.Count(0)
		return w.Data()
	}
	w.Count(len(s.deleted))
	for _, id := range sortedIDs(s.deleted) {
		w.Lamport(id)
	}
	return w.Data()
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

// Encoding of OpList: the encoding of State, which it holds.
//
// Encoding of an op body: one op tag byte, then the fields of the op.

// Op tags in the order of the Op row of tech.md §5.4.
const (
	opInsert byte = 1
	opDelete byte = 2
	opMove   byte = 3
)

// MarshalBinary encodes the body of the op: tag, ID, origin, value. It
// never fails.
func (o InsertOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opInsert)
	w.Lamport(o.ID)
	w.Lamport(o.Origin)
	w.Bytes(o.Value)
	return w.Data(), nil
}

// UnmarshalBinary replaces o with the decoded op body. An ID with time 0
// and an origin that is neither the head nor older than the ID are
// corrupt, as in the state encoding.
func (o *InsertOp) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	if tag := r.Byte(); r.Err() == nil && tag != opInsert {
		r.Fail("op tag %d, want %d", tag, opInsert)
	}
	id, origin := r.Lamport(), r.Lamport()
	v := r.Bytes()
	checkNode(r, id, origin)
	if err := r.Finish(); err != nil {
		return fmt.Errorf("rga: decode insert op: %w", err)
	}
	*o = InsertOp{ID: id, Origin: origin, Value: v}
	return nil
}

// MarshalBinary encodes the body of the op: tag, ID. It never fails.
func (o DeleteOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opDelete)
	w.Lamport(o.ID)
	return w.Data(), nil
}

// UnmarshalBinary replaces o with the decoded op body. An ID with time 0
// is corrupt.
func (o *DeleteOp) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	if tag := r.Byte(); r.Err() == nil && tag != opDelete {
		r.Fail("op tag %d, want %d", tag, opDelete)
	}
	id := r.Lamport()
	if r.Err() == nil && id.Time == 0 {
		r.Fail("deleted ID with time 0")
	}
	if err := r.Finish(); err != nil {
		return fmt.Errorf("rga: decode delete op: %w", err)
	}
	o.ID = id
	return nil
}

// MarshalBinary encodes the body of the op: tag, From, ID, origin, value.
// It never fails.
func (o MoveOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opMove)
	w.Lamport(o.From)
	w.Lamport(o.ID)
	w.Lamport(o.Origin)
	w.Bytes(o.Value)
	return w.Data(), nil
}

// UnmarshalBinary replaces o with the decoded op body. The new node is
// checked as in an InsertOp; the moved node must be older than it, since
// the move's ID was ticked after the node was seen.
func (o *MoveOp) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	if tag := r.Byte(); r.Err() == nil && tag != opMove {
		r.Fail("op tag %d, want %d", tag, opMove)
	}
	from, id, origin := r.Lamport(), r.Lamport(), r.Lamport()
	v := r.Bytes()
	checkNode(r, id, origin)
	switch {
	case r.Err() != nil:
	case from.Time == 0:
		r.Fail("moved ID with time 0")
	case from.Time >= id.Time:
		r.Fail("moved node %v not older than its new node %v", from, id)
	}
	if err := r.Finish(); err != nil {
		return fmt.Errorf("rga: decode move op: %w", err)
	}
	*o = MoveOp{From: from, ID: id, Origin: origin, Value: v}
	return nil
}

// checkNode records an error for a node no history makes: an ID with time
// 0, or an origin that is neither the head nor older than the node.
func checkNode(r *codec.Reader, id, origin clock.Lamport) {
	switch {
	case r.Err() != nil:
	case id.Time == 0:
		r.Fail("node ID with time 0")
	case origin.Time == 0 && origin.Replica != 0:
		r.Fail("origin %v with time 0 is not the head", origin)
	case origin.Time >= id.Time:
		r.Fail("origin %v not older than node %v", origin, id)
	}
}

// MarshalBinary encodes the local state of the op variant. It never fails.
func (l *OpList) MarshalBinary() ([]byte, error) {
	return l.s.MarshalBinary()
}

// UnmarshalBinary replaces l with the decoded state; on error l is
// unchanged.
func (l *OpList) UnmarshalBinary(data []byte) error {
	return l.s.UnmarshalBinary(data)
}
