package rga

import (
	"fmt"
	"maps"
	"slices"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

const minNodeSize = 5

func (s *State) MarshalBinary() ([]byte, error) {
	return s.encode(false), nil
}

func (s *State) liveSize() int {
	return len(s.encode(true))
}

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

func sortedIDs[V any](m map[clock.Lamport]V) []clock.Lamport {
	return slices.SortedFunc(maps.Keys(m), compareIDs)
}

const (
	opInsert byte = 1
	opDelete byte = 2
	opMove   byte = 3
)

func (o InsertOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opInsert)
	w.Lamport(o.ID)
	w.Lamport(o.Origin)
	w.Bytes(o.Value)
	return w.Data(), nil
}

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

func (o DeleteOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opDelete)
	w.Lamport(o.ID)
	return w.Data(), nil
}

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

func (o MoveOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opMove)
	w.Lamport(o.From)
	w.Lamport(o.ID)
	w.Lamport(o.Origin)
	w.Bytes(o.Value)
	return w.Data(), nil
}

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

func (l *OpList) MarshalBinary() ([]byte, error) {
	return l.s.MarshalBinary()
}

func (l *OpList) UnmarshalBinary(data []byte) error {
	return l.s.UnmarshalBinary(data)
}
