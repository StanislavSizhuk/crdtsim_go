package rga

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

var (
	_ crdt.OpCRDT  = (*OpList)(nil)
	_ crdt.Clocked = (*OpList)(nil)
)

// InsertOp adds the node ID with Value right after Origin, the zero Lamport
// being the head.
type InsertOp struct {
	ID, Origin clock.Lamport
	Value      []byte
}

// DeleteOp marks node ID as deleted; the node stays as an anchor.
type DeleteOp struct {
	ID clock.Lamport
}

// MoveOp deletes node From and inserts its Value again as node ID after
// Origin: the delete and the insert of one move, applied together as the
// state variant joins them as one delta (D6).
type MoveOp struct {
	From, ID, Origin clock.Lamport
	Value            []byte
}

// OpList is the op-based RGA. Its ops add a node, a tombstone or both, the
// same parts the state variant joins, so it holds a State: tombstones stay
// in op mode too, as anchors for later inserts (D4).
type OpList struct {
	s State
}

// NewOpList returns the empty list.
func NewOpList() *OpList {
	return &OpList{s: *New()}
}

// InsertAt returns the encoded body of an insert of v that becomes visible
// element i. It does not change l: the local op is applied through
// ApplyOp, like a remote one. It panics as State.InsertAt does.
func (l *OpList) InsertAt(i int, v []byte, id clock.Lamport) []byte {
	view := l.s.visible()
	if i < 0 || i > len(view) {
		panic(fmt.Sprintf("rga: insert at %d outside [0, %d]", i, len(view)))
	}
	l.s.checkID(id)
	b, _ := InsertOp{ID: id, Origin: insertOrigin(view, i), Value: v}.MarshalBinary()
	return b
}

// DeleteAt returns the encoded body of a delete of visible element i. It
// panics if i is outside [0, Len()).
func (l *OpList) DeleteAt(i int) []byte {
	view := l.s.visible()
	if i < 0 || i >= len(view) {
		panic(fmt.Sprintf("rga: delete at %d outside [0, %d)", i, len(view)))
	}
	b, _ := DeleteOp{ID: view[i]}.MarshalBinary()
	return b
}

// Move returns the encoded body of a move of visible element from so that
// it becomes visible element to. It panics as State.Move does.
func (l *OpList) Move(from, to int, id clock.Lamport) []byte {
	view := l.s.visible()
	if from < 0 || from >= len(view) || to < 0 || to >= len(view) {
		panic(fmt.Sprintf("rga: move from %d to %d outside [0, %d)", from, to, len(view)))
	}
	l.s.checkID(id)
	moved := view[from]
	b, _ := MoveOp{From: moved, ID: id, Origin: moveOrigin(view, from, to), Value: l.s.nodes[moved].value}.MarshalBinary()
	return b
}

// ApplyOp applies one encoded InsertOp, DeleteOp or MoveOp. An ID that
// already names a different node is corrupt. A body that fails changes
// nothing.
func (l *OpList) ApplyOp(body []byte) error {
	var tag byte
	if len(body) > 0 {
		tag = body[0]
	}
	switch tag {
	case opDelete:
		var op DeleteOp
		if err := op.UnmarshalBinary(body); err != nil {
			return fmt.Errorf("rga: apply op: %w", err)
		}
		l.s.addTombstone(op.ID)
	case opMove:
		var op MoveOp
		if err := op.UnmarshalBinary(body); err != nil {
			return fmt.Errorf("rga: apply op: %w", err)
		}
		if err := l.check(op.ID, op.Origin, op.Value); err != nil {
			return err
		}
		l.s.addTombstone(op.From)
		l.s.addNode(op.ID, op.Origin, op.Value)
	default:
		var op InsertOp
		if err := op.UnmarshalBinary(body); err != nil {
			return fmt.Errorf("rga: apply op: %w", err)
		}
		if err := l.check(op.ID, op.Origin, op.Value); err != nil {
			return err
		}
		l.s.addNode(op.ID, op.Origin, op.Value)
	}
	return nil
}

func (l *OpList) check(id, origin clock.Lamport, v []byte) error {
	if l.s.conflicts(id, origin, v) {
		return fmt.Errorf("rga: apply op: ID %v names two different nodes: %w", id, codec.ErrCorrupt)
	}
	return nil
}

// Len returns the number of visible elements.
func (l *OpList) Len() int {
	return l.s.Len()
}

// At returns a copy of the value of visible element i. It panics if i is
// outside [0, Len()).
func (l *OpList) At(i int) []byte {
	return l.s.At(i)
}

// Values returns copies of the visible values in list order.
func (l *OpList) Values() [][]byte {
	return l.s.Values()
}

// MaxTime returns the largest Lamport time of any ID in l. The replica
// moves its clock past it after every applied op, so its next insert ID is
// above all of them (tech.md §5.4).
func (l *OpList) MaxTime() uint64 {
	return l.s.maxTime
}

// ValueBytes returns the value in the same canonical form as State.
func (l *OpList) ValueBytes() []byte {
	return l.s.ValueBytes()
}

// Stats reports the same sizes as State: the op variant holds the same
// nodes and tombstones.
func (l *OpList) Stats() crdt.Stats {
	return l.s.Stats()
}
