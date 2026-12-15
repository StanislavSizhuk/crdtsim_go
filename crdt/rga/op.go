package rga

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

var (
	_ crdt.OpCRDT  = (*OpList)(nil)
	_ crdt.Clocked = (*OpList)(nil)
)

type InsertOp struct {
	ID, Origin clock.Lamport
	Value      []byte
}

type DeleteOp struct {
	ID clock.Lamport
}

type MoveOp struct {
	From, ID, Origin clock.Lamport
	Value            []byte
}

type OpList struct {
	s State
}

func NewOpList() *OpList {
	return &OpList{s: *New()}
}

func (l *OpList) InsertAt(i int, v []byte, id clock.Lamport) []byte {
	view := l.s.visible()
	if i < 0 || i > len(view) {
		panic(fmt.Sprintf("rga: insert at %d outside [0, %d]", i, len(view)))
	}
	l.s.checkID(id)
	b, _ := InsertOp{ID: id, Origin: insertOrigin(view, i), Value: v}.MarshalBinary()
	return b
}

func (l *OpList) DeleteAt(i int) []byte {
	view := l.s.visible()
	if i < 0 || i >= len(view) {
		panic(fmt.Sprintf("rga: delete at %d outside [0, %d)", i, len(view)))
	}
	b, _ := DeleteOp{ID: view[i]}.MarshalBinary()
	return b
}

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

func (l *OpList) Len() int {
	return l.s.Len()
}

func (l *OpList) At(i int) []byte {
	return l.s.At(i)
}

func (l *OpList) Values() [][]byte {
	return l.s.Values()
}

func (l *OpList) MaxTime() uint64 {
	return l.s.maxTime
}

func (l *OpList) ValueBytes() []byte {
	return l.s.ValueBytes()
}

func (l *OpList) Stats() crdt.Stats {
	return l.s.Stats()
}
