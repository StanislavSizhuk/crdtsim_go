package lwwreg

import (
	"bytes"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

var (
	_ crdt.OpCRDT  = (*OpRegister)(nil)
	_ crdt.Clocked = (*OpRegister)(nil)
)

type SetOp struct {
	Value []byte
	TS    clock.Lamport
}

type OpRegister struct {
	s State
}

func NewOpRegister() *OpRegister {
	return &OpRegister{}
}

func (r *OpRegister) Set(v []byte, ts clock.Lamport) []byte {
	if ts.IsZero() {
		panic("lwwreg: Set with the zero timestamp")
	}
	b, _ := SetOp{Value: bytes.Clone(v), TS: ts}.MarshalBinary()
	return b
}

func (r *OpRegister) ApplyOp(body []byte) error {
	var op SetOp
	if err := op.UnmarshalBinary(body); err != nil {
		return fmt.Errorf("lwwreg: apply op: %w", err)
	}
	if op.TS == r.s.ts && !bytes.Equal(op.Value, r.s.value) {
		return fmt.Errorf("lwwreg: apply op: timestamp %v carries two values: %w", op.TS, codec.ErrCorrupt)
	}
	r.s.Join(&State{value: op.Value, ts: op.TS})
	return nil
}

func (r *OpRegister) Value() ([]byte, bool) {
	return r.s.Value()
}

func (r *OpRegister) TS() clock.Lamport {
	return r.s.ts
}

func (r *OpRegister) MaxTime() uint64 {
	return r.s.ts.Time
}

func (r *OpRegister) ValueBytes() []byte {
	return r.s.ValueBytes()
}

func (r *OpRegister) Stats() crdt.Stats {
	return r.s.Stats()
}
