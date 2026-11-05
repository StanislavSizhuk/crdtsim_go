package lwwreg

import (
	"bytes"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

var (
	_ crdt.OpCRDT  = (*OpRegister)(nil)
	_ crdt.Clocked = (*OpRegister)(nil)
)

// SetOp is the op of the op-based register: a write of Value with
// timestamp TS. Its effect is the join with the state {Value, TS}, so
// concurrent writes commute: the larger timestamp wins in either order.
type SetOp struct {
	Value []byte
	TS    clock.Lamport
}

// OpRegister is the op-based LWW-Register. A write keeps nothing but the
// value and timestamp, so it holds the same state as the lattice variant.
type OpRegister struct {
	s State
}

// NewOpRegister returns the unset register.
func NewOpRegister() *OpRegister {
	return &OpRegister{}
}

// Set returns the encoded body of SetOp{v, ts}. It does not change r: the
// local op is applied through ApplyOp, like a remote one. Like State.Set it
// panics on the zero timestamp, and it copies v.
func (r *OpRegister) Set(v []byte, ts clock.Lamport) []byte {
	if ts.IsZero() {
		panic("lwwreg: Set with the zero timestamp")
	}
	b, _ := SetOp{Value: bytes.Clone(v), TS: ts}.MarshalBinary()
	return b
}

// ApplyOp applies one encoded SetOp: the write is kept if its timestamp is
// larger. A timestamp is unique per event, so the same timestamp with
// another value is corrupt input, not a write to order.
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

// Value returns a copy of the value and whether the register is set.
func (r *OpRegister) Value() ([]byte, bool) {
	return r.s.Value()
}

// TS returns the timestamp of the current value, zero while unset.
func (r *OpRegister) TS() clock.Lamport {
	return r.s.ts
}

// MaxTime returns the Lamport time of the current value. The replica moves
// its clock past it after every applied op, so its next write wins.
func (r *OpRegister) MaxTime() uint64 {
	return r.s.ts.Time
}

// ValueBytes returns the value in the same canonical form as State.
func (r *OpRegister) ValueBytes() []byte {
	return r.s.ValueBytes()
}

// Stats reports the same sizes as State: the op variant holds the same
// state.
func (r *OpRegister) Stats() crdt.Stats {
	return r.s.Stats()
}
