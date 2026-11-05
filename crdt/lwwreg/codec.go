package lwwreg

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// Encoding of State: kind, version, the timestamp as a Lamport, then the
// value as length-prefixed bytes. Time 0 appears only in the unset register:
// zero timestamp and empty value.

// MarshalBinary encodes s canonically. It never fails.
func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindLWWRegister))
	w.Lamport(s.ts)
	w.Bytes(s.value)
	return w.Data(), nil
}

// UnmarshalBinary replaces s with the decoded state. Only the canonical
// encoding is accepted; on error s is unchanged.
func (s *State) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindLWWRegister))
	ts := r.Lamport()
	value := r.Bytes()
	if r.Err() == nil && ts.Time == 0 && (ts.Replica != 0 || len(value) > 0) {
		r.Fail("time 0 outside the unset register")
	}
	if err := r.Finish(); err != nil {
		return fmt.Errorf("lwwreg: decode state: %w", err)
	}
	s.value, s.ts = value, ts
	return nil
}

// Encoding of OpRegister: the encoding of State, which it holds.
//
// Encoding of an op body: one op tag byte, then the fields of the op.

// opSet tags the body of a SetOp.
const opSet byte = 1

// MarshalBinary encodes the body of the op: tag, the timestamp, then the
// value as length-prefixed bytes. It never fails.
func (o SetOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opSet)
	w.Lamport(o.TS)
	w.Bytes(o.Value)
	return w.Data(), nil
}

// UnmarshalBinary replaces o with the decoded op body. A write with time 0
// is corrupt: only the unset register has it.
func (o *SetOp) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	if tag := r.Byte(); r.Err() == nil && tag != opSet {
		r.Fail("op tag %d, want %d", tag, opSet)
	}
	ts := r.Lamport()
	value := r.Bytes()
	if r.Err() == nil && ts.Time == 0 {
		r.Fail("write with time 0")
	}
	if err := r.Finish(); err != nil {
		return fmt.Errorf("lwwreg: decode op: %w", err)
	}
	o.Value, o.TS = value, ts
	return nil
}

// MarshalBinary encodes the local state of the op variant. It never fails.
func (r *OpRegister) MarshalBinary() ([]byte, error) {
	return r.s.MarshalBinary()
}

// UnmarshalBinary replaces r with the decoded state; on error r is
// unchanged.
func (r *OpRegister) UnmarshalBinary(data []byte) error {
	return r.s.UnmarshalBinary(data)
}
