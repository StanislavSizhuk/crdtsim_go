package gcounter

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// Encoding of State: kind, version, then the entries as a version vector
// (count, then replica and value pairs sorted by replica, values non-zero).
//
// Encoding of OpCounter: kind, version, then the value as a uvarint.
//
// Encoding of an op body: one op tag byte, then the fields of the op.

// opInc tags the body of an IncOp. A tag keeps bodies of different op types
// apart once a type has more than one.
const opInc byte = 1

// MarshalBinary encodes s canonically. It never fails.
func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindGCounter))
	w.VersionVector(s.counts)
	return w.Data(), nil
}

// UnmarshalBinary replaces s with the decoded state. Only the canonical
// encoding is accepted.
func (s *State) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindGCounter))
	counts := r.VersionVector()
	if err := r.Finish(); err != nil {
		return fmt.Errorf("gcounter: decode state: %w", err)
	}
	s.counts = counts
	return nil
}

// MarshalBinary encodes the body of the op. It never fails.
func (o IncOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opInc)
	w.Uvarint(o.N)
	return w.Data(), nil
}

// UnmarshalBinary replaces o with the decoded op body.
func (o *IncOp) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	if tag := r.Byte(); r.Err() == nil && tag != opInc {
		r.Fail("op tag %d, want %d", tag, opInc)
	}
	n := r.Uvarint()
	if err := r.Finish(); err != nil {
		return fmt.Errorf("gcounter: decode op: %w", err)
	}
	o.N = n
	return nil
}

// MarshalBinary encodes the local state of the op variant. It never fails.
func (c *OpCounter) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindGCounter))
	w.Uvarint(c.value)
	return w.Data(), nil
}

// UnmarshalBinary replaces c with the decoded state.
func (c *OpCounter) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindGCounter))
	v := r.Uvarint()
	if err := r.Finish(); err != nil {
		return fmt.Errorf("gcounter: decode op state: %w", err)
	}
	c.value = v
	return nil
}
