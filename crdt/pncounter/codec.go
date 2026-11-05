package pncounter

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// Encoding of State: kind, version, then P and N, each as a version vector
// (count, then replica and value pairs sorted by replica, values non-zero).

// MarshalBinary encodes s canonically. It never fails.
func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindPNCounter))
	w.VersionVector(s.p)
	w.VersionVector(s.n)
	return w.Data(), nil
}

// UnmarshalBinary replaces s with the decoded state. Only the canonical
// encoding is accepted; on error s is unchanged.
func (s *State) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindPNCounter))
	p := r.VersionVector()
	n := r.VersionVector()
	if err := r.Finish(); err != nil {
		return fmt.Errorf("pncounter: decode state: %w", err)
	}
	s.p, s.n = p, n
	return nil
}

// Encoding of OpCounter: kind, version, then the value as a varint.
//
// Encoding of an op body: one op tag byte, then the fields of the op.

// opAdd tags the body of an AddOp.
const opAdd byte = 1

// MarshalBinary encodes the body of the op. It never fails.
func (o AddOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opAdd)
	w.Varint(o.Delta)
	return w.Data(), nil
}

// UnmarshalBinary replaces o with the decoded op body.
func (o *AddOp) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	if tag := r.Byte(); r.Err() == nil && tag != opAdd {
		r.Fail("op tag %d, want %d", tag, opAdd)
	}
	d := r.Varint()
	if err := r.Finish(); err != nil {
		return fmt.Errorf("pncounter: decode op: %w", err)
	}
	o.Delta = d
	return nil
}

// MarshalBinary encodes the local state of the op variant. It never fails.
func (c *OpCounter) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindPNCounter))
	w.Varint(c.value)
	return w.Data(), nil
}

// UnmarshalBinary replaces c with the decoded state.
func (c *OpCounter) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindPNCounter))
	v := r.Varint()
	if err := r.Finish(); err != nil {
		return fmt.Errorf("pncounter: decode op state: %w", err)
	}
	c.value = v
	return nil
}
