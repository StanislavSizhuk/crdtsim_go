package gcounter

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

const opInc byte = 1

func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindGCounter))
	w.VersionVector(s.counts)
	return w.Data(), nil
}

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

func (o IncOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opInc)
	w.Uvarint(o.N)
	return w.Data(), nil
}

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

func (c *OpCounter) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindGCounter))
	w.Uvarint(c.value)
	return w.Data(), nil
}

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
