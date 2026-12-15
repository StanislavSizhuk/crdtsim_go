package pncounter

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindPNCounter))
	w.VersionVector(s.p)
	w.VersionVector(s.n)
	return w.Data(), nil
}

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

const opAdd byte = 1

func (o AddOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opAdd)
	w.Varint(o.Delta)
	return w.Data(), nil
}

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

func (c *OpCounter) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindPNCounter))
	w.Varint(c.value)
	return w.Data(), nil
}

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
