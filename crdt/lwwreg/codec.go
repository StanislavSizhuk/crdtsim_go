package lwwreg

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindLWWRegister))
	w.Lamport(s.ts)
	w.Bytes(s.value)
	return w.Data(), nil
}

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

const opSet byte = 1

func (o SetOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opSet)
	w.Lamport(o.TS)
	w.Bytes(o.Value)
	return w.Data(), nil
}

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

func (r *OpRegister) MarshalBinary() ([]byte, error) {
	return r.s.MarshalBinary()
}

func (r *OpRegister) UnmarshalBinary(data []byte) error {
	return r.s.UnmarshalBinary(data)
}
