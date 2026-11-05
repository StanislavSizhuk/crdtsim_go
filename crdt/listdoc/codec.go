package listdoc

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/ormap"
	"github.com/StanislavSizhuk/crdtsim/crdt/rga"
)

// Encoding of State: kind, version, then the encoded order and the encoded
// fields, each as length-prefixed bytes. Each part carries its own header,
// so it is decoded strictly by its own type.

// MarshalBinary encodes s canonically. It never fails.
func (s *State) MarshalBinary() ([]byte, error) {
	order, _ := s.order.MarshalBinary()
	fields, _ := s.fields.MarshalBinary()
	var w codec.Writer
	w.Header(uint8(crdt.KindListDoc))
	w.Bytes(order)
	w.Bytes(fields)
	return w.Data(), nil
}

// UnmarshalBinary replaces s with the decoded state. Both parts must be
// canonical encodings of reachable states of their types. On error s is
// unchanged.
func (s *State) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindListDoc))
	orderBytes := r.Bytes()
	fieldsBytes := r.Bytes()
	if err := r.Finish(); err != nil {
		return fmt.Errorf("listdoc: decode state: %w", err)
	}
	var order rga.State
	if err := order.UnmarshalBinary(orderBytes); err != nil {
		return fmt.Errorf("listdoc: decode order: %w", err)
	}
	var fields ormap.State
	if err := fields.UnmarshalBinary(fieldsBytes); err != nil {
		return fmt.Errorf("listdoc: decode fields: %w", err)
	}
	s.order, s.fields = order, fields
	return nil
}
