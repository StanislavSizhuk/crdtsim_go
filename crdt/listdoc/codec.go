package listdoc

import (
	"encoding"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/ormap"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/rga"
)

func (s *State) MarshalBinary() ([]byte, error) {
	order, _ := s.order.MarshalBinary()
	fields, _ := s.fields.MarshalBinary()
	var w codec.Writer
	w.Header(uint8(crdt.KindListDoc))
	w.Bytes(order)
	w.Bytes(fields)
	return w.Data(), nil
}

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

const (
	opAddRecord    byte = 1
	opDeleteRecord byte = 2
	opEditField    byte = 3
	opMoveRecord   byte = 4
)

const minFieldDeleteSize = 6

func encodeOp(tag byte, parts, fields [][]byte) []byte {
	var w codec.Writer
	w.Byte(tag)
	for _, p := range parts {
		w.Bytes(p)
	}
	if tag == opDeleteRecord {
		w.Count(len(fields))
		for _, f := range fields {
			w.Bytes(f)
		}
	}
	return w.Data()
}

func decodeOp(body []byte) (order, fields [][]byte, err error) {
	r := codec.NewReader(body)
	part := func(u encoding.BinaryUnmarshaler) []byte {
		b := r.Bytes()
		if r.Err() == nil {
			if err := u.UnmarshalBinary(b); err != nil {
				r.Fail("part %T: %v", u, err)
			}
		}
		return b
	}
	switch tag := r.Byte(); {
	case r.Err() != nil:
	case tag == opAddRecord:
		order = [][]byte{part(&rga.InsertOp{})}
		fields = [][]byte{part(&ormap.PutOp{})}
	case tag == opDeleteRecord:
		order = [][]byte{part(&rga.DeleteOp{})}
		n := r.Count(minFieldDeleteSize)
		for i := 0; i < n && r.Err() == nil; i++ {
			fields = append(fields, part(&ormap.DeleteOp{}))
		}
	case tag == opEditField:
		fields = [][]byte{part(&ormap.PutOp{})}
	case tag == opMoveRecord:
		order = [][]byte{part(&rga.MoveOp{})}
	default:
		r.Fail("op tag %d", tag)
	}
	if err := r.Finish(); err != nil {
		return nil, nil, fmt.Errorf("listdoc: decode op: %w", err)
	}
	return order, fields, nil
}

func (o AddRecordOp) MarshalBinary() ([]byte, error) {
	ins, _ := o.Insert.MarshalBinary()
	put, _ := o.Put.MarshalBinary()
	return encodeOp(opAddRecord, [][]byte{ins, put}, nil), nil
}

func (o DeleteRecordOp) MarshalBinary() ([]byte, error) {
	del, _ := o.Delete.MarshalBinary()
	fields := make([][]byte, len(o.Fields))
	for i, f := range o.Fields {
		fields[i], _ = f.MarshalBinary()
	}
	return encodeOp(opDeleteRecord, [][]byte{del}, fields), nil
}

func (o EditFieldOp) MarshalBinary() ([]byte, error) {
	put, _ := o.Put.MarshalBinary()
	return encodeOp(opEditField, [][]byte{put}, nil), nil
}

func (o MoveRecordOp) MarshalBinary() ([]byte, error) {
	mv, _ := o.Move.MarshalBinary()
	return encodeOp(opMoveRecord, [][]byte{mv}, nil), nil
}

func (d *OpDoc) MarshalBinary() ([]byte, error) {
	order, _ := d.order.MarshalBinary()
	fields, _ := d.fields.MarshalBinary()
	var w codec.Writer
	w.Header(uint8(crdt.KindListDoc))
	w.Bytes(order)
	w.Bytes(fields)
	return w.Data(), nil
}

func (d *OpDoc) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindListDoc))
	orderBytes := r.Bytes()
	fieldsBytes := r.Bytes()
	if err := r.Finish(); err != nil {
		return fmt.Errorf("listdoc: decode op state: %w", err)
	}
	var order rga.OpList
	if err := order.UnmarshalBinary(orderBytes); err != nil {
		return fmt.Errorf("listdoc: decode order: %w", err)
	}
	var fields ormap.OpMap
	if err := fields.UnmarshalBinary(fieldsBytes); err != nil {
		return fmt.Errorf("listdoc: decode fields: %w", err)
	}
	d.order, d.fields = order, fields
	return nil
}
