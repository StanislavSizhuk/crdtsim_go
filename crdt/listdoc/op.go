package listdoc

import (
	"fmt"
	"slices"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/ormap"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/rga"
)

var (
	_ crdt.OpCRDT  = (*OpDoc)(nil)
	_ crdt.Clocked = (*OpDoc)(nil)
)

type AddRecordOp struct {
	Insert rga.InsertOp
	Put    ormap.PutOp
}

type DeleteRecordOp struct {
	Delete rga.DeleteOp
	Fields []ormap.DeleteOp
}

type EditFieldOp struct {
	Put ormap.PutOp
}

type MoveRecordOp struct {
	Move rga.MoveOp
}

type OpDoc struct {
	order  rga.OpList
	fields ormap.OpMap
}

func NewOpDoc() *OpDoc {
	return &OpDoc{order: *rga.NewOpList(), fields: *ormap.NewOpMap()}
}

func (d *OpDoc) AddRecord(pos int, v []byte, dot clock.Dot, ts clock.Lamport) []byte {
	if dot.Counter == 0 {
		panic("listdoc: AddRecord with a zero dot counter")
	}
	recID := RecordID(dot)
	return encodeOp(opAddRecord, [][]byte{
		d.order.InsertAt(pos, []byte(recID), ts),
		d.fields.Put(key(recID, "name"), v, dot, ts),
	}, nil)
}

func (d *OpDoc) DeleteRecord(pos int) []byte {
	recID := string(d.order.At(pos))
	del := d.order.DeleteAt(pos)
	var fields [][]byte
	for _, f := range fieldNames {
		// delete fails only with crdt.ErrNoop, for a field without a write
		if b, err := d.fields.Delete(key(recID, f)); err == nil {
			fields = append(fields, b)
		}
	}
	return encodeOp(opDeleteRecord, [][]byte{del}, fields)
}

func (d *OpDoc) EditField(recID, field string, v []byte, dot clock.Dot, ts clock.Lamport) ([]byte, error) {
	if !slices.Contains(fieldNames, field) {
		return nil, fmt.Errorf("listdoc: field %q is not one of %q", field, fieldNames)
	}
	if !slices.Contains(d.Records(), recID) {
		return nil, fmt.Errorf("listdoc: edit of record %s: not visible: %w", recID, crdt.ErrNoop)
	}
	return encodeOp(opEditField, [][]byte{d.fields.Put(key(recID, field), v, dot, ts)}, nil), nil
}

func (d *OpDoc) MoveRecord(from, to int, id clock.Lamport) []byte {
	return encodeOp(opMoveRecord, [][]byte{d.order.Move(from, to, id)}, nil)
}

func (d *OpDoc) ApplyOp(body []byte) error {
	order, fields, err := decodeOp(body)
	if err != nil {
		return fmt.Errorf("listdoc: apply op: %w", err)
	}
	for _, b := range order {
		if err := d.order.ApplyOp(b); err != nil {
			return fmt.Errorf("listdoc: apply op: %w", err)
		}
	}
	for _, b := range fields {
		if err := d.fields.ApplyOp(b); err != nil {
			return fmt.Errorf("listdoc: apply op: %w", err)
		}
	}
	return nil
}

func (d *OpDoc) Records() []string {
	return records(&d.order)
}

func (d *OpDoc) Field(recID, field string) ([]byte, bool) {
	return getField(&d.order, &d.fields, recID, field)
}

func (d *OpDoc) Duplicates() int {
	return duplicates(&d.order)
}

func (d *OpDoc) MaxTime() uint64 {
	return max(d.order.MaxTime(), d.fields.MaxTime())
}

func (d *OpDoc) ValueBytes() []byte {
	return valueBytes(&d.order, &d.fields)
}

func (d *OpDoc) Stats() crdt.Stats {
	b, _ := d.MarshalBinary()
	return stats(&d.order, &d.fields, len(b))
}
