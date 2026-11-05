package listdoc

import (
	"fmt"
	"slices"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/ormap"
	"github.com/StanislavSizhuk/crdtsim/crdt/rga"
)

var (
	_ crdt.OpCRDT  = (*OpDoc)(nil)
	_ crdt.Clocked = (*OpDoc)(nil)
)

// AddRecordOp inserts the record ID into the order and writes its name
// field, one event in two parts.
type AddRecordOp struct {
	Insert rga.InsertOp
	Put    ormap.PutOp
}

// DeleteRecordOp deletes one order node of a record and the field writes
// of the record its issuer had observed, one delete per field.
type DeleteRecordOp struct {
	Delete rga.DeleteOp
	Fields []ormap.DeleteOp
}

// EditFieldOp writes one field of a record.
type EditFieldOp struct {
	Put ormap.PutOp
}

// MoveRecordOp moves the record ID within the order.
type MoveRecordOp struct {
	Move rga.MoveOp
}

// OpDoc is the op-based shared list of records: the op variants of its two
// parts, an RGA of record IDs and an OR-Map of fields. Each op is the
// composition of the ops the state variant's delta is made of, so the two
// variants show the same records and fields (D3); the fields keep no
// tombstones, the order keeps its own (D4).
type OpDoc struct {
	order  rga.OpList
	fields ormap.OpMap
}

// NewOpDoc returns the empty list.
func NewOpDoc() *OpDoc {
	return &OpDoc{order: *rga.NewOpList(), fields: *ormap.NewOpMap()}
}

// AddRecord returns the encoded body of a record that becomes visible
// record pos with name v. It does not change d: the local op is applied
// through ApplyOp, like a remote one. It panics as State.AddRecord does.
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

// DeleteRecord returns the encoded body of a delete of visible record pos:
// its order node and every field write of the record held here, in field
// name order. It panics if pos is outside [0, len(Records())).
func (d *OpDoc) DeleteRecord(pos int) []byte {
	recID := string(d.order.At(pos))
	del := d.order.DeleteAt(pos)
	var fields [][]byte
	for _, f := range fieldNames {
		// Delete fails only with crdt.ErrNoop, for a field without a write.
		if b, err := d.fields.Delete(key(recID, f)); err == nil {
			fields = append(fields, b)
		}
	}
	return encodeOp(opDeleteRecord, [][]byte{del}, fields)
}

// EditField returns the encoded body of a write of v to a field of record
// recID. A field outside the closed set is an error; a record that is not
// visible returns an error wrapping crdt.ErrNoop.
func (d *OpDoc) EditField(recID, field string, v []byte, dot clock.Dot, ts clock.Lamport) ([]byte, error) {
	if !slices.Contains(fieldNames, field) {
		return nil, fmt.Errorf("listdoc: field %q is not one of %q", field, fieldNames)
	}
	if !slices.Contains(d.Records(), recID) {
		return nil, fmt.Errorf("listdoc: edit of record %s: not visible: %w", recID, crdt.ErrNoop)
	}
	return encodeOp(opEditField, [][]byte{d.fields.Put(key(recID, field), v, dot, ts)}, nil), nil
}

// MoveRecord returns the encoded body of a move of visible record from to
// visible record to. It panics as State.MoveRecord does.
func (d *OpDoc) MoveRecord(from, to int, id clock.Lamport) []byte {
	return encodeOp(opMoveRecord, [][]byte{d.order.Move(from, to, id)}, nil)
}

// ApplyOp applies one encoded record op. Every part is decoded first, so a
// body that fails to decode changes nothing; then the parts are applied to
// the order and the fields. A part that conflicts with the state, which only
// corrupt input does, is an error after the parts before it were applied.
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

// Records returns the IDs of the visible records in list order, copies
// included.
func (d *OpDoc) Records() []string {
	return records(&d.order)
}

// Field returns a copy of the value of a field of a visible record and
// whether it is set.
func (d *OpDoc) Field(recID, field string) ([]byte, bool) {
	return getField(&d.order, &d.fields, recID, field)
}

// Duplicates returns the number of extra copies of record IDs among the
// visible records (metric M8).
func (d *OpDoc) Duplicates() int {
	return duplicates(&d.order)
}

// MaxTime returns the largest Lamport time in either part. The replica
// observes it after every applied op.
func (d *OpDoc) MaxTime() uint64 {
	return max(d.order.MaxTime(), d.fields.MaxTime())
}

// ValueBytes returns the value in the same canonical form as State.
func (d *OpDoc) ValueBytes() []byte {
	return valueBytes(&d.order, &d.fields)
}

// Stats reports the sizes of d as State does: the tombstones are those of
// the order, the fields keep none.
func (d *OpDoc) Stats() crdt.Stats {
	b, _ := d.MarshalBinary()
	return stats(&d.order, &d.fields, len(b))
}
