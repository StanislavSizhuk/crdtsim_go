package baseline

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

var _ crdt.Lattice[*LWWDoc] = (*LWWDoc)(nil)

// Granularity is the unit the baseline resolves conflicts on.
type Granularity uint8

// Granularities of tech.md §9.
const (
	// Document makes the whole list one LWW value: any two concurrent
	// changes conflict.
	Document Granularity = iota + 1
	// Record makes every record, all its fields and its order key, one LWW
	// value: concurrent changes of one record conflict.
	Record
)

// ParseGranularity returns the granularity with the config name "document"
// or "record".
func ParseGranularity(name string) (Granularity, error) {
	switch name {
	case "document":
		return Document, nil
	case "record":
		return Record, nil
	}
	return 0, fmt.Errorf("baseline: unknown granularity %q", name)
}

// String returns the config name of g.
func (g Granularity) String() string {
	switch g {
	case Document:
		return "document"
	case Record:
		return "record"
	}
	return "Granularity(" + strconv.Itoa(int(g)) + ")"
}

// TS is the physical timestamp of a write: the reading of the writing
// device's skewed clock, then the dot of the write. The dot orders the
// writes of one device in one millisecond, the later one last, and makes
// every TS unique. A TS with a zero dot counter is the bottom.
type TS struct {
	Phys int64     // op.At plus the device's clock skew, ms; may be negative
	Dot  clock.Dot // Counter 0 only in the bottom state
}

// Less orders timestamps: the bottom timestamp (a zero dot counter) before
// every write, which a skewed clock may stamp with a negative Phys; writes
// by Phys, then by Dot.Replica, then Dot.Counter.
func (a TS) Less(b TS) bool {
	if a.Dot.Counter == 0 || b.Dot.Counter == 0 {
		return a.Dot.Counter == 0 && b.Dot.Counter != 0
	}
	return cmp.Or(
		cmp.Compare(a.Phys, b.Phys),
		cmp.Compare(a.Dot.Replica, b.Dot.Replica),
		cmp.Compare(a.Dot.Counter, b.Dot.Counter),
	) < 0
}

// fieldNames is the closed set of record fields of ListDoc (tech.md §5.4)
// in ascending order, the order of the fields in the encoding and the value.
var fieldNames = []string{"name", "note", "qty", "status"}

// fields maps field names to values.
type fields = map[string][]byte

// docRecord is one record of a Document list.
type docRecord struct {
	id     string
	fields fields
}

// entry is the LWW value of one record in Record granularity. A deleted
// entry is a tombstone and has no key and no fields.
type entry struct {
	ts      TS
	deleted bool
	key     float64
	fields  fields
}

// LWWDoc is the naive last-writer-wins list of records (tech.md §9): the
// same records and fields as ListDoc, but every conflict is resolved by
// the larger physical timestamp, at the granularity chosen by New. It is a
// lattice, so it converges, but a write whose timestamp is below the value
// it replaces is lost, also on the device that made it. Use New: the zero
// value has no granularity.
type LWWDoc struct {
	gran Granularity
	// Document: the timestamp of the last write and the list.
	ts   TS
	recs []docRecord
	// Record: one LWW entry per record ever added.
	entries map[string]entry
}

// New returns the empty list of granularity g. It panics on an unknown
// granularity.
func New(g Granularity) *LWWDoc {
	switch g {
	case Document:
		return &LWWDoc{gran: g}
	case Record:
		return &LWWDoc{gran: g, entries: map[string]entry{}}
	}
	panic(fmt.Sprintf("baseline: unknown granularity %d", g))
}

// Granularity returns the granularity of d.
func (d *LWWDoc) Granularity() Granularity {
	return d.gran
}

// recordID returns the ID of the record created by the write with dot dt,
// in the ListDoc form "r<replica>.<counter>".
func recordID(dt clock.Dot) string {
	return "r" + strconv.FormatUint(uint64(dt.Replica), 10) + "." + strconv.FormatUint(dt.Counter, 10)
}

func checkTS(ts TS) {
	if ts.Dot.Counter == 0 {
		panic("baseline: write with a zero dot counter")
	}
}

func checkIndex(op string, i, n int) {
	if i < 0 || i >= n {
		panic(fmt.Sprintf("baseline: %s index %d out of range [0, %d)", op, i, n))
	}
}

// AddRecord creates a record that becomes visible record pos and sets its
// name field to v, and returns the delta. The record ID comes from ts.Dot.
// It panics if pos is outside [0, len(Records())] or ts has a zero dot
// counter.
func (d *LWWDoc) AddRecord(pos int, v []byte, ts TS) *LWWDoc {
	checkTS(ts)
	ids := d.Records()
	checkIndex("AddRecord", pos, len(ids)+1)
	id, f := recordID(ts.Dot), fields{"name": bytes.Clone(v)}
	if d.gran == Document {
		return d.apply(&LWWDoc{gran: Document, ts: ts, recs: slices.Insert(d.cloneRecs(), pos, docRecord{id, f})})
	}
	return d.apply(d.entryDelta(id, entry{ts: ts, key: d.keyAt(ids, pos), fields: f}))
}

// DeleteRecord deletes visible record pos and returns the delta. It panics
// if pos is outside [0, len(Records())) or ts has a zero dot counter.
func (d *LWWDoc) DeleteRecord(pos int, ts TS) *LWWDoc {
	checkTS(ts)
	ids := d.Records()
	checkIndex("DeleteRecord", pos, len(ids))
	if d.gran == Document {
		return d.apply(&LWWDoc{gran: Document, ts: ts, recs: slices.Delete(d.cloneRecs(), pos, pos+1)})
	}
	return d.apply(d.entryDelta(ids[pos], entry{ts: ts, deleted: true}))
}

// EditField writes v to the field of record recID and returns the delta,
// which rewrites the whole list (Document) or the whole record (Record). A
// field outside the closed set is an error; a record that is not visible
// returns an error wrapping crdt.ErrNoop. On error d is unchanged. It
// panics if ts has a zero dot counter.
func (d *LWWDoc) EditField(recID, field string, v []byte, ts TS) (*LWWDoc, error) {
	checkTS(ts)
	if !slices.Contains(fieldNames, field) {
		return nil, fmt.Errorf("baseline: field %q is not one of %q", field, fieldNames)
	}
	if d.gran == Document {
		i := slices.IndexFunc(d.recs, func(r docRecord) bool { return r.id == recID })
		if i < 0 {
			return nil, fmt.Errorf("baseline: edit of record %s: not visible: %w", recID, crdt.ErrNoop)
		}
		recs := d.cloneRecs()
		recs[i].fields[field] = bytes.Clone(v)
		return d.apply(&LWWDoc{gran: Document, ts: ts, recs: recs}), nil
	}
	e, ok := d.entries[recID]
	if !ok || e.deleted {
		return nil, fmt.Errorf("baseline: edit of record %s: not visible: %w", recID, crdt.ErrNoop)
	}
	e = e.clone()
	e.ts, e.fields[field] = ts, bytes.Clone(v)
	return d.apply(d.entryDelta(recID, e)), nil
}

// MoveRecord moves visible record from so that it becomes visible record
// to, and returns the delta. In Record granularity the move gives the
// record a new order key, which rewrites the whole record. It panics if
// from or to is outside [0, len(Records())) or ts has a zero dot counter.
func (d *LWWDoc) MoveRecord(from, to int, ts TS) *LWWDoc {
	checkTS(ts)
	ids := d.Records()
	checkIndex("MoveRecord from", from, len(ids))
	checkIndex("MoveRecord to", to, len(ids))
	if d.gran == Document {
		recs := d.cloneRecs()
		r := recs[from]
		recs = slices.Insert(slices.Delete(recs, from, from+1), to, r)
		return d.apply(&LWWDoc{gran: Document, ts: ts, recs: recs})
	}
	id := ids[from]
	e := d.entries[id].clone()
	e.ts, e.key = ts, d.keyAt(slices.Delete(ids, from, from+1), to)
	return d.apply(d.entryDelta(id, e))
}

// apply joins delta into d and returns it, so a mutator's result is
// d ⊔ delta (T5) and never below d (T4).
func (d *LWWDoc) apply(delta *LWWDoc) *LWWDoc {
	d.Join(delta)
	return delta
}

func (d *LWWDoc) entryDelta(id string, e entry) *LWWDoc {
	return &LWWDoc{gran: Record, entries: map[string]entry{id: e}}
}

// keyAt returns the order key of a record placed at index i of the visible
// list ids, which does not hold it: between its neighbours, or one past
// the end. Halving can run out of precision; ties then go by ID.
func (d *LWWDoc) keyAt(ids []string, i int) float64 {
	switch {
	case len(ids) == 0:
		return 0
	case i == 0:
		return d.entries[ids[0]].key - 1
	case i == len(ids):
		return d.entries[ids[i-1]].key + 1
	}
	return (d.entries[ids[i-1]].key + d.entries[ids[i]].key) / 2
}

// Records returns the IDs of the visible records in list order.
func (d *LWWDoc) Records() []string {
	if d.gran == Document {
		ids := make([]string, len(d.recs))
		for i, r := range d.recs {
			ids[i] = r.id
		}
		return ids
	}
	var ids []string
	for id, e := range d.entries {
		if !e.deleted {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b string) int {
		return cmp.Or(cmp.Compare(d.entries[a].key, d.entries[b].key), cmp.Compare(a, b))
	})
	return ids
}

// visibleFields returns the fields of a visible record, or nil.
func (d *LWWDoc) visibleFields(recID string) fields {
	if d.gran == Document {
		if i := slices.IndexFunc(d.recs, func(r docRecord) bool { return r.id == recID }); i >= 0 {
			return d.recs[i].fields
		}
		return nil
	}
	if e, ok := d.entries[recID]; ok && !e.deleted {
		return e.fields
	}
	return nil
}

// Field returns a copy of the value of a field of a visible record and
// whether it is set.
func (d *LWWDoc) Field(recID, field string) ([]byte, bool) {
	v, ok := d.visibleFields(recID)[field]
	return bytes.Clone(v), ok
}

// Join merges other into d: the larger timestamp wins, for the whole list
// (Document) or per record (Record). It panics if the granularities differ
// or two different writes carry one timestamp, which unique dots rule out.
func (d *LWWDoc) Join(other *LWWDoc) {
	if d.gran != other.gran {
		panic(fmt.Sprintf("baseline: join of %v and %v", d.gran, other.gran))
	}
	if d.gran == Document {
		switch {
		case d.ts.Less(other.ts):
			d.ts, d.recs = other.ts, other.cloneRecs()
		case d.ts == other.ts && !equalRecs(d.recs, other.recs):
			panic(fmt.Sprintf("baseline: two lists with timestamp %+v", d.ts))
		}
		return
	}
	for id, oe := range other.entries {
		e, ok := d.entries[id]
		switch {
		case !ok || e.ts.Less(oe.ts):
			d.entries[id] = oe.clone()
		case e.ts == oe.ts && !e.equal(oe):
			panic(fmt.Sprintf("baseline: two values of record %s with timestamp %+v", id, e.ts))
		}
	}
}

// Leq reports whether d ⊑ other: an older list (Document), or every record
// of d in other with a timestamp at least as large (Record).
func (d *LWWDoc) Leq(other *LWWDoc) bool {
	if d.gran != other.gran {
		panic(fmt.Sprintf("baseline: order of %v and %v", d.gran, other.gran))
	}
	if d.gran == Document {
		return !other.ts.Less(d.ts)
	}
	for id, e := range d.entries {
		oe, ok := other.entries[id]
		if !ok || oe.ts.Less(e.ts) {
			return false
		}
	}
	return true
}

// Clone returns a deep copy of d.
func (d *LWWDoc) Clone() *LWWDoc {
	c := &LWWDoc{gran: d.gran, ts: d.ts, recs: d.cloneRecs()}
	if d.entries != nil {
		c.entries = make(map[string]entry, len(d.entries))
		for id, e := range d.entries {
			c.entries[id] = e.clone()
		}
	}
	return c
}

func (d *LWWDoc) cloneRecs() []docRecord {
	if d.recs == nil {
		return nil
	}
	recs := make([]docRecord, len(d.recs))
	for i, r := range d.recs {
		recs[i] = docRecord{id: r.id, fields: cloneFields(r.fields)}
	}
	return recs
}

func (e entry) clone() entry {
	e.fields = cloneFields(e.fields)
	return e
}

func (e entry) equal(o entry) bool {
	return e.ts == o.ts && e.deleted == o.deleted && e.key == o.key && equalFields(e.fields, o.fields)
}

func cloneFields(f fields) fields {
	if f == nil {
		return nil
	}
	c := make(fields, len(f))
	for k, v := range f {
		c[k] = bytes.Clone(v)
	}
	return c
}

func equalFields(a, b fields) bool {
	return maps.EqualFunc(a, b, bytes.Equal)
}

func equalRecs(a, b []docRecord) bool {
	return slices.EqualFunc(a, b, func(x, y docRecord) bool { return x.id == y.id && equalFields(x.fields, y.fields) })
}

// ValueBytes returns the visible records in list order, each with its set
// fields by ascending name: the ListDoc layout of tech.md §5.4, so the
// oracle check and metrics M7 and M8 read the baseline as they read ListDoc.
func (d *LWWDoc) ValueBytes() []byte {
	ids := d.Records()
	var w codec.Writer
	w.Count(len(ids))
	for _, id := range ids {
		w.Text(id)
		writeFields(&w, d.visibleFields(id))
	}
	return w.Data()
}

// Stats reports the sizes of d. A live element is a visible record, its
// field values are the payload; record IDs, timestamps and keys are
// metadata. In Record granularity every deleted record is a tombstone.
func (d *LWWDoc) Stats() crdt.Stats {
	b, _ := d.MarshalBinary()
	ids := d.Records()
	st := crdt.Stats{Live: len(ids), StateBytes: len(b)}
	for _, id := range ids {
		for _, v := range d.visibleFields(id) {
			st.PayloadBytes += len(v)
		}
	}
	if d.gran == Record {
		for _, e := range d.entries {
			if e.deleted {
				st.Tombstones++
			}
		}
		st.TombstoneBytes = len(b) - len(d.encode(true))
	}
	return st
}
