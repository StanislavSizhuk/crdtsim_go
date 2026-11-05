package baseline

import (
	"fmt"
	"math"
	"slices"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// Encoding of LWWDoc (tech.md §9): kind, version, the granularity byte,
// then
//   - Document: the timestamp (varint Phys, dot), then the records in list
//     order, each its ID and its fields;
//   - Record: the entries by ascending ID, each its ID, timestamp and a
//     deleted flag, then for a live entry the order key as the uvarint of
//     its IEEE bits and its fields.
//
// Fields are a collection of (name, value) by ascending name.

// MarshalBinary encodes d canonically. It never fails.
func (d *LWWDoc) MarshalBinary() ([]byte, error) {
	return d.encode(false), nil
}

// encode writes d, or with liveOnly its Record entries without the deleted
// ones: the state a tombstone GC would leave (TombstoneBytes, tech.md §5.3).
func (d *LWWDoc) encode(liveOnly bool) []byte {
	var w codec.Writer
	w.Header(uint8(crdt.KindBaselineLWW))
	w.Byte(byte(d.gran))
	switch d.gran {
	case Document:
		writeTS(&w, d.ts)
		w.Count(len(d.recs))
		for _, r := range d.recs {
			w.Text(r.id)
			writeFields(&w, r.fields)
		}
	case Record:
		ids := codec.SortedKeys(d.entries)
		if liveOnly {
			ids = slices.DeleteFunc(ids, func(id string) bool { return d.entries[id].deleted })
		}
		w.Count(len(ids))
		for _, id := range ids {
			e := d.entries[id]
			w.Text(id)
			writeTS(&w, e.ts)
			w.Bool(e.deleted)
			if !e.deleted {
				w.Uvarint(math.Float64bits(e.key))
				writeFields(&w, e.fields)
			}
		}
	}
	return w.Data()
}

func writeTS(w *codec.Writer, ts TS) {
	w.Varint(ts.Phys)
	w.Dot(ts.Dot)
}

func writeFields(w *codec.Writer, f fields) {
	w.Count(len(f))
	for _, name := range codec.SortedKeys(f) {
		w.Text(name)
		w.Bytes(f[name])
	}
}

// Smallest encodings, for the count checks of the reader.
const (
	minFieldSize = 2 // an empty name and an empty value
	minRecSize   = 2 // an empty ID and no fields
	minEntrySize = 5 // an empty ID, a timestamp of three one-byte varints, the flag
)

// UnmarshalBinary replaces d with the decoded state. Only the canonical
// encoding is accepted: a known granularity, a zero dot counter only in the
// bottom Document, record IDs listed once (and ascending in Record), fields
// of the closed set in ascending order, and finite order keys other than
// −0. On error d is unchanged.
func (d *LWWDoc) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindBaselineLWW))
	out := &LWWDoc{gran: Granularity(r.Byte())}
	switch out.gran {
	case Document:
		out.ts = readTS(r)
		n := r.Count(minRecSize)
		seen := make(map[string]bool, n)
		for i := 0; i < n && r.Err() == nil; i++ {
			id := r.Text()
			if seen[id] {
				r.Fail("record %q listed twice", id)
			}
			seen[id] = true
			out.recs = append(out.recs, docRecord{id: id, fields: readFields(r)})
		}
		if out.ts.Dot.Counter == 0 && (out.ts.Phys != 0 || out.ts.Dot.Replica != 0 || n > 0) {
			r.Fail("a list without a write has a timestamp or records")
		}
	case Record:
		n := r.Count(minEntrySize)
		out.entries = make(map[string]entry, n)
		var prev string
		for i := 0; i < n && r.Err() == nil; i++ {
			id := r.Text()
			e := entry{ts: readTS(r), deleted: r.Bool()}
			if !e.deleted {
				e.key = math.Float64frombits(r.Uvarint())
				e.fields = readFields(r)
			}
			switch {
			case r.Err() != nil:
			case i > 0 && id <= prev:
				r.Fail("record IDs not strictly ascending")
			case e.ts.Dot.Counter == 0:
				r.Fail("record %q with a zero dot counter", id)
			case math.IsNaN(e.key) || math.IsInf(e.key, 0) || (e.key == 0 && math.Signbit(e.key)):
				r.Fail("record %q with order key %v", id, e.key)
			}
			out.entries[id] = e
			prev = id
		}
	default:
		r.Fail("unknown granularity %d", out.gran)
	}
	if err := r.Finish(); err != nil {
		return fmt.Errorf("baseline: decode state: %w", err)
	}
	*d = *out
	return nil
}

func readTS(r *codec.Reader) TS {
	return TS{Phys: r.Varint(), Dot: r.Dot()}
}

// readFields reads fields of the closed set in strictly ascending order.
func readFields(r *codec.Reader) fields {
	n := r.Count(minFieldSize)
	f := make(fields, n)
	var prev string
	for i := 0; i < n && r.Err() == nil; i++ {
		name, v := r.Text(), r.Bytes()
		switch {
		case r.Err() != nil:
		case !slices.Contains(fieldNames, name):
			r.Fail("field %q is not one of %q", name, fieldNames)
		case i > 0 && name <= prev:
			r.Fail("fields not strictly ascending")
		}
		f[name] = v
		prev = name
	}
	return f
}
