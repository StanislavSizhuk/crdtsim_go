package listdoc

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/ormap"
	"github.com/StanislavSizhuk/crdtsim/crdt/rga"
)

var (
	_ crdt.Lattice[*State] = (*State)(nil)
	_ crdt.Differ[*State]  = (*State)(nil)
	_ crdt.Clocked         = (*State)(nil)
)

// fieldNames is the closed set of record fields (tech.md §5.4) in ascending
// order, the order of the fields in ValueBytes.
var fieldNames = []string{"name", "note", "qty", "status"}

// State is the shared list of records: an RGA of record IDs gives the order
// of the records, and an OR-Map with the keys "<recID>/<field>" holds their
// fields. The state is the product of the two lattices, so Join and Leq
// work componentwise. A record is visible while one of its nodes in the
// order is; the fields of invisible records are kept but not shown, so a
// field edited concurrently with a delete of its record stays hidden. The
// zero value is the empty list (bottom).
type State struct {
	order  rga.State
	fields ormap.State
}

// New returns the empty list.
func New() *State {
	return &State{order: *rga.New(), fields: *ormap.New()}
}

// RecordID returns the ID of the record created with dot d, "r<replica>.<counter>".
// The dot is fresh, so the ID names one record on every replica.
func RecordID(d clock.Dot) string {
	return "r" + strconv.FormatUint(uint64(d.Replica), 10) + "." + strconv.FormatUint(d.Counter, 10)
}

func key(recID, field string) string {
	return recID + "/" + field
}

// AddRecord creates a record that becomes visible record pos and sets its
// name field to v. Both parts are one event: the record ID comes from dot,
// and ts is the ID of its order node and the timestamp of the name write,
// under the rules of rga.InsertAt and ormap.Put. It returns the delta of
// both parts and panics if pos is outside [0, len(Records())], dot has a
// zero counter or ts breaks the Lamport rule of the order.
func (s *State) AddRecord(pos int, v []byte, dot clock.Dot, ts clock.Lamport) *State {
	if dot.Counter == 0 {
		// Checked first so that no part of the record is inserted.
		panic("listdoc: AddRecord with a zero dot counter")
	}
	recID := RecordID(dot)
	return &State{
		order:  *s.order.InsertAt(pos, []byte(recID), ts),
		fields: *s.fields.Put(key(recID, "name"), v, dot, ts),
	}
}

// DeleteRecord deletes the order node of visible record pos and every live
// field of that record, and returns the delta. Only that node is deleted:
// a copy of the record left by concurrent moves stays visible without
// fields. It panics if pos is outside [0, len(Records())).
func (s *State) DeleteRecord(pos int) *State {
	recID := string(s.order.At(pos))
	delta := &State{order: *s.order.DeleteAt(pos)}
	for _, f := range fieldNames {
		// Delete fails only with crdt.ErrNoop, for a field without a live
		// write: never set, or deleted already.
		if d, err := s.fields.Delete(key(recID, f)); err == nil {
			delta.fields.Join(d)
		}
	}
	return delta
}

// EditField writes v to the field of record recID with dot and timestamp
// ts and returns the delta. The write replaces the writes of the field seen
// here, as ormap.Put does. A field outside the closed set is an error; a
// record that is not visible returns an error wrapping crdt.ErrNoop. On
// error s is unchanged.
func (s *State) EditField(recID, field string, v []byte, dot clock.Dot, ts clock.Lamport) (*State, error) {
	if !slices.Contains(fieldNames, field) {
		return nil, fmt.Errorf("listdoc: field %q is not one of %q", field, fieldNames)
	}
	if !s.visible(recID) {
		return nil, fmt.Errorf("listdoc: edit of record %s: not visible: %w", recID, crdt.ErrNoop)
	}
	return &State{fields: *s.fields.Put(key(recID, field), v, dot, ts)}, nil
}

// MoveRecord moves visible record from so that it becomes visible record to,
// as rga.Move does: a delete and an insert of its ID. Its fields belong to
// the ID, so they move with it, and two concurrent moves leave two copies
// of the record (D6, metric M8). It panics if from or to is outside
// [0, len(Records())) or id breaks the Lamport rule of the order.
func (s *State) MoveRecord(from, to int, id clock.Lamport) *State {
	return &State{order: *s.order.Move(from, to, id)}
}

// Records returns the IDs of the visible records in list order. A record
// moved concurrently by two replicas appears more than once.
func (s *State) Records() []string {
	return records(&s.order)
}

// Field returns a copy of the value of a field of a visible record and
// whether it is set. The fields of invisible records are not reported, as
// in the value.
func (s *State) Field(recID, field string) ([]byte, bool) {
	return getField(&s.order, &s.fields, recID, field)
}

// Duplicates returns the number of extra copies of record IDs among the
// visible records: len(Records()) minus the number of distinct IDs. Only
// concurrent moves make copies, so it is the numerator of metric M8.
func (s *State) Duplicates() int {
	return duplicates(&s.order)
}

// MaxTime returns the largest Lamport time in either part. The replica
// moves its clock past it after every merge, so its next order node ID and
// field write are above everything it has seen.
func (s *State) MaxTime() uint64 {
	return max(s.order.MaxTime(), s.fields.MaxTime())
}

func (s *State) visible(recID string) bool {
	return slices.Contains(s.Records(), recID)
}

// orderView and fieldView are the read sides of the two parts that both
// variants share, so the state and the op variant show one value (D3).
type orderView interface {
	Values() [][]byte
	Stats() crdt.Stats
}

type fieldView interface {
	Get(k string) ([]byte, bool)
	Stats() crdt.Stats
}

func records(o orderView) []string {
	vs := o.Values()
	out := make([]string, len(vs))
	for i, v := range vs {
		out[i] = string(v)
	}
	return out
}

func getField(o orderView, f fieldView, recID, field string) ([]byte, bool) {
	if !slices.Contains(fieldNames, field) || !slices.Contains(records(o), recID) {
		return nil, false
	}
	return f.Get(key(recID, field))
}

func duplicates(o orderView) int {
	recs := records(o)
	return len(recs) - len(distinct(recs))
}

// distinct returns the records without repeats, in order of first
// appearance.
func distinct(recs []string) []string {
	seen := make(map[string]struct{}, len(recs))
	out := make([]string, 0, len(recs))
	for _, r := range recs {
		if _, ok := seen[r]; !ok {
			seen[r] = struct{}{}
			out = append(out, r)
		}
	}
	return out
}

// Join merges other into s componentwise.
func (s *State) Join(other *State) {
	s.order.Join(&other.order)
	s.fields.Join(&other.fields)
}

// Leq reports whether both parts of s are below those of other.
func (s *State) Leq(other *State) bool {
	return s.order.Leq(&other.order) && s.fields.Leq(&other.fields)
}

// Clone returns a deep copy of s.
func (s *State) Clone() *State {
	return &State{order: *s.order.Clone(), fields: *s.fields.Clone()}
}

// ValueBytes returns the visible records in list order, copies included,
// each with its set fields by ascending field name (tech.md §5.4).
func (s *State) ValueBytes() []byte {
	return valueBytes(&s.order, &s.fields)
}

func valueBytes(o orderView, fv fieldView) []byte {
	recs := records(o)
	var w codec.Writer
	w.Count(len(recs))
	for _, r := range recs {
		w.Text(r)
		set := recordFields(fv, r)
		w.Count(len(set))
		for _, f := range set {
			w.Text(f.name)
			w.Bytes(f.value)
		}
	}
	return w.Data()
}

type field struct {
	name  string
	value []byte
}

// recordFields returns the set fields of a record by ascending name.
func recordFields(fv fieldView, recID string) []field {
	var out []field
	for _, f := range fieldNames {
		if v, ok := fv.Get(key(recID, f)); ok {
			out = append(out, field{name: f, value: v})
		}
	}
	return out
}

// Stats reports the sizes of s. A live element is a distinct visible
// record, and its field values are the payload; record IDs and field names
// are metadata. Tombstones are those of both parts: deleted order nodes and
// removed field writes.
func (s *State) Stats() crdt.Stats {
	b, _ := s.MarshalBinary()
	return stats(&s.order, &s.fields, len(b))
}

func stats(o orderView, fv fieldView, stateBytes int) crdt.Stats {
	recs := distinct(records(o))
	os, fs := o.Stats(), fv.Stats() // order and field part sizes
	st := crdt.Stats{
		Live:       len(recs),
		Tombstones: os.Tombstones + fs.Tombstones,
		StateBytes: stateBytes,
		// Each part sits in its length prefix, which shrinks with it.
		TombstoneBytes: prefixed(os.StateBytes) - prefixed(os.StateBytes-os.TombstoneBytes) +
			prefixed(fs.StateBytes) - prefixed(fs.StateBytes-fs.TombstoneBytes),
	}
	for _, r := range recs {
		for _, f := range recordFields(fv, r) {
			st.PayloadBytes += len(f.value)
		}
	}
	return st
}

// Diff returns the parts of both components of s that x lacks
// (crdt.Differ).
func (s *State) Diff(x *State) *State {
	return &State{order: *s.order.Diff(&x.order), fields: *s.fields.Diff(&x.fields)}
}

// prefixed returns the encoded length of n bytes with their uvarint length
// prefix (tech.md §5.2).
func prefixed(n int) int {
	return len(binary.AppendUvarint(nil, uint64(n))) + n
}

// Restrict returns the part of s that replica r created, both parts
// restricted (tech.md §22.9): the order nodes and field writes of r, and
// every tombstone. The result shares nothing with s.
func (s *State) Restrict(r clock.ReplicaID) *State {
	return &State{order: *s.order.Restrict(r), fields: *s.fields.Restrict(r)}
}

// MaxCounter returns the largest counter of a dot of replica r in s, or 0.
// Only field writes carry dots; an order node is named by its Lamport ID.
func (s *State) MaxCounter(r clock.ReplicaID) uint64 {
	return s.fields.MaxCounter(r)
}
