package listdoc

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/ormap"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/rga"
)

var (
	_ crdt.Lattice[*State] = (*State)(nil)
	_ crdt.Differ[*State]  = (*State)(nil)
	_ crdt.Clocked         = (*State)(nil)
)

var fieldNames = []string{"name", "note", "qty", "status"}

type State struct {
	order  rga.State
	fields ormap.State
}

func New() *State {
	return &State{order: *rga.New(), fields: *ormap.New()}
}

func RecordID(d clock.Dot) string {
	return "r" + strconv.FormatUint(uint64(d.Replica), 10) + "." + strconv.FormatUint(d.Counter, 10)
}

func key(recID, field string) string {
	return recID + "/" + field
}

func (s *State) AddRecord(pos int, v []byte, dot clock.Dot, ts clock.Lamport) *State {
	if dot.Counter == 0 {
		// checked first so that no part of the record is inserted
		panic("listdoc: AddRecord with a zero dot counter")
	}
	recID := RecordID(dot)
	return &State{
		order:  *s.order.InsertAt(pos, []byte(recID), ts),
		fields: *s.fields.Put(key(recID, "name"), v, dot, ts),
	}
}

func (s *State) DeleteRecord(pos int) *State {
	recID := string(s.order.At(pos))
	delta := &State{order: *s.order.DeleteAt(pos)}
	for _, f := range fieldNames {
		// delete fails only with ErrNoop: the field has no live write
		if d, err := s.fields.Delete(key(recID, f)); err == nil {
			delta.fields.Join(d)
		}
	}
	return delta
}

func (s *State) EditField(recID, field string, v []byte, dot clock.Dot, ts clock.Lamport) (*State, error) {
	if !slices.Contains(fieldNames, field) {
		return nil, fmt.Errorf("listdoc: field %q is not one of %q", field, fieldNames)
	}
	if !s.visible(recID) {
		return nil, fmt.Errorf("listdoc: edit of record %s: not visible: %w", recID, crdt.ErrNoop)
	}
	return &State{fields: *s.fields.Put(key(recID, field), v, dot, ts)}, nil
}

func (s *State) MoveRecord(from, to int, id clock.Lamport) *State {
	return &State{order: *s.order.Move(from, to, id)}
}

func (s *State) Records() []string {
	return records(&s.order)
}

func (s *State) Field(recID, field string) ([]byte, bool) {
	return getField(&s.order, &s.fields, recID, field)
}

func (s *State) Duplicates() int {
	return duplicates(&s.order)
}

func (s *State) MaxTime() uint64 {
	return max(s.order.MaxTime(), s.fields.MaxTime())
}

func (s *State) visible(recID string) bool {
	return slices.Contains(s.Records(), recID)
}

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

func (s *State) Join(other *State) {
	s.order.Join(&other.order)
	s.fields.Join(&other.fields)
}

func (s *State) Leq(other *State) bool {
	return s.order.Leq(&other.order) && s.fields.Leq(&other.fields)
}

func (s *State) Clone() *State {
	return &State{order: *s.order.Clone(), fields: *s.fields.Clone()}
}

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

func recordFields(fv fieldView, recID string) []field {
	var out []field
	for _, f := range fieldNames {
		if v, ok := fv.Get(key(recID, f)); ok {
			out = append(out, field{name: f, value: v})
		}
	}
	return out
}

func (s *State) Stats() crdt.Stats {
	b, _ := s.MarshalBinary()
	return stats(&s.order, &s.fields, len(b))
}

func stats(o orderView, fv fieldView, stateBytes int) crdt.Stats {
	recs := distinct(records(o))
	os, fs := o.Stats(), fv.Stats()
	st := crdt.Stats{
		Live:       len(recs),
		Tombstones: os.Tombstones + fs.Tombstones,
		StateBytes: stateBytes,
		// each part sits in its length prefix, which shrinks with it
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

func (s *State) Diff(x *State) *State {
	return &State{order: *s.order.Diff(&x.order), fields: *s.fields.Diff(&x.fields)}
}

func prefixed(n int) int {
	return len(binary.AppendUvarint(nil, uint64(n))) + n
}

func (s *State) Restrict(r clock.ReplicaID) *State {
	return &State{order: *s.order.Restrict(r), fields: *s.fields.Restrict(r)}
}

func (s *State) MaxCounter(r clock.ReplicaID) uint64 {
	return s.fields.MaxCounter(r)
}
