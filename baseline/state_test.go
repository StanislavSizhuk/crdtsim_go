package baseline_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/baseline"
	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
)

var granularities = []baseline.Granularity{baseline.Document, baseline.Record}

func ts(phys int64, r clock.ReplicaID, c uint64) baseline.TS {
	return baseline.TS{Phys: phys, Dot: clock.Dot{Replica: r, Counter: c}}
}

func field(t *testing.T, s *baseline.LWWDoc, recID, name string) string {
	t.Helper()
	v, _ := s.Field(recID, name)
	return string(v)
}

func edit(t *testing.T, s *baseline.LWWDoc, recID, name, v string, at baseline.TS) *baseline.LWWDoc {
	t.Helper()
	d, err := s.EditField(recID, name, []byte(v), at)
	if err != nil {
		t.Fatalf("EditField(%s, %s): %v", recID, name, err)
	}
	return d
}

func TestParseGranularity(t *testing.T) {
	for _, g := range granularities {
		if got, err := baseline.ParseGranularity(g.String()); err != nil || got != g {
			t.Errorf("ParseGranularity(%q) = %v, %v", g.String(), got, err)
		}
	}
	if baseline.Document.String() != "document" || baseline.Record.String() != "record" {
		t.Errorf("names %q, %q; want document, record", baseline.Document, baseline.Record)
	}
	for _, bad := range []string{"", "field", "Record"} {
		if _, err := baseline.ParseGranularity(bad); err == nil {
			t.Errorf("ParseGranularity(%q) succeeded", bad)
		}
	}
}

// TS puts the bottom first, then orders by Phys, by replica and by counter
// (tech.md §9); a write with a negative Phys is still above the bottom.
func TestTSOrder(t *testing.T) {
	ordered := []baseline.TS{{}, ts(-5, 9, 9), ts(0, 1, 1), ts(0, 1, 2), ts(0, 2, 1), ts(7, 1, 1)}
	for i, a := range ordered {
		for j, b := range ordered {
			if a.Less(b) != (i < j) {
				t.Errorf("%+v.Less(%+v) = %v", a, b, a.Less(b))
			}
		}
	}
}

// A list both devices start from: records a and b, added by device 1.
func shared(g baseline.Granularity) (*baseline.LWWDoc, string, string) {
	s := baseline.New(g)
	s.AddRecord(0, []byte("a"), ts(10, 1, 1))
	s.AddRecord(1, []byte("b"), ts(20, 1, 2))
	ids := s.Records()
	return s, ids[0], ids[1]
}

// Document granularity: two concurrent changes of the list conflict even on
// different records, and the larger timestamp wins the whole list, in
// either merge order. The other change is lost: the baseline converges
// without keeping changes (tech.md §9).
func TestDocumentLastWriterWins(t *testing.T) {
	s, a, b := shared(baseline.Document)
	x, y := s.Clone(), s.Clone()
	edit(t, x, a, "qty", "1", ts(100, 2, 1))
	edit(t, y, b, "note", "n", ts(200, 3, 1))
	for name, m := range map[string]*baseline.LWWDoc{"x⊔y": join(x, y), "y⊔x": join(y, x)} {
		if field(t, m, b, "note") != "n" || field(t, m, a, "qty") != "" {
			t.Errorf("%s: qty of a %q, note of b %q; want the later list only", name, field(t, m, a, "qty"), field(t, m, b, "note"))
		}
	}
}

// Record granularity: concurrent changes of different records both stay;
// of one record, the larger timestamp wins the whole record, so an edit of
// another field is lost.
func TestRecordLastWriterWins(t *testing.T) {
	s, a, b := shared(baseline.Record)
	x, y := s.Clone(), s.Clone()
	edit(t, x, a, "qty", "1", ts(100, 2, 1))
	edit(t, y, b, "note", "n", ts(200, 3, 1))
	m := join(x, y)
	if field(t, m, a, "qty") != "1" || field(t, m, b, "note") != "n" {
		t.Fatalf("edits of two records: qty %q, note %q; want both", field(t, m, a, "qty"), field(t, m, b, "note"))
	}
	edit(t, x, a, "status", "done", ts(300, 2, 2))
	edit(t, y, a, "note", "late", ts(250, 3, 2))
	for name, m := range map[string]*baseline.LWWDoc{"x⊔y": join(x, y), "y⊔x": join(y, x)} {
		if field(t, m, a, "status") != "done" || field(t, m, a, "note") != "" {
			t.Errorf("%s: status %q, note %q; want the later record only", name, field(t, m, a, "status"), field(t, m, a, "note"))
		}
	}
}

// A device whose clock is behind the list it holds loses its own write at
// once: the mutator applies through Join and stays inflationary.
func TestStaleClockLosesLocally(t *testing.T) {
	for _, g := range granularities {
		s, a, _ := shared(g)
		edit(t, s, a, "qty", "5", ts(500, 2, 1)) // a device with a fast clock
		before := enc(t, s)
		d := edit(t, s, a, "qty", "6", ts(400, 3, 1))
		if field(t, s, a, "qty") != "5" || !bytes.Equal(enc(t, s), before) {
			t.Errorf("%v: a write stamped 400 over one stamped 500 changed the list", g)
		}
		if !d.Leq(s) {
			t.Errorf("%v: the lost delta is not below the state", g)
		}
	}
}

// A delete in Record granularity leaves a tombstone, so a join with an
// older state does not bring the record back; it counts in Stats, and its
// bytes are those a GC would free.
func TestDeleteLeavesTombstone(t *testing.T) {
	s := baseline.New(baseline.Record)
	s.AddRecord(0, []byte("a"), ts(10, 1, 1))
	addB := s.AddRecord(1, []byte("b"), ts(20, 1, 2))
	a, b := s.Records()[0], s.Records()[1]
	old := s.Clone()
	s.DeleteRecord(0, ts(30, 1, 3))
	s.Join(old)
	if got := s.Records(); !slices.Equal(got, []string{b}) {
		t.Fatalf("records after a join with an older state %q, want [%s]", got, b)
	}
	if _, ok := s.Field(a, "name"); ok {
		t.Fatal("a deleted record shows its field")
	}
	// Without the tombstone the list holds only the add of b.
	live := baseline.New(baseline.Record)
	live.Join(addB)
	st := s.Stats()
	if st.Live != 1 || st.Tombstones != 1 || st.PayloadBytes != 1 {
		t.Fatalf("Stats() = %+v, want 1 live, 1 tombstone, 1 payload byte", st)
	}
	if want := st.StateBytes - len(enc(t, live)); st.TombstoneBytes != want || want <= 0 {
		t.Fatalf("TombstoneBytes = %d, want %d", st.TombstoneBytes, want)
	}
	d, _, _ := shared(baseline.Document)
	d.DeleteRecord(0, ts(30, 1, 3))
	if st := d.Stats(); st.Tombstones != 0 || st.TombstoneBytes != 0 || st.Live != 1 {
		t.Fatalf("document Stats() = %+v, want no tombstones", st)
	}
}

// Adds, moves and deletes put records where they were asked, in both
// granularities: Record through order keys between neighbours.
func TestPositions(t *testing.T) {
	for _, g := range granularities {
		s := baseline.New(g)
		var c uint64
		next := func() baseline.TS { c++; return ts(int64(c), 1, c) }
		name := func(i int) string { v, _ := s.Field(s.Records()[i], "name"); return string(v) }
		names := func() []string {
			var out []string
			for i := range s.Records() {
				out = append(out, name(i))
			}
			return out
		}
		steps := []struct {
			do   func()
			want []string
		}{
			{func() { s.AddRecord(0, []byte("a"), next()) }, []string{"a"}},
			{func() { s.AddRecord(1, []byte("b"), next()) }, []string{"a", "b"}},
			{func() { s.AddRecord(0, []byte("c"), next()) }, []string{"c", "a", "b"}},
			{func() { s.AddRecord(2, []byte("d"), next()) }, []string{"c", "a", "d", "b"}},
			{func() { s.MoveRecord(0, 3, next()) }, []string{"a", "d", "b", "c"}},
			{func() { s.MoveRecord(3, 1, next()) }, []string{"a", "c", "d", "b"}},
			{func() { s.MoveRecord(1, 2, next()) }, []string{"a", "d", "c", "b"}},
			{func() { s.DeleteRecord(1, next()) }, []string{"a", "c", "b"}},
			{func() { s.AddRecord(3, []byte("e"), next()) }, []string{"a", "c", "b", "e"}},
		}
		for i, st := range steps {
			st.do()
			if got := names(); !slices.Equal(got, st.want) {
				t.Fatalf("%v, step %d: %q, want %q", g, i, got, st.want)
			}
		}
	}
}

// The value has exactly the ListDoc layout (tech.md §9): the same records
// with the same IDs and fields give the same bytes.
func TestValueBytesIsListDocLayout(t *testing.T) {
	l := listdoc.New()
	l.AddRecord(0, []byte("milk"), clock.Dot{Replica: 1, Counter: 1}, clock.Lamport{Time: 1, Replica: 1})
	l.AddRecord(0, []byte("tea"), clock.Dot{Replica: 2, Counter: 1}, clock.Lamport{Time: 2, Replica: 2})
	if _, err := l.EditField("r1.1", "qty", []byte("2"), clock.Dot{Replica: 1, Counter: 2}, clock.Lamport{Time: 3, Replica: 1}); err != nil {
		t.Fatal(err)
	}
	for _, g := range granularities {
		s := baseline.New(g)
		s.AddRecord(0, []byte("milk"), ts(10, 1, 1))
		s.AddRecord(0, []byte("tea"), ts(20, 2, 1))
		edit(t, s, "r1.1", "qty", "2", ts(30, 1, 2))
		if !bytes.Equal(s.ValueBytes(), l.ValueBytes()) {
			t.Errorf("%v: value %x, listdoc %x", g, s.ValueBytes(), l.ValueBytes())
		}
		if got := s.Records(); !slices.Equal(got, []string{"r2.1", "r1.1"}) {
			t.Errorf("%v: records %q", g, got)
		}
	}
}

// EditField of a field outside the closed set is an error, of a record
// that is not visible crdt.ErrNoop; neither changes the list.
func TestEditFieldRejects(t *testing.T) {
	for _, g := range granularities {
		s, a, _ := shared(g)
		s.DeleteRecord(0, ts(30, 1, 3))
		before := enc(t, s)
		if _, err := s.EditField(s.Records()[0], "colour", []byte("x"), ts(40, 1, 4)); err == nil || errors.Is(err, crdt.ErrNoop) {
			t.Errorf("%v: unknown field: %v, want an error other than ErrNoop", g, err)
		}
		for _, id := range []string{a, "r9.9"} {
			if _, err := s.EditField(id, "qty", []byte("x"), ts(40, 1, 4)); !errors.Is(err, crdt.ErrNoop) {
				t.Errorf("%v: edit of %s: %v, want ErrNoop", g, id, err)
			}
		}
		if !bytes.Equal(enc(t, s), before) {
			t.Errorf("%v: a rejected edit changed the list", g)
		}
	}
}

func TestPanics(t *testing.T) {
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s did not panic", name)
			}
		}()
		fn()
	}
	for _, g := range granularities {
		s, _, _ := shared(g)
		mustPanic("zero dot counter", func() { s.AddRecord(0, nil, ts(1, 1, 0)) })
		mustPanic("add past the end", func() { s.AddRecord(3, nil, ts(1, 1, 9)) })
		mustPanic("delete past the end", func() { s.DeleteRecord(2, ts(1, 1, 9)) })
		mustPanic("move from past the end", func() { s.MoveRecord(2, 0, ts(1, 1, 9)) })
		mustPanic("move to past the end", func() { s.MoveRecord(0, 2, ts(1, 1, 9)) })
		// One timestamp on two different writes cannot happen with unique
		// dots; Join reports it.
		x, y := s.Clone(), s.Clone()
		edit(t, x, s.Records()[0], "qty", "1", ts(50, 2, 1))
		edit(t, y, s.Records()[0], "qty", "2", ts(50, 2, 1))
		mustPanic("one timestamp, two writes", func() { x.Join(y) })
	}
	mustPanic("join of two granularities", func() { baseline.New(baseline.Document).Join(baseline.New(baseline.Record)) })
	mustPanic("unknown granularity", func() { baseline.New(0) })
}

// Encoding layout of tech.md §9 for both granularities.
func TestEncodingLayout(t *testing.T) {
	k, v := uint8(crdt.KindBaselineLWW), codec.Version
	doc := baseline.New(baseline.Document)
	doc.AddRecord(0, []byte("x"), ts(-1, 1, 1))
	want := []byte{k, v, 1, 1, 1, 1, 1, 4, 'r', '1', '.', '1', 1, 4, 'n', 'a', 'm', 'e', 1, 'x'}
	if got := enc(t, doc); !bytes.Equal(got, want) {
		t.Errorf("document %x, want %x", got, want)
	}
	if got, want := enc(t, baseline.New(baseline.Document)), []byte{k, v, 1, 0, 0, 0, 0}; !bytes.Equal(got, want) {
		t.Errorf("empty document %x, want %x", got, want)
	}
	rec := baseline.New(baseline.Record)
	rec.AddRecord(0, []byte("x"), ts(2, 1, 1))
	rec.AddRecord(1, []byte("y"), ts(3, 1, 2))
	rec.DeleteRecord(1, ts(4, 1, 3))
	var w codec.Writer
	w.Header(k)
	w.Byte(2)
	w.Count(2)
	w.Text("r1.1")
	w.Varint(2)
	w.Dot(clock.Dot{Replica: 1, Counter: 1})
	w.Bool(false)
	w.Uvarint(0) // the first key, 0.0
	w.Count(1)
	w.Text("name")
	w.Bytes([]byte("x"))
	w.Text("r1.2")
	w.Varint(4)
	w.Dot(clock.Dot{Replica: 1, Counter: 3})
	w.Bool(true)
	if got := enc(t, rec); !bytes.Equal(got, w.Data()) {
		t.Errorf("record %x, want %x", got, w.Data())
	}
	if got, want := enc(t, baseline.New(baseline.Record)), []byte{k, v, 2, 0}; !bytes.Equal(got, want) {
		t.Errorf("empty record list %x, want %x", got, want)
	}
}

func TestCloneIsDeep(t *testing.T) {
	for _, g := range granularities {
		s, a, _ := shared(g)
		c := s.Clone()
		before := enc(t, c)
		edit(t, s, a, "name", "changed", ts(99, 1, 3))
		s.DeleteRecord(0, ts(100, 1, 4))
		if !bytes.Equal(enc(t, c), before) {
			t.Errorf("%v: changing the original changed the clone", g)
		}
	}
}

// Field returns a copy: changing it does not change the list.
func TestFieldIsCopied(t *testing.T) {
	for _, g := range granularities {
		s, a, _ := shared(g)
		v, ok := s.Field(a, "name")
		if !ok || string(v) != "a" {
			t.Fatalf("%v: Field = %q, %v", g, v, ok)
		}
		v[0] = 'z'
		if field(t, s, a, "name") != "a" {
			t.Errorf("%v: Field shares its bytes with the list", g)
		}
		if _, ok := s.Field(a, "qty"); ok {
			t.Errorf("%v: an unset field is reported", g)
		}
	}
}
