package listdoc_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/listdoc"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/ormap"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/rga"
)

type replica struct {
	s     *listdoc.State
	clock *clock.LamportClock
	dots  uint64
	id    clock.ReplicaID
}

func newReplica(id clock.ReplicaID) *replica {
	return &replica{s: listdoc.New(), clock: clock.NewLamportClock(id), id: id}
}

func (r *replica) dot() clock.Dot {
	r.dots++
	return clock.Dot{Replica: r.id, Counter: r.dots}
}

func (r *replica) add(pos int, name string) (string, *listdoc.State) {
	ts := r.clock.Tick()
	d := r.dot()
	return listdoc.RecordID(d), r.s.AddRecord(pos, []byte(name), d, ts)
}

func (r *replica) edit(t *testing.T, recID, field, v string) *listdoc.State {
	t.Helper()
	ts := r.clock.Tick()
	d, err := r.s.EditField(recID, field, []byte(v), r.dot(), ts)
	if err != nil {
		t.Fatalf("EditField(%s, %s): %v", recID, field, err)
	}
	return d
}

func (r *replica) del(pos int) *listdoc.State {
	r.clock.Tick()
	return r.s.DeleteRecord(pos)
}

func (r *replica) move(from, to int) *listdoc.State {
	return r.s.MoveRecord(from, to, r.clock.Tick())
}

func (r *replica) merge(o *replica) {
	r.s.Join(o.s)
	r.clock.Observe(r.s.MaxTime())
}

func (r *replica) fork(id clock.ReplicaID) *replica {
	c := newReplica(id)
	c.merge(r)
	return c
}

type record struct {
	id     string
	fields [][2]string
}

func valueOf(recs ...record) []byte {
	var w codec.Writer
	w.Count(len(recs))
	for _, r := range recs {
		w.Text(r.id)
		w.Count(len(r.fields))
		for _, f := range r.fields {
			w.Text(f[0])
			w.Bytes([]byte(f[1]))
		}
	}
	return w.Data()
}

func wantValue(t *testing.T, name string, s *listdoc.State, recs ...record) {
	t.Helper()
	if got, want := s.ValueBytes(), valueOf(recs...); !bytes.Equal(got, want) {
		t.Errorf("%s: value %x, want %x", name, got, want)
	}
}

func TestRecordID(t *testing.T) {
	tests := []struct {
		d    clock.Dot
		want string
	}{
		{clock.Dot{Replica: 3, Counter: 17}, "r3.17"},
		{clock.Dot{Replica: 4294967295, Counter: 18446744073709551615}, "r4294967295.18446744073709551615"},
	}
	for _, tt := range tests {
		if got := listdoc.RecordID(tt.d); got != tt.want {
			t.Errorf("RecordID(%v) = %q, want %q", tt.d, got, tt.want)
		}
	}
}

func TestAddAndEdit(t *testing.T) {
	r := newReplica(1)
	milk, _ := r.add(0, "milk")
	bread, _ := r.add(0, "bread")
	tea, _ := r.add(2, "tea")
	r.edit(t, milk, "qty", "2")
	r.edit(t, milk, "status", "bought")
	r.edit(t, milk, "note", "fat-free")
	r.edit(t, milk, "qty", "3")
	if got := r.s.Records(); !slices.Equal(got, []string{bread, milk, tea}) {
		t.Fatalf("Records() = %q, want [%s %s %s]", got, bread, milk, tea)
	}
	wantValue(t, "list", r.s,
		record{bread, [][2]string{{"name", "bread"}}},
		record{milk, [][2]string{{"name", "milk"}, {"note", "fat-free"}, {"qty", "3"}, {"status", "bought"}}},
		record{tea, [][2]string{{"name", "tea"}}},
	)
	if v, ok := r.s.Field(milk, "qty"); !ok || string(v) != "3" {
		t.Errorf("Field(milk, qty) = %q, %v; want 3", v, ok)
	}
	st := r.s.Stats()
	wantPayload := len("bread") + len("milk") + len("fat-free") + len("3") + len("bought") + len("tea")
	if st.Live != 3 || st.Tombstones != 1 || st.PayloadBytes != wantPayload {
		t.Errorf("Stats() = %+v, want 3 live, 1 tombstone (the overwrite), %d payload bytes", st, wantPayload)
	}
}

func TestDeletedRecordInvisibleWithFields(t *testing.T) {
	r := newReplica(1)
	milk, _ := r.add(0, "milk")
	tea, _ := r.add(1, "tea")
	r.edit(t, milk, "qty", "2")
	delta := r.del(0)
	wantValue(t, "after delete", r.s, record{tea, [][2]string{{"name", "tea"}}})
	if _, ok := r.s.Field(milk, "name"); ok {
		t.Error("a field of the deleted record is visible")
	}
	if st := r.s.Stats(); st.Live != 1 || st.Tombstones != 3 || st.PayloadBytes != len("tea") {
		t.Errorf("Stats() = %+v, want 1 live, 3 tombstones, 3 payload bytes", st)
	}
	if st := delta.Stats(); st.Tombstones != 3 {
		t.Errorf("delta Stats() = %+v, want 3 tombstones", st)
	}
	if _, err := r.s.EditField(milk, "qty", nil, r.dot(), r.clock.Tick()); !errors.Is(err, crdt.ErrNoop) {
		t.Errorf("EditField of the deleted record = %v, want ErrNoop", err)
	}
}

func TestDeleteConcurrentWithEditHidesField(t *testing.T) {
	a := newReplica(1)
	milk, _ := a.add(0, "milk")
	b := a.fork(2)
	a.del(0)
	b.edit(t, milk, "qty", "5")
	ab, ba := a.fork(3), b.fork(4)
	ab.merge(b)
	ba.merge(a)
	for name, s := range map[string]*listdoc.State{"a⊔b": ab.s, "b⊔a": ba.s} {
		wantValue(t, name, s)
		if _, ok := s.Field(milk, "qty"); ok {
			t.Errorf("%s: the concurrent edit of a deleted record is visible", name)
		}
		if st := s.Stats(); st.Live != 0 || st.PayloadBytes != 0 {
			t.Errorf("%s: Stats() = %+v, want no live records and no payload", name, st)
		}
	}
}

func TestConcurrentMovesCountDuplicates(t *testing.T) {
	a := newReplica(1)
	milk, _ := a.add(0, "milk")
	tea, _ := a.add(1, "tea")
	jam, _ := a.add(2, "jam")
	a.edit(t, milk, "qty", "2")
	b := a.fork(2)
	a.move(0, 2)
	b.move(0, 1)
	a.merge(b)
	b.merge(a)
	milkRec := record{milk, [][2]string{{"name", "milk"}, {"qty", "2"}}}
	for name, r := range map[string]*replica{"a": a, "b": b} {
		wantValue(t, name, r.s, record{tea, [][2]string{{"name", "tea"}}}, milkRec, record{jam, [][2]string{{"name", "jam"}}}, milkRec)
		if got := r.s.Duplicates(); got != 1 {
			t.Errorf("%s: Duplicates() = %d, want 1", name, got)
		}
		if st := r.s.Stats(); st.Live != 3 || st.Tombstones != 1 {
			t.Errorf("%s: Stats() = %+v, want 3 distinct records and 1 tombstone", name, st)
		}
	}
	if got := newReplica(1).s.Duplicates(); got != 0 {
		t.Errorf("Duplicates() of the empty list = %d", got)
	}
}

func TestDeleteRecordLeavesCopyWithoutFields(t *testing.T) {
	a := newReplica(1)
	milk, _ := a.add(0, "milk")
	b := a.fork(2)
	a.move(0, 0)
	b.move(0, 0)
	a.merge(b)
	if a.s.Duplicates() != 1 {
		t.Fatalf("setup: Duplicates() = %d, want 1", a.s.Duplicates())
	}
	a.del(0)
	wantValue(t, "after delete", a.s, record{milk, nil})
	if a.s.Duplicates() != 0 || a.s.Stats().Live != 1 {
		t.Errorf("Duplicates() %d, Stats() %+v; want 0 and 1 live", a.s.Duplicates(), a.s.Stats())
	}
}

func TestMoveRecordKeepsFields(t *testing.T) {
	r := newReplica(1)
	milk, _ := r.add(0, "milk")
	tea, _ := r.add(1, "tea")
	r.edit(t, milk, "qty", "2")
	r.move(0, 1)
	wantValue(t, "moved", r.s,
		record{tea, [][2]string{{"name", "tea"}}},
		record{milk, [][2]string{{"name", "milk"}, {"qty", "2"}}},
	)
}

func TestConcurrentEditsLargerTimestampWins(t *testing.T) {
	a := newReplica(1)
	milk, _ := a.add(0, "milk")
	b := a.fork(2)
	a.edit(t, milk, "qty", "1")
	b.edit(t, milk, "qty", "9")
	a.merge(b)
	b.merge(a)
	for name, r := range map[string]*replica{"a": a, "b": b} {
		if v, ok := r.s.Field(milk, "qty"); !ok || string(v) != "9" {
			t.Errorf("%s: qty = %q, want 9", name, v)
		}
	}
}

func TestEditFieldRejects(t *testing.T) {
	r := newReplica(1)
	milk, _ := r.add(0, "milk")
	before := enc(t, r.s)
	for _, f := range []string{"", "price", "Name"} {
		_, err := r.s.EditField(milk, f, nil, r.dot(), r.clock.Tick())
		if err == nil || errors.Is(err, crdt.ErrNoop) {
			t.Errorf("EditField with field %q = %v, want an error that is not ErrNoop", f, err)
		}
	}
	if _, err := r.s.EditField("r9.9", "qty", nil, r.dot(), r.clock.Tick()); !errors.Is(err, crdt.ErrNoop) {
		t.Errorf("EditField of an unknown record = %v, want ErrNoop", err)
	}
	if !bytes.Equal(enc(t, r.s), before) {
		t.Error("a refused edit changed the state")
	}
	if _, ok := r.s.Field(milk, "price"); ok {
		t.Error("Field reports a field outside the closed set")
	}
}

func TestDeltasRebuildTheList(t *testing.T) {
	r := newReplica(1)
	var deltas []*listdoc.State
	milk, d := r.add(0, "milk")
	deltas = append(deltas, d)
	_, d = r.add(0, "tea")
	deltas = append(deltas, d)
	deltas = append(deltas, r.edit(t, milk, "status", "new"), r.move(1, 0), r.del(1))
	s := listdoc.New()
	for _, d := range deltas {
		s.Join(d)
	}
	if !equalStates(t, s, r.s) {
		t.Fatal("the joined deltas differ from the state")
	}
	wantValue(t, "list", s, record{milk, [][2]string{{"name", "milk"}, {"status", "new"}}})
}

func TestEncodingLayout(t *testing.T) {
	r := newReplica(2)
	recID, _ := r.add(0, "milk")
	order := rga.New()
	order.InsertAt(0, []byte(recID), clock.Lamport{Time: 1, Replica: 2})
	fields := ormap.New()
	fields.Put(recID+"/name", []byte("milk"), clock.Dot{Replica: 2, Counter: 1}, clock.Lamport{Time: 1, Replica: 2})
	ob, _ := order.MarshalBinary()
	fb, _ := fields.MarshalBinary()
	var w codec.Writer
	w.Header(uint8(crdt.KindListDoc))
	w.Bytes(ob)
	w.Bytes(fb)
	if got := enc(t, r.s); !bytes.Equal(got, w.Data()) {
		t.Errorf("MarshalBinary() = %x, want %x", got, w.Data())
	}
	if st := r.s.Stats(); st.StateBytes != len(w.Data()) {
		t.Errorf("StateBytes %d, encoding has %d", st.StateBytes, len(w.Data()))
	}
	if got := listdoc.New().ValueBytes(); !bytes.Equal(got, []byte{0}) {
		t.Errorf("ValueBytes() of the empty list = %x, want 00", got)
	}
}

func TestMaxTime(t *testing.T) {
	r := newReplica(1)
	milk, _ := r.add(0, "milk")
	r.edit(t, milk, "qty", "1")
	r.edit(t, milk, "qty", "2")
	if got := r.s.MaxTime(); got != 3 {
		t.Fatalf("MaxTime() = %d, want 3", got)
	}
}

func TestIndexAndDotPanics(t *testing.T) {
	tests := []struct {
		name string
		fn   func(s *listdoc.State)
	}{
		{"add past the end", func(s *listdoc.State) {
			s.AddRecord(2, nil, clock.Dot{Replica: 1, Counter: 9}, clock.Lamport{Time: 9, Replica: 1})
		}},
		{"add with a zero dot", func(s *listdoc.State) { s.AddRecord(0, nil, clock.Dot{Replica: 1}, clock.Lamport{Time: 9, Replica: 1}) }},
		{"add with a stale ID", func(s *listdoc.State) {
			s.AddRecord(0, nil, clock.Dot{Replica: 1, Counter: 9}, clock.Lamport{Time: 1, Replica: 2})
		}},
		{"delete at len", func(s *listdoc.State) { s.DeleteRecord(1) }},
		{"move to len", func(s *listdoc.State) { s.MoveRecord(0, 1, clock.Lamport{Time: 9, Replica: 1}) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newReplica(1)
			r.add(0, "milk")
			before := enc(t, r.s)
			defer func() {
				if recover() == nil {
					t.Error("did not panic")
				}
				if !bytes.Equal(enc(t, r.s), before) {
					t.Error("a refused call changed the state")
				}
			}()
			tt.fn(r.s)
		})
	}
}

func TestZeroValueIsBottom(t *testing.T) {
	var z listdoc.State
	if !z.Leq(listdoc.New()) || !listdoc.New().Leq(&z) || len(z.Records()) != 0 {
		t.Fatal("zero State is not equal to New()")
	}
	z.AddRecord(0, []byte("milk"), clock.Dot{Replica: 1, Counter: 1}, clock.Lamport{Time: 1, Replica: 1})
	var j listdoc.State
	j.Join(&z)
	if !equalStates(t, &j, &z) {
		t.Fatal("Join into the zero State lost the record")
	}
}

func TestCloneIsDeep(t *testing.T) {
	r := newReplica(1)
	milk, _ := r.add(0, "milk")
	before := enc(t, r.s)
	c := &replica{s: r.s.Clone(), clock: clock.NewLamportClock(1), id: 1, dots: 1}
	c.clock.Observe(1)
	c.edit(t, milk, "qty", "2")
	c.add(1, "tea")
	c.move(0, 1)
	c.del(0)
	if !bytes.Equal(enc(t, r.s), before) {
		t.Fatal("changing the clone changed the original")
	}
}

func TestTombstoneBytes(t *testing.T) {
	r := newReplica(1)
	rec1, _ := r.add(0, "a")
	r.add(1, "b")
	if st := r.s.Stats(); st.TombstoneBytes != 0 {
		t.Fatalf("TombstoneBytes without tombstones = %d, want 0", st.TombstoneBytes)
	}
	r.edit(t, rec1, "qty", "5")
	r.edit(t, rec1, "qty", "6")
	r.del(1)

	live := listdoc.New()
	live.AddRecord(0, []byte("a"), clock.Dot{Replica: 1, Counter: 1}, clock.Lamport{Time: 1, Replica: 1})
	if _, err := live.EditField(rec1, "qty", []byte("6"), clock.Dot{Replica: 1, Counter: 4}, clock.Lamport{Time: 4, Replica: 1}); err != nil {
		t.Fatal(err)
	}
	wantValue(t, "live", live, record{rec1, [][2]string{{"name", "a"}, {"qty", "6"}}})
	st := r.s.Stats()
	if want := st.StateBytes - len(enc(t, live)); st.TombstoneBytes != want || want <= 0 {
		t.Fatalf("TombstoneBytes = %d, want %d", st.TombstoneBytes, want)
	}
}

func TestMaxCounter(t *testing.T) {
	a, b := newReplica(1), newReplica(2)
	want := func(name string, r *replica, counts map[clock.ReplicaID]uint64) {
		t.Helper()
		for id := clock.ReplicaID(0); id <= 3; id++ {
			if got := r.s.MaxCounter(id); got != counts[id] {
				t.Errorf("%s: MaxCounter(%d) = %d, want %d", name, id, got, counts[id])
			}
		}
	}
	want("empty", a, nil)
	milk, _ := a.add(0, "milk")
	a.edit(t, milk, "qty", "2")
	want("after add and edit", a, map[clock.ReplicaID]uint64{1: 2})
	b.merge(a)
	b.edit(t, milk, "note", "fresh")
	b.move(0, 0)
	want("after a merge and an edit of 2", b, map[clock.ReplicaID]uint64{1: 2, 2: 1})
	del := b.del(0)
	if got := del.MaxCounter(1); got != 2 {
		t.Errorf("delete delta: MaxCounter(1) = %d, want 2 from its tombstones", got)
	}
	want("after a delete", b, map[clock.ReplicaID]uint64{1: 2, 2: 1})
}
