package listdoc_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
	"github.com/StanislavSizhuk/crdtsim/crdt/ormap"
	"github.com/StanislavSizhuk/crdtsim/crdt/rga"
)

type fataler interface{ Fatalf(string, ...any) }

func opEnc(t fataler, d *listdoc.OpDoc) []byte {
	b, err := d.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func copyOp(t fataler, d *listdoc.OpDoc) *listdoc.OpDoc {
	var c listdoc.OpDoc
	if err := c.UnmarshalBinary(opEnc(t, d)); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}
	return &c
}

func mustApply(t fataler, d *listdoc.OpDoc, body []byte) {
	if err := d.ApplyOp(body); err != nil {
		t.Fatalf("ApplyOp: %v", err)
	}
}

// opReplica runs one history in both variants side by side: the lattice
// and the op list with its log of applied ops, one clock and one dot
// sequence.
type opReplica struct {
	st    *listdoc.State
	op    *listdoc.OpDoc
	clock *clock.LamportClock
	dots  uint64
	log   []int // indices into the history's ops, in apply order
	has   map[int]bool
}

// opHistory is a run of record ops and merges on several replicas. A merge
// of j into i joins the states and delivers to i the ops of j's log it has
// not applied, in j's log order, which is causal delivery.
type opHistory struct {
	reps []*opReplica
	ops  [][]byte
}

func (h *opHistory) apply(t fataler, r *opReplica, idx int, body []byte) {
	if idx == len(h.ops) {
		h.ops = append(h.ops, body)
	}
	mustApply(t, r.op, body)
	r.log = append(r.log, idx)
	r.has[idx] = true
	r.clock.Observe(r.op.MaxTime())
}

func (h *opHistory) merge(t fataler, i, j int) {
	to, from := h.reps[i], h.reps[j]
	to.st.Join(from.st)
	for _, idx := range from.log {
		if !to.has[idx] {
			h.apply(t, to, idx, h.ops[idx])
		}
	}
	to.clock.Observe(to.st.MaxTime())
}

// genOpHistory runs a random history; after every step the replica shows
// the same records and fields in both variants (D3), and both variants
// agree on whether an edit applies.
func genOpHistory(t *rapid.T) *opHistory {
	h := &opHistory{}
	for i := range rapid.IntRange(1, maxReplicas).Draw(t, "replicas") {
		h.reps = append(h.reps, &opReplica{st: listdoc.New(), op: listdoc.NewOpDoc(), clock: clock.NewLamportClock(clock.ReplicaID(i + 1)), has: map[int]bool{}})
	}
	for range rapid.IntRange(0, 25).Draw(t, "steps") {
		i := rapid.IntRange(0, len(h.reps)-1).Draw(t, "replica")
		r := h.reps[i]
		n := len(r.op.Records())
		switch rapid.IntRange(0, 4).Draw(t, "action") {
		case 0:
			h.merge(t, i, rapid.IntRange(0, len(h.reps)-1).Draw(t, "from"))
		case 1:
			r.dots++
			pos, v := rapid.IntRange(0, n).Draw(t, "pos"), rapid.SliceOfN(rapid.Byte(), 0, 3).Draw(t, "value")
			d, ts := clock.Dot{Replica: clock.ReplicaID(i + 1), Counter: r.dots}, r.clock.Tick()
			r.st.AddRecord(pos, v, d, ts)
			h.apply(t, r, len(h.ops), r.op.AddRecord(pos, v, d, ts))
		case 2:
			if n == 0 {
				continue
			}
			pos := rapid.IntRange(0, n-1).Draw(t, "pos")
			r.clock.Tick()
			r.st.DeleteRecord(pos)
			h.apply(t, r, len(h.ops), r.op.DeleteRecord(pos))
		case 3:
			if n == 0 {
				continue
			}
			rec := r.op.Records()[rapid.IntRange(0, n-1).Draw(t, "pos")]
			f, v := rapid.SampledFrom(fields).Draw(t, "field"), rapid.SliceOfN(rapid.Byte(), 0, 3).Draw(t, "value")
			r.dots++
			d, ts := clock.Dot{Replica: clock.ReplicaID(i + 1), Counter: r.dots}, r.clock.Tick()
			if _, err := r.st.EditField(rec, f, v, d, ts); err != nil {
				t.Fatalf("state EditField: %v", err)
			}
			body, err := r.op.EditField(rec, f, v, d, ts)
			if err != nil {
				t.Fatalf("op EditField: %v", err)
			}
			h.apply(t, r, len(h.ops), body)
		case 4:
			if n == 0 {
				continue
			}
			from, to := rapid.IntRange(0, n-1).Draw(t, "from"), rapid.IntRange(0, n-1).Draw(t, "to")
			id := r.clock.Tick()
			r.st.MoveRecord(from, to, id)
			h.apply(t, r, len(h.ops), r.op.MoveRecord(from, to, id))
		}
		if !bytes.Equal(r.op.ValueBytes(), r.st.ValueBytes()) {
			t.Fatalf("replica %d: op records %q, state records %q", i, r.op.Records(), r.st.Records())
		}
	}
	return h
}

// T9: concurrent ops generated from the same state commute: two record ops
// of two replicas, each with fresh dots and IDs.
func TestT9ConcurrentOpsCommute(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := genOpHistory(t)
		s := h.reps[rapid.IntRange(0, len(h.reps)-1).Draw(t, "state")].op
		tm := s.MaxTime() + 1
		gen := func(label string, r clock.ReplicaID) []byte {
			recs := s.Records()
			n := len(recs)
			id, d := clock.Lamport{Time: tm, Replica: r}, clock.Dot{Replica: r, Counter: 1}
			if n > 0 {
				switch rapid.IntRange(0, 3).Draw(t, label+" kind") {
				case 1:
					return s.DeleteRecord(rapid.IntRange(0, n-1).Draw(t, label+" pos"))
				case 2:
					b, err := s.EditField(recs[rapid.IntRange(0, n-1).Draw(t, label+" pos")], rapid.SampledFrom(fields).Draw(t, label+" field"), []byte(label), d, id)
					if err != nil {
						t.Fatalf("EditField: %v", err)
					}
					return b
				case 3:
					return s.MoveRecord(rapid.IntRange(0, n-1).Draw(t, label+" from"), rapid.IntRange(0, n-1).Draw(t, label+" to"), id)
				}
			}
			return s.AddRecord(rapid.IntRange(0, n).Draw(t, label+" pos"), []byte(label), d, id)
		}
		o1, o2 := gen("o1", 98), gen("o2", 99)
		x, y := copyOp(t, s), copyOp(t, s)
		mustApply(t, x, o1)
		mustApply(t, x, o2)
		mustApply(t, y, o2)
		mustApply(t, y, o1)
		if !bytes.Equal(opEnc(t, x), opEnc(t, y)) {
			t.Fatalf("apply(o1, o2) = %q, apply(o2, o1) = %q", x.Records(), y.Records())
		}
	})
}

// D3 on the type level: every replica of a history shows the same records,
// fields, copies and live sizes in both variants; only the order keeps
// tombstones in the op variant (D4).
func TestOpAndStateAgree(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := genOpHistory(t)
		for i, r := range h.reps {
			if !slices.Equal(r.op.Records(), r.st.Records()) || r.op.Duplicates() != r.st.Duplicates() || r.op.MaxTime() > r.st.MaxTime() {
				t.Fatalf("replica %d: op records %q, state records %q", i, r.op.Records(), r.st.Records())
			}
			for _, rec := range r.st.Records() {
				for _, f := range fields {
					ov, ook := r.op.Field(rec, f)
					sv, sok := r.st.Field(rec, f)
					if ook != sok || !bytes.Equal(ov, sv) {
						t.Fatalf("replica %d, %s/%s: op %q %v, state %q %v", i, rec, f, ov, ook, sv, sok)
					}
				}
			}
			os, ss := r.op.Stats(), r.st.Stats()
			if os.Live != ss.Live || os.PayloadBytes != ss.PayloadBytes || os.Tombstones > ss.Tombstones || os.StateBytes != len(opEnc(t, r.op)) {
				t.Fatalf("replica %d: op stats %+v, state stats %+v", i, os, ss)
			}
			// Both variants keep the order tombstones; only the state keeps
			// removed field writes (tech.md §5.3).
			if (os.TombstoneBytes == 0) != (os.Tombstones == 0) || (ss.TombstoneBytes == 0) != (ss.Tombstones == 0) || os.TombstoneBytes > ss.TombstoneBytes {
				t.Fatalf("replica %d: TombstoneBytes op %+v, state %+v", i, os, ss)
			}
		}
	})
}

// A delete hides the record with its fields in the op variant too, and a
// mutator only produces the op (tech.md §5.3).
func TestOpDeleteRecord(t *testing.T) {
	d := listdoc.NewOpDoc()
	dot := clock.Dot{Replica: 1, Counter: 1}
	add := d.AddRecord(0, []byte("milk"), dot, clock.Lamport{Time: 1, Replica: 1})
	if len(d.Records()) != 0 {
		t.Fatal("AddRecord applied the op")
	}
	mustApply(t, d, add)
	rec := listdoc.RecordID(dot)
	edit, err := d.EditField(rec, "qty", []byte("2"), clock.Dot{Replica: 1, Counter: 2}, clock.Lamport{Time: 2, Replica: 1})
	if err != nil {
		t.Fatal(err)
	}
	mustApply(t, d, edit)
	if _, err := d.EditField(rec, "colour", nil, clock.Dot{Replica: 1, Counter: 3}, clock.Lamport{Time: 3, Replica: 1}); err == nil || errors.Is(err, crdt.ErrNoop) {
		t.Fatalf("EditField of an unknown field = %v, want an error", err)
	}
	del := d.DeleteRecord(0)
	if len(d.Records()) != 1 {
		t.Fatal("DeleteRecord applied the op")
	}
	mustApply(t, d, del)
	if len(d.Records()) != 0 || d.Stats().Live != 0 || d.Stats().Tombstones != 1 {
		t.Fatalf("after delete: %q, %+v; want no records and the order tombstone only", d.Records(), d.Stats())
	}
	if _, ok := d.Field(rec, "qty"); ok {
		t.Fatal("a field of a deleted record is visible")
	}
	if _, err := d.EditField(rec, "qty", nil, clock.Dot{Replica: 1, Counter: 3}, clock.Lamport{Time: 3, Replica: 1}); !errors.Is(err, crdt.ErrNoop) {
		t.Fatalf("EditField of a deleted record = %v, want ErrNoop", err)
	}
}

// T7 for the op bodies of tech.md §5.4: the tag, then the part bodies as
// bytes, the field deletes as a collection.
func TestOpEncoding(t *testing.T) {
	ins := rga.InsertOp{ID: clock.Lamport{Time: 2, Replica: 1}, Value: []byte("r1.1")}
	put := ormap.PutOp{Key: "r1.1/name", Value: []byte("v"), Dot: clock.Dot{Replica: 1, Counter: 1}, TS: clock.Lamport{Time: 2, Replica: 1}}
	del := rga.DeleteOp{ID: ins.ID}
	fd := ormap.DeleteOp{Key: "r1.1/name", Dots: []clock.Dot{put.Dot}}
	mv := rga.MoveOp{From: ins.ID, ID: clock.Lamport{Time: 3, Replica: 1}, Value: ins.Value}
	part := func(o interface{ MarshalBinary() ([]byte, error) }) []byte {
		b, _ := o.MarshalBinary()
		return b
	}
	tests := []struct {
		op    interface{ MarshalBinary() ([]byte, error) }
		tag   byte
		parts [][]byte
	}{
		{listdoc.AddRecordOp{Insert: ins, Put: put}, 1, [][]byte{part(ins), part(put)}},
		{listdoc.DeleteRecordOp{Delete: del, Fields: []ormap.DeleteOp{fd}}, 2, [][]byte{part(del), nil, part(fd)}},
		{listdoc.EditFieldOp{Put: put}, 3, [][]byte{part(put)}},
		{listdoc.MoveRecordOp{Move: mv}, 4, [][]byte{part(mv)}},
	}
	for _, tt := range tests {
		var w codec.Writer
		w.Byte(tt.tag)
		for _, p := range tt.parts {
			if p == nil {
				w.Count(1) // the field deletes that follow
				continue
			}
			w.Bytes(p)
		}
		b := part(tt.op)
		if !bytes.Equal(b, w.Data()) {
			t.Errorf("%T encoding %x, want %x", tt.op, b, w.Data())
		}
		d := listdoc.NewOpDoc()
		if tt.tag == 1 {
			mustApply(t, d, b)
			if !slices.Equal(d.Records(), []string{"r1.1"}) {
				t.Errorf("applied AddRecordOp: %q", d.Records())
			}
		}
	}
}

func TestApplyOpRejectsCorruptBody(t *testing.T) {
	part := func(o interface{ MarshalBinary() ([]byte, error) }) []byte {
		b, _ := o.MarshalBinary()
		return b
	}
	ins := part(rga.InsertOp{ID: clock.Lamport{Time: 1, Replica: 1}, Value: []byte("r1.1")})
	put := part(ormap.PutOp{Key: "r1.1/name", Dot: clock.Dot{Replica: 1, Counter: 1}, TS: clock.Lamport{Time: 1, Replica: 1}})
	frame := func(tag byte, parts ...[]byte) []byte {
		var w codec.Writer
		w.Byte(tag)
		for _, p := range parts {
			w.Bytes(p)
		}
		return w.Data()
	}
	for _, body := range [][]byte{
		nil,
		{5},
		frame(1, ins),
		frame(1, put, ins),
		frame(1, ins, append(append([]byte{}, put...), 0)),
		frame(3, ins),
		frame(4, ins),
		append(frame(2, part(rga.DeleteOp{ID: clock.Lamport{Time: 1, Replica: 1}})), 1),
		append(frame(1, ins, put), 0),
	} {
		d := listdoc.NewOpDoc()
		if err := d.ApplyOp(body); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("ApplyOp(%x) = %v, want ErrCorrupt", body, err)
		}
		if len(d.Records()) != 0 || d.Stats().Tombstones != 0 {
			t.Errorf("rejected body %x changed the list", body)
		}
	}
}

// T8 for the op variant: any input is an error or applies, and a decoded
// op state re-encodes to the input; never a panic.
func FuzzOpDecode(f *testing.F) {
	d := listdoc.NewOpDoc()
	add := d.AddRecord(0, []byte("v"), clock.Dot{Replica: 1, Counter: 1}, clock.Lamport{Time: 1, Replica: 1})
	f.Add(add)
	_ = d.ApplyOp(add)
	f.Add(d.DeleteRecord(0))
	f.Add(d.MoveRecord(0, 0, clock.Lamport{Time: 2, Replica: 1}))
	b, _ := d.MarshalBinary()
	f.Add(b)
	f.Fuzz(func(t *testing.T, data []byte) {
		d := listdoc.NewOpDoc()
		if err := d.ApplyOp(data); err != nil && !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
		var c listdoc.OpDoc
		if err := c.UnmarshalBinary(data); err == nil {
			if got := opEnc(t, &c); !bytes.Equal(got, data) {
				t.Fatalf("state %x re-encodes to %x", data, got)
			}
		} else if !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
	})
}
