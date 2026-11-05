package rga_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/rga"
)

type fataler interface{ Fatalf(string, ...any) }

func opEnc(t fataler, l *rga.OpList) []byte {
	b, err := l.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func copyOp(t fataler, l *rga.OpList) *rga.OpList {
	var c rga.OpList
	if err := c.UnmarshalBinary(opEnc(t, l)); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}
	return &c
}

func mustApply(t fataler, l *rga.OpList, body []byte) {
	if err := l.ApplyOp(body); err != nil {
		t.Fatalf("ApplyOp: %v", err)
	}
}

func opValues(l *rga.OpList) []string {
	var out []string
	for _, v := range l.Values() {
		out = append(out, string(v))
	}
	return out
}

// opReplica runs one history in both variants side by side: the lattice and
// the op list with its log of applied ops, and one clock.
type opReplica struct {
	st    *rga.State
	op    *rga.OpList
	clock *clock.LamportClock
	log   []int // indices into the opHistory's ops, in apply order
	has   map[int]bool
}

// opHistory is a run of inserts, deletes, moves and merges on several
// replicas. A merge of j into i joins the states and delivers to i the ops
// of j's log it has not applied, in j's log order, which is causal
// delivery.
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

// genOpHistory runs a random history. After every step the replica shows the
// same list in both variants (D3): inserts land at the asked index in both,
// and the op list's view, kept up to date as ops apply, matches a rebuilt
// one.
func genOpHistory(t *rapid.T) *opHistory {
	h := &opHistory{}
	for i := range rapid.IntRange(1, maxReplicas).Draw(t, "replicas") {
		h.reps = append(h.reps, &opReplica{st: rga.New(), op: rga.NewOpList(), clock: clock.NewLamportClock(clock.ReplicaID(i + 1)), has: map[int]bool{}})
	}
	for range rapid.IntRange(0, 25).Draw(t, "steps") {
		i := rapid.IntRange(0, len(h.reps)-1).Draw(t, "replica")
		r := h.reps[i]
		n := r.op.Len()
		switch rapid.IntRange(0, 3).Draw(t, "action") {
		case 0:
			h.merge(t, i, rapid.IntRange(0, len(h.reps)-1).Draw(t, "from"))
		case 1:
			k, v := rapid.IntRange(0, n).Draw(t, "at"), rapid.SliceOfN(rapid.Byte(), 0, 3).Draw(t, "value")
			id := r.clock.Tick()
			r.st.InsertAt(k, v, id)
			h.apply(t, r, len(h.ops), r.op.InsertAt(k, v, id))
			if !bytes.Equal(r.op.At(k), v) {
				t.Fatalf("op insert at %d landed elsewhere: %q", k, opValues(r.op))
			}
		case 2:
			if n == 0 {
				continue
			}
			k := rapid.IntRange(0, n-1).Draw(t, "at")
			r.clock.Tick()
			r.st.DeleteAt(k)
			h.apply(t, r, len(h.ops), r.op.DeleteAt(k))
		case 3:
			if n == 0 {
				continue
			}
			from, to := rapid.IntRange(0, n-1).Draw(t, "from"), rapid.IntRange(0, n-1).Draw(t, "to")
			v := r.op.At(from)
			id := r.clock.Tick()
			r.st.Move(from, to, id)
			h.apply(t, r, len(h.ops), r.op.Move(from, to, id))
			if !bytes.Equal(r.op.At(to), v) {
				t.Fatalf("op move to %d landed elsewhere: %q", to, opValues(r.op))
			}
		}
		if !bytes.Equal(r.op.ValueBytes(), r.st.ValueBytes()) {
			t.Fatalf("replica %d: op list %q, state list %q", i, opValues(r.op), r.st.Values())
		}
		if !slices.Equal(opValues(copyOp(t, r.op)), opValues(r.op)) {
			t.Fatalf("replica %d: kept view %q differs from the rebuilt one", i, opValues(r.op))
		}
	}
	return h
}

// genOp returns the body of a random op issued on l, which does not apply
// it; inserts and moves get the node ID id. An empty list only inserts.
func genOp(t *rapid.T, l *rga.OpList, label string, id clock.Lamport) []byte {
	n := l.Len()
	switch rapid.IntRange(0, 2).Draw(t, label+" kind") {
	case 1:
		if n > 0 {
			return l.DeleteAt(rapid.IntRange(0, n-1).Draw(t, label+" at"))
		}
	case 2:
		if n > 0 {
			return l.Move(rapid.IntRange(0, n-1).Draw(t, label+" from"), rapid.IntRange(0, n-1).Draw(t, label+" to"), id)
		}
	}
	return l.InsertAt(rapid.IntRange(0, n).Draw(t, label+" at"), []byte(label), id)
}

// T9: concurrent ops generated from the same state commute: inserts with
// concurrent IDs at any position, deletes and moves, of the same element
// or not.
func TestT9ConcurrentOpsCommute(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := genOpHistory(t)
		s := h.reps[rapid.IntRange(0, len(h.reps)-1).Draw(t, "state")].op
		tm := s.MaxTime() + 1
		o1 := genOp(t, s, "o1", clock.Lamport{Time: tm, Replica: 98})
		o2 := genOp(t, s, "o2", clock.Lamport{Time: tm, Replica: 99})
		x, y := copyOp(t, s), copyOp(t, s)
		mustApply(t, x, o1)
		mustApply(t, x, o2)
		mustApply(t, y, o2)
		mustApply(t, y, o1)
		if !bytes.Equal(opEnc(t, x), opEnc(t, y)) || !slices.Equal(opValues(x), opValues(y)) {
			t.Fatalf("apply(o1, o2) = %q, apply(o2, o1) = %q", opValues(x), opValues(y))
		}
	})
}

// D3 on the type level: every replica of a history holds the same nodes
// and tombstones in both variants; tombstones stay in op mode (D4).
func TestOpAndStateAgree(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := genOpHistory(t)
		for i, r := range h.reps {
			if !bytes.Equal(opEnc(t, r.op), enc(t, r.st)) || r.op.Stats() != r.st.Stats() || r.op.MaxTime() != r.st.MaxTime() {
				t.Fatalf("replica %d: op %+v, state %+v", i, r.op.Stats(), r.st.Stats())
			}
		}
	})
}

// A mutator of the op variant only produces the op (tech.md §5.3), and the
// mutators keep the panics of the state variant.
func TestOpMutators(t *testing.T) {
	l := rga.NewOpList()
	ins := l.InsertAt(0, []byte("a"), clock.Lamport{Time: 1, Replica: 1})
	if l.Len() != 0 {
		t.Fatal("InsertAt applied the op")
	}
	mustApply(t, l, ins)
	del, mv := l.DeleteAt(0), l.Move(0, 0, clock.Lamport{Time: 2, Replica: 1})
	if l.Len() != 1 || l.Stats().Tombstones != 0 {
		t.Fatal("DeleteAt or Move applied the op")
	}
	for name, f := range map[string]func(){
		"insert out of range": func() { l.InsertAt(2, nil, clock.Lamport{Time: 5, Replica: 1}) },
		"insert old ID":       func() { l.InsertAt(0, nil, clock.Lamport{Time: 1, Replica: 2}) },
		"delete out of range": func() { l.DeleteAt(1) },
		"move out of range":   func() { l.Move(0, 1, clock.Lamport{Time: 5, Replica: 1}) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s did not panic", name)
				}
			}()
			f()
		}()
	}
	c := copyOp(t, l)
	mustApply(t, l, del)
	mustApply(t, c, mv)
	if l.Len() != 0 || l.Stats().Tombstones != 1 || !slices.Equal(opValues(c), []string{"a"}) || c.Stats().Tombstones != 1 {
		t.Fatalf("after delete %q %+v, after move %q %+v", opValues(l), l.Stats(), opValues(c), c.Stats())
	}
}

// Two concurrent moves of one element leave two copies in the op variant
// too (D6).
func TestOpConcurrentMovesDuplicate(t *testing.T) {
	l := rga.NewOpList()
	mustApply(t, l, l.InsertAt(0, []byte("a"), clock.Lamport{Time: 1, Replica: 1}))
	mustApply(t, l, l.InsertAt(1, []byte("b"), clock.Lamport{Time: 2, Replica: 1}))
	m1 := l.Move(0, 1, clock.Lamport{Time: 3, Replica: 1})
	m2 := l.Move(0, 1, clock.Lamport{Time: 3, Replica: 2})
	mustApply(t, l, m1)
	mustApply(t, l, m2)
	if got := opValues(l); !slices.Equal(got, []string{"b", "a", "a"}) {
		t.Fatalf("after two concurrent moves %q, want b a a", got)
	}
}

// T7 for the op bodies of tech.md §5.4.
func TestOpEncoding(t *testing.T) {
	from, nid, origin := clock.Lamport{Time: 2, Replica: 3}, clock.Lamport{Time: 5, Replica: 1}, clock.Lamport{Time: 4, Replica: 2}
	v := []byte("val")
	var w codec.Writer
	w.Byte(1)
	w.Lamport(nid)
	w.Lamport(origin)
	w.Bytes(v)
	if b, _ := (rga.InsertOp{ID: nid, Origin: origin, Value: v}).MarshalBinary(); !bytes.Equal(b, w.Data()) {
		t.Errorf("InsertOp encoding %x, want %x", b, w.Data())
	}
	w = codec.Writer{}
	w.Byte(2)
	w.Lamport(from)
	if b, _ := (rga.DeleteOp{ID: from}).MarshalBinary(); !bytes.Equal(b, w.Data()) {
		t.Errorf("DeleteOp encoding %x, want %x", b, w.Data())
	}
	w = codec.Writer{}
	w.Byte(3)
	w.Lamport(from)
	w.Lamport(nid)
	w.Lamport(origin)
	w.Bytes(v)
	b, _ := (rga.MoveOp{From: from, ID: nid, Origin: origin, Value: v}).MarshalBinary()
	if !bytes.Equal(b, w.Data()) {
		t.Errorf("MoveOp encoding %x, want %x", b, w.Data())
	}
	var m rga.MoveOp
	if err := m.UnmarshalBinary(b); err != nil || m.From != from || m.ID != nid || m.Origin != origin || !bytes.Equal(m.Value, v) {
		t.Errorf("MoveOp roundtrip: %+v, %v", m, err)
	}
}

func TestApplyOpRejectsCorruptBody(t *testing.T) {
	enc := func(o interface{ MarshalBinary() ([]byte, error) }) []byte {
		b, _ := o.MarshalBinary()
		return b
	}
	l := rga.NewOpList()
	mustApply(t, l, l.InsertAt(0, []byte("a"), clock.Lamport{Time: 1, Replica: 1}))
	before := opEnc(t, l)
	for _, body := range [][]byte{
		nil,
		{4},
		enc(rga.InsertOp{ID: clock.Lamport{Replica: 1}}),
		enc(rga.InsertOp{ID: clock.Lamport{Time: 2, Replica: 1}, Origin: clock.Lamport{Time: 2, Replica: 2}}),
		enc(rga.InsertOp{ID: clock.Lamport{Time: 2, Replica: 1}, Origin: clock.Lamport{Replica: 2}}),
		enc(rga.InsertOp{ID: clock.Lamport{Time: 1, Replica: 1}, Value: []byte("b")}), // the ID names node a
		enc(rga.DeleteOp{}),
		enc(rga.MoveOp{From: clock.Lamport{Time: 3, Replica: 1}, ID: clock.Lamport{Time: 3, Replica: 2}}),
		enc(rga.MoveOp{From: clock.Lamport{Time: 1, Replica: 1}, ID: clock.Lamport{Time: 1, Replica: 1}, Value: []byte("b")}),
		append(enc(rga.DeleteOp{ID: clock.Lamport{Time: 1, Replica: 1}}), 0),
	} {
		if err := l.ApplyOp(body); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("ApplyOp(%x) = %v, want ErrCorrupt", body, err)
		}
		if !bytes.Equal(opEnc(t, l), before) {
			t.Errorf("rejected body %x changed the list", body)
		}
	}
}

// T8 for the op variant: any input is an error or applies; never a panic.
func FuzzOpDecode(f *testing.F) {
	l := rga.NewOpList()
	ins := l.InsertAt(0, []byte("a"), clock.Lamport{Time: 1, Replica: 1})
	f.Add(ins)
	_ = l.ApplyOp(ins)
	f.Add(l.DeleteAt(0))
	f.Add(l.Move(0, 0, clock.Lamport{Time: 2, Replica: 1}))
	f.Fuzz(func(t *testing.T, data []byte) {
		l := rga.NewOpList()
		_ = l.ApplyOp(ins)
		if err := l.ApplyOp(data); err != nil && !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
		if !slices.Equal(opValues(copyOp(t, l)), opValues(l)) {
			t.Fatalf("after %x the kept view %q differs from the rebuilt one", data, opValues(l))
		}
	})
}
