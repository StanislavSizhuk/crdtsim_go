package ormap_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/ormap"
)

type fataler interface{ Fatalf(string, ...any) }

func opEnc(t fataler, m *ormap.OpMap) []byte {
	b, err := m.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func copyOp(t fataler, m *ormap.OpMap) *ormap.OpMap {
	var c ormap.OpMap
	if err := c.UnmarshalBinary(opEnc(t, m)); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}
	return &c
}

func mustApply(t fataler, m *ormap.OpMap, body []byte) {
	if err := m.ApplyOp(body); err != nil {
		t.Fatalf("ApplyOp: %v", err)
	}
}

// replica runs one history in both variants side by side: the lattice and
// the op map with its log of applied ops, one clock and one dot sequence.
type replica struct {
	st    *ormap.State
	op    *ormap.OpMap
	clock *clock.LamportClock
	dots  uint64
	log   []int // indices into the history's ops, in apply order
	has   map[int]bool
}

// history is a run of puts, deletes and merges on several replicas. A
// merge of j into i joins the states and delivers to i the ops of j's log
// it has not applied, in j's log order, which is causal delivery.
type history struct {
	reps []*replica
	ops  [][]byte
}

func (h *history) apply(t fataler, r *replica, idx int, body []byte) {
	if idx == len(h.ops) {
		h.ops = append(h.ops, body)
	}
	mustApply(t, r.op, body)
	r.log = append(r.log, idx)
	r.has[idx] = true
	r.clock.Observe(r.op.MaxTime())
}

func (h *history) merge(t fataler, i, j int) {
	to, from := h.reps[i], h.reps[j]
	to.st.Join(from.st)
	for _, idx := range from.log {
		if !to.has[idx] {
			h.apply(t, to, idx, h.ops[idx])
		}
	}
	if to.op.MaxTime() != to.st.MaxTime() {
		t.Fatalf("replica %d: op MaxTime %d, state MaxTime %d", i, to.op.MaxTime(), to.st.MaxTime())
	}
}

// genHistory runs a random history and checks after every local op that
// both variants agree on whether it applies (D3).
func genHistory(t *rapid.T) *history {
	h := &history{}
	for i := range rapid.IntRange(1, maxReplicas).Draw(t, "replicas") {
		h.reps = append(h.reps, &replica{st: ormap.New(), op: ormap.NewOpMap(), clock: clock.NewLamportClock(replicaID(i)), has: map[int]bool{}})
	}
	for range rapid.IntRange(0, 25).Draw(t, "steps") {
		i := rapid.IntRange(0, len(h.reps)-1).Draw(t, "replica")
		r := h.reps[i]
		switch rapid.IntRange(0, 2).Draw(t, "action") {
		case 0:
			h.merge(t, i, rapid.IntRange(0, len(h.reps)-1).Draw(t, "from"))
		case 1:
			r.dots++
			k, v := genKey(t, "key"), genValue(t, "value")
			d, ts := clock.Dot{Replica: replicaID(i), Counter: r.dots}, r.clock.Tick()
			r.st.Put(k, v, d, ts)
			h.apply(t, r, len(h.ops), r.op.Put(k, v, d, ts))
		case 2:
			k := genKey(t, "key")
			_, serr := r.st.Delete(k)
			body, oerr := r.op.Delete(k)
			if errors.Is(serr, crdt.ErrNoop) != errors.Is(oerr, crdt.ErrNoop) {
				t.Fatalf("delete %q: state %v, op %v", k, serr, oerr)
			}
			if oerr == nil {
				h.apply(t, r, len(h.ops), body)
			}
		}
	}
	return h
}

// T9: concurrent ops generated from the same state commute: puts with
// fresh dots and concurrent timestamps, and deletes of observed writes, of
// the same key or not.
func TestT9ConcurrentOpsCommute(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := genHistory(t)
		s := h.reps[rapid.IntRange(0, len(h.reps)-1).Draw(t, "state")].op
		gen := func(label string, r clock.ReplicaID) []byte {
			k := genKey(t, label+" key")
			if rapid.Bool().Draw(t, label+" delete") {
				if body, err := s.Delete(k); err == nil {
					return body
				}
			}
			return s.Put(k, genValue(t, label+" value"), clock.Dot{Replica: r, Counter: 1}, clock.Lamport{Time: s.MaxTime() + 1, Replica: r})
		}
		o1, o2 := gen("o1", 98), gen("o2", 99)
		x, y := copyOp(t, s), copyOp(t, s)
		mustApply(t, x, o1)
		mustApply(t, x, o2)
		mustApply(t, y, o2)
		mustApply(t, y, o1)
		if !bytes.Equal(opEnc(t, x), opEnc(t, y)) {
			t.Fatalf("apply(o1, o2) != apply(o2, o1)")
		}
	})
}

// D3 on the type level: every replica of a history shows the same value
// and live sizes in both variants; the op variant keeps no tombstones (D4).
func TestOpAndStateAgree(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := genHistory(t)
		for i, r := range h.reps {
			if !bytes.Equal(r.op.ValueBytes(), r.st.ValueBytes()) || !slices.Equal(r.op.Keys(), r.st.Keys()) {
				t.Fatalf("replica %d: op value %x, state value %x", i, r.op.ValueBytes(), r.st.ValueBytes())
			}
			for _, k := range universe {
				ov, ook := r.op.Get(k)
				sv, sok := r.st.Get(k)
				if ook != sok || !bytes.Equal(ov, sv) {
					t.Fatalf("replica %d, key %q: op %q %v, state %q %v", i, k, ov, ook, sv, sok)
				}
			}
			os, ss := r.op.Stats(), r.st.Stats()
			if os.Live != ss.Live || os.PayloadBytes != ss.PayloadBytes || os.Tombstones != 0 || os.TombstoneBytes != 0 || os.StateBytes != len(opEnc(t, r.op)) {
				t.Fatalf("replica %d: op stats %+v, state stats %+v", i, os, ss)
			}
			// The op variant holds exactly the live writes, encoded as the
			// entries part of the state (tech.md §5.4), so the state without
			// its tombstones is the op encoding plus an empty removed set:
			// one count byte (TombstoneBytes, §5.3).
			if want := ss.StateBytes - os.StateBytes - 1; ss.TombstoneBytes != want || (want == 0) != (ss.Tombstones == 0) {
				t.Fatalf("replica %d: TombstoneBytes %d, want %d (%d tombstones)", i, ss.TombstoneBytes, want, ss.Tombstones)
			}
		}
	})
}

// Put ∥ Delete in the op variant (T10, D5): the key stays with the value of
// the put, in either order; of two concurrent puts the larger timestamp
// wins.
func TestOpSemantics(t *testing.T) {
	m := ormap.NewOpMap()
	mustApply(t, m, m.Put("k", []byte("a"), clock.Dot{Replica: 1, Counter: 1}, clock.Lamport{Time: 1, Replica: 1}))
	del, err := m.Delete("k")
	if err != nil {
		t.Fatal(err)
	}
	put := m.Put("k", []byte("b"), clock.Dot{Replica: 2, Counter: 1}, clock.Lamport{Time: 2, Replica: 2})
	put2 := m.Put("k", []byte("c"), clock.Dot{Replica: 3, Counter: 1}, clock.Lamport{Time: 2, Replica: 3})
	for _, order := range [][][]byte{{del, put}, {put, del}} {
		c := copyOp(t, m)
		for _, b := range order {
			mustApply(t, c, b)
		}
		if v, ok := c.Get("k"); !ok || string(v) != "b" {
			t.Fatalf("after delete ∥ put: %q, %v; want b", v, ok)
		}
	}
	for _, order := range [][][]byte{{put, put2}, {put2, put}} {
		c := copyOp(t, m)
		for _, b := range order {
			mustApply(t, c, b)
		}
		if v, _ := c.Get("k"); string(v) != "c" {
			t.Fatalf("of two concurrent puts %q won, want c with the larger timestamp", v)
		}
	}
	mustApply(t, m, del)
	if _, ok := m.Get("k"); ok || len(m.Keys()) != 0 || m.Stats().Tombstones != 0 {
		t.Fatal("a delete of every write left the key or a tombstone")
	}
	if _, err := m.Delete("k"); !errors.Is(err, crdt.ErrNoop) {
		t.Fatalf("Delete of an absent key = %v, want ErrNoop", err)
	}
}

// A mutator of the op variant only produces the op (tech.md §5.3); Put
// copies the value.
func TestOpMutatorsDoNotApply(t *testing.T) {
	m := ormap.NewOpMap()
	v := []byte("a")
	put := m.Put("k", v, clock.Dot{Replica: 1, Counter: 1}, clock.Lamport{Time: 1, Replica: 1})
	v[0] = 'z'
	if _, ok := m.Get("k"); ok {
		t.Fatal("Put applied the op")
	}
	mustApply(t, m, put)
	if _, err := m.Delete("k"); err != nil {
		t.Fatal(err)
	}
	if got, ok := m.Get("k"); !ok || string(got) != "a" {
		t.Fatalf("value %q, %v; want a, and Delete must not apply", got, ok)
	}
}

// A put whose dot carries another write is corrupt and changes nothing.
func TestApplyOpDotConflict(t *testing.T) {
	m := ormap.NewOpMap()
	d := clock.Dot{Replica: 1, Counter: 1}
	mustApply(t, m, m.Put("k", []byte("a"), d, clock.Lamport{Time: 1, Replica: 1}))
	before := opEnc(t, m)
	for _, body := range [][]byte{
		m.Put("k", []byte("b"), d, clock.Lamport{Time: 1, Replica: 1}),
		m.Put("other", []byte("a"), d, clock.Lamport{Time: 1, Replica: 1}),
	} {
		if err := m.ApplyOp(body); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("ApplyOp of a conflicting write = %v, want ErrCorrupt", err)
		}
		if !bytes.Equal(opEnc(t, m), before) {
			t.Error("a rejected write changed the map")
		}
	}
}

// T7 for the op bodies of tech.md §5.4.
func TestOpEncoding(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		k, v := genKey(t, "key"), genValue(t, "value")
		d := clock.Dot{Replica: 2, Counter: rapid.Uint64Range(1, 9).Draw(t, "c")}
		ts := clock.Lamport{Time: rapid.Uint64Range(1, 9).Draw(t, "time"), Replica: 2}
		ds := []clock.Dot{{Replica: 1, Counter: 2}, {Replica: 3, Counter: 1}}
		put, _ := ormap.PutOp{Key: k, Value: v, Dot: d, TS: ts, Replaces: ds}.MarshalBinary()
		var w codec.Writer
		w.Byte(1)
		w.Text(k)
		w.Bytes(v)
		w.Dot(d)
		w.Lamport(ts)
		w.Count(2)
		w.Dot(ds[0])
		w.Dot(ds[1])
		if !bytes.Equal(put, w.Data()) {
			t.Fatalf("PutOp encoding %x, want %x", put, w.Data())
		}
		var p ormap.PutOp
		if err := p.UnmarshalBinary(put); err != nil || p.Key != k || !bytes.Equal(p.Value, v) || p.Dot != d || p.TS != ts || !slices.Equal(p.Replaces, ds) {
			t.Fatalf("PutOp roundtrip: %+v, %v", p, err)
		}
		del, _ := ormap.DeleteOp{Key: k, Dots: ds}.MarshalBinary()
		w = codec.Writer{}
		w.Byte(2)
		w.Text(k)
		w.Count(2)
		w.Dot(ds[0])
		w.Dot(ds[1])
		if !bytes.Equal(del, w.Data()) {
			t.Fatalf("DeleteOp encoding %x, want %x", del, w.Data())
		}
		var dl ormap.DeleteOp
		if err := dl.UnmarshalBinary(del); err != nil || dl.Key != k || !slices.Equal(dl.Dots, ds) {
			t.Fatalf("DeleteOp roundtrip: %+v, %v", dl, err)
		}
		h := genHistory(t)
		m := h.reps[0].op
		if got := copyOp(t, m); !bytes.Equal(opEnc(t, got), opEnc(t, m)) || !bytes.Equal(got.ValueBytes(), m.ValueBytes()) {
			t.Fatal("OpMap roundtrip changed the map")
		}
	})
}

func TestApplyOpRejectsCorruptBody(t *testing.T) {
	enc := func(o interface{ MarshalBinary() ([]byte, error) }) []byte {
		b, _ := o.MarshalBinary()
		return b
	}
	ts := clock.Lamport{Time: 1, Replica: 1}
	for _, body := range [][]byte{
		nil,
		{3},
		enc(ormap.PutOp{Key: "k", Dot: clock.Dot{Replica: 1}, TS: ts}),
		enc(ormap.PutOp{Key: "k", Dot: clock.Dot{Replica: 1, Counter: 1}}),
		enc(ormap.PutOp{Key: "k", Dot: clock.Dot{Replica: 1, Counter: 1}, TS: ts, Replaces: []clock.Dot{{Replica: 2, Counter: 1}, {Replica: 1, Counter: 1}}}),
		enc(ormap.DeleteOp{Key: "k"}),
		append(enc(ormap.DeleteOp{Key: "k", Dots: []clock.Dot{{Replica: 1, Counter: 1}}}), 0),
	} {
		m := ormap.NewOpMap()
		if err := m.ApplyOp(body); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("ApplyOp(%x) = %v, want ErrCorrupt", body, err)
		}
		if len(m.Keys()) != 0 {
			t.Errorf("rejected body %x changed the map", body)
		}
	}
}

// T8 for the op variant: any input is an error or applies, and a decoded
// op state re-encodes to the input; never a panic.
func FuzzOpDecode(f *testing.F) {
	m := ormap.NewOpMap()
	put := m.Put("a", []byte("v"), clock.Dot{Replica: 1, Counter: 1}, clock.Lamport{Time: 1, Replica: 1})
	f.Add(put)
	_ = m.ApplyOp(put)
	del, _ := m.Delete("a")
	f.Add(del)
	b, _ := m.MarshalBinary()
	f.Add(b)
	f.Fuzz(func(t *testing.T, data []byte) {
		m := ormap.NewOpMap()
		if err := m.ApplyOp(data); err != nil && !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
		var c ormap.OpMap
		if err := c.UnmarshalBinary(data); err == nil {
			if got := opEnc(t, &c); !bytes.Equal(got, data) {
				t.Fatalf("state %x re-encodes to %x", data, got)
			}
		} else if !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
	})
}
