package orset_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/orset"
)

type fataler interface{ Fatalf(string, ...any) }

func opEnc(t fataler, s *orset.OpSet) []byte {
	b, err := s.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func copyOp(t fataler, s *orset.OpSet) *orset.OpSet {
	var c orset.OpSet
	if err := c.UnmarshalBinary(opEnc(t, s)); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}
	return &c
}

func mustApply(t fataler, s *orset.OpSet, body []byte) {
	if err := s.ApplyOp(body); err != nil {
		t.Fatalf("ApplyOp: %v", err)
	}
}

// replica runs one history in both variants side by side: the lattice and
// the op set with its log of applied ops.
type replica struct {
	st   *orset.State
	op   *orset.OpSet
	dots uint64
	log  []int // indices into the history's ops, in apply order
	has  map[int]bool
}

// history is a run of adds, removes and merges on several replicas. A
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
}

func (h *history) merge(t fataler, i, j int) {
	to, from := h.reps[i], h.reps[j]
	to.st.Join(from.st)
	for _, idx := range from.log {
		if !to.has[idx] {
			h.apply(t, to, idx, h.ops[idx])
		}
	}
}

// genHistory runs a random history and checks after every local op that
// both variants agree on whether it applies (D3).
func genHistory(t *rapid.T) *history {
	h := &history{}
	for range rapid.IntRange(1, maxReplicas).Draw(t, "replicas") {
		h.reps = append(h.reps, &replica{st: orset.New(), op: orset.NewOpSet(), has: map[int]bool{}})
	}
	for range rapid.IntRange(0, 25).Draw(t, "steps") {
		i := rapid.IntRange(0, len(h.reps)-1).Draw(t, "replica")
		r := h.reps[i]
		switch rapid.IntRange(0, 2).Draw(t, "action") {
		case 0:
			h.merge(t, i, rapid.IntRange(0, len(h.reps)-1).Draw(t, "from"))
		case 1:
			r.dots++
			d, e := clock.Dot{Replica: replicaID(i), Counter: r.dots}, genElem(t, "elem")
			r.st.Add(e, d)
			h.apply(t, r, len(h.ops), r.op.Add(e, d))
		case 2:
			e := genElem(t, "elem")
			_, serr := r.st.Remove(e)
			body, oerr := r.op.Remove(e)
			if errors.Is(serr, crdt.ErrNoop) != errors.Is(oerr, crdt.ErrNoop) {
				t.Fatalf("remove %q: state %v, op %v", e, serr, oerr)
			}
			if oerr == nil {
				h.apply(t, r, len(h.ops), body)
			}
		}
	}
	return h
}

// T9: concurrent ops generated from the same state commute: adds of new
// tags and removes of the observed ones, of the same element or not.
func TestT9ConcurrentOpsCommute(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := genHistory(t)
		s := h.reps[rapid.IntRange(0, len(h.reps)-1).Draw(t, "state")].op
		gen := func(label string, r clock.ReplicaID) []byte {
			e := genElem(t, label+" elem")
			if rapid.Bool().Draw(t, label+" remove") {
				if body, err := s.Remove(e); err == nil {
					return body
				}
			}
			return s.Add(e, clock.Dot{Replica: r, Counter: 1})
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
			if !bytes.Equal(r.op.ValueBytes(), r.st.ValueBytes()) || !slices.Equal(r.op.Elems(), r.st.Elems()) {
				t.Fatalf("replica %d: op value %x, state value %x", i, r.op.ValueBytes(), r.st.ValueBytes())
			}
			os, ss := r.op.Stats(), r.st.Stats()
			if os.Live != ss.Live || os.PayloadBytes != ss.PayloadBytes || os.Tombstones != 0 || os.TombstoneBytes != 0 || os.StateBytes != len(opEnc(t, r.op)) {
				t.Fatalf("replica %d: op stats %+v, state stats %+v", i, os, ss)
			}
			// The op variant holds exactly the live tags, encoded as the adds
			// part of the state (tech.md §5.4), so the state without its
			// tombstones is the op encoding plus an empty removed set: one
			// count byte (TombstoneBytes, §5.3).
			if want := ss.StateBytes - os.StateBytes - 1; ss.TombstoneBytes != want || (want == 0) != (ss.Tombstones == 0) {
				t.Fatalf("replica %d: TombstoneBytes %d, want %d (%d tombstones)", i, ss.TombstoneBytes, want, ss.Tombstones)
			}
		}
	})
}

// Add-wins in the op variant (T10): a remove ∥ an add of the same element
// leaves it present in either order.
func TestOpAddWins(t *testing.T) {
	s := orset.NewOpSet()
	mustApply(t, s, s.Add("x", clock.Dot{Replica: 1, Counter: 1}))
	rm, err := s.Remove("x")
	if err != nil {
		t.Fatal(err)
	}
	add := s.Add("x", clock.Dot{Replica: 2, Counter: 1})
	for _, order := range [][][]byte{{rm, add}, {add, rm}} {
		c := copyOp(t, s)
		for _, b := range order {
			mustApply(t, c, b)
		}
		if !c.Contains("x") {
			t.Fatal("a remove deleted a concurrent add")
		}
	}
	mustApply(t, s, rm)
	if s.Contains("x") || len(s.Elems()) != 0 {
		t.Fatal("a remove of every tag left the element")
	}
	if _, err := s.Remove("x"); !errors.Is(err, crdt.ErrNoop) {
		t.Fatalf("Remove of an absent element = %v, want ErrNoop", err)
	}
}

// A mutator of the op variant only produces the op (tech.md §5.3).
func TestOpMutatorsDoNotApply(t *testing.T) {
	s := orset.NewOpSet()
	add := s.Add("x", clock.Dot{Replica: 1, Counter: 1})
	if s.Contains("x") {
		t.Fatal("Add applied the op")
	}
	mustApply(t, s, add)
	if _, err := s.Remove("x"); err != nil || !s.Contains("x") {
		t.Fatalf("Remove = %v and applied the op", err)
	}
}

// T7 for the op bodies of tech.md §5.4.
func TestOpEncoding(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		e := genElem(t, "elem")
		d := clock.Dot{Replica: replicaID(rapid.IntRange(0, 3).Draw(t, "r")), Counter: rapid.Uint64Range(1, 9).Draw(t, "c")}
		add, _ := orset.AddOp{Elem: e, Dot: d}.MarshalBinary()
		var w codec.Writer
		w.Byte(1)
		w.Text(e)
		w.Dot(d)
		if !bytes.Equal(add, w.Data()) {
			t.Fatalf("AddOp encoding %x, want %x", add, w.Data())
		}
		var a orset.AddOp
		if err := a.UnmarshalBinary(add); err != nil || a.Elem != e || a.Dot != d {
			t.Fatalf("AddOp roundtrip: %+v, %v", a, err)
		}
		ds := []clock.Dot{{Replica: 1, Counter: 2}, {Replica: 1, Counter: 5}, {Replica: 3, Counter: 1}}
		rm, _ := orset.RemoveOp{Elem: e, Dots: ds}.MarshalBinary()
		w = codec.Writer{}
		w.Byte(2)
		w.Text(e)
		w.Count(len(ds))
		for _, d := range ds {
			w.Dot(d)
		}
		if !bytes.Equal(rm, w.Data()) {
			t.Fatalf("RemoveOp encoding %x, want %x", rm, w.Data())
		}
		var r orset.RemoveOp
		if err := r.UnmarshalBinary(rm); err != nil || r.Elem != e || !slices.Equal(r.Dots, ds) {
			t.Fatalf("RemoveOp roundtrip: %+v, %v", r, err)
		}
		h := genHistory(t)
		s := h.reps[0].op
		if got := copyOp(t, s); !bytes.Equal(opEnc(t, got), opEnc(t, s)) || !slices.Equal(got.Elems(), s.Elems()) {
			t.Fatal("OpSet roundtrip changed the set")
		}
	})
}

func TestApplyOpRejectsCorruptBody(t *testing.T) {
	enc := func(o interface{ MarshalBinary() ([]byte, error) }) []byte {
		b, _ := o.MarshalBinary()
		return b
	}
	for _, body := range [][]byte{
		nil,
		{3},
		enc(orset.AddOp{Elem: "x", Dot: clock.Dot{Replica: 1}}),
		enc(orset.RemoveOp{Elem: "x"}),
		enc(orset.RemoveOp{Elem: "x", Dots: []clock.Dot{{Replica: 1, Counter: 2}, {Replica: 1, Counter: 1}}}),
		append(enc(orset.AddOp{Elem: "x", Dot: clock.Dot{Replica: 1, Counter: 1}}), 0),
	} {
		s := orset.NewOpSet()
		if err := s.ApplyOp(body); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("ApplyOp(%x) = %v, want ErrCorrupt", body, err)
		}
		if len(s.Elems()) != 0 {
			t.Errorf("rejected body %x changed the set", body)
		}
	}
}

// T8 for the op variant: any input is an error or applies, and a decoded
// op state re-encodes to the input; never a panic.
func FuzzOpDecode(f *testing.F) {
	s := orset.NewOpSet()
	add := s.Add("a", clock.Dot{Replica: 1, Counter: 1})
	f.Add(add)
	_ = s.ApplyOp(add)
	rm, _ := s.Remove("a")
	f.Add(rm)
	b, _ := s.MarshalBinary()
	f.Add(b)
	f.Fuzz(func(t *testing.T, data []byte) {
		s := orset.NewOpSet()
		if err := s.ApplyOp(data); err != nil && !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
		var c orset.OpSet
		if err := c.UnmarshalBinary(data); err == nil {
			if got := opEnc(t, &c); !bytes.Equal(got, data) {
				t.Fatalf("state %x re-encodes to %x", data, got)
			}
		} else if !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
	})
}
