package lwwreg_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/lwwreg"
)

type fataler interface{ Fatalf(string, ...any) }

func opEnc(t fataler, r *lwwreg.OpRegister) []byte {
	b, err := r.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func copyOp(t fataler, r *lwwreg.OpRegister) *lwwreg.OpRegister {
	var c lwwreg.OpRegister
	if err := c.UnmarshalBinary(opEnc(t, r)); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}
	return &c
}

func mustApply(t fataler, r *lwwreg.OpRegister, body []byte) {
	if err := r.ApplyOp(body); err != nil {
		t.Fatalf("ApplyOp: %v", err)
	}
}

type replica struct {
	st    *lwwreg.State
	op    *lwwreg.OpRegister
	clock *clock.LamportClock
	log   []int
	has   map[int]bool
}

type history struct {
	reps []*replica
	ops  [][]byte
}

func newHistory(n int) *history {
	h := &history{}
	for i := range n {
		h.reps = append(h.reps, &replica{st: lwwreg.New(), op: lwwreg.NewOpRegister(), clock: clock.NewLamportClock(clock.ReplicaID(i + 1)), has: map[int]bool{}})
	}
	return h
}

func (h *history) write(t fataler, i int, v []byte) {
	r := h.reps[i]
	ts := r.clock.Tick()
	r.st.Set(v, ts)
	h.apply(t, r, len(h.ops), r.op.Set(v, ts))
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
	to.clock.Observe(to.st.MaxTime())
}

func genHistory(t *rapid.T) *history {
	h := newHistory(rapid.IntRange(1, maxReplicas).Draw(t, "replicas"))
	for range rapid.IntRange(0, 25).Draw(t, "steps") {
		i := rapid.IntRange(0, len(h.reps)-1).Draw(t, "replica")
		if rapid.Bool().Draw(t, "merge") {
			h.merge(t, i, rapid.IntRange(0, len(h.reps)-1).Draw(t, "from"))
		} else {
			h.write(t, i, genValue(t, "value"))
		}
	}
	return h
}

func TestConcurrentOpsCommute(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := genHistory(t)
		s := h.reps[rapid.IntRange(0, len(h.reps)-1).Draw(t, "state")].op
		tm := s.MaxTime() + rapid.Uint64Range(1, 2).Draw(t, "step")
		o1 := s.Set(genValue(t, "v1"), clock.Lamport{Time: tm, Replica: 98})
		o2 := s.Set(genValue(t, "v2"), clock.Lamport{Time: tm + rapid.Uint64Range(0, 1).Draw(t, "later"), Replica: 99})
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

func TestOpAndStateAgree(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := genHistory(t)
		for i, r := range h.reps {
			if !bytes.Equal(r.op.ValueBytes(), r.st.ValueBytes()) || !bytes.Equal(opEnc(t, r.op), enc(t, r.st)) {
				t.Fatalf("replica %d: op value %x, state value %x", i, r.op.ValueBytes(), r.st.ValueBytes())
			}
			if r.op.Stats() != r.st.Stats() || r.op.TS() != r.st.TS() {
				t.Fatalf("replica %d: op stats %+v, state stats %+v", i, r.op.Stats(), r.st.Stats())
			}
		}
	})
}

func TestSetDoesNotApply(t *testing.T) {
	r := lwwreg.NewOpRegister()
	v := []byte("x")
	body := r.Set(v, clock.Lamport{Time: 1, Replica: 1})
	v[0] = 'y'
	if _, ok := r.Value(); ok {
		t.Fatal("Set applied the op")
	}
	mustApply(t, r, body)
	if got, ok := r.Value(); !ok || string(got) != "x" {
		t.Fatalf("value after ApplyOp = %q, %v; want x", got, ok)
	}
}

func TestOpSetZeroTimestampPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("Set with the zero timestamp did not panic")
		}
	}()
	lwwreg.NewOpRegister().Set(nil, clock.Lamport{})
}

func TestApplyOpTimestampConflict(t *testing.T) {
	r := lwwreg.NewOpRegister()
	ts := clock.Lamport{Time: 3, Replica: 1}
	mustApply(t, r, r.Set([]byte("a"), ts))
	mustApply(t, r, r.Set([]byte("a"), ts))
	if err := r.ApplyOp(r.Set([]byte("b"), ts)); !errors.Is(err, codec.ErrCorrupt) {
		t.Fatalf("ApplyOp of a conflicting write = %v, want ErrCorrupt", err)
	}
	if v, _ := r.Value(); string(v) != "a" {
		t.Fatalf("value %q after the rejected write, want a", v)
	}
}

func TestSetOpEncoding(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		op := lwwreg.SetOp{Value: genValue(t, "value"), TS: clock.Lamport{Time: rapid.Uint64Range(1, 1<<40).Draw(t, "time"), Replica: clock.ReplicaID(rapid.Uint32().Draw(t, "replica"))}}
		b, err := op.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var w codec.Writer
		w.Byte(1)
		w.Lamport(op.TS)
		w.Bytes(op.Value)
		if !bytes.Equal(b, w.Data()) {
			t.Fatalf("SetOp encoding %x, want %x", b, w.Data())
		}
		var d lwwreg.SetOp
		if err := d.UnmarshalBinary(b); err != nil || d.TS != op.TS || !bytes.Equal(d.Value, op.Value) {
			t.Fatalf("SetOp roundtrip: got %+v, %v; want %+v", d, err, op)
		}
	})
}

func TestApplyOpRejectsCorruptBody(t *testing.T) {
	good := lwwreg.NewOpRegister().Set([]byte("v"), clock.Lamport{Time: 1, Replica: 1})
	for _, body := range [][]byte{nil, {2}, append([]byte{2}, good[1:]...), {1, 0, 1, 0}, good[:len(good)-1], append(append([]byte{}, good...), 0)} {
		r := lwwreg.NewOpRegister()
		if err := r.ApplyOp(body); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("ApplyOp(%x) = %v, want ErrCorrupt", body, err)
		}
		if _, ok := r.Value(); ok {
			t.Errorf("rejected body %x changed the register", body)
		}
	}
}

func FuzzOpDecode(f *testing.F) {
	f.Add(lwwreg.NewOpRegister().Set([]byte("v"), clock.Lamport{Time: 2, Replica: 1}))
	f.Fuzz(func(t *testing.T, data []byte) {
		var op lwwreg.SetOp
		if err := op.UnmarshalBinary(data); err == nil {
			if got, _ := op.MarshalBinary(); !bytes.Equal(got, data) {
				t.Fatalf("op %x re-encodes to %x", data, got)
			}
		} else if !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
		r := lwwreg.NewOpRegister()
		if err := r.ApplyOp(data); err != nil && !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
		if err := r.UnmarshalBinary(data); err == nil && !bytes.Equal(opEnc(t, r), data) {
			t.Fatalf("state %x re-encodes to %x", data, opEnc(t, r))
		}
	})
}
