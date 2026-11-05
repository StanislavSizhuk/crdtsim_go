package causal_test

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/repl/causal"
)

// recorder is an apply function that records the dots it was given.
type recorder struct{ dots []clock.Dot }

func (r *recorder) apply(op causal.Op) error {
	r.dots = append(r.dots, op.Dot)
	return nil
}

func dot(r clock.ReplicaID, n uint64) clock.Dot {
	return clock.Dot{Replica: r, Counter: n}
}

func op(r clock.ReplicaID, n uint64, deps clock.VersionVector) causal.Op {
	return causal.Op{Dot: dot(r, n), Deps: deps, Body: []byte(fmt.Sprintf("%d.%d", r, n))}
}

func logDots(l *causal.Layer) []clock.Dot {
	var ds []clock.Dot
	for _, o := range l.Log() {
		ds = append(ds, o.Dot)
	}
	return ds
}

func receive(t *testing.T, l *causal.Layer, ops ...causal.Op) {
	t.Helper()
	for _, o := range ops {
		if err := l.Receive(o); err != nil {
			t.Fatalf("Receive(%v): %v", o.Dot, err)
		}
	}
}

// A local op gets the next dot of the replica and the delivered ops as
// dependencies, is applied and is logged (tech.md §6.3).
func TestLocal(t *testing.T) {
	var rec recorder
	l := causal.New(1, rec.apply)
	o1, err := l.Local([]byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	receive(t, l, op(2, 1, clock.VersionVector{}))
	o2, err := l.Local([]byte("b"))
	if err != nil {
		t.Fatal(err)
	}
	if o1.Dot != dot(1, 1) || len(o1.Deps) != 0 || !bytes.Equal(o1.Body, []byte("a")) {
		t.Errorf("first op %+v, want dot (1, 1), no deps, body a", o1)
	}
	if want := (clock.VersionVector{1: 1, 2: 1}); o2.Dot != dot(1, 2) || !maps.Equal(o2.Deps, want) {
		t.Errorf("second op %+v, want dot (1, 2) after deps %v", o2, want)
	}
	want := []clock.Dot{dot(1, 1), dot(2, 1), dot(1, 2)}
	if !slices.Equal(rec.dots, want) || !slices.Equal(logDots(l), want) {
		t.Errorf("applied %v, logged %v, want %v", rec.dots, logDots(l), want)
	}
	if vv := l.VV(); !maps.Equal(vv, clock.VersionVector{1: 2, 2: 1}) {
		t.Errorf("VV() = %v, want {1: 2, 2: 1}", vv)
	}
}

// Duplicates are dropped, whether the op was delivered already or still
// waits in Pending (the T3.2 criterion).
func TestDuplicatesAreDropped(t *testing.T) {
	var rec recorder
	l := causal.New(1, rec.apply)
	a1 := op(2, 1, clock.VersionVector{})
	a2 := op(2, 2, clock.VersionVector{2: 1})
	receive(t, l, a1, a1, clone(a2), a2)
	receive(t, l, a1, a2)
	if want := []clock.Dot{dot(2, 1), dot(2, 2)}; !slices.Equal(rec.dots, want) {
		t.Fatalf("applied %v, want each op once: %v", rec.dots, want)
	}
	b2 := op(3, 2, clock.VersionVector{3: 1})
	receive(t, l, b2, b2, b2)
	if l.Pending() != 1 {
		t.Fatalf("Pending() = %d after three copies of one waiting op, want 1", l.Pending())
	}
	receive(t, l, op(3, 1, clock.VersionVector{}))
	if l.Pending() != 0 || len(rec.dots) != 4 {
		t.Fatalf("Pending() = %d, applied %v", l.Pending(), rec.dots)
	}
}

// An op that is not ready waits in Pending: a gap in its origin's ops or a
// missing dependency on another replica. It is delivered right after what
// it waits for (the T3.2 criterion).
func TestNotReadyOpsWait(t *testing.T) {
	var rec recorder
	l := causal.New(1, rec.apply)
	a1 := op(2, 1, clock.VersionVector{})
	a2 := op(2, 2, clock.VersionVector{2: 1})
	b1 := op(3, 1, clock.VersionVector{2: 2}) // issued after seeing a2
	receive(t, l, b1, a2)
	if l.Pending() != 2 || len(rec.dots) != 0 {
		t.Fatalf("Pending() = %d, applied %v; want both waiting", l.Pending(), rec.dots)
	}
	if vv := l.VV(); len(vv) != 0 {
		t.Fatalf("VV() = %v with nothing delivered", vv)
	}
	receive(t, l, a1)
	if want := []clock.Dot{dot(2, 1), dot(2, 2), dot(3, 1)}; !slices.Equal(rec.dots, want) || l.Pending() != 0 {
		t.Fatalf("applied %v, Pending() = %d; want %v and nothing waiting", rec.dots, l.Pending(), want)
	}
}

// The dependency of an op on its own origin is the origin's counter, not
// Deps: the delivery rule checks Deps only for the other replicas.
func TestOwnOriginOrderFromDot(t *testing.T) {
	var rec recorder
	l := causal.New(1, rec.apply)
	receive(t, l, op(2, 1, clock.VersionVector{2: 7}))
	if len(rec.dots) != 1 {
		t.Fatalf("applied %v, want (2, 1)", rec.dots)
	}
}

// Corrupt ops are errors wrapping codec.ErrCorrupt and change nothing: a
// counter of 0, and an op of this replica that it never issued.
func TestReceiveRejectsCorrupt(t *testing.T) {
	var rec recorder
	l := causal.New(1, rec.apply)
	for _, o := range []causal.Op{op(2, 0, nil), op(1, 1, nil)} {
		if err := l.Receive(o); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("Receive(%v) = %v, want ErrCorrupt", o.Dot, err)
		}
	}
	if len(rec.dots) != 0 || l.Pending() != 0 || len(l.Log()) != 0 {
		t.Fatal("a corrupt op changed the layer")
	}
	if _, err := l.Local(nil); err != nil {
		t.Fatal(err)
	}
	receive(t, l, op(1, 1, nil)) // its own delivered op: a duplicate
	if len(rec.dots) != 1 {
		t.Fatalf("applied %v, want the local op once", rec.dots)
	}
}

// An op whose apply fails is not delivered; a later copy of it is.
func TestApplyErrorKeepsOpUndelivered(t *testing.T) {
	fail := errors.New("bad body")
	var applied []clock.Dot
	l := causal.New(1, func(o causal.Op) error {
		if bytes.Equal(o.Body, []byte("bad")) {
			return fail
		}
		applied = append(applied, o.Dot)
		return nil
	})
	bad := causal.Op{Dot: dot(2, 1), Body: []byte("bad")}
	if err := l.Receive(bad); !errors.Is(err, fail) {
		t.Fatalf("Receive = %v, want the apply error", err)
	}
	if _, err := l.Local([]byte("bad")); !errors.Is(err, fail) {
		t.Fatalf("Local = %v, want the apply error", err)
	}
	if len(l.Log()) != 0 || len(l.VV()) != 0 || l.Pending() != 0 {
		t.Fatalf("log %v, VV %v, Pending %d after failed applies", logDots(l), l.VV(), l.Pending())
	}
	receive(t, l, op(2, 1, nil))
	if !slices.Equal(applied, []clock.Dot{dot(2, 1)}) {
		t.Fatalf("applied %v, want (2, 1)", applied)
	}
}

// Without an apply function the layer only stores ops, as the op-mode
// relay does (D12): the same delivery, nothing applied.
func TestLayerWithoutApply(t *testing.T) {
	l := causal.New(0, nil)
	receive(t, l, op(2, 2, clock.VersionVector{2: 1}), op(2, 1, nil))
	if want := []clock.Dot{dot(2, 1), dot(2, 2)}; !slices.Equal(logDots(l), want) {
		t.Fatalf("log %v, want %v", logDots(l), want)
	}
}

// history generates a causally consistent set of ops: origins issue ops
// and learn each other's histories, each with a version vector over a
// causally closed set of ops. Every op lists that vector as Deps, so its
// causal past is exactly the ops its Deps contain.
func history(t *rapid.T) []causal.Op {
	n := rapid.IntRange(1, 4).Draw(t, "origins")
	known := make([]clock.VersionVector, n)
	for i := range known {
		known[i] = clock.VersionVector{}
	}
	var ops []causal.Op
	for range rapid.IntRange(1, 30).Draw(t, "steps") {
		i := rapid.IntRange(0, n-1).Draw(t, "origin")
		if len(ops) > 0 && rapid.Bool().Draw(t, "learn") {
			known[i].Merge(known[rapid.IntRange(0, n-1).Draw(t, "from")])
			continue
		}
		r := clock.ReplicaID(i + 1)
		ops = append(ops, op(r, known[i][r]+1, known[i].Clone()))
		known[i][r]++
	}
	return ops
}

// clone returns a deep copy, so the layer under test shares nothing with
// the model.
func clone(o causal.Op) causal.Op {
	return causal.Op{Dot: o.Dot, Deps: o.Deps.Clone(), Body: bytes.Clone(o.Body)}
}

// T13: any permutation with duplicates of a causally consistent set of ops
// is delivered exactly once and in causal order. As a state machine: after
// every received copy, the delivered ops are exactly the received ops whose
// whole causal past was received, each delivered once, after its causal
// past; the rest wait in Pending.
func TestT13CausalDelivery(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ops := history(t)
		byDot := map[clock.Dot]causal.Op{}
		for _, o := range ops {
			byDot[o.Dot] = o
		}
		const self = 9 // issues none of the ops
		var applied []clock.Dot
		l := causal.New(self, func(o causal.Op) error {
			if !bytes.Equal(o.Body, byDot[o.Dot].Body) {
				t.Fatalf("op %v applied with body %q", o.Dot, o.Body)
			}
			applied = append(applied, o.Dot)
			return nil
		})
		received := map[clock.Dot]bool{}
		deliver := func(o causal.Op) {
			if err := l.Receive(clone(o)); err != nil {
				t.Fatalf("Receive(%v): %v", o.Dot, err)
			}
			received[o.Dot] = true
		}
		check := func(t *rapid.T) {
			at := map[clock.Dot]int{}
			for i, d := range applied {
				if _, twice := at[d]; twice {
					t.Fatalf("op %v delivered twice", d)
				}
				at[d] = i
			}
			deliverable := 0
			for _, o := range ops {
				pastReceived := true
				for _, p := range ops {
					if o.Deps.Contains(p.Dot) && !received[p.Dot] {
						pastReceived = false
					}
				}
				i, delivered := at[o.Dot]
				if want := received[o.Dot] && pastReceived; delivered != want {
					t.Fatalf("op %v delivered %v, want %v: received %v, causal past received %v", o.Dot, delivered, want, received[o.Dot], pastReceived)
				}
				if !delivered {
					continue
				}
				deliverable++
				for _, p := range ops {
					if o.Deps.Contains(p.Dot) && at[p.Dot] > i {
						t.Fatalf("op %v delivered before %v in its causal past", o.Dot, p.Dot)
					}
				}
			}
			if l.Pending() != len(received)-deliverable {
				t.Fatalf("Pending() = %d, want %d received ops not delivered", l.Pending(), len(received)-deliverable)
			}
			if !slices.Equal(logDots(l), applied) {
				t.Fatalf("log %v differs from the delivery order %v", logDots(l), applied)
			}
			vv := clock.VersionVector{}
			for _, d := range applied {
				vv[d.Replica]++
			}
			if !maps.Equal(l.VV(), vv) {
				t.Fatalf("VV() = %v, want the delivered ops %v", l.VV(), vv)
			}
			size := 0
			for d := range received {
				size += encodedLen(byDot[d])
			}
			if l.Bytes() != size {
				t.Fatalf("Bytes() = %d, want %d, the encoded received ops", l.Bytes(), size)
			}
		}
		t.Repeat(map[string]func(*rapid.T){
			"receive": func(t *rapid.T) {
				deliver(rapid.SampledFrom(ops).Draw(t, "op"))
			},
			"": check,
		})
		for _, o := range rapid.Permutation(ops).Draw(t, "rest") {
			deliver(o)
		}
		check(t)
		if len(applied) != len(ops) {
			t.Fatalf("delivered %d of %d ops", len(applied), len(ops))
		}
	})
}

// encode writes op with the element layout of tech.md §6.2, built from the
// codec primitives rather than from Op.Encode.
func encode(o causal.Op) []byte {
	var w codec.Writer
	w.Dot(o.Dot)
	w.VersionVector(o.Deps)
	w.Bytes(o.Body)
	return w.Data()
}

func encodedLen(o causal.Op) int {
	return len(encode(o))
}

// An op element is Dot, Deps as a version vector, then Body as bytes
// (tech.md §6.2); DecodeOp reads it back without aliasing the input.
func TestOpEncoding(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ops := history(t)
		o := rapid.SampledFrom(ops).Draw(t, "op")
		var w codec.Writer
		o.Encode(&w)
		b := w.Data()
		if want := encode(o); !bytes.Equal(b, want) {
			t.Fatalf("Encode = %x, want %x", b, want)
		}
		r := codec.NewReader(b)
		got := causal.DecodeOp(r)
		if err := r.Finish(); err != nil {
			t.Fatalf("DecodeOp(%x): %v", b, err)
		}
		if got.Dot != o.Dot || !maps.Equal(got.Deps, o.Deps) || !bytes.Equal(got.Body, o.Body) {
			t.Fatalf("DecodeOp = %+v, want %+v", got, o)
		}
		if len(got.Body) > 0 {
			b[len(b)-1] ^= 0xff
			if !bytes.Equal(got.Body, o.Body) {
				t.Fatal("the decoded body aliases the input")
			}
		}
	})
}

// No replica issues an op with counter 0, or one whose Deps entry of its
// origin is not the counter before it, so both are corrupt (tech.md §6.2).
func TestDecodeOpRejectsCorrupt(t *testing.T) {
	for _, o := range []causal.Op{
		op(2, 0, nil),
		op(2, 1, clock.VersionVector{2: 1}),
		op(2, 3, clock.VersionVector{2: 1}),
		op(2, 3, clock.VersionVector{1: 4}),
	} {
		r := codec.NewReader(encode(o))
		causal.DecodeOp(r)
		if err := r.Finish(); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("DecodeOp(%v, deps %v) = %v, want ErrCorrupt", o.Dot, o.Deps, err)
		}
	}
}

// Bytes counts the logged and the waiting ops once each, local ones
// included, and drops an op whose apply fails (tech.md §6.1).
func TestBytes(t *testing.T) {
	l := causal.New(1, func(o causal.Op) error {
		if bytes.Equal(o.Body, []byte("bad")) {
			return errors.New("bad body")
		}
		return nil
	})
	local, err := l.Local([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	a2 := op(2, 2, clock.VersionVector{2: 1})
	receive(t, l, a2, a2)
	if want := encodedLen(local) + encodedLen(a2); l.Bytes() != want {
		t.Fatalf("Bytes() = %d with one logged and one waiting op, want %d", l.Bytes(), want)
	}
	a1 := op(2, 1, nil)
	receive(t, l, a1)
	if want := encodedLen(local) + encodedLen(a1) + encodedLen(a2); l.Bytes() != want {
		t.Fatalf("Bytes() = %d after delivery, want %d", l.Bytes(), want)
	}
	before := l.Bytes()
	if err := l.Receive(causal.Op{Dot: dot(3, 1), Body: []byte("bad")}); err == nil {
		t.Fatal("Receive of a failing op succeeded")
	}
	if l.Bytes() != before {
		t.Fatalf("Bytes() = %d after a failed apply, want %d", l.Bytes(), before)
	}
}

// T8 for the op element: any input is an error or an op that re-encodes to
// the bytes it was read from, never a panic.
func FuzzDecodeOp(f *testing.F) {
	f.Add(encode(op(2, 2, clock.VersionVector{2: 1, 3: 4})))
	f.Add([]byte{1, 1, 0, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		r := codec.NewReader(b)
		o := causal.DecodeOp(r)
		if err := r.Finish(); err != nil {
			if !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("error %v does not wrap ErrCorrupt", err)
			}
			return
		}
		if got := encode(o); !bytes.Equal(got, b) {
			t.Fatalf("decoded %x re-encodes to %x", b, got)
		}
	})
}
