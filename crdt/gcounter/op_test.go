package gcounter_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/gcounter"
)

func opState(t interface{ Fatalf(string, ...any) }, c *gcounter.OpCounter) []byte {
	b, err := c.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func copyOpCounter(t interface{ Fatalf(string, ...any) }, c *gcounter.OpCounter) *gcounter.OpCounter {
	var d gcounter.OpCounter
	if err := d.UnmarshalBinary(opState(t, c)); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}
	return &d
}

func mustApply(t interface{ Fatalf(string, ...any) }, c *gcounter.OpCounter, body []byte) {
	if err := c.ApplyOp(body); err != nil {
		t.Fatalf("ApplyOp: %v", err)
	}
}

// genOpCounter reaches a state by applying random ops.
func genOpCounter(t *rapid.T) *gcounter.OpCounter {
	c := gcounter.NewOpCounter()
	for _, n := range rapid.SliceOfN(rapid.Uint64Range(0, 1000), 0, 10).Draw(t, "history") {
		mustApply(t, c, c.Inc(n))
	}
	return c
}

// T9: concurrent ops generated from the same state commute.
func TestT9ConcurrentOpsCommute(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genOpCounter(t)
		o1 := s.Inc(rapid.Uint64().Draw(t, "n1"))
		o2 := s.Inc(rapid.Uint64().Draw(t, "n2"))
		x, y := copyOpCounter(t, s), copyOpCounter(t, s)
		mustApply(t, x, o1)
		mustApply(t, x, o2)
		mustApply(t, y, o2)
		mustApply(t, y, o1)
		if !bytes.Equal(opState(t, x), opState(t, y)) {
			t.Fatalf("apply(o1, o2) != apply(o2, o1)")
		}
	})
}

// A mutator of the op variant only produces the op; it is applied through
// ApplyOp, like a remote op (tech.md §5.3).
func TestIncDoesNotApply(t *testing.T) {
	c := gcounter.NewOpCounter()
	body := c.Inc(5)
	if c.Value() != 0 {
		t.Fatalf("Inc applied the op: value %d", c.Value())
	}
	mustApply(t, c, body)
	if c.Value() != 5 {
		t.Fatalf("value after ApplyOp = %d, want 5", c.Value())
	}
}

// The op and state variants show the same value for the same increments (D3).
func TestOpAndStateValuesAgree(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s, c := gcounter.New(), gcounter.NewOpCounter()
		for _, n := range rapid.SliceOfN(rapid.Uint64Range(0, 1<<40), 0, 10).Draw(t, "incs") {
			s.Inc(replicaID(rapid.IntRange(0, maxReplicas-1).Draw(t, "replica")), n)
			mustApply(t, c, c.Inc(n))
		}
		if !bytes.Equal(s.ValueBytes(), c.ValueBytes()) {
			t.Fatalf("state value %x, op value %x", s.ValueBytes(), c.ValueBytes())
		}
	})
}

// T7 for ops and the op state.
func TestOpCodecRoundtrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		op := gcounter.IncOp{N: rapid.Uint64().Draw(t, "n")}
		b, err := op.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var d gcounter.IncOp
		if err := d.UnmarshalBinary(b); err != nil || d != op {
			t.Fatalf("IncOp roundtrip: got %+v, %v; want %+v", d, err, op)
		}
		c := genOpCounter(t)
		if got := copyOpCounter(t, c); got.Value() != c.Value() {
			t.Fatalf("OpCounter roundtrip: value %d, want %d", got.Value(), c.Value())
		}
	})
}

func TestOpStats(t *testing.T) {
	c := gcounter.NewOpCounter()
	mustApply(t, c, c.Inc(1000))
	if st := c.Stats(); st.Live != 1 || st.Tombstones != 0 || st.PayloadBytes != 0 || st.StateBytes != len(opState(t, c)) {
		t.Errorf("Stats() = %+v", st)
	}
}

func TestApplyOpRejectsCorruptBody(t *testing.T) {
	for _, body := range [][]byte{nil, {2, 1}, {1}, {1, 0x80, 0x00}, {1, 1, 0}} {
		c := gcounter.NewOpCounter()
		if err := c.ApplyOp(body); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("ApplyOp(%x) = %v, want ErrCorrupt", body, err)
		}
		if c.Value() != 0 {
			t.Errorf("rejected op %x changed the value to %d", body, c.Value())
		}
	}
}

// T8 for op bodies: an error or a valid op, never a panic; a valid body is
// canonical.
func FuzzApplyOp(f *testing.F) {
	f.Add(gcounter.NewOpCounter().Inc(3))
	f.Add([]byte{1, 0x80, 0x00})
	f.Fuzz(func(t *testing.T, body []byte) {
		c := gcounter.NewOpCounter()
		if err := c.ApplyOp(body); err != nil {
			if !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("error %v does not wrap ErrCorrupt", err)
			}
			return
		}
		if again := c.Inc(c.Value()); !bytes.Equal(again, body) {
			t.Fatalf("applied body %x is not canonical (%x)", body, again)
		}
	})
}

// T8 for the op state.
func FuzzOpCounterUnmarshal(f *testing.F) {
	f.Add(opState(f, gcounter.NewOpCounter()))
	f.Fuzz(func(t *testing.T, data []byte) {
		var c gcounter.OpCounter
		if err := c.UnmarshalBinary(data); err != nil {
			if !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("error %v does not wrap ErrCorrupt", err)
			}
			return
		}
		if got := opState(t, &c); !bytes.Equal(got, data) {
			t.Fatalf("decoded %x re-encodes to %x", data, got)
		}
	})
}
