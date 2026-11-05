package pncounter_test

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/pncounter"
)

func opState(t interface{ Fatalf(string, ...any) }, c *pncounter.OpCounter) []byte {
	b, err := c.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func copyOpCounter(t interface{ Fatalf(string, ...any) }, c *pncounter.OpCounter) *pncounter.OpCounter {
	var d pncounter.OpCounter
	if err := d.UnmarshalBinary(opState(t, c)); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}
	return &d
}

func mustApply(t interface{ Fatalf(string, ...any) }, c *pncounter.OpCounter, body []byte) {
	if err := c.ApplyOp(body); err != nil {
		t.Fatalf("ApplyOp: %v", err)
	}
}

func genDelta(t *rapid.T, label string) int64 {
	return rapid.OneOf(rapid.Int64Range(-5, 5), rapid.Int64()).Draw(t, label)
}

// genOpCounter reaches a state by applying random ops.
func genOpCounter(t *rapid.T) *pncounter.OpCounter {
	c := pncounter.NewOpCounter()
	for range rapid.IntRange(0, 10).Draw(t, "history") {
		mustApply(t, c, c.Add(genDelta(t, "delta")))
	}
	return c
}

// T9: concurrent ops generated from the same state commute.
func TestT9ConcurrentOpsCommute(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genOpCounter(t)
		o1, o2 := s.Add(genDelta(t, "d1")), s.Add(genDelta(t, "d2"))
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
func TestAddDoesNotApply(t *testing.T) {
	c := pncounter.NewOpCounter()
	body := c.Add(-5)
	if c.Value() != 0 {
		t.Fatalf("Add applied the op: value %d", c.Value())
	}
	mustApply(t, c, body)
	if c.Value() != -5 {
		t.Fatalf("value after ApplyOp = %d, want -5", c.Value())
	}
}

// The op and state variants show the same value for the same increments
// and decrements, also when the sums wrap (D3): the adapter maps Inc(n) to
// Add(n) and Dec(n) to Add(−n). Ten steps of at most 2^64/10 never overflow
// one replica's entry, which the state variant forbids (tech.md §5.4), but
// the sums over replicas do wrap.
func TestOpAndStateValuesAgree(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s, c := pncounter.New(), pncounter.NewOpCounter()
		for range rapid.IntRange(0, 10).Draw(t, "steps") {
			n := rapid.OneOf(rapid.Uint64Range(0, 5), rapid.Uint64Range(0, math.MaxUint64/10)).Draw(t, "n")
			r := replicaID(rapid.IntRange(0, maxReplicas-1).Draw(t, "replica"))
			if rapid.Bool().Draw(t, "dec") {
				s.Dec(r, n)
				mustApply(t, c, c.Add(-int64(n)))
			} else {
				s.Inc(r, n)
				mustApply(t, c, c.Add(int64(n)))
			}
		}
		if !bytes.Equal(s.ValueBytes(), c.ValueBytes()) {
			t.Fatalf("state value %x, op value %x", s.ValueBytes(), c.ValueBytes())
		}
	})
}

// T7 for ops and the op state.
func TestOpCodecRoundtrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		op := pncounter.AddOp{Delta: genDelta(t, "delta")}
		b, err := op.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var d pncounter.AddOp
		if err := d.UnmarshalBinary(b); err != nil || d != op {
			t.Fatalf("AddOp roundtrip: got %+v, %v; want %+v", d, err, op)
		}
		c := genOpCounter(t)
		if got := copyOpCounter(t, c); got.Value() != c.Value() || !bytes.Equal(opState(t, got), opState(t, c)) {
			t.Fatalf("OpCounter roundtrip: value %d, want %d", got.Value(), c.Value())
		}
	})
}

func TestOpStats(t *testing.T) {
	c := pncounter.NewOpCounter()
	mustApply(t, c, c.Add(-1000))
	if st := c.Stats(); st.Live != 1 || st.Tombstones != 0 || st.PayloadBytes != 0 || st.StateBytes != len(opState(t, c)) {
		t.Errorf("Stats() = %+v", st)
	}
}

func TestApplyOpRejectsCorruptBody(t *testing.T) {
	for _, body := range [][]byte{nil, {2, 1}, {1}, {1, 0x80, 0x00}, {1, 1, 0}} {
		c := pncounter.NewOpCounter()
		if err := c.ApplyOp(body); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("ApplyOp(%x) = %v, want ErrCorrupt", body, err)
		}
		if c.Value() != 0 {
			t.Errorf("rejected body %x changed the value", body)
		}
	}
}

// T8 for the op variant: any op body or op state is an error or decodes to
// something that re-encodes to the input, never a panic.
func FuzzOpDecode(f *testing.F) {
	f.Add(pncounter.NewOpCounter().Add(-3))
	b, _ := pncounter.NewOpCounter().MarshalBinary()
	f.Add(b)
	f.Fuzz(func(t *testing.T, data []byte) {
		var op pncounter.AddOp
		if err := op.UnmarshalBinary(data); err == nil {
			if got, _ := op.MarshalBinary(); !bytes.Equal(got, data) {
				t.Fatalf("op %x re-encodes to %x", data, got)
			}
		} else if !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
		var c pncounter.OpCounter
		if err := c.UnmarshalBinary(data); err == nil {
			if got, _ := c.MarshalBinary(); !bytes.Equal(got, data) {
				t.Fatalf("state %x re-encodes to %x", data, got)
			}
		} else if !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
	})
}
