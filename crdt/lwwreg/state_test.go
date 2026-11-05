package lwwreg_test

import (
	"bytes"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/lwwreg"
)

func ts(time uint64, r clock.ReplicaID) clock.Lamport {
	return clock.Lamport{Time: time, Replica: r}
}

func value(t *testing.T, s *lwwreg.State) string {
	t.Helper()
	v, ok := s.Value()
	if !ok {
		return "<unset>"
	}
	return string(v)
}

// T10, examples from the definition in tech.md §5.4: the write with the
// larger Lamport timestamp wins, by Time and then by Replica; the order of
// merges does not matter.
func TestLargerTimestampWins(t *testing.T) {
	type write struct {
		v  string
		ts clock.Lamport
	}
	tests := []struct {
		name   string
		writes []write // each on its own replica state, then all joined
		want   string
	}{
		{name: "none", want: "<unset>"},
		{name: "one", writes: []write{{"a", ts(1, 1)}}, want: "a"},
		{name: "later time wins", writes: []write{{"new", ts(5, 1)}, {"old", ts(2, 2)}}, want: "new"},
		{name: "later time wins in the other order", writes: []write{{"old", ts(2, 2)}, {"new", ts(5, 1)}}, want: "new"},
		{name: "equal time: larger replica wins", writes: []write{{"r2", ts(3, 2)}, {"r7", ts(3, 7)}, {"r1", ts(3, 1)}}, want: "r7"},
		{name: "empty value is a value", writes: []write{{"x", ts(1, 1)}, {"", ts(2, 1)}}, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := lwwreg.New()
			for _, w := range tt.writes {
				r := lwwreg.New()
				r.Set([]byte(w.v), w.ts)
				got.Join(r)
			}
			if v := value(t, got); v != tt.want {
				t.Errorf("value %q, want %q", v, tt.want)
			}
		})
	}
}

// A replica ticks its clock for every write and observes MaxTime after every
// merge (tech.md §5.1), so a write made after seeing another one wins over
// it, even from a smaller replica ID: "last" means causally last.
func TestWriteAfterMergeWins(t *testing.T) {
	c1, c2 := clock.NewLamportClock(1), clock.NewLamportClock(2)
	a, b := lwwreg.New(), lwwreg.New()
	for range 5 {
		b.Set([]byte("b"), c2.Tick())
	}
	a.Join(b)
	c1.Observe(a.MaxTime())
	a.Set([]byte("a"), c1.Tick())
	b.Join(a)
	if value(t, a) != "a" || value(t, b) != "a" {
		t.Fatalf("values %q and %q, want the later write a", value(t, a), value(t, b))
	}
	if got := a.TS(); got != ts(6, 1) {
		t.Fatalf("TS() = %+v, want {6 1}", got)
	}
}

// Lamport timestamps are unique per event, so a tie of two different values
// is an invariant violation (tech.md §5.4, §14).
func TestTieWithDifferentValuesPanics(t *testing.T) {
	a, b := lwwreg.New(), lwwreg.New()
	a.Set([]byte("x"), ts(4, 2))
	b.Set([]byte("y"), ts(4, 2))
	defer func() {
		if recover() == nil {
			t.Error("Join of equal timestamps with different values did not panic")
		}
	}()
	a.Join(b)
}

// The same write arriving twice is no tie: Join is idempotent.
func TestSameWriteTwice(t *testing.T) {
	a, b := lwwreg.New(), lwwreg.New()
	a.Set([]byte("x"), ts(4, 2))
	b.Set([]byte("x"), ts(4, 2))
	a.Join(b)
	if value(t, a) != "x" || a.TS() != ts(4, 2) {
		t.Fatalf("value %q, TS %+v", value(t, a), a.TS())
	}
}

func TestSetZeroTimestampPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Set with the zero timestamp did not panic")
		}
	}()
	lwwreg.New().Set([]byte("x"), clock.Lamport{})
}

// The delta of Set is the write itself; a stale write leaves the register
// as it is.
func TestSetDelta(t *testing.T) {
	s := lwwreg.New()
	d := s.Set([]byte("a"), ts(3, 1))
	if v, ok := d.Value(); !ok || string(v) != "a" || d.TS() != ts(3, 1) {
		t.Fatalf("delta %q, %v, %+v", v, ok, d.TS())
	}
	s.Set([]byte("old"), ts(2, 5))
	if value(t, s) != "a" {
		t.Fatalf("a stale write replaced the value: %q", value(t, s))
	}
}

// The register copies values in and out, so neither the caller's slice nor a
// returned one aliases the state.
func TestValuesAreCopied(t *testing.T) {
	in := []byte("abc")
	s := lwwreg.New()
	d := s.Set(in, ts(1, 1))
	in[0] = 'X'
	out, _ := s.Value()
	out[1] = 'Y'
	c := s.Clone()
	j := lwwreg.New()
	j.Join(d)
	d2, _ := d.Value()
	d2[2] = 'Z'
	for name, st := range map[string]*lwwreg.State{"state": s, "delta": d, "clone": c, "joined": j} {
		if got := value(t, st); got != "abc" {
			t.Errorf("%s value %q, want abc", name, got)
		}
	}
}

func TestZeroValueIsBottom(t *testing.T) {
	var z lwwreg.State
	if !z.Leq(lwwreg.New()) || !lwwreg.New().Leq(&z) {
		t.Fatal("zero State is not equal to New()")
	}
	if _, ok := z.Value(); ok || !z.TS().IsZero() || z.MaxTime() != 0 {
		t.Fatal("zero State is set")
	}
	s := lwwreg.New()
	s.Set([]byte("a"), ts(1, 1))
	if !z.Leq(s) || s.Leq(&z) {
		t.Fatal("bottom is not below a set register")
	}
}

// ValueBytes is Bool(set), then the value if set (tech.md §5.4).
func TestValueBytes(t *testing.T) {
	empty := lwwreg.New()
	empty.Set(nil, ts(1, 1))
	ab := lwwreg.New()
	ab.Set([]byte("ab"), ts(9, 3))
	tests := []struct {
		name string
		s    *lwwreg.State
		want []byte
	}{
		{"unset", lwwreg.New(), []byte{0}},
		{"set to empty", empty, []byte{1, 0}},
		{"set", ab, []byte{1, 2, 'a', 'b'}},
	}
	for _, tt := range tests {
		if got := tt.s.ValueBytes(); !bytes.Equal(got, tt.want) {
			t.Errorf("%s: ValueBytes() = %x, want %x", tt.name, got, tt.want)
		}
	}
}

// The state is the timestamp as a Lamport, then the value as bytes
// (tech.md §5.4).
func TestEncodingLayout(t *testing.T) {
	s := lwwreg.New()
	s.Set([]byte("hi"), ts(300, 2))
	var w codec.Writer
	w.Header(uint8(crdt.KindLWWRegister))
	w.Uvarint(300)
	w.Uvarint(2)
	w.Bytes([]byte("hi"))
	if got := enc(t, s); !bytes.Equal(got, w.Data()) {
		t.Errorf("MarshalBinary() = %x, want %x", got, w.Data())
	}
}

func TestStats(t *testing.T) {
	s := lwwreg.New()
	if got := s.Stats(); got != (crdt.Stats{StateBytes: len(enc(t, s))}) {
		t.Errorf("unset Stats() = %+v", got)
	}
	s.Set([]byte("first"), ts(1, 1))
	s.Set([]byte("abc"), ts(2, 1))
	want := crdt.Stats{Live: 1, Tombstones: 0, StateBytes: len(enc(t, s)), PayloadBytes: 3}
	if got := s.Stats(); got != want {
		t.Errorf("Stats() = %+v, want %+v", got, want)
	}
}

func TestMaxTime(t *testing.T) {
	s := lwwreg.New()
	s.Set([]byte("a"), ts(7, 4))
	s.Set([]byte("b"), ts(3, 9))
	if got := s.MaxTime(); got != 7 {
		t.Errorf("MaxTime() = %d, want 7", got)
	}
}
