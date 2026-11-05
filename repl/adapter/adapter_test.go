package adapter_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/gcounter"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
	"github.com/StanislavSizhuk/crdtsim/crdt/lwwreg"
	"github.com/StanislavSizhuk/crdtsim/crdt/ormap"
	"github.com/StanislavSizhuk/crdtsim/crdt/orset"
	"github.com/StanislavSizhuk/crdtsim/crdt/pncounter"
	"github.com/StanislavSizhuk/crdtsim/crdt/rga"
	"github.com/StanislavSizhuk/crdtsim/repl/adapter"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

func ctx(r clock.ReplicaID) *adapter.Ctx {
	return &adapter.Ctx{Replica: r, Clock: clock.NewLamportClock(r)}
}

// OpInc increments the entry of the issuing replica by N, returns the delta
// and ticks the clock once, as every local event does (tech.md §5.1).
func TestGCounterStateInc(t *testing.T) {
	c := ctx(2)
	s := gcounter.New()
	delta, err := adapter.GCounterState(c, s, workload.Op{Kind: workload.OpInc, N: 3})
	if err != nil {
		t.Fatal(err)
	}
	if s.Value() != 3 || delta.Value() != 3 {
		t.Fatalf("value %d, delta %d, want 3 and 3", s.Value(), delta.Value())
	}
	other := gcounter.New()
	other.Inc(2, 3)
	if !s.Leq(other) || !other.Leq(s) {
		t.Fatal("increment is not on the entry of the issuing replica")
	}
	if ts := c.Clock.Tick(); ts.Time != 2 {
		t.Fatalf("clock after one op ticks to %d, want 2", ts.Time)
	}
}

func TestGCounterStateRejects(t *testing.T) {
	tests := []struct {
		name  string
		op    workload.Op
		wrong bool
	}{
		{"decrement", workload.Op{Kind: workload.OpDec, N: 1}, true},
		{"set op", workload.Op{Kind: workload.OpSet}, true},
		{"negative increment", workload.Op{Kind: workload.OpInc, N: -1}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := gcounter.New()
			_, err := adapter.GCounterState(ctx(1), s, tt.op)
			if err == nil || errors.Is(err, adapter.ErrWrongKind) != tt.wrong {
				t.Fatalf("error = %v, want ErrWrongKind: %v", err, tt.wrong)
			}
			if s.Value() != 0 {
				t.Fatalf("rejected op changed the state to %d", s.Value())
			}
		})
	}
}

// OpInc on the op variant returns the body of an increment by N without
// applying it, and ticks the clock once (tech.md §5.3, §5.4).
func TestGCounterOpInc(t *testing.T) {
	c := ctx(2)
	s := gcounter.NewOpCounter()
	body, err := adapter.GCounterOp(c, s, workload.Op{Kind: workload.OpInc, N: 3})
	if err != nil {
		t.Fatal(err)
	}
	if s.Value() != 0 {
		t.Fatalf("the adapter applied the op: value %d", s.Value())
	}
	if err := s.ApplyOp(body); err != nil || s.Value() != 3 {
		t.Fatalf("ApplyOp(body) = %v, value %d; want 3", err, s.Value())
	}
	if ts := c.Clock.Tick(); ts.Time != 2 {
		t.Fatalf("clock after one op ticks to %d, want 2", ts.Time)
	}
}

func TestGCounterOpRejects(t *testing.T) {
	tests := []struct {
		name  string
		state crdt.OpCRDT
		op    workload.Op
		wrong bool
	}{
		{"decrement", gcounter.NewOpCounter(), workload.Op{Kind: workload.OpDec, N: 1}, true},
		{"negative increment", gcounter.NewOpCounter(), workload.Op{Kind: workload.OpInc, N: -1}, false},
		{"state of another type", nil, workload.Op{Kind: workload.OpInc, N: 1}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := ctx(1)
			body, err := adapter.GCounterOp(c, tt.state, tt.op)
			if err == nil || body != nil || errors.Is(err, adapter.ErrWrongKind) != tt.wrong {
				t.Fatalf("body %x, error = %v; want no body and ErrWrongKind: %v", body, err, tt.wrong)
			}
			if ts := c.Clock.Tick(); ts.Time != 1 {
				t.Fatalf("a rejected op ticked the clock to %d", ts.Time-1)
			}
		})
	}
}

// OpInc and OpDec change the P and N entries of the issuing replica by N,
// return the delta and tick the clock once per op (tech.md §5.4).
func TestPNCounterState(t *testing.T) {
	c := ctx(2)
	s := pncounter.New()
	inc, err := adapter.PNCounterState(c, s, workload.Op{Kind: workload.OpInc, N: 3})
	if err != nil {
		t.Fatal(err)
	}
	dec, err := adapter.PNCounterState(c, s, workload.Op{Kind: workload.OpDec, N: 5})
	if err != nil {
		t.Fatal(err)
	}
	if s.Value() != -2 || inc.Value() != 3 || dec.Value() != -5 {
		t.Fatalf("value %d, deltas %d and %d; want -2, 3 and -5", s.Value(), inc.Value(), dec.Value())
	}
	other := pncounter.New()
	other.Inc(2, 3)
	other.Dec(2, 5)
	if !s.Leq(other) || !other.Leq(s) {
		t.Fatal("the ops did not change the entries of the issuing replica")
	}
	if ts := c.Clock.Tick(); ts.Time != 3 {
		t.Fatalf("clock after two ops ticks to %d, want 3", ts.Time)
	}
}

func TestPNCounterStateRejects(t *testing.T) {
	tests := []struct {
		name  string
		op    workload.Op
		wrong bool
	}{
		{"set op", workload.Op{Kind: workload.OpSet}, true},
		{"add op", workload.Op{Kind: workload.OpAdd}, true},
		{"negative increment", workload.Op{Kind: workload.OpInc, N: -1}, false},
		{"negative decrement", workload.Op{Kind: workload.OpDec, N: -1}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := pncounter.New()
			_, err := adapter.PNCounterState(ctx(1), s, tt.op)
			if err == nil || errors.Is(err, adapter.ErrWrongKind) != tt.wrong {
				t.Fatalf("error = %v, want ErrWrongKind: %v", err, tt.wrong)
			}
			if !s.Leq(pncounter.New()) {
				t.Fatalf("rejected op changed the state to %d", s.Value())
			}
		})
	}
}

// OpSet writes op.Value with the next tick of the replica's clock, the one
// tick of the op (tech.md §5.4).
func TestLWWRegisterState(t *testing.T) {
	c := ctx(2)
	c.Clock.Observe(6)
	s := lwwreg.New()
	op := workload.Op{Kind: workload.OpSet, Value: []byte("v1")}
	delta, err := adapter.LWWRegisterState(c, s, op)
	if err != nil {
		t.Fatal(err)
	}
	op.Value[0] = 'X'
	want := clock.Lamport{Time: 7, Replica: 2}
	for name, st := range map[string]*lwwreg.State{"state": s, "delta": delta} {
		if v, ok := st.Value(); !ok || string(v) != "v1" || st.TS() != want {
			t.Errorf("%s: value %q, set %v, TS %+v; want v1 at %+v", name, v, ok, st.TS(), want)
		}
	}
	if ts := c.Clock.Tick(); ts.Time != 8 {
		t.Fatalf("clock after one op ticks to %d, want 8", ts.Time)
	}
}

func TestLWWRegisterStateRejectsWrongKind(t *testing.T) {
	for _, k := range []workload.OpKind{workload.OpInc, workload.OpAdd, workload.OpPut} {
		s := lwwreg.New()
		c := ctx(1)
		if _, err := adapter.LWWRegisterState(c, s, workload.Op{Kind: k}); !errors.Is(err, adapter.ErrWrongKind) {
			t.Errorf("op kind %d: error = %v, want ErrWrongKind", k, err)
		}
		if _, ok := s.Value(); ok || c.Clock.Tick().Time != 1 {
			t.Errorf("op kind %d: a rejected op set the register or ticked the clock", k)
		}
	}
}

// ctxWithDots is a replica context whose NextDot counts the dots it drew.
func ctxWithDots(r clock.ReplicaID) (*adapter.Ctx, *uint64) {
	c := ctx(r)
	var n uint64
	c.NextDot = func() clock.Dot {
		n++
		return clock.Dot{Replica: r, Counter: n}
	}
	return c, &n
}

// OpAdd tags op.Elem with the replica's next dot and ticks the clock once.
func TestORSetStateAdd(t *testing.T) {
	c, dots := ctxWithDots(3)
	s := orset.New()
	delta, err := adapter.ORSetState(c, s, workload.Op{Kind: workload.OpAdd, Elem: "x"})
	if err != nil {
		t.Fatal(err)
	}
	want := orset.New()
	want.Add("x", clock.Dot{Replica: 3, Counter: 1})
	for name, st := range map[string]*orset.State{"state": s, "delta": delta} {
		if !st.Leq(want) || !want.Leq(st) {
			t.Errorf("%s is not {x: {(3,1)}}", name)
		}
	}
	if next := c.Clock.Tick().Time; *dots != 1 || next != 2 {
		t.Fatalf("%d dots drawn, next tick %d; want 1 and 2", *dots, next)
	}
}

// OpRemove takes the element floor(Pos × len(view)) of the sorted local
// view; op.Elem is not used (tech.md §5.4).
func TestORSetStateRemovePicksByPos(t *testing.T) {
	tests := []struct {
		pos  float64
		want string
	}{{0, "a"}, {0.24, "a"}, {0.25, "b"}, {0.5, "c"}, {0.99, "d"}}
	for _, tt := range tests {
		c, _ := ctxWithDots(1)
		s := orset.New()
		for _, e := range []string{"d", "b", "a", "c"} {
			if _, err := adapter.ORSetState(c, s, workload.Op{Kind: workload.OpAdd, Elem: e}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := adapter.ORSetState(c, s, workload.Op{Kind: workload.OpRemove, Elem: "b", Pos: tt.pos}); err != nil {
			t.Fatal(err)
		}
		if s.Contains(tt.want) || len(s.Elems()) != 3 {
			t.Errorf("pos %v: elements %q, want all but %q", tt.pos, s.Elems(), tt.want)
		}
	}
}

// A remove from an empty view is a no-op: ErrNoop, no tick, no dot
// (tech.md §6.4).
func TestORSetStateRemoveFromEmptyIsNoop(t *testing.T) {
	c, dots := ctxWithDots(1)
	s := orset.New()
	if _, err := adapter.ORSetState(c, s, workload.Op{Kind: workload.OpAdd, Elem: "x"}); err != nil {
		t.Fatal(err)
	}
	if _, err := adapter.ORSetState(c, s, workload.Op{Kind: workload.OpRemove}); err != nil {
		t.Fatal(err)
	}
	before := c.Clock.Tick().Time
	_, err := adapter.ORSetState(c, s, workload.Op{Kind: workload.OpRemove, Pos: 0.5})
	if !errors.Is(err, adapter.ErrNoop) || !errors.Is(err, crdt.ErrNoop) {
		t.Fatalf("remove from an empty set = %v, want ErrNoop", err)
	}
	if *dots != 1 || c.Clock.Tick().Time != before+1 {
		t.Fatal("a no-op remove ticked the clock or drew a dot")
	}
	if len(s.Elems()) != 0 || s.Stats().Tombstones != 1 {
		t.Fatalf("a no-op remove changed the state: %+v", s.Stats())
	}
}

func TestORSetStateRejects(t *testing.T) {
	tests := []struct {
		name  string
		op    workload.Op
		wrong bool
	}{
		{"increment", workload.Op{Kind: workload.OpInc, N: 1}, true},
		{"map put", workload.Op{Kind: workload.OpPut}, true},
		{"pos 1", workload.Op{Kind: workload.OpRemove, Pos: 1}, false},
		{"negative pos", workload.Op{Kind: workload.OpRemove, Pos: -0.1}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, _ := ctxWithDots(1)
			s := orset.New()
			if _, err := adapter.ORSetState(c, s, workload.Op{Kind: workload.OpAdd, Elem: "x"}); err != nil {
				t.Fatal(err)
			}
			_, err := adapter.ORSetState(c, s, tt.op)
			if err == nil || errors.Is(err, adapter.ErrNoop) || errors.Is(err, adapter.ErrWrongKind) != tt.wrong {
				t.Fatalf("error = %v, want ErrWrongKind: %v", err, tt.wrong)
			}
			if !slices.Equal(s.Elems(), []string{"x"}) || s.Stats().Tombstones != 0 {
				t.Fatal("a rejected op changed the state")
			}
		})
	}
}

// OpPut writes op.Value to op.Elem with the replica's next dot and the one
// tick of the op as its timestamp (tech.md §5.4).
func TestORMapStatePut(t *testing.T) {
	c, dots := ctxWithDots(3)
	c.Clock.Observe(4)
	s := ormap.New()
	op := workload.Op{Kind: workload.OpPut, Elem: "k", Value: []byte("v")}
	delta, err := adapter.ORMapState(c, s, op)
	if err != nil {
		t.Fatal(err)
	}
	op.Value[0] = 'X'
	want := ormap.New()
	want.Put("k", []byte("v"), clock.Dot{Replica: 3, Counter: 1}, clock.Lamport{Time: 5, Replica: 3})
	for name, st := range map[string]*ormap.State{"state": s, "delta": delta} {
		if !st.Leq(want) || !want.Leq(st) {
			t.Errorf("%s is not {k: {(3,1): v at (5,3)}}", name)
		}
	}
	if next := c.Clock.Tick().Time; *dots != 1 || next != 6 {
		t.Fatalf("%d dots drawn, next tick %d; want 1 and 6", *dots, next)
	}
}

// OpDelete takes the key floor(Pos × len(view)) of the sorted local view;
// op.Elem is not used (tech.md §5.4).
func TestORMapStateDeletePicksByPos(t *testing.T) {
	tests := []struct {
		pos  float64
		want string
	}{{0, "a"}, {0.24, "a"}, {0.25, "b"}, {0.5, "c"}, {0.99, "d"}}
	for _, tt := range tests {
		c, _ := ctxWithDots(1)
		s := ormap.New()
		for _, k := range []string{"d", "b", "a", "c"} {
			if _, err := adapter.ORMapState(c, s, workload.Op{Kind: workload.OpPut, Elem: k}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := adapter.ORMapState(c, s, workload.Op{Kind: workload.OpDelete, Elem: "b", Pos: tt.pos}); err != nil {
			t.Fatal(err)
		}
		if _, ok := s.Get(tt.want); ok || len(s.Keys()) != 3 {
			t.Errorf("pos %v: keys %q, want all but %q", tt.pos, s.Keys(), tt.want)
		}
	}
}

// A delete from an empty view is a no-op: ErrNoop, no tick, no dot
// (tech.md §6.4).
func TestORMapStateDeleteFromEmptyIsNoop(t *testing.T) {
	c, dots := ctxWithDots(1)
	s := ormap.New()
	if _, err := adapter.ORMapState(c, s, workload.Op{Kind: workload.OpPut, Elem: "k"}); err != nil {
		t.Fatal(err)
	}
	if _, err := adapter.ORMapState(c, s, workload.Op{Kind: workload.OpDelete}); err != nil {
		t.Fatal(err)
	}
	before := c.Clock.Tick().Time
	_, err := adapter.ORMapState(c, s, workload.Op{Kind: workload.OpDelete, Pos: 0.5})
	if !errors.Is(err, adapter.ErrNoop) {
		t.Fatalf("delete from an empty map = %v, want ErrNoop", err)
	}
	if *dots != 1 || c.Clock.Tick().Time != before+1 {
		t.Fatal("a no-op delete ticked the clock or drew a dot")
	}
	if len(s.Keys()) != 0 || s.Stats().Tombstones != 1 {
		t.Fatalf("a no-op delete changed the state: %+v", s.Stats())
	}
}

func TestORMapStateRejects(t *testing.T) {
	tests := []struct {
		name  string
		op    workload.Op
		wrong bool
	}{
		{"set add", workload.Op{Kind: workload.OpAdd}, true},
		{"register set", workload.Op{Kind: workload.OpSet}, true},
		{"pos 1", workload.Op{Kind: workload.OpDelete, Pos: 1}, false},
		{"negative pos", workload.Op{Kind: workload.OpDelete, Pos: -0.1}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, _ := ctxWithDots(1)
			s := ormap.New()
			if _, err := adapter.ORMapState(c, s, workload.Op{Kind: workload.OpPut, Elem: "k"}); err != nil {
				t.Fatal(err)
			}
			_, err := adapter.ORMapState(c, s, tt.op)
			if err == nil || errors.Is(err, adapter.ErrNoop) || errors.Is(err, adapter.ErrWrongKind) != tt.wrong {
				t.Fatalf("error = %v, want ErrWrongKind: %v", err, tt.wrong)
			}
			if !slices.Equal(s.Keys(), []string{"k"}) || s.Stats().Tombstones != 0 {
				t.Fatal("a rejected op changed the state")
			}
		})
	}
}

func rgaOp(kind workload.OpKind, v string, pos, to float64) workload.Op {
	return workload.Op{Kind: kind, Value: []byte(v), Pos: pos, To: to}
}

func rgaList(s *rga.State) string {
	var b []byte
	for _, v := range s.Values() {
		b = append(b, v...)
	}
	return string(b)
}

// rgaABCD returns the list abcd typed through the adapter and its context.
func rgaABCD(t *testing.T) (*adapter.Ctx, *rga.State) {
	t.Helper()
	c := ctx(1)
	s := rga.New()
	for _, v := range []string{"a", "b", "c", "d"} {
		if _, err := adapter.RGAState(c, s, rgaOp(workload.OpInsert, v, 0.999, 0)); err != nil {
			t.Fatal(err)
		}
	}
	return c, s
}

// An insert picks the slot floor(Pos × (Len()+1)), so Pos near 1 appends
// (tech.md §7); the new node ID is the one tick of the op.
func TestRGAStateInsertPicksSlot(t *testing.T) {
	tests := []struct {
		pos  float64
		want string
	}{{0, "Xabcd"}, {0.19, "Xabcd"}, {0.2, "aXbcd"}, {0.5, "abXcd"}, {0.79, "abcXd"}, {0.8, "abcdX"}, {0.99, "abcdX"}}
	for _, tt := range tests {
		c, s := rgaABCD(t)
		delta, err := adapter.RGAState(c, s, rgaOp(workload.OpInsert, "X", tt.pos, 0))
		if err != nil {
			t.Fatal(err)
		}
		if got := rgaList(s); got != tt.want {
			t.Errorf("pos %v: list %q, want %q", tt.pos, got, tt.want)
		}
		if delta.MaxTime() != 5 || c.Clock.Tick().Time != 6 {
			t.Errorf("pos %v: insert ID time %d, want 5, one tick per op", tt.pos, delta.MaxTime())
		}
	}
}

// A delete picks the element floor(Pos × Len()); a move picks its element
// by Pos and its target index by To, both over Len() (tech.md §5.4).
func TestRGAStateDeleteAndMovePickByPos(t *testing.T) {
	tests := []struct {
		name    string
		op      workload.Op
		want    string
		tombs   int
		maxTime uint64
	}{
		{"delete first", rgaOp(workload.OpDeleteAt, "", 0, 0), "bcd", 1, 4},
		{"delete third", rgaOp(workload.OpDeleteAt, "", 0.5, 0), "abd", 1, 4},
		{"delete last", rgaOp(workload.OpDeleteAt, "", 0.99, 0.5), "abc", 1, 4},
		{"move first to last", rgaOp(workload.OpMove, "", 0, 0.99), "bcda", 1, 5},
		{"move last to first", rgaOp(workload.OpMove, "", 0.75, 0), "dabc", 1, 5},
		{"move second to third", rgaOp(workload.OpMove, "", 0.25, 0.5), "acbd", 1, 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, s := rgaABCD(t)
			if _, err := adapter.RGAState(c, s, tt.op); err != nil {
				t.Fatal(err)
			}
			if got := rgaList(s); got != tt.want || s.Stats().Tombstones != tt.tombs || s.MaxTime() != tt.maxTime {
				t.Errorf("list %q, %d tombstones, MaxTime %d; want %q, %d, %d", got, s.Stats().Tombstones, s.MaxTime(), tt.want, tt.tombs, tt.maxTime)
			}
			if next := c.Clock.Tick().Time; next != 6 {
				t.Errorf("next tick %d, want 6: one tick per op", next)
			}
		})
	}
}

// A delete or move on an empty list is a no-op: ErrNoop, no tick
// (tech.md §6.4).
func TestRGAStateEmptyListIsNoop(t *testing.T) {
	for _, kind := range []workload.OpKind{workload.OpDeleteAt, workload.OpMove} {
		c := ctx(1)
		s := rga.New()
		_, err := adapter.RGAState(c, s, rgaOp(kind, "", 0.5, 0.5))
		if !errors.Is(err, adapter.ErrNoop) {
			t.Fatalf("op kind %d on an empty list = %v, want ErrNoop", kind, err)
		}
		if c.Clock.Tick().Time != 1 || s.Stats() != rga.New().Stats() {
			t.Fatalf("op kind %d: a no-op ticked the clock or changed the state", kind)
		}
	}
}

func TestRGAStateRejects(t *testing.T) {
	tests := []struct {
		name  string
		op    workload.Op
		wrong bool
	}{
		{"map put", workload.Op{Kind: workload.OpPut}, true},
		{"record add", workload.Op{Kind: workload.OpAddRecord}, true},
		{"insert at pos 1", rgaOp(workload.OpInsert, "x", 1, 0), false},
		{"delete at negative pos", rgaOp(workload.OpDeleteAt, "", -0.1, 0), false},
		{"move from pos 1", rgaOp(workload.OpMove, "", 1, 0), false},
		{"move to 1", rgaOp(workload.OpMove, "", 0, 1), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, s := rgaABCD(t)
			_, err := adapter.RGAState(c, s, tt.op)
			if err == nil || errors.Is(err, adapter.ErrNoop) || errors.Is(err, adapter.ErrWrongKind) != tt.wrong {
				t.Fatalf("error = %v, want ErrWrongKind: %v", err, tt.wrong)
			}
			if rgaList(s) != "abcd" || s.MaxTime() != 4 || c.Clock.Tick().Time != 5 {
				t.Fatal("a rejected op changed the state or ticked the clock")
			}
		})
	}
}

// docABC returns the records a, b, c added through the adapter, front to
// back, with their context: record IDs r1.1, r1.2, r1.3, the clock at 3.
func docABC(t *testing.T) (*adapter.Ctx, *uint64, *listdoc.State) {
	t.Helper()
	c, dots := ctxWithDots(1)
	s := listdoc.New()
	for _, v := range []string{"a", "b", "c"} {
		if _, err := adapter.ListDocState(c, s, workload.Op{Kind: workload.OpAddRecord, Value: []byte(v), Pos: 0.999}); err != nil {
			t.Fatal(err)
		}
	}
	return c, dots, s
}

func docNames(s *listdoc.State) string {
	var b []byte
	for _, r := range s.Records() {
		v, _ := s.Field(r, "name")
		b = append(b, v...)
	}
	return string(b)
}

// Each record op resolves its position over the visible records (tech.md
// §5.4, §7): an add picks one of len+1 slots, the others pick a record by
// Pos, a move its target by To. Every op ticks once; add and edit draw a
// dot.
func TestListDocStatePicksByPos(t *testing.T) {
	tests := []struct {
		name  string
		op    workload.Op
		names string
		dots  uint64
	}{
		{"add first", workload.Op{Kind: workload.OpAddRecord, Value: []byte("X"), Pos: 0}, "Xabc", 4},
		{"add between", workload.Op{Kind: workload.OpAddRecord, Value: []byte("X"), Pos: 0.5}, "abXc", 4},
		{"add last", workload.Op{Kind: workload.OpAddRecord, Value: []byte("X"), Pos: 0.75}, "abcX", 4},
		{"delete middle", workload.Op{Kind: workload.OpDeleteRecord, Pos: 0.5}, "ac", 3},
		{"move first to last", workload.Op{Kind: workload.OpMoveRecord, Pos: 0, To: 0.99}, "bca", 3},
		{"move last to first", workload.Op{Kind: workload.OpMoveRecord, Pos: 0.9, To: 0}, "cab", 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, dots, s := docABC(t)
			if _, err := adapter.ListDocState(c, s, tt.op); err != nil {
				t.Fatal(err)
			}
			if got := docNames(s); got != tt.names || *dots != tt.dots {
				t.Errorf("names %q, %d dots; want %q, %d", got, *dots, tt.names, tt.dots)
			}
			if next := c.Clock.Tick().Time; next != 5 {
				t.Errorf("next tick %d, want 5: one tick per op", next)
			}
		})
	}
}

// OpEditField writes op.Value to op.Field of the record at Pos, with the
// next dot and the op's tick as its timestamp.
func TestListDocStateEditField(t *testing.T) {
	c, dots, s := docABC(t)
	op := workload.Op{Kind: workload.OpEditField, Field: "qty", Value: []byte("7"), Pos: 0.5}
	if _, err := adapter.ListDocState(c, s, op); err != nil {
		t.Fatal(err)
	}
	if v, ok := s.Field("r1.2", "qty"); !ok || string(v) != "7" || *dots != 4 || s.MaxTime() != 4 {
		t.Fatalf("qty of r1.2 = %q, %v; %d dots, MaxTime %d; want 7, 4 dots, time 4", v, ok, *dots, s.MaxTime())
	}
	op.Field = "price"
	if _, err := adapter.ListDocState(c, s, op); err == nil || errors.Is(err, adapter.ErrNoop) {
		t.Fatalf("edit of a field outside the closed set = %v, want an error", err)
	}
}

// On an empty list every op but an add is a no-op: ErrNoop, no tick, no
// dot (tech.md §6.4).
func TestListDocStateEmptyListIsNoop(t *testing.T) {
	for _, kind := range []workload.OpKind{workload.OpDeleteRecord, workload.OpEditField, workload.OpMoveRecord} {
		c, dots := ctxWithDots(1)
		s := listdoc.New()
		op := workload.Op{Kind: kind, Field: "qty", Pos: 0.5, To: 0.5}
		if _, err := adapter.ListDocState(c, s, op); !errors.Is(err, adapter.ErrNoop) {
			t.Fatalf("op kind %d on an empty list = %v, want ErrNoop", kind, err)
		}
		if *dots != 0 || c.Clock.Tick().Time != 1 || s.Stats() != listdoc.New().Stats() {
			t.Fatalf("op kind %d: a no-op ticked, drew a dot or changed the state", kind)
		}
	}
}

func TestListDocStateRejects(t *testing.T) {
	tests := []struct {
		name  string
		op    workload.Op
		wrong bool
	}{
		{"list insert", workload.Op{Kind: workload.OpInsert}, true},
		{"map put", workload.Op{Kind: workload.OpPut}, true},
		{"add at pos 1", workload.Op{Kind: workload.OpAddRecord, Pos: 1}, false},
		{"delete at negative pos", workload.Op{Kind: workload.OpDeleteRecord, Pos: -0.5}, false},
		{"move to 1", workload.Op{Kind: workload.OpMoveRecord, To: 1}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, dots, s := docABC(t)
			_, err := adapter.ListDocState(c, s, tt.op)
			if err == nil || errors.Is(err, adapter.ErrNoop) || errors.Is(err, adapter.ErrWrongKind) != tt.wrong {
				t.Fatalf("error = %v, want ErrWrongKind: %v", err, tt.wrong)
			}
			if docNames(s) != "abc" || *dots != 3 || c.Clock.Tick().Time != 4 {
				t.Fatal("a rejected op changed the state, ticked or drew a dot")
			}
		})
	}
}
