package adapter_test

import (
	"errors"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/gcounter"
	"github.com/StanislavSizhuk/crdtsim/crdt/lwwreg"
	"github.com/StanislavSizhuk/crdtsim/crdt/pncounter"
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
