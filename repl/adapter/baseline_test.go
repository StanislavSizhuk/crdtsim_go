package adapter_test

import (
	"errors"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/baseline"
	"github.com/StanislavSizhuk/crdtsim/repl/adapter"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// baseABC returns the records a, b, c added through the baseline adapter,
// front to back, in granularity g, with their context: record IDs r1.1,
// r1.2, r1.3, the clock at 3, three dots drawn.
func baseABC(t *testing.T, g baseline.Granularity) (*adapter.Ctx, *uint64, *baseline.LWWDoc) {
	t.Helper()
	c, dots := ctxWithDots(1)
	s := baseline.New(g)
	for i, v := range []string{"a", "b", "c"} {
		op := workload.Op{Kind: workload.OpAddRecord, At: int64(i), Value: []byte(v), Pos: 0.999}
		if _, err := adapter.BaselineState(0)(c, s, op); err != nil {
			t.Fatal(err)
		}
	}
	return c, dots, s
}

func baseNames(s *baseline.LWWDoc) string {
	var b []byte
	for _, r := range s.Records() {
		v, _ := s.Field(r, "name")
		b = append(b, v...)
	}
	return string(b)
}

// The baseline maps record ops as ListDoc does (tech.md §9): an add picks
// one of len+1 slots, the others a record by Pos, a move its target by To,
// an edit op.Field. Every applied op ticks once and draws one dot.
func TestBaselineStatePicksByPos(t *testing.T) {
	tests := []struct {
		name  string
		op    workload.Op
		names string
	}{
		{"add first", workload.Op{Kind: workload.OpAddRecord, Value: []byte("X"), Pos: 0}, "Xabc"},
		{"add between", workload.Op{Kind: workload.OpAddRecord, Value: []byte("X"), Pos: 0.5}, "abXc"},
		{"add last", workload.Op{Kind: workload.OpAddRecord, Value: []byte("X"), Pos: 0.75}, "abcX"},
		{"delete middle", workload.Op{Kind: workload.OpDeleteRecord, Pos: 0.5}, "ac"},
		{"move first to last", workload.Op{Kind: workload.OpMoveRecord, Pos: 0, To: 0.99}, "bca"},
		{"move last to first", workload.Op{Kind: workload.OpMoveRecord, Pos: 0.9, To: 0}, "cab"},
		{"edit middle", workload.Op{Kind: workload.OpEditField, Field: "name", Value: []byte("B"), Pos: 0.5}, "aBc"},
	}
	for _, g := range []baseline.Granularity{baseline.Document, baseline.Record} {
		for _, tt := range tests {
			t.Run(g.String()+"/"+tt.name, func(t *testing.T) {
				c, dots, s := baseABC(t, g)
				tt.op.At = 10
				if _, err := adapter.BaselineState(0)(c, s, tt.op); err != nil {
					t.Fatal(err)
				}
				if got := baseNames(s); got != tt.names || *dots != 4 {
					t.Errorf("names %q, %d dots; want %q, 4", got, *dots, tt.names)
				}
				if next := c.Clock.Tick().Time; next != 5 {
					t.Errorf("next tick %d, want 5: one tick per op", next)
				}
			})
		}
	}
}

// The physical clock of the replica is op.At + skew (tech.md §9): a write
// of a device whose clock is ahead beats a later write of a device on
// time, and loses to it when the clock is not ahead.
func TestBaselineStateSkew(t *testing.T) {
	for _, skew := range []int64{0, 500} {
		ahead, _ := ctxWithDots(1)
		onTime, _ := ctxWithDots(2)
		s := baseline.New(baseline.Record)
		if _, err := adapter.BaselineState(skew)(ahead, s, workload.Op{Kind: workload.OpAddRecord, At: 1000, Value: []byte("a")}); err != nil {
			t.Fatal(err)
		}
		other := baseline.New(baseline.Record)
		other.Join(s)
		edit := workload.Op{Kind: workload.OpEditField, At: 1200, Field: "name", Value: []byte("b")}
		if _, err := adapter.BaselineState(0)(onTime, other, edit); err != nil {
			t.Fatal(err)
		}
		want := map[int64]string{0: "b", 500: "a"}[skew]
		if got := baseNames(other); got != want {
			t.Errorf("skew %d: edit at 1200 over an add stamped %d leaves %q, want %q", skew, 1000+skew, got, want)
		}
	}
}

// On an empty list every op but an add is a no-op: ErrNoop, no tick, no
// dot (tech.md §6.4).
func TestBaselineStateEmptyListIsNoop(t *testing.T) {
	for _, kind := range []workload.OpKind{workload.OpDeleteRecord, workload.OpEditField, workload.OpMoveRecord} {
		c, dots := ctxWithDots(1)
		s := baseline.New(baseline.Document)
		op := workload.Op{Kind: kind, Field: "qty", Pos: 0.5, To: 0.5}
		if _, err := adapter.BaselineState(0)(c, s, op); !errors.Is(err, adapter.ErrNoop) {
			t.Fatalf("op kind %d on an empty list = %v, want ErrNoop", kind, err)
		}
		if *dots != 0 || c.Clock.Tick().Time != 1 || len(s.Records()) != 0 {
			t.Fatalf("op kind %d: a no-op ticked, drew a dot or changed the state", kind)
		}
	}
}

func TestBaselineStateRejects(t *testing.T) {
	tests := []struct {
		name  string
		op    workload.Op
		wrong bool
	}{
		{"list insert", workload.Op{Kind: workload.OpInsert}, true},
		{"counter inc", workload.Op{Kind: workload.OpInc, N: 1}, true},
		{"add at pos 1", workload.Op{Kind: workload.OpAddRecord, Pos: 1}, false},
		{"delete at negative pos", workload.Op{Kind: workload.OpDeleteRecord, Pos: -0.5}, false},
		{"move to 1", workload.Op{Kind: workload.OpMoveRecord, To: 1}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, dots, s := baseABC(t, baseline.Record)
			_, err := adapter.BaselineState(0)(c, s, tt.op)
			if err == nil || errors.Is(err, adapter.ErrNoop) || errors.Is(err, adapter.ErrWrongKind) != tt.wrong {
				t.Fatalf("error = %v, want ErrWrongKind: %v", err, tt.wrong)
			}
			if baseNames(s) != "abc" || *dots != 3 || c.Clock.Tick().Time != 4 {
				t.Fatal("a rejected op changed the state, ticked or drew a dot")
			}
		})
	}
}
