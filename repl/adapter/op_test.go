package adapter_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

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

// variant runs one workload op through an adapter on its own state and
// returns the value afterwards.
type variant func(ctx *adapter.Ctx, op workload.Op) (value []byte, err error)

// stateVariant wraps a state adapter and its lattice.
func stateVariant[T crdt.Lattice[T]](s T, adapt adapter.StateAdapter[T]) variant {
	return func(ctx *adapter.Ctx, op workload.Op) ([]byte, error) {
		if _, err := adapt(ctx, s, op); err != nil {
			return nil, err
		}
		return s.ValueBytes(), nil
	}
}

// opVariant wraps an op adapter and its op variant: the body is applied
// like a local op.
func opVariant(s crdt.OpCRDT, adapt adapter.OpAdapter) variant {
	return func(ctx *adapter.Ctx, op workload.Op) ([]byte, error) {
		body, err := adapt(ctx, s, op)
		if err != nil {
			return nil, err
		}
		if err := s.ApplyOp(body); err != nil {
			return nil, err
		}
		return s.ValueBytes(), nil
	}
}

// adapterKinds pairs the two adapters of every kind with the op kinds they
// accept and one op kind they reject.
var adapterKinds = []struct {
	name    string
	state   func() variant
	op      func() variant
	opState crdt.OpCRDT
	kinds   []workload.OpKind
	foreign workload.OpKind
}{
	{"gcounter", func() variant { return stateVariant(gcounter.New(), adapter.GCounterState) },
		func() variant { return opVariant(gcounter.NewOpCounter(), adapter.GCounterOp) }, gcounter.NewOpCounter(),
		[]workload.OpKind{workload.OpInc}, workload.OpDec},
	{"pncounter", func() variant { return stateVariant(pncounter.New(), adapter.PNCounterState) },
		func() variant { return opVariant(pncounter.NewOpCounter(), adapter.PNCounterOp) }, pncounter.NewOpCounter(),
		[]workload.OpKind{workload.OpInc, workload.OpDec}, workload.OpSet},
	{"lwwreg", func() variant { return stateVariant(lwwreg.New(), adapter.LWWRegisterState) },
		func() variant { return opVariant(lwwreg.NewOpRegister(), adapter.LWWRegisterOp) }, lwwreg.NewOpRegister(),
		[]workload.OpKind{workload.OpSet}, workload.OpInc},
	{"orset", func() variant { return stateVariant(orset.New(), adapter.ORSetState) },
		func() variant { return opVariant(orset.NewOpSet(), adapter.ORSetOp) }, orset.NewOpSet(),
		[]workload.OpKind{workload.OpAdd, workload.OpRemove}, workload.OpPut},
	{"ormap", func() variant { return stateVariant(ormap.New(), adapter.ORMapState) },
		func() variant { return opVariant(ormap.NewOpMap(), adapter.ORMapOp) }, ormap.NewOpMap(),
		[]workload.OpKind{workload.OpPut, workload.OpDelete}, workload.OpAdd},
	{"rga", func() variant { return stateVariant(rga.New(), adapter.RGAState) },
		func() variant { return opVariant(rga.NewOpList(), adapter.RGAOp) }, rga.NewOpList(),
		[]workload.OpKind{workload.OpInsert, workload.OpDeleteAt, workload.OpMove}, workload.OpPut},
	{"listdoc", func() variant { return stateVariant(listdoc.New(), adapter.ListDocState) },
		func() variant { return opVariant(listdoc.NewOpDoc(), adapter.ListDocOp) }, listdoc.NewOpDoc(),
		[]workload.OpKind{workload.OpAddRecord, workload.OpDeleteRecord, workload.OpEditField, workload.OpMoveRecord}, workload.OpInsert},
}

// countingCtx is an adapter context whose dot draws are counted.
func countingCtx(dots *uint64) *adapter.Ctx {
	return &adapter.Ctx{Replica: 1, Clock: clock.NewLamportClock(1), NextDot: func() clock.Dot {
		*dots++
		return clock.Dot{Replica: 1, Counter: *dots}
	}}
}

// The state and op adapters of a kind are one mapping (tech.md §6.4): on
// the same ops they give the same values and the same errors, tick the
// clock and draw dots alike, ErrNoop included, which does neither.
func TestStateAndOpAdaptersAgree(t *testing.T) {
	for _, k := range adapterKinds {
		t.Run(k.name, func(t *testing.T) {
			rapid.Check(t, func(t *rapid.T) {
				st, op := k.state(), k.op()
				var sDots, oDots uint64
				sCtx, oCtx := countingCtx(&sDots), countingCtx(&oDots)
				for i := range rapid.IntRange(1, 30).Draw(t, "ops") {
					w := workload.Op{
						ID: uint64(i + 1), Replica: 1, Kind: rapid.SampledFrom(k.kinds).Draw(t, "kind"), N: 1,
						Elem:  rapid.SampledFrom([]string{"a", "b", "c"}).Draw(t, "elem"),
						Field: rapid.SampledFrom([]string{"name", "qty"}).Draw(t, "field"),
						Value: rapid.SliceOfN(rapid.Byte(), 0, 3).Draw(t, "value"),
						Pos:   rapid.Float64Range(0, 0.999).Draw(t, "pos"),
						To:    rapid.Float64Range(0, 0.999).Draw(t, "to"),
					}
					sv, serr := st(sCtx, w)
					ov, oerr := op(oCtx, w)
					switch {
					case (serr == nil) != (oerr == nil) || errors.Is(serr, adapter.ErrNoop) != errors.Is(oerr, adapter.ErrNoop):
						t.Fatalf("op %d %v: state %v, op %v", i, w.Kind, serr, oerr)
					case serr == nil && !bytes.Equal(sv, ov):
						t.Fatalf("op %d %v: state value %x, op value %x", i, w.Kind, sv, ov)
					case sDots != oDots || sCtx.Clock.Tick() != oCtx.Clock.Tick():
						t.Fatalf("op %d %v: the variants drew dots or ticked differently", i, w.Kind)
					}
				}
			})
		})
	}
}

// An op adapter rejects op kinds of other CRDT kinds with ErrWrongKind and
// the op variant of another kind with an error; neither ticks the clock.
func TestOpAdaptersReject(t *testing.T) {
	ops := map[string]adapter.OpAdapter{
		"gcounter": adapter.GCounterOp, "pncounter": adapter.PNCounterOp, "lwwreg": adapter.LWWRegisterOp,
		"orset": adapter.ORSetOp, "ormap": adapter.ORMapOp, "rga": adapter.RGAOp, "listdoc": adapter.ListDocOp,
	}
	for i, k := range adapterKinds {
		adapt := ops[k.name]
		c := ctx(1)
		if _, err := adapt(c, k.opState, workload.Op{Kind: k.foreign, N: 1}); !errors.Is(err, adapter.ErrWrongKind) {
			t.Errorf("%s: op kind %v = %v, want ErrWrongKind", k.name, k.foreign, err)
		}
		other := adapterKinds[(i+1)%len(adapterKinds)].opState
		if _, err := adapt(c, other, workload.Op{Kind: k.kinds[0], N: 1}); err == nil || errors.Is(err, adapter.ErrWrongKind) {
			t.Errorf("%s on the state of another kind = %v, want an error", k.name, err)
		}
		if ts := c.Clock.Tick(); ts.Time != 1 {
			t.Errorf("%s: a rejected op ticked the clock", k.name)
		}
	}
	if _, err := adapter.PNCounterOp(ctx(1), pncounter.NewOpCounter(), workload.Op{Kind: workload.OpDec, N: -1}); err == nil || errors.Is(err, adapter.ErrWrongKind) {
		t.Errorf("pncounter step by -1 = %v, want an error other than ErrWrongKind", err)
	}
}
