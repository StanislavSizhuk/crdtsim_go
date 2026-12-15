package adapter

import (
	"errors"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/baseline"
	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/gcounter"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/listdoc"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/lwwreg"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/ormap"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/orset"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/pncounter"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/rga"
	"github.com/StanislavSizhuk/crdtsim_go/workload"
)

type Ctx struct {
	Replica clock.ReplicaID
	Clock   *clock.LamportClock
	NextDot func() clock.Dot
}

type StateAdapter[T crdt.Lattice[T]] func(ctx *Ctx, s T, op workload.Op) (delta T, err error)

type OpAdapter func(ctx *Ctx, s crdt.OpCRDT, op workload.Op) (body []byte, err error)

var ErrNoop = crdt.ErrNoop

var ErrWrongKind = errors.New("op kind not supported by crdt kind")

func GCounterState(ctx *Ctx, s *gcounter.State, op workload.Op) (*gcounter.State, error) {
	if op.Kind != workload.OpInc {
		return nil, fmt.Errorf("adapter: %w: op kind %d on gcounter", ErrWrongKind, op.Kind)
	}
	if op.N < 0 {
		return nil, fmt.Errorf("adapter: gcounter increment by negative N %d", op.N)
	}
	ctx.Clock.Tick()
	return s.Inc(ctx.Replica, uint64(op.N)), nil
}

func GCounterOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	c, err := opState[*gcounter.OpCounter](s, "gcounter")
	if err != nil {
		return nil, err
	}
	if op.Kind != workload.OpInc {
		return nil, fmt.Errorf("adapter: %w: op kind %d on gcounter", ErrWrongKind, op.Kind)
	}
	if op.N < 0 {
		return nil, fmt.Errorf("adapter: gcounter increment by negative N %d", op.N)
	}
	ctx.Clock.Tick()
	return c.Inc(uint64(op.N)), nil
}

func PNCounterState(ctx *Ctx, s *pncounter.State, op workload.Op) (*pncounter.State, error) {
	if op.Kind != workload.OpInc && op.Kind != workload.OpDec {
		return nil, fmt.Errorf("adapter: %w: op kind %d on pncounter", ErrWrongKind, op.Kind)
	}
	if op.N < 0 {
		return nil, fmt.Errorf("adapter: pncounter step by negative N %d", op.N)
	}
	ctx.Clock.Tick()
	if op.Kind == workload.OpDec {
		return s.Dec(ctx.Replica, uint64(op.N)), nil
	}
	return s.Inc(ctx.Replica, uint64(op.N)), nil
}

func PNCounterOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	c, err := opState[*pncounter.OpCounter](s, "pncounter")
	if err != nil {
		return nil, err
	}
	if op.Kind != workload.OpInc && op.Kind != workload.OpDec {
		return nil, fmt.Errorf("adapter: %w: op kind %d on pncounter", ErrWrongKind, op.Kind)
	}
	if op.N < 0 {
		return nil, fmt.Errorf("adapter: pncounter step by negative N %d", op.N)
	}
	ctx.Clock.Tick()
	if op.Kind == workload.OpDec {
		return c.Add(-op.N), nil
	}
	return c.Add(op.N), nil
}

// one generic mapping per kind serves both variants (delta or op body), so
// every mode runs the same mutators on the same trace

type register[D any] interface {
	Set(v []byte, ts clock.Lamport) D
}

func LWWRegisterState(ctx *Ctx, s *lwwreg.State, op workload.Op) (*lwwreg.State, error) {
	return lwwRegister[*lwwreg.State](ctx, s, op)
}

func LWWRegisterOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	r, err := opState[*lwwreg.OpRegister](s, "lwwreg")
	if err != nil {
		return nil, err
	}
	return lwwRegister[[]byte](ctx, r, op)
}

func lwwRegister[D any](ctx *Ctx, s register[D], op workload.Op) (D, error) {
	if op.Kind != workload.OpSet {
		var zero D
		return zero, fmt.Errorf("adapter: %w: op kind %d on lwwreg", ErrWrongKind, op.Kind)
	}
	return s.Set(op.Value, ctx.Clock.Tick()), nil
}

type set[D any] interface {
	Elems() []string
	Add(e string, dot clock.Dot) D
	Remove(e string) (D, error)
}

func ORSetState(ctx *Ctx, s *orset.State, op workload.Op) (*orset.State, error) {
	return orSet[*orset.State](ctx, s, op)
}

func ORSetOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	c, err := opState[*orset.OpSet](s, "orset")
	if err != nil {
		return nil, err
	}
	return orSet[[]byte](ctx, c, op)
}

func orSet[D any](ctx *Ctx, s set[D], op workload.Op) (D, error) {
	var zero D
	switch op.Kind {
	case workload.OpAdd:
		ctx.Clock.Tick()
		return s.Add(op.Elem, ctx.NextDot()), nil
	case workload.OpRemove:
		if err := checkFraction("orset remove", "pos", op.Pos); err != nil {
			return zero, err
		}
		view := s.Elems()
		if len(view) == 0 {
			return zero, fmt.Errorf("adapter: orset remove from an empty set: %w", ErrNoop)
		}
		ctx.Clock.Tick()
		return s.Remove(view[index(op.Pos, len(view))])
	}
	return zero, fmt.Errorf("adapter: %w: op kind %d on orset", ErrWrongKind, op.Kind)
}

type kvMap[D any] interface {
	Keys() []string
	Put(k string, v []byte, dot clock.Dot, ts clock.Lamport) D
	Delete(k string) (D, error)
}

func ORMapState(ctx *Ctx, s *ormap.State, op workload.Op) (*ormap.State, error) {
	return orMap[*ormap.State](ctx, s, op)
}

func ORMapOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	m, err := opState[*ormap.OpMap](s, "ormap")
	if err != nil {
		return nil, err
	}
	return orMap[[]byte](ctx, m, op)
}

func orMap[D any](ctx *Ctx, s kvMap[D], op workload.Op) (D, error) {
	var zero D
	switch op.Kind {
	case workload.OpPut:
		ts := ctx.Clock.Tick()
		return s.Put(op.Elem, op.Value, ctx.NextDot(), ts), nil
	case workload.OpDelete:
		if err := checkFraction("ormap delete", "pos", op.Pos); err != nil {
			return zero, err
		}
		view := s.Keys()
		if len(view) == 0 {
			return zero, fmt.Errorf("adapter: ormap delete from an empty map: %w", ErrNoop)
		}
		ctx.Clock.Tick()
		return s.Delete(view[index(op.Pos, len(view))])
	}
	return zero, fmt.Errorf("adapter: %w: op kind %d on ormap", ErrWrongKind, op.Kind)
}

type list[D any] interface {
	Len() int
	InsertAt(i int, v []byte, id clock.Lamport) D
	DeleteAt(i int) D
	Move(from, to int, id clock.Lamport) D
}

func RGAState(ctx *Ctx, s *rga.State, op workload.Op) (*rga.State, error) {
	return rgaList[*rga.State](ctx, s, op)
}

func RGAOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	l, err := opState[*rga.OpList](s, "rga")
	if err != nil {
		return nil, err
	}
	return rgaList[[]byte](ctx, l, op)
}

func rgaList[D any](ctx *Ctx, s list[D], op workload.Op) (D, error) {
	var zero D
	switch op.Kind {
	case workload.OpInsert:
		if err := checkFraction("rga insert", "pos", op.Pos); err != nil {
			return zero, err
		}
		return s.InsertAt(index(op.Pos, s.Len()+1), op.Value, ctx.Clock.Tick()), nil
	case workload.OpDeleteAt:
		if err := checkFraction("rga delete", "pos", op.Pos); err != nil {
			return zero, err
		}
		n := s.Len()
		if n == 0 {
			return zero, fmt.Errorf("adapter: rga delete from an empty list: %w", ErrNoop)
		}
		ctx.Clock.Tick()
		return s.DeleteAt(index(op.Pos, n)), nil
	case workload.OpMove:
		if err := checkFraction("rga move", "pos", op.Pos); err != nil {
			return zero, err
		}
		if err := checkFraction("rga move", "to", op.To); err != nil {
			return zero, err
		}
		n := s.Len()
		if n == 0 {
			return zero, fmt.Errorf("adapter: rga move in an empty list: %w", ErrNoop)
		}
		return s.Move(index(op.Pos, n), index(op.To, n), ctx.Clock.Tick()), nil
	}
	return zero, fmt.Errorf("adapter: %w: op kind %d on rga", ErrWrongKind, op.Kind)
}

type doc[D any] interface {
	Records() []string
	AddRecord(pos int, v []byte, dot clock.Dot, ts clock.Lamport) D
	DeleteRecord(pos int) D
	EditField(recID, field string, v []byte, dot clock.Dot, ts clock.Lamport) (D, error)
	MoveRecord(from, to int, id clock.Lamport) D
}

func ListDocState(ctx *Ctx, s *listdoc.State, op workload.Op) (*listdoc.State, error) {
	return listDoc[*listdoc.State](ctx, s, op)
}

func ListDocOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	d, err := opState[*listdoc.OpDoc](s, "listdoc")
	if err != nil {
		return nil, err
	}
	return listDoc[[]byte](ctx, d, op)
}

func listDoc[D any](ctx *Ctx, s doc[D], op workload.Op) (D, error) {
	var zero D
	switch op.Kind {
	case workload.OpAddRecord, workload.OpDeleteRecord, workload.OpEditField, workload.OpMoveRecord:
	default:
		return zero, fmt.Errorf("adapter: %w: op kind %d on listdoc", ErrWrongKind, op.Kind)
	}
	if err := checkFraction("listdoc op", "pos", op.Pos); err != nil {
		return zero, err
	}
	recs := s.Records()
	n := len(recs)
	if op.Kind == workload.OpAddRecord {
		ts := ctx.Clock.Tick()
		return s.AddRecord(index(op.Pos, n+1), op.Value, ctx.NextDot(), ts), nil
	}
	if op.Kind == workload.OpMoveRecord {
		if err := checkFraction("listdoc move", "to", op.To); err != nil {
			return zero, err
		}
	}
	if n == 0 {
		return zero, fmt.Errorf("adapter: listdoc op kind %d on an empty list: %w", op.Kind, ErrNoop)
	}
	i := index(op.Pos, n)
	switch op.Kind {
	case workload.OpDeleteRecord:
		ctx.Clock.Tick()
		return s.DeleteRecord(i), nil
	case workload.OpEditField:
		ts := ctx.Clock.Tick()
		return s.EditField(recs[i], op.Field, op.Value, ctx.NextDot(), ts)
	default:
		return s.MoveRecord(i, index(op.To, n), ctx.Clock.Tick()), nil
	}
}

func BaselineState(skewMs int64) StateAdapter[*baseline.LWWDoc] {
	return func(ctx *Ctx, s *baseline.LWWDoc, op workload.Op) (*baseline.LWWDoc, error) {
		switch op.Kind {
		case workload.OpAddRecord, workload.OpDeleteRecord, workload.OpEditField, workload.OpMoveRecord:
		default:
			return nil, fmt.Errorf("adapter: %w: op kind %d on baseline", ErrWrongKind, op.Kind)
		}
		if err := checkFraction("baseline op", "pos", op.Pos); err != nil {
			return nil, err
		}
		if op.Kind == workload.OpMoveRecord {
			if err := checkFraction("baseline move", "to", op.To); err != nil {
				return nil, err
			}
		}
		recs := s.Records()
		n := len(recs)
		if op.Kind != workload.OpAddRecord && n == 0 {
			return nil, fmt.Errorf("adapter: baseline op kind %d on an empty list: %w", op.Kind, ErrNoop)
		}
		ctx.Clock.Tick()
		ts := baseline.TS{Phys: op.At + skewMs, Dot: ctx.NextDot()}
		switch op.Kind {
		case workload.OpAddRecord:
			return s.AddRecord(index(op.Pos, n+1), op.Value, ts), nil
		case workload.OpDeleteRecord:
			return s.DeleteRecord(index(op.Pos, n), ts), nil
		case workload.OpEditField:
			return s.EditField(recs[index(op.Pos, n)], op.Field, op.Value, ts)
		default:
			return s.MoveRecord(index(op.Pos, n), index(op.To, n), ts), nil
		}
	}
}

func opState[T crdt.OpCRDT](s crdt.OpCRDT, kind string) (T, error) {
	c, ok := s.(T)
	if !ok {
		var zero T
		return zero, fmt.Errorf("adapter: %s op adapter on state %T", kind, s)
	}
	return c, nil
}

func index(x float64, n int) int {
	return min(int(x*float64(n)), n-1)
}

func checkFraction(op, field string, x float64) error {
	if !(x >= 0 && x < 1) {
		return fmt.Errorf("adapter: %s at %s %v outside [0, 1)", op, field, x)
	}
	return nil
}
