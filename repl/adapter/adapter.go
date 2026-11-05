package adapter

import (
	"errors"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/baseline"
	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/gcounter"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
	"github.com/StanislavSizhuk/crdtsim/crdt/lwwreg"
	"github.com/StanislavSizhuk/crdtsim/crdt/ormap"
	"github.com/StanislavSizhuk/crdtsim/crdt/orset"
	"github.com/StanislavSizhuk/crdtsim/crdt/pncounter"
	"github.com/StanislavSizhuk/crdtsim/crdt/rga"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// Ctx is the replica context an adapter needs to issue an op.
type Ctx struct {
	Replica clock.ReplicaID
	// Clock ticks once per local op (tech.md §5.1); types with timestamps
	// use the returned Lamport.
	Clock *clock.LamportClock
	// NextDot returns the next dot of this replica.
	NextDot func() clock.Dot
}

// StateAdapter turns a workload op into a delta of lattice T (already applied to s).
type StateAdapter[T crdt.Lattice[T]] func(ctx *Ctx, s T, op workload.Op) (delta T, err error)

// OpAdapter turns a workload op into an encoded op body (not yet applied).
type OpAdapter func(ctx *Ctx, s crdt.OpCRDT, op workload.Op) (body []byte, err error)

// ErrNoop is returned when an op does not apply to the local view, such as a
// remove from an empty set. It is not a failure: the simulator counts the op
// as skipped. It is the sentinel of the type packages, so a mutator's ErrNoop
// passes through unchanged.
var ErrNoop = crdt.ErrNoop

// ErrWrongKind is returned for an op kind the CRDT kind does not support. It
// means the experiment config is wrong.
var ErrWrongKind = errors.New("op kind not supported by crdt kind")

// GCounterState applies OpInc to a G-Counter lattice.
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

// GCounterOp issues OpInc on an op-based G-Counter: the body of an
// increment by N, which the causal layer then applies.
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

// PNCounterState applies OpInc and OpDec to a PN-Counter lattice: both
// change the entry of the issuing replica, in P or in N.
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

// PNCounterOp issues OpInc and OpDec on an op-based PN-Counter: the body of
// an addition of N or of −N.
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

// The types below the counters have the same mutators in both variants;
// only the result differs: a delta of the lattice or an op body. One
// generic mapping per kind serves both, so every mode runs the same
// sequence of mutators on the same trace (tech.md §6.4). D is the result.

// register is what the two LWW-Register variants share.
type register[D any] interface {
	Set(v []byte, ts clock.Lamport) D
}

// LWWRegisterState applies OpSet to an LWW-Register lattice.
func LWWRegisterState(ctx *Ctx, s *lwwreg.State, op workload.Op) (*lwwreg.State, error) {
	return lwwRegister[*lwwreg.State](ctx, s, op)
}

// LWWRegisterOp issues OpSet on an op-based LWW-Register.
func LWWRegisterOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	r, err := opState[*lwwreg.OpRegister](s, "lwwreg")
	if err != nil {
		return nil, err
	}
	return lwwRegister[[]byte](ctx, r, op)
}

// lwwRegister maps OpSet to a write with the replica's next Lamport
// timestamp, which is larger than every timestamp the replica has merged,
// so it wins over every write the replica has seen.
func lwwRegister[D any](ctx *Ctx, s register[D], op workload.Op) (D, error) {
	if op.Kind != workload.OpSet {
		var zero D
		return zero, fmt.Errorf("adapter: %w: op kind %d on lwwreg", ErrWrongKind, op.Kind)
	}
	return s.Set(op.Value, ctx.Clock.Tick()), nil
}

// set is what the two OR-Set variants share.
type set[D any] interface {
	Elems() []string
	Add(e string, dot clock.Dot) D
	Remove(e string) (D, error)
}

// ORSetState applies OpAdd and OpRemove to an OR-Set lattice.
func ORSetState(ctx *Ctx, s *orset.State, op workload.Op) (*orset.State, error) {
	return orSet[*orset.State](ctx, s, op)
}

// ORSetOp issues OpAdd and OpRemove on an op-based OR-Set.
func ORSetOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	c, err := opState[*orset.OpSet](s, "orset")
	if err != nil {
		return nil, err
	}
	return orSet[[]byte](ctx, c, op)
}

// orSet maps the set ops. An add tags op.Elem with the replica's next dot.
// A remove takes the element at op.Pos of the sorted local view, since the
// trace does not depend on state (tech.md §7), and removes the tags of it
// seen here, so a concurrent add survives. A remove from an empty view
// returns ErrNoop before the clock ticks or a dot is drawn.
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

// kvMap is what the two OR-Map variants share.
type kvMap[D any] interface {
	Keys() []string
	Put(k string, v []byte, dot clock.Dot, ts clock.Lamport) D
	Delete(k string) (D, error)
}

// ORMapState applies OpPut and OpDelete to an OR-Map lattice.
func ORMapState(ctx *Ctx, s *ormap.State, op workload.Op) (*ormap.State, error) {
	return orMap[*ormap.State](ctx, s, op)
}

// ORMapOp issues OpPut and OpDelete on an op-based OR-Map.
func ORMapOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	m, err := opState[*ormap.OpMap](s, "ormap")
	if err != nil {
		return nil, err
	}
	return orMap[[]byte](ctx, m, op)
}

// orMap maps the map ops. A put writes op.Value to op.Elem with the
// replica's next dot and next Lamport timestamp, so it replaces every write
// of the key seen here and orders against concurrent ones. A delete takes
// the key at op.Pos of the sorted local view, as an OR-Set remove does, and
// removes the writes of it seen here. A delete from an empty view returns
// ErrNoop before the clock ticks or a dot is drawn.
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

// list is what the two RGA variants share.
type list[D any] interface {
	Len() int
	InsertAt(i int, v []byte, id clock.Lamport) D
	DeleteAt(i int) D
	Move(from, to int, id clock.Lamport) D
}

// RGAState applies OpInsert, OpDeleteAt and OpMove to an RGA lattice.
func RGAState(ctx *Ctx, s *rga.State, op workload.Op) (*rga.State, error) {
	return rgaList[*rga.State](ctx, s, op)
}

// RGAOp issues OpInsert, OpDeleteAt and OpMove on an op-based RGA.
func RGAOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	l, err := opState[*rga.OpList](s, "rga")
	if err != nil {
		return nil, err
	}
	return rgaList[[]byte](ctx, l, op)
}

// rgaList maps the list ops. Positions are fractions of the local list
// (tech.md §7): an insert picks one of the Len()+1 slots, so it can also
// append; a delete and both ends of a move pick an element. Inserts and
// moves take the next Lamport tick as the new node ID; the replica's clock
// has observed every merged ID, so the node lands where it was asked
// (§5.4). A delete or move on an empty list returns ErrNoop before the
// clock ticks.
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

// doc is what the two ListDoc variants share.
type doc[D any] interface {
	Records() []string
	AddRecord(pos int, v []byte, dot clock.Dot, ts clock.Lamport) D
	DeleteRecord(pos int) D
	EditField(recID, field string, v []byte, dot clock.Dot, ts clock.Lamport) (D, error)
	MoveRecord(from, to int, id clock.Lamport) D
}

// ListDocState applies the record ops to a ListDoc lattice.
func ListDocState(ctx *Ctx, s *listdoc.State, op workload.Op) (*listdoc.State, error) {
	return listDoc[*listdoc.State](ctx, s, op)
}

// ListDocOp issues the record ops on an op-based ListDoc.
func ListDocOp(ctx *Ctx, s crdt.OpCRDT, op workload.Op) ([]byte, error) {
	d, err := opState[*listdoc.OpDoc](s, "listdoc")
	if err != nil {
		return nil, err
	}
	return listDoc[[]byte](ctx, d, op)
}

// listDoc maps the record ops. Positions are fractions of the visible
// records (tech.md §7): an added record picks one of the len+1 slots, the
// other ops pick a record, and a move also picks its target index by To.
// An add or edit takes the replica's next dot, which also names a new
// record, and every applied op ticks the clock once. Ops other than an add
// on an empty list return ErrNoop before the clock ticks or a dot is drawn.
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

// BaselineState returns the adapter of a baseline replica whose physical
// clock is skewMs off the model time (tech.md §9). It maps the record ops
// as listDoc does: an added record picks one of the len+1 slots, the other
// ops pick a visible record, and ops other than an add on an empty list
// return ErrNoop before the clock ticks or a dot is drawn. Every applied op
// ticks the clock once and is stamped with the device's clock reading
// op.At + skewMs and the next dot.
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

// opState returns the op variant behind s. The replica pairs every op
// variant with its own adapter, so a mismatch is a programmer error; it is
// still reported as an error rather than a panic, like a wrong op kind.
func opState[T crdt.OpCRDT](s crdt.OpCRDT, kind string) (T, error) {
	c, ok := s.(T)
	if !ok {
		var zero T
		return zero, fmt.Errorf("adapter: %s op adapter on state %T", kind, s)
	}
	return c, nil
}

// index maps a position fraction x in [0, 1) to an index in [0, n), n > 0,
// as floor(x × n) (tech.md §7). min guards the last index against rounding
// of the product. An insert passes the slot count n = len(view)+1.
func index(x float64, n int) int {
	return min(int(x*float64(n)), n-1)
}

// checkFraction rejects a position outside [0, 1): a trace never holds one,
// so it is an error, not a no-op.
func checkFraction(op, field string, x float64) error {
	if !(x >= 0 && x < 1) {
		return fmt.Errorf("adapter: %s at %s %v outside [0, 1)", op, field, x)
	}
	return nil
}
