package repl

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
	"github.com/StanislavSizhuk/crdtsim_go/repl/adapter"
	"github.com/StanislavSizhuk/crdtsim_go/workload"
)

type Mode uint8

const (
	ModeState Mode = iota + 1
	ModeDelta
	ModeOp
)

type Envelope struct {
	To      clock.ReplicaID
	Payload []byte
}

type Effect []byte

type Replica interface {
	ID() clock.ReplicaID
	Local(op workload.Op) (Effect, error)
	OnTimer(now int64, peers []clock.ReplicaID) []Envelope
	Receive(now int64, from clock.ReplicaID, payload []byte) ([]Envelope, error)
	ValueBytes() []byte
	Stats() ReplicaStats
}

type ReplicaStats struct {
	crdt.Stats
	BufferBytes int
	ClockBytes  int
}

type Config struct {
	DeltaBufferMaxBytes int
	ClockSkewMs         int64
	BaselineGranularity string
}

var ErrUnsupported = errors.New("unsupported crdt kind and mode combination")

var ErrNoop = adapter.ErrNoop

var ErrRelayLocal = errors.New("the relay issues no local ops")

func New(kind crdt.Kind, mode Mode, id clock.ReplicaID, cfg Config) (Replica, error) {
	if id == 0 {
		return nil, errors.New("repl: replica ID 0 is reserved for the relay")
	}
	return newReplica(kind, mode, id, cfg)
}

func NewRelay(kind crdt.Kind, mode Mode, cfg Config) (Replica, error) {
	return newReplica(kind, mode, 0, cfg)
}

func newReplica(kind crdt.Kind, mode Mode, id clock.ReplicaID, cfg Config) (Replica, error) {
	if kind == crdt.KindBaselineLWW {
		return baselineReplica(mode, id, cfg)
	}
	if mode == ModeOp {
		newState, adapt, ok := opVariant(kind)
		if !ok {
			return nil, fmt.Errorf("repl: kind %d, mode %d: %w", kind, mode, ErrUnsupported)
		}
		return newOpReplica(id, newState, adapt), nil
	}
	switch kind {
	case crdt.KindGCounter:
		return latticeReplica(mode, id, cfg, gcounter.New, adapter.GCounterState)
	case crdt.KindPNCounter:
		return latticeReplica(mode, id, cfg, pncounter.New, adapter.PNCounterState)
	case crdt.KindLWWRegister:
		return latticeReplica(mode, id, cfg, lwwreg.New, adapter.LWWRegisterState)
	case crdt.KindORSet:
		return latticeReplica(mode, id, cfg, orset.New, adapter.ORSetState)
	case crdt.KindORMap:
		return latticeReplica(mode, id, cfg, ormap.New, adapter.ORMapState)
	case crdt.KindRGA:
		return latticeReplica(mode, id, cfg, rga.New, adapter.RGAState)
	case crdt.KindListDoc:
		return latticeReplica(mode, id, cfg, listdoc.New, adapter.ListDocState)
	}
	return nil, fmt.Errorf("repl: kind %d, mode %d: %w", kind, mode, ErrUnsupported)
}

func baselineReplica(mode Mode, id clock.ReplicaID, cfg Config) (Replica, error) {
	if mode != ModeState {
		return nil, fmt.Errorf("repl: baseline, mode %d: %w", mode, ErrUnsupported)
	}
	bottom, err := baselineBottom(cfg)
	if err != nil {
		return nil, err
	}
	return newStateReplica(id, bottom, adapter.BaselineState(cfg.ClockSkewMs)), nil
}

func baselineBottom(cfg Config) (func() *baseline.LWWDoc, error) {
	g, err := baseline.ParseGranularity(cfg.BaselineGranularity)
	if err != nil {
		return nil, fmt.Errorf("repl: %w", err)
	}
	return func() *baseline.LWWDoc { return baseline.New(g) }, nil
}

func opVariant(kind crdt.Kind) (newState func() crdt.OpCRDT, adapt adapter.OpAdapter, ok bool) {
	switch kind {
	case crdt.KindGCounter:
		return func() crdt.OpCRDT { return gcounter.NewOpCounter() }, adapter.GCounterOp, true
	case crdt.KindPNCounter:
		return func() crdt.OpCRDT { return pncounter.NewOpCounter() }, adapter.PNCounterOp, true
	case crdt.KindLWWRegister:
		return func() crdt.OpCRDT { return lwwreg.NewOpRegister() }, adapter.LWWRegisterOp, true
	case crdt.KindORSet:
		return func() crdt.OpCRDT { return orset.NewOpSet() }, adapter.ORSetOp, true
	case crdt.KindORMap:
		return func() crdt.OpCRDT { return ormap.NewOpMap() }, adapter.ORMapOp, true
	case crdt.KindRGA:
		return func() crdt.OpCRDT { return rga.NewOpList() }, adapter.RGAOp, true
	case crdt.KindListDoc:
		return func() crdt.OpCRDT { return listdoc.NewOpDoc() }, adapter.ListDocOp, true
	}
	return nil, nil, false
}

func latticeReplica[T crdt.Lattice[T]](mode Mode, id clock.ReplicaID, cfg Config, bottom func() T, adapt adapter.StateAdapter[T]) (Replica, error) {
	switch mode {
	case ModeState:
		return newStateReplica(id, bottom, adapt), nil
	case ModeDelta:
		return newDeltaReplica(id, bottom, adapt, cfg), nil
	}
	return nil, fmt.Errorf("repl: mode %d: %w", mode, ErrUnsupported)
}

type Oracle interface {
	Absorb(e Effect) error
	ValueBytes() []byte
}

func NewOracle(kind crdt.Kind, mode Mode, cfg Config) (Oracle, error) {
	if kind == crdt.KindBaselineLWW && mode == ModeState {
		bottom, err := baselineBottom(cfg)
		if err != nil {
			return nil, err
		}
		return newLatticeOracle(bottom), nil
	}
	if mode == ModeOp {
		if newState, _, ok := opVariant(kind); ok {
			return &opOracle{state: newState()}, nil
		}
	}
	if mode == ModeState || mode == ModeDelta {
		switch kind {
		case crdt.KindGCounter:
			return newLatticeOracle(gcounter.New), nil
		case crdt.KindPNCounter:
			return newLatticeOracle(pncounter.New), nil
		case crdt.KindLWWRegister:
			return newLatticeOracle(lwwreg.New), nil
		case crdt.KindORSet:
			return newLatticeOracle(orset.New), nil
		case crdt.KindORMap:
			return newLatticeOracle(ormap.New), nil
		case crdt.KindRGA:
			return newLatticeOracle(rga.New), nil
		case crdt.KindListDoc:
			return newLatticeOracle(listdoc.New), nil
		}
	}
	return nil, fmt.Errorf("repl: oracle for kind %d, mode %d: %w", kind, mode, ErrUnsupported)
}

type latticeOracle[T crdt.Lattice[T]] struct {
	state  T
	bottom func() T
}

func newLatticeOracle[T crdt.Lattice[T]](bottom func() T) *latticeOracle[T] {
	return &latticeOracle[T]{state: bottom(), bottom: bottom}
}

func (o *latticeOracle[T]) Absorb(e Effect) error {
	d := o.bottom()
	if err := d.UnmarshalBinary(e); err != nil {
		return fmt.Errorf("repl: oracle: %w", err)
	}
	o.state.Join(d)
	return nil
}

func (o *latticeOracle[T]) ValueBytes() []byte {
	return o.state.ValueBytes()
}
