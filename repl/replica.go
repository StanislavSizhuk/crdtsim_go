package repl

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
	"github.com/StanislavSizhuk/crdtsim/repl/adapter"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// Mode is the synchronization method of a replica.
type Mode uint8

// The three synchronization methods (tech.md §6.3).
const (
	ModeState Mode = iota + 1
	ModeDelta
	ModeOp
)

// Envelope is one message to one peer.
type Envelope struct {
	To      clock.ReplicaID
	Payload []byte // encoded Message (6.2); read-only once sent
}

// Effect is the encoded delta (state/delta) or op body (op) of one local op.
// The simulator forwards every Effect to the oracle (6.5).
type Effect []byte

// Replica is the only type the simulator knows about.
type Replica interface {
	ID() clock.ReplicaID
	// Local applies a workload op issued on this replica.
	// Returns ErrNoop if the op is not applicable to the local view.
	Local(op workload.Op) (Effect, error)
	// OnTimer runs one anti-entropy round towards peers chosen by the topology.
	OnTimer(now int64, peers []clock.ReplicaID) []Envelope
	// Receive handles one payload and returns replies.
	Receive(now int64, from clock.ReplicaID, payload []byte) ([]Envelope, error)
	ValueBytes() []byte
	Stats() ReplicaStats
}

// ReplicaStats are the sizes of a replica: its CRDT state plus the protocol
// metadata around it.
type ReplicaStats struct {
	crdt.Stats
	BufferBytes int // delta buffer (delta) or op log + pending (op)
	ClockBytes  int // version vectors, ack tables
}

// Config holds the per-replica parameters of the protocols and the baseline.
type Config struct {
	DeltaBufferMaxBytes int    // 0 = unlimited
	ClockSkewMs         int64  // baseline only: physical clock offset of this replica
	BaselineGranularity string // baseline only: "document" | "record"
}

// ErrUnsupported is returned for a kind and mode combination that has no
// implementation.
var ErrUnsupported = errors.New("unsupported crdt kind and mode combination")

// ErrNoop is returned by Replica.Local for an op that does not apply to the
// local view. The simulator counts such ops as skipped.
var ErrNoop = adapter.ErrNoop

// ErrRelayLocal is returned by the relay's Local: the relay only stores and
// forwards changes and issues no ops of its own (D12).
var ErrRelayLocal = errors.New("the relay issues no local ops")

// New returns a device replica with the given ID, which must not be 0, the
// relay's ID.
func New(kind crdt.Kind, mode Mode, id clock.ReplicaID, cfg Config) (Replica, error) {
	if id == 0 {
		return nil, errors.New("repl: replica ID 0 is reserved for the relay")
	}
	return newReplica(kind, mode, id, cfg)
}

// NewRelay returns the relay of a star topology, the replica with ID 0. In
// state and delta modes it is a replica without local ops (D12): it joins
// what devices send and passes it on. In op mode it has no CRDT at all: it
// stores the ops devices send and forwards them. It supports the kinds and
// modes New does.
func NewRelay(kind crdt.Kind, mode Mode, cfg Config) (Replica, error) {
	return newReplica(kind, mode, 0, cfg)
}

// newReplica builds the replica of a kind and mode; ID 0 makes it the relay.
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

// baselineReplica builds a replica of the naive LWW baseline (tech.md §9).
// It runs only on the state protocol, with the granularity and the clock
// skew of cfg.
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

// opVariant returns the constructor of the op-based variant of kind and
// its op adapter.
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

// latticeReplica builds the state or delta replica of lattice T. One
// lattice and one adapter serve both modes (D1).
func latticeReplica[T crdt.Lattice[T]](mode Mode, id clock.ReplicaID, cfg Config, bottom func() T, adapt adapter.StateAdapter[T]) (Replica, error) {
	switch mode {
	case ModeState:
		return newStateReplica(id, bottom, adapt), nil
	case ModeDelta:
		return newDeltaReplica(id, bottom, adapt, cfg), nil
	}
	return nil, fmt.Errorf("repl: mode %d: %w", mode, ErrUnsupported)
}

// Oracle is the reference state that every device must converge to (D13).
type Oracle interface {
	Absorb(e Effect) error // every local Effect, in global generation order
	ValueBytes() []byte
}

// NewOracle returns the oracle for replicas of the given kind and mode,
// built with cfg. In state and delta modes it joins every delta; in op mode
// it applies every op body to a fresh op variant. Only the baseline reads
// cfg: its granularity sets the bottom state.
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

// latticeOracle joins every delta into one state. Join is ACI, so the result
// is what a replica that received every delta must hold.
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
