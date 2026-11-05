package crdt

import (
	"encoding"
	"errors"
)

// Kind identifies a CRDT type. It is the first byte of every encoded state.
type Kind uint8

// The CRDT kinds of the library, plus the baseline that implements Lattice
// outside of it.
const (
	KindGCounter Kind = iota + 1
	KindPNCounter
	KindLWWRegister
	KindORSet
	KindORMap
	KindRGA
	KindListDoc
	KindBaselineLWW // implemented by baseline, not by the CRDT library
)

// Lattice is a state-based CRDT. Deltas have the same type (D1), so the state
// and delta modes share one Join.
type Lattice[T any] interface {
	// Join merges other into the receiver in place.
	// Must be commutative, associative and idempotent.
	Join(other T)
	// Leq reports receiver ⊑ other in the lattice order.
	Leq(other T) bool
	// Clone returns a deep copy.
	Clone() T
	encoding.BinaryMarshaler
	encoding.BinaryUnmarshaler
	Viewer
	Measurable
}

// OpCRDT is an op-based CRDT. The causal layer guarantees exactly-once
// delivery in causal order. Concurrent ops must commute.
type OpCRDT interface {
	// ApplyOp applies one encoded op body, local or remote alike.
	ApplyOp(body []byte) error
	encoding.BinaryMarshaler // local state, used for metrics only
	Viewer
	Measurable
}

// Viewer exposes the user-visible value in canonical form, so convergence is
// checked by comparing bytes.
type Viewer interface {
	ValueBytes() []byte
}

// Differ is implemented by lattices that can strip from a delta what a state
// already holds. The delta protocol buffers only the new part of a received
// delta, so it does not forward again what its peers sent before (RR of
// Almeida et al. 2018). The library's lattices implement it.
type Differ[T any] interface {
	// Diff returns the part of the receiver that x lacks: the smallest δ ⊑
	// receiver with x ⊔ δ = x ⊔ receiver, bottom if receiver ⊑ x. It
	// changes neither the receiver nor x and shares nothing with them.
	Diff(x T) T
}

// Clocked is implemented by types that carry Lamport timestamps.
// The replica calls clock.Observe(MaxTime()) after every Join/ApplyOp.
type Clocked interface {
	MaxTime() uint64
}

// Measurable reports the sizes that the metrics are computed from.
type Measurable interface {
	Stats() Stats
}

// Stats are the sizes of one state. Everything except PayloadBytes is
// metadata overhead (metric M1).
type Stats struct {
	Live         int // user-visible elements
	Tombstones   int // retained entries of removed elements
	StateBytes   int // len(MarshalBinary())
	PayloadBytes int // encoded bytes of user values only
	// TombstoneBytes is StateBytes minus the length of the encoding of the
	// same state with every removed element and its tombstone entry
	// dropped: what a tombstone garbage collection would free (metric M4).
	// It is 0 exactly when Tombstones is.
	TombstoneBytes int
}

// ErrNoop is returned by a mutator that does not apply to the local view,
// such as a remove of an element without live tags. It is not a failure: the
// simulator counts the op as skipped. It lives here because type packages
// cannot import repl/adapter, which re-exports it.
var ErrNoop = errors.New("op not applicable to local view")
