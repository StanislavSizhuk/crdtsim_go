package statesync

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
)

// Replica is the protocol state of one state-based replica of lattice T: the
// lattice and the replica's Lamport clock.
//
// It deals in encoded states, not in wire messages: package repl frames the
// states as StateMsg and implements repl.Replica on top. This keeps statesync
// free of an import of repl, which imports it to build replicas.
type Replica[T crdt.Lattice[T]] struct {
	state  T
	clock  *clock.LamportClock
	bottom func() T
}

// New returns a replica at the bottom state. bottom must return a fresh
// empty state on every call; c is the replica's clock.
func New[T crdt.Lattice[T]](bottom func() T, c *clock.LamportClock) *Replica[T] {
	return &Replica[T]{state: bottom(), clock: c, bottom: bottom}
}

// State returns the live state. Local mutators apply their deltas to it in
// place.
func (r *Replica[T]) State() T {
	return r.state
}

// Snapshot encodes the full state, which every anti-entropy round sends to
// every peer.
func (r *Replica[T]) Snapshot() ([]byte, error) {
	b, err := r.state.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("statesync: encode state: %w", err)
	}
	return b, nil
}

// Merge decodes a remote full state, joins it into the local one and moves
// the clock past every timestamp it carries, so the next local timestamp is
// larger than all merged ones (tech.md §5.1). A state that fails to decode
// leaves the replica unchanged.
func (r *Replica[T]) Merge(data []byte) error {
	other := r.bottom()
	if err := other.UnmarshalBinary(data); err != nil {
		return fmt.Errorf("statesync: decode state: %w", err)
	}
	r.state.Join(other)
	if c, ok := any(r.state).(crdt.Clocked); ok {
		r.clock.Observe(c.MaxTime())
	}
	return nil
}
