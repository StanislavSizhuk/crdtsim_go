package statesync

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
)

type Replica[T crdt.Lattice[T]] struct {
	state  T
	clock  *clock.LamportClock
	bottom func() T
}

func New[T crdt.Lattice[T]](bottom func() T, c *clock.LamportClock) *Replica[T] {
	return &Replica[T]{state: bottom(), clock: c, bottom: bottom}
}

func (r *Replica[T]) State() T {
	return r.state
}

func (r *Replica[T]) Snapshot() ([]byte, error) {
	b, err := r.state.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("statesync: encode state: %w", err)
	}
	return b, nil
}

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
