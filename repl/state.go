package repl

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl/adapter"
	"github.com/StanislavSizhuk/crdtsim/repl/statesync"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// stateReplica implements Replica for the state-based protocol: the protocol
// logic is in statesync, the StateMsg framing is here.
type stateReplica[T crdt.Lattice[T]] struct {
	id    clock.ReplicaID
	ctx   adapter.Ctx
	adapt adapter.StateAdapter[T]
	sync  *statesync.Replica[T]
}

func newStateReplica[T crdt.Lattice[T]](id clock.ReplicaID, bottom func() T, adapt adapter.StateAdapter[T]) *stateReplica[T] {
	ctx := newCtx(id)
	return &stateReplica[T]{id: id, ctx: ctx, adapt: adapt, sync: statesync.New(bottom, ctx.Clock)}
}

// newCtx returns the adapter context of replica id: a fresh Lamport clock
// and dots numbered from 1.
func newCtx(id clock.ReplicaID) adapter.Ctx {
	var dots uint64
	return adapter.Ctx{
		Replica: id,
		Clock:   clock.NewLamportClock(id),
		NextDot: func() clock.Dot {
			dots++
			return clock.Dot{Replica: id, Counter: dots}
		},
	}
}

func (r *stateReplica[T]) ID() clock.ReplicaID {
	return r.id
}

// Local applies op through the adapter and returns the encoded delta. The
// relay (ID 0) refuses every op and keeps its state.
func (r *stateReplica[T]) Local(op workload.Op) (Effect, error) {
	if r.id == 0 {
		return nil, ErrRelayLocal
	}
	delta, err := r.adapt(&r.ctx, r.sync.State(), op)
	if err != nil {
		return nil, err
	}
	b, err := delta.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("repl: encode delta: %w", err)
	}
	return b, nil
}

// OnTimer sends the full state to every peer. All envelopes share one
// read-only payload.
func (r *stateReplica[T]) OnTimer(_ int64, peers []clock.ReplicaID) []Envelope {
	if len(peers) == 0 {
		return nil
	}
	state, err := r.sync.Snapshot()
	if err != nil {
		// Encoding a state built by the library's own mutators cannot fail.
		panic(err)
	}
	payload := encodeStateMsg(state)
	envs := make([]Envelope, len(peers))
	for i, p := range peers {
		envs[i] = Envelope{To: p, Payload: payload}
	}
	return envs
}

// Receive joins the state carried by a StateMsg. The protocol has no replies.
func (r *stateReplica[T]) Receive(_ int64, from clock.ReplicaID, payload []byte) ([]Envelope, error) {
	state, err := decodeStateMsg(payload)
	if err == nil {
		err = r.sync.Merge(state)
	}
	if err != nil {
		return nil, fmt.Errorf("repl: replica %d from %d: %w", r.id, from, err)
	}
	return nil, nil
}

func (r *stateReplica[T]) ValueBytes() []byte {
	return r.sync.State().ValueBytes()
}

// Stats has no buffer or clock part: the state protocol keeps neither.
func (r *stateReplica[T]) Stats() ReplicaStats {
	return ReplicaStats{Stats: r.sync.State().Stats()}
}
