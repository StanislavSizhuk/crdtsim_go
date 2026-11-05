package repl

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl/adapter"
	"github.com/StanislavSizhuk/crdtsim/repl/deltasync"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// deltaReplica implements Replica for the delta-state protocol: the protocol
// logic is in deltasync, the DeltaMsg and AckMsg framing is here.
type deltaReplica[T crdt.Lattice[T]] struct {
	id    clock.ReplicaID
	ctx   adapter.Ctx
	adapt adapter.StateAdapter[T]
	sync  *deltasync.Replica[T]
}

func newDeltaReplica[T crdt.Lattice[T]](id clock.ReplicaID, bottom func() T, adapt adapter.StateAdapter[T], cfg Config) *deltaReplica[T] {
	ctx := newCtx(id)
	return &deltaReplica[T]{id: id, ctx: ctx, adapt: adapt, sync: deltasync.New(id, bottom, ctx.Clock, cfg.DeltaBufferMaxBytes)}
}

func (r *deltaReplica[T]) ID() clock.ReplicaID {
	return r.id
}

// Local applies op through the adapter, buffers its delta and returns the
// encoded delta. The relay (ID 0) refuses every op and keeps its state.
func (r *deltaReplica[T]) Local(op workload.Op) (Effect, error) {
	if r.id == 0 {
		return nil, ErrRelayLocal
	}
	delta, err := r.adapt(&r.ctx, r.sync.State(), op)
	if err != nil {
		return nil, err
	}
	b, err := r.sync.Record(delta)
	if err != nil {
		return nil, fmt.Errorf("repl: %w", err)
	}
	return b, nil
}

// OnTimer sends each peer the deltas it has not acknowledged, or the full
// state, or nothing (tech.md §6.3).
func (r *deltaReplica[T]) OnTimer(_ int64, peers []clock.ReplicaID) []Envelope {
	sends, err := r.sync.Round(peers)
	if err != nil {
		// Encoding states built by the library's own mutators and joins
		// cannot fail.
		panic(err)
	}
	envs := make([]Envelope, len(sends))
	for i, s := range sends {
		envs[i] = Envelope{To: s.To, Payload: encodeDeltaMsg(s.Msg)}
	}
	return envs
}

// Receive joins a DeltaMsg and acknowledges it, or records an AckMsg.
func (r *deltaReplica[T]) Receive(_ int64, from clock.ReplicaID, payload []byte) ([]Envelope, error) {
	kind, m, err := decodeDeltaPayload(payload)
	if err == nil {
		if kind == AckMsg {
			err = r.sync.Ack(from, m.Seq)
		} else {
			var ack uint64
			if ack, err = r.sync.Merge(from, m); err == nil {
				return []Envelope{{To: from, Payload: encodeAckMsg(ack)}}, nil
			}
		}
	}
	if err != nil {
		return nil, fmt.Errorf("repl: replica %d from %d: %w", r.id, from, err)
	}
	return nil, nil
}

func (r *deltaReplica[T]) ValueBytes() []byte {
	return r.sync.State().ValueBytes()
}

// Stats adds the delta buffer and the ack table to the state sizes.
func (r *deltaReplica[T]) Stats() ReplicaStats {
	return ReplicaStats{
		Stats:       r.sync.State().Stats(),
		BufferBytes: r.sync.BufferBytes(),
		ClockBytes:  r.sync.ClockBytes(),
	}
}
