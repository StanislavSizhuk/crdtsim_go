package repl

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/repl/adapter"
	"github.com/StanislavSizhuk/crdtsim_go/repl/deltasync"
	"github.com/StanislavSizhuk/crdtsim_go/workload"
)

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

func (r *deltaReplica[T]) OnTimer(_ int64, peers []clock.ReplicaID) []Envelope {
	sends, err := r.sync.Round(peers)
	if err != nil {
		// encoding states built by the library's own mutators and joins cannot fail
		panic(err)
	}
	envs := make([]Envelope, len(sends))
	for i, s := range sends {
		envs[i] = Envelope{To: s.To, Payload: encodeDeltaMsg(s.Msg)}
	}
	return envs
}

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

func (r *deltaReplica[T]) Stats() ReplicaStats {
	return ReplicaStats{
		Stats:       r.sync.State().Stats(),
		BufferBytes: r.sync.BufferBytes(),
		ClockBytes:  r.sync.ClockBytes(),
	}
}
