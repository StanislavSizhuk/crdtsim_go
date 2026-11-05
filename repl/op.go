package repl

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl/adapter"
	"github.com/StanislavSizhuk/crdtsim/repl/causal"
	"github.com/StanislavSizhuk/crdtsim/repl/opsync"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// opReplica implements Replica for the op-based protocol: the protocol
// logic is in opsync and causal, the OpsMsg and DigestMsg framing is here.
// The relay (ID 0) has no CRDT: it stores and forwards ops (D12).
type opReplica struct {
	id    clock.ReplicaID
	ctx   adapter.Ctx
	adapt adapter.OpAdapter
	state crdt.OpCRDT // nil at the relay
	sync  *opsync.Replica
}

func newOpReplica(id clock.ReplicaID, newState func() crdt.OpCRDT, adapt adapter.OpAdapter) *opReplica {
	r := &opReplica{id: id, ctx: newCtx(id), adapt: adapt}
	if id == 0 {
		r.sync = opsync.New(0, nil)
		return r
	}
	r.state = newState()
	r.sync = opsync.New(id, r.apply)
	return r
}

// apply applies one delivered op, local or remote, and moves the clock past
// every timestamp the CRDT holds (tech.md §5.1).
func (r *opReplica) apply(op causal.Op) error {
	if err := r.state.ApplyOp(op.Body); err != nil {
		return err
	}
	if c, ok := r.state.(crdt.Clocked); ok {
		r.ctx.Clock.Observe(c.MaxTime())
	}
	return nil
}

func (r *opReplica) ID() clock.ReplicaID {
	return r.id
}

// Local turns op into an op body through the adapter, delivers it locally
// through the causal layer and returns the body. The relay refuses every
// op.
func (r *opReplica) Local(op workload.Op) (Effect, error) {
	if r.id == 0 {
		return nil, ErrRelayLocal
	}
	body, err := r.adapt(&r.ctx, r.state, op)
	if err != nil {
		return nil, err
	}
	if _, err := r.sync.Local(body); err != nil {
		return nil, fmt.Errorf("repl: %w", err)
	}
	return body, nil
}

// OnTimer pushes to every peer the ops it is not known to have, if any,
// then sends the digest it can pull the rest with (tech.md §6.3). All
// digests of a round share one read-only payload.
func (r *opReplica) OnTimer(_ int64, peers []clock.ReplicaID) []Envelope {
	sends := r.sync.Round(peers)
	if len(sends) == 0 {
		return nil
	}
	digest := encodeDigestMsg(sends[0].Digest)
	envs := make([]Envelope, 0, 2*len(sends))
	for _, s := range sends {
		if len(s.Ops) > 0 {
			envs = append(envs, Envelope{To: s.To, Payload: encodeOpsMsg(s.Ops)})
		}
		envs = append(envs, Envelope{To: s.To, Payload: digest})
	}
	return envs
}

// Receive delivers the ops of an OpsMsg, or answers a DigestMsg with the
// ops the sender lacks.
func (r *opReplica) Receive(_ int64, from clock.ReplicaID, payload []byte) ([]Envelope, error) {
	kind, ops, vv, err := decodeOpPayload(payload)
	if err == nil {
		if kind == DigestMsg {
			if ops := r.sync.Pull(from, vv); len(ops) > 0 {
				return []Envelope{{To: from, Payload: encodeOpsMsg(ops)}}, nil
			}
			return nil, nil
		}
		err = r.sync.Receive(ops)
	}
	if err != nil {
		return nil, fmt.Errorf("repl: replica %d from %d: %w", r.id, from, err)
	}
	return nil, nil
}

// ValueBytes is nil at the relay, which holds no value.
func (r *opReplica) ValueBytes() []byte {
	if r.state == nil {
		return nil
	}
	return r.state.ValueBytes()
}

// Stats adds the op log, the waiting ops and the version vectors to the
// sizes of the CRDT; the relay has only the former.
func (r *opReplica) Stats() ReplicaStats {
	st := ReplicaStats{BufferBytes: r.sync.BufferBytes(), ClockBytes: r.sync.ClockBytes()}
	if r.state != nil {
		st.Stats = r.state.Stats()
	}
	return st
}

// opOracle applies every op body in generation order to one op variant.
type opOracle struct {
	state crdt.OpCRDT
}

func (o *opOracle) Absorb(e Effect) error {
	if err := o.state.ApplyOp(e); err != nil {
		return fmt.Errorf("repl: oracle: %w", err)
	}
	return nil
}

func (o *opOracle) ValueBytes() []byte {
	return o.state.ValueBytes()
}
