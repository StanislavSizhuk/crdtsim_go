package repl

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/repl/adapter"
	"github.com/StanislavSizhuk/crdtsim_go/repl/causal"
	"github.com/StanislavSizhuk/crdtsim_go/repl/opsync"
	"github.com/StanislavSizhuk/crdtsim_go/workload"
)

type opReplica struct {
	id    clock.ReplicaID
	ctx   adapter.Ctx
	adapt adapter.OpAdapter
	state crdt.OpCRDT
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

func (r *opReplica) ValueBytes() []byte {
	if r.state == nil {
		return nil
	}
	return r.state.ValueBytes()
}

func (r *opReplica) Stats() ReplicaStats {
	st := ReplicaStats{BufferBytes: r.sync.BufferBytes(), ClockBytes: r.sync.ClockBytes()}
	if r.state != nil {
		st.Stats = r.state.Stats()
	}
	return st
}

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
