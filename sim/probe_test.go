package sim_test

import (
	"encoding/binary"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/repl"
	"github.com/StanislavSizhuk/crdtsim_go/workload"
)

type ledger struct {
	stop    int64
	ops     []opCall
	rounds  map[clock.ReplicaID][]int64
	sent    []message
	arrived [][]int64
}

type opCall struct {
	ID      uint64
	Replica clock.ReplicaID
}

type message struct {
	From, To clock.ReplicaID
	At       int64
}

type probe struct {
	id    clock.ReplicaID
	log   *ledger
	value []byte
	stats repl.ReplicaStats
}

func newProbes(n int, stop int64) ([]repl.Replica, *ledger) {
	l := &ledger{stop: stop, rounds: map[clock.ReplicaID][]int64{}}
	ps := make([]repl.Replica, n)
	for i := range ps {
		ps[i] = &probe{id: clock.ReplicaID(i + 1), log: l}
	}
	return ps, l
}

func newRelayProbe(log *ledger) repl.Replica {
	return &probe{id: 0, log: log}
}

func (p *probe) ID() clock.ReplicaID { return p.id }

func (p *probe) Local(op workload.Op) (repl.Effect, error) {
	p.log.ops = append(p.log.ops, opCall{ID: op.ID, Replica: p.id})
	return repl.Effect{}, nil
}

func (p *probe) OnTimer(now int64, peers []clock.ReplicaID) []repl.Envelope {
	p.log.rounds[p.id] = append(p.log.rounds[p.id], now)
	if now >= p.log.stop {
		return nil
	}
	envs := make([]repl.Envelope, len(peers))
	for i, to := range peers {
		n := uint64(len(p.log.sent))
		p.log.sent = append(p.log.sent, message{From: p.id, To: to, At: now})
		p.log.arrived = append(p.log.arrived, nil)
		envs[i] = repl.Envelope{To: to, Payload: binary.BigEndian.AppendUint64([]byte{byte(repl.StateMsg)}, n)}
	}
	return envs
}

func (p *probe) Receive(now int64, from clock.ReplicaID, payload []byte) ([]repl.Envelope, error) {
	if len(payload) != 9 {
		return nil, fmt.Errorf("probe %d: payload of %d bytes", p.id, len(payload))
	}
	n := binary.BigEndian.Uint64(payload[1:])
	if n >= uint64(len(p.log.sent)) {
		return nil, fmt.Errorf("probe %d: unknown message %d", p.id, n)
	}
	if m := p.log.sent[n]; m.To != p.id || m.From != from || now < m.At {
		return nil, fmt.Errorf("probe %d: message %d %+v arrived at %d from %d", p.id, n, m, now, from)
	}
	p.log.arrived[n] = append(p.log.arrived[n], now)
	return nil, nil
}

func (p *probe) ValueBytes() []byte { return p.value }

func (p *probe) Stats() repl.ReplicaStats { return p.stats }

type neverOracle struct{}

func (neverOracle) Absorb(repl.Effect) error { return nil }

func (neverOracle) ValueBytes() []byte { return []byte("never") }

type nilOracle struct{}

func (nilOracle) Absorb(repl.Effect) error { return nil }

func (nilOracle) ValueBytes() []byte { return nil }
