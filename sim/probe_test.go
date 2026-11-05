package sim_test

import (
	"encoding/binary"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// ledger is shared by the probes of one run and records every call the
// simulator makes into them.
type ledger struct {
	stop    int64                       // probes send nothing from this time on
	ops     []opCall                    // Local calls, in call order
	rounds  map[clock.ReplicaID][]int64 // OnTimer times per probe
	sent    []message                   // indexed by message number
	arrived [][]int64                   // arrival times per message number
}

// opCall is one Local call: the op and the probe it ran on.
type opCall struct {
	ID      uint64
	Replica clock.ReplicaID
}

// message is one envelope a probe returned from OnTimer.
type message struct {
	From, To clock.ReplicaID
	At       int64
}

// probe is a test replica. Before ledger.stop, each round sends one numbered
// message to every peer; Receive checks that a message reaches the receiver
// it was addressed to, from its sender, and logs the arrival.
type probe struct {
	id    clock.ReplicaID
	log   *ledger
	value []byte            // ValueBytes
	stats repl.ReplicaStats // Stats
}

// newProbes returns n probes with IDs 1..n that share one ledger.
func newProbes(n int, stop int64) ([]repl.Replica, *ledger) {
	l := &ledger{stop: stop, rounds: map[clock.ReplicaID][]int64{}}
	ps := make([]repl.Replica, n)
	for i := range ps {
		ps[i] = &probe{id: clock.ReplicaID(i + 1), log: l}
	}
	return ps, l
}

// newRelayProbe returns a probe with ID 0, the relay of a star run, that
// shares log.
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

// neverOracle accepts every effect and matches no probe, so a run of probes
// always lasts until its deadline.
type neverOracle struct{}

func (neverOracle) Absorb(repl.Effect) error { return nil }

func (neverOracle) ValueBytes() []byte { return []byte("never") }

// nilOracle accepts every effect and matches every probe with no value, so
// a run of such probes converges at its first check.
type nilOracle struct{}

func (nilOracle) Absorb(repl.Effect) error { return nil }

func (nilOracle) ValueBytes() []byte { return nil }
