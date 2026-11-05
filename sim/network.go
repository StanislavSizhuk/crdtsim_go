package sim

import (
	"fmt"
	"math/rand/v2"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl"
)

// send passes every envelope of one device through the network model of
// tech.md §8.2, in its step order:
//
//   - the message is created and counts toward traffic, even if it is lost
//     later;
//   - it is lost with probability Loss;
//   - it is delivered after LatencyBase + Exp(LatencyJitter), so messages
//     reorder naturally;
//   - with probability Dup a second copy, also counted as traffic, is
//     delivered after its own independent latency.
//
// The steps for offline devices and partitions (§8.3) are not modeled yet:
// every device is online and in one partition group.
func (s *run) send(now int64, from clock.ReplicaID, envs []repl.Envelope) error {
	for _, env := range envs {
		to, ok := s.index[env.To]
		if !ok {
			return fmt.Errorf("sim: replica %d sent to unknown replica %d", from, env.To)
		}
		if len(env.Payload) == 0 {
			return fmt.Errorf("sim: replica %d sent an empty payload", from)
		}
		kind := repl.MsgKind(env.Payload[0]).String()
		s.traffic.Add(kind, len(env.Payload))
		if chance(s.network, s.cfg.Loss) {
			continue
		}
		s.deliver(now, from, to, env.Payload)
		if chance(s.network, s.cfg.Dup) {
			s.traffic.Add(kind, len(env.Payload))
			s.deliver(now, from, to, env.Payload)
		}
	}
	return nil
}

// deliver schedules one copy of a payload at device index to. The copies of
// a duplicated message share the payload: it is read-only once sent.
func (s *run) deliver(now int64, from clock.ReplicaID, to int, payload []byte) {
	latency := s.cfg.LatencyBase + int64(s.network.ExpFloat64()*float64(s.cfg.LatencyJitter))
	s.queue.push(event{at: now + latency, kind: evDeliver, node: to, from: from, payload: payload})
}

// chance reports whether an event of probability p happens. A certain
// outcome (p = 0 or p = 1) draws nothing, so on a fault-free network the
// network stream serves only peer choice and latency, as listed in
// tech.md §8.1.
func chance(rng *rand.Rand, p float64) bool {
	switch {
	case p <= 0:
		return false
	case p >= 1:
		return true
	}
	return rng.Float64() < p
}
