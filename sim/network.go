package sim

import (
	"fmt"
	"math/rand/v2"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl"
)

// send passes every envelope of device node through the network model of
// tech.md §8.2, in its step order:
//
//  1. an offline sender creates no message: an offline device runs no round
//     and loses the messages that reach it, so it never gets here;
//  2. the message is created and counts toward traffic, even if it is lost
//     later, and it is lost if the receiver is in another partition group;
//  3. it is lost with probability Loss;
//  4. it is delivered after LatencyBase + Exp(LatencyJitter), so messages
//     reorder naturally;
//  5. with probability Dup a second copy, also counted as traffic, is
//     delivered after its own independent latency.
//
// Step 6, an offline receiver, is checked when the message arrives. With
// HealClean the heal phase skips steps 3 and 5.
func (s *run) send(now int64, node int, envs []repl.Envelope) error {
	from := s.nodes[node].ID()
	loss, dup := s.cfg.Loss, s.cfg.Dup
	if s.cfg.HealClean && now >= s.heal {
		loss, dup = 0, 0
	}
	for _, env := range envs {
		to, ok := s.index[env.To]
		if !ok {
			return fmt.Errorf("sim: replica %d sent to unknown replica %d", from, env.To)
		}
		if len(env.Payload) == 0 {
			return fmt.Errorf("sim: replica %d sent an empty payload", from)
		}
		kind := repl.MsgKind(env.Payload[0]).String()
		s.count(now, kind, len(env.Payload), node, to)
		if s.apart(node, to, now) || chance(s.network, loss) {
			continue
		}
		s.deliver(now, from, to, env.Payload)
		if chance(s.network, dup) {
			s.count(now, kind, len(env.Payload), node, to)
			s.deliver(now, from, to, env.Payload)
		}
	}
	return nil
}

// count records one created message from node to node to: M2 traffic,
// from t_heal on M5 heal_msgs, and from t_back on the M3 catch-up bytes of
// a message to or from a long-offline device.
func (s *run) count(now int64, kind string, size, from, to int) {
	s.traffic.Add(kind, size)
	if now >= s.heal {
		s.healMsgs++
	}
	if s.catchup && now >= s.back && (s.longDevice[from] || s.longDevice[to]) {
		s.catchupBytes += int64(size)
	}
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
