package sim

import (
	"fmt"
	"math/rand/v2"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/repl"
)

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

func (s *run) count(now int64, kind string, size, from, to int) {
	s.traffic.Add(kind, size)
	if now >= s.heal {
		s.healMsgs++
	}
	if s.catchup && now >= s.back && (s.longDevice[from] || s.longDevice[to]) {
		s.catchupBytes += int64(size)
	}
}

func (s *run) deliver(now int64, from clock.ReplicaID, to int, payload []byte) {
	latency := s.cfg.LatencyBase + int64(s.network.ExpFloat64()*float64(s.cfg.LatencyJitter))
	s.queue.push(event{at: now + latency, kind: evDeliver, node: to, from: from, payload: payload})
}

// chance draws nothing for p = 0 or 1, so a fault-free network uses the
// stream only for peers and latency.
func chance(rng *rand.Rand, p float64) bool {
	switch {
	case p <= 0:
		return false
	case p >= 1:
		return true
	}
	return rng.Float64() < p
}
