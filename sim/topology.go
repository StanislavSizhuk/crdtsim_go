package sim

import (
	"errors"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
)

func (s *run) checkTopology() error {
	switch {
	case s.devices() == 0:
		return errors.New("sim: no devices")
	case s.cfg.Topology == Star && s.relay < 0:
		return errors.New("sim: a star run needs the relay, the replica with ID 0")
	case s.cfg.Topology == Gossip && s.relay >= 0:
		return errors.New("sim: a gossip run has no relay, but replica 0 is given")
	}
	return nil
}

func (s *run) devices() int {
	if s.relay >= 0 {
		return len(s.nodes) - 1
	}
	return len(s.nodes)
}

func (s *run) peers(node int, now int64) []clock.ReplicaID {
	if s.cfg.Topology == Star {
		if node != s.relay {
			return []clock.ReplicaID{0}
		}
		var ps []clock.ReplicaID
		for i, d := range s.nodes {
			if i != s.relay && s.online(i, now) {
				ps = append(ps, d.ID())
			}
		}
		return ps
	}
	var cand []clock.ReplicaID
	for i, d := range s.nodes {
		if i != node && s.online(i, now) && !s.apart(node, i, now) {
			cand = append(cand, d.ID())
		}
	}
	k := min(s.cfg.Fanout, len(cand))
	for i := range k {
		j := i + s.network.IntN(len(cand)-i)
		cand[i], cand[j] = cand[j], cand[i]
	}
	return cand[:k]
}
