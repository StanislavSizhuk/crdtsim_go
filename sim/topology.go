package sim

import (
	"errors"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
)

// checkTopology requires at least one device, the relay in a star run and
// no relay in a gossip run (tech.md §8.1).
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

// devices returns the number of nodes that are devices, not the relay.
func (s *run) devices() int {
	if s.relay >= 0 {
		return len(s.nodes) - 1
	}
	return len(s.nodes)
}

// peers returns the peers of node's anti-entropy round at now
// (tech.md §8.4). In a star run a device talks to the relay alone, and the
// relay to every device that is online, in nodes order. In a gossip run a
// device picks Fanout distinct devices that are online and in its partition
// group, by a partial Fisher-Yates shuffle of the candidates in nodes order,
// or all candidates if there are fewer.
func (s *run) peers(node int, now int64) []clock.ReplicaID {
	if s.cfg.Topology == Star {
		if node != s.relay {
			return []clock.ReplicaID{0}
		}
		// The relay reaches every online device; a partition loses the
		// message on the way (§8.2) rather than hiding the device.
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
