package sim

import (
	"errors"
	"fmt"
	"math"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
)

func (c Config) validateFaults() error {
	switch {
	case c.FlapOnlineMean < 0, c.FlapOfflineMean < 0:
		return errors.New("sim: flap means must not be negative")
	case c.FlapOfflineMean > 0 && c.FlapOnlineMean == 0:
		return errors.New("sim: flaps need a positive online mean")
	case !(c.LongOfflineFraction >= 0 && c.LongOfflineFraction <= 1):
		return errors.New("sim: long offline fraction must be in [0, 1]")
	case c.LongOfflineStart < 0, c.LongOfflineDuration < 0:
		return errors.New("sim: long offline start and duration must not be negative")
	}
	for i, p := range c.Partitions {
		if p.From < 0 || p.From >= p.To {
			return fmt.Errorf("sim: partition %d: interval [%d, %d) is empty or negative", i, p.From, p.To)
		}
		if i > 0 && p.From < c.Partitions[i-1].To {
			return fmt.Errorf("sim: partition %d starts before partition %d ends", i, i-1)
		}
	}
	return nil
}

func (s *run) scheduleFaults() error {
	s.flapOff = make([]bool, len(s.nodes))
	s.longOff = make([]bool, len(s.nodes))
	s.longDevice = make([]bool, len(s.nodes))

	var chosen []int
	for i := range s.nodes {
		if i != s.relay {
			chosen = append(chosen, i)
		}
	}
	n := len(chosen)
	k := int(math.Round(s.cfg.LongOfflineFraction * float64(n)))
	for i := range k {
		j := i + s.offline.IntN(n-i)
		chosen[i], chosen[j] = chosen[j], chosen[i]
	}
	start := s.cfg.LongOfflineStart
	if s.cfg.LongOfflineDuration > 0 && start < s.heal {
		for _, i := range chosen[:k] {
			s.queue.push(event{at: start, kind: evConn, node: i, conn: longStart})
			s.queue.push(event{at: start + s.cfg.LongOfflineDuration, kind: evConn, node: i, conn: longEnd})
			s.longDevice[i] = true
		}
		// the heal phase brings the devices back early
		s.catchup = k > 0
		s.back = min(start+s.cfg.LongOfflineDuration, s.heal)
	}

	if s.cfg.FlapOfflineMean > 0 {
		for i := range s.nodes {
			if i != s.relay {
				s.scheduleFlap(i, 0, s.cfg.FlapOnlineMean)
			}
		}
	}

	s.groups = make([][]int, len(s.cfg.Partitions))
	for j, p := range s.cfg.Partitions {
		g, err := s.partitionGroups(p)
		if err != nil {
			return fmt.Errorf("sim: partition %d: %w", j, err)
		}
		s.groups[j] = g
		// partitions do not overlap, so the end of one is pushed before a start at
		// the same time and pops first
		if p.From < s.heal {
			s.queue.push(event{at: p.From, kind: evPartition, part: j})
			s.queue.push(event{at: p.To, kind: evPartition, part: -1})
		}
	}
	return nil
}

func (s *run) partitionGroups(p Partition) ([]int, error) {
	g := make([]int, len(s.nodes))
	seen := map[clock.ReplicaID]bool{}
	for k, ids := range p.Groups {
		for _, id := range ids {
			if seen[id] {
				return nil, fmt.Errorf("replica %d is listed twice", id)
			}
			seen[id] = true
			if i, ok := s.index[id]; ok {
				g[i] = k + 1
			} else if id != 0 {
				return nil, fmt.Errorf("unknown replica %d", id)
			}
		}
	}
	return g, nil
}

func (s *run) scheduleFlap(i int, now, mean int64) {
	at := now + int64(s.offline.ExpFloat64()*float64(mean))
	if at < s.heal {
		s.queue.push(event{at: at, kind: evConn, node: i, conn: flapToggle})
	}
}

func (s *run) connect(ev event) {
	switch ev.conn {
	case flapToggle:
		off := !s.flapOff[ev.node]
		s.flapOff[ev.node] = off
		mean := s.cfg.FlapOnlineMean
		if off {
			mean = s.cfg.FlapOfflineMean
		}
		s.scheduleFlap(ev.node, ev.at, mean)
	case longStart:
		s.longOff[ev.node] = true
	case longEnd:
		s.longOff[ev.node] = false
	}
}

func (s *run) online(i int, now int64) bool {
	return now >= s.heal || !(s.flapOff[i] || s.longOff[i])
}

func (s *run) apart(a, b int, now int64) bool {
	return s.group != nil && now < s.heal && s.group[a] != s.group[b]
}
