package sim

import (
	"errors"
	"fmt"
	"math"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
)

// validateFaults checks the offline and partition parameters that do not
// depend on the devices.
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

// scheduleFaults sets up the offline model of tech.md §8.3. It chooses the
// long-offline devices and then draws the first flap of every device, both
// from the offline stream and in this order, so the offline schedule depends
// only on the seed and these parameters. Nothing starts at or after t_heal:
// the heal phase has every device online and no partition.
func (s *run) scheduleFaults() error {
	s.flapOff = make([]bool, len(s.nodes))
	s.longOff = make([]bool, len(s.nodes))
	s.longDevice = make([]bool, len(s.nodes))

	// A partial Fisher-Yates shuffle of the device indices picks k of them;
	// the relay is always online.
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
		// The heal phase brings the devices back early (tech.md §10, M3).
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
		// Partitions do not overlap, so the end of one is pushed before a
		// start at the same time and pops first.
		if p.From < s.heal {
			s.queue.push(event{at: p.From, kind: evPartition, part: j})
			s.queue.push(event{at: p.To, kind: evPartition, part: -1})
		}
	}
	return nil
}

// partitionGroups returns the group of every node during p: k+1 for the
// nodes of p.Groups[k] and 0 for the implicit group of unlisted nodes, the
// relay included unless listed. ID 0 stands for the relay and has no effect
// in a run without one.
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

// scheduleFlap draws the length of device i's flap period that starts at
// now and schedules its end, unless the end falls into the heal phase.
func (s *run) scheduleFlap(i int, now, mean int64) {
	at := now + int64(s.offline.ExpFloat64()*float64(mean))
	if at < s.heal {
		s.queue.push(event{at: at, kind: evConn, node: i, conn: flapToggle})
	}
}

// connect applies one connection change of a device.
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

// online reports whether node i is online at now: always in the heal phase,
// otherwise unless it is in a flap-offline or its long-offline period. The
// relay has neither, so it is always online.
func (s *run) online(i int, now int64) bool {
	return now >= s.heal || !(s.flapOff[i] || s.longOff[i])
}

// apart reports whether nodes a and b are in different groups of the active
// partition. The heal phase has no partition.
func (s *run) apart(a, b int, now int64) bool {
	return s.group != nil && now < s.heal && s.group[a] != s.group[b]
}
