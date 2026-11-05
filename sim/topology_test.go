package sim_test

import (
	"maps"
	"slices"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/sim"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// roundKey identifies one anti-entropy round: its node and time.
type roundKey struct {
	from clock.ReplicaID
	at   int64
}

// roundPeers returns the receivers of every round that sent something.
func (l *ledger) roundPeers() map[roundKey][]clock.ReplicaID {
	peers := map[roundKey][]clock.ReplicaID{}
	for _, m := range l.sent {
		k := roundKey{m.From, m.At}
		peers[k] = append(peers[k], m.To)
	}
	return peers
}

// offlineWindow is the long-offline setup of the topology tests: one device
// of six is offline in [20 s, 80 s), and t_heal is 100 s.
func offlineWindow(c sim.Config) sim.Config {
	c.LongOfflineFraction, c.LongOfflineStart, c.LongOfflineDuration = 1.0/6, 20_000, 60_000
	c.HealMax = 20_000
	return c
}

const topoDevices, topoHeal = 6, 100_000

// In star, devices talk only to the relay, and the relay to the devices
// that are online at that moment (tech.md §8.4).
func TestStarTalksOnlyToRelay(t *testing.T) {
	cfg := offlineWindow(probeCfg)
	cfg.Topology = sim.Star
	log := faultRun(t, cfg, topoDevices, topoHeal, 1)
	silent := log.silentIn(topoDevices, 20_000, 80_000)
	if len(silent) != 1 {
		t.Fatalf("offline devices %v, want one", silent)
	}
	relayRounds := 0
	for k, to := range log.roundPeers() {
		if k.from != 0 {
			if !slices.Equal(to, []clock.ReplicaID{0}) {
				t.Fatalf("device round %+v sent to %v, want the relay alone", k, to)
			}
			continue
		}
		relayRounds++
		var want []clock.ReplicaID
		for id := clock.ReplicaID(1); id <= topoDevices; id++ {
			if id != silent[0] || k.at < 20_000 || k.at >= 80_000 {
				want = append(want, id)
			}
		}
		if !slices.Equal(to, want) {
			t.Fatalf("relay round at %d sent to %v, want the online devices %v", k.at, to, want)
		}
	}
	if relayRounds < 100 || len(log.rounds[0]) != relayRounds {
		t.Errorf("the relay sent in %d of its %d rounds", relayRounds, len(log.rounds[0]))
	}
	for id := clock.ReplicaID(1); id <= topoDevices; id++ {
		if len(log.rounds[id]) == 0 || log.sentIn(id, 0, 1<<50) != len(log.rounds[id]) {
			t.Errorf("device %d sent %d messages in %d rounds", id, log.sentIn(id, 0, 1<<50), len(log.rounds[id]))
		}
	}
}

// In gossip there is no relay, and a round goes to Fanout distinct devices
// that are online and in the sender's partition group, or to all of them if
// there are fewer (tech.md §8.4).
func TestGossipPicksOnlinePeersOfItsGroup(t *testing.T) {
	for _, fanout := range []int{2, topoDevices - 1} {
		cfg := offlineWindow(probeCfg)
		cfg.Fanout = fanout
		cfg.Partitions = []sim.Partition{{From: 30_000, To: 60_000, Groups: [][]clock.ReplicaID{{1, 2, 3}}}}
		log := faultRun(t, cfg, topoDevices, topoHeal, 1)
		silent := log.silentIn(topoDevices, 20_000, 80_000)
		if len(silent) != 1 {
			t.Fatalf("offline devices %v, want one", silent)
		}
		group := func(id clock.ReplicaID, at int64) bool { return at >= 30_000 && at < 60_000 && id <= 3 }
		online := func(id clock.ReplicaID, at int64) bool { return id != silent[0] || at < 20_000 || at >= 80_000 }
		rounds := log.roundPeers()
		for _, id := range slices.Sorted(maps.Keys(log.rounds)) {
			for _, at := range log.rounds[id] {
				var eligible []clock.ReplicaID
				for b := clock.ReplicaID(1); b <= topoDevices; b++ {
					if b != id && online(b, at) && group(b, at) == group(id, at) {
						eligible = append(eligible, b)
					}
				}
				to := slices.Clone(rounds[roundKey{id, at}])
				slices.Sort(to)
				if len(to) != min(fanout, len(eligible)) || len(slices.Compact(slices.Clone(to))) != len(to) {
					t.Fatalf("fanout %d: round of %d at %d sent to %v, eligible %v", fanout, id, at, to, eligible)
				}
				for _, b := range to {
					if !slices.Contains(eligible, b) {
						t.Fatalf("fanout %d: round of %d at %d sent to %d, eligible %v", fanout, id, at, b, eligible)
					}
				}
			}
		}
		if _, ok := log.rounds[0]; ok {
			t.Error("a gossip run has a relay round")
		}
	}
}

// The relay is not a device: it takes no ops, its value is not checked
// against the oracle and it is left out of the M1 means (tech.md §8.1).
func TestRelayIsNotADevice(t *testing.T) {
	cfg := probeCfg
	cfg.Topology = sim.Star
	cfg.SampleInterval = 10_000
	devices, log := newProbes(3, 1<<50)
	devices = append(devices, &probe{id: 0, log: log, value: []byte("relay"),
		stats: repl.ReplicaStats{BufferBytes: 1 << 20, ClockBytes: 1 << 10}})
	res, err := sim.Run(cfg, devices, nilOracle{}, healAt(25_000), 1)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Converged || res.EndMs != 30_000 {
		t.Errorf("converged %v at %d ms, want the first sample after t_heal, 30000", res.Converged, res.EndMs)
	}
	if got := summaryValue(t, res, "overhead_per_elem"); got != 0 {
		t.Errorf("overhead_per_elem = %v, includes the relay", got)
	}
	for _, op := range log.ops {
		if op.Replica == 0 {
			t.Errorf("op %d ran on the relay", op.ID)
		}
	}
}

// The relay is always online (tech.md §8.3): it never flaps, is never one of
// the long-offline devices, and runs every round of its timer schedule while
// all devices are offline. Long offline counts devices only.
func TestRelayAlwaysOnline(t *testing.T) {
	cfg := probeCfg
	cfg.Topology = sim.Star
	cfg.HealMax = 0
	ref := faultRun(t, cfg, topoDevices, topoHeal, 1)
	cfg.FlapOnlineMean, cfg.FlapOfflineMean = 1_000, 10_000
	for _, tt := range []struct {
		fraction float64
		silent   int
	}{{0.5, 3}, {1, topoDevices}} {
		cfg.LongOfflineFraction, cfg.LongOfflineDuration = tt.fraction, topoHeal
		log := faultRun(t, cfg, topoDevices, topoHeal, 1)
		if got := len(log.silentIn(topoDevices, 0, topoHeal)); got != tt.silent {
			t.Errorf("fraction %v: %d devices offline, want %d", tt.fraction, got, tt.silent)
		}
		if !slices.Equal(log.rounds[0], ref.rounds[0]) {
			t.Errorf("fraction %v: the relay ran %d rounds, want all %d", tt.fraction, len(log.rounds[0]), len(ref.rounds[0]))
		}
	}
}

// A star run needs exactly the relay with ID 0, a gossip run none, and no op
// of the trace may target the relay.
func TestRunRejectsTopologyMismatch(t *testing.T) {
	devices, log := newProbes(2, 0)
	relay := newRelayProbe(log)
	star, gossip := probeCfg, probeCfg
	star.Topology = sim.Star
	onRelay := healAt(1_000)
	onRelay[0].Replica = 0
	tests := []struct {
		name  string
		cfg   sim.Config
		nodes []repl.Replica
		trace []workload.Op
	}{
		{"star without relay", star, devices, nil},
		{"star with the relay only", star, []repl.Replica{relay}, nil},
		{"gossip with a relay", gossip, append(slices.Clone(devices), relay), nil},
		{"op on the relay", star, append(slices.Clone(devices), relay), onRelay},
	}
	for _, tt := range tests {
		if _, err := sim.Run(tt.cfg, tt.nodes, neverOracle{}, tt.trace, 1); err == nil {
			t.Errorf("%s accepted", tt.name)
		}
	}
	if _, err := sim.Run(star, append(slices.Clone(devices), relay), neverOracle{}, healAt(1_000), 1); err != nil {
		t.Errorf("star run with the relay rejected: %v", err)
	}
}
