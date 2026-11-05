package sim_test

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/sim"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// healAt returns a trace whose only op runs at the given time, which makes
// it t_heal (tech.md §8.5).
func healAt(at int64) []workload.Op {
	return []workload.Op{{ID: 1, At: at, Replica: 1, Kind: workload.OpInc, N: 1}}
}

// faultRun runs n probes, plus a relay probe in a star run, that send to
// their peers every second until the deadline. neverOracle keeps the run
// going until heal + cfg.HealMax.
func faultRun(t *testing.T, cfg sim.Config, n int, heal int64, seed uint64) *ledger {
	t.Helper()
	devices, log := newProbes(n, 1<<50)
	if cfg.Topology == sim.Star {
		devices = append(devices, newRelayProbe(log))
	}
	if _, err := sim.Run(cfg, devices, neverOracle{}, healAt(heal), seed); err != nil {
		t.Fatal(err)
	}
	return log
}

// rounds counts the rounds of replica id in [from, to).
func (l *ledger) roundsIn(id clock.ReplicaID, from, to int64) int {
	n := 0
	for _, at := range l.rounds[id] {
		if at >= from && at < to {
			n++
		}
	}
	return n
}

// sentIn counts the messages replica id created in [from, to).
func (l *ledger) sentIn(id clock.ReplicaID, from, to int64) int {
	n := 0
	for _, m := range l.sent {
		if m.From == id && m.At >= from && m.At < to {
			n++
		}
	}
	return n
}

// receivedIn counts the copies that reached replica id in [from, to).
func (l *ledger) receivedIn(id clock.ReplicaID, from, to int64) int {
	n := 0
	for i, m := range l.sent {
		if m.To != id {
			continue
		}
		for _, at := range l.arrived[i] {
			if at >= from && at < to {
				n++
			}
		}
	}
	return n
}

// silentIn returns the replicas of 1..n that ran no round in [from, to).
func (l *ledger) silentIn(n int, from, to int64) []clock.ReplicaID {
	var ids []clock.ReplicaID
	for id := clock.ReplicaID(1); int(id) <= n; id++ {
		if l.roundsIn(id, from, to) == 0 {
			ids = append(ids, id)
		}
	}
	return ids
}

// An offline device neither sends nor receives; a device offline for the
// whole work phase receives 0 bytes in it. From t_heal on it is online
// again (T1.3).
func TestLongOfflineDeviceIsSilent(t *testing.T) {
	const n, heal, end = 5, 200_000, 250_000
	tests := []struct {
		name            string
		start, duration int64
	}{
		{"whole work phase", 0, 10 * heal},
		{"window", 50_000, 60_000},
		{"past t_heal", 150_000, 100_000},
	}
	devicesSeen := map[clock.ReplicaID]bool{}
	for _, tt := range tests {
		for seed := range uint64(8) {
			t.Run(fmt.Sprintf("%s/seed=%d", tt.name, seed), func(t *testing.T) {
				cfg := probeCfg
				cfg.HealMax = end - heal
				cfg.LongOfflineFraction = 0.2 // one of five devices
				cfg.LongOfflineStart, cfg.LongOfflineDuration = tt.start, tt.duration
				log := faultRun(t, cfg, n, heal, seed)

				from, to := tt.start, min(tt.start+tt.duration, heal)
				silent := log.silentIn(n, from, to)
				if len(silent) != 1 {
					t.Fatalf("devices without rounds in [%d, %d): %v, want exactly one", from, to, silent)
				}
				x := silent[0]
				devicesSeen[x] = true
				if got := log.receivedIn(x, from, to); got != 0 {
					t.Errorf("offline device %d received %d messages", x, got)
				}
				if got := log.sentIn(x, from, to); got != 0 {
					t.Errorf("offline device %d sent %d messages", x, got)
				}
				// Around the offline period and in the heal phase the device
				// runs its rounds and receives.
				for _, w := range [][2]int64{{0, from}, {to, heal}, {heal, end}} {
					if w[1]-w[0] >= 10_000 && (log.roundsIn(x, w[0], w[1]) == 0 || log.receivedIn(x, w[0], w[1]) == 0) {
						t.Errorf("device %d is silent in [%d, %d), outside its offline period", x, w[0], w[1])
					}
				}
			})
		}
	}
	if len(devicesSeen) < 2 {
		t.Errorf("every seed took the same long-offline device %v", devicesSeen)
	}
}

// Long offline takes round(fraction × devices) devices (tech.md §8.3).
func TestLongOfflineCount(t *testing.T) {
	const n, heal = 5, 50_000
	for _, tt := range []struct {
		fraction float64
		want     int
	}{{0, 0}, {0.1, 1}, {0.2, 1}, {0.3, 2}, {0.5, 3}, {0.7, 4}, {1, 5}} {
		cfg := probeCfg
		cfg.HealMax = 0
		cfg.LongOfflineFraction, cfg.LongOfflineDuration = tt.fraction, heal
		log := faultRun(t, cfg, n, heal, 1)
		if got := len(log.silentIn(n, 0, heal)); got != tt.want {
			t.Errorf("fraction %v: %d devices offline, want %d", tt.fraction, got, tt.want)
		}
	}
}

// Flaps only take rounds away: the timer schedule of every device is the
// one of a run without flaps, an online share of on/(on+off) of the rounds
// survives, and the heal phase has every round (tech.md §8.3, §8.5).
func TestFlapsSkipRounds(t *testing.T) {
	const n, heal, end = 10, 5_000_000, 5_100_000
	const on, off = 20_000, 5_000
	cfg := probeCfg
	cfg.HealMax = end - heal
	ref := faultRun(t, cfg, n, heal, 1)
	cfg.FlapOnlineMean, cfg.FlapOfflineMean = on, off
	flap := faultRun(t, cfg, n, heal, 1)

	kept, all := 0, 0
	for id := clock.ReplicaID(1); id <= n; id++ {
		got, want := flap.rounds[id], ref.rounds[id]
		for _, at := range got {
			if _, found := slices.BinarySearch(want, at); !found {
				t.Fatalf("device %d ran a round at %d that the run without flaps has not", id, at)
			}
		}
		kept += flap.roundsIn(id, 0, heal)
		all += ref.roundsIn(id, 0, heal)
		if a, b := flap.roundsIn(id, heal, end), ref.roundsIn(id, heal, end); a != b {
			t.Errorf("device %d ran %d rounds in the heal phase, want %d", id, a, b)
		}
	}
	// The online share of an alternating renewal process over c cycles has
	// variance ((1-p)²σ_on² + p²σ_off²) / (c·m²) with m = on+off; 4σ is
	// about 0.02 here.
	p := float64(on) / (on + off)
	if share := float64(kept) / float64(all); math.Abs(share-p) > 0.03 {
		t.Errorf("%.4f of the rounds ran, want %.2f ± 0.03", share, p)
	}
	if flap.sentIn(1, 0, heal) == ref.sentIn(1, 0, heal) {
		t.Error("flaps did not change the traffic")
	}
}

// A message created during a partition reaches its receiver only inside the
// sender's group; unlisted nodes, the relay included, share one implicit
// group, and the heal phase removes a partition that is still on
// (tech.md §8.3, §8.5). The relay of a star run sends to every online
// device, so it creates messages across groups.
func TestPartitionGroups(t *testing.T) {
	const n, heal, end = 6, 100_000, 150_000
	cfg := probeCfg
	cfg.Topology = sim.Star
	cfg.HealMax = end - heal
	cfg.Partitions = []sim.Partition{
		{From: 10_000, To: 40_000, Groups: [][]clock.ReplicaID{{1, 2}, {3}}},
		{From: 40_000, To: 60_000, Groups: [][]clock.ReplicaID{{0, 6}}},
		{From: 90_000, To: 300_000, Groups: [][]clock.ReplicaID{{1}, {2}}},
	}
	// group returns the group of a node at time t, read off the definition:
	// the index of its group plus one, or 0 for the unlisted nodes.
	group := func(id clock.ReplicaID, t int64) (int, bool) {
		for _, p := range cfg.Partitions {
			if t < p.From || t >= p.To || t >= heal {
				continue
			}
			for k, g := range p.Groups {
				if slices.Contains(g, id) {
					return k + 1, true
				}
			}
			return 0, true
		}
		return 0, false
	}
	log := faultRun(t, cfg, n, heal, 1)
	cut := map[int]int{} // partition start → messages lost to it
	for i, m := range log.sent {
		want := 1
		if gf, on := group(m.From, m.At); on {
			if gt, _ := group(m.To, m.At); gf != gt {
				want = 0
				for _, p := range cfg.Partitions {
					if m.At >= p.From && m.At < p.To {
						cut[int(p.From)]++
					}
				}
			}
		}
		// The last messages may still be in flight at the deadline.
		if got := len(log.arrived[i]); got != want && m.At < end-5_000 {
			t.Fatalf("message %d %+v arrived %d times, want %d", i, m, got, want)
		}
	}
	for _, p := range cfg.Partitions {
		if cut[int(p.From)] == 0 {
			t.Errorf("partition from %d cut no message", p.From)
		}
	}
}

// With heal.clean the heal phase has no loss and no duplication; without it
// both stay (tech.md §8.5).
func TestHealClean(t *testing.T) {
	const n, heal, end = 4, 50_000, 100_000
	tests := []struct {
		loss, dup     float64
		clean         bool
		before, after int // copies of every message created before and after t_heal
	}{
		{1, 0, true, 0, 1},
		{1, 0, false, 0, 0},
		{0, 1, true, 2, 1},
		{0, 1, false, 2, 2},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("loss=%v,dup=%v,clean=%v", tt.loss, tt.dup, tt.clean), func(t *testing.T) {
			cfg := probeCfg
			cfg.HealMax = end - heal
			cfg.Loss, cfg.Dup, cfg.HealClean = tt.loss, tt.dup, tt.clean
			log := faultRun(t, cfg, n, heal, 1)
			for i, m := range log.sent {
				want := tt.before
				if m.At >= heal {
					want = tt.after
				}
				// Copies of the last messages may still be in flight at
				// the deadline.
				if got := len(log.arrived[i]); got != want && m.At < end-5_000 {
					t.Fatalf("message %d %+v arrived %d times, want %d", i, m, got, want)
				}
			}
		})
	}
}

func TestRunRejectsBadFaults(t *testing.T) {
	s := gcounterSetup(t, 3, 2, 1)
	ids := func(v ...clock.ReplicaID) [][]clock.ReplicaID { return [][]clock.ReplicaID{v} }
	bad := map[string]func(*sim.Config){
		"negative flap mean":     func(c *sim.Config) { c.FlapOnlineMean = -1 },
		"flaps without online":   func(c *sim.Config) { c.FlapOfflineMean = 1_000 },
		"fraction above 1":       func(c *sim.Config) { c.LongOfflineFraction = 1.5 },
		"fraction NaN":           func(c *sim.Config) { c.LongOfflineFraction = math.NaN() },
		"negative long start":    func(c *sim.Config) { c.LongOfflineStart = -1 },
		"negative long duration": func(c *sim.Config) { c.LongOfflineDuration = -1 },
		"empty partition":        func(c *sim.Config) { c.Partitions = []sim.Partition{{From: 5, To: 5}} },
		"negative partition":     func(c *sim.Config) { c.Partitions = []sim.Partition{{From: -5, To: 5}} },
		"overlapping partitions": func(c *sim.Config) {
			c.Partitions = []sim.Partition{{From: 0, To: 10}, {From: 9, To: 20}}
		},
		"unordered partitions": func(c *sim.Config) {
			c.Partitions = []sim.Partition{{From: 20, To: 30}, {From: 0, To: 10}}
		},
		"unknown node": func(c *sim.Config) { c.Partitions = []sim.Partition{{From: 0, To: 10, Groups: ids(1, 9)}} },
		"node listed twice": func(c *sim.Config) {
			c.Partitions = []sim.Partition{{From: 0, To: 10, Groups: [][]clock.ReplicaID{{1}, {2, 1}}}}
		},
	}
	for name, change := range bad {
		cfg := baseCfg
		change(&cfg)
		if _, err := sim.Run(cfg, s.devices, s.oracle, s.trace, 1); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	cfg := baseCfg
	cfg.Partitions = []sim.Partition{{From: 0, To: 10, Groups: ids(0, 1)}, {From: 10, To: 20, Groups: ids(2)}}
	if _, err := sim.Run(cfg, s.devices, s.oracle, s.trace, 1); err != nil {
		t.Errorf("adjacent partitions that list the relay rejected: %v", err)
	}
}

// faultyCfg turns on every fault of tech.md §8.2–8.3.
func faultyCfg(c sim.Config) sim.Config {
	c.Loss, c.Dup = 0.2, 0.1
	c.FlapOnlineMean, c.FlapOfflineMean = 20_000, 5_000
	c.LongOfflineFraction, c.LongOfflineStart, c.LongOfflineDuration = 0.25, 10_000, 60_000
	c.Partitions = []sim.Partition{{From: 30_000, To: 90_000, Groups: [][]clock.ReplicaID{{1, 2}, {3}}}}
	return c
}

// D10 with every fault on: the same inputs and seed give the same result.
func TestRunDeterministicWithFaults(t *testing.T) {
	cfg := faultyCfg(baseCfg)
	a := gcounterSetup(t, 6, 20, 7)
	b := gcounterSetup(t, 6, 20, 7)
	ra, err := sim.Run(cfg, a.devices, a.oracle, a.trace, 3)
	if err != nil {
		t.Fatal(err)
	}
	rb, err := sim.Run(cfg, b.devices, b.oracle, b.trace, 3)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ra, rb) {
		t.Fatal("two runs with the same inputs and faults differ")
	}
	if !ra.Converged {
		t.Errorf("run did not converge by %d ms", ra.EndMs)
	}
}
