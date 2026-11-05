package sim_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/gcounter"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/repl/statesync"
	"github.com/StanislavSizhuk/crdtsim/sim"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// counterReplica is a test device that runs the state protocol of statesync
// over lattice T, with inc as its local increment. It frames states as a
// StateMsg (tech.md §6.2), so a broken T reaches the simulator through the
// real protocol.
type counterReplica[T crdt.Lattice[T]] struct {
	id   clock.ReplicaID
	sync *statesync.Replica[T]
	inc  func(s T, r clock.ReplicaID) T // returns the delta
}

func counterDevices[T crdt.Lattice[T]](n int, bottom func() T, inc func(T, clock.ReplicaID) T) []repl.Replica {
	ds := make([]repl.Replica, n)
	for i := range ds {
		id := clock.ReplicaID(i + 1)
		ds[i] = &counterReplica[T]{id: id, sync: statesync.New(bottom, clock.NewLamportClock(id)), inc: inc}
	}
	return ds
}

func (r *counterReplica[T]) ID() clock.ReplicaID { return r.id }

func (r *counterReplica[T]) Local(workload.Op) (repl.Effect, error) {
	return r.inc(r.sync.State(), r.id).MarshalBinary()
}

func (r *counterReplica[T]) OnTimer(_ int64, peers []clock.ReplicaID) []repl.Envelope {
	state, err := r.sync.Snapshot()
	if err != nil {
		panic(err)
	}
	var w codec.Writer
	w.Byte(byte(repl.StateMsg))
	w.Bytes(state)
	envs := make([]repl.Envelope, len(peers))
	for i, p := range peers {
		envs[i] = repl.Envelope{To: p, Payload: w.Data()}
	}
	return envs
}

func (r *counterReplica[T]) Receive(_ int64, _ clock.ReplicaID, payload []byte) ([]repl.Envelope, error) {
	rd := codec.NewReader(payload)
	rd.Byte()
	state := rd.Bytes()
	if err := rd.Finish(); err != nil {
		return nil, err
	}
	return nil, r.sync.Merge(state)
}

func (r *counterReplica[T]) ValueBytes() []byte { return r.sync.State().ValueBytes() }

func (r *counterReplica[T]) Stats() repl.ReplicaStats {
	return repl.ReplicaStats{Stats: r.sync.State().Stats()}
}

// dropCounter is a broken G-Counter whose Join drops the other state, the
// counter analogue of a Join that drops Removed: remote increments are
// never learned.
type dropCounter struct{ *gcounter.State }

func (*dropCounter) Join(*dropCounter)         {}
func (d *dropCounter) Leq(o *dropCounter) bool { return d.State.Leq(o.State) }
func (d *dropCounter) Clone() *dropCounter     { return &dropCounter{d.State.Clone()} }
func newDropCounter() *dropCounter             { return &dropCounter{gcounter.New()} }
func incDrop(s *dropCounter, r clock.ReplicaID) *dropCounter {
	return &dropCounter{s.Inc(r, 1)}
}

// T19, negative control: the oracle catches a deliberately broken G-Counter
// (D13), while the correct one converges on the same trace and network.
// Both broken counters fool a pairwise check of the values. The lost-update
// counter returns the right delta but never applies it to its own state, so
// every device stays at 0. The dropping Join leaves every device with its
// own increments only, and every replica of a trace issues the same number
// of ops (tech.md §7), so all values are equal. Only the oracle sees that
// updates were lost.
func TestT19OracleCatchesBrokenCounter(t *testing.T) {
	const n = 5
	tests := []struct {
		name     string
		devices  func() []repl.Replica
		converge bool
		agree    bool // the devices end with equal values: a pairwise check passes
	}{
		{"correct", func() []repl.Replica {
			return counterDevices(n, gcounter.New, func(s *gcounter.State, r clock.ReplicaID) *gcounter.State { return s.Inc(r, 1) })
		}, true, true},
		{"join drops the other state", func() []repl.Replica {
			return counterDevices(n, newDropCounter, incDrop)
		}, false, true},
		{"lost local update", func() []repl.Replica {
			return counterDevices(n, gcounter.New, func(s *gcounter.State, r clock.ReplicaID) *gcounter.State { return s.Clone().Inc(r, 1) })
		}, false, true},
	}
	for _, tt := range tests {
		for seed := range uint64(5) {
			t.Run(fmt.Sprintf("%s/seed=%d", tt.name, seed), func(t *testing.T) {
				s := gcounterSetup(t, n, 10, seed)
				devices := tt.devices()
				res, err := sim.Run(faultyCfg(baseCfg), devices, s.oracle, s.trace, seed)
				if err != nil {
					t.Fatal(err)
				}
				want := 0.0
				if tt.converge {
					want = 1
				}
				if res.Converged != tt.converge || summaryValue(t, res, "converged") != want {
					t.Fatalf("converged %v, want %v", res.Converged, tt.converge)
				}
				agree := true
				for _, d := range devices[1:] {
					agree = agree && bytes.Equal(d.ValueBytes(), devices[0].ValueBytes())
				}
				if agree != tt.agree {
					t.Errorf("devices agree %v, want %v", agree, tt.agree)
				}
			})
		}
	}
}
