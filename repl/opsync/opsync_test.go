package opsync_test

import (
	"bytes"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/repl/causal"
	"github.com/StanislavSizhuk/crdtsim/repl/opsync"
)

// tb is the part of testing.TB that *rapid.T implements too.
type tb interface {
	Helper()
	Fatalf(format string, args ...any)
}

// recorder is an apply function that records the bodies it was given.
type recorder struct{ bodies [][]byte }

func (r *recorder) apply(op causal.Op) error {
	r.bodies = append(r.bodies, op.Body)
	return nil
}

func local(t tb, r *opsync.Replica, body string) causal.Op {
	t.Helper()
	op, err := r.Local([]byte(body))
	if err != nil {
		t.Fatalf("Local: %v", err)
	}
	return op
}

func dots(ops []causal.Op) []clock.Dot {
	var ds []clock.Dot
	for _, o := range ops {
		ds = append(ds, o.Dot)
	}
	return ds
}

// wire copies ops the way the network does: encoded, then decoded, so the
// receiver shares nothing with the sender.
func wire(t tb, ops []causal.Op) []causal.Op {
	t.Helper()
	var w codec.Writer
	for _, o := range ops {
		o.Encode(&w)
	}
	r := codec.NewReader(w.Data())
	out := make([]causal.Op, len(ops))
	for i := range out {
		out[i] = causal.DecodeOp(r)
	}
	if err := r.Finish(); err != nil {
		t.Fatalf("decode ops: %v", err)
	}
	return out
}

func receive(t tb, r *opsync.Replica, ops []causal.Op) {
	t.Helper()
	if err := r.Receive(wire(t, ops)); err != nil {
		t.Fatalf("Receive: %v", err)
	}
}

// A round pushes to a peer the log ops it was not sent yet, in log order,
// and always sends the digest VV, also from a replica with nothing
// delivered, which can only pull (tech.md §6.3).
func TestRoundPushesUnsentOpsAndDigest(t *testing.T) {
	a := opsync.New(1, nil)
	sends := a.Round([]clock.ReplicaID{2})
	if len(sends) != 1 || sends[0].To != 2 || len(sends[0].Ops) != 0 || len(sends[0].Digest) != 0 {
		t.Fatalf("round of an empty replica = %+v, want an empty digest to 2 and no ops", sends)
	}
	b := opsync.New(2, nil)
	receive(t, a, []causal.Op{local(t, b, "b1")})
	a1, a2 := local(t, a, "a1"), local(t, a, "a2")
	sends = a.Round([]clock.ReplicaID{3, 2})
	want := []clock.Dot{{Replica: 2, Counter: 1}, a1.Dot, a2.Dot}
	for i, p := range []clock.ReplicaID{3, 2} {
		s := sends[i]
		if s.To != p || !slices.Equal(dots(s.Ops), want) || !maps.Equal(s.Digest, clock.VersionVector{1: 2, 2: 1}) {
			t.Fatalf("send %d = to %d, ops %v, digest %v; want to %d, ops %v, digest {1: 2, 2: 1}", i, s.To, dots(s.Ops), s.Digest, p, want)
		}
	}
	sends = a.Round([]clock.ReplicaID{2})
	if len(sends[0].Ops) != 0 || len(sends[0].Digest) != 2 {
		t.Fatalf("second round = %+v, want no ops, the digest only", sends[0])
	}
	a3 := local(t, a, "a3")
	if sends = a.Round([]clock.ReplicaID{2, 4}); !slices.Equal(dots(sends[0].Ops), []clock.Dot{a3.Dot}) || len(sends[1].Ops) != 4 {
		t.Fatalf("round after a new op pushed %v to 2 and %v to 4; want the new op and the whole log", dots(sends[0].Ops), dots(sends[1].Ops))
	}
}

// A digest is answered with the log ops missing from it, in log order, and
// whatever the peer reported or was answered is not pushed to it again
// (tech.md §6.3): no echo of ops back to their sender.
func TestPullAnswersDigestAndUpdatesSent(t *testing.T) {
	a, b := opsync.New(1, nil), opsync.New(2, nil)
	b1 := local(t, b, "b1")
	receive(t, a, []causal.Op{b1})
	a1 := local(t, a, "a1")
	b2 := local(t, b, "b2")
	got := a.Pull(2, b.VV()) // b holds b1 and b2
	if !slices.Equal(dots(got), []clock.Dot{a1.Dot}) {
		t.Fatalf("Pull = %v, want the op the digest lacks: %v", dots(got), a1.Dot)
	}
	if ops := a.Round([]clock.ReplicaID{2})[0].Ops; len(ops) != 0 {
		t.Fatalf("after the pull, a round pushed %v to the peer that has them", dots(ops))
	}
	// b2 reaches a later, from b; b reported it, so it is not pushed back.
	receive(t, a, []causal.Op{b2})
	if ops := a.Round([]clock.ReplicaID{2})[0].Ops; len(ops) != 0 {
		t.Fatalf("a pushed %v back to its origin, which reported it", dots(ops))
	}
	// A third replica with a's whole log pulls nothing; an empty one pulls
	// everything in log order.
	if ops := a.Pull(3, a.VV()); len(ops) != 0 {
		t.Fatalf("Pull with the full VV = %v", dots(ops))
	}
	if ops := a.Pull(4, nil); !slices.Equal(dots(ops), []clock.Dot{b1.Dot, a1.Dot, b2.Dot}) {
		t.Fatalf("Pull with no ops = %v, want the log in order", dots(ops))
	}
}

// T12 for the op protocol: receiving the same ops again changes neither the
// delivered ops nor the sizes. Each op is applied once.
func TestT12DuplicateOpsAreDropped(t *testing.T) {
	var rec recorder
	a, b := opsync.New(1, rec.apply), opsync.New(2, nil)
	ops := []causal.Op{local(t, b, "b1"), local(t, b, "b2")}
	receive(t, a, ops[1:])
	receive(t, a, ops)
	vv, buf, clk := a.VV(), a.BufferBytes(), a.ClockBytes()
	for range 3 {
		receive(t, a, ops)
		receive(t, a, ops[1:])
	}
	if !maps.Equal(a.VV(), vv) || a.BufferBytes() != buf || a.ClockBytes() != clk {
		t.Fatal("duplicate ops changed the replica")
	}
	if len(rec.bodies) != 2 || string(rec.bodies[0]) != "b1" || string(rec.bodies[1]) != "b2" {
		t.Fatalf("applied %q, want b1 and b2 once each", rec.bodies)
	}
}

// The relay stores and forwards (D12): with no apply function it delivers
// and logs ops like a replica, issues none of its own and forwards them
// byte for byte.
func TestRelayForwardsOps(t *testing.T) {
	relay, a := opsync.New(0, nil), opsync.New(1, nil)
	ops := []causal.Op{local(t, a, "x"), local(t, a, "y")}
	receive(t, relay, ops)
	pushed := relay.Round([]clock.ReplicaID{2})[0].Ops
	if len(pushed) != 2 {
		t.Fatalf("relay pushed %d ops, want 2", len(pushed))
	}
	for i, o := range pushed {
		if o.Dot != ops[i].Dot || !maps.Equal(o.Deps, ops[i].Deps) || !bytes.Equal(o.Body, ops[i].Body) {
			t.Fatalf("relay forwarded %+v, received %+v", o, ops[i])
		}
	}
	if vv := relay.VV(); vv.Get(0) != 0 {
		t.Fatalf("the relay issued ops: VV %v", vv)
	}
}

// BufferBytes is the encoded size of the logged and waiting ops; ClockBytes
// is VV plus the table Sent as (peer, VV) pairs by ascending peer
// (tech.md §6.1).
func TestSizes(t *testing.T) {
	a, b := opsync.New(1, nil), opsync.New(2, nil)
	b1, b2 := local(t, b, "b1"), local(t, b, "b2")
	receive(t, a, []causal.Op{b2}) // waits for b1
	a1 := local(t, a, "a1")
	var w codec.Writer
	for _, o := range []causal.Op{b2, a1} {
		o.Encode(&w)
	}
	if a.BufferBytes() != len(w.Data()) {
		t.Fatalf("BufferBytes() = %d, want %d: one waiting and one logged op", a.BufferBytes(), len(w.Data()))
	}
	receive(t, a, []causal.Op{b1})
	a.Round([]clock.ReplicaID{5})
	a.Pull(3, clock.VersionVector{2: 7})
	w = codec.Writer{}
	w.VersionVector(clock.VersionVector{1: 1, 2: 2})
	w.Count(2)
	w.Uvarint(3)
	w.VersionVector(clock.VersionVector{1: 1, 2: 7})
	w.Uvarint(5)
	w.VersionVector(clock.VersionVector{1: 1, 2: 2})
	if a.ClockBytes() != len(w.Data()) {
		t.Fatalf("ClockBytes() = %d, want %d", a.ClockBytes(), len(w.Data()))
	}
}

// msg is one message in flight in the lossy network of the criterion test.
type msg struct {
	from, to clock.ReplicaID
	ops      []causal.Op         // OpsMsg, a push or a reply
	digest   clock.VersionVector // DigestMsg when ops is nil
}

// The T3.3 criterion: with 30% loss in both phases, every replica receives
// every op in the heal phase, star and gossip alike. Each op is delivered
// once per replica. The work phase interleaves local ops with lossy rounds;
// in the heal phase no op is issued and rounds go on with the same loss.
func TestLossyRoundsDeliverEveryOp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(2, 6).Draw(t, "devices")
		star := rapid.Bool().Draw(t, "star")
		rng := rand.New(rand.NewPCG(rapid.Uint64().Draw(t, "seed"), 1))
		const loss = 0.3

		applied := map[clock.ReplicaID]map[clock.Dot]int{}
		nodes := map[clock.ReplicaID]*opsync.Replica{}
		var ids []clock.ReplicaID
		if star {
			nodes[0] = opsync.New(0, nil)
		}
		for i := 1; i <= n; i++ {
			id := clock.ReplicaID(i)
			ids = append(ids, id)
			applied[id] = map[clock.Dot]int{}
			nodes[id] = opsync.New(id, func(o causal.Op) error {
				applied[id][o.Dot]++
				return nil
			})
		}
		peers := func(id clock.ReplicaID) []clock.ReplicaID {
			switch {
			case star && id == 0:
				return ids
			case star:
				return []clock.ReplicaID{0}
			}
			var ps []clock.ReplicaID
			for _, p := range ids {
				if p != id && rng.IntN(2) == 0 {
					ps = append(ps, p)
				}
			}
			return ps
		}
		var inFlight []msg
		send := func(m msg) {
			if rng.Float64() >= loss {
				inFlight = append(inFlight, m)
			}
		}
		round := func(id clock.ReplicaID) {
			for _, s := range nodes[id].Round(peers(id)) {
				if len(s.Ops) > 0 {
					send(msg{from: id, to: s.To, ops: wire(t, s.Ops)})
				}
				send(msg{from: id, to: s.To, digest: s.Digest.Clone()})
			}
		}
		// deliver hands over the messages in flight in random order;
		// replies join the next batch.
		deliver := func() {
			batch := inFlight
			inFlight = nil
			rng.Shuffle(len(batch), func(i, j int) { batch[i], batch[j] = batch[j], batch[i] })
			for _, m := range batch {
				r := nodes[m.to]
				if m.ops != nil {
					if err := r.Receive(m.ops); err != nil {
						t.Fatalf("Receive at %d: %v", m.to, err)
					}
					continue
				}
				if ops := r.Pull(m.from, m.digest); len(ops) > 0 {
					send(msg{from: m.to, to: m.from, ops: wire(t, ops)})
				}
			}
		}
		all := clock.VersionVector{}
		for range rapid.IntRange(1, 60).Draw(t, "work") {
			id := clock.ReplicaID(rapid.IntRange(0, n).Draw(t, "node"))
			if id == 0 || !rapid.Bool().Draw(t, "round") {
				id = max(id, 1)
				all.Merge(clock.VersionVector{id: local(t, nodes[id], "op").Dot.Counter})
				continue
			}
			round(id)
			deliver()
		}
		const healRounds = 60
		for range healRounds {
			for _, id := range codec.SortedKeys(nodes) {
				round(id)
			}
			deliver()
			deliver()
		}
		for _, id := range ids {
			if vv := nodes[id].VV(); !maps.Equal(vv, all) {
				t.Fatalf("after %d heal rounds replica %d has %v, want every op %v", healRounds, id, vv, all)
			}
			for d, k := range applied[id] {
				if k != 1 {
					t.Fatalf("replica %d applied op %v %d times", id, d, k)
				}
			}
		}
	})
}
