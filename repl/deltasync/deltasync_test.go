package deltasync_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/gcounter"
	"github.com/StanislavSizhuk/crdtsim/crdt/lwwreg"
	"github.com/StanislavSizhuk/crdtsim/crdt/orset"
	"github.com/StanislavSizhuk/crdtsim/repl/deltasync"
)

type setReplica = deltasync.Replica[*orset.State]

func newSet(id clock.ReplicaID, maxBytes int) *setReplica {
	return deltasync.New(id, orset.New, clock.NewLamportClock(id), maxBytes)
}

// add adds e with the next dot of replica id and records the delta, as a
// local op does.
func add(t testing.TB, r *setReplica, id clock.ReplicaID, counter uint64, e string) []byte {
	t.Helper()
	b, err := r.Record(r.State().Add(e, clock.Dot{Replica: id, Counter: counter}))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func encode(t testing.TB, s interface{ MarshalBinary() ([]byte, error) }) []byte {
	t.Helper()
	b, err := s.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// round returns the single message of a round of r towards peer, or fails.
func round(t testing.TB, r *setReplica, peer clock.ReplicaID) deltasync.Msg {
	t.Helper()
	sends, err := r.Round([]clock.ReplicaID{peer})
	if err != nil {
		t.Fatal(err)
	}
	if len(sends) != 1 || sends[0].To != peer {
		t.Fatalf("round to %d sent %+v, want one message", peer, sends)
	}
	return sends[0].Msg
}

func silent(t testing.TB, r *setReplica, peers ...clock.ReplicaID) {
	t.Helper()
	sends, err := r.Round(peers)
	if err != nil {
		t.Fatal(err)
	}
	if len(sends) != 0 {
		t.Fatalf("round to %v sent %+v, want nothing", peers, sends)
	}
}

// deliver merges m into r and passes the ack back to the sender.
func deliver(t testing.TB, m deltasync.Msg, from *setReplica, fromID clock.ReplicaID, to *setReplica, toID clock.ReplicaID) {
	t.Helper()
	ack, err := to.Merge(fromID, m)
	if err != nil {
		t.Fatal(err)
	}
	if ack != m.Seq {
		t.Fatalf("Merge acknowledged %d, want the message counter %d", ack, m.Seq)
	}
	if err := from.Ack(toID, ack); err != nil {
		t.Fatal(err)
	}
}

// A replica at the bottom state has nothing to send. A peer that has
// acknowledged nothing gets the full state with the counter c (tech.md §6.3).
func TestRoundToUnknownPeerSendsFullState(t *testing.T) {
	a := newSet(1, 0)
	silent(t, a, 2, 3)
	add(t, a, 1, 1, "x")
	add(t, a, 1, 2, "y")
	sends, err := a.Round([]clock.ReplicaID{2, 3})
	if err != nil {
		t.Fatal(err)
	}
	want := encode(t, a.State())
	if len(sends) != 2 || sends[0].To != 2 || sends[1].To != 3 {
		t.Fatalf("round sent %+v, want one message to 2 and one to 3", sends)
	}
	for _, s := range sends {
		if !s.Full || s.Seq != 2 || !bytes.Equal(s.Delta, want) {
			t.Errorf("message to %d = %+v, want the full state with counter 2", s.To, s.Msg)
		}
	}
}

// After an ack of c the peer gets nothing; after more ops it gets the join
// of exactly the deltas buffered since its ack, not the full state.
func TestRoundSendsDeltasSinceAck(t *testing.T) {
	a, b := newSet(1, 0), newSet(2, 0)
	add(t, a, 1, 1, "x")
	deliver(t, round(t, a, 2), a, 1, b, 2)
	silent(t, a, 2)

	d1 := orset.New()
	d1.Join(a.State().Add("y", clock.Dot{Replica: 1, Counter: 2}))
	if _, err := a.Record(d1); err != nil {
		t.Fatal(err)
	}
	d2 := a.State().Add("z", clock.Dot{Replica: 1, Counter: 3})
	if _, err := a.Record(d2); err != nil {
		t.Fatal(err)
	}
	m := round(t, a, 2)
	want := orset.New()
	want.Join(d1)
	want.Join(d2)
	if m.Full || m.Seq != 3 || !bytes.Equal(m.Delta, encode(t, want)) {
		t.Fatalf("round after the ack sent %+v, want the join of the two new deltas with counter 3", m)
	}
	deliver(t, m, a, 1, b, 2)
	if !bytes.Equal(b.State().ValueBytes(), a.State().ValueBytes()) {
		t.Fatal("the peer does not match after the delta interval")
	}
	silent(t, a, 2)
}

// T12 for the protocol: a delta already below the state changes nothing
// and is not buffered, but is still acknowledged.
func TestMergeDuplicateChangesNothing(t *testing.T) {
	a, b := newSet(1, 0), newSet(2, 0)
	add(t, a, 1, 1, "x")
	m := round(t, a, 2)
	if _, err := b.Merge(1, m); err != nil {
		t.Fatal(err)
	}
	state, buffer := encode(t, b.State()), b.BufferBytes()
	for range 3 {
		ack, err := b.Merge(1, m)
		if err != nil || ack != m.Seq {
			t.Fatalf("duplicate Merge = %d, %v; want ack %d", ack, err, m.Seq)
		}
	}
	if !bytes.Equal(encode(t, b.State()), state) || b.BufferBytes() != buffer {
		t.Fatal("a duplicate delta changed the state or the buffer")
	}
}

// A received delta that inflates the state is buffered, so it reaches the
// replica's other peers (transitive propagation, tech.md §6.3).
func TestMergeForwardsToOtherPeers(t *testing.T) {
	a, b, c := newSet(1, 0), newSet(2, 0), newSet(3, 0)
	add(t, b, 2, 1, "b")
	deliver(t, round(t, b, 3), b, 2, c, 3)

	add(t, a, 1, 1, "a")
	deliver(t, round(t, a, 2), a, 1, b, 2)
	m := round(t, b, 3)
	if m.Full {
		t.Fatal("b sent the full state to c, which acknowledged it")
	}
	deliver(t, m, b, 2, c, 3)
	if !c.State().Contains("a") || !c.State().Contains("b") {
		t.Fatalf("c has %v, want a and b", c.State().Elems())
	}
}

// Buffered deltas below the smallest ack of all known peers are dropped;
// once every known peer acknowledged c the buffer is empty.
func TestAckDropsDeltasEveryPeerHas(t *testing.T) {
	a, b, c := newSet(1, 0), newSet(2, 0), newSet(3, 0)
	add(t, a, 1, 1, "x")
	if a.BufferBytes() == 0 {
		t.Fatal("a local delta is not buffered")
	}
	deliver(t, round(t, a, 2), a, 1, b, 2)
	if a.BufferBytes() != 0 {
		t.Fatalf("buffer %d bytes after the only known peer acknowledged c", a.BufferBytes())
	}
	add(t, a, 1, 2, "y")
	deliver(t, round(t, a, 3), a, 1, c, 3) // c knows y, b does not
	if a.BufferBytes() == 0 {
		t.Fatal("the delta b has not acknowledged was dropped")
	}
	if m := round(t, a, 2); m.Full {
		t.Fatal("b got the full state although its deltas are buffered")
	}
	if err := a.Ack(2, 1); err != nil { // stale ack: A[j] only grows
		t.Fatal(err)
	}
	deliver(t, round(t, a, 2), a, 1, b, 2)
	if a.BufferBytes() != 0 {
		t.Fatalf("buffer %d bytes after every peer acknowledged c", a.BufferBytes())
	}
	if a.ClockBytes() != 6 { // A: count, (2, 2), (3, 2); F: count 0
		t.Fatalf("ClockBytes() = %d, want 6 bytes: the ack table and an empty F", a.ClockBytes())
	}
}

// T14 for the protocol: with a buffer limit the oldest deltas are dropped,
// a peer that misses some of them gets the full state and converges, and a
// peer that is up to date still gets deltas.
func TestBufferLimitSendsFullToLaggingPeer(t *testing.T) {
	a, b, c := newSet(1, 64), newSet(2, 0), newSet(3, 0)
	add(t, a, 1, 1, "first")
	deliver(t, round(t, a, 2), a, 1, b, 2)
	deliver(t, round(t, a, 3), a, 1, c, 3)
	for i := uint64(2); i <= 20; i++ { // c is offline meanwhile
		add(t, a, 1, i, string(rune('a'+i)))
		deliver(t, round(t, a, 2), a, 1, b, 2)
		if a.BufferBytes() > 64 {
			t.Fatalf("buffer %d bytes, over the 64-byte limit", a.BufferBytes())
		}
	}
	silent(t, a, 2)
	add(t, a, 1, 21, "last")
	if m := round(t, a, 2); m.Full {
		t.Fatal("the up-to-date peer got the full state")
	}
	m := round(t, a, 3)
	if !m.Full || !bytes.Equal(m.Delta, encode(t, a.State())) {
		t.Fatalf("the lagging peer got %+v, want the full state", m)
	}
	deliver(t, m, a, 1, c, 3)
	if !bytes.Equal(c.State().ValueBytes(), a.State().ValueBytes()) {
		t.Fatal("the lagging peer did not converge from the full state")
	}
}

// A single delta larger than the limit leaves the buffer empty: every peer
// that missed it gets the full state.
func TestBufferLimitBelowOneDelta(t *testing.T) {
	a := newSet(1, 1)
	add(t, a, 1, 1, "x")
	if a.BufferBytes() != 0 {
		t.Fatalf("buffer %d bytes, over the 1-byte limit", a.BufferBytes())
	}
	if m := round(t, a, 2); !m.Full {
		t.Fatal("a peer got a delta from an empty buffer")
	}
}

// A peer in first contact holds the buffer at the counter of its first full
// state (tech.md §6.3, table F). Its first ack, however late, then finds
// every delta after it buffered, and it never needs the full state twice,
// even when other peers acknowledged newer counters meanwhile.
func TestLateFirstAckGetsDeltas(t *testing.T) {
	a, b, c := newSet(1, 0), newSet(2, 0), newSet(3, 0)
	add(t, a, 1, 1, "x")
	sends, err := a.Round([]clock.ReplicaID{2, 3})
	if err != nil {
		t.Fatal(err)
	}
	if a.ClockBytes() != 1+5 { // A empty; F: count, (2, 1), (3, 1)
		t.Fatalf("ClockBytes() = %d, want an empty A and F with two peers", a.ClockBytes())
	}
	deliver(t, sends[0].Msg, a, 1, b, 2)
	lateAck, err := c.Merge(1, sends[1].Msg) // its ack is delayed
	if err != nil {
		t.Fatal(err)
	}
	add(t, a, 1, 2, "y")
	deliver(t, round(t, a, 2), a, 1, b, 2) // b acknowledges counter 2
	if a.BufferBytes() == 0 {
		t.Fatal("the delta c still needs was dropped while c was in first contact")
	}
	if err := a.Ack(3, lateAck); err != nil {
		t.Fatal(err)
	}
	m := round(t, a, 3)
	if m.Full {
		t.Fatal("c got the full state again after its late first ack")
	}
	deliver(t, m, a, 1, c, 3)
	if !bytes.Equal(c.State().ValueBytes(), a.State().ValueBytes()) || a.BufferBytes() != 0 {
		t.Fatal("c does not match, or the buffer is not empty after every peer acknowledged c")
	}
}

// Merge moves the clock past every merged timestamp, so the next local
// timestamp is larger (tech.md §5.1).
func TestMergeObservesClock(t *testing.T) {
	c := clock.NewLamportClock(1)
	r := deltasync.New(1, lwwreg.New, c, 0)
	remote := lwwreg.New().Set([]byte("v"), clock.Lamport{Time: 41, Replica: 2})
	if _, err := r.Merge(2, deltasync.Msg{Seq: 1, Delta: encode(t, remote)}); err != nil {
		t.Fatal(err)
	}
	if ts := c.Tick(); ts.Time != 42 {
		t.Fatalf("Tick() after merging time 41 = %d, want 42", ts.Time)
	}
}

// Corrupt input is an error wrapping codec.ErrCorrupt and changes nothing:
// a delta that does not decode, a message with counter 0 (no replica sends
// one) and an ack of a counter the replica has not reached.
func TestCorruptInputChangesNothing(t *testing.T) {
	a := newSet(1, 0)
	add(t, a, 1, 1, "x")
	good := encode(t, orset.New().Add("y", clock.Dot{Replica: 2, Counter: 1}))
	state, buffer, acks := encode(t, a.State()), a.BufferBytes(), a.ClockBytes()
	for _, m := range []deltasync.Msg{{Seq: 1, Delta: []byte{9}}, {Seq: 0, Delta: good}, {Seq: 1, Delta: append(good, 0)}} {
		if _, err := a.Merge(2, m); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("Merge(%+v) = %v, want ErrCorrupt", m, err)
		}
	}
	for _, seq := range []uint64{0, 2} {
		if err := a.Ack(2, seq); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("Ack(%d) at counter 1 = %v, want ErrCorrupt", seq, err)
		}
	}
	if !bytes.Equal(encode(t, a.State()), state) || a.BufferBytes() != buffer || a.ClockBytes() != acks {
		t.Fatal("corrupt input changed the replica")
	}
}

// flight is one message in the network of the property test.
type flight struct {
	from, to int
	ack      bool
	msg      deltasync.Msg
}

// The T3.1 criterion: with an unlimited buffer, a replica never sends the
// full state to a peer whose ack it has received, whatever the network
// loses, duplicates and reorders. A final fault-free exchange makes every
// replica equal to the join of all local deltas and empties every buffer.
func TestNoFullStateAfterFirstAck(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(2, 4).Draw(t, "replicas")
		rs := make([]*deltasync.Replica[*gcounter.State], n)
		for i := range rs {
			rs[i] = deltasync.New(clock.ReplicaID(i+1), gcounter.New, clock.NewLamportClock(clock.ReplicaID(i+1)), 0)
		}
		id := func(i int) clock.ReplicaID { return clock.ReplicaID(i + 1) }
		acked := make([][]bool, n) // acked[i][j]: i received an ack from j
		for i := range acked {
			acked[i] = make([]bool, n)
		}
		oracle := gcounter.New()
		var net []flight
		send := func(i int, peers []int) {
			ids := make([]clock.ReplicaID, len(peers))
			for k, j := range peers {
				ids[k] = id(j)
			}
			sends, err := rs[i].Round(ids)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range sends {
				j := int(s.To) - 1
				if s.Full && acked[i][j] {
					t.Fatalf("replica %d sent the full state to %d after its ack", id(i), s.To)
				}
				net = append(net, flight{from: i, to: j, msg: s.Msg})
			}
		}
		receive := func(f flight) {
			if f.ack {
				if err := rs[f.to].Ack(id(f.from), f.msg.Seq); err != nil {
					t.Fatal(err)
				}
				acked[f.to][f.from] = true
				return
			}
			ack, err := rs[f.to].Merge(id(f.from), f.msg)
			if err != nil {
				t.Fatal(err)
			}
			net = append(net, flight{from: f.to, to: f.from, ack: true, msg: deltasync.Msg{Seq: ack}})
		}
		for range rapid.IntRange(0, 60).Draw(t, "steps") {
			i := rapid.IntRange(0, n-1).Draw(t, "replica")
			switch rapid.IntRange(0, 3).Draw(t, "action") {
			case 0:
				d, err := rs[i].Record(rs[i].State().Inc(id(i), 1))
				if err != nil {
					t.Fatal(err)
				}
				delta := gcounter.New()
				if err := delta.UnmarshalBinary(d); err != nil {
					t.Fatal(err)
				}
				oracle.Join(delta)
			case 1:
				var peers []int
				for j := range n {
					if j != i && rapid.Bool().Draw(t, "peer") {
						peers = append(peers, j)
					}
				}
				send(i, peers)
			case 2, 3:
				if len(net) == 0 {
					continue
				}
				k := rapid.IntRange(0, len(net)-1).Draw(t, "message")
				f := net[k]
				if rapid.IntRange(0, 2).Draw(t, "fate") > 0 { // else lost
					receive(f)
				}
				if !rapid.Bool().Draw(t, "duplicate") {
					net = append(net[:k], net[k+1:]...)
				}
			}
		}
		// Fault-free exchange until no replica has anything to send.
		for pass := 0; ; pass++ {
			if pass == 10 {
				t.Fatal("the fault-free exchange does not quiesce")
			}
			net = nil
			for i := range n {
				var peers []int
				for j := range n {
					if j != i {
						peers = append(peers, j)
					}
				}
				send(i, peers)
			}
			if len(net) == 0 {
				break
			}
			for len(net) > 0 {
				f := net[0]
				net = net[1:]
				receive(f)
			}
		}
		for i, r := range rs {
			if !bytes.Equal(r.State().ValueBytes(), oracle.ValueBytes()) {
				t.Fatalf("replica %d value %x, join of all deltas %x", id(i), r.State().ValueBytes(), oracle.ValueBytes())
			}
			if r.BufferBytes() != 0 {
				t.Fatalf("replica %d keeps %d buffer bytes after every peer acknowledged everything", id(i), r.BufferBytes())
			}
		}
	})
}

// On a fault-free network that delivers every message before the next
// round, each replica sends each peer the full state exactly once, on first
// contact, and deltas from then on (the T3.1 criterion).
func TestFaultFreeExchangeSendsOneFullPerPeer(t *testing.T) {
	const n = 4
	rs := make([]*setReplica, n)
	for i := range rs {
		rs[i] = newSet(clock.ReplicaID(i+1), 0)
	}
	fulls := map[[2]int]int{}
	counter := make([]uint64, n)
	for step := range 40 + n { // the last n steps only send
		if step < 40 {
			i := step % n
			counter[i]++
			add(t, rs[i], clock.ReplicaID(i+1), counter[i], string(rune('a'+step)))
		}
		from := (step * 7) % n
		for j := range n {
			if j == from {
				continue
			}
			sends, err := rs[from].Round([]clock.ReplicaID{clock.ReplicaID(j + 1)})
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range sends {
				if s.Full {
					fulls[[2]int{from, j}]++
				}
				deliver(t, s.Msg, rs[from], clock.ReplicaID(from+1), rs[j], clock.ReplicaID(j+1))
			}
		}
	}
	if len(fulls) != n*(n-1) {
		t.Fatalf("%d pairs got the full state, want all %d", len(fulls), n*(n-1))
	}
	for pair, k := range fulls {
		if k != 1 {
			t.Errorf("replica %d sent the full state to %d %d times", pair[0]+1, pair[1]+1, k)
		}
	}
	for i := range rs {
		if !bytes.Equal(rs[i].State().ValueBytes(), rs[0].State().ValueBytes()) {
			t.Fatalf("replica %d differs from replica 1", i+1)
		}
	}
}

// BP (tech.md §6.3): a delta received from j reaches the other peers but
// never goes back to j, which has it, and the sender's ack of it is implied:
// a peer that sent everything the replica has new gets no message.
func TestReceivedDeltaIsNotSentBack(t *testing.T) {
	a, b, c := newSet(1, 0), newSet(2, 0), newSet(3, 0)
	add(t, a, 1, 1, "a0")
	add(t, b, 2, 1, "b0")
	add(t, c, 3, 1, "c0")
	for _, p := range []struct {
		r    *setReplica
		id   clock.ReplicaID
		peer *setReplica
		pid  clock.ReplicaID
	}{{a, 1, b, 2}, {b, 2, a, 1}, {b, 2, c, 3}, {c, 3, b, 2}} {
		deliver(t, round(t, p.r, p.pid), p.r, p.id, p.peer, p.pid)
	}
	// b owes a the delta of c0. It owes c nothing: the only delta after c's
	// ack came from c.
	deliver(t, round(t, b, 1), b, 2, a, 1)
	silent(t, b, 1, 3)

	add(t, a, 1, 2, "x")
	deliver(t, round(t, a, 2), a, 1, b, 2)
	silent(t, b, 1)
	m := round(t, b, 3)
	want := orset.New().Add("x", clock.Dot{Replica: 1, Counter: 2})
	if m.Full || !bytes.Equal(m.Delta, encode(t, want)) {
		t.Fatalf("b sent %+v to c, want only the delta of x", m)
	}
	deliver(t, m, b, 2, c, 3)
	if b.BufferBytes() != 0 {
		t.Fatalf("buffer %d bytes after both peers have x", b.BufferBytes())
	}

	// One interval with a delta of each: a gets only c's, c only a's.
	add(t, c, 3, 2, "y")
	deliver(t, round(t, c, 2), c, 3, b, 2)
	add(t, a, 1, 3, "z")
	deliver(t, round(t, a, 2), a, 1, b, 2)
	for _, p := range []struct {
		peer clock.ReplicaID
		want *orset.State
	}{
		{1, orset.New().Add("y", clock.Dot{Replica: 3, Counter: 2})},
		{3, orset.New().Add("z", clock.Dot{Replica: 1, Counter: 3})},
	} {
		if m := round(t, b, p.peer); m.Full || !bytes.Equal(m.Delta, encode(t, p.want)) {
			t.Fatalf("b sent %+v to %d, want only the delta it lacks", m, p.peer)
		}
	}
}

// A peer whose ack arrives after its own next delta is past that delta
// too: it gets nothing more, and the buffer can drop it.
func TestAckSkipsThePeersOwnDeltas(t *testing.T) {
	a, b := newSet(1, 0), newSet(2, 0)
	add(t, a, 1, 1, "a0")
	deliver(t, round(t, a, 2), a, 1, b, 2)
	add(t, b, 2, 1, "b0")
	deliver(t, round(t, b, 1), b, 2, a, 1)
	silent(t, a, 2)

	add(t, a, 1, 2, "a1")
	m := round(t, a, 2) // in flight
	add(t, b, 2, 2, "b1")
	ack, err := a.Merge(2, round(t, b, 1)) // b's delta arrives first
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Ack(1, ack); err != nil {
		t.Fatal(err)
	}
	ack, err = b.Merge(1, m)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Ack(2, ack); err != nil {
		t.Fatal(err)
	}
	silent(t, a, 2)
	if a.BufferBytes() != 0 {
		t.Fatalf("buffer %d bytes after the only peer has everything", a.BufferBytes())
	}
	if !bytes.Equal(a.State().ValueBytes(), b.State().ValueBytes()) {
		t.Fatal("the replicas differ")
	}
}

// RR (tech.md §6.3): of a received delta only the part the state lacked is
// buffered and forwarded; a full state that repeats what the replica has
// adds just its new tags.
func TestOnlyTheNewPartIsBuffered(t *testing.T) {
	a, b := newSet(1, 0), newSet(2, 0)
	add(t, a, 1, 1, "shared")
	deliver(t, round(t, a, 2), a, 1, b, 2)
	add(t, a, 1, 2, "new")
	before := b.BufferBytes()
	full := deltasync.Msg{Seq: 9, Full: true, Delta: encode(t, a.State())}
	if _, err := b.Merge(1, full); err != nil {
		t.Fatal(err)
	}
	part := orset.New().Add("new", clock.Dot{Replica: 1, Counter: 2})
	if got, want := b.BufferBytes()-before, len(encode(t, part))+1; got != want {
		t.Fatalf("buffered %d bytes of the full state, want %d: its new tag and the origin", got, want)
	}
	m := round(t, b, 3)
	if !m.Full {
		t.Fatal("an unknown peer got a delta")
	}
	if !bytes.Equal(b.State().ValueBytes(), a.State().ValueBytes()) {
		t.Fatal("the state lacks part of the merged delta")
	}
}
