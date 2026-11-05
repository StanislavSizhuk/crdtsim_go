package repl_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/gcounter"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// deltaMsg is a DeltaMsg or an AckMsg read with the layout of tech.md §6.2.
type deltaMsg struct {
	kind  repl.MsgKind
	seq   uint64
	full  bool
	delta []byte
}

// tb is the part of testing.TB that *rapid.T implements too.
type tb interface {
	Helper()
	Fatalf(format string, args ...any)
}

func readDeltaMsg(t tb, payload []byte) deltaMsg {
	t.Helper()
	r := codec.NewReader(payload)
	m := deltaMsg{kind: repl.MsgKind(r.Byte())}
	switch m.kind {
	case repl.DeltaMsg:
		m.seq, m.full, m.delta = r.Uvarint(), r.Bool(), r.Bytes()
	case repl.AckMsg:
		m.seq = r.Uvarint()
	default:
		t.Fatalf("message kind %s, want delta or ack", m.kind)
	}
	if err := r.Finish(); err != nil {
		t.Fatalf("%s message %x: %v", m.kind, payload, err)
	}
	return m
}

func newDelta(t tb, kind crdt.Kind, id clock.ReplicaID, maxBytes int) repl.Replica {
	t.Helper()
	r, err := repl.New(kind, repl.ModeDelta, id, repl.Config{DeltaBufferMaxBytes: maxBytes})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

// exchange runs one round of from towards to and delivers everything,
// replies included, without loss. It returns the messages from sent.
func exchange(t tb, from, to repl.Replica) []deltaMsg {
	t.Helper()
	var sent []deltaMsg
	for _, env := range from.OnTimer(0, []clock.ReplicaID{to.ID()}) {
		sent = append(sent, readDeltaMsg(t, env.Payload))
		replies, err := to.Receive(0, from.ID(), env.Payload)
		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
		for _, r := range replies {
			if r.To != from.ID() {
				t.Fatalf("reply to %d, want the sender %d", r.To, from.ID())
			}
			if _, err := from.Receive(0, to.ID(), r.Payload); err != nil {
				t.Fatalf("Receive reply: %v", err)
			}
		}
	}
	return sent
}

// One local op: the replica sends the full state to a peer it has no ack
// from, with counter 1, and the peer acknowledges counter 1 (tech.md §6.2,
// §6.3).
func TestDeltaMsgLayout(t *testing.T) {
	a, b := newDelta(t, crdt.KindGCounter, 1, 0), newDelta(t, crdt.KindGCounter, 2, 0)
	if envs := a.OnTimer(0, []clock.ReplicaID{2}); len(envs) != 0 {
		t.Fatalf("a replica without ops sent %d messages", len(envs))
	}
	effect := inc(t, a, 1)
	envs := a.OnTimer(0, []clock.ReplicaID{2})
	if len(envs) != 1 || envs[0].To != 2 {
		t.Fatalf("OnTimer = %+v, want one message to 2", envs)
	}
	m := readDeltaMsg(t, envs[0].Payload)
	// The state after one increment equals its delta.
	if m.kind != repl.DeltaMsg || m.seq != 1 || !m.full || !bytes.Equal(m.delta, effect) {
		t.Fatalf("message %+v, want the full state %x with counter 1", m, effect)
	}
	replies, err := b.Receive(0, 1, envs[0].Payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(replies) != 1 || replies[0].To != 1 {
		t.Fatalf("replies %+v, want one ack to 1", replies)
	}
	if ack := readDeltaMsg(t, replies[0].Payload); ack.kind != repl.AckMsg || ack.seq != 1 {
		t.Fatalf("reply %+v, want an ack of counter 1", ack)
	}
	if replies, err := a.Receive(0, 2, replies[0].Payload); err != nil || len(replies) != 0 {
		t.Fatalf("an ack got %d replies, %v", len(replies), err)
	}
	if envs := a.OnTimer(0, []clock.ReplicaID{2}); len(envs) != 0 {
		t.Fatalf("a replica sent %d messages to a peer that acknowledged everything", len(envs))
	}
}

// T12 in delta mode: receiving the same DeltaMsg again changes neither the
// value nor the sizes, and is acknowledged again.
func TestT12DuplicateDeltaMsgIsIdempotent(t *testing.T) {
	a, b := newDelta(t, crdt.KindORSet, 1, 0), newDelta(t, crdt.KindORSet, 2, 0)
	for i, e := range []string{"x", "y"} {
		if _, err := a.Local(workload.Op{ID: uint64(i + 1), Replica: 1, Kind: workload.OpAdd, Elem: e}); err != nil {
			t.Fatal(err)
		}
	}
	msg := a.OnTimer(0, []clock.ReplicaID{2})[0].Payload
	if _, err := b.Receive(0, 1, msg); err != nil {
		t.Fatal(err)
	}
	value, stats := b.ValueBytes(), b.Stats()
	for range 3 {
		replies, err := b.Receive(0, 1, msg)
		if err != nil {
			t.Fatal(err)
		}
		if len(replies) != 1 || readDeltaMsg(t, replies[0].Payload).seq != 2 {
			t.Fatalf("duplicate got replies %+v, want an ack of counter 2", replies)
		}
	}
	if !bytes.Equal(b.ValueBytes(), value) || b.Stats() != stats {
		t.Fatal("a duplicate DeltaMsg changed the replica")
	}
}

// T14: with a truncated delta buffer a lagging peer receives the full state
// and converges, while an up-to-date peer still gets deltas. With an
// unlimited buffer the same lagging peer gets deltas (the T3.1 criterion).
func TestT14TruncatedBufferSendsFull(t *testing.T) {
	for _, limit := range []int{40, 0} {
		oracle, err := repl.NewOracle(crdt.KindORSet, repl.ModeDelta, repl.Config{})
		if err != nil {
			t.Fatal(err)
		}
		a := newDelta(t, crdt.KindORSet, 1, limit)
		b, c := newDelta(t, crdt.KindORSet, 2, 0), newDelta(t, crdt.KindORSet, 3, 0)
		add := func(id uint64) {
			t.Helper()
			e, err := a.Local(workload.Op{ID: id, Replica: 1, Kind: workload.OpAdd, Elem: string(rune('a' + id))})
			if err != nil {
				t.Fatal(err)
			}
			if err := oracle.Absorb(e); err != nil {
				t.Fatal(err)
			}
		}
		add(1)
		for _, peer := range []repl.Replica{b, c} {
			if sent := exchange(t, a, peer); len(sent) != 1 || !sent[0].full {
				t.Fatalf("first contact sent %+v, want the full state", sent)
			}
		}
		for id := uint64(2); id <= 12; id++ { // c is offline meanwhile
			add(id)
			exchange(t, a, b)
			if limit > 0 && a.Stats().BufferBytes > limit {
				t.Fatalf("buffer %d bytes, over the limit %d", a.Stats().BufferBytes, limit)
			}
		}
		add(13)
		if sent := exchange(t, a, b); len(sent) != 1 || sent[0].full {
			t.Fatalf("limit %d: the up-to-date peer got %+v, want deltas", limit, sent)
		}
		sent := exchange(t, a, c)
		if len(sent) != 1 || sent[0].full != (limit > 0) {
			t.Fatalf("limit %d: the lagging peer got %+v, want full = %v", limit, sent, limit > 0)
		}
		for _, r := range []repl.Replica{a, b, c} {
			if !bytes.Equal(r.ValueBytes(), oracle.ValueBytes()) {
				t.Errorf("limit %d: replica %d value %x, oracle %x", limit, r.ID(), r.ValueBytes(), oracle.ValueBytes())
			}
		}
	}
}

// The delta buffer and the tables A and F count toward the replica sizes:
// the buffer holds the encoded local delta until every peer acknowledged
// it, F holds a peer from its first full state to its first ack, and A
// holds one (peer, counter) pair per peer that acknowledged.
func TestDeltaStats(t *testing.T) {
	a, b := newDelta(t, crdt.KindGCounter, 1, 0), newDelta(t, crdt.KindGCounter, 2, 0)
	effect := inc(t, a, 1)
	// The buffer holds the delta and the one-byte origin 1 (tech.md §6.1).
	if st := a.Stats(); st.BufferBytes != len(effect)+1 || st.ClockBytes != 2 || st.Live != 1 {
		t.Fatalf("Stats() = %+v, want the %d-byte delta with its origin in the buffer and empty tables", st, len(effect))
	}
	a.OnTimer(0, []clock.ReplicaID{2}) // lost
	if st := a.Stats(); st.BufferBytes != len(effect)+1 || st.ClockBytes != 1+3 {
		t.Fatalf("Stats() in first contact = %+v, want the delta buffered, A empty and F {2: 1}", st)
	}
	exchange(t, a, b)
	if st := a.Stats(); st.BufferBytes != 0 || st.ClockBytes != 3+1 {
		t.Fatalf("Stats() after the ack = %+v, want an empty buffer, A {2: 1} and F empty", st)
	}
}

// Corrupt payloads are errors wrapping codec.ErrCorrupt and change nothing,
// and so is an ack of a counter the replica has not reached.
func TestDeltaReceiveRejectsCorrupt(t *testing.T) {
	sender := newDelta(t, crdt.KindGCounter, 2, 0)
	inc(t, sender, 1)
	good := sender.OnTimer(0, []clock.ReplicaID{1})[0].Payload
	for _, p := range [][]byte{
		nil,
		{byte(repl.StateMsg), 0},
		{byte(repl.DeltaMsg)},
		{byte(repl.DeltaMsg), 1, 2, 0},       // Full byte other than 0 or 1
		{byte(repl.DeltaMsg), 0, 1, 0},       // counter 0
		{byte(repl.DeltaMsg), 1, 1, 1, 9},    // delta that does not decode
		{byte(repl.AckMsg), 2},               // counter 2 of a replica at 1
		{byte(repl.AckMsg), 0},               // counter 0
		{byte(repl.AckMsg), 1, 0},            // trailing byte
		{byte(repl.DigestMsg), 0},            // a message of another mode
		append(append([]byte{}, good...), 0), // trailing byte
	} {
		r := newDelta(t, crdt.KindGCounter, 1, 0)
		inc(t, r, 1)
		value, stats := r.ValueBytes(), r.Stats()
		if _, err := r.Receive(0, 2, p); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("Receive(%x) = %v, want ErrCorrupt", p, err)
		}
		if !bytes.Equal(r.ValueBytes(), value) || r.Stats() != stats {
			t.Errorf("rejected payload %x changed the replica", p)
		}
	}
}

// T15 in delta mode: the relay generates no ops of its own and does not
// change the value. Whatever devices send it, in any order, with losses and
// duplicates, its value is exactly the join of the deltas it received, and
// every delta it sends is below that join (D12).
func TestT15RelayDeltaMode(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		relay, err := repl.NewRelay(crdt.KindGCounter, repl.ModeDelta, repl.Config{})
		if err != nil {
			t.Fatal(err)
		}
		n := rapid.IntRange(1, 4).Draw(t, "devices")
		devices := make([]repl.Replica, n)
		peers := make([]clock.ReplicaID, n)
		for i := range devices {
			peers[i] = clock.ReplicaID(i + 1)
			devices[i] = newDelta(t, crdt.KindGCounter, peers[i], 0)
		}
		received := gcounter.New() // join of every delta the relay received
		decode := func(b []byte) *gcounter.State {
			s := gcounter.New()
			if err := s.UnmarshalBinary(b); err != nil {
				t.Fatalf("delta %x: %v", b, err)
			}
			return s
		}
		// deliver hands payload to dst and, unless lost, its replies back.
		deliver := func(dst, src repl.Replica, payload []byte) {
			replies, err := dst.Receive(0, src.ID(), payload)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range replies {
				if rapid.Bool().Draw(t, "ack delivered") {
					if _, err := src.Receive(0, dst.ID(), r.Payload); err != nil {
						t.Fatal(err)
					}
				}
			}
		}
		var opID uint64
		for range rapid.IntRange(0, 40).Draw(t, "steps") {
			d := devices[rapid.IntRange(0, n-1).Draw(t, "device")]
			switch rapid.IntRange(0, 3).Draw(t, "action") {
			case 0:
				opID++
				if _, err := d.Local(workload.Op{ID: opID, Replica: d.ID(), Kind: workload.OpInc, N: 1}); err != nil {
					t.Fatal(err)
				}
			case 1:
				for _, env := range d.OnTimer(0, []clock.ReplicaID{0}) {
					for range rapid.IntRange(0, 2).Draw(t, "copies") {
						deliver(relay, d, env.Payload)
						received.Join(decode(readDeltaMsg(t, env.Payload).delta))
					}
				}
			case 2:
				for _, env := range relay.OnTimer(0, []clock.ReplicaID{d.ID()}) {
					if sent := decode(readDeltaMsg(t, env.Payload).delta); !sent.Leq(received) {
						t.Fatal("the relay sent a delta above the join of what it received")
					}
					if rapid.Bool().Draw(t, "delivered") {
						deliver(d, relay, env.Payload)
					}
				}
			case 3:
				before := relay.ValueBytes()
				if _, err := relay.Local(workload.Op{ID: opID + 1, Kind: workload.OpInc, N: 1}); !errors.Is(err, repl.ErrRelayLocal) {
					t.Fatalf("relay Local = %v, want ErrRelayLocal", err)
				}
				if !bytes.Equal(relay.ValueBytes(), before) {
					t.Fatal("a refused local op changed the relay")
				}
			}
			if !bytes.Equal(relay.ValueBytes(), received.ValueBytes()) {
				t.Fatalf("relay value %x, join of received deltas %x", relay.ValueBytes(), received.ValueBytes())
			}
		}
	})
}

// Any payload is an error or a valid message, never a panic.
func FuzzReceiveDelta(f *testing.F) {
	f.Add([]byte{byte(repl.DeltaMsg), 1, 1, 5, 1, 1, 1, 2, 1})
	f.Add([]byte{byte(repl.AckMsg), 1})
	f.Fuzz(func(t *testing.T, payload []byte) {
		r := newDelta(t, crdt.KindGCounter, 1, 0)
		inc(t, r, 1)
		if _, err := r.Receive(0, 2, payload); err != nil && !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
	})
}
