package repl_test

import (
	"bytes"
	"errors"
	"maps"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/repl"
	"github.com/StanislavSizhuk/crdtsim/workload"
)

// wireOp is one op element of an OpsMsg, read with the layout of tech.md
// §6.2.
type wireOp struct {
	dot  clock.Dot
	deps clock.VersionVector
	body []byte
}

// opMsg is an OpsMsg or a DigestMsg read with the layout of tech.md §6.2.
type opMsg struct {
	kind repl.MsgKind
	ops  []wireOp
	vv   clock.VersionVector
}

func readOpMsg(t tb, payload []byte) opMsg {
	t.Helper()
	r := codec.NewReader(payload)
	m := opMsg{kind: repl.MsgKind(r.Byte())}
	switch m.kind {
	case repl.OpsMsg:
		for range r.Uvarint() {
			m.ops = append(m.ops, wireOp{dot: r.Dot(), deps: r.VersionVector(), body: r.Bytes()})
		}
	case repl.DigestMsg:
		m.vv = r.VersionVector()
	default:
		t.Fatalf("message kind %s, want ops or digest", m.kind)
	}
	if err := r.Finish(); err != nil {
		t.Fatalf("%s message %x: %v", m.kind, payload, err)
	}
	return m
}

// encodeOps builds an OpsMsg from the codec primitives.
func encodeOps(ops ...wireOp) []byte {
	var w codec.Writer
	w.Byte(byte(repl.OpsMsg))
	w.Count(len(ops))
	for _, o := range ops {
		w.Dot(o.dot)
		w.VersionVector(o.deps)
		w.Bytes(o.body)
	}
	return w.Data()
}

func encodeDigest(vv clock.VersionVector) []byte {
	var w codec.Writer
	w.Byte(byte(repl.DigestMsg))
	w.VersionVector(vv)
	return w.Data()
}

func newOp(t tb, kind crdt.Kind, id clock.ReplicaID) repl.Replica {
	t.Helper()
	r, err := repl.New(kind, repl.ModeOp, id, repl.Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

func localInc(t tb, r repl.Replica, id uint64) repl.Effect {
	t.Helper()
	e, err := r.Local(workload.Op{ID: id, Replica: r.ID(), Kind: workload.OpInc, N: 1})
	if err != nil {
		t.Fatalf("Local: %v", err)
	}
	return e
}

func receiveAll(t tb, to repl.Replica, from clock.ReplicaID, payload []byte) []repl.Envelope {
	t.Helper()
	replies, err := to.Receive(0, from, payload)
	if err != nil {
		t.Fatalf("Receive at %d from %d: %v", to.ID(), from, err)
	}
	return replies
}

// One local op: a round to a peer is an OpsMsg with that op, its dot,
// empty Deps and the Effect as body, then a DigestMsg with VV. A digest is
// answered with the ops it lacks, and only then (tech.md §6.2, §6.3).
func TestOpMsgLayout(t *testing.T) {
	a, b := newOp(t, crdt.KindGCounter, 1), newOp(t, crdt.KindGCounter, 2)
	envs := b.OnTimer(0, []clock.ReplicaID{1})
	if len(envs) != 1 || envs[0].To != 1 || !bytes.Equal(envs[0].Payload, encodeDigest(nil)) {
		t.Fatalf("round of an empty replica = %+v, want an empty digest", envs)
	}
	effect := localInc(t, a, 1)
	envs = a.OnTimer(0, []clock.ReplicaID{2})
	if len(envs) != 2 || envs[0].To != 2 || envs[1].To != 2 {
		t.Fatalf("OnTimer = %+v, want an OpsMsg and a DigestMsg to 2", envs)
	}
	op := wireOp{dot: clock.Dot{Replica: 1, Counter: 1}, deps: clock.VersionVector{}, body: effect}
	if !bytes.Equal(envs[0].Payload, encodeOps(op)) {
		t.Fatalf("push %+v, want the op %+v", readOpMsg(t, envs[0].Payload), op)
	}
	if !bytes.Equal(envs[1].Payload, encodeDigest(clock.VersionVector{1: 1})) {
		t.Fatalf("digest %+v, want VV {1: 1}", readOpMsg(t, envs[1].Payload))
	}
	if replies := receiveAll(t, b, 1, envs[0].Payload); len(replies) != 0 {
		t.Fatalf("an OpsMsg got %d replies", len(replies))
	}
	if replies := receiveAll(t, b, 1, envs[1].Payload); len(replies) != 0 {
		t.Fatalf("a digest that lacks nothing got %d replies", len(replies))
	}
	if !bytes.Equal(a.ValueBytes(), b.ValueBytes()) {
		t.Fatal("the push did not deliver the op")
	}
	c := newOp(t, crdt.KindGCounter, 3)
	replies := receiveAll(t, a, 3, encodeDigest(nil))
	if len(replies) != 1 || replies[0].To != 3 || !bytes.Equal(replies[0].Payload, encodeOps(op)) {
		t.Fatalf("reply to an empty digest = %+v, want the op to 3", replies)
	}
	receiveAll(t, c, 1, replies[0].Payload)
	if !bytes.Equal(c.ValueBytes(), a.ValueBytes()) {
		t.Fatal("the pull did not deliver the op")
	}
}

// Op replicas that exchange rounds converge to the op oracle, which applied
// every Effect in generation order (tech.md §6.5).
func TestOpReplicasConvergeToOracle(t *testing.T) {
	oracle, err := repl.NewOracle(crdt.KindGCounter, repl.ModeOp, repl.Config{})
	if err != nil {
		t.Fatal(err)
	}
	byID := map[clock.ReplicaID]repl.Replica{}
	for id := clock.ReplicaID(1); id <= 3; id++ {
		byID[id] = newOp(t, crdt.KindGCounter, id)
	}
	var opID uint64
	for id := clock.ReplicaID(1); id <= 3; id++ {
		for range int(id) {
			opID++
			if err := oracle.Absorb(localInc(t, byID[id], opID)); err != nil {
				t.Fatal(err)
			}
		}
	}
	// One round of replica 1 towards 2 and 3, each answering the digest.
	for _, env := range byID[1].OnTimer(0, []clock.ReplicaID{2, 3}) {
		for _, reply := range receiveAll(t, byID[env.To], 1, env.Payload) {
			receiveAll(t, byID[1], env.To, reply.Payload)
		}
	}
	for _, env := range byID[1].OnTimer(0, []clock.ReplicaID{2, 3}) {
		receiveAll(t, byID[env.To], 1, env.Payload)
	}
	var w codec.Writer
	w.Uvarint(6)
	if !bytes.Equal(oracle.ValueBytes(), w.Data()) {
		t.Fatalf("oracle value %x, want uvarint 6", oracle.ValueBytes())
	}
	for id, r := range byID {
		if !bytes.Equal(r.ValueBytes(), oracle.ValueBytes()) {
			t.Errorf("replica %d value %x, oracle %x", id, r.ValueBytes(), oracle.ValueBytes())
		}
	}
}

// T12 in op mode: receiving the same OpsMsg again changes neither the value
// nor the sizes.
func TestT12DuplicateOpsMsgIsIdempotent(t *testing.T) {
	a, b := newOp(t, crdt.KindGCounter, 1), newOp(t, crdt.KindGCounter, 2)
	localInc(t, a, 1)
	localInc(t, a, 2)
	push := a.OnTimer(0, []clock.ReplicaID{2})[0].Payload
	receiveAll(t, b, 1, push)
	value, stats := b.ValueBytes(), b.Stats()
	for range 3 {
		receiveAll(t, b, 1, push)
	}
	if !bytes.Equal(b.ValueBytes(), value) || b.Stats() != stats {
		t.Fatalf("a duplicate OpsMsg changed the replica: %+v, was %+v", b.Stats(), stats)
	}
}

// Stats in op mode: the CRDT sizes of the op variant, the op log in
// BufferBytes and the version vectors in ClockBytes (tech.md §6.1).
func TestOpStats(t *testing.T) {
	a := newOp(t, crdt.KindGCounter, 1)
	if st := a.Stats(); st.BufferBytes != 0 || st.Live != 1 || st.StateBytes == 0 {
		t.Fatalf("Stats() of an empty replica = %+v", st)
	}
	effect := localInc(t, a, 1)
	push := a.OnTimer(0, []clock.ReplicaID{2})[0].Payload
	st := a.Stats()
	// The op element is the push without its kind and count bytes.
	if st.BufferBytes != len(push)-2 {
		t.Errorf("BufferBytes = %d, want %d, the encoded op %x", st.BufferBytes, len(push)-2, effect)
	}
	// VV {1: 1}, then Sent {2: {1: 1}}.
	if st.ClockBytes != 3+1+1+3 {
		t.Errorf("ClockBytes = %d, want 8", st.ClockBytes)
	}
}

// Corrupt payloads are errors wrapping codec.ErrCorrupt and change nothing:
// another protocol's messages, an empty OpsMsg, an op with counter 0 or
// with Deps that do not match its dot, truncation and trailing bytes.
func TestOpReceiveRejectsCorrupt(t *testing.T) {
	good := encodeOps(wireOp{dot: clock.Dot{Replica: 2, Counter: 1}, deps: clock.VersionVector{}, body: []byte{1, 1}})
	for _, p := range [][]byte{
		nil,
		{byte(repl.StateMsg), 0},
		{byte(repl.AckMsg), 1},
		{byte(repl.OpsMsg), 0},
		encodeOps(wireOp{dot: clock.Dot{Replica: 2, Counter: 0}, body: []byte{1, 1}}),
		encodeOps(wireOp{dot: clock.Dot{Replica: 2, Counter: 2}, body: []byte{1, 1}}),
		encodeOps(wireOp{dot: clock.Dot{Replica: 2, Counter: 1}, deps: clock.VersionVector{2: 1}, body: []byte{1, 1}}),
		good[:len(good)-1],
		append(append([]byte{}, good...), 0),
		append(encodeDigest(clock.VersionVector{2: 1}), 0),
	} {
		r := newOp(t, crdt.KindGCounter, 1)
		localInc(t, r, 1)
		value, stats := r.ValueBytes(), r.Stats()
		if _, err := r.Receive(0, 2, p); !errors.Is(err, codec.ErrCorrupt) {
			t.Errorf("Receive(%x) = %v, want ErrCorrupt", p, err)
		}
		if !bytes.Equal(r.ValueBytes(), value) || r.Stats() != stats {
			t.Errorf("rejected payload %x changed the replica", p)
		}
	}
	// A body that fails ApplyOp is an error, and the op is not delivered.
	r := newOp(t, crdt.KindGCounter, 1)
	bad := encodeOps(wireOp{dot: clock.Dot{Replica: 2, Counter: 1}, deps: clock.VersionVector{}, body: []byte{9}})
	if _, err := r.Receive(0, 2, bad); !errors.Is(err, codec.ErrCorrupt) {
		t.Errorf("Receive of a corrupt body = %v, want ErrCorrupt", err)
	}
	if st := r.Stats(); st.BufferBytes != 0 {
		t.Errorf("an op that failed to apply is buffered: %+v", st)
	}
}

func TestOpOracleRejectsCorruptEffect(t *testing.T) {
	o, err := repl.NewOracle(crdt.KindGCounter, repl.ModeOp, repl.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Absorb(repl.Effect{9}); !errors.Is(err, codec.ErrCorrupt) {
		t.Fatalf("Absorb = %v, want ErrCorrupt", err)
	}
}

// T15 in op mode: the relay holds no value and issues no ops (D12).
// Whatever devices send it, in any order and with duplicates, it forwards
// exactly the ops they issued, byte for byte, and its value stays nil.
func TestT15RelayOpMode(t *testing.T) {
	opKinds := []workload.OpKind{workload.OpInc, workload.OpDec, workload.OpAdd, workload.OpInsert}
	rapid.Check(t, func(t *rapid.T) {
		relay, err := repl.NewRelay(crdt.KindGCounter, repl.ModeOp, repl.Config{})
		if err != nil {
			t.Fatal(err)
		}
		n := rapid.IntRange(1, 4).Draw(t, "devices")
		devices := make([]repl.Replica, n)
		for i := range devices {
			devices[i] = newOp(t, crdt.KindGCounter, clock.ReplicaID(i+1))
		}
		issued := map[clock.Dot]wireOp{} // every op a device sent
		record := func(payload []byte) {
			if m := readOpMsg(t, payload); m.kind == repl.OpsMsg {
				for _, o := range m.ops {
					issued[o.dot] = o
				}
			}
		}
		check := func(m opMsg) {
			for _, o := range m.ops {
				want, ok := issued[o.dot]
				if !ok || !maps.Equal(o.deps, want.deps) || !bytes.Equal(o.body, want.body) {
					t.Fatalf("relay forwarded %+v, devices issued %+v (%v)", o, want, ok)
				}
			}
		}
		var opID uint64
		for range rapid.IntRange(0, 40).Draw(t, "steps") {
			d := devices[rapid.IntRange(0, n-1).Draw(t, "device")]
			switch rapid.IntRange(0, 3).Draw(t, "action") {
			case 0:
				opID++
				localInc(t, d, opID)
			case 1:
				for _, env := range d.OnTimer(0, []clock.ReplicaID{0}) {
					record(env.Payload)
					for range rapid.IntRange(1, 3).Draw(t, "copies") {
						for _, reply := range receiveAll(t, relay, d.ID(), env.Payload) {
							check(readOpMsg(t, reply.Payload))
							receiveAll(t, d, 0, reply.Payload)
						}
					}
				}
			case 2:
				for _, env := range relay.OnTimer(0, []clock.ReplicaID{d.ID()}) {
					check(readOpMsg(t, env.Payload))
					for _, reply := range receiveAll(t, d, 0, env.Payload) {
						record(reply.Payload)
						receiveAll(t, relay, d.ID(), reply.Payload)
					}
				}
			case 3:
				before := relay.Stats()
				op := workload.Op{ID: opID + 1, Kind: rapid.SampledFrom(opKinds).Draw(t, "kind"), N: 1}
				if _, err := relay.Local(op); !errors.Is(err, repl.ErrRelayLocal) {
					t.Fatalf("relay Local(%v) = %v, want ErrRelayLocal", op.Kind, err)
				}
				if relay.Stats() != before {
					t.Fatal("a refused local op changed the relay")
				}
			}
			if relay.ValueBytes() != nil {
				t.Fatalf("relay value %x, want none", relay.ValueBytes())
			}
			if st := relay.Stats(); st.Stats != (crdt.Stats{}) {
				t.Fatalf("relay CRDT stats %+v, want zero", st.Stats)
			}
		}
	})
}

// Any payload is an error or a valid message, never a panic.
func FuzzReceiveOp(f *testing.F) {
	f.Add(encodeOps(wireOp{dot: clock.Dot{Replica: 2, Counter: 1}, deps: clock.VersionVector{}, body: []byte{1, 1}}))
	f.Add(encodeDigest(clock.VersionVector{2: 3}))
	f.Fuzz(func(t *testing.T, payload []byte) {
		r := newOp(t, crdt.KindGCounter, 1)
		if _, err := r.Receive(0, 2, payload); err != nil && !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("error %v does not wrap ErrCorrupt", err)
		}
	})
}
