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

// decodeState returns the G-Counter carried by a StateMsg, read with the
// layout of tech.md §6.2.
func decodeState(t *rapid.T, payload []byte) *gcounter.State {
	r := codec.NewReader(payload)
	if k := repl.MsgKind(r.Byte()); k != repl.StateMsg {
		t.Fatalf("message kind %s, want state", k)
	}
	b := r.Bytes()
	if err := r.Finish(); err != nil {
		t.Fatalf("StateMsg %x: %v", payload, err)
	}
	s := gcounter.New()
	if err := s.UnmarshalBinary(b); err != nil {
		t.Fatalf("state %x: %v", b, err)
	}
	return s
}

// T15 in state mode: the relay generates no ops of its own and does not
// change the value. Whatever devices send it, in any order and with
// duplicates, it holds exactly the join of the states it received, sends
// exactly that state to every peer and never replies (D12).
func TestT15RelayStateMode(t *testing.T) {
	opKinds := []workload.OpKind{workload.OpInc, workload.OpDec, workload.OpAdd, workload.OpInsert, workload.OpEditField}
	rapid.Check(t, func(t *rapid.T) {
		relay, err := repl.NewRelay(crdt.KindGCounter, repl.ModeState, repl.Config{})
		if err != nil {
			t.Fatal(err)
		}
		if relay.ID() != 0 {
			t.Fatalf("relay ID %d, want 0", relay.ID())
		}
		n := rapid.IntRange(1, 4).Draw(t, "devices")
		devices := make([]repl.Replica, n)
		peers := make([]clock.ReplicaID, n)
		for i := range devices {
			peers[i] = clock.ReplicaID(i + 1)
			if devices[i], err = repl.New(crdt.KindGCounter, repl.ModeState, peers[i], repl.Config{}); err != nil {
				t.Fatal(err)
			}
		}
		received := gcounter.New() // join of every state the relay received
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
				payload := d.OnTimer(0, []clock.ReplicaID{0})[0].Payload
				for range rapid.IntRange(1, 3).Draw(t, "copies") {
					replies, err := relay.Receive(0, d.ID(), payload)
					if err != nil || len(replies) != 0 {
						t.Fatalf("relay Receive = %d replies, %v", len(replies), err)
					}
				}
				received.Join(decodeState(t, payload))
			case 2:
				for _, env := range relay.OnTimer(0, []clock.ReplicaID{d.ID()}) {
					if _, err := d.Receive(0, 0, env.Payload); err != nil {
						t.Fatal(err)
					}
				}
			case 3:
				before := relay.OnTimer(0, []clock.ReplicaID{1})[0].Payload
				op := workload.Op{ID: opID + 1, Kind: rapid.SampledFrom(opKinds).Draw(t, "kind"), N: 1}
				if _, err := relay.Local(op); !errors.Is(err, repl.ErrRelayLocal) {
					t.Fatalf("relay Local(%v) = %v, want ErrRelayLocal", op.Kind, err)
				}
				if after := relay.OnTimer(0, []clock.ReplicaID{1})[0].Payload; !bytes.Equal(before, after) {
					t.Fatal("a refused local op changed the relay")
				}
			}

			want, err := received.MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			envs := relay.OnTimer(0, peers)
			if len(envs) != n {
				t.Fatalf("relay round to %d peers sent %d messages", n, len(envs))
			}
			for i, env := range envs {
				got, err := decodeState(t, env.Payload).MarshalBinary()
				if err != nil {
					t.Fatal(err)
				}
				if env.To != peers[i] || !bytes.Equal(got, want) {
					t.Fatalf("relay sent %x to %d, want the join of received states %x to %d", got, env.To, want, peers[i])
				}
			}
			if !bytes.Equal(relay.ValueBytes(), received.ValueBytes()) {
				t.Fatalf("relay value %x, join of received states %x", relay.ValueBytes(), received.ValueBytes())
			}
		}
	})
}

// The relay supports the kinds and modes New does (tech.md §6.1).
func TestNewRelayModes(t *testing.T) {
	for kind := crdt.KindGCounter; kind <= crdt.KindListDoc; kind++ {
		for _, mode := range []repl.Mode{repl.ModeState, repl.ModeDelta, repl.ModeOp} {
			if r, err := repl.NewRelay(kind, mode, repl.Config{}); err != nil || r.ID() != 0 {
				t.Errorf("NewRelay(kind %d, mode %d) = %v, want the relay with ID 0", kind, mode, err)
			}
		}
	}
	// The baseline runs in state mode only (tech.md §9).
	cfg := repl.Config{BaselineGranularity: "record"}
	if r, err := repl.NewRelay(crdt.KindBaselineLWW, repl.ModeState, cfg); err != nil || r.ID() != 0 {
		t.Errorf("NewRelay(baseline, state) = %v, want the relay with ID 0", err)
	}
	for _, mode := range []repl.Mode{repl.ModeDelta, repl.ModeOp} {
		if _, err := repl.NewRelay(crdt.KindBaselineLWW, mode, cfg); !errors.Is(err, repl.ErrUnsupported) {
			t.Errorf("NewRelay(baseline, mode %d) = %v, want ErrUnsupported", mode, err)
		}
	}
}
