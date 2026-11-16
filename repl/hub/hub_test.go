package hub_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

// T21: several clients edit, disconnect at random (in-flight messages are
// lost both ways), edit offline and reconnect. After every client reconnects
// and the messages drain, every client's value equals the page's and the
// oracle's. Every Update on the way is checked for BP (T23), and the limits
// often truncate the log, so clients also catch up from the full state.
func TestT21Convergence(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := newWorld(t, rapid.IntRange(1, 4).Draw(t, "clients"), genLimits(t))
		t.Repeat(w.actions())
		w.drain()
		w.checkConverged()
	})
}

// T22: a re-sent Push and a re-received Update (and every other message the
// client gets twice) change nothing; the second push is acknowledged with
// position 0 and commits nothing.
func TestT22Duplicates(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := newWorld(t, rapid.IntRange(1, 3).Draw(t, "clients"), genLimits(t))
		w.dup = true
		t.Repeat(w.actions())
		w.drain()
		w.checkConverged()
	})
}

// T24 over random histories: with a log that keeps nothing, every client
// that missed a commit is behind Floor when it reconnects, receives the full
// state and converges.
func TestT24BehindFloor(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := newWorld(t, rapid.IntRange(2, 4).Draw(t, "clients"), hub.Limits{MaxPageBytes: 1 << 20, LogKeepMs: 1 << 40})
		t.Repeat(w.actions())
		if s := w.page.Snapshot(); len(s.Log) != 0 || s.Floor != s.Seq+1 {
			t.Fatalf("a log of 0 bytes kept %d entries, Floor %d at Seq %d", len(s.Log), s.Floor, s.Seq)
		}
		w.drain()
		w.checkConverged()
	})
}

// T26: the page is restored from an older snapshot with a new epoch, as
// rotate-epochs does after a restore. Every client reconnects and rebases;
// afterwards all clients equal the page, and the elements every client
// authored, also after the snapshot, are back: the value is the oracle's.
func TestT26Epochs(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		l := genLimits(t)
		w := newWorld(t, rapid.IntRange(1, 4).Draw(t, "clients"), l)
		snap := w.page.Snapshot()
		actions := w.actions()
		actions["snapshot"] = func(*rapid.T) { snap = w.page.Snapshot() }
		t.Repeat(actions)
		snap.Epoch++
		p, err := hub.LoadPage(snap, l)
		if err != nil {
			t.Fatalf("LoadPage: %v", err)
		}
		w.restart(p)
		w.drain()
		w.checkConverged()
	})
}

// forge returns a delta in the name of replica victim: field writes with
// its next dots and order nodes with its next IDs, which its own later
// edits will use too, with values no edit makes.
func forge(t *rapid.T, victim clock.ReplicaID) *listdoc.State {
	d := listdoc.New()
	ts := clock.Lamport{Time: rapid.Uint64Range(1, 40).Draw(t, "forged time"), Replica: victim}
	for c := uint64(1); c <= 8; c++ {
		dot := clock.Dot{Replica: victim, Counter: c}
		d.AddRecord(0, []byte("forged"), dot, ts)
		ts.Time++
	}
	return d
}

// T25 over random histories: a device pushes elements in the name of
// another next to its own. The page stores only its own elements, and the
// victim's later edits with the same dots and IDs still reach everyone:
// honest clients converge to the oracle, which holds the forger's own
// elements but none of the forged ones.
func TestT25ForgedElements(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := newWorld(t, rapid.IntRange(1, 3).Draw(t, "clients"), roomy)
		const forger = 99
		forgerClock := clock.NewLamportClock(forger)
		var forgerDots uint64
		actions := w.actions()
		actions["forge"] = func(t *rapid.T) {
			victim := w.nodes[rapid.IntRange(0, len(w.nodes)-1).Draw(t, "victim")].id
			d := forge(t, victim)
			forgerClock.Observe(d.MaxTime())
			forgerDots++
			own := listdoc.New()
			own.AddRecord(0, []byte("mine"), clock.Dot{Replica: forger, Counter: forgerDots}, forgerClock.Tick())
			d.Join(own)
			w.now++
			ack, c, err := w.page.Push(w.now, forger, hub.Push{ID: forgerDots, Delta: encState(d)})
			if err != nil || c == nil || ack.Seq == 0 {
				t.Fatalf("forged push: ack %+v, commit %v, error %v", ack, c != nil, err)
			}
			if stored := decodeState(t, c.Entry.Delta); !stored.Leq(own) || !own.Leq(stored) {
				t.Fatal("the page stored more or less than the forger's own record")
			}
			w.oracle.Join(own)
			w.entries[forger] = append(w.entries[forger], own)
			for _, n := range w.nodes {
				if n.online && n.hello {
					w.send(n, c.Update)
				}
			}
		}
		t.Repeat(actions)
		w.drain()
		w.checkConverged()
	})
}

// T25: no input panics Page or Client. Deltas of an unrelated history reuse
// the IDs and dots of this one with other content, and arbitrary bytes are
// no deltas at all; the page and the clients get both, and the clients edit
// on. A failed push changes nothing and fails only as corrupt or too large,
// and an accepted one leaves a page that loads again; a client returns an
// error that changed nothing, or applies the update.
func TestT25NoInputPanics(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := newWorld(t, rapid.IntRange(1, 3).Draw(t, "clients"), genLimits(t))
		w.hostile = true
		other := newWorld(t, 3, roomy)
		actions := w.actions()
		for name, a := range other.actions() {
			actions["other "+name] = a
		}
		input := func(t *rapid.T) []byte {
			if rapid.Bool().Draw(t, "garbage") {
				return rapid.SliceOfN(rapid.Byte(), 0, 40).Draw(t, "bytes")
			}
			return encState(other.oracle)
		}
		actions["hostile push"] = func(t *rapid.T) {
			before := w.page.Snapshot()
			r := clock.ReplicaID(rapid.IntRange(1, 4).Draw(t, "pusher"))
			_, c, err := w.page.Push(w.now, r, hub.Push{ID: 1, Delta: input(t)})
			switch {
			case err != nil && !errors.Is(err, codec.ErrCorrupt) && !errors.Is(err, hub.ErrTooLarge):
				t.Fatalf("Push failed with %v", err)
			case err != nil && !equalSnapshots(before, w.page.Snapshot()):
				t.Fatalf("a failed push changed the page: %v", err)
			case c != nil:
				if _, err := hub.LoadPage(w.page.Snapshot(), roomy); err != nil {
					t.Fatalf("the page after a hostile push does not load: %v", err)
				}
			}
		}
		actions["hostile update"] = func(t *rapid.T) {
			n := w.nodes[rapid.IntRange(0, len(w.nodes)-1).Draw(t, "client")]
			u := hub.Update{
				Epoch: rapid.Uint64Range(1, testEpoch+1).Draw(t, "epoch"),
				Seq:   rapid.Uint64Range(0, 20).Draw(t, "seq"),
				Full:  rapid.Bool().Draw(t, "full"),
				Delta: input(t),
			}
			saved := n.c.Save()
			if _, err := n.c.Receive(u); err != nil {
				if !errors.Is(err, codec.ErrCorrupt) {
					t.Fatalf("Receive failed with %v", err)
				}
				if !bytes.Equal(n.c.Save(), saved) {
					t.Fatalf("a rejected update changed the client: %v", err)
				}
			}
			for range 3 {
				if _, ok := genEdit(t).apply(t, n.c); !ok {
					break
				}
			}
		}
		t.Repeat(actions)
	})
}
