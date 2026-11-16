package hub_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

// T29: DecodeMsg, LoadClient, LoadPage and Page.Push with arbitrary bytes
// return an error or a valid result, never panic. Client.Receive is fuzzed
// too: no input panics Page or Client (T6.2).

// history returns a page and two clients after a few edits on both, every
// message delivered: realistic seeds and starting points.
func history(t testing.TB) (*hub.Page, *hub.Client, *hub.Client) {
	t.Helper()
	w := newWorld(t, 2, roomy)
	w.edit(0, edit{kind: 0, v: []byte("milk")})
	w.edit(1, edit{kind: 0, v: []byte("tea")})
	w.drain()
	w.edit(0, edit{kind: 2, field: "qty", v: []byte("2")})
	w.edit(1, edit{kind: 3, pos: 0, to: 0.9})
	w.edit(0, edit{kind: 1, pos: 0.9})
	w.drain()
	w.edit(1, edit{kind: 0, v: []byte("jam")}) // pending in client 2
	return w.page, w.nodes[0].c, w.nodes[1].c
}

// tryEdits runs every kind of edit on c. They may fail, as on a client
// whose clock is exhausted, but never panic.
func tryEdits(c *hub.Client) {
	_, _ = c.AddRecord(0, []byte("x"))
	if recs := c.Records(); len(recs) > 0 {
		_, _ = c.EditField(recs[0], "note", []byte("y"))
		_, _ = c.MoveRecord(0, len(recs)-1)
		_, _ = c.DeleteRecord(0)
	}
}

func FuzzDecodeMsg(f *testing.F) {
	_, a, b := history(f)
	for _, m := range append(b.Connect(), hub.PushAck{ID: 3, Seq: 9}, hub.Update{Epoch: 1, Full: true, Delta: a.Save()}, hub.Error{Code: hub.Auth, Text: "x"}) {
		f.Add(m.Encode())
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := hub.DecodeMsg(data)
		if err != nil {
			if !errors.Is(err, codec.ErrCorrupt) || m != nil {
				t.Fatalf("DecodeMsg = %v, %v; want nil and ErrCorrupt", m, err)
			}
			return
		}
		if got := m.Encode(); !bytes.Equal(got, data) || got[0] != byte(m.Kind()) {
			t.Fatalf("decoded %x re-encodes to %x", data, got)
		}
	})
}

func FuzzLoadClient(f *testing.F) {
	_, a, b := history(f)
	f.Add(a.Save())
	f.Add(b.Save())
	f.Add(hub.NewClient(1).Save())
	f.Fuzz(func(t *testing.T, data []byte) {
		c, err := hub.LoadClient(data)
		if err != nil {
			if !errors.Is(err, codec.ErrCorrupt) || c != nil {
				t.Fatalf("LoadClient = %v, %v; want nil and ErrCorrupt", c != nil, err)
			}
			return
		}
		if !bytes.Equal(c.Save(), data) {
			t.Fatalf("loaded %x saves %x", data, c.Save())
		}
		// A loaded client is valid: it edits, connects and syncs, and its
		// next save loads again.
		c.Connect()
		tryEdits(c)
		_, _ = c.Receive(hub.Update{Epoch: 1, Full: true, Delta: bottom})
		if _, err := hub.LoadClient(c.Save()); err != nil {
			t.Fatalf("the loaded client after edits does not load: %v", err)
		}
	})
}

func FuzzLoadPage(f *testing.F) {
	p, _, _ := history(f)
	s := p.Snapshot()
	f.Add(s.Epoch, s.Seq, s.Floor, s.State, s.Log[0].Delta, uint32(s.Log[0].Origin), s.Log[0].At, uint8(len(s.Log)))
	f.Add(uint64(1), uint64(0), uint64(1), bottom, []byte(nil), uint32(0), int64(0), uint8(0))
	f.Fuzz(func(t *testing.T, epoch, seq, floor uint64, state, delta []byte, origin uint32, at int64, entries uint8) {
		// The log holds up to three entries, all with this delta, so a seed
		// of one entry still reaches every check of the log.
		snap := hub.Snapshot{Epoch: epoch, Seq: seq, Floor: floor, State: state}
		for i := range uint64(entries % 4) {
			snap.Log = append(snap.Log, hub.Entry{Seq: floor + i, Origin: clock.ReplicaID(origin), At: at, Delta: delta})
		}
		q, err := hub.LoadPage(snap, roomy)
		if err != nil {
			if !errors.Is(err, codec.ErrCorrupt) || q != nil {
				t.Fatalf("LoadPage = %v, %v; want nil and ErrCorrupt", q != nil, err)
			}
			return
		}
		if !equalSnapshots(q.Snapshot(), snap) {
			t.Fatal("the loaded page differs from its snapshot")
		}
		for r := clock.ReplicaID(0); r <= 2; r++ {
			q.Hello(r, hub.Hello{Replica: r, Epoch: epoch, After: seq - 1})
		}
		if _, _, err := q.Push(at, 1, must(t)(hub.NewClient(1).AddRecord(0, []byte("x")))); err != nil &&
			!errors.Is(err, codec.ErrCorrupt) && !errors.Is(err, hub.ErrTooLarge) {
			t.Fatalf("Push on the loaded page: %v", err)
		}
		if _, err := hub.LoadPage(q.Snapshot(), roomy); err != nil {
			t.Fatalf("the page after a push does not load: %v", err)
		}
	})
}

func FuzzPagePush(f *testing.F) {
	p, a, b := history(f)
	for _, m := range b.Connect()[1:] {
		f.Add(m.(hub.Push).Delta)
	}
	f.Add(must(f)(a.AddRecord(0, []byte("new"))).Delta)
	f.Add(p.Snapshot().State)
	f.Fuzz(func(t *testing.T, data []byte) {
		p, _, _ := history(t)
		for r := clock.ReplicaID(1); r <= 3; r++ {
			before := p.Snapshot()
			ack, c, err := p.Push(100, r, hub.Push{ID: 7, Delta: data})
			switch {
			case err != nil:
				if !errors.Is(err, codec.ErrCorrupt) && !errors.Is(err, hub.ErrTooLarge) {
					t.Fatalf("Push failed with %v", err)
				}
				if c != nil || !equalSnapshots(before, p.Snapshot()) {
					t.Fatalf("a failed push changed the page: %v", err)
				}
			case c == nil:
				if ack != (hub.PushAck{ID: 7}) || !equalSnapshots(before, p.Snapshot()) {
					t.Fatalf("a push without a commit = %+v or changed the page", ack)
				}
			default:
				s := p.Snapshot()
				if ack != (hub.PushAck{ID: 7, Seq: s.Seq}) || !bytes.Equal(c.State, s.State) || c.Floor != s.Floor {
					t.Fatalf("commit %+v does not match the page", ack)
				}
				if _, err := hub.LoadPage(s, roomy); err != nil {
					t.Fatalf("the page after a push does not load: %v", err)
				}
			}
		}
	})
}

func FuzzClientReceive(f *testing.F) {
	p, _, _ := history(f)
	f.Add(p.Hello(1, hub.Hello{Replica: 1}).Encode())
	f.Add(hub.Update{Epoch: testEpoch + 1, Full: true, Delta: p.Snapshot().State}.Encode())
	f.Add(hub.PushAck{ID: 1, Seq: 4}.Encode())
	f.Add(hub.Error{Code: hub.Corrupt}.Encode())
	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := hub.DecodeMsg(data)
		if err != nil {
			return
		}
		_, _, b := history(t)
		before := b.Save()
		_, err = b.Receive(m)
		var re *hub.RemoteError
		switch {
		case errors.As(err, &re):
		case err != nil:
			if !errors.Is(err, codec.ErrCorrupt) || !bytes.Equal(b.Save(), before) {
				t.Fatalf("Receive failed with %v or changed the client", err)
			}
		}
		tryEdits(b)
		b.Connect()
		b.Save()
	})
}
