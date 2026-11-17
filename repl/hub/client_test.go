package hub_test

import (
	"bytes"
	"errors"
	"math"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

// save is the layout of Client.Save (tech.md §22.9), written field by field
// so tests can build saves no client would write.
type save struct {
	version              byte
	replica              uint64
	epoch, seq           uint64
	time, dots, next     uint64
	x                    []byte
	pendingIDs           []uint64
	pendingDeltas        [][]byte
	trailing             []byte
	countOverride, count int
}

func (s save) encode() []byte {
	var w codec.Writer
	w.Byte(s.version)
	w.Uvarint(s.replica)
	w.Uvarint(s.epoch)
	w.Uvarint(s.seq)
	w.Uvarint(s.time)
	w.Uvarint(s.dots)
	w.Uvarint(s.next)
	w.Bytes(s.x)
	n := len(s.pendingIDs)
	if s.countOverride != 0 {
		n = s.count
	}
	w.Count(n)
	for i, id := range s.pendingIDs {
		w.Uvarint(id)
		w.Bytes(s.pendingDeltas[i])
	}
	return append(w.Data(), s.trailing...)
}

// newClientWith returns client 1 with two records, milk and tea, pushed
// and acknowledged at a page, and a third record pending.
func newClientWith(t *testing.T) (*hub.Client, *hub.Page) {
	t.Helper()
	c := hub.NewClient(1)
	p := hub.NewPage(testEpoch, roomy)
	for _, m := range []hub.Push{must(t)(c.AddRecord(0, []byte("milk"))), must(t)(c.AddRecord(1, []byte("tea")))} {
		ack, _, err := p.Push(1, 1, m)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Receive(ack); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Receive(p.Hello(1, hub.Hello{Replica: 1})); err != nil {
		t.Fatal(err)
	}
	must(t)(c.AddRecord(2, []byte("jam")))
	return c, p
}

func TestClientSaveLayout(t *testing.T) {
	c := hub.NewClient(5)
	want := save{version: 1, replica: 5, next: 1, x: bottom}.encode()
	if got := c.Save(); !bytes.Equal(got, want) {
		t.Fatalf("Save() of a new client = %x, want %x", got, want)
	}
	m := must(t)(c.AddRecord(0, []byte("milk")))
	want = save{version: 1, replica: 5, time: 1, dots: 1, next: 2, x: m.Delta, pendingIDs: []uint64{1}, pendingDeltas: [][]byte{m.Delta}}.encode()
	if got := c.Save(); !bytes.Equal(got, want) {
		t.Fatalf("Save() after one edit = %x, want %x", got, want)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("NewClient(0) did not panic")
		}
	}()
	hub.NewClient(0)
}

// Each local edit ticks the clock once and takes the next push ID; AddRecord
// and EditField also draw the next dot (tech.md §22.9). Connect sends Hello
// with the last sync, then the pending pushes in ID order.
func TestClientEdits(t *testing.T) {
	c := hub.NewClient(1)
	add := must(t)(c.AddRecord(0, []byte("milk")))
	rec := c.Records()[0]
	edit := must(t)(c.EditField(rec, "qty", []byte("2")))
	for _, f := range []struct {
		name, want string
		set        bool
	}{{"name", "milk", true}, {"qty", "2", true}, {"note", "", false}, {"price", "", false}} {
		if v, ok := c.Field(rec, f.name); ok != f.set || string(v) != f.want {
			t.Fatalf("Field(%s, %s) = %q, %v; want %q, %v", rec, f.name, v, ok, f.want, f.set)
		}
	}
	move := must(t)(c.MoveRecord(0, 0))
	del := must(t)(c.DeleteRecord(0))
	for i, p := range []hub.Push{add, edit, move, del} {
		if p.ID != uint64(i+1) {
			t.Fatalf("push %d has ID %d", i+1, p.ID)
		}
	}
	// The same edits on a ListDoc, with dots 1 and 2 and times 1 to 4: the
	// delete ticks too, though its delta holds no time.
	s := listdoc.New()
	ts := func(n uint64) clock.Lamport { return clock.Lamport{Time: n, Replica: 1} }
	want := []*listdoc.State{s.AddRecord(0, []byte("milk"), clock.Dot{Replica: 1, Counter: 1}, ts(1))}
	d, err := s.EditField(rec, "qty", []byte("2"), clock.Dot{Replica: 1, Counter: 2}, ts(2))
	if err != nil {
		t.Fatal(err)
	}
	want = append(want, d, s.MoveRecord(0, 0, ts(3)), s.DeleteRecord(0))
	for i, p := range []hub.Push{add, edit, move, del} {
		if !bytes.Equal(p.Delta, encState(want[i])) {
			t.Fatalf("push %d = %x, want %x", p.ID, p.Delta, encState(want[i]))
		}
	}
	if m := must(t)(c.AddRecord(0, nil)); decodeState(t, m.Delta).MaxTime() != 5 {
		t.Fatalf("the edit after a delete has time %d, want 5", decodeState(t, m.Delta).MaxTime())
	}

	// Connect: Hello with the last sync, then the pending pushes by ID.
	c = hub.NewClient(1)
	pushes := []hub.Push{must(t)(c.AddRecord(0, []byte("a"))), must(t)(c.AddRecord(0, []byte("b"))), must(t)(c.DeleteRecord(1))}
	if c.PendingCount() != 3 || len(c.Records()) != 1 {
		t.Fatalf("PendingCount %d, records %v", c.PendingCount(), c.Records())
	}
	msgs := c.Connect()
	if len(msgs) != 4 || !bytes.Equal(msgs[0].Encode(), hub.Hello{Replica: 1}.Encode()) {
		t.Fatalf("Connect() = %v", msgs)
	}
	for i, p := range pushes {
		if !bytes.Equal(msgs[i+1].Encode(), p.Encode()) {
			t.Fatalf("Connect message %d = %#v, want push %d", i+1, msgs[i+1], p.ID)
		}
	}
}

// A mutator that fails changes nothing: no tick, no dot, no push ID, no
// pending push. Positions and fields come from the UI, so they are errors.
func TestClientEditErrors(t *testing.T) {
	c, _ := newClientWith(t)
	rec := c.Records()[0]
	tests := []struct {
		name string
		edit func() (hub.Push, error)
		want error
	}{
		{"add below 0", func() (hub.Push, error) { return c.AddRecord(-1, nil) }, hub.ErrIndex},
		{"add past the end", func() (hub.Push, error) { return c.AddRecord(4, nil) }, hub.ErrIndex},
		{"delete at the end", func() (hub.Push, error) { return c.DeleteRecord(3) }, hub.ErrIndex},
		{"delete below 0", func() (hub.Push, error) { return c.DeleteRecord(-1) }, hub.ErrIndex},
		{"move from the end", func() (hub.Push, error) { return c.MoveRecord(3, 0) }, hub.ErrIndex},
		{"move to the end", func() (hub.Push, error) { return c.MoveRecord(0, 3) }, hub.ErrIndex},
		{"move to below 0", func() (hub.Push, error) { return c.MoveRecord(0, -1) }, hub.ErrIndex},
		{"edit of an unknown record", func() (hub.Push, error) { return c.EditField("r9.9", "qty", nil) }, crdt.ErrNoop},
		{"edit of a field outside the set", func() (hub.Push, error) { return c.EditField(rec, "price", nil) }, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := c.Save()
			_, err := tt.edit()
			if err == nil || (tt.want != nil && !errors.Is(err, tt.want)) || (tt.want == nil && errors.Is(err, hub.ErrIndex)) {
				t.Fatalf("error %v, want %v", err, tt.want)
			}
			if !bytes.Equal(c.Save(), before) {
				t.Fatal("a failed edit changed the client")
			}
		})
	}
}

// LoadClient(Save()) is the same client: it saves the same bytes and
// makes the same pushes.
func TestClientSaveLoad(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := newWorld(t, 3, genLimits(t))
		t.Repeat(w.actions())
		for _, n := range w.nodes {
			saved := n.c.Save()
			c, err := hub.LoadClient(saved)
			if err != nil {
				t.Fatalf("LoadClient(Save()): %v", err)
			}
			if !bytes.Equal(c.Save(), saved) || !bytes.Equal(c.ValueBytes(), n.c.ValueBytes()) || c.PendingCount() != n.c.PendingCount() {
				t.Fatalf("the loaded client differs")
			}
			e := genEdit(t)
			p, ok := e.apply(t, n.c)
			q, _ := e.apply(t, c)
			if ok && !bytes.Equal(p.Encode(), q.Encode()) {
				t.Fatalf("the loaded client pushes %x, the original %x", q.Encode(), p.Encode())
			}
		}
	})
}

func TestLoadClientRejects(t *testing.T) {
	// A save of client 1 at epoch 7: its record and one of client 2, its
	// record pending.
	other := hub.NewClient(2)
	foreign := must(t)(other.AddRecord(0, []byte("foreign")))
	own := must(t)(hub.NewClient(1).AddRecord(0, []byte("milk")))
	state := decodeState(t, own.Delta)
	state.Join(decodeState(t, foreign.Delta))
	good := save{version: 1, replica: 1, epoch: testEpoch, seq: 2, time: 2, dots: 1, next: 2, x: encState(state),
		pendingIDs: []uint64{1}, pendingDeltas: [][]byte{own.Delta}}
	if _, err := hub.LoadClient(good.encode()); err != nil {
		t.Fatalf("LoadClient of the reference save: %v", err)
	}
	tests := []struct {
		name string
		edit func(s *save)
	}{
		{"version 0", func(s *save) { s.version = 0 }},
		{"version 2", func(s *save) { s.version = 2 }},
		{"replica 0", func(s *save) { s.replica = 0 }},
		{"replica above 32 bits", func(s *save) { s.replica = 1 << 32 }},
		{"position without an epoch", func(s *save) { s.epoch = 0 }},
		{"next push ID 0", func(s *save) { s.next, s.pendingIDs, s.pendingDeltas = 0, nil, nil }},
		{"pending ID 0", func(s *save) { s.pendingIDs = []uint64{0} }},
		{"pending ID not below next", func(s *save) { s.pendingIDs = []uint64{2} }},
		{"pending IDs not ascending", func(s *save) {
			s.next, s.pendingIDs, s.pendingDeltas = 3, []uint64{1, 1}, [][]byte{own.Delta, own.Delta}
		}},
		{"corrupt state", func(s *save) { s.x = []byte{0} }},
		{"corrupt pending delta", func(s *save) { s.pendingDeltas = [][]byte{{0}} }},
		{"clock below the state", func(s *save) { s.time = 0 }},
		{"dot counter below the state", func(s *save) { s.dots = 0 }},
		{"empty pending delta", func(s *save) { s.pendingDeltas = [][]byte{bottom} }},
		{"pending delta not in the state", func(s *save) { s.x = foreign.Delta; s.time = 1; s.dots = 0 }},
		{"pending delta of another replica", func(s *save) { s.pendingDeltas = [][]byte{foreign.Delta} }},
		{"count past the end", func(s *save) { s.countOverride, s.count = 1, 5 }},
		{"truncated", func(s *save) { s.pendingIDs, s.pendingDeltas, s.countOverride, s.count = nil, nil, 1, 1 }},
		{"trailing byte", func(s *save) { s.trailing = []byte{0} }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := good
			tt.edit(&s)
			if c, err := hub.LoadClient(s.encode()); !errors.Is(err, codec.ErrCorrupt) || c != nil {
				t.Fatalf("LoadClient = %v, %v; want ErrCorrupt", c != nil, err)
			}
		})
	}
}

// A clock, dot counter or push ID at MaxUint64 makes an edit fail instead
// of wrapping around to a used value (v27). An edit that needs no dot still
// works with an exhausted dot counter.
func TestClientExhausted(t *testing.T) {
	own := must(t)(hub.NewClient(1).AddRecord(0, []byte("milk")))
	base := save{version: 1, replica: 1, time: 1, dots: 1, next: 1, x: own.Delta}
	tests := []struct {
		name      string
		edit      func(s *save)
		addFails  bool
		moveFails bool
	}{
		{"clock", func(s *save) { s.time = math.MaxUint64 }, true, true},
		{"dot counter", func(s *save) { s.dots = math.MaxUint64 }, true, false},
		{"push IDs", func(s *save) { s.next = math.MaxUint64 }, true, true},
		{"one below", func(s *save) { s.time, s.dots, s.next = math.MaxUint64-1, math.MaxUint64-1, math.MaxUint64-1 }, false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := base
			tt.edit(&s)
			c, err := hub.LoadClient(s.encode())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.AddRecord(0, nil); (err != nil) != tt.addFails {
				t.Fatalf("AddRecord: %v, want failure %v", err, tt.addFails)
			}
			if _, err := c.MoveRecord(0, 0); (err != nil) != tt.moveFails {
				t.Fatalf("MoveRecord: %v, want failure %v", err, tt.moveFails)
			}
		})
	}
}

// An Error message is returned as a *RemoteError. forbidden, too_large and
// corrupt reset the client; the other codes leave it for a reconnect, a
// logout or the deletion of the page (tech.md §22.9).
func TestClientReceiveError(t *testing.T) {
	for code := hub.Corrupt; code <= hub.Protocol; code++ {
		t.Run(code.String(), func(t *testing.T) {
			c, _ := newClientWith(t)
			before := c.Save()
			out, err := c.Receive(hub.Error{Code: code, Text: "why"})
			var re *hub.RemoteError
			if !errors.As(err, &re) || re.Code != code || re.Text != "why" || len(out) != 0 {
				t.Fatalf("Receive(Error) = %v, %v", out, err)
			}
			reset := code == hub.Forbidden || code == hub.TooLarge || code == hub.Corrupt
			if !reset {
				if !bytes.Equal(c.Save(), before) {
					t.Fatal("the error changed the client")
				}
				return
			}
			if c.PendingCount() != 0 || len(c.Records()) != 0 {
				t.Fatalf("after a reset: %d pending, records %v", c.PendingCount(), c.Records())
			}
			if m := c.Connect(); len(m) != 1 || !bytes.Equal(m[0].Encode(), hub.Hello{Replica: 1}.Encode()) {
				t.Fatalf("Connect after a reset = %v, want a Hello that never synced", m)
			}
			// The dot counter, clock and push IDs go on: no reuse.
			p := must(t)(c.AddRecord(0, []byte("again")))
			if d := decodeState(t, p.Delta); p.ID != 4 || d.MaxCounter(1) != 4 || d.MaxTime() != 4 {
				t.Fatalf("push %d with dot %d and time %d after the reset, want 4, 4, 4", p.ID, d.MaxCounter(1), d.MaxTime())
			}
		})
	}
	for _, e := range []*hub.RemoteError{{Code: hub.Auth}, {Code: hub.Auth, Text: "session ended"}} {
		if msg := e.Error(); !strings.Contains(msg, "auth") || !strings.Contains(msg, e.Text) {
			t.Fatalf("RemoteError%+v.Error() = %q, want the code and the text", *e, msg)
		}
	}
}

// Updates no server sends and messages the client never receives return an
// error wrapping codec.ErrCorrupt and change nothing.
func TestClientReceiveRejects(t *testing.T) {
	tests := []struct {
		name  string
		m     hub.Msg
		fresh bool // a client that never synced
	}{
		{"nil", nil, false},
		{"hello", hub.Hello{Replica: 1}, false},
		{"push", hub.Push{ID: 1, Delta: bottom}, false},
		{"pointer to an update", &hub.Update{Epoch: testEpoch, Delta: bottom}, false},
		{"update of epoch 0", hub.Update{Delta: bottom}, false},
		{"corrupt delta", hub.Update{Epoch: testEpoch, Delta: []byte{0}}, false},
		{"another epoch, not full", hub.Update{Epoch: testEpoch + 1, Seq: 9, Delta: bottom}, false},
		{"not full before the first sync", hub.Update{Epoch: testEpoch, Seq: 9, Delta: bottom}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, _ := newClientWith(t)
			if tt.fresh {
				c = hub.NewClient(1)
			}
			before := c.Save()
			if out, err := c.Receive(tt.m); !errors.Is(err, codec.ErrCorrupt) || len(out) != 0 {
				t.Fatalf("Receive = %v, %v; want ErrCorrupt", out, err)
			}
			if !bytes.Equal(c.Save(), before) {
				t.Fatal("a rejected message changed the client")
			}
		})
	}
}

// A PushAck drops its push from Pending and moves the position forward,
// never back; an unknown ID is ignored.
func TestClientPushAck(t *testing.T) {
	c, _ := newClientWith(t) // position 2, push 3 pending
	steps := []struct {
		ack     hub.PushAck
		pending int
		seq     uint64
	}{
		{hub.PushAck{ID: 9, Seq: 1}, 1, 2},
		{hub.PushAck{ID: 3, Seq: 0}, 0, 2},
		{hub.PushAck{ID: 3, Seq: 5}, 0, 5},
		{hub.PushAck{ID: 1, Seq: 4}, 0, 5},
	}
	for _, s := range steps {
		if out, err := c.Receive(s.ack); err != nil || len(out) != 0 {
			t.Fatalf("Receive(%+v) = %v, %v", s.ack, out, err)
		}
		if c.PendingCount() != s.pending || !bytes.Equal(c.Connect()[0].Encode(), hub.Hello{Replica: 1, Epoch: testEpoch, After: s.seq}.Encode()) {
			t.Fatalf("after %+v: %d pending, %+v; want %d pending at %d", s.ack, c.PendingCount(), c.Connect()[0], s.pending, s.seq)
		}
	}
	// Without an epoch a position means nothing: it stays 0.
	c.Reset()
	if _, err := c.Receive(hub.PushAck{ID: 3, Seq: 9}); err != nil {
		t.Fatal(err)
	}
	if h := c.Connect()[0]; !bytes.Equal(h.Encode(), hub.Hello{Replica: 1}.Encode()) {
		t.Fatalf("Connect after a reset and an ack = %+v, want a Hello that never synced", h)
	}
	if _, err := hub.LoadClient(c.Save()); err != nil {
		t.Fatalf("LoadClient after a reset and an ack: %v", err)
	}
}

// The rebase of tech.md §22.9: a full Update of another epoch replaces X
// with F ⊔ P, P the client's own elements and tombstones that F lacks;
// Pending becomes P alone, which the client pushes at once.
func TestClientRebase(t *testing.T) {
	a, b := hub.NewClient(1), hub.NewClient(2)
	p := hub.NewPage(testEpoch, roomy)
	old := p.Snapshot() // the backup: an empty page
	w := &world{t: t, page: p, oracle: listdoc.New(), entries: map[clock.ReplicaID][]*listdoc.State{}}
	w.nodes = []*node{{id: 1, c: a}, {id: 2, c: b}}
	w.edit(0, edit{kind: 0, v: []byte("milk")})
	w.edit(1, edit{kind: 0, v: []byte("tea")})
	w.drain()
	w.checkConverged()
	w.edit(1, edit{kind: 1}) // b deletes the first record, then a adds one offline
	w.drain()
	w.edit(0, edit{kind: 0, pos: 0.99, v: []byte("jam")})

	old.Epoch = testEpoch + 1
	restored, err := hub.LoadPage(old, roomy)
	if err != nil {
		t.Fatal(err)
	}
	u := restored.Hello(1, hub.Hello{Replica: 1, Epoch: testEpoch, After: 3})
	out, err := a.Receive(u)
	if err != nil || len(out) != 1 {
		t.Fatalf("Receive(full update of another epoch) = %v, %v; want one push", out, err)
	}
	push, ok := out[0].(hub.Push)
	if !ok || a.PendingCount() != 1 || push.ID != 3 {
		t.Fatalf("rebase returned %#v with %d pending, want push 3 alone", out[0], a.PendingCount())
	}
	// P holds a's own records and the tombstone of b's delete, nothing of b.
	pd := decodeState(t, push.Delta)
	if !pd.Leq(pd.Restrict(1)) || pd.Stats().Tombstones == 0 {
		t.Fatalf("P = %x holds elements of b or misses the tombstones", push.Delta)
	}
	saved := a.Save()
	if again, err := a.Receive(u); err != nil || len(again) != 0 || !bytes.Equal(a.Save(), saved) {
		t.Fatalf("the rebase update again = %v, %v, or a change", again, err)
	}
	w.restart(restored)
	w.drain()
	w.checkConverged()
}

// Whatever the server sends, the next local edit takes a dot and a time
// above every one of the client's replica in X (v27): a reused dot would
// carry two different writes.
func TestClientObservesOwnDots(t *testing.T) {
	c := hub.NewClient(1)
	d := listdoc.New()
	d.AddRecord(0, []byte("from a lost device"), clock.Dot{Replica: 1, Counter: 40}, clock.Lamport{Time: 30, Replica: 1})
	if _, err := c.Receive(hub.Update{Epoch: testEpoch, Seq: 1, Full: true, Delta: encState(d)}); err != nil {
		t.Fatal(err)
	}
	p := must(t)(c.EditField(c.Records()[0], "qty", []byte("1")))
	if got := decodeState(t, p.Delta); got.MaxCounter(1) != 41 || got.MaxTime() != 31 {
		t.Fatalf("edit after the update has dot %d and time %d, want 41 and 31", got.MaxCounter(1), got.MaxTime())
	}
}

// Synced is true exactly while the client has an epoch (tech.md §22.10
// v30): from the first full Update until a reset, and across Save and
// LoadClient. Edits and acks before the first Update leave it false.
func TestClientSynced(t *testing.T) {
	c := hub.NewClient(1)
	check := func(step string, want bool) {
		t.Helper()
		if c.Synced() != want {
			t.Fatalf("%s: Synced() = %v, want %v", step, c.Synced(), want)
		}
	}
	check("new client", false)
	must(t)(c.AddRecord(0, []byte("milk")))
	check("after an offline edit", false)
	if _, err := c.Receive(hub.PushAck{ID: 1, Seq: 4}); err != nil {
		t.Fatal(err)
	}
	check("after an ack before any update", false)
	if _, err := c.Receive(hub.Update{Epoch: testEpoch, Seq: 9, Delta: bottom}); err == nil {
		t.Fatal("a partial update before the first sync was accepted")
	}
	check("after a rejected update", false)
	if _, err := c.Receive(hub.Update{Epoch: testEpoch, Seq: 1, Full: true, Delta: bottom}); err != nil {
		t.Fatal(err)
	}
	check("after a full update", true)
	loaded, err := hub.LoadClient(c.Save())
	if err != nil || !loaded.Synced() {
		t.Fatalf("LoadClient of a synced client: Synced() = %v, %v", loaded != nil && loaded.Synced(), err)
	}
	if _, err := c.Receive(hub.Error{Code: hub.Internal}); err == nil {
		t.Fatal("Receive(Error) returned no error")
	}
	check("after internal, which keeps the client", true)
	if _, err := c.Receive(hub.Error{Code: hub.Forbidden}); err == nil {
		t.Fatal("Receive(Error) returned no error")
	}
	check("after forbidden, which resets", false)
	if _, err := c.Receive(hub.Update{Epoch: testEpoch, Seq: 2, Full: true, Delta: bottom}); err != nil {
		t.Fatal(err)
	}
	c.Reset()
	check("after Reset", false)
}
