package hub_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

var bottom = encState(listdoc.New())

// must returns the push of a client edit that must succeed:
// must(t)(c.AddRecord(0, v)).
func must(t tb) func(hub.Push, error) hub.Push {
	return func(p hub.Push, err error) hub.Push {
		t.Helper()
		if err != nil {
			t.Fatalf("client edit: %v", err)
		}
		return p
	}
}

// commit pushes m of device r at time now and expects a commit.
func commit(t *testing.T, p *hub.Page, now int64, r clock.ReplicaID, m hub.Push) *hub.Commit {
	t.Helper()
	ack, c, err := p.Push(now, r, m)
	if err != nil || c == nil || ack.ID != m.ID || ack.Seq == 0 {
		t.Fatalf("Push %d of %d = %+v, commit %v, %v; want a commit", m.ID, r, ack, c != nil, err)
	}
	return c
}

func joinAll(t *testing.T, deltas ...[]byte) []byte {
	t.Helper()
	s := listdoc.New()
	for _, d := range deltas {
		s.Join(decodeState(t, d))
	}
	return encState(s)
}

func TestNewPage(t *testing.T) {
	p := hub.NewPage(testEpoch, roomy)
	want := hub.Snapshot{Epoch: testEpoch, Seq: 0, Floor: 1, State: bottom, Log: []hub.Entry{}}
	if s := p.Snapshot(); !equalSnapshots(s, want) {
		t.Fatalf("Snapshot() = %+v, want %+v", s, want)
	}
	if !bytes.Equal(p.ValueBytes(), listdoc.New().ValueBytes()) {
		t.Fatalf("ValueBytes() = %x, want the empty list", p.ValueBytes())
	}
	defer func() {
		if recover() == nil {
			t.Fatal("NewPage(0) did not panic")
		}
	}()
	hub.NewPage(0, roomy)
}

// The cases of Hello{r, e, a} in tech.md §22.9, on a log of three entries
// from replicas 1, 2 and 1. A non-full reply joins the entries after a
// that did not come from r (BP, T23).
func TestHello(t *testing.T) {
	a, b := hub.NewClient(1), hub.NewClient(2)
	p := hub.NewPage(testEpoch, roomy)
	e1 := commit(t, p, 1, 1, must(t)(a.AddRecord(0, []byte("milk")))).Entry.Delta
	e2 := commit(t, p, 2, 2, must(t)(b.AddRecord(0, []byte("tea")))).Entry.Delta
	e3 := commit(t, p, 3, 1, must(t)(a.AddRecord(1, []byte("jam")))).Entry.Delta
	state := p.Snapshot().State
	tests := []struct {
		name  string
		r     clock.ReplicaID
		h     hub.Hello
		full  bool
		delta []byte
	}{
		{"never synced", 3, hub.Hello{Replica: 3}, true, state},
		{"another epoch", 1, hub.Hello{Replica: 1, Epoch: testEpoch + 1, After: 3}, true, state},
		{"ahead of the page", 2, hub.Hello{Replica: 2, Epoch: testEpoch, After: 4}, true, state},
		{"up to date", 1, hub.Hello{Replica: 1, Epoch: testEpoch, After: 3}, false, bottom},
		{"from 0, own entries left out", 1, hub.Hello{Replica: 1, Epoch: testEpoch}, false, e2},
		{"from 0, other replica", 2, hub.Hello{Replica: 2, Epoch: testEpoch}, false, joinAll(t, e1, e3)},
		{"from 0, a replica with no entries", 3, hub.Hello{Replica: 3, Epoch: testEpoch}, false, joinAll(t, e1, e2, e3)},
		{"after 1", 1, hub.Hello{Replica: 1, Epoch: testEpoch, After: 1}, false, e2},
		{"after 2, only own entries left", 1, hub.Hello{Replica: 1, Epoch: testEpoch, After: 2}, false, bottom},
		{"after 2, other replica", 2, hub.Hello{Replica: 2, Epoch: testEpoch, After: 2}, false, e3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u := p.Hello(tt.r, tt.h)
			want := hub.Update{Epoch: testEpoch, Seq: 3, Full: tt.full, Delta: tt.delta}
			if u.Epoch != want.Epoch || u.Seq != want.Seq || u.Full != want.Full || !bytes.Equal(u.Delta, want.Delta) {
				t.Fatalf("Hello = %+v, want %+v", u, want)
			}
		})
	}
}

// The steps of a push (tech.md §22.9): a new delta becomes log entry c+1
// and goes to the others as an Update; a known one is acknowledged with 0
// and commits nothing (T22); only the new part of a delta is logged.
func TestPush(t *testing.T) {
	a := hub.NewClient(1)
	p := hub.NewPage(testEpoch, roomy)
	add := must(t)(a.AddRecord(0, []byte("milk")))
	ack, c, err := p.Push(10, 1, add)
	if err != nil || ack != (hub.PushAck{ID: add.ID, Seq: 1}) || c == nil {
		t.Fatalf("Push = %+v, commit %v, %v", ack, c != nil, err)
	}
	snap := p.Snapshot()
	switch {
	case c.Entry.Seq != 1 || c.Entry.Origin != 1 || c.Entry.At != 10 || !bytes.Equal(c.Entry.Delta, add.Delta):
		t.Fatalf("Entry = %+v, want position 1 of replica 1 at 10 with the push", c.Entry)
	case !bytes.Equal(c.State, snap.State) || !bytes.Equal(c.State, add.Delta):
		t.Fatalf("State = %x, want the page state %x", c.State, snap.State)
	case c.Floor != 1:
		t.Fatalf("Floor = %d, want 1", c.Floor)
	case c.Update.Epoch != testEpoch || c.Update.Seq != 1 || c.Update.Full || !bytes.Equal(c.Update.Delta, add.Delta):
		t.Fatalf("Update = %+v, want the delta at position 1", c.Update)
	case !bytes.Equal(p.ValueBytes(), a.ValueBytes()):
		t.Fatalf("page value %x, client %x", p.ValueBytes(), a.ValueBytes())
	}

	for _, id := range []uint64{add.ID, 9} {
		if ack, c, err := p.Push(11, 1, hub.Push{ID: id, Delta: add.Delta}); err != nil || c != nil || ack != (hub.PushAck{ID: id}) {
			t.Fatalf("a re-sent push = %+v, commit %v, %v; want ack 0", ack, c != nil, err)
		}
	}
	if !equalSnapshots(snap, p.Snapshot()) {
		t.Fatal("a re-sent push changed the page")
	}

	edit := must(t)(a.EditField(a.Records()[0], "qty", []byte("2")))
	both := joinAll(t, add.Delta, edit.Delta)
	c = commit(t, p, 12, 1, hub.Push{ID: edit.ID, Delta: both})
	if !bytes.Equal(c.Entry.Delta, edit.Delta) || c.Entry.Seq != 2 {
		t.Fatalf("logged %x at %d, want only the new part %x at 2", c.Entry.Delta, c.Entry.Seq, edit.Delta)
	}
}

// A push that fails changes nothing, the log included.
func checkRejected(t *testing.T, p *hub.Page, r clock.ReplicaID, delta []byte, target error) {
	t.Helper()
	before := p.Snapshot()
	ack, c, err := p.Push(100, r, hub.Push{ID: 1, Delta: delta})
	if !errors.Is(err, target) || c != nil || ack != (hub.PushAck{}) {
		t.Fatalf("Push = %+v, commit %v, %v; want %v", ack, c != nil, err, target)
	}
	if !equalSnapshots(before, p.Snapshot()) {
		t.Fatal("a rejected push changed the page")
	}
}

func TestPushRejectsCorruptDelta(t *testing.T) {
	p := hub.NewPage(testEpoch, roomy)
	commit(t, p, 1, 1, must(t)(hub.NewClient(1).AddRecord(0, []byte("milk"))))
	for _, d := range [][]byte{nil, {0}, append(bytes.Clone(bottom), 0), bottom[:len(bottom)-1]} {
		checkRejected(t, p, 1, d, codec.ErrCorrupt)
	}
}

// T25: a push with elements of another replica is stored without them, so
// the real author's later elements with the same IDs and dots are not
// taken for known ones, and both clients converge.
func TestPushRestrict(t *testing.T) {
	a, b := hub.NewClient(1), hub.NewClient(2)
	p := hub.NewPage(testEpoch, roomy)
	// b forges the next record of a: a's first dot and Lamport time.
	forged := listdoc.New()
	forged.AddRecord(0, []byte("forged"), clock.Dot{Replica: 1, Counter: 1}, clock.Lamport{Time: 1, Replica: 1})
	if ack, c, err := p.Push(1, 2, hub.Push{ID: 1, Delta: encState(forged)}); err != nil || c != nil || ack.Seq != 0 {
		t.Fatalf("a push of only another's elements = %+v, commit %v, %v; want ack 0", ack, c != nil, err)
	}
	own := must(t)(b.AddRecord(0, []byte("tea")))
	forged.Join(decodeState(t, own.Delta))
	c := commit(t, p, 2, 2, hub.Push{ID: own.ID, Delta: encState(forged)})
	if !bytes.Equal(c.Entry.Delta, own.Delta) || !bytes.Equal(c.State, own.Delta) {
		t.Fatalf("stored %x, want only b's own record %x", c.Entry.Delta, own.Delta)
	}
	real := must(t)(a.AddRecord(0, []byte("milk")))
	commit(t, p, 3, 1, real)

	w := &world{t: t, page: p, oracle: listdoc.New(), entries: map[clock.ReplicaID][]*listdoc.State{}}
	w.nodes = []*node{{id: 1, c: a}, {id: 2, c: b}}
	w.oracle.Join(decodeState(t, own.Delta))
	w.oracle.Join(decodeState(t, real.Delta))
	w.drain()
	w.checkConverged()
}

// T25: a push whose Lamport time is more than MaxClockJump past the page's
// is corrupt; one exactly MaxClockJump past it is accepted.
func TestPushClockJump(t *testing.T) {
	p := hub.NewPage(testEpoch, roomy)
	c := hub.NewClient(1)
	commit(t, p, 1, 1, must(t)(c.AddRecord(0, []byte("milk")))) // page time 1
	jump := func(counter, time uint64) []byte {
		d := listdoc.New()
		d.AddRecord(0, []byte("late"), clock.Dot{Replica: 2, Counter: counter}, clock.Lamport{Time: time, Replica: 2})
		return encState(d)
	}
	checkRejected(t, p, 2, jump(1, 1+hub.MaxClockJump+1), codec.ErrCorrupt)
	commit(t, p, 2, 2, hub.Push{ID: 2, Delta: jump(2, 1+hub.MaxClockJump)})
	// A tombstone with a far time is a jump too: it moves every client's clock.
	far := listdoc.New()
	far.AddRecord(0, nil, clock.Dot{Replica: 3, Counter: 1}, clock.Lamport{Time: 3 * hub.MaxClockJump, Replica: 3})
	far.DeleteRecord(0)
	checkRejected(t, p, 2, encState(far.Restrict(0)), codec.ErrCorrupt)
}

// A push that would make the state larger than MaxPageBytes is rejected
// with ErrTooLarge; one that reaches the limit exactly is accepted.
func TestPushTooLarge(t *testing.T) {
	c := hub.NewClient(1)
	first := must(t)(c.AddRecord(0, []byte("milk")))
	second := must(t)(c.AddRecord(1, []byte("tea")))
	limit := len(joinAll(t, first.Delta, second.Delta))
	p := hub.NewPage(testEpoch, hub.Limits{MaxPageBytes: limit - 1, LogKeepBytes: 1 << 20, LogKeepMs: 1 << 40})
	commit(t, p, 1, 1, first)
	checkRejected(t, p, 1, second.Delta, hub.ErrTooLarge)
	p = hub.NewPage(testEpoch, hub.Limits{MaxPageBytes: limit, LogKeepBytes: 1 << 20, LogKeepMs: 1 << 40})
	commit(t, p, 1, 1, first)
	commit(t, p, 2, 1, second)
}

// A device can put its own dot under a second key: Diff compares dots per
// key, and the Join would leave a state the OR-Map decoder rejects, so the
// page could never be loaded again. Push rejects it as corrupt (v27).
func TestPushRejectsDotOnTwoKeys(t *testing.T) {
	p := hub.NewPage(testEpoch, roomy)
	commit(t, p, 1, 1, must(t)(hub.NewClient(1).AddRecord(0, []byte("milk")))) // dot (1, 1) on r1.1/name
	d := listdoc.New()
	d.AddRecord(0, []byte("tea"), clock.Dot{Replica: 1, Counter: 2}, clock.Lamport{Time: 10, Replica: 1})
	if _, err := d.EditField("r1.2", "qty", []byte("2"), clock.Dot{Replica: 1, Counter: 1}, clock.Lamport{Time: 11, Replica: 1}); err != nil {
		t.Fatal(err)
	}
	checkRejected(t, p, 1, encState(d), codec.ErrCorrupt)
	if _, err := hub.LoadPage(p.Snapshot(), roomy); err != nil {
		t.Fatalf("LoadPage after the rejected push: %v", err)
	}
}

// Truncation (tech.md §22.9): after every commit the oldest entries go while
// the log is over LogKeepBytes or its oldest entry is over LogKeepMs old;
// Floor is the oldest kept position, or c+1.
func TestTruncation(t *testing.T) {
	c := hub.NewClient(1)
	// Names of one length give entries of one size.
	pushes := []hub.Push{
		must(t)(c.AddRecord(0, []byte("one"))),
		must(t)(c.AddRecord(1, []byte("two"))),
		must(t)(c.AddRecord(2, []byte("six"))),
	}
	sizes := []int{len(pushes[0].Delta), len(pushes[1].Delta), len(pushes[2].Delta)}
	if sizes[0] != sizes[1] || sizes[1] != sizes[2] {
		t.Fatalf("entry sizes %v differ", sizes)
	}
	tests := []struct {
		name   string
		l      hub.Limits
		at     []int64
		floors []uint64 // Commit.Floor after each push
	}{
		{"keep everything", roomy, []int64{0, 1, 2}, []uint64{1, 1, 1}},
		{"keep nothing", hub.Limits{MaxPageBytes: 1 << 20, LogKeepMs: 1 << 40}, []int64{0, 1, 2}, []uint64{2, 3, 4}},
		{"keep two entries by bytes", hub.Limits{MaxPageBytes: 1 << 20, LogKeepBytes: sizes[1] + sizes[2], LogKeepMs: 1 << 40}, []int64{0, 1, 2}, []uint64{1, 1, 2}},
		{"just under the bytes of one", hub.Limits{MaxPageBytes: 1 << 20, LogKeepBytes: sizes[0] - 1, LogKeepMs: 1 << 40}, []int64{0, 1, 2}, []uint64{2, 3, 4}},
		{"by age", hub.Limits{MaxPageBytes: 1 << 20, LogKeepBytes: 1 << 20, LogKeepMs: 10}, []int64{0, 10, 21}, []uint64{1, 1, 3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := hub.NewPage(testEpoch, tt.l)
			for i, m := range pushes {
				if got := commit(t, p, tt.at[i], 1, m).Floor; got != tt.floors[i] {
					t.Fatalf("Floor after push %d = %d, want %d", i+1, got, tt.floors[i])
				}
			}
			s := p.Snapshot()
			if s.Floor != tt.floors[2] || uint64(len(s.Log)) != 4-s.Floor {
				t.Fatalf("Snapshot Floor %d with %d entries, want Floor %d and the entries up to 3", s.Floor, len(s.Log), tt.floors[2])
			}
			for i, e := range s.Log {
				if want := pushes[s.Floor-1+uint64(i)].Delta; !bytes.Equal(e.Delta, want) {
					t.Fatalf("kept entry %d = %x, want %x", e.Seq, e.Delta, want)
				}
			}
		})
	}
}

// T24: a client whose position is below Floor receives the full state and
// converges; one at Floor-1 still gets the log.
func TestT24ClientBelowFloor(t *testing.T) {
	a, b := hub.NewClient(1), hub.NewClient(2)
	p := hub.NewPage(testEpoch, hub.Limits{MaxPageBytes: 1 << 20, LogKeepBytes: 1 << 20, LogKeepMs: 10})
	commit(t, p, 0, 1, must(t)(a.AddRecord(0, []byte("milk"))))
	if _, err := b.Receive(p.Hello(2, hub.Hello{Replica: 2})); err != nil {
		t.Fatal(err)
	}
	commit(t, p, 5, 1, must(t)(a.AddRecord(1, []byte("tea"))))
	commit(t, p, 30, 1, must(t)(a.AddRecord(2, []byte("jam")))) // drops 1 and 2: Floor 3
	if u := p.Hello(2, hub.Hello{Replica: 2, Epoch: testEpoch, After: 1}); !u.Full || u.Seq != 3 {
		t.Fatalf("Hello after 1 with Floor 3 = %+v, want the full state", u)
	} else if _, err := b.Receive(u); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b.ValueBytes(), p.ValueBytes()) || !bytes.Equal(b.ValueBytes(), a.ValueBytes()) {
		t.Fatalf("client %x, page %x, author %x", b.ValueBytes(), p.ValueBytes(), a.ValueBytes())
	}
	if u := p.Hello(2, hub.Hello{Replica: 2, Epoch: testEpoch, After: 2}); u.Full {
		t.Fatalf("Hello after 2 with Floor 3 = %+v, want the log", u)
	}
}

// LoadPage restores exactly what Snapshot stored: the same snapshot, value
// and replies, and the same commits for the same pushes.
func TestLoadPage(t *testing.T) {
	a, b := hub.NewClient(1), hub.NewClient(2)
	l := hub.Limits{MaxPageBytes: 1 << 20, LogKeepBytes: 1 << 20, LogKeepMs: 10}
	p := hub.NewPage(testEpoch, l)
	commit(t, p, 0, 1, must(t)(a.AddRecord(0, []byte("milk"))))
	commit(t, p, 20, 2, must(t)(b.AddRecord(0, []byte("tea"))))
	commit(t, p, 25, 1, must(t)(a.DeleteRecord(0)))
	q, err := hub.LoadPage(p.Snapshot(), l)
	if err != nil {
		t.Fatalf("LoadPage: %v", err)
	}
	if !equalSnapshots(p.Snapshot(), q.Snapshot()) || !bytes.Equal(p.ValueBytes(), q.ValueBytes()) {
		t.Fatal("the loaded page differs")
	}
	for _, h := range []hub.Hello{{Replica: 1, Epoch: testEpoch, After: 1}, {Replica: 2, Epoch: testEpoch, After: 2}, {Replica: 3}} {
		if x, y := p.Hello(h.Replica, h), q.Hello(h.Replica, h); !bytes.Equal(x.Encode(), y.Encode()) {
			t.Fatalf("Hello(%+v) = %+v and %+v after loading", h, x, y)
		}
	}
	m := must(t)(b.EditField(b.Records()[0], "note", []byte("green")))
	x, y := commit(t, p, 40, 2, m), commit(t, q, 40, 2, m)
	if !bytes.Equal(x.State, y.State) || x.Floor != y.Floor || !bytes.Equal(x.Update.Encode(), y.Update.Encode()) {
		t.Fatal("the loaded page commits differently")
	}
}

func TestLoadPageRejects(t *testing.T) {
	a := hub.NewClient(1)
	p := hub.NewPage(testEpoch, roomy)
	e1 := commit(t, p, 1, 1, must(t)(a.AddRecord(0, []byte("milk")))).Entry
	e2 := commit(t, p, 2, 1, must(t)(a.AddRecord(1, []byte("tea")))).Entry
	good := p.Snapshot()
	other := must(t)(hub.NewClient(2).AddRecord(0, []byte("jam")))
	tests := []struct {
		name string
		edit func(s *hub.Snapshot)
	}{
		{"epoch 0", func(s *hub.Snapshot) { s.Epoch = 0 }},
		{"floor 0", func(s *hub.Snapshot) { s.Floor = 0 }},
		{"floor above seq+1", func(s *hub.Snapshot) { s.Floor, s.Log = 4, nil }},
		{"an entry missing", func(s *hub.Snapshot) { s.Log = s.Log[1:] }},
		{"an entry too many", func(s *hub.Snapshot) { s.Floor = 2 }},
		{"entries out of order", func(s *hub.Snapshot) { s.Log = []hub.Entry{e2, e1} }},
		{"entry at the wrong position", func(s *hub.Snapshot) { s.Log[1].Seq = 3 }},
		{"entry of replica 0", func(s *hub.Snapshot) { s.Log[0].Origin = 0 }},
		{"corrupt entry", func(s *hub.Snapshot) { s.Log[0].Delta = []byte{0} }},
		{"entry not in the state", func(s *hub.Snapshot) { s.Log[0].Delta = other.Delta }},
		{"corrupt state", func(s *hub.Snapshot) { s.State = append(s.State, 0) }},
		{"state without the entries", func(s *hub.Snapshot) { s.State = bottom }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := p.Snapshot()
			tt.edit(&s)
			if q, err := hub.LoadPage(s, roomy); !errors.Is(err, codec.ErrCorrupt) || q != nil {
				t.Fatalf("LoadPage = %v, %v; want ErrCorrupt", q != nil, err)
			}
		})
	}
	if _, err := hub.LoadPage(good, roomy); err != nil {
		t.Fatalf("LoadPage of the unchanged snapshot: %v", err)
	}
	empty := hub.Snapshot{Epoch: 1, Seq: 5, Floor: 6, State: good.State}
	if _, err := hub.LoadPage(empty, roomy); err != nil {
		t.Fatalf("LoadPage of a truncated empty log: %v", err)
	}
}

// Snapshots, commits and replies share no bytes with the page.
func TestPageSharesNothing(t *testing.T) {
	a := hub.NewClient(1)
	p := hub.NewPage(testEpoch, roomy)
	add := must(t)(a.AddRecord(0, []byte("milk")))
	c := commit(t, p, 1, 1, add)
	before := p.Snapshot()
	s := p.Snapshot()
	u := p.Hello(2, hub.Hello{Replica: 2})
	for _, b := range [][]byte{add.Delta, c.State, c.Entry.Delta, c.Update.Delta, s.State, s.Log[0].Delta, u.Delta} {
		for i := range b {
			b[i] = 0xff
		}
	}
	if !equalSnapshots(before, p.Snapshot()) {
		t.Fatal("a change of returned bytes changed the page")
	}
	q, err := hub.LoadPage(before, roomy)
	if err != nil {
		t.Fatal(err)
	}
	loaded := q.Snapshot()
	before.State[0], before.Log[0].Delta[0] = 0xff, 0xff
	if !equalSnapshots(loaded, q.Snapshot()) {
		t.Fatal("LoadPage keeps the bytes of its snapshot")
	}
}
