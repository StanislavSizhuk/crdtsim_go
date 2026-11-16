package hub_test

import (
	"bytes"
	"errors"
	"slices"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

// tb is the part of testing.TB and rapid.T the harness uses.
type tb interface {
	Helper()
	Fatalf(format string, args ...any)
}

const testEpoch = 7

// roomy limits never truncate the log or reject a push for its size.
var roomy = hub.Limits{MaxPageBytes: 1 << 20, LogKeepBytes: 1 << 20, LogKeepMs: 1 << 40}

var fields = []string{"name", "note", "qty", "status"}

// node is one client and its connection. Both directions are FIFO, as the
// connection's reader and writer are (tech.md §22.2), and every message
// travels encoded.
type node struct {
	id     clock.ReplicaID
	c      *hub.Client
	online bool
	hello  bool     // the server has answered its Hello
	up     [][]byte // client → server, in flight
	down   [][]byte // server → client, in flight
}

// world is a server with one page and its clients. It handles messages the
// way the page actor does (tech.md §22.9): Hello gets one Update; a push
// gets its PushAck, and a commit goes to every other connection that has
// finished Hello. The oracle is the join of every local delta (T21).
type world struct {
	t      tb
	page   *hub.Page
	now    int64
	nodes  []*node
	oracle *listdoc.State
	// entries holds the accepted log entries of this epoch by origin. They
	// are pairwise disjoint, since each is the part of a push that X lacked,
	// so an Update to a replica shares nothing with that replica's entries
	// unless it carries one of them (T23).
	entries map[clock.ReplicaID][]*listdoc.State
	// dup delivers every message twice in a row and checks that the second
	// copy changes nothing (T22).
	dup bool
	// hostile lets a push fail: the server then sends Error and closes the
	// connection, as it does for a client it cannot trust (T25).
	hostile bool
}

func newWorld(t tb, clients int, l hub.Limits) *world {
	w := &world{t: t, page: hub.NewPage(testEpoch, l), oracle: listdoc.New(), entries: map[clock.ReplicaID][]*listdoc.State{}}
	for i := range clients {
		id := clock.ReplicaID(i + 1)
		w.nodes = append(w.nodes, &node{id: id, c: hub.NewClient(id)})
	}
	return w
}

func decodeState(t tb, b []byte) *listdoc.State {
	t.Helper()
	s := listdoc.New()
	if err := s.UnmarshalBinary(b); err != nil {
		t.Fatalf("decode a ListDoc state: %v", err)
	}
	return s
}

func encState(s *listdoc.State) []byte {
	b, _ := s.MarshalBinary()
	return b
}

func decodeMsg(t tb, b []byte) hub.Msg {
	t.Helper()
	m, err := hub.DecodeMsg(b)
	if err != nil {
		t.Fatalf("DecodeMsg(%x): %v", b, err)
	}
	return m
}

// connect opens a connection of client i, which sends Hello and its
// pending pushes.
func (w *world) connect(i int) {
	n := w.nodes[i]
	if n.online {
		return
	}
	n.online, n.hello = true, false
	for _, m := range n.c.Connect() {
		n.up = append(n.up, m.Encode())
	}
}

// disconnect closes the connection of client i; messages in flight are lost
// both ways.
func (w *world) disconnect(i int) {
	w.drop(w.nodes[i])
}

func (w *world) drop(n *node) {
	n.online, n.hello, n.up, n.down = false, false, nil, nil
}

// restart replaces the page, as a server restart after a restore does: every
// connection is lost, and the log of the new page holds the entries of its
// epoch.
func (w *world) restart(p *hub.Page) {
	for i := range w.nodes {
		w.disconnect(i)
	}
	w.page = p
	w.entries = map[clock.ReplicaID][]*listdoc.State{}
	for _, e := range p.Snapshot().Log {
		w.entries[e.Origin] = append(w.entries[e.Origin], decodeState(w.t, e.Delta))
	}
}

// edit is one random local edit, drawn once. Positions are fractions of the
// record list, so the edit applies to any list that is not empty.
type edit struct {
	kind    int // 0 add, 1 delete, 2 edit a field, 3 move
	pos, to float64
	field   string
	v       []byte
}

func genEdit(t *rapid.T) edit {
	return edit{
		kind:  rapid.IntRange(0, 3).Draw(t, "edit kind"),
		pos:   rapid.Float64Range(0, 0.999).Draw(t, "edit pos"),
		to:    rapid.Float64Range(0, 0.999).Draw(t, "edit to"),
		field: rapid.SampledFrom(fields).Draw(t, "edit field"),
		v:     rapid.SliceOfN(rapid.Byte(), 0, 3).Draw(t, "edit value"),
	}
}

// apply runs e on client c. It returns false for an edit of an empty list,
// which does not apply.
func (e edit) apply(t tb, c *hub.Client) (hub.Push, bool) {
	t.Helper()
	recs := c.Records()
	n := len(recs)
	var p hub.Push
	var err error
	switch {
	case e.kind == 0:
		p, err = c.AddRecord(int(e.pos*float64(n+1)), e.v)
	case n == 0:
		return hub.Push{}, false
	case e.kind == 1:
		p, err = c.DeleteRecord(int(e.pos * float64(n)))
	case e.kind == 2:
		p, err = c.EditField(recs[int(e.pos*float64(n))], e.field, e.v)
	default:
		p, err = c.MoveRecord(int(e.pos*float64(n)), int(e.to*float64(n)))
	}
	if err != nil {
		t.Fatalf("edit %+v: %v", e, err)
	}
	return p, true
}

// edit runs e on client i, adds its delta to the oracle and sends it if the
// client is connected.
func (w *world) edit(i int, e edit) {
	n := w.nodes[i]
	p, ok := e.apply(w.t, n.c)
	if !ok {
		return
	}
	w.oracle.Join(decodeState(w.t, p.Delta))
	if n.online {
		n.up = append(n.up, p.Encode())
	}
}

// send queues m to client n. A non-full Update must carry nothing of a log
// entry that came from n (BP, T23).
func (w *world) send(n *node, m hub.Msg) {
	w.t.Helper()
	if u, ok := m.(hub.Update); ok && !u.Full {
		d := decodeState(w.t, u.Delta)
		for _, e := range w.entries[n.id] {
			if !bytes.Equal(encState(e.Diff(d)), encState(e)) {
				w.t.Fatalf("T23: update %d to replica %d carries a log entry of its own", u.Seq, n.id)
			}
		}
	}
	n.down = append(n.down, m.Encode())
}

// toServer handles the oldest message of client i at the server. It
// returns false if there is none.
func (w *world) toServer(i int) bool {
	w.t.Helper()
	n := w.nodes[i]
	if len(n.up) == 0 {
		return false
	}
	b := n.up[0]
	n.up = n.up[1:]
	w.now++
	switch m := decodeMsg(w.t, b).(type) {
	case hub.Hello:
		if n.hello || m.Replica != n.id {
			w.t.Fatalf("client %d sent %+v after Hello %v", n.id, m, n.hello)
		}
		w.send(n, w.page.Hello(n.id, m))
		n.hello = true
	case hub.Push:
		if !n.hello {
			w.t.Fatalf("client %d pushed before Hello", n.id)
		}
		w.push(n, m)
		if w.dup {
			before := w.page.Snapshot()
			ack, c, err := w.page.Push(w.now, n.id, m)
			if err != nil || c != nil || ack != (hub.PushAck{ID: m.ID}) || !equalSnapshots(before, w.page.Snapshot()) {
				w.t.Fatalf("T22: a re-sent push %d gave %+v, commit %v, error %v, or changed the page", m.ID, ack, c != nil, err)
			}
			w.send(n, ack)
		}
	default:
		w.t.Fatalf("client %d sent a %v message", n.id, m.Kind())
	}
	return true
}

func (w *world) push(n *node, m hub.Push) {
	w.t.Helper()
	ack, c, err := w.page.Push(w.now, n.id, m)
	if err != nil {
		if !w.hostile {
			w.t.Fatalf("Push %d of client %d: %v", m.ID, n.id, err)
		}
		code := hub.Corrupt
		if errors.Is(err, hub.ErrTooLarge) {
			code = hub.TooLarge
		}
		// The Error is the last message of the connection.
		w.drop(n)
		var re *hub.RemoteError
		if _, err := n.c.Receive(hub.Error{Code: code}); !errors.As(err, &re) || re.Code != code {
			w.t.Fatalf("client %d: Receive(Error %v) = %v", n.id, code, err)
		}
		return
	}
	w.send(n, ack)
	if c == nil {
		if ack.Seq != 0 {
			w.t.Fatalf("push %d acknowledged at %d without a commit", m.ID, ack.Seq)
		}
		return
	}
	if c.Entry.Origin != n.id || c.Entry.Seq != ack.Seq || c.Update.Seq != ack.Seq || c.Update.Full ||
		!bytes.Equal(c.Update.Delta, c.Entry.Delta) || c.Entry.At != w.now {
		w.t.Fatalf("commit %+v does not match push %d of client %d acknowledged at %d", c.Entry, m.ID, n.id, ack.Seq)
	}
	w.entries[n.id] = append(w.entries[n.id], decodeState(w.t, c.Entry.Delta))
	for _, o := range w.nodes {
		if o != n && o.online && o.hello {
			w.send(o, c.Update)
		}
	}
}

// toClient delivers the oldest message to client i. It returns false if
// there is none.
func (w *world) toClient(i int) bool {
	w.t.Helper()
	n := w.nodes[i]
	if len(n.down) == 0 {
		return false
	}
	m := decodeMsg(w.t, n.down[0])
	n.down = n.down[1:]
	out, err := n.c.Receive(m)
	if err != nil {
		w.t.Fatalf("client %d: Receive(%v): %v", n.id, m.Kind(), err)
	}
	for _, o := range out {
		n.up = append(n.up, o.Encode())
	}
	if w.dup {
		saved := n.c.Save()
		again, err := n.c.Receive(m)
		if err != nil || len(again) != 0 || !bytes.Equal(n.c.Save(), saved) {
			w.t.Fatalf("T22: client %d received a %v message again: %d messages, error %v, or a change", n.id, m.Kind(), len(again), err)
		}
	}
	return true
}

// drain connects every client and delivers messages until none is left.
func (w *world) drain() {
	w.t.Helper()
	for i := range w.nodes {
		w.connect(i)
	}
	for moved := true; moved; {
		moved = false
		for i := range w.nodes {
			moved = w.toServer(i) || moved
			moved = w.toClient(i) || moved
		}
	}
}

// checkConverged checks T21: every client's value equals the page's and the
// oracle's, and nothing is pending.
func (w *world) checkConverged() {
	w.t.Helper()
	want := w.oracle.ValueBytes()
	if got := w.page.ValueBytes(); !bytes.Equal(got, want) {
		w.t.Fatalf("page value %x, oracle %x", got, want)
	}
	for _, n := range w.nodes {
		if got := n.c.ValueBytes(); !bytes.Equal(got, want) {
			w.t.Fatalf("client %d value %x, oracle %x", n.id, got, want)
		}
		if n.c.PendingCount() != 0 {
			w.t.Fatalf("client %d has %d pending pushes after the drain", n.id, n.c.PendingCount())
		}
	}
}

// actions are the random steps of T21: edits, connects, disconnects,
// message deliveries in either direction and the passing of time.
func (w *world) actions() map[string]func(*rapid.T) {
	pick := func(t *rapid.T) int { return rapid.IntRange(0, len(w.nodes)-1).Draw(t, "client") }
	return map[string]func(*rapid.T){
		"edit":       func(t *rapid.T) { w.edit(pick(t), genEdit(t)) },
		"connect":    func(t *rapid.T) { w.connect(pick(t)) },
		"disconnect": func(t *rapid.T) { w.disconnect(pick(t)) },
		"to server":  func(t *rapid.T) { w.toServer(pick(t)) },
		"to client":  func(t *rapid.T) { w.toClient(pick(t)) },
		"wait":       func(t *rapid.T) { w.now += rapid.Int64Range(1, 50).Draw(t, "ms") },
	}
}

// genLimits draws limits that often truncate the log, so clients fall
// behind Floor and receive the full state (T24).
func genLimits(t *rapid.T) hub.Limits {
	return hub.Limits{
		MaxPageBytes: 1 << 20,
		LogKeepBytes: rapid.SampledFrom([]int{0, 40, 200, 1 << 20}).Draw(t, "log keep bytes"),
		LogKeepMs:    rapid.SampledFrom([]int64{0, 20, 1 << 40}).Draw(t, "log keep ms"),
	}
}

func equalSnapshots(a, b hub.Snapshot) bool {
	return a.Epoch == b.Epoch && a.Seq == b.Seq && a.Floor == b.Floor && bytes.Equal(a.State, b.State) &&
		slices.EqualFunc(a.Log, b.Log, func(x, y hub.Entry) bool {
			return x.Seq == y.Seq && x.Origin == y.Origin && x.At == y.At && bytes.Equal(x.Delta, y.Delta)
		})
}
