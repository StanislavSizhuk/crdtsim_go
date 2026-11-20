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

type tb interface {
	Helper()
	Fatalf(format string, args ...any)
}

const testEpoch = 7

var roomy = hub.Limits{MaxPageBytes: 1 << 20, LogKeepBytes: 1 << 20, LogKeepMs: 1 << 40}

var fields = []string{"name", "note", "qty", "status"}

type node struct {
	id     clock.ReplicaID
	c      *hub.Client
	online bool
	hello  bool
	up     [][]byte
	down   [][]byte
}

type world struct {
	t       tb
	page    *hub.Page
	now     int64
	nodes   []*node
	oracle  *listdoc.State
	entries map[clock.ReplicaID][]*listdoc.State
	dup     bool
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

func (w *world) disconnect(i int) {
	w.drop(w.nodes[i])
}

func (w *world) drop(n *node) {
	n.online, n.hello, n.up, n.down = false, false, nil, nil
}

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

type edit struct {
	kind    int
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
