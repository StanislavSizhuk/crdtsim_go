package hub

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
)

// ErrIndex is returned by a client mutator for a record position out of
// range. Positions come from the UI, so they are an error, never a panic.
var ErrIndex = errors.New("record index out of range")

// errExhausted is returned instead of wrapping a clock, dot counter or push
// ID around: a wrapped value would collide with one already used.
var errExhausted = errors.New("exhausted")

// RemoteError is returned by Client.Receive for an Error message of the
// server, which closes the connection right after it.
type RemoteError struct {
	Code ErrCode
	Text string
}

// Error describes the code and the server's text.
func (e *RemoteError) Error() string {
	if e.Text == "" {
		return "hub: server error " + e.Code.String()
	}
	return "hub: server error " + e.Code.String() + ": " + e.Text
}

// pendingPush is a local delta the server has not acknowledged yet.
type pendingPush struct {
	id    uint64
	delta []byte
}

// saveVersion is the first byte of Client.Save.
const saveVersion = 1

// Client is the browser side of one page (tech.md §22.9): its replica, the
// epoch and log position of its last sync, the state X, the Lamport clock,
// the dot counter, the local deltas not yet acknowledged and the next push
// ID. Client is not safe for concurrent use.
type Client struct {
	replica clock.ReplicaID
	epoch   uint64
	seq     uint64
	x       *listdoc.State
	clock   *clock.LamportClock
	dots    uint64
	pending []pendingPush // ascending id
	nextID  uint64
}

// NewClient returns a client of device self that has never synced. self
// comes from the server (/api/devices) and is never 0, the relay; NewClient
// panics on 0.
func NewClient(self clock.ReplicaID) *Client {
	if self == 0 {
		panic("hub: NewClient of replica 0, the relay")
	}
	return &Client{replica: self, x: listdoc.New(), clock: clock.NewLamportClock(self), nextID: 1}
}

// Save returns the canonical encoding of the whole client: version 1,
// Replica, Epoch, Seq, clock time, dot counter, NextPushID, X as bytes, and
// Pending as a collection of (ID, Delta bytes) by ascending ID.
func (c *Client) Save() []byte {
	var w codec.Writer
	w.Byte(saveVersion)
	w.Uvarint(uint64(c.replica))
	w.Uvarint(c.epoch)
	w.Uvarint(c.seq)
	w.Uvarint(c.clock.Time())
	w.Uvarint(c.dots)
	w.Uvarint(c.nextID)
	w.Bytes(encode(c.x))
	w.Count(len(c.pending))
	for _, p := range c.pending {
		w.Uvarint(p.id)
		w.Bytes(p.delta)
	}
	return w.Data()
}

// LoadClient restores a client from Save. It accepts only a state some
// history reaches (tech.md §22.9, v27), so that the loaded client can edit
// without reusing an ID or a dot: besides canonical bytes, Replica ≥ 1,
// Seq 0 while Epoch is 0, NextPushID ≥ 1, pending IDs ≥ 1, strictly
// ascending and below NextPushID, X and every pending delta strictly
// decoded, the clock not below X.MaxTime(), the dot counter not below the
// client's own dots in X, and every pending delta a non-bottom part of X
// that holds only elements of this replica. Every error wraps
// codec.ErrCorrupt.
func LoadClient(saved []byte) (*Client, error) {
	r := codec.NewReader(saved)
	if v := r.Byte(); r.Err() == nil && v != saveVersion {
		r.Fail("client save version %d, want %d", v, saveVersion)
	}
	c := &Client{replica: r.ReplicaID(), epoch: r.Uvarint(), seq: r.Uvarint()}
	t, dots, next := r.Uvarint(), r.Uvarint(), r.Uvarint()
	xb := r.Bytes()
	n := r.Count(2) // an ID and a length byte at least
	pending := make([]pendingPush, 0, n)
	for i := 0; i < n && r.Err() == nil; i++ {
		p := pendingPush{id: r.Uvarint(), delta: r.Bytes()}
		switch {
		case r.Err() != nil:
		case p.id == 0:
			r.Fail("pending push ID 0")
		case i > 0 && p.id <= pending[i-1].id:
			r.Fail("pending push IDs not strictly ascending")
		}
		pending = append(pending, p)
	}
	switch {
	case r.Err() != nil:
	case c.replica == 0:
		r.Fail("client of replica 0, the relay")
	case c.epoch == 0 && c.seq != 0:
		r.Fail("log position %d without an epoch", c.seq)
	case next == 0:
		r.Fail("next push ID 0")
	case n > 0 && pending[n-1].id >= next:
		r.Fail("pending push ID %d not below the next push ID %d", pending[n-1].id, next)
	}
	if err := r.Finish(); err != nil {
		return nil, fmt.Errorf("hub: load client: %w", err)
	}
	fail := func(format string, args ...any) (*Client, error) {
		return nil, fmt.Errorf("hub: load client: %s: %w", fmt.Sprintf(format, args...), codec.ErrCorrupt)
	}
	c.x = listdoc.New()
	if err := c.x.UnmarshalBinary(xb); err != nil {
		return nil, fmt.Errorf("hub: load client state: %w", err)
	}
	if t < c.x.MaxTime() {
		return fail("clock time %d below the state's %d", t, c.x.MaxTime())
	}
	if own := c.x.MaxCounter(c.replica); dots < own {
		return fail("dot counter %d below the replica's dot %d", dots, own)
	}
	bottom := listdoc.New()
	for _, p := range pending {
		d := listdoc.New()
		if err := d.UnmarshalBinary(p.delta); err != nil {
			return nil, fmt.Errorf("hub: load client pending push %d: %w", p.id, err)
		}
		switch {
		case d.Leq(bottom):
			return fail("pending push %d is empty", p.id)
		case !d.Leq(c.x):
			return fail("pending push %d is not part of the state", p.id)
		case !d.Leq(d.Restrict(c.replica)):
			return fail("pending push %d holds elements of another replica", p.id)
		}
	}
	c.clock = clock.NewLamportClock(c.replica)
	c.clock.Observe(t)
	c.dots, c.nextID, c.pending = dots, next, pending
	return c, nil
}

// Connect returns the messages that open a connection: Hello with the epoch
// and position of the last sync, then every pending push in ID order.
// Sending a push again is safe: the page ignores what it already has.
func (c *Client) Connect() []Msg {
	out := []Msg{Hello{Replica: c.replica, Epoch: c.epoch, After: c.seq}}
	for _, p := range c.pending {
		out = append(out, Push{ID: p.id, Delta: bytes.Clone(p.delta)})
	}
	return out
}

// Receive handles one message of the server and returns the messages to
// send back. An Update of the client's epoch, or any Update while the client
// has never synced (epoch 0), is joined into X, Diff first, so no input can
// make the Join panic. A full Update of another epoch means the server was
// restored from a backup: the client rebases onto it, keeps its own
// elements, and returns them as one push. A PushAck drops its push from
// Pending. An Error returns a *RemoteError; for forbidden, too_large and
// corrupt the client has reset itself first.
//
// An Update with epoch 0, with a delta that does not decode, or without Full
// while it is not of the client's epoch (also while the client has none)
// returns an error wrapping codec.ErrCorrupt and changes nothing; so does a
// message the client never receives.
func (c *Client) Receive(m Msg) ([]Msg, error) {
	switch m := m.(type) {
	case Update:
		return c.update(m)
	case PushAck:
		c.ack(m)
		return nil, nil
	case Error:
		switch m.Code {
		case Forbidden, TooLarge, Corrupt:
			c.Reset()
		}
		return nil, &RemoteError{Code: m.Code, Text: m.Text}
	case nil:
		return nil, fmt.Errorf("hub: client received no message: %w", codec.ErrCorrupt)
	default:
		return nil, fmt.Errorf("hub: client received a %v message: %w", m.Kind(), codec.ErrCorrupt)
	}
}

func (c *Client) update(u Update) ([]Msg, error) {
	switch {
	case u.Epoch == 0:
		return nil, fmt.Errorf("hub: update of epoch 0: %w", codec.ErrCorrupt)
	case !u.Full && u.Epoch != c.epoch:
		// The answer to a Hello of another epoch, or of a client that never
		// synced, is always full; anything else is left from an older
		// connection, and joining it would pass a part for the whole.
		return nil, fmt.Errorf("hub: update %d of epoch %d at epoch %d is not full: %w", u.Seq, u.Epoch, c.epoch, codec.ErrCorrupt)
	}
	d := listdoc.New()
	if err := d.UnmarshalBinary(u.Delta); err != nil {
		return nil, fmt.Errorf("hub: update %d: %w", u.Seq, err)
	}
	if c.epoch == 0 || u.Epoch == c.epoch {
		c.x.Join(d.Diff(c.x))
		c.epoch, c.seq = u.Epoch, u.Seq
		c.observe()
		return nil, nil
	}
	// Rebase: F = d, P = X.Restrict(Replica).Diff(F), X = F ⊔ P. The client
	// keeps its own elements and drops those of others that the server lost;
	// their authors bring them back when they reconnect.
	p := c.x.Restrict(c.replica).Diff(d)
	var out []Msg
	var pending []pendingPush
	if !p.Leq(listdoc.New()) {
		if c.nextID == math.MaxUint64 {
			return nil, fmt.Errorf("hub: rebase: push IDs %w", errExhausted)
		}
		raw := encode(p)
		pending = []pendingPush{{id: c.nextID, delta: raw}}
		out = []Msg{Push{ID: c.nextID, Delta: bytes.Clone(raw)}}
		c.nextID++
	}
	d.Join(p)
	c.x, c.pending = d, pending
	c.epoch, c.seq = u.Epoch, u.Seq
	c.observe()
	return out, nil
}

// observe moves the clock past every timestamp of X and the dot counter
// past every dot of the client's replica in X, so the next local edit
// reuses neither, whatever the server sent.
func (c *Client) observe() {
	c.clock.Observe(c.x.MaxTime())
	c.dots = max(c.dots, c.x.MaxCounter(c.replica))
}

func (c *Client) ack(a PushAck) {
	if i := slices.IndexFunc(c.pending, func(p pendingPush) bool { return p.id == a.ID }); i >= 0 {
		c.pending = slices.Delete(c.pending, i, i+1)
	}
	// By the time a push is acknowledged the client has every Update below
	// its position: the page actor and the connection writer are FIFO. A
	// position means nothing without an epoch, and the first Update of a
	// connection comes before any PushAck.
	if c.epoch != 0 && a.Seq > c.seq {
		c.seq = a.Seq
	}
}

// AddRecord creates a record at position pos, 0 ≤ pos ≤ len(Records()),
// with the name field name, and returns its push.
func (c *Client) AddRecord(pos int, name []byte) (Push, error) {
	if n := len(c.x.Records()); pos < 0 || pos > n {
		return Push{}, fmt.Errorf("hub: add record at %d outside [0, %d]: %w", pos, n, ErrIndex)
	}
	return c.edit(true, func(x *listdoc.State, dot clock.Dot, ts clock.Lamport) (*listdoc.State, error) {
		return x.AddRecord(pos, name, dot, ts), nil
	})
}

// DeleteRecord deletes the record at position pos, 0 ≤ pos < len(Records()),
// with its fields, and returns its push.
func (c *Client) DeleteRecord(pos int) (Push, error) {
	if n := len(c.x.Records()); pos < 0 || pos >= n {
		return Push{}, fmt.Errorf("hub: delete record at %d outside [0, %d): %w", pos, n, ErrIndex)
	}
	return c.edit(false, func(x *listdoc.State, _ clock.Dot, _ clock.Lamport) (*listdoc.State, error) {
		return x.DeleteRecord(pos), nil
	})
}

// EditField sets a field of the visible record recID to v and returns its
// push. A field outside the closed set is an error; a record that is not
// visible returns an error wrapping crdt.ErrNoop.
func (c *Client) EditField(recID, field string, v []byte) (Push, error) {
	return c.edit(true, func(x *listdoc.State, dot clock.Dot, ts clock.Lamport) (*listdoc.State, error) {
		return x.EditField(recID, field, v, dot, ts)
	})
}

// MoveRecord moves the record at position from to position to, both in
// [0, len(Records())), and returns its push.
func (c *Client) MoveRecord(from, to int) (Push, error) {
	if n := len(c.x.Records()); from < 0 || from >= n || to < 0 || to >= n {
		return Push{}, fmt.Errorf("hub: move record from %d to %d outside [0, %d): %w", from, to, n, ErrIndex)
	}
	return c.edit(false, func(x *listdoc.State, _ clock.Dot, ts clock.Lamport) (*listdoc.State, error) {
		return x.MoveRecord(from, to, ts), nil
	})
}

// edit runs one local edit: a tick of the clock, and a fresh dot if the
// mutator takes one. The new clock and counter are kept only if the
// mutator succeeds, so a failed edit changes nothing (tech.md §6.4). The
// delta joins Pending under the next push ID.
func (c *Client) edit(withDot bool, mutate func(x *listdoc.State, dot clock.Dot, ts clock.Lamport) (*listdoc.State, error)) (Push, error) {
	switch {
	case c.clock.Time() == math.MaxUint64:
		return Push{}, fmt.Errorf("hub: edit: Lamport clock %w", errExhausted)
	case withDot && c.dots == math.MaxUint64:
		return Push{}, fmt.Errorf("hub: edit: dot counter %w", errExhausted)
	case c.nextID == math.MaxUint64:
		return Push{}, fmt.Errorf("hub: edit: push IDs %w", errExhausted)
	}
	tick := *c.clock
	ts := tick.Tick()
	var dot clock.Dot
	if withDot {
		dot = clock.Dot{Replica: c.replica, Counter: c.dots + 1}
	}
	delta, err := mutate(c.x, dot, ts)
	if err != nil {
		return Push{}, fmt.Errorf("hub: edit: %w", err)
	}
	*c.clock = tick
	if withDot {
		c.dots++
	}
	raw := encode(delta)
	p := pendingPush{id: c.nextID, delta: raw}
	c.nextID++
	c.pending = append(c.pending, p)
	return Push{ID: p.id, Delta: bytes.Clone(raw)}, nil
}

// Records returns the IDs of the visible records in order, as
// listdoc.State.Records.
func (c *Client) Records() []string {
	return c.x.Records()
}

// Field returns a copy of a field of a visible record and whether it is set.
func (c *Client) Field(recID, field string) ([]byte, bool) {
	return c.x.Field(recID, field)
}

// ValueBytes returns the value of X (tech.md §5.4).
func (c *Client) ValueBytes() []byte {
	return c.x.ValueBytes()
}

// PendingCount returns the number of local deltas the server has not
// acknowledged yet.
func (c *Client) PendingCount() int {
	return len(c.pending)
}

// Synced reports whether the client has an epoch: a full Update has arrived
// since NewClient or Reset. The app allows edits only then (tech.md §22.10
// v30), because that Update moves the clock and the dot counter past every
// element the page holds of this replica; a client that edits before it
// could reuse a dot the page already has, and the page would drop the edit
// as known.
func (c *Client) Synced() bool {
	return c.epoch != 0
}

// Reset drops X and Pending and forgets the epoch and position, so the next
// connection receives the full state. It keeps the replica, the dot counter,
// the next push ID and the clock: a reused dot or ID would collide with an
// element the server already holds. The connection is closed first: the
// server closes it after the errors that reset, and the app closes it before
// it calls Reset itself.
func (c *Client) Reset() {
	c.x, c.pending = listdoc.New(), nil
	c.epoch, c.seq = 0, 0
}
