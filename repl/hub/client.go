package hub

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/listdoc"
)

var ErrIndex = errors.New("record index out of range")

// errExhausted is returned instead of wrapping a counter around, which would
// reuse a value.
var errExhausted = errors.New("exhausted")

type RemoteError struct {
	Code ErrCode
	Text string
}

func (e *RemoteError) Error() string {
	if e.Text == "" {
		return "hub: server error " + e.Code.String()
	}
	return "hub: server error " + e.Code.String() + ": " + e.Text
}

type pendingPush struct {
	id    uint64
	delta []byte
}

const saveVersion = 1

type Client struct {
	replica clock.ReplicaID
	epoch   uint64
	seq     uint64
	x       *listdoc.State
	clock   *clock.LamportClock
	dots    uint64
	pending []pendingPush
	nextID  uint64
}

func NewClient(self clock.ReplicaID) *Client {
	if self == 0 {
		panic("hub: NewClient of replica 0, the relay")
	}
	return &Client{replica: self, x: listdoc.New(), clock: clock.NewLamportClock(self), nextID: 1}
}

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

func (c *Client) Connect() []Msg {
	out := []Msg{Hello{Replica: c.replica, Epoch: c.epoch, After: c.seq}}
	for _, p := range c.pending {
		out = append(out, Push{ID: p.id, Delta: bytes.Clone(p.delta)})
	}
	return out
}

// Receive joins an update of its own epoch with Diff first. A full update of
// another epoch means the server was restored: the client rebases, keeping
// its own elements and pushing them again.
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
		// the answer to a hello of another epoch or of a never synced client is
		// always full; a partial one is left from an older connection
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
	// rebase: keep own elements, drop the ones of others the server lost. their
	// authors bring them back when they reconnect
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

// observe moves the clock and the dot counter past everything of this
// replica in X, so the next edit reuses neither, whatever the server sent.
func (c *Client) observe() {
	c.clock.Observe(c.x.MaxTime())
	c.dots = max(c.dots, c.x.MaxCounter(c.replica))
}

func (c *Client) ack(a PushAck) {
	if i := slices.IndexFunc(c.pending, func(p pendingPush) bool { return p.id == a.ID }); i >= 0 {
		c.pending = slices.Delete(c.pending, i, i+1)
	}
	// the actor and the writer are fifo, so by the time a push is acked the
	// client has every update below its position. a position means nothing
	// without an epoch
	if c.epoch != 0 && a.Seq > c.seq {
		c.seq = a.Seq
	}
}

func (c *Client) AddRecord(pos int, name []byte) (Push, error) {
	if n := len(c.x.Records()); pos < 0 || pos > n {
		return Push{}, fmt.Errorf("hub: add record at %d outside [0, %d]: %w", pos, n, ErrIndex)
	}
	return c.edit(true, func(x *listdoc.State, dot clock.Dot, ts clock.Lamport) (*listdoc.State, error) {
		return x.AddRecord(pos, name, dot, ts), nil
	})
}

func (c *Client) DeleteRecord(pos int) (Push, error) {
	if n := len(c.x.Records()); pos < 0 || pos >= n {
		return Push{}, fmt.Errorf("hub: delete record at %d outside [0, %d): %w", pos, n, ErrIndex)
	}
	return c.edit(false, func(x *listdoc.State, _ clock.Dot, _ clock.Lamport) (*listdoc.State, error) {
		return x.DeleteRecord(pos), nil
	})
}

func (c *Client) EditField(recID, field string, v []byte) (Push, error) {
	return c.edit(true, func(x *listdoc.State, dot clock.Dot, ts clock.Lamport) (*listdoc.State, error) {
		return x.EditField(recID, field, v, dot, ts)
	})
}

func (c *Client) MoveRecord(from, to int) (Push, error) {
	if n := len(c.x.Records()); from < 0 || from >= n || to < 0 || to >= n {
		return Push{}, fmt.Errorf("hub: move record from %d to %d outside [0, %d): %w", from, to, n, ErrIndex)
	}
	return c.edit(false, func(x *listdoc.State, _ clock.Dot, ts clock.Lamport) (*listdoc.State, error) {
		return x.MoveRecord(from, to, ts), nil
	})
}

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

func (c *Client) Records() []string {
	return c.x.Records()
}

func (c *Client) Field(recID, field string) ([]byte, bool) {
	return c.x.Field(recID, field)
}

func (c *Client) ValueBytes() []byte {
	return c.x.ValueBytes()
}

func (c *Client) PendingCount() int {
	return len(c.pending)
}

// Synced is false until the first full update: before it the clock and dot
// counter may lag behind what the server holds for this replica, and an edit
// would reuse a dot.
func (c *Client) Synced() bool {
	return c.epoch != 0
}

// Reset keeps the replica, dot counter, push ID and clock: reusing any of
// them would collide with what the server already has.
func (c *Client) Reset() {
	c.x, c.pending = listdoc.New(), nil
	c.epoch, c.seq = 0, 0
}
