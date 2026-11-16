package hub

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
)

// Limits bound one page (tech.md §22.4): the largest encoded state, and the
// total delta bytes and the age in milliseconds of the log a page keeps for
// clients that catch up. A client behind the log receives the full state.
type Limits struct {
	MaxPageBytes int
	LogKeepBytes int
	LogKeepMs    int64
}

// Entry is one accepted push in the log of a page: its position, the device
// it came from, the server time in milliseconds, and the encoded part of
// the push that was new to the page.
type Entry struct {
	Seq    uint64
	Origin clock.ReplicaID
	At     int64
	Delta  []byte
}

// Snapshot is everything the server stores of a page (tech.md §22.6): the
// epoch, the last log position, the oldest kept position, the encoded state
// and the kept log entries Floor..Seq in ascending order.
type Snapshot struct {
	Epoch uint64
	Seq   uint64
	Floor uint64
	State []byte
	Log   []Entry
}

// Commit is what one accepted push changes, for the server to store in one
// transaction before it sends anything (tech.md §22.9).
type Commit struct {
	Entry  Entry  // the new log entry
	State  []byte // X after the push
	Floor  uint64 // log entries below Floor are deleted
	Update Update // for the other connections of the page
}

// ErrTooLarge is returned by Page.Push when the page would outgrow
// Limits.MaxPageBytes.
var ErrTooLarge = errors.New("page too large")

// logEntry is an Entry with its delta kept decoded for Hello.
type logEntry struct {
	Entry
	delta *listdoc.State
}

// Page is the server side of one page: the state X, the epoch, the last log
// position c, and the log D[Floor..c] of the parts of accepted pushes that
// were new, with their origins. Every client sends only its own deltas and
// the page orders them in one log, so a client needs one log position
// instead of the ack tables of deltasync. Page is not safe for concurrent
// use: the page actor of the server owns it (tech.md §22.2).
type Page struct {
	x      *listdoc.State
	epoch  uint64
	seq    uint64
	floor  uint64
	log    []logEntry // log[i].Seq == floor+i
	bytes  int        // total len(Delta) of log
	limits Limits
}

// NewPage returns an empty page: bottom state, Seq 0, Floor 1. The epoch is
// a random value the server draws, at least 1, since 0 means "never synced"
// to a client; NewPage panics on 0.
func NewPage(epoch uint64, l Limits) *Page {
	if epoch == 0 {
		panic("hub: NewPage with epoch 0")
	}
	return &Page{x: listdoc.New(), epoch: epoch, floor: 1, limits: l}
}

// LoadPage restores a page from a snapshot. It accepts only what Snapshot
// returns: an epoch of at least 1, 1 ≤ Floor ≤ Seq+1, exactly the log
// entries Floor..Seq in order, each from a device (origin ≥ 1) with a
// strictly decoded delta that is part of the strictly decoded state. Every
// error wraps codec.ErrCorrupt. The limits are not checked against the
// snapshot: the next commit truncates the log.
func LoadPage(s Snapshot, l Limits) (*Page, error) {
	fail := func(format string, args ...any) (*Page, error) {
		return nil, fmt.Errorf("hub: load page: %s: %w", fmt.Sprintf(format, args...), codec.ErrCorrupt)
	}
	switch {
	case s.Epoch == 0:
		return fail("epoch 0")
	case s.Floor == 0 || s.Floor-1 > s.Seq:
		return fail("floor %d outside [1, %d+1]", s.Floor, s.Seq)
	case uint64(len(s.Log)) != s.Seq-(s.Floor-1):
		return fail("%d log entries for positions %d..%d", len(s.Log), s.Floor, s.Seq)
	}
	x := listdoc.New()
	if err := x.UnmarshalBinary(s.State); err != nil {
		return nil, fmt.Errorf("hub: load page state: %w", err)
	}
	p := &Page{x: x, epoch: s.Epoch, seq: s.Seq, floor: s.Floor, log: make([]logEntry, len(s.Log)), limits: l}
	for i, e := range s.Log {
		if want := s.Floor + uint64(i); e.Seq != want {
			return fail("log entry %d at position %d, want %d", i, e.Seq, want)
		}
		if e.Origin == 0 {
			return fail("log entry %d from replica 0", e.Seq)
		}
		d := listdoc.New()
		if err := d.UnmarshalBinary(e.Delta); err != nil {
			return nil, fmt.Errorf("hub: load page log entry %d: %w", e.Seq, err)
		}
		if !d.Leq(x) {
			return fail("log entry %d is not part of the state", e.Seq)
		}
		p.log[i] = logEntry{Entry: cloneEntry(e), delta: d}
		p.bytes += len(e.Delta)
	}
	return p, nil
}

// Hello returns the one Update that answers the Hello of device r, which
// the caller has checked is a device of the session user (and the replica
// of h). A client of another epoch, one ahead of the page or one behind the
// kept log receives the full state; any other the join of the log entries
// after its position that did not come from r, since r has its own deltas
// (BP of tech.md §6.3): bottom if there is none.
func (p *Page) Hello(r clock.ReplicaID, h Hello) Update {
	a := h.After
	if h.Epoch != p.epoch || a > p.seq || (a < p.seq && a+1 < p.floor) {
		return Update{Epoch: p.epoch, Seq: p.seq, Full: true, Delta: encode(p.x)}
	}
	d := listdoc.New()
	for _, e := range p.log {
		if e.Seq > a && e.Origin != r {
			// Diff first: entries of a loaded log are checked against X
			// by their IDs only, and a Join of two that disagree panics.
			d.Join(e.delta.Diff(d))
		}
	}
	return Update{Epoch: p.epoch, Seq: p.seq, Delta: encode(d)}
}

// Push handles a push of device r, which the caller has checked has edit
// access, by the steps of tech.md §22.9. The page keeps only the part of
// the delta that r created and every tombstone (Restrict), so no device can
// create elements in another's name. A push that holds nothing new returns
// PushAck{ID, 0} and a nil Commit. Otherwise the new part δ is joined into
// X as log entry c+1, and the log is truncated to the limits.
//
// A delta that does not decode, a δ whose Lamport time jumps more than
// MaxClockJump past X, or a δ that would make X undecodable returns an
// error wrapping codec.ErrCorrupt; a δ that would make X larger than
// MaxPageBytes returns ErrTooLarge. A failed push changes nothing.
func (p *Page) Push(now int64, r clock.ReplicaID, m Push) (PushAck, *Commit, error) {
	var d listdoc.State
	if err := d.UnmarshalBinary(m.Delta); err != nil {
		return PushAck{}, nil, fmt.Errorf("hub: push %d of replica %d: %w", m.ID, r, err)
	}
	own := d.Restrict(r)
	if own.Leq(p.x) {
		return PushAck{ID: m.ID}, nil, nil
	}
	// δ holds only IDs and dots X lacks, so the Join below never meets one
	// ID or dot with two different elements and cannot panic.
	delta := own.Diff(p.x)
	if t, have := delta.MaxTime(), p.x.MaxTime(); t > have && t-have > MaxClockJump {
		return PushAck{}, nil, fmt.Errorf("hub: push %d of replica %d: time %d jumps more than %d past %d: %w",
			m.ID, r, t, uint64(MaxClockJump), have, codec.ErrCorrupt)
	}
	next := p.x.Clone()
	next.Join(delta)
	state := encode(next)
	if len(state) > p.limits.MaxPageBytes {
		return PushAck{}, nil, fmt.Errorf("hub: push %d of replica %d: state of %d bytes above %d: %w",
			m.ID, r, len(state), p.limits.MaxPageBytes, ErrTooLarge)
	}
	// Diff compares the dots of a key, so a dishonest device can put its own
	// dot under a second key; X would then fail to decode on the next load.
	if err := new(listdoc.State).UnmarshalBinary(state); err != nil {
		return PushAck{}, nil, fmt.Errorf("hub: push %d of replica %d makes the page undecodable: %w", m.ID, r, err)
	}
	p.x = next
	p.seq++
	raw := encode(delta)
	e := Entry{Seq: p.seq, Origin: r, At: now, Delta: raw}
	p.log = append(p.log, logEntry{Entry: e, delta: delta})
	p.bytes += len(raw)
	p.truncate(now)
	c := &Commit{
		Entry:  cloneEntry(e),
		State:  state,
		Floor:  p.floor,
		Update: Update{Epoch: p.epoch, Seq: p.seq, Delta: bytes.Clone(raw)},
	}
	return PushAck{ID: m.ID, Seq: p.seq}, c, nil
}

// truncate drops the oldest log entries while the log holds more delta
// bytes than LogKeepBytes or its oldest entry is older than LogKeepMs, and
// moves Floor to the oldest kept position, or c+1 if none is kept.
func (p *Page) truncate(now int64) {
	drop := 0
	for drop < len(p.log) && (p.bytes > p.limits.LogKeepBytes || now-p.log[drop].At > p.limits.LogKeepMs) {
		p.bytes -= len(p.log[drop].Delta)
		drop++
	}
	if drop > 0 {
		// A fresh slice, so the dropped entries are not kept alive.
		p.log = append([]logEntry(nil), p.log[drop:]...)
	}
	p.floor = p.seq + 1 - uint64(len(p.log))
}

// Snapshot returns the page for storage, sharing nothing with it.
func (p *Page) Snapshot() Snapshot {
	s := Snapshot{Epoch: p.epoch, Seq: p.seq, Floor: p.floor, State: encode(p.x), Log: make([]Entry, len(p.log))}
	for i, e := range p.log {
		s.Log[i] = cloneEntry(e.Entry)
	}
	return s
}

// ValueBytes returns the value of X (tech.md §5.4).
func (p *Page) ValueBytes() []byte {
	return p.x.ValueBytes()
}

func cloneEntry(e Entry) Entry {
	e.Delta = bytes.Clone(e.Delta)
	return e
}

// encode returns the encoding of s, which never fails.
func encode(s *listdoc.State) []byte {
	b, _ := s.MarshalBinary()
	return b
}
