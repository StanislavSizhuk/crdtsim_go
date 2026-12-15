package hub

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/listdoc"
)

type Limits struct {
	MaxPageBytes int
	LogKeepBytes int
	LogKeepMs    int64
}

type Entry struct {
	Seq    uint64
	Origin clock.ReplicaID
	At     int64
	Delta  []byte
}

type Snapshot struct {
	Epoch uint64
	Seq   uint64
	Floor uint64
	State []byte
	Log   []Entry
}

type Commit struct {
	Entry  Entry
	State  []byte
	Floor  uint64
	Update Update
}

var ErrTooLarge = errors.New("page too large")

type logEntry struct {
	Entry
	delta *listdoc.State
}

type Page struct {
	x      *listdoc.State
	epoch  uint64
	seq    uint64
	floor  uint64
	log    []logEntry
	bytes  int
	limits Limits
}

func NewPage(epoch uint64, l Limits) *Page {
	if epoch == 0 {
		panic("hub: NewPage with epoch 0")
	}
	return &Page{x: listdoc.New(), epoch: epoch, floor: 1, limits: l}
}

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

// Hello sends the full state to a client of another epoch, one ahead of the
// page or one behind the kept log; otherwise the log entries after its
// position that did not come from it.
func (p *Page) Hello(r clock.ReplicaID, h Hello) Update {
	a := h.After
	if h.Epoch != p.epoch || a > p.seq || (a < p.seq && a+1 < p.floor) {
		return Update{Epoch: p.epoch, Seq: p.seq, Full: true, Delta: encode(p.x)}
	}
	d := listdoc.New()
	for _, e := range p.log {
		if e.Seq > a && e.Origin != r {
			// diff first: a loaded log is only checked by ids, and joining two entries
			// that disagree panics
			d.Join(e.delta.Diff(d))
		}
	}
	return Update{Epoch: p.epoch, Seq: p.seq, Delta: encode(d)}
}

// Push keeps only what r created plus tombstones (Restrict), so a device
// cannot create elements in another's name, and joins only what X lacks
// (Diff), so no input can make the Join panic.
func (p *Page) Push(now int64, r clock.ReplicaID, m Push) (PushAck, *Commit, error) {
	var d listdoc.State
	if err := d.UnmarshalBinary(m.Delta); err != nil {
		return PushAck{}, nil, fmt.Errorf("hub: push %d of replica %d: %w", m.ID, r, err)
	}
	own := d.Restrict(r)
	if own.Leq(p.x) {
		return PushAck{ID: m.ID}, nil, nil
	}
	// delta holds only ids and dots X lacks, so the join below can't panic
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
	// diff compares dots per key, so a dishonest device can put its own dot
	// under a second key and X would fail to decode on the next load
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

func (p *Page) truncate(now int64) {
	drop := 0
	for drop < len(p.log) && (p.bytes > p.limits.LogKeepBytes || now-p.log[drop].At > p.limits.LogKeepMs) {
		p.bytes -= len(p.log[drop].Delta)
		drop++
	}
	if drop > 0 {
		// a fresh slice, so the dropped entries are not kept alive
		p.log = append([]logEntry(nil), p.log[drop:]...)
	}
	p.floor = p.seq + 1 - uint64(len(p.log))
}

func (p *Page) Snapshot() Snapshot {
	s := Snapshot{Epoch: p.epoch, Seq: p.seq, Floor: p.floor, State: encode(p.x), Log: make([]Entry, len(p.log))}
	for i, e := range p.log {
		s.Log[i] = cloneEntry(e.Entry)
	}
	return s
}

func (p *Page) ValueBytes() []byte {
	return p.x.ValueBytes()
}

func cloneEntry(e Entry) Entry {
	e.Delta = bytes.Clone(e.Delta)
	return e
}

func encode(s *listdoc.State) []byte {
	b, _ := s.MarshalBinary()
	return b
}
