package deltasync

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

type Msg struct {
	Seq   uint64
	Full  bool
	Delta []byte
}

type Send struct {
	To clock.ReplicaID
	Msg
}

type entry[T any] struct {
	delta  T
	origin clock.ReplicaID
	size   int
}

type Replica[T crdt.Lattice[T]] struct {
	self   clock.ReplicaID
	state  T
	clock  *clock.LamportClock
	bottom func() T
	max    int

	buf   []entry[T]
	lo    uint64
	c     uint64
	bytes int

	acked clock.VersionVector
	// first is F: for a peer that got the full state but has not acked anything
	// yet, the counter of that first message. The buffer is held there, so a
	// late first ack does not force a second full state.
	first clock.VersionVector
}

func New[T crdt.Lattice[T]](self clock.ReplicaID, bottom func() T, c *clock.LamportClock, maxBufferBytes int) *Replica[T] {
	return &Replica[T]{
		self: self, state: bottom(), clock: c, bottom: bottom, max: maxBufferBytes,
		acked: clock.VersionVector{}, first: clock.VersionVector{},
	}
}

func (r *Replica[T]) State() T {
	return r.state
}

func (r *Replica[T]) Record(delta T) ([]byte, error) {
	b, err := delta.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("deltasync: encode delta: %w", err)
	}
	r.push(delta, r.self, len(b))
	return b, nil
}

// Merge buffers only the part of the delta that X lacked (RR) and remembers
// the sender, so it is not sent back (BP).
func (r *Replica[T]) Merge(from clock.ReplicaID, m Msg) (ack uint64, err error) {
	if m.Seq == 0 {
		// a sender at the bottom state sends nothing, so every message carries a
		// counter of at least 1
		return 0, fmt.Errorf("deltasync: message with counter 0: %w", codec.ErrCorrupt)
	}
	d := r.bottom()
	if err := d.UnmarshalBinary(m.Delta); err != nil {
		return 0, fmt.Errorf("deltasync: decode delta: %w", err)
	}
	if !d.Leq(r.state) {
		size := len(m.Delta)
		if df, ok := any(d).(crdt.Differ[T]); ok {
			// only the part X lacks is buffered: the rest reached the peers along with
			// the deltas that brought it here
			d = df.Diff(r.state)
			b, err := d.MarshalBinary()
			if err != nil {
				return 0, fmt.Errorf("deltasync: encode delta: %w", err)
			}
			size = len(b)
		}
		r.state.Join(d)
		if c, ok := any(r.state).(crdt.Clocked); ok {
			r.clock.Observe(c.MaxTime())
		}
		r.push(d, from, size)
		r.skipOwn(from)
		r.trim()
	}
	return m.Seq, nil
}

func (r *Replica[T]) Ack(peer clock.ReplicaID, seq uint64) error {
	if seq == 0 || seq > r.c {
		return fmt.Errorf("deltasync: ack of counter %d from %d, counter is %d: %w", seq, peer, r.c, codec.ErrCorrupt)
	}
	r.acked[peer] = max(r.acked[peer], seq)
	delete(r.first, peer)
	r.skipOwn(peer)
	r.trim()
	return nil
}

// skipOwn moves A[peer] past the deltas that came from peer: it has them
// already.
func (r *Replica[T]) skipOwn(peer clock.ReplicaID) {
	a, known := r.acked[peer]
	if !known || a < r.lo {
		return
	}
	for a < r.c && r.buf[a-r.lo].origin == peer {
		a++
	}
	r.acked[peer] = a
}

func (r *Replica[T]) Round(peers []clock.ReplicaID) ([]Send, error) {
	if r.c == 0 {
		return nil, nil
	}
	var full []byte
	intervals := map[uint64][]byte{} // by the first counter of the interval
	var sends []Send
	for _, p := range peers {
		a, known := r.acked[p]
		switch {
		case known && a == r.c:
			continue
		case !known || a < r.lo:
			if full == nil {
				b, err := r.state.MarshalBinary()
				if err != nil {
					return nil, fmt.Errorf("deltasync: encode state: %w", err)
				}
				full = b
			}
			if _, ok := r.first[p]; !known && !ok {
				r.first[p] = r.c
			}
			sends = append(sends, Send{To: p, Msg: Msg{Seq: r.c, Full: true, Delta: full}})
		default:
			// skipOwn keeps D[A[j]] from coming from j, so the interval without j's
			// deltas is never empty. without any of them it is the same for every peer
			// at A[j] and is encoded once
			own := r.from(a, p)
			b, ok := intervals[a]
			if own || !ok {
				var err error
				if b, err = r.interval(a, p); err != nil {
					return nil, err
				}
				if !own {
					intervals[a] = b
				}
			}
			sends = append(sends, Send{To: p, Msg: Msg{Seq: r.c, Delta: b}})
		}
	}
	return sends, nil
}

func (r *Replica[T]) BufferBytes() int {
	return r.bytes
}

func (r *Replica[T]) ClockBytes() int {
	var w codec.Writer
	w.VersionVector(r.acked)
	w.VersionVector(r.first)
	return len(w.Data())
}

func (r *Replica[T]) from(a uint64, peer clock.ReplicaID) bool {
	for _, e := range r.buf[a-r.lo:] {
		if e.origin == peer {
			return true
		}
	}
	return false
}

func (r *Replica[T]) interval(a uint64, peer clock.ReplicaID) ([]byte, error) {
	d := r.bottom()
	for _, e := range r.buf[a-r.lo:] {
		if e.origin != peer {
			d.Join(e.delta)
		}
	}
	b, err := d.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("deltasync: encode delta interval: %w", err)
	}
	return b, nil
}

func (r *Replica[T]) push(d T, origin clock.ReplicaID, size int) {
	size += uvarintLen(uint64(origin))
	r.buf = append(r.buf, entry[T]{delta: d, origin: origin, size: size})
	r.bytes += size
	r.c++
	r.trim()
}

func (r *Replica[T]) trim() {
	n := 0
	if len(r.acked)+len(r.first) > 0 {
		low := r.c
		for _, a := range r.acked {
			low = min(low, a)
		}
		for _, f := range r.first {
			low = min(low, f)
		}
		if low > r.lo {
			n = int(low - r.lo)
		}
	}
	bytes := r.bytes
	for _, e := range r.buf[:n] {
		bytes -= e.size
	}
	for r.max > 0 && bytes > r.max && n < len(r.buf) {
		bytes -= r.buf[n].size
		n++
	}
	if n == 0 {
		return
	}
	// clearing releases the dropped deltas; the slice reallocates on a later
	// append, which frees the old backing array
	clear(r.buf[:n])
	r.buf = r.buf[n:]
	r.lo += uint64(n)
	r.bytes = bytes
}

func uvarintLen(x uint64) int {
	n := 1
	for ; x >= 0x80; x >>= 7 {
		n++
	}
	return n
}
