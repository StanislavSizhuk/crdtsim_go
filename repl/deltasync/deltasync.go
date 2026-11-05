package deltasync

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// Msg is the content of one DeltaMsg: the sender's counter c and either the
// join of the buffered deltas a peer has not acknowledged or, with Full, the
// whole state.
type Msg struct {
	Seq   uint64
	Full  bool
	Delta []byte
}

// Send is one Msg addressed to one peer.
type Send struct {
	To clock.ReplicaID
	Msg
}

// entry is one buffered delta D[k], the replica it came from (the replica
// itself for a local op) and its size: the length of its encoding plus that
// of its origin, which the buffer limit and BufferBytes count.
type entry[T any] struct {
	delta  T
	origin clock.ReplicaID
	size   int
}

// Replica is the protocol state of one delta-state replica of lattice T
// (tech.md §6.3): the state X, the delta buffer D with the origin of every
// delta, the counter c, the ack table A and the first-contact table F.
//
// Like statesync it deals in encoded deltas and plain values, not in wire
// messages: package repl frames them as DeltaMsg and AckMsg.
type Replica[T crdt.Lattice[T]] struct {
	self   clock.ReplicaID
	state  T
	clock  *clock.LamportClock
	bottom func() T
	max    int // DeltaBufferMaxBytes; 0 = unlimited

	// buf holds D[lo..c): buf[i] is D[lo+i]. Older entries were dropped.
	buf   []entry[T]
	lo    uint64
	c     uint64
	bytes int // sum of buf sizes

	// acked is A: the largest counter each peer acknowledged. Every value
	// is at least 1, so its version vector encoding loses no entry.
	acked clock.VersionVector
	// first is F: for a peer that was sent the full state but has not
	// acknowledged anything yet, the counter of the first such message.
	// Every ack of that peer answers a message with this counter or a
	// later one, so holding the buffer at F[j] keeps the peer's first ack
	// at or above the oldest buffered delta, and it never needs the full
	// state twice.
	first clock.VersionVector
}

// New returns replica self at the bottom state. bottom must return a fresh
// empty state on every call; c is the replica's clock; maxBufferBytes is
// DeltaBufferMaxBytes, 0 for an unlimited buffer.
func New[T crdt.Lattice[T]](self clock.ReplicaID, bottom func() T, c *clock.LamportClock, maxBufferBytes int) *Replica[T] {
	return &Replica[T]{
		self: self, state: bottom(), clock: c, bottom: bottom, max: maxBufferBytes,
		acked: clock.VersionVector{}, first: clock.VersionVector{},
	}
}

// State returns the live state X. Local mutators apply their deltas to it in
// place; Record must follow every such change.
func (r *Replica[T]) State() T {
	return r.state
}

// Record buffers the delta of a local op, already applied to the state, as
// D[c] and increments c. It returns the encoded delta, the op's Effect.
func (r *Replica[T]) Record(delta T) ([]byte, error) {
	b, err := delta.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("deltasync: encode delta: %w", err)
	}
	r.push(delta, r.self, len(b))
	return b, nil
}

// Merge handles a DeltaMsg from peer from, a delta interval or a full state
// alike: a delta that is not already below X is joined, and its part X
// lacked (all of it for a lattice that is not a crdt.Differ) is buffered as
// D[c] with origin from, so it reaches the replica's other peers too
// (transitive propagation) but never goes back to from, which has it. It moves the
// clock past every timestamp the delta carries and returns the counter to
// acknowledge, which is the message's Seq even for a duplicate. A message
// that fails to decode leaves the replica unchanged.
func (r *Replica[T]) Merge(from clock.ReplicaID, m Msg) (ack uint64, err error) {
	if m.Seq == 0 {
		// A sender at the bottom state sends nothing, so every message
		// carries a counter of at least 1.
		return 0, fmt.Errorf("deltasync: message with counter 0: %w", codec.ErrCorrupt)
	}
	d := r.bottom()
	if err := d.UnmarshalBinary(m.Delta); err != nil {
		return 0, fmt.Errorf("deltasync: decode delta: %w", err)
	}
	if !d.Leq(r.state) {
		size := len(m.Delta)
		if df, ok := any(d).(crdt.Differ[T]); ok {
			// Only the part X lacks is buffered: the rest reached the
			// peers along with the deltas that brought it here.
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

// Ack records that peer acknowledged the messages up to counter seq, which
// ends its first contact, and drops the buffered deltas no peer needs any
// more. A counter this replica has not reached is corrupt input.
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

// skipOwn moves A[peer] of a known peer past the buffered deltas that came
// from that peer: it has them, so they need no message and no ack, and the
// buffer can drop them once the other peers have them too.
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

// Round returns the messages of one anti-entropy round, in peers order:
// nothing to a peer that acknowledged c; the full state to a peer that
// acknowledged nothing yet or whose missing deltas were dropped; otherwise
// the join of the deltas of D[A[j]..c) that did not come from j. A replica
// at the bottom state sends nothing. Peers in the same position share one
// encoded delta when none of its deltas came from them. The first full
// state to a peer without an ack starts its first contact: F[j] = c.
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
			// skipOwn keeps D[A[j]] from coming from j, so the interval
			// without j's deltas is never empty. Without any of them it is
			// the same for every peer at A[j] and is encoded once.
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

// BufferBytes is the size of the delta buffer: the encoded lengths of the
// buffered deltas and of their origins.
func (r *Replica[T]) BufferBytes() int {
	return r.bytes
}

// ClockBytes is the size of the tables A and F, each in the version vector
// encoding (tech.md §5.2).
func (r *Replica[T]) ClockBytes() int {
	var w codec.Writer
	w.VersionVector(r.acked)
	w.VersionVector(r.first)
	return len(w.Data())
}

// from reports whether a delta of D[a..c) came from peer; a must be in
// [lo, c).
func (r *Replica[T]) from(a uint64, peer clock.ReplicaID) bool {
	for _, e := range r.buf[a-r.lo:] {
		if e.origin == peer {
			return true
		}
	}
	return false
}

// interval encodes the join of the deltas of D[a..c) that did not come from
// peer; a must be in [lo, c).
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

// push appends D[c] with its origin and increments c.
func (r *Replica[T]) push(d T, origin clock.ReplicaID, size int) {
	size += uvarintLen(uint64(origin))
	r.buf = append(r.buf, entry[T]{delta: d, origin: origin, size: size})
	r.bytes += size
	r.c++
	r.trim()
}

// trim drops D[k] for k below the smallest counter in A and F, then, with
// a buffer limit, the oldest deltas until the buffer fits in it. A peer
// whose missing deltas were dropped gets the full state instead.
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
	// Clearing releases the dropped deltas; the slice reallocates on a
	// later append, which frees the old backing array.
	clear(r.buf[:n])
	r.buf = r.buf[n:]
	r.lo += uint64(n)
	r.bytes = bytes
}

// uvarintLen is the length of the uvarint encoding of x.
func uvarintLen(x uint64) int {
	n := 1
	for ; x >= 0x80; x >>= 7 {
		n++
	}
	return n
}
