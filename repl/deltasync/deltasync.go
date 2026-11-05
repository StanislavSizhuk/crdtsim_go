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

// entry is one buffered delta D[k] with the length of its encoding, which
// the buffer limit and BufferBytes count.
type entry[T any] struct {
	delta T
	size  int
}

// Replica is the protocol state of one delta-state replica of lattice T
// (tech.md §6.3): the state X, the delta buffer D, the counter c, the ack
// table A and the first-contact table F.
//
// Like statesync it deals in encoded deltas and plain values, not in wire
// messages: package repl frames them as DeltaMsg and AckMsg.
type Replica[T crdt.Lattice[T]] struct {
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

// New returns a replica at the bottom state. bottom must return a fresh
// empty state on every call; c is the replica's clock; maxBufferBytes is
// DeltaBufferMaxBytes, 0 for an unlimited buffer.
func New[T crdt.Lattice[T]](bottom func() T, c *clock.LamportClock, maxBufferBytes int) *Replica[T] {
	return &Replica[T]{
		state: bottom(), clock: c, bottom: bottom, max: maxBufferBytes,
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
	r.push(delta, len(b))
	return b, nil
}

// Merge handles a received DeltaMsg, a delta interval or a full state alike:
// a delta that is not already below X is joined and buffered as D[c], so it
// reaches the replica's other peers too (transitive propagation). It moves
// the clock past every timestamp the delta carries and returns the counter
// to acknowledge, which is the message's Seq even for a duplicate. A message
// that fails to decode leaves the replica unchanged.
func (r *Replica[T]) Merge(m Msg) (ack uint64, err error) {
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
		r.state.Join(d)
		if c, ok := any(r.state).(crdt.Clocked); ok {
			r.clock.Observe(c.MaxTime())
		}
		r.push(d, len(m.Delta))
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
	r.trim()
	return nil
}

// Round returns the messages of one anti-entropy round, in peers order:
// nothing to a peer that acknowledged c; the full state to a peer that
// acknowledged nothing yet or whose missing deltas were dropped; otherwise
// the join of D[A[j]..c). A replica at the bottom state sends nothing.
// Peers in the same position share one encoded delta. The first full state
// to a peer without an ack starts its first contact: F[j] = c.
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
			b, ok := intervals[a]
			if !ok {
				var err error
				if b, err = r.interval(a); err != nil {
					return nil, err
				}
				intervals[a] = b
			}
			sends = append(sends, Send{To: p, Msg: Msg{Seq: r.c, Delta: b}})
		}
	}
	return sends, nil
}

// BufferBytes is the size of the delta buffer: the encoded lengths of the
// buffered deltas.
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

// interval encodes the join of D[from..c); from must be in [lo, c).
func (r *Replica[T]) interval(from uint64) ([]byte, error) {
	d := r.bottom()
	for _, e := range r.buf[from-r.lo:] {
		d.Join(e.delta)
	}
	b, err := d.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("deltasync: encode delta interval: %w", err)
	}
	return b, nil
}

// push appends D[c] and increments c.
func (r *Replica[T]) push(d T, size int) {
	r.buf = append(r.buf, entry[T]{delta: d, size: size})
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
