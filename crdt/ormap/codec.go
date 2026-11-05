package ormap

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// Encoding of State: kind, version, then the writes as a collection of
// (key, collection of (dot, timestamp, value)) by ascending key and dot,
// then the tombstones as a collection of dots. Dots are in (replica,
// counter) order.

const (
	// minWriteSize is the smallest encoded write: a dot and a timestamp of
	// two one-byte uvarints each, and an empty value.
	minWriteSize = 5
	// minKeySize is the smallest encoded key: an empty string, a count of 1
	// and one write.
	minKeySize = 2 + minWriteSize
)

// MarshalBinary encodes s canonically. It never fails.
func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindORMap))
	w.Count(len(s.entries))
	for _, k := range codec.SortedKeys(s.entries) {
		ws := s.entries[k]
		w.Text(k)
		w.Count(len(ws))
		for _, d := range sortedDots(ws) {
			w.Dot(d)
			w.Lamport(ws[d].ts)
			w.Bytes(ws[d].value)
		}
	}
	w.Count(len(s.removed))
	for _, d := range sortedDots(s.removed) {
		w.Dot(d)
	}
	return w.Data(), nil
}

// UnmarshalBinary replaces s with the decoded state. Only the canonical
// encoding of a state that some history can reach is accepted: no key
// without writes, no zero dot counter or timestamp, no dot on two keys. A
// tombstone without its write is valid, since a delta carries only the dots
// it removes. On error s is unchanged.
func (s *State) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindORMap))
	n := r.Count(minKeySize)
	entries := make(map[string]writes, n)
	seen := dots{}
	var prev string
	for i := 0; i < n && r.Err() == nil; i++ {
		k := r.Text()
		ws := readWrites(r, seen)
		switch {
		case r.Err() != nil:
		case i > 0 && k <= prev:
			r.Fail("keys not strictly ascending")
		case len(ws) == 0:
			r.Fail("key %q without writes", k)
		}
		entries[k] = ws
		prev = k
	}
	removed := readDots(r)
	if err := r.Finish(); err != nil {
		return fmt.Errorf("ormap: decode state: %w", err)
	}
	s.entries, s.removed = entries, removed
	return nil
}

// readWrites reads the writes of one key in strictly ascending dot order.
// seen collects the dots of all keys, so a dot on two keys is rejected.
func readWrites(r *codec.Reader, seen dots) writes {
	n := r.Count(minWriteSize)
	ws := make(writes, n)
	var prev clock.Dot
	for i := 0; i < n && r.Err() == nil; i++ {
		d := r.Dot()
		ts := r.Lamport()
		v := r.Bytes()
		_, dup := seen[d]
		switch {
		case r.Err() != nil:
		case d.Counter == 0:
			r.Fail("dot counter 0")
		case ts.Time == 0:
			r.Fail("write with timestamp time 0")
		case i > 0 && compareDots(prev, d) >= 0:
			r.Fail("dots not strictly ascending")
		case dup:
			r.Fail("dot %v on two keys", d)
		}
		seen[d] = struct{}{}
		ws[d] = entry{value: v, ts: ts}
		prev = d
	}
	return ws
}

// readDots reads a collection of dots in strictly ascending order with
// non-zero counters.
func readDots(r *codec.Reader) dots {
	n := r.Count(2)
	ds := make(dots, n)
	var prev clock.Dot
	for i := 0; i < n && r.Err() == nil; i++ {
		d := r.Dot()
		switch {
		case r.Err() != nil:
		case d.Counter == 0:
			r.Fail("dot counter 0")
		case i > 0 && compareDots(prev, d) >= 0:
			r.Fail("dots not strictly ascending")
		}
		ds[d] = struct{}{}
		prev = d
	}
	return ds
}
