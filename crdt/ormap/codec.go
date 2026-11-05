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
	writeEntries(&w, s.entries)
	writeDots(&w, sortedDots(s.removed))
	return w.Data(), nil
}

// liveSize returns the length of the encoding of s without its tombstones:
// without the removed writes, the keys left without writes and the removed
// set (tech.md §5.3, TombstoneBytes).
func (s *State) liveSize() int {
	live := make(map[string]writes, len(s.entries))
	for k, ws := range s.entries {
		for d, e := range ws {
			if _, gone := s.removed[d]; gone {
				continue
			}
			if live[k] == nil {
				live[k] = writes{}
			}
			live[k][d] = e
		}
	}
	var w codec.Writer
	w.Header(uint8(crdt.KindORMap))
	writeEntries(&w, live)
	writeDots(&w, nil)
	return len(w.Data())
}

// writeEntries writes the keys with their writes by ascending key and dot.
func writeEntries(w *codec.Writer, entries map[string]writes) {
	w.Count(len(entries))
	for _, k := range codec.SortedKeys(entries) {
		ws := entries[k]
		w.Text(k)
		w.Count(len(ws))
		for _, d := range sortedDots(ws) {
			w.Dot(d)
			w.Lamport(ws[d].ts)
			w.Bytes(ws[d].value)
		}
	}
}

func writeDots(w *codec.Writer, ds []clock.Dot) {
	w.Count(len(ds))
	for _, d := range ds {
		w.Dot(d)
	}
}

// UnmarshalBinary replaces s with the decoded state. Only the canonical
// encoding of a state that some history can reach is accepted: no key
// without writes, no zero dot counter or timestamp, no dot on two keys. A
// tombstone without its write is valid, since a delta carries only the dots
// it removes. On error s is unchanged.
func (s *State) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindORMap))
	entries := readEntries(r)
	removed := readDots(r)
	if err := r.Finish(); err != nil {
		return fmt.Errorf("ormap: decode state: %w", err)
	}
	s.entries, s.removed = entries, removed
	return nil
}

// readEntries reads keys with their writes: strictly ascending keys, none
// without writes, no dot on two keys.
func readEntries(r *codec.Reader) map[string]writes {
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
	return entries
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

// Encoding of OpMap: kind, version, then the writes as in State, without
// the tombstones.
//
// Encoding of an op body: one op tag byte, then the fields of the op.

// Op tags in the order of the Op row of tech.md §5.4.
const (
	opPut    byte = 1
	opDelete byte = 2
)

// MarshalBinary encodes the body of the op: tag, key, value, dot,
// timestamp, then the replaced dots in ascending order. It never fails.
func (o PutOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opPut)
	w.Text(o.Key)
	w.Bytes(o.Value)
	w.Dot(o.Dot)
	w.Lamport(o.TS)
	writeDots(&w, o.Replaces)
	return w.Data(), nil
}

// UnmarshalBinary replaces o with the decoded op body. A zero dot counter,
// a timestamp with time 0 and dots out of strictly ascending order are
// corrupt.
func (o *PutOp) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	if tag := r.Byte(); r.Err() == nil && tag != opPut {
		r.Fail("op tag %d, want %d", tag, opPut)
	}
	k := r.Text()
	v := r.Bytes()
	d := r.Dot()
	ts := r.Lamport()
	switch {
	case r.Err() != nil:
	case d.Counter == 0:
		r.Fail("dot counter 0")
	case ts.Time == 0:
		r.Fail("write with timestamp time 0")
	}
	replaces := sortedDots(readDots(r))
	if err := r.Finish(); err != nil {
		return fmt.Errorf("ormap: decode put op: %w", err)
	}
	*o = PutOp{Key: k, Value: v, Dot: d, TS: ts, Replaces: replaces}
	return nil
}

// MarshalBinary encodes the body of the op: tag, key, then the dots in
// ascending order. It never fails.
func (o DeleteOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opDelete)
	w.Text(o.Key)
	writeDots(&w, o.Dots)
	return w.Data(), nil
}

// UnmarshalBinary replaces o with the decoded op body. The dots must be
// strictly ascending with non-zero counters, and there must be one: a
// delete without writes is never issued.
func (o *DeleteOp) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	if tag := r.Byte(); r.Err() == nil && tag != opDelete {
		r.Fail("op tag %d, want %d", tag, opDelete)
	}
	k := r.Text()
	ds := sortedDots(readDots(r))
	if r.Err() == nil && len(ds) == 0 {
		r.Fail("delete of %q without writes", k)
	}
	if err := r.Finish(); err != nil {
		return fmt.Errorf("ormap: decode delete op: %w", err)
	}
	o.Key, o.Dots = k, ds
	return nil
}

// MarshalBinary encodes the local state of the op variant. It never fails.
func (m *OpMap) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindORMap))
	writeEntries(&w, m.entries)
	return w.Data(), nil
}

// UnmarshalBinary replaces m with the decoded state, under the checks of
// the writes part of State. On error m is unchanged.
func (m *OpMap) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindORMap))
	entries := readEntries(r)
	if err := r.Finish(); err != nil {
		return fmt.Errorf("ormap: decode op state: %w", err)
	}
	m.entries, m.keyOf, m.maxTime = entries, map[clock.Dot]string{}, 0
	for k, ws := range entries {
		for d, e := range ws {
			m.keyOf[d] = k
			m.maxTime = max(m.maxTime, e.ts.Time)
		}
	}
	return nil
}
