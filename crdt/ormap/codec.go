package ormap

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

const (
	minWriteSize = 5
	minKeySize   = 2 + minWriteSize
)

func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindORMap))
	writeEntries(&w, s.entries)
	writeDots(&w, sortedDots(s.removed))
	return w.Data(), nil
}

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

const (
	opPut    byte = 1
	opDelete byte = 2
)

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

func (o DeleteOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opDelete)
	w.Text(o.Key)
	writeDots(&w, o.Dots)
	return w.Data(), nil
}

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

func (m *OpMap) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindORMap))
	writeEntries(&w, m.entries)
	return w.Data(), nil
}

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
