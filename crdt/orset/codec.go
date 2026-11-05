package orset

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// Encoding of State: kind, version, then the adds as a collection of
// (element, collection of dots) by ascending element, then the tombstones as
// a collection of dots. Dots are in (replica, counter) order.

// minElemSize is the smallest encoded element: an empty string, a count of
// 1 and a dot of two one-byte uvarints.
const minElemSize = 4

// MarshalBinary encodes s canonically. It never fails.
func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindORSet))
	writeAdds(&w, s.adds)
	writeDots(&w, s.removed)
	return w.Data(), nil
}

// liveSize returns the length of the encoding of s without its tombstones:
// without the removed tags, the elements left without tags and the removed
// set (tech.md §5.3, TombstoneBytes).
func (s *State) liveSize() int {
	live := make(map[string]dots, len(s.adds))
	for e, ds := range s.adds {
		for d := range ds {
			if _, gone := s.removed[d]; gone {
				continue
			}
			if live[e] == nil {
				live[e] = dots{}
			}
			live[e][d] = struct{}{}
		}
	}
	var w codec.Writer
	w.Header(uint8(crdt.KindORSet))
	writeAdds(&w, live)
	writeDots(&w, nil)
	return len(w.Data())
}

// writeAdds writes elements with their tags by ascending element.
func writeAdds(w *codec.Writer, adds map[string]dots) {
	w.Count(len(adds))
	for _, e := range codec.SortedKeys(adds) {
		w.Text(e)
		writeDots(w, adds[e])
	}
}

func writeDots(w *codec.Writer, ds dots) {
	w.Count(len(ds))
	for _, d := range sortedDots(ds) {
		w.Dot(d)
	}
}

// UnmarshalBinary replaces s with the decoded state. Only the canonical
// encoding of a state that some history can reach is accepted: no element
// without tags, no zero dot counter, no tag on two elements. A tombstone
// without its add is valid, since a remove delta carries only tags. On error
// s is unchanged.
func (s *State) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindORSet))
	adds := readAdds(r)
	removed := readDots(r)
	if err := r.Finish(); err != nil {
		return fmt.Errorf("orset: decode state: %w", err)
	}
	s.adds, s.removed = adds, removed
	return nil
}

// readAdds reads elements with their tags: strictly ascending elements,
// none without tags, no tag on two elements.
func readAdds(r *codec.Reader) map[string]dots {
	n := r.Count(minElemSize)
	adds := make(map[string]dots, n)
	tagged := dots{}
	var prev string
	for i := 0; i < n && r.Err() == nil; i++ {
		e := r.Text()
		ds := readDots(r)
		switch {
		case r.Err() != nil:
		case i > 0 && e <= prev:
			r.Fail("elements not strictly ascending")
		case len(ds) == 0:
			r.Fail("element %q without tags", e)
		}
		for d := range ds {
			if _, ok := tagged[d]; ok {
				r.Fail("dot %v tags two elements", d)
			}
			tagged[d] = struct{}{}
		}
		adds[e] = ds
		prev = e
	}
	return adds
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

// Encoding of OpSet: kind, version, then the tags as a collection of
// (element, collection of dots) by ascending element, the adds part of the
// State encoding without the tombstones.
//
// Encoding of an op body: one op tag byte, then the fields of the op.

// Op tags in the order of the Op row of tech.md §5.4.
const (
	opAdd    byte = 1
	opRemove byte = 2
)

// MarshalBinary encodes the body of the op: tag, element, dot. It never
// fails.
func (o AddOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opAdd)
	w.Text(o.Elem)
	w.Dot(o.Dot)
	return w.Data(), nil
}

// UnmarshalBinary replaces o with the decoded op body. A zero dot counter
// is corrupt.
func (o *AddOp) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	if tag := r.Byte(); r.Err() == nil && tag != opAdd {
		r.Fail("op tag %d, want %d", tag, opAdd)
	}
	e := r.Text()
	d := r.Dot()
	if r.Err() == nil && d.Counter == 0 {
		r.Fail("dot counter 0")
	}
	if err := r.Finish(); err != nil {
		return fmt.Errorf("orset: decode add op: %w", err)
	}
	o.Elem, o.Dot = e, d
	return nil
}

// MarshalBinary encodes the body of the op: tag, element, then the dots in
// ascending order. It never fails.
func (o RemoveOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opRemove)
	w.Text(o.Elem)
	w.Count(len(o.Dots))
	for _, d := range o.Dots {
		w.Dot(d)
	}
	return w.Data(), nil
}

// UnmarshalBinary replaces o with the decoded op body. The dots must be
// strictly ascending with non-zero counters, and there must be one: a
// remove without tags is never issued.
func (o *RemoveOp) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	if tag := r.Byte(); r.Err() == nil && tag != opRemove {
		r.Fail("op tag %d, want %d", tag, opRemove)
	}
	e := r.Text()
	ds := sortedDots(readDots(r))
	if r.Err() == nil && len(ds) == 0 {
		r.Fail("remove of %q without tags", e)
	}
	if err := r.Finish(); err != nil {
		return fmt.Errorf("orset: decode remove op: %w", err)
	}
	o.Elem, o.Dots = e, ds
	return nil
}

// MarshalBinary encodes the local state of the op variant. It never fails.
func (s *OpSet) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindORSet))
	writeAdds(&w, s.tags)
	return w.Data(), nil
}

// UnmarshalBinary replaces s with the decoded state, under the checks of
// the adds part of State. On error s is unchanged.
func (s *OpSet) UnmarshalBinary(data []byte) error {
	r := codec.NewReader(data)
	r.Header(uint8(crdt.KindORSet))
	tags := readAdds(r)
	if err := r.Finish(); err != nil {
		return fmt.Errorf("orset: decode op state: %w", err)
	}
	s.tags = tags
	return nil
}
