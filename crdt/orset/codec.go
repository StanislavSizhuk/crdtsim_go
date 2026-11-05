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
	w.Count(len(s.adds))
	for _, e := range codec.SortedKeys(s.adds) {
		w.Text(e)
		writeDots(&w, s.adds[e])
	}
	writeDots(&w, s.removed)
	return w.Data(), nil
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
	removed := readDots(r)
	if err := r.Finish(); err != nil {
		return fmt.Errorf("orset: decode state: %w", err)
	}
	s.adds, s.removed = adds, removed
	return nil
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
