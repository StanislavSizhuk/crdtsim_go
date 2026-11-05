package orset

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

var _ crdt.OpCRDT = (*OpSet)(nil)

// AddOp tags Elem with the fresh Dot.
type AddOp struct {
	Elem string
	Dot  clock.Dot
}

// RemoveOp deletes the tags of Elem its issuer had observed. A tag added
// concurrently is not listed, so it survives: add wins.
type RemoveOp struct {
	Elem string
	Dots []clock.Dot
}

// OpSet is the op-based add-wins OR-Set. Causal delivery applies a remove
// after the adds it observed, so the remove can delete their tags outright:
// the op variant keeps no tombstones (D4).
type OpSet struct {
	// tags maps an element to its live tags. No element maps to an empty
	// set, so equal sets have equal maps.
	tags map[string]dots
}

// NewOpSet returns the empty set.
func NewOpSet() *OpSet {
	return &OpSet{tags: map[string]dots{}}
}

// Add returns the encoded body of AddOp{e, dot}. It does not change s: the
// local op is applied through ApplyOp, like a remote one. Like State.Add it
// panics on a zero dot counter.
func (s *OpSet) Add(e string, dot clock.Dot) []byte {
	if dot.Counter == 0 {
		panic("orset: Add with a zero dot counter")
	}
	b, _ := AddOp{Elem: e, Dot: dot}.MarshalBinary()
	return b
}

// Remove returns the encoded body of a RemoveOp of every tag of e held
// here. Without a tag of e it returns an error wrapping crdt.ErrNoop.
func (s *OpSet) Remove(e string) ([]byte, error) {
	if len(s.tags[e]) == 0 {
		return nil, fmt.Errorf("orset: remove %q: %w", e, crdt.ErrNoop)
	}
	b, _ := RemoveOp{Elem: e, Dots: sortedDots(s.tags[e])}.MarshalBinary()
	return b, nil
}

// ApplyOp applies one encoded AddOp or RemoveOp. A remove ignores tags not
// held here: a concurrent remove of the same element deleted them already.
// A body that fails to decode changes nothing.
func (s *OpSet) ApplyOp(body []byte) error {
	if len(body) > 0 && body[0] == opRemove {
		var op RemoveOp
		if err := op.UnmarshalBinary(body); err != nil {
			return fmt.Errorf("orset: apply op: %w", err)
		}
		ds := s.tags[op.Elem]
		for _, d := range op.Dots {
			delete(ds, d)
		}
		if len(ds) == 0 {
			delete(s.tags, op.Elem)
		}
		return nil
	}
	var op AddOp
	if err := op.UnmarshalBinary(body); err != nil {
		return fmt.Errorf("orset: apply op: %w", err)
	}
	ds := s.tags[op.Elem]
	if ds == nil {
		ds = dots{}
		s.tags[op.Elem] = ds
	}
	ds[op.Dot] = struct{}{}
	return nil
}

// Contains reports whether e has a tag.
func (s *OpSet) Contains(e string) bool {
	return len(s.tags[e]) > 0
}

// Elems returns the visible elements, sorted.
func (s *OpSet) Elems() []string {
	return codec.SortedKeys(s.tags)
}

// ValueBytes returns the value in the same canonical form as State.
func (s *OpSet) ValueBytes() []byte {
	elems := s.Elems()
	var w codec.Writer
	w.Count(len(elems))
	for _, e := range elems {
		w.Text(e)
	}
	return w.Data()
}

// Stats reports the sizes of s. Every element is visible; removed tags are
// gone, so there are no tombstones.
func (s *OpSet) Stats() crdt.Stats {
	b, _ := s.MarshalBinary()
	st := crdt.Stats{StateBytes: len(b)}
	for e := range s.tags {
		st.Live++
		st.PayloadBytes += len(e)
	}
	return st
}
