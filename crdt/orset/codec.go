package orset

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

const minElemSize = 4

func (s *State) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindORSet))
	writeAdds(&w, s.adds)
	writeDots(&w, s.removed)
	return w.Data(), nil
}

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
	opAdd    byte = 1
	opRemove byte = 2
)

func (o AddOp) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Byte(opAdd)
	w.Text(o.Elem)
	w.Dot(o.Dot)
	return w.Data(), nil
}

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

func (s *OpSet) MarshalBinary() ([]byte, error) {
	var w codec.Writer
	w.Header(uint8(crdt.KindORSet))
	writeAdds(&w, s.tags)
	return w.Data(), nil
}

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
