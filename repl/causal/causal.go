package causal

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

type Op struct {
	Dot  clock.Dot
	Deps clock.VersionVector
	Body []byte
}

func (o Op) Encode(w *codec.Writer) {
	w.Dot(o.Dot)
	w.VersionVector(o.Deps)
	w.Bytes(o.Body)
}

func DecodeOp(r *codec.Reader) Op {
	o := Op{Dot: r.Dot(), Deps: r.VersionVector(), Body: r.Bytes()}
	switch {
	case r.Err() != nil:
	case o.Dot.Counter == 0:
		r.Fail("op with counter 0")
	case o.Deps.Get(o.Dot.Replica) != o.Dot.Counter-1:
		r.Fail("op %v depends on %d ops of its origin, want %d", o.Dot, o.Deps.Get(o.Dot.Replica), o.Dot.Counter-1)
	}
	return o
}

func size(op Op) int {
	var w codec.Writer
	op.Encode(&w)
	return len(w.Data())
}

type Layer struct {
	self  clock.ReplicaID
	apply func(Op) error

	vv  clock.VersionVector
	log []Op

	pending map[clock.ReplicaID]map[uint64]Op
	waiting int

	bytes int
}

func New(self clock.ReplicaID, apply func(Op) error) *Layer {
	return &Layer{self: self, apply: apply, vv: clock.VersionVector{}, pending: map[clock.ReplicaID]map[uint64]Op{}}
}

func (l *Layer) Local(body []byte) (Op, error) {
	op := Op{Dot: clock.Dot{Replica: l.self, Counter: l.vv[l.self] + 1}, Deps: l.vv.Clone(), Body: body}
	if err := l.deliver(op); err != nil {
		return Op{}, err
	}
	l.bytes += size(op)
	return op, l.deliverReady()
}

// Receive drops duplicates. Op (r, n) is ready when VV[r] = n-1 and VV[k] >=
// Deps[k] for every other k; until then it waits.
func (l *Layer) Receive(op Op) error {
	d := op.Dot
	switch {
	case d.Counter == 0:
		return fmt.Errorf("causal: op with counter 0: %w", codec.ErrCorrupt)
	case l.vv.Contains(d):
		return nil
	case d.Replica == l.self:
		return fmt.Errorf("causal: op %v of this replica was never issued: %w", d, codec.ErrCorrupt)
	}
	q := l.pending[d.Replica]
	if _, ok := q[d.Counter]; ok {
		return nil
	}
	if q == nil {
		q = map[uint64]Op{}
		l.pending[d.Replica] = q
	}
	q[d.Counter] = op
	l.waiting++
	l.bytes += size(op)
	return l.deliverReady()
}

func (l *Layer) VV() clock.VersionVector {
	return l.vv.Clone()
}

func (l *Layer) Log() []Op {
	return l.log
}

func (l *Layer) Pending() int {
	return l.waiting
}

func (l *Layer) Bytes() int {
	return l.bytes
}

// deliverReady visits origins in ascending order, so the log does not depend
// on map iteration.
func (l *Layer) deliverReady() error {
	for progress := true; progress && l.waiting > 0; {
		progress = false
		for _, r := range codec.SortedKeys(l.pending) {
			q := l.pending[r]
			for {
				// only the next op of r can satisfy VV[r] = n−1
				op, ok := q[l.vv[r]+1]
				if !ok || !l.ready(op) {
					break
				}
				delete(q, op.Dot.Counter)
				l.waiting--
				if err := l.deliver(op); err != nil {
					// the op is dropped; a later copy is tried again
					l.bytes -= size(op)
					return err
				}
				progress = true
			}
			if len(q) == 0 {
				delete(l.pending, r)
			}
		}
	}
	return nil
}

func (l *Layer) ready(op Op) bool {
	for k, n := range op.Deps {
		if k != op.Dot.Replica && l.vv[k] < n {
			return false
		}
	}
	return true
}

func (l *Layer) deliver(op Op) error {
	if l.apply != nil {
		if err := l.apply(op); err != nil {
			return fmt.Errorf("causal: apply op %v: %w", op.Dot, err)
		}
	}
	l.vv[op.Dot.Replica] = op.Dot.Counter
	l.log = append(l.log, op)
	return nil
}
