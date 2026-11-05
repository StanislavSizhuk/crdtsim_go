package causal

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

// Op is one operation with its causal metadata (tech.md §6.2): the dot its
// origin drew and the origin's version vector right before the op. Package
// repl puts it on the wire as EncodedOp.
type Op struct {
	Dot  clock.Dot
	Deps clock.VersionVector // VV of the origin right before the op
	Body []byte
}

// Layer delivers ops exactly once and in causal order (tech.md §6.3): it
// keeps the version vector of delivered ops, the log of delivered ops in
// delivery order and the ops that wait for their causal past.
//
// Like the other protocol packages it deals in plain values, not in wire
// messages, so repl can import it.
type Layer struct {
	self  clock.ReplicaID
	apply func(Op) error // nil: store and forward only, as the op-mode relay does

	vv  clock.VersionVector
	log []Op

	// pending[r][n] is the received op (r, n) that is not deliverable yet.
	pending map[clock.ReplicaID]map[uint64]Op
	waiting int
}

// New returns the layer of replica self with nothing delivered. apply
// applies one delivered op to the replica's state; an op whose apply fails
// is not delivered. A nil apply makes a layer that only stores ops, the
// layer of the op-mode relay (D12).
func New(self clock.ReplicaID, apply func(Op) error) *Layer {
	return &Layer{self: self, apply: apply, vv: clock.VersionVector{}, pending: map[clock.ReplicaID]map[uint64]Op{}}
}

// Local issues an op of this replica with the given body: its dot is
// (self, VV[self]+1) and its dependencies are the delivered ops. The op is
// applied and logged like a delivered remote op. If apply fails, nothing
// changes.
func (l *Layer) Local(body []byte) (Op, error) {
	op := Op{Dot: clock.Dot{Replica: l.self, Counter: l.vv[l.self] + 1}, Deps: l.vv.Clone(), Body: body}
	if err := l.deliver(op); err != nil {
		return Op{}, err
	}
	return op, l.deliverReady()
}

// Receive takes one op from the network. A duplicate of a delivered or of
// a waiting op is dropped. Otherwise the op waits until it is ready, which
// may be right away: op (r, n) is ready when VV[r] = n−1 and VV[k] ≥
// Deps[k] for every other replica k. Every delivery rechecks the waiting
// ops. An op with counter 0, or an op of this replica that it never issued,
// is corrupt.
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
	return l.deliverReady()
}

// VV returns a copy of the version vector of the delivered ops.
func (l *Layer) VV() clock.VersionVector {
	return l.vv.Clone()
}

// Log returns the delivered ops in delivery order. The slice and the ops
// are the layer's own and must not be modified.
func (l *Layer) Log() []Op {
	return l.log
}

// Pending returns the number of received ops that wait for their causal
// past.
func (l *Layer) Pending() int {
	return l.waiting
}

// deliverReady delivers waiting ops until none is ready. Origins are
// visited in ascending ID order, so the delivery order, and with it the
// log, does not depend on map iteration.
func (l *Layer) deliverReady() error {
	for progress := true; progress && l.waiting > 0; {
		progress = false
		for _, r := range codec.SortedKeys(l.pending) {
			q := l.pending[r]
			for {
				// Only the next op of r can satisfy VV[r] = n−1.
				op, ok := q[l.vv[r]+1]
				if !ok || !l.ready(op) {
					break
				}
				delete(q, op.Dot.Counter)
				l.waiting--
				if err := l.deliver(op); err != nil {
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

// ready checks the dependencies on other replicas; the caller checked the
// origin's own counter.
func (l *Layer) ready(op Op) bool {
	for k, n := range op.Deps {
		if k != op.Dot.Replica && l.vv[k] < n {
			return false
		}
	}
	return true
}

// deliver applies op and records it as delivered.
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
