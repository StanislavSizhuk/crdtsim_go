package gcounter

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
)

var _ crdt.OpCRDT = (*OpCounter)(nil)

// IncOp is the op of the op-based counter: value += N. Additions commute, so
// any delivery order of concurrent ops gives the same value.
type IncOp struct {
	N uint64
}

// OpCounter is the op-based G-Counter. It only needs the running sum: the
// causal layer delivers every op exactly once, so no per-replica entries are
// required to make delivery idempotent.
type OpCounter struct {
	value uint64
}

// NewOpCounter returns a counter with value 0.
func NewOpCounter() *OpCounter {
	return &OpCounter{}
}

// Inc returns the encoded body of IncOp{n}. It does not change c: the local
// op is applied through ApplyOp, like a remote one.
func (c *OpCounter) Inc(n uint64) []byte {
	b, _ := IncOp{N: n}.MarshalBinary()
	return b
}

// ApplyOp applies one encoded IncOp. The sum wraps modulo 2^64, like the sum
// of the state variant.
func (c *OpCounter) ApplyOp(body []byte) error {
	var op IncOp
	if err := op.UnmarshalBinary(body); err != nil {
		return fmt.Errorf("gcounter: apply op: %w", err)
	}
	c.value += op.N
	return nil
}

// Value returns the sum of all applied increments.
func (c *OpCounter) Value() uint64 {
	return c.value
}

// ValueBytes returns the value in the same canonical form as State.
func (c *OpCounter) ValueBytes() []byte {
	return valueBytes(c.value)
}

// Stats reports the sizes of c: one user-visible value, no tombstones, no
// user payload.
func (c *OpCounter) Stats() crdt.Stats {
	b, _ := c.MarshalBinary()
	return crdt.Stats{Live: 1, StateBytes: len(b)}
}
