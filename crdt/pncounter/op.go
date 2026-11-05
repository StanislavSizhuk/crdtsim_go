package pncounter

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

var _ crdt.OpCRDT = (*OpCounter)(nil)

// AddOp is the op of the op-based counter: value += Delta. An increment by
// n is Delta n, a decrement Delta −n. Additions commute, so any delivery
// order of concurrent ops gives the same value.
type AddOp struct {
	Delta int64
}

// OpCounter is the op-based PN-Counter. It only needs the running value:
// the causal layer delivers every op exactly once, so no per-replica
// entries are required to make delivery idempotent.
type OpCounter struct {
	value int64
}

// NewOpCounter returns a counter with value 0.
func NewOpCounter() *OpCounter {
	return &OpCounter{}
}

// Add returns the encoded body of AddOp{delta}. It does not change c: the
// local op is applied through ApplyOp, like a remote one.
func (c *OpCounter) Add(delta int64) []byte {
	b, _ := AddOp{Delta: delta}.MarshalBinary()
	return b
}

// ApplyOp applies one encoded AddOp. The value wraps modulo 2^64, like the
// value of the state variant.
func (c *OpCounter) ApplyOp(body []byte) error {
	var op AddOp
	if err := op.UnmarshalBinary(body); err != nil {
		return fmt.Errorf("pncounter: apply op: %w", err)
	}
	c.value = int64(uint64(c.value) + uint64(op.Delta))
	return nil
}

// Value returns the sum of all applied deltas.
func (c *OpCounter) Value() int64 {
	return c.value
}

// ValueBytes returns the value in the same canonical form as State.
func (c *OpCounter) ValueBytes() []byte {
	var w codec.Writer
	w.Varint(c.value)
	return w.Data()
}

// Stats reports the sizes of c: one user-visible value, no tombstones, no
// user payload.
func (c *OpCounter) Stats() crdt.Stats {
	b, _ := c.MarshalBinary()
	return crdt.Stats{Live: 1, StateBytes: len(b)}
}
