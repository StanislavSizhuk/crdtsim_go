package gcounter

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
)

var _ crdt.OpCRDT = (*OpCounter)(nil)

type IncOp struct {
	N uint64
}

type OpCounter struct {
	value uint64
}

func NewOpCounter() *OpCounter {
	return &OpCounter{}
}

func (c *OpCounter) Inc(n uint64) []byte {
	b, _ := IncOp{N: n}.MarshalBinary()
	return b
}

func (c *OpCounter) ApplyOp(body []byte) error {
	var op IncOp
	if err := op.UnmarshalBinary(body); err != nil {
		return fmt.Errorf("gcounter: apply op: %w", err)
	}
	c.value += op.N
	return nil
}

func (c *OpCounter) Value() uint64 {
	return c.value
}

func (c *OpCounter) ValueBytes() []byte {
	return valueBytes(c.value)
}

func (c *OpCounter) Stats() crdt.Stats {
	b, _ := c.MarshalBinary()
	return crdt.Stats{Live: 1, StateBytes: len(b)}
}
