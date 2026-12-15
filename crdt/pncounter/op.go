package pncounter

import (
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

var _ crdt.OpCRDT = (*OpCounter)(nil)

type AddOp struct {
	Delta int64
}

type OpCounter struct {
	value int64
}

func NewOpCounter() *OpCounter {
	return &OpCounter{}
}

func (c *OpCounter) Add(delta int64) []byte {
	b, _ := AddOp{Delta: delta}.MarshalBinary()
	return b
}

func (c *OpCounter) ApplyOp(body []byte) error {
	var op AddOp
	if err := op.UnmarshalBinary(body); err != nil {
		return fmt.Errorf("pncounter: apply op: %w", err)
	}
	c.value = int64(uint64(c.value) + uint64(op.Delta))
	return nil
}

func (c *OpCounter) Value() int64 {
	return c.value
}

func (c *OpCounter) ValueBytes() []byte {
	var w codec.Writer
	w.Varint(c.value)
	return w.Data()
}

func (c *OpCounter) Stats() crdt.Stats {
	b, _ := c.MarshalBinary()
	return crdt.Stats{Live: 1, StateBytes: len(b)}
}
