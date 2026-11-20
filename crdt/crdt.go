package crdt

import (
	"encoding"
	"errors"
)

type Kind uint8

const (
	KindGCounter Kind = iota + 1
	KindPNCounter
	KindLWWRegister
	KindORSet
	KindORMap
	KindRGA
	KindListDoc
	KindBaselineLWW
)

type Lattice[T any] interface {
	Join(other T)
	Leq(other T) bool
	Clone() T
	encoding.BinaryMarshaler
	encoding.BinaryUnmarshaler
	Viewer
	Measurable
}

type OpCRDT interface {
	ApplyOp(body []byte) error
	encoding.BinaryMarshaler
	Viewer
	Measurable
}

type Viewer interface {
	ValueBytes() []byte
}

type Differ[T any] interface {
	// Diff returns the part of the receiver that x lacks, bottom if x has all of
	// it.
	Diff(x T) T
}

type Clocked interface {
	MaxTime() uint64
}

type Measurable interface {
	Stats() Stats
}

type Stats struct {
	Live           int
	Tombstones     int
	StateBytes     int
	PayloadBytes   int
	TombstoneBytes int
}

var ErrNoop = errors.New("op not applicable to local view")
