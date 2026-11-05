package ormap

import (
	"bytes"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

var (
	_ crdt.OpCRDT  = (*OpMap)(nil)
	_ crdt.Clocked = (*OpMap)(nil)
)

// PutOp writes Value to Key with the fresh Dot and timestamp TS, and
// deletes the writes of Key its issuer had observed (Replaces).
type PutOp struct {
	Key      string
	Value    []byte
	Dot      clock.Dot
	TS       clock.Lamport
	Replaces []clock.Dot
}

// DeleteOp deletes the writes of Key its issuer had observed. A write made
// concurrently is not listed, so it survives: add wins.
type DeleteOp struct {
	Key  string
	Dots []clock.Dot
}

// OpMap is the op-based OR-Map. Causal delivery applies an op after the
// writes it observed, so it can delete them outright: the op variant keeps
// no tombstones (D4). Among the writes of a key the largest timestamp gives
// the value, as in State.
type OpMap struct {
	// entries maps a key to its live writes. No key maps to an empty set.
	entries map[string]writes
	// keyOf maps the dot of every live write to its key, so a put finds a
	// dot that already carries a write without a scan.
	keyOf map[clock.Dot]string
	// maxTime is the largest time of every write applied, deleted ones
	// included, so MaxTime does not scan the writes after every op.
	maxTime uint64
}

// NewOpMap returns the empty map.
func NewOpMap() *OpMap {
	return &OpMap{entries: map[string]writes{}, keyOf: map[clock.Dot]string{}}
}

// Put returns the encoded body of a PutOp that writes v to k and replaces
// every write of k held here. It does not change m: the local op is applied
// through ApplyOp, like a remote one. Like State.Put it panics on a zero dot
// counter or a zero timestamp, and it copies v.
func (m *OpMap) Put(k string, v []byte, dot clock.Dot, ts clock.Lamport) []byte {
	switch {
	case dot.Counter == 0:
		panic("ormap: Put with a zero dot counter")
	case ts.Time == 0:
		panic("ormap: Put with a zero timestamp")
	}
	b, _ := PutOp{Key: k, Value: bytes.Clone(v), Dot: dot, TS: ts, Replaces: sortedDots(m.entries[k])}.MarshalBinary()
	return b
}

// Delete returns the encoded body of a DeleteOp of every write of k held
// here. Without a write of k it returns an error wrapping crdt.ErrNoop.
func (m *OpMap) Delete(k string) ([]byte, error) {
	if len(m.entries[k]) == 0 {
		return nil, fmt.Errorf("ormap: delete %q: %w", k, crdt.ErrNoop)
	}
	b, _ := DeleteOp{Key: k, Dots: sortedDots(m.entries[k])}.MarshalBinary()
	return b, nil
}

// ApplyOp applies one encoded PutOp or DeleteOp. Dots not held here are
// ignored: a concurrent op deleted them already. A dot that already carries
// a different write is corrupt. A body that fails changes nothing.
func (m *OpMap) ApplyOp(body []byte) error {
	if len(body) > 0 && body[0] == opDelete {
		var op DeleteOp
		if err := op.UnmarshalBinary(body); err != nil {
			return fmt.Errorf("ormap: apply op: %w", err)
		}
		m.remove(op.Key, op.Dots)
		return nil
	}
	var op PutOp
	if err := op.UnmarshalBinary(body); err != nil {
		return fmt.Errorf("ormap: apply op: %w", err)
	}
	e := entry{value: op.Value, ts: op.TS}
	if k, ok := m.keyOf[op.Dot]; ok {
		if have := m.entries[k][op.Dot]; k != op.Key || have.ts != e.ts || !bytes.Equal(have.value, e.value) {
			return fmt.Errorf("ormap: apply op: dot %v carries two different writes: %w", op.Dot, codec.ErrCorrupt)
		}
	}
	m.remove(op.Key, op.Replaces)
	ws := m.entries[op.Key]
	if ws == nil {
		ws = writes{}
		m.entries[op.Key] = ws
	}
	ws[op.Dot] = e
	m.keyOf[op.Dot] = op.Key
	m.maxTime = max(m.maxTime, op.TS.Time)
	return nil
}

// remove deletes the writes ds of k and drops k without writes.
func (m *OpMap) remove(k string, ds []clock.Dot) {
	ws := m.entries[k]
	for _, d := range ds {
		if _, ok := ws[d]; ok {
			delete(ws, d)
			delete(m.keyOf, d)
		}
	}
	if len(ws) == 0 {
		delete(m.entries, k)
	}
}

// Get returns a copy of the value of k and whether k is visible.
func (m *OpMap) Get(k string) ([]byte, bool) {
	e, ok := m.winner(k)
	return bytes.Clone(e.value), ok
}

// winner returns the write of k with the largest timestamp, ties broken by
// dot as in State.
func (m *OpMap) winner(k string) (entry, bool) {
	var best entry
	var bestDot clock.Dot
	found := false
	for d, e := range m.entries[k] {
		if !found || best.ts.Less(e.ts) || (best.ts == e.ts && compareDots(bestDot, d) < 0) {
			best, bestDot, found = e, d, true
		}
	}
	return best, found
}

// Keys returns the visible keys, sorted.
func (m *OpMap) Keys() []string {
	return codec.SortedKeys(m.entries)
}

// MaxTime returns the largest Lamport time of every write applied here,
// deleted ones included, like State.MaxTime. The replica observes it after
// every applied op, so its clock passes every write it applied. A decoded
// OpMap knows only the writes it holds.
func (m *OpMap) MaxTime() uint64 {
	return m.maxTime
}

// ValueBytes returns the value in the same canonical form as State.
func (m *OpMap) ValueBytes() []byte {
	keys := m.Keys()
	var w codec.Writer
	w.Count(len(keys))
	for _, k := range keys {
		e, _ := m.winner(k)
		w.Text(k)
		w.Bytes(e.value)
	}
	return w.Data()
}

// Stats reports the sizes of m. Every key is visible; deleted writes are
// gone, so there are no tombstones.
func (m *OpMap) Stats() crdt.Stats {
	b, _ := m.MarshalBinary()
	st := crdt.Stats{StateBytes: len(b)}
	for k := range m.entries {
		e, _ := m.winner(k)
		st.Live++
		st.PayloadBytes += len(k) + len(e.value)
	}
	return st
}
