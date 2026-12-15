package ormap

import (
	"bytes"
	"fmt"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
)

var (
	_ crdt.OpCRDT  = (*OpMap)(nil)
	_ crdt.Clocked = (*OpMap)(nil)
)

type PutOp struct {
	Key      string
	Value    []byte
	Dot      clock.Dot
	TS       clock.Lamport
	Replaces []clock.Dot
}

type DeleteOp struct {
	Key  string
	Dots []clock.Dot
}

type OpMap struct {
	entries map[string]writes
	keyOf   map[clock.Dot]string
	maxTime uint64
}

func NewOpMap() *OpMap {
	return &OpMap{entries: map[string]writes{}, keyOf: map[clock.Dot]string{}}
}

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

func (m *OpMap) Delete(k string) ([]byte, error) {
	if len(m.entries[k]) == 0 {
		return nil, fmt.Errorf("ormap: delete %q: %w", k, crdt.ErrNoop)
	}
	b, _ := DeleteOp{Key: k, Dots: sortedDots(m.entries[k])}.MarshalBinary()
	return b, nil
}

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

func (m *OpMap) Get(k string) ([]byte, bool) {
	e, ok := m.winner(k)
	return bytes.Clone(e.value), ok
}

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

func (m *OpMap) Keys() []string {
	return codec.SortedKeys(m.entries)
}

func (m *OpMap) MaxTime() uint64 {
	return m.maxTime
}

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
