package statesync_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/gcounter"
	"github.com/StanislavSizhuk/crdtsim/repl/statesync"
)

// maxTime is a minimal Clocked lattice: the largest timestamp seen. It lets
// the test check the Lamport rule, which gcounter does not exercise.
type maxTime struct{ t uint64 }

func (m *maxTime) Join(o *maxTime)                { m.t = max(m.t, o.t) }
func (m *maxTime) Leq(o *maxTime) bool            { return m.t <= o.t }
func (m *maxTime) Clone() *maxTime                { return &maxTime{m.t} }
func (m *maxTime) MaxTime() uint64                { return m.t }
func (m *maxTime) ValueBytes() []byte             { return binary.AppendUvarint(nil, m.t) }
func (m *maxTime) Stats() crdt.Stats              { return crdt.Stats{} }
func (m *maxTime) MarshalBinary() ([]byte, error) { return m.ValueBytes(), nil }
func (m *maxTime) UnmarshalBinary(b []byte) error {
	t, n := binary.Uvarint(b)
	if n <= 0 || n != len(b) {
		return errors.New("bad maxTime")
	}
	m.t = t
	return nil
}

func TestMergeObservesClock(t *testing.T) {
	c := clock.NewLamportClock(1)
	r := statesync.New(func() *maxTime { return &maxTime{} }, c)
	remote, _ := (&maxTime{t: 41}).MarshalBinary()
	if err := r.Merge(remote); err != nil {
		t.Fatal(err)
	}
	if ts := c.Tick(); ts.Time != 42 {
		t.Fatalf("Tick() after merging time 41 = %d, want 42", ts.Time)
	}
}

func TestMergeJoinsAndSnapshotEncodes(t *testing.T) {
	a := statesync.New(gcounter.New, clock.NewLamportClock(1))
	b := statesync.New(gcounter.New, clock.NewLamportClock(2))
	a.State().Inc(1, 2)
	b.State().Inc(2, 3)
	snap, err := b.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Merge(snap); err != nil {
		t.Fatal(err)
	}
	if got := a.State().Value(); got != 5 {
		t.Fatalf("value after merge = %d, want 5", got)
	}
	want, _ := b.State().MarshalBinary()
	if !bytes.Equal(snap, want) {
		t.Fatal("Snapshot differs from MarshalBinary of the state")
	}
}

func TestMergeRejectsCorruptStateUnchanged(t *testing.T) {
	r := statesync.New(gcounter.New, clock.NewLamportClock(1))
	r.State().Inc(1, 1)
	before, _ := r.Snapshot()
	if err := r.Merge([]byte{1, 1, 1, 1, 0}); err == nil {
		t.Fatal("corrupt state accepted")
	}
	if after, _ := r.Snapshot(); !bytes.Equal(before, after) {
		t.Fatal("a rejected state changed the replica")
	}
}
