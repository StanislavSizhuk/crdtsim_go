package gcounter_test

import (
	"bytes"
	"math"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/gcounter"
)

func uvarint(v uint64) []byte {
	var w codec.Writer
	w.Uvarint(v)
	return w.Data()
}

// Examples from the definition in tech.md §5.4: the value is the sum of the
// entries and Join is the pointwise maximum.
func TestValueExamples(t *testing.T) {
	type inc struct {
		replica int // index into the replicas of the example
		n       uint64
	}
	tests := []struct {
		name  string
		incs  []inc
		syncs bool // join all replicas into replica 0 at the end
		want  uint64
	}{
		{name: "empty", want: 0},
		{name: "one replica", incs: []inc{{0, 2}, {0, 3}}, want: 5},
		{name: "increment by zero", incs: []inc{{0, 0}}, want: 0},
		{name: "unsynced replicas see only their own", incs: []inc{{0, 2}, {1, 4}}, want: 2},
		{name: "synced replicas sum", incs: []inc{{0, 2}, {1, 4}, {2, 1}}, syncs: true, want: 7},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rs := []*gcounter.State{gcounter.New(), gcounter.New(), gcounter.New()}
			for _, in := range tt.incs {
				rs[in.replica].Inc(replicaID(in.replica), in.n)
			}
			if tt.syncs {
				for _, r := range rs[1:] {
					rs[0].Join(r)
				}
			}
			if got := rs[0].Value(); got != tt.want {
				t.Errorf("Value() = %d, want %d", got, tt.want)
			}
			if got := rs[0].ValueBytes(); !bytes.Equal(got, uvarint(tt.want)) {
				t.Errorf("ValueBytes() = %x, want uvarint %d", got, tt.want)
			}
		})
	}
}

// The delta of Inc is {r: new value}: it carries the replica's total, not the
// increment, so joining it twice or late is harmless.
func TestIncDelta(t *testing.T) {
	s := gcounter.New()
	s.Inc(1, 2)
	s.Inc(2, 10)
	d := s.Inc(1, 3)
	if got := d.Value(); got != 5 {
		t.Errorf("delta value = %d, want 5 (the new entry of replica 1)", got)
	}
	empty := gcounter.New().Inc(1, 0)
	if got := empty.Value(); got != 0 {
		t.Errorf("delta of Inc by 0 on an empty counter = %d, want 0", got)
	}
}

// Join is the maximum per replica, not a sum: merging a copy that already
// contains an increment does not count it twice.
func TestJoinTakesMaximum(t *testing.T) {
	a := gcounter.New()
	a.Inc(1, 3)
	b := a.Clone()
	b.Inc(1, 2)
	a.Join(b)
	a.Join(b)
	if got := a.Value(); got != 5 {
		t.Errorf("Value() = %d, want 5", got)
	}
}

func TestZeroValueIsBottom(t *testing.T) {
	var z gcounter.State
	if !z.Leq(gcounter.New()) || !gcounter.New().Leq(&z) {
		t.Fatal("zero State is not equal to New()")
	}
	z.Inc(3, 1)
	var j gcounter.State
	j.Join(&z)
	if j.Value() != 1 {
		t.Fatalf("Join into the zero State: value %d, want 1", j.Value())
	}
}

func TestCloneIsDeep(t *testing.T) {
	a := gcounter.New()
	a.Inc(1, 1)
	c := a.Clone()
	c.Inc(1, 1)
	c.Inc(2, 1)
	if a.Value() != 1 {
		t.Fatalf("changing the clone changed the original: value %d", a.Value())
	}
}

func TestStats(t *testing.T) {
	s := gcounter.New()
	s.Inc(1, 300)
	s.Inc(2, 1)
	b, _ := s.MarshalBinary()
	want := crdt.Stats{Live: 1, Tombstones: 0, StateBytes: len(b), PayloadBytes: 0}
	if got := s.Stats(); got != want {
		t.Errorf("Stats() = %+v, want %+v", got, want)
	}
}

func TestIncOverflowPanics(t *testing.T) {
	s := gcounter.New()
	s.Inc(1, math.MaxUint64)
	defer func() {
		if recover() == nil {
			t.Error("Inc past MaxUint64 did not panic")
		}
	}()
	s.Inc(1, 1)
}
