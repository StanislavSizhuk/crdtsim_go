package pncounter_test

import (
	"bytes"
	"math"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/pncounter"
)

func varint(v int64) []byte {
	var w codec.Writer
	w.Varint(v)
	return w.Data()
}

// T10, examples from the definition in tech.md §5.4: the value is
// sum(P) − sum(N), and Join is componentwise.
func TestValueExamples(t *testing.T) {
	type step struct {
		replica int // index into the replicas of the example
		dec     bool
		n       uint64
	}
	tests := []struct {
		name  string
		steps []step
		syncs bool // join all replicas into replica 0 at the end
		want  int64
	}{
		{name: "empty", want: 0},
		{name: "increments", steps: []step{{0, false, 2}, {0, false, 3}}, want: 5},
		{name: "decrements go below zero", steps: []step{{0, true, 4}, {0, false, 1}}, want: -3},
		{name: "by zero", steps: []step{{0, false, 0}, {0, true, 0}}, want: 0},
		{name: "unsynced replicas see only their own", steps: []step{{0, false, 2}, {1, true, 5}}, want: 2},
		{name: "synced replicas sum", steps: []step{{0, false, 2}, {1, true, 5}, {2, false, 1}, {2, true, 1}}, syncs: true, want: -3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rs := []*pncounter.State{pncounter.New(), pncounter.New(), pncounter.New()}
			for _, s := range tt.steps {
				if s.dec {
					rs[s.replica].Dec(replicaID(s.replica), s.n)
				} else {
					rs[s.replica].Inc(replicaID(s.replica), s.n)
				}
			}
			if tt.syncs {
				for _, r := range rs[1:] {
					rs[0].Join(r)
				}
			}
			if got := rs[0].Value(); got != tt.want {
				t.Errorf("Value() = %d, want %d", got, tt.want)
			}
			if got := rs[0].ValueBytes(); !bytes.Equal(got, varint(tt.want)) {
				t.Errorf("ValueBytes() = %x, want varint %d", got, tt.want)
			}
		})
	}
}

// A delta carries the replica's new total of P or N, not the step, so
// joining it twice or late is harmless.
func TestDeltas(t *testing.T) {
	s := pncounter.New()
	s.Inc(1, 2)
	s.Dec(1, 7)
	s.Inc(2, 10)
	if got := s.Inc(1, 3).Value(); got != 5 {
		t.Errorf("Inc delta value = %d, want 5 (the new P entry of replica 1)", got)
	}
	if got := s.Dec(1, 1).Value(); got != -8 {
		t.Errorf("Dec delta value = %d, want -8 (the new N entry of replica 1)", got)
	}
	if got := pncounter.New().Dec(1, 0).Value(); got != 0 {
		t.Errorf("delta of Dec by 0 on an empty counter = %d, want 0", got)
	}
}

// Join is the maximum per replica in each component, not a sum: merging a
// copy that already holds an update does not count it twice, and a
// decrement is not cancelled by an increment of the same replica.
func TestJoinIsComponentwiseMaximum(t *testing.T) {
	a := pncounter.New()
	a.Inc(1, 3)
	b := a.Clone()
	b.Dec(1, 2)
	a.Inc(1, 1)
	a.Join(b)
	a.Join(b)
	if got := a.Value(); got != 2 {
		t.Errorf("Value() = %d, want 2 (P{1:4} − N{1:2})", got)
	}
}

// The value is int64(sum(P) − sum(N)) modulo 2^64 (tech.md §5.4).
func TestValueWraps(t *testing.T) {
	s := pncounter.New()
	s.Inc(1, math.MaxInt64)
	s.Inc(2, 1)
	if got := s.Value(); got != math.MinInt64 {
		t.Errorf("Value() = %d, want MinInt64", got)
	}
	s.Dec(3, 1)
	if got := s.Value(); got != math.MaxInt64 {
		t.Errorf("Value() = %d, want MaxInt64", got)
	}
}

func TestZeroValueIsBottom(t *testing.T) {
	var z pncounter.State
	if !z.Leq(pncounter.New()) || !pncounter.New().Leq(&z) {
		t.Fatal("zero State is not equal to New()")
	}
	z.Dec(3, 1)
	var j pncounter.State
	j.Join(&z)
	if j.Value() != -1 {
		t.Fatalf("Join into the zero State: value %d, want -1", j.Value())
	}
	var i pncounter.State
	i.Inc(3, 2)
	if i.Value() != 2 {
		t.Fatalf("Inc on the zero State: value %d, want 2", i.Value())
	}
}

func TestCloneIsDeep(t *testing.T) {
	a := pncounter.New()
	a.Inc(1, 1)
	a.Dec(1, 1)
	c := a.Clone()
	c.Inc(1, 1)
	c.Dec(2, 5)
	if a.Value() != 0 {
		t.Fatalf("changing the clone changed the original: value %d", a.Value())
	}
}

// The state is P, then N, each as a version vector (tech.md §5.4).
func TestEncodingLayout(t *testing.T) {
	s := pncounter.New()
	s.Inc(2, 3)
	s.Inc(1, 300)
	s.Dec(5, 1)
	var w codec.Writer
	w.Header(uint8(crdt.KindPNCounter))
	w.Count(2)
	w.Uvarint(1)
	w.Uvarint(300)
	w.Uvarint(2)
	w.Uvarint(3)
	w.Count(1)
	w.Uvarint(5)
	w.Uvarint(1)
	if got := enc(t, s); !bytes.Equal(got, w.Data()) {
		t.Errorf("MarshalBinary() = %x, want %x", got, w.Data())
	}
}

func TestStats(t *testing.T) {
	s := pncounter.New()
	s.Inc(1, 300)
	s.Dec(2, 1)
	want := crdt.Stats{Live: 1, Tombstones: 0, StateBytes: len(enc(t, s)), PayloadBytes: 0}
	if got := s.Stats(); got != want {
		t.Errorf("Stats() = %+v, want %+v", got, want)
	}
}

// An update that wraps the replica's own entry would make the mutator
// deflationary, so it is an invariant violation.
func TestOverflowPanics(t *testing.T) {
	for name, mut := range map[string]func(*pncounter.State, uint64){
		"Inc": func(s *pncounter.State, n uint64) { s.Inc(1, n) },
		"Dec": func(s *pncounter.State, n uint64) { s.Dec(1, n) },
	} {
		t.Run(name, func(t *testing.T) {
			s := pncounter.New()
			mut(s, math.MaxUint64)
			defer func() {
				if recover() == nil {
					t.Errorf("%s past MaxUint64 did not panic", name)
				}
			}()
			mut(s, 1)
		})
	}
}
