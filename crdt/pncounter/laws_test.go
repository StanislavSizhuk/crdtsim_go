package pncounter_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/pncounter"
)

// Laws T1–T8 of tech.md §13.2. States come from random histories of mutators
// and merges on several replicas, never from arbitrary structures, so every
// tested state is reachable.

const maxReplicas = 4

// genSnapshots runs a random history and returns a copy of every replica
// state after every step. Picking from these gives concurrent states as well
// as earlier and later states of one replica.
func genSnapshots(t *rapid.T) []*pncounter.State {
	n := rapid.IntRange(1, maxReplicas).Draw(t, "replicas")
	states := make([]*pncounter.State, n)
	snaps := []*pncounter.State{pncounter.New()}
	for i := range states {
		states[i] = pncounter.New()
	}
	steps := rapid.IntRange(0, 25).Draw(t, "steps")
	for range steps {
		i := rapid.IntRange(0, n-1).Draw(t, "replica")
		if rapid.Bool().Draw(t, "merge") {
			states[i].Join(states[rapid.IntRange(0, n-1).Draw(t, "from")])
		} else {
			mutator{dec: rapid.Bool().Draw(t, "dec"), r: replicaID(i), n: rapid.Uint64Range(0, 5).Draw(t, "n")}.apply(states[i])
		}
		snaps = append(snaps, states[i].Clone())
	}
	return snaps
}

func pick(t *rapid.T, snaps []*pncounter.State, label string) *pncounter.State {
	return snaps[rapid.IntRange(0, len(snaps)-1).Draw(t, label)].Clone()
}

func replicaID(i int) clock.ReplicaID {
	return clock.ReplicaID(i + 1)
}

// mutator is one random application of Inc or Dec, drawn once and
// replayable on several copies of a state.
type mutator struct {
	dec bool
	r   clock.ReplicaID
	n   uint64
}

func genMutator(t *rapid.T) mutator {
	return mutator{
		dec: rapid.Bool().Draw(t, "mut dec"),
		r:   replicaID(rapid.IntRange(0, maxReplicas-1).Draw(t, "mut replica")),
		n:   rapid.Uint64Range(0, 5).Draw(t, "mut n"),
	}
}

func (m mutator) apply(s *pncounter.State) *pncounter.State {
	if m.dec {
		return s.Dec(m.r, m.n)
	}
	return s.Inc(m.r, m.n)
}

func enc(t interface{ Fatalf(string, ...any) }, s *pncounter.State) []byte {
	b, err := s.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func join(a, b *pncounter.State) *pncounter.State {
	c := a.Clone()
	c.Join(b)
	return c
}

func equal(t *rapid.T, a, b *pncounter.State) bool {
	return bytes.Equal(enc(t, a), enc(t, b))
}

func TestT1Commutativity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		if !equal(t, join(a, b), join(b, a)) {
			t.Fatalf("a⊔b != b⊔a")
		}
	})
}

func TestT2Associativity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b, c := pick(t, s, "a"), pick(t, s, "b"), pick(t, s, "c")
		if !equal(t, join(join(a, b), c), join(a, join(b, c))) {
			t.Fatalf("(a⊔b)⊔c != a⊔(b⊔c)")
		}
	})
}

func TestT3Idempotence(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := pick(t, genSnapshots(t), "a")
		if !equal(t, join(a, a), a) {
			t.Fatalf("a⊔a != a")
		}
	})
}

// Join must not change or retain its argument.
func TestJoinLeavesArgumentAlone(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		before := enc(t, b)
		a.Join(b)
		a.Inc(1, 1)
		a.Dec(1, 1)
		if !bytes.Equal(enc(t, b), before) {
			t.Fatalf("Join changed its argument")
		}
	})
}

func TestT4Inflation(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pick(t, genSnapshots(t), "s")
		m := s.Clone()
		genMutator(t).apply(m)
		if !s.Leq(m) {
			t.Fatalf("s ⋢ m(s)")
		}
	})
}

func TestT5DeltaCorrectness(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pick(t, genSnapshots(t), "s")
		mut := genMutator(t)
		full := s.Clone()
		delta := mut.apply(full)
		if !equal(t, full, join(s, delta)) {
			t.Fatalf("m(s) != s ⊔ mδ(s)")
		}
	})
}

func TestT6OrderConsistency(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		if leq, joinIsB := a.Leq(b), equal(t, join(a, b), b); leq != joinIsB {
			t.Fatalf("a ⊑ b is %v but a⊔b == b is %v", leq, joinIsB)
		}
	})
}

// T7: Decode(Encode(s)) == s, and equal states (a ⊑ b and b ⊑ a) encode to
// equal bytes while different states do not.
func TestT7Codec(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		var d pncounter.State
		if err := d.UnmarshalBinary(enc(t, a)); err != nil {
			t.Fatalf("UnmarshalBinary: %v", err)
		}
		if !a.Leq(&d) || !d.Leq(a) || !equal(t, &d, a) || d.Value() != a.Value() {
			t.Fatalf("decoded state differs from the original")
		}
		if same, eq := a.Leq(b) && b.Leq(a), equal(t, a, b); same != eq {
			t.Fatalf("states equal = %v but bytes equal = %v", same, eq)
		}
	})
}

func TestUnmarshalRejectsCorruptInput(t *testing.T) {
	k, v := uint8(crdt.KindPNCounter), codec.Version
	tests := []struct {
		name string
		in   []byte
	}{
		{"empty", nil},
		{"wrong kind", []byte{uint8(crdt.KindGCounter), v, 0, 0}},
		{"wrong version", []byte{k, v + 1, 0, 0}},
		{"missing N", []byte{k, v, 0}},
		{"zero P entry", []byte{k, v, 1, 1, 0, 0}},
		{"zero N entry", []byte{k, v, 0, 1, 1, 0}},
		{"unsorted replicas", []byte{k, v, 2, 2, 1, 1, 1, 0}},
		{"trailing byte", []byte{k, v, 0, 0, 0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := pncounter.New()
			s.Inc(1, 1)
			if err := s.UnmarshalBinary(tt.in); !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("UnmarshalBinary(%x) = %v, want ErrCorrupt", tt.in, err)
			}
			if s.Value() != 1 {
				t.Fatalf("a rejected input changed the state to value %d", s.Value())
			}
		})
	}
}

// T8: any input decodes to an error or to a valid state, never a panic. A
// decoded state is canonical (re-encodes to the input) and behaves as a
// lattice element.
func FuzzStateUnmarshal(f *testing.F) {
	s := pncounter.New()
	f.Add(enc(f, s))
	s.Inc(1, 3)
	s.Dec(7, 1)
	f.Add(enc(f, s))
	f.Add([]byte{uint8(crdt.KindPNCounter), codec.Version, 1, 1, 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		var d pncounter.State
		if err := d.UnmarshalBinary(data); err != nil {
			if !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("error %v does not wrap ErrCorrupt", err)
			}
			return
		}
		if got := enc(t, &d); !bytes.Equal(got, data) {
			t.Fatalf("decoded %x re-encodes to %x", data, got)
		}
		j := d.Clone()
		j.Join(&d)
		if !bytes.Equal(enc(t, j), data) || !d.Leq(j) {
			t.Fatalf("decoded state is not idempotent under Join")
		}
	})
}

// Diff (crdt.Differ, the RR rule of tech.md §6.3): x ⊔ diff(d, x) = x ⊔ d,
// diff(d, x) ⊑ d, it holds nothing x has, so diffing it again changes
// nothing, it is bottom exactly when d ⊑ x, and d and x stay unchanged.
func TestDiff(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		snaps := genSnapshots(t)
		d, x := pick(t, snaps, "d"), pick(t, snaps, "x")
		dBefore, xBefore := enc(t, d), enc(t, x)
		delta := d.Diff(x)
		switch {
		case !equal(t, join(x, delta), join(x, d)):
			t.Fatal("x ⊔ diff(d, x) != x ⊔ d")
		case !delta.Leq(d):
			t.Fatal("diff(d, x) is not below d")
		case !equal(t, delta.Diff(x), delta):
			t.Fatal("diff(d, x) holds something x has")
		case d.Leq(x) != equal(t, delta, pncounter.New()):
			t.Fatalf("d ⊑ x is %v, but diff(d, x) is bottom: %v", d.Leq(x), !d.Leq(x))
		case !bytes.Equal(enc(t, d), dBefore) || !bytes.Equal(enc(t, x), xBefore):
			t.Fatal("Diff changed its arguments")
		}
	})
}
