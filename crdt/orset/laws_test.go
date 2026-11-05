package orset_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/orset"
)

// Laws T1–T8 of tech.md §13.2. States come from random histories of adds,
// removes and merges on several replicas, each drawing its own dots, never
// from arbitrary structures: an arbitrary state could tag two elements with
// one dot, which no history produces.

const maxReplicas = 4

// universe is small, so adds and removes often hit the same element.
var universe = []string{"", "a", "b", "c"}

func genElem(t *rapid.T, label string) string {
	return rapid.SampledFrom(universe).Draw(t, label)
}

// genSnapshots runs a random history and returns a copy of every replica
// state after every step. Picking from these gives concurrent states as well
// as earlier and later states of one replica.
func genSnapshots(t *rapid.T) []*orset.State {
	n := rapid.IntRange(1, maxReplicas).Draw(t, "replicas")
	states := make([]*orset.State, n)
	counters := make([]uint64, n)
	snaps := []*orset.State{orset.New()}
	for i := range states {
		states[i] = orset.New()
	}
	steps := rapid.IntRange(0, 25).Draw(t, "steps")
	for range steps {
		i := rapid.IntRange(0, n-1).Draw(t, "replica")
		switch rapid.IntRange(0, 2).Draw(t, "action") {
		case 0:
			states[i].Join(states[rapid.IntRange(0, n-1).Draw(t, "from")])
		case 1:
			counters[i]++
			states[i].Add(genElem(t, "elem"), clock.Dot{Replica: replicaID(i), Counter: counters[i]})
		case 2:
			if _, err := states[i].Remove(genElem(t, "elem")); err != nil && !errors.Is(err, crdt.ErrNoop) {
				t.Fatalf("Remove: %v", err)
			}
		}
		snaps = append(snaps, states[i].Clone())
	}
	return snaps
}

func pick(t *rapid.T, snaps []*orset.State, label string) *orset.State {
	return snaps[rapid.IntRange(0, len(snaps)-1).Draw(t, label)].Clone()
}

func replicaID(i int) clock.ReplicaID {
	return clock.ReplicaID(i + 1)
}

// mutator is one random Add or Remove, drawn once and replayable on several
// copies of a state. An add takes a dot of a replica that no history uses,
// so it is fresh in every state.
type mutator struct {
	remove bool
	e      string
	dot    clock.Dot
}

func genMutator(t *rapid.T) mutator {
	return mutator{
		remove: rapid.Bool().Draw(t, "mut remove"),
		e:      genElem(t, "mut elem"),
		dot:    clock.Dot{Replica: maxReplicas + 1, Counter: rapid.Uint64Range(1, 5).Draw(t, "mut counter")},
	}
}

// apply runs the mutator on s and returns its delta, or nil for a remove
// that does not apply.
func (m mutator) apply(t *rapid.T, s *orset.State) *orset.State {
	if !m.remove {
		return s.Add(m.e, m.dot)
	}
	d, err := s.Remove(m.e)
	if errors.Is(err, crdt.ErrNoop) {
		return nil
	}
	if err != nil {
		t.Fatalf("Remove: %v", err)
	}
	return d
}

func enc(t interface{ Fatalf(string, ...any) }, s *orset.State) []byte {
	b, err := s.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func join(a, b *orset.State) *orset.State {
	c := a.Clone()
	c.Join(b)
	return c
}

func equalStates(t interface{ Fatalf(string, ...any) }, a, b *orset.State) bool {
	return bytes.Equal(enc(t, a), enc(t, b))
}

func TestT1Commutativity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		if !equalStates(t, join(a, b), join(b, a)) {
			t.Fatalf("a⊔b != b⊔a")
		}
	})
}

func TestT2Associativity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b, c := pick(t, s, "a"), pick(t, s, "b"), pick(t, s, "c")
		if !equalStates(t, join(join(a, b), c), join(a, join(b, c))) {
			t.Fatalf("(a⊔b)⊔c != a⊔(b⊔c)")
		}
	})
}

func TestT3Idempotence(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := pick(t, genSnapshots(t), "a")
		if !equalStates(t, join(a, a), a) {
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
		genMutator(t).apply(t, a)
		for _, e := range universe {
			if _, err := a.Remove(e); err != nil && !errors.Is(err, crdt.ErrNoop) {
				t.Fatalf("Remove: %v", err)
			}
		}
		if !bytes.Equal(enc(t, b), before) {
			t.Fatalf("Join changed its argument")
		}
	})
}

func TestT4Inflation(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pick(t, genSnapshots(t), "s")
		m := s.Clone()
		if genMutator(t).apply(t, m) == nil && !equalStates(t, m, s) {
			t.Fatalf("a no-op remove changed the state")
		}
		if !s.Leq(m) {
			t.Fatalf("s ⋢ m(s)")
		}
	})
}

func TestT5DeltaCorrectness(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pick(t, genSnapshots(t), "s")
		full := s.Clone()
		delta := genMutator(t).apply(t, full)
		if delta == nil {
			return // the remove does not apply; T4 checks it changed nothing
		}
		if !equalStates(t, full, join(s, delta)) {
			t.Fatalf("m(s) != s ⊔ mδ(s)")
		}
	})
}

func TestT6OrderConsistency(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		if leq, joinIsB := a.Leq(b), equalStates(t, join(a, b), b); leq != joinIsB {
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
		var d orset.State
		if err := d.UnmarshalBinary(enc(t, a)); err != nil {
			t.Fatalf("UnmarshalBinary: %v", err)
		}
		if !a.Leq(&d) || !d.Leq(a) || !equalStates(t, &d, a) || !bytes.Equal(d.ValueBytes(), a.ValueBytes()) || d.Stats() != a.Stats() {
			t.Fatalf("decoded state differs from the original")
		}
		if same, eq := a.Leq(b) && b.Leq(a), equalStates(t, a, b); same != eq {
			t.Fatalf("states equal = %v but bytes equal = %v", same, eq)
		}
	})
}

func TestUnmarshalRejectsCorruptInput(t *testing.T) {
	k, v := uint8(crdt.KindORSet), codec.Version
	tests := []struct {
		name string
		in   []byte
	}{
		{"empty", nil},
		{"wrong kind", []byte{uint8(crdt.KindGCounter), v, 0, 0}},
		{"wrong version", []byte{k, v + 1, 0, 0}},
		{"missing tombstones", []byte{k, v, 0}},
		{"element without tags", []byte{k, v, 1, 1, 'x', 0, 0, 0, 0, 0}},
		{"zero dot counter", []byte{k, v, 1, 1, 'x', 1, 1, 0, 0}},
		{"zero tombstone counter", []byte{k, v, 0, 1, 1, 0}},
		{"unsorted elements", []byte{k, v, 2, 1, 'y', 1, 1, 1, 1, 'x', 1, 1, 2, 0}},
		{"duplicate element", []byte{k, v, 2, 1, 'x', 1, 1, 1, 1, 'x', 1, 1, 2, 0}},
		{"unsorted dots", []byte{k, v, 1, 1, 'x', 2, 1, 2, 1, 1, 0}},
		{"duplicate dot", []byte{k, v, 1, 1, 'x', 2, 1, 1, 1, 1, 0}},
		{"unsorted tombstones", []byte{k, v, 0, 2, 2, 1, 1, 1}},
		{"dot tags two elements", []byte{k, v, 2, 1, 'x', 1, 1, 1, 1, 'y', 1, 1, 1, 0}},
		{"element count past the end", []byte{k, v, 9, 1, 'x', 1, 1, 1, 0}},
		{"trailing byte", []byte{k, v, 0, 0, 0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := orset.New()
			s.Add("keep", clock.Dot{Replica: 1, Counter: 1})
			if err := s.UnmarshalBinary(tt.in); !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("UnmarshalBinary(%x) = %v, want ErrCorrupt", tt.in, err)
			}
			if !s.Contains("keep") || s.Stats().Live != 1 {
				t.Fatalf("a rejected input changed the state")
			}
		})
	}
}

// T8: any input decodes to an error or to a valid state, never a panic. A
// decoded state is canonical (re-encodes to the input) and behaves as a
// lattice element.
func FuzzStateUnmarshal(f *testing.F) {
	s := orset.New()
	f.Add(enc(f, s))
	s.Add("x", clock.Dot{Replica: 1, Counter: 1})
	s.Add("x", clock.Dot{Replica: 2, Counter: 1})
	s.Add("yz", clock.Dot{Replica: 1, Counter: 2})
	if _, err := s.Remove("yz"); err != nil {
		f.Fatal(err)
	}
	f.Add(enc(f, s))
	f.Add([]byte{uint8(crdt.KindORSet), codec.Version, 0, 1, 1, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		var d orset.State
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
		if !bytes.Equal(enc(t, j), data) || !d.Leq(j) || !orset.New().Leq(&d) {
			t.Fatalf("decoded state is not a lattice element")
		}
		if st := d.Stats(); st.Live != len(d.Elems()) {
			t.Fatalf("Stats().Live %d, %d elements", st.Live, len(d.Elems()))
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
		case !equalStates(t, join(x, delta), join(x, d)):
			t.Fatal("x ⊔ diff(d, x) != x ⊔ d")
		case !delta.Leq(d):
			t.Fatal("diff(d, x) is not below d")
		case !equalStates(t, delta.Diff(x), delta):
			t.Fatal("diff(d, x) holds something x has")
		case d.Leq(x) != equalStates(t, delta, orset.New()):
			t.Fatalf("d ⊑ x is %v, but diff(d, x) is bottom: %v", d.Leq(x), !d.Leq(x))
		case !bytes.Equal(enc(t, d), dBefore) || !bytes.Equal(enc(t, x), xBefore):
			t.Fatal("Diff changed its arguments")
		}
	})
}
