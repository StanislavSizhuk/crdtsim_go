package lwwreg_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/lwwreg"
)

// Laws T1–T8 of tech.md §13.2. States come from random histories of writes
// and merges on several replicas, each with its own Lamport clock, never
// from arbitrary structures: an arbitrary pair of states could tie on a
// timestamp with different values, which no execution produces.

const maxReplicas = 4

func genValue(t *rapid.T, label string) []byte {
	return rapid.SliceOfN(rapid.Byte(), 0, 4).Draw(t, label)
}

// genSnapshots runs a random history and returns a copy of every replica
// state after every step. Picking from these gives concurrent states as well
// as earlier and later states of one replica.
func genSnapshots(t *rapid.T) []*lwwreg.State {
	n := rapid.IntRange(1, maxReplicas).Draw(t, "replicas")
	states := make([]*lwwreg.State, n)
	clocks := make([]*clock.LamportClock, n)
	snaps := []*lwwreg.State{lwwreg.New()}
	for i := range states {
		states[i] = lwwreg.New()
		clocks[i] = clock.NewLamportClock(clock.ReplicaID(i + 1))
	}
	steps := rapid.IntRange(0, 25).Draw(t, "steps")
	for range steps {
		i := rapid.IntRange(0, n-1).Draw(t, "replica")
		if rapid.Bool().Draw(t, "merge") {
			states[i].Join(states[rapid.IntRange(0, n-1).Draw(t, "from")])
			clocks[i].Observe(states[i].MaxTime())
		} else {
			states[i].Set(genValue(t, "value"), clocks[i].Tick())
		}
		snaps = append(snaps, states[i].Clone())
	}
	return snaps
}

func pick(t *rapid.T, snaps []*lwwreg.State, label string) *lwwreg.State {
	return snaps[rapid.IntRange(0, len(snaps)-1).Draw(t, label)].Clone()
}

// mutator is one random write, drawn once and replayable on several copies
// of a state. Its time lies past every timestamp of the state, as a fresh
// Tick of a replica that has seen the state does.
type mutator struct {
	v    []byte
	step uint64
	r    clock.ReplicaID
}

func genMutator(t *rapid.T) mutator {
	return mutator{
		v:    genValue(t, "mut value"),
		step: rapid.Uint64Range(1, 3).Draw(t, "mut step"),
		r:    clock.ReplicaID(rapid.IntRange(1, maxReplicas).Draw(t, "mut replica")),
	}
}

func (m mutator) apply(s *lwwreg.State) *lwwreg.State {
	return s.Set(m.v, clock.Lamport{Time: s.MaxTime() + m.step, Replica: m.r})
}

func enc(t interface{ Fatalf(string, ...any) }, s *lwwreg.State) []byte {
	b, err := s.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func join(a, b *lwwreg.State) *lwwreg.State {
	c := a.Clone()
	c.Join(b)
	return c
}

func equal(t *rapid.T, a, b *lwwreg.State) bool {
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
		if v, ok := a.Value(); ok && len(v) > 0 {
			v[0]++
		}
		genMutator(t).apply(a)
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
		var d lwwreg.State
		if err := d.UnmarshalBinary(enc(t, a)); err != nil {
			t.Fatalf("UnmarshalBinary: %v", err)
		}
		if !a.Leq(&d) || !d.Leq(a) || !equal(t, &d, a) || !bytes.Equal(d.ValueBytes(), a.ValueBytes()) {
			t.Fatalf("decoded state differs from the original")
		}
		if same, eq := a.Leq(b) && b.Leq(a), equal(t, a, b); same != eq {
			t.Fatalf("states equal = %v but bytes equal = %v", same, eq)
		}
	})
}

func TestUnmarshalRejectsCorruptInput(t *testing.T) {
	k, v := uint8(crdt.KindLWWRegister), codec.Version
	tests := []struct {
		name string
		in   []byte
	}{
		{"empty", nil},
		{"wrong kind", []byte{uint8(crdt.KindGCounter), v, 0, 0, 0}},
		{"wrong version", []byte{k, v + 1, 0, 0, 0}},
		{"missing value", []byte{k, v, 1, 1}},
		{"value past the end", []byte{k, v, 1, 1, 3, 'a'}},
		{"time 0 with a value", []byte{k, v, 0, 0, 1, 'a'}},
		{"time 0 with a replica", []byte{k, v, 0, 2, 0}},
		{"non-minimal time", []byte{k, v, 0x81, 0x00, 1, 0}},
		{"replica above 32 bits", []byte{k, v, 1, 0x80, 0x80, 0x80, 0x80, 0x10, 0}},
		{"trailing byte", []byte{k, v, 0, 0, 0, 0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := lwwreg.New()
			s.Set([]byte("keep"), clock.Lamport{Time: 1, Replica: 1})
			if err := s.UnmarshalBinary(tt.in); !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("UnmarshalBinary(%x) = %v, want ErrCorrupt", tt.in, err)
			}
			if v, _ := s.Value(); string(v) != "keep" {
				t.Fatalf("a rejected input changed the value to %q", v)
			}
		})
	}
}

// T8: any input decodes to an error or to a valid state, never a panic. A
// decoded state is canonical (re-encodes to the input) and behaves as a
// lattice element.
func FuzzStateUnmarshal(f *testing.F) {
	s := lwwreg.New()
	f.Add(enc(f, s))
	s.Set([]byte("value"), clock.Lamport{Time: 3, Replica: 7})
	f.Add(enc(f, s))
	f.Add([]byte{uint8(crdt.KindLWWRegister), codec.Version, 0, 0, 1, 'a'})
	f.Fuzz(func(t *testing.T, data []byte) {
		var d lwwreg.State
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
		if !bytes.Equal(enc(t, j), data) || !d.Leq(j) || !lwwreg.New().Leq(&d) {
			t.Fatalf("decoded state is not a lattice element")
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
		case d.Leq(x) != equal(t, delta, lwwreg.New()):
			t.Fatalf("d ⊑ x is %v, but diff(d, x) is bottom: %v", d.Leq(x), !d.Leq(x))
		case !bytes.Equal(enc(t, d), dBefore) || !bytes.Equal(enc(t, x), xBefore):
			t.Fatal("Diff changed its arguments")
		}
	})
}
