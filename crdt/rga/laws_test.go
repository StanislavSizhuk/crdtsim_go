package rga_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/rga"
)

// Laws T1–T8 of tech.md §13.2. States come from random histories of
// inserts, deletes, moves and merges on several replicas, each with its own
// Lamport clock that ticks for every local op and observes MaxTime after
// every merge, as repl does. Never from arbitrary structures: an arbitrary
// state could hold a node older than its origin, which no history produces.

const maxReplicas = 4

// landed checks one local insert: the value v is at visible index i.
type landed func(t *rapid.T, s *rga.State, i int, v []byte)

// genHistory runs a random history and returns a copy of every replica
// state after every step. Picking from these gives concurrent states as well
// as earlier and later states of one replica. check, if set, runs after
// every insert and move.
func genHistory(t *rapid.T, check landed) []*rga.State {
	n := rapid.IntRange(1, maxReplicas).Draw(t, "replicas")
	states := make([]*rga.State, n)
	clocks := make([]*clock.LamportClock, n)
	snaps := []*rga.State{rga.New()}
	for i := range states {
		states[i] = rga.New()
		clocks[i] = clock.NewLamportClock(clock.ReplicaID(i + 1))
	}
	steps := rapid.IntRange(0, 25).Draw(t, "steps")
	for range steps {
		i := rapid.IntRange(0, n-1).Draw(t, "replica")
		s := states[i]
		v := rapid.SliceOfN(rapid.Byte(), 0, 2).Draw(t, "value")
		switch rapid.IntRange(0, 3).Draw(t, "action") {
		case 0:
			s.Join(states[rapid.IntRange(0, n-1).Draw(t, "from")])
			clocks[i].Observe(s.MaxTime())
		case 1:
			at := rapid.IntRange(0, s.Len()).Draw(t, "at")
			s.InsertAt(at, v, clocks[i].Tick())
			if check != nil {
				check(t, s, at, v)
			}
		case 2:
			if s.Len() > 0 {
				clocks[i].Tick()
				s.DeleteAt(rapid.IntRange(0, s.Len()-1).Draw(t, "at"))
			}
		case 3:
			if s.Len() > 0 {
				from := rapid.IntRange(0, s.Len()-1).Draw(t, "from")
				to := rapid.IntRange(0, s.Len()-1).Draw(t, "to")
				moved := s.At(from)
				s.Move(from, to, clocks[i].Tick())
				if check != nil {
					check(t, s, to, moved)
				}
			}
		}
		snaps = append(snaps, s.Clone())
	}
	return snaps
}

func genSnapshots(t *rapid.T) []*rga.State {
	return genHistory(t, nil)
}

func pick(t *rapid.T, snaps []*rga.State, label string) *rga.State {
	return snaps[rapid.IntRange(0, len(snaps)-1).Draw(t, label)].Clone()
}

// mutator is one random insert, delete or move, drawn once and replayable
// on several copies of a state. Positions are fractions of the list and the
// ID is above the state's MaxTime from a replica no history uses, so it is
// valid in every state.
type mutator struct {
	kind    int
	pos, to float64
	v       []byte
	ahead   uint64
}

func genMutator(t *rapid.T) mutator {
	return mutator{
		kind:  rapid.IntRange(0, 2).Draw(t, "mut kind"),
		pos:   rapid.Float64Range(0, 0.999).Draw(t, "mut pos"),
		to:    rapid.Float64Range(0, 0.999).Draw(t, "mut to"),
		v:     rapid.SliceOfN(rapid.Byte(), 0, 2).Draw(t, "mut value"),
		ahead: rapid.Uint64Range(1, 3).Draw(t, "mut ahead"),
	}
}

// apply runs the mutator on s and returns its delta, or nil for a delete or
// move on the empty list, which does not apply.
func (m mutator) apply(s *rga.State) *rga.State {
	n := s.Len()
	id := clock.Lamport{Time: s.MaxTime() + m.ahead, Replica: maxReplicas + 1}
	switch {
	case m.kind == 0:
		return s.InsertAt(int(m.pos*float64(n+1)), m.v, id)
	case n == 0:
		return nil
	case m.kind == 1:
		return s.DeleteAt(int(m.pos * float64(n)))
	default:
		return s.Move(int(m.pos*float64(n)), int(m.to*float64(n)), id)
	}
}

func enc(t interface{ Fatalf(string, ...any) }, s *rga.State) []byte {
	b, err := s.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func join(a, b *rga.State) *rga.State {
	c := a.Clone()
	c.Join(b)
	return c
}

func equalStates(t interface{ Fatalf(string, ...any) }, a, b *rga.State) bool {
	return bytes.Equal(enc(t, a), enc(t, b))
}

func TestT1Commutativity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		ab, ba := join(a, b), join(b, a)
		if !equalStates(t, ab, ba) || !bytes.Equal(ab.ValueBytes(), ba.ValueBytes()) {
			t.Fatalf("a⊔b != b⊔a")
		}
	})
}

func TestT2Associativity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b, c := pick(t, s, "a"), pick(t, s, "b"), pick(t, s, "c")
		l, r := join(join(a, b), c), join(a, join(b, c))
		if !equalStates(t, l, r) || !bytes.Equal(l.ValueBytes(), r.ValueBytes()) {
			t.Fatalf("(a⊔b)⊔c != a⊔(b⊔c)")
		}
	})
}

func TestT3Idempotence(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := pick(t, genSnapshots(t), "a")
		if aa := join(a, a); !equalStates(t, aa, a) || !bytes.Equal(aa.ValueBytes(), a.ValueBytes()) {
			t.Fatalf("a⊔a != a")
		}
	})
}

// The T2.5 criterion, the 5.4 Lamport rule over random histories: with IDs
// from a clock that observes every merge, every insert and move lands at
// the index it was asked for, whatever was merged before.
func TestLamportRuleInsertLandsWhereAsked(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		genHistory(t, func(t *rapid.T, s *rga.State, i int, v []byte) {
			if got := s.At(i); !bytes.Equal(got, v) {
				t.Fatalf("value %x landed elsewhere: element %d is %x", v, i, got)
			}
		})
	})
}

// The cached view a local op updates in place equals the view rebuilt from
// the state, which a decoded copy has to do.
func TestLocalViewMatchesRebuiltView(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pick(t, genSnapshots(t), "s")
		genMutator(t).apply(s)
		var d rga.State
		if err := d.UnmarshalBinary(enc(t, s)); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(d.ValueBytes(), s.ValueBytes()) {
			t.Fatalf("local view %x, rebuilt %x", s.ValueBytes(), d.ValueBytes())
		}
	})
}

// Join must not change or retain its argument.
func TestJoinLeavesArgumentAlone(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		before, view := enc(t, b), b.ValueBytes()
		a.Join(b)
		genMutator(t).apply(a)
		for a.Len() > 0 {
			a.DeleteAt(0)
		}
		if !bytes.Equal(enc(t, b), before) || !bytes.Equal(b.ValueBytes(), view) {
			t.Fatalf("Join changed its argument")
		}
	})
}

func TestT4Inflation(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pick(t, genSnapshots(t), "s")
		m := s.Clone()
		if genMutator(t).apply(m) == nil && !equalStates(t, m, s) {
			t.Fatalf("a no-op changed the state")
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
		delta := genMutator(t).apply(full)
		if delta == nil {
			return // the op does not apply; T4 checks it changed nothing
		}
		j := join(s, delta)
		if !equalStates(t, full, j) || !bytes.Equal(full.ValueBytes(), j.ValueBytes()) {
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
		var d rga.State
		if err := d.UnmarshalBinary(enc(t, a)); err != nil {
			t.Fatalf("UnmarshalBinary: %v", err)
		}
		if !a.Leq(&d) || !d.Leq(a) || !equalStates(t, &d, a) || !bytes.Equal(d.ValueBytes(), a.ValueBytes()) ||
			d.Stats() != a.Stats() || d.MaxTime() != a.MaxTime() {
			t.Fatalf("decoded state differs from the original")
		}
		if same, eq := a.Leq(b) && b.Leq(a), equalStates(t, a, b); same != eq {
			t.Fatalf("states equal = %v but bytes equal = %v", same, eq)
		}
	})
}

func TestUnmarshalRejectsCorruptInput(t *testing.T) {
	k, v := uint8(crdt.KindRGA), codec.Version
	tests := []struct {
		name string
		in   []byte
	}{
		{"empty", nil},
		{"wrong kind", []byte{uint8(crdt.KindORMap), v, 0, 0}},
		{"wrong version", []byte{k, v + 1, 0, 0}},
		{"missing tombstones", []byte{k, v, 0}},
		{"node ID time 0", []byte{k, v, 1, 0, 1, 0, 0, 0, 0}},
		{"origin time 0 off the head", []byte{k, v, 1, 2, 1, 0, 3, 0, 0}},
		{"origin as old as its node", []byte{k, v, 1, 2, 1, 2, 2, 0, 0}},
		{"origin is the node", []byte{k, v, 1, 2, 1, 2, 1, 0, 0}},
		{"origin newer than its node", []byte{k, v, 1, 2, 1, 5, 1, 0, 0}},
		{"unsorted nodes", []byte{k, v, 2, 2, 1, 0, 0, 0, 1, 1, 0, 0, 0, 0}},
		{"duplicate node", []byte{k, v, 2, 1, 1, 0, 0, 0, 1, 1, 0, 0, 0, 0}},
		{"deleted ID time 0", []byte{k, v, 0, 1, 0, 1}},
		{"unsorted tombstones", []byte{k, v, 0, 2, 2, 1, 1, 1}},
		{"value past the end", []byte{k, v, 1, 1, 1, 0, 0, 9, 'x', 0}},
		{"node count past the end", []byte{k, v, 9, 1, 1, 0, 0, 0, 0}},
		{"trailing byte", []byte{k, v, 0, 0, 0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := list(1, "keep")
			if err := s.UnmarshalBinary(tt.in); !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("UnmarshalBinary(%x) = %v, want ErrCorrupt", tt.in, err)
			}
			if s.Len() != 1 || string(s.At(0)) != "keep" || s.MaxTime() != 1 {
				t.Fatalf("a rejected input changed the state")
			}
		})
	}
}

// T8: any input decodes to an error or to a valid state, never a panic. A
// decoded state is canonical (re-encodes to the input), behaves as a
// lattice element and has a finite list.
func FuzzStateUnmarshal(f *testing.F) {
	s := rga.New()
	f.Add(enc(f, s))
	s.InsertAt(0, []byte("x"), id(1, 1))
	s.InsertAt(1, []byte("yz"), id(2, 1))
	s.InsertAt(1, nil, id(3, 2))
	s.Move(2, 0, id(4, 1))
	s.DeleteAt(1)
	f.Add(enc(f, s))
	f.Add([]byte{uint8(crdt.KindRGA), codec.Version, 1, 2, 1, 1, 1, 0, 1, 1, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		var d rga.State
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
		if !bytes.Equal(enc(t, j), data) || !d.Leq(j) || !rga.New().Leq(&d) {
			t.Fatalf("decoded state is not a lattice element")
		}
		if st := d.Stats(); st.Live != d.Len() || len(d.Values()) != d.Len() {
			t.Fatalf("Stats().Live %d, Len %d", st.Live, d.Len())
		}
		d.InsertAt(d.Len(), []byte("end"), id(d.MaxTime()+1, 1))
		if got := d.At(d.Len() - 1); string(got) != "end" {
			t.Fatalf("an insert at the end of a decoded list landed elsewhere")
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
		case d.Leq(x) != equalStates(t, delta, rga.New()):
			t.Fatalf("d ⊑ x is %v, but diff(d, x) is bottom: %v", d.Leq(x), !d.Leq(x))
		case !bytes.Equal(enc(t, d), dBefore) || !bytes.Equal(enc(t, x), xBefore):
			t.Fatal("Diff changed its arguments")
		}
	})
}

// Restrict (tech.md §22.9): s.Restrict(r) ⊑ s; restricting twice changes
// nothing; for a reachable s the join of the parts of every replica is s.
// The part of r holds no node of another replica, so restricting it to
// another replica leaves only the tombstones, and it holds every tombstone.
// Restrict changes nothing in s and shares nothing with it.
func TestRestrict(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		snaps := genSnapshots(t)
		s := pick(t, snaps, "s")
		before := enc(t, s)
		tombstones := s.Restrict(0) // the relay creates no node
		all := rga.New()
		for r := clock.ReplicaID(0); r <= maxReplicas+1; r++ {
			p := s.Restrict(r)
			switch {
			case !p.Leq(s):
				t.Fatalf("s.Restrict(%d) ⋢ s", r)
			case !equalStates(t, p.Restrict(r), p):
				t.Fatalf("s.Restrict(%d).Restrict(%d) != s.Restrict(%d)", r, r, r)
			case p.Stats().Tombstones != s.Stats().Tombstones:
				t.Fatalf("s.Restrict(%d) has %d tombstones, s has %d", r, p.Stats().Tombstones, s.Stats().Tombstones)
			case !equalStates(t, p.Restrict(r+1), tombstones):
				t.Fatalf("s.Restrict(%d) holds nodes of replica %d", r, r+1)
			}
			all.Join(p)
		}
		if !equalStates(t, all, s) {
			t.Fatal("the join of s.Restrict(r) over every replica != s")
		}
		p := s.Restrict(clock.ReplicaID(rapid.IntRange(0, maxReplicas).Draw(t, "r")))
		p.Join(pick(t, snaps, "other"))
		genMutator(t).apply(p)
		if !bytes.Equal(enc(t, s), before) {
			t.Fatal("Restrict or a change of its result changed s")
		}
	})
}
