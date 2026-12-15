package ormap_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim_go/crdt"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim_go/crdt/ormap"
)

const maxReplicas = 4

var universe = []string{"", "a", "b", "c"}

func genKey(t *rapid.T, label string) string {
	return rapid.SampledFrom(universe).Draw(t, label)
}

func genValue(t *rapid.T, label string) []byte {
	return rapid.SliceOfN(rapid.Byte(), 0, 3).Draw(t, label)
}

func genSnapshots(t *rapid.T) []*ormap.State {
	n := rapid.IntRange(1, maxReplicas).Draw(t, "replicas")
	states := make([]*ormap.State, n)
	clocks := make([]*clock.LamportClock, n)
	counters := make([]uint64, n)
	snaps := []*ormap.State{ormap.New()}
	for i := range states {
		states[i] = ormap.New()
		clocks[i] = clock.NewLamportClock(replicaID(i))
	}
	steps := rapid.IntRange(0, 25).Draw(t, "steps")
	for range steps {
		i := rapid.IntRange(0, n-1).Draw(t, "replica")
		switch rapid.IntRange(0, 2).Draw(t, "action") {
		case 0:
			states[i].Join(states[rapid.IntRange(0, n-1).Draw(t, "from")])
			clocks[i].Observe(states[i].MaxTime())
		case 1:
			counters[i]++
			d := clock.Dot{Replica: replicaID(i), Counter: counters[i]}
			states[i].Put(genKey(t, "key"), genValue(t, "value"), d, clocks[i].Tick())
		case 2:
			if _, err := states[i].Delete(genKey(t, "key")); err != nil && !errors.Is(err, crdt.ErrNoop) {
				t.Fatalf("Delete: %v", err)
			}
		}
		snaps = append(snaps, states[i].Clone())
	}
	return snaps
}

func pick(t *rapid.T, snaps []*ormap.State, label string) *ormap.State {
	return snaps[rapid.IntRange(0, len(snaps)-1).Draw(t, label)].Clone()
}

func replicaID(i int) clock.ReplicaID {
	return clock.ReplicaID(i + 1)
}

type mutator struct {
	delete bool
	k      string
	v      []byte
	dot    clock.Dot
	ts     clock.Lamport
}

func genMutator(t *rapid.T) mutator {
	return mutator{
		delete: rapid.Bool().Draw(t, "mut delete"),
		k:      genKey(t, "mut key"),
		v:      genValue(t, "mut value"),
		dot:    clock.Dot{Replica: maxReplicas + 1, Counter: rapid.Uint64Range(1, 5).Draw(t, "mut counter")},
		ts:     clock.Lamport{Time: rapid.Uint64Range(1, 30).Draw(t, "mut time"), Replica: maxReplicas + 1},
	}
}

func (m mutator) apply(t *rapid.T, s *ormap.State) *ormap.State {
	if !m.delete {
		return s.Put(m.k, m.v, m.dot, m.ts)
	}
	d, err := s.Delete(m.k)
	if errors.Is(err, crdt.ErrNoop) {
		return nil
	}
	if err != nil {
		t.Fatalf("Delete: %v", err)
	}
	return d
}

func enc(t interface{ Fatalf(string, ...any) }, s *ormap.State) []byte {
	b, err := s.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func join(a, b *ormap.State) *ormap.State {
	c := a.Clone()
	c.Join(b)
	return c
}

func equalStates(t interface{ Fatalf(string, ...any) }, a, b *ormap.State) bool {
	return bytes.Equal(enc(t, a), enc(t, b))
}

func TestCommutativity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		if !equalStates(t, join(a, b), join(b, a)) {
			t.Fatalf("a⊔b != b⊔a")
		}
	})
}

func TestAssociativity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b, c := pick(t, s, "a"), pick(t, s, "b"), pick(t, s, "c")
		if !equalStates(t, join(join(a, b), c), join(a, join(b, c))) {
			t.Fatalf("(a⊔b)⊔c != a⊔(b⊔c)")
		}
	})
}

func TestIdempotence(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := pick(t, genSnapshots(t), "a")
		if !equalStates(t, join(a, a), a) {
			t.Fatalf("a⊔a != a")
		}
	})
}

func TestJoinLeavesArgumentAlone(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		before := enc(t, b)
		a.Join(b)
		genMutator(t).apply(t, a)
		for _, k := range universe {
			if _, err := a.Delete(k); err != nil && !errors.Is(err, crdt.ErrNoop) {
				t.Fatalf("Delete: %v", err)
			}
		}
		if !bytes.Equal(enc(t, b), before) {
			t.Fatalf("Join changed its argument")
		}
	})
}

func TestInflation(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pick(t, genSnapshots(t), "s")
		m := s.Clone()
		if genMutator(t).apply(t, m) == nil && !equalStates(t, m, s) {
			t.Fatalf("a no-op delete changed the state")
		}
		if !s.Leq(m) {
			t.Fatalf("s ⋢ m(s)")
		}
	})
}

func TestDeltaCorrectness(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pick(t, genSnapshots(t), "s")
		full := s.Clone()
		delta := genMutator(t).apply(t, full)
		if delta == nil {
			return
		}
		if !equalStates(t, full, join(s, delta)) {
			t.Fatalf("m(s) != s ⊔ mδ(s)")
		}
	})
}

func TestOrderConsistency(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		if leq, joinIsB := a.Leq(b), equalStates(t, join(a, b), b); leq != joinIsB {
			t.Fatalf("a ⊑ b is %v but a⊔b == b is %v", leq, joinIsB)
		}
	})
}

func TestCodec(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		var d ormap.State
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
	k, v := uint8(crdt.KindORMap), codec.Version
	// w is one write: dot (1, c), timestamp (time, 1), value "v"
	w := func(c, time byte) []byte { return []byte{1, c, time, 1, 1, 'v'} }
	cat := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	tests := []struct {
		name string
		in   []byte
	}{
		{"empty", nil},
		{"wrong kind", []byte{uint8(crdt.KindORSet), v, 0, 0}},
		{"wrong version", []byte{k, v + 1, 0, 0}},
		{"missing tombstones", []byte{k, v, 0}},
		{"key without writes", []byte{k, v, 1, 1, 'x', 0, 0, 0, 0, 0, 0, 0, 0}},
		{"zero dot counter", cat([]byte{k, v, 1, 1, 'x', 1}, w(0, 1), []byte{0})},
		{"timestamp time 0", cat([]byte{k, v, 1, 1, 'x', 1}, w(1, 0), []byte{0})},
		{"zero tombstone counter", []byte{k, v, 0, 1, 1, 0}},
		{"unsorted keys", cat([]byte{k, v, 2, 1, 'y', 1}, w(1, 1), []byte{1, 'x', 1}, w(2, 2), []byte{0})},
		{"duplicate key", cat([]byte{k, v, 2, 1, 'x', 1}, w(1, 1), []byte{1, 'x', 1}, w(2, 2), []byte{0})},
		{"unsorted dots", cat([]byte{k, v, 1, 1, 'x', 2}, w(2, 2), w(1, 1), []byte{0})},
		{"duplicate dot", cat([]byte{k, v, 1, 1, 'x', 2}, w(1, 1), w(1, 1), []byte{0})},
		{"dot on two keys", cat([]byte{k, v, 2, 1, 'x', 1}, w(1, 1), []byte{1, 'y', 1}, w(1, 1), []byte{0})},
		{"unsorted tombstones", []byte{k, v, 0, 2, 2, 1, 1, 1}},
		{"value past the end", []byte{k, v, 1, 1, 'x', 1, 1, 1, 1, 1, 9, 'v', 0}},
		{"key count past the end", cat([]byte{k, v, 9, 1, 'x', 1}, w(1, 1), []byte{0})},
		{"trailing byte", []byte{k, v, 0, 0, 0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := ormap.New()
			s.Put("keep", []byte("v"), clock.Dot{Replica: 1, Counter: 1}, clock.Lamport{Time: 1, Replica: 1})
			if err := s.UnmarshalBinary(tt.in); !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("UnmarshalBinary(%x) = %v, want ErrCorrupt", tt.in, err)
			}
			if got, ok := s.Get("keep"); !ok || string(got) != "v" || s.Stats().Live != 1 {
				t.Fatalf("a rejected input changed the state")
			}
		})
	}
}

func FuzzStateUnmarshal(f *testing.F) {
	s := ormap.New()
	f.Add(enc(f, s))
	s.Put("x", []byte("1"), clock.Dot{Replica: 1, Counter: 1}, clock.Lamport{Time: 1, Replica: 1})
	s.Put("x", []byte("2"), clock.Dot{Replica: 1, Counter: 2}, clock.Lamport{Time: 2, Replica: 1})
	s.Put("yz", nil, clock.Dot{Replica: 2, Counter: 1}, clock.Lamport{Time: 1, Replica: 2})
	if _, err := s.Delete("yz"); err != nil {
		f.Fatal(err)
	}
	f.Add(enc(f, s))
	f.Add([]byte{uint8(crdt.KindORMap), codec.Version, 0, 1, 1, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		var d ormap.State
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
		if !bytes.Equal(enc(t, j), data) || !d.Leq(j) || !ormap.New().Leq(&d) {
			t.Fatalf("decoded state is not a lattice element")
		}
		if st := d.Stats(); st.Live != len(d.Keys()) {
			t.Fatalf("Stats().Live %d, %d keys", st.Live, len(d.Keys()))
		}
	})
}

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
		case d.Leq(x) != equalStates(t, delta, ormap.New()):
			t.Fatalf("d ⊑ x is %v, but diff(d, x) is bottom: %v", d.Leq(x), !d.Leq(x))
		case !bytes.Equal(enc(t, d), dBefore) || !bytes.Equal(enc(t, x), xBefore):
			t.Fatal("Diff changed its arguments")
		}
	})
}

func TestRestrict(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		snaps := genSnapshots(t)
		s := pick(t, snaps, "s")
		before := enc(t, s)
		tombstones := s.Restrict(0)
		all := ormap.New()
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
				t.Fatalf("s.Restrict(%d) holds writes of replica %d", r, r+1)
			}
			all.Join(p)
		}
		if !equalStates(t, all, s) {
			t.Fatal("the join of s.Restrict(r) over every replica != s")
		}
		p := s.Restrict(replicaID(rapid.IntRange(0, maxReplicas-1).Draw(t, "r")))
		p.Join(pick(t, snaps, "other"))
		genMutator(t).apply(t, p)
		if !bytes.Equal(enc(t, s), before) {
			t.Fatal("Restrict or a change of its result changed s")
		}
	})
}

func TestMaxCounter(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		snaps := genSnapshots(t)
		a, b := pick(t, snaps, "a"), pick(t, snaps, "b")
		m := genMutator(t)
		after := a.Clone()
		delta := m.apply(t, after)
		ab := join(a, b)
		for r := clock.ReplicaID(0); r <= maxReplicas+1; r++ {
			want := a.MaxCounter(r)
			if !m.delete && r == m.dot.Replica {
				want = max(want, m.dot.Counter)
			}
			switch {
			case ormap.New().MaxCounter(r) != 0:
				t.Fatalf("bottom MaxCounter(%d) != 0", r)
			case after.MaxCounter(r) != want:
				t.Fatalf("MaxCounter(%d) after the op = %d, want %d", r, after.MaxCounter(r), want)
			case delta != nil && delta.MaxCounter(r) > want:
				t.Fatalf("the delta has MaxCounter(%d) = %d above the state's %d", r, delta.MaxCounter(r), want)
			case ab.MaxCounter(r) != max(a.MaxCounter(r), b.MaxCounter(r)):
				t.Fatalf("(a⊔b).MaxCounter(%d) = %d, want max(%d, %d)", r, ab.MaxCounter(r), a.MaxCounter(r), b.MaxCounter(r))
			}
		}
	})
}
