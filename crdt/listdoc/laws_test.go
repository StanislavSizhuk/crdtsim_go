package listdoc_test

import (
	"bytes"
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/listdoc"
)

// Laws T1–T8 of tech.md §13.2. States come from random histories of
// record adds, edits, moves, deletes and merges on several replicas, each
// with its own dots and Lamport clock, as repl drives them; never from
// arbitrary structures.

const maxReplicas = 4

var fields = []string{"name", "note", "qty", "status"}

// genSnapshots runs a random history and returns a copy of every replica
// state after every step.
func genSnapshots(t *rapid.T) []*listdoc.State {
	n := rapid.IntRange(1, maxReplicas).Draw(t, "replicas")
	reps := make([]*replica, n)
	snaps := []*listdoc.State{listdoc.New()}
	for i := range reps {
		reps[i] = newReplica(clock.ReplicaID(i + 1))
	}
	steps := rapid.IntRange(0, 25).Draw(t, "steps")
	for range steps {
		r := reps[rapid.IntRange(0, n-1).Draw(t, "replica")]
		recs := len(r.s.Records())
		v := rapid.StringN(0, 2, -1).Draw(t, "value")
		switch rapid.IntRange(0, 4).Draw(t, "action") {
		case 0:
			r.merge(reps[rapid.IntRange(0, n-1).Draw(t, "from")])
		case 1:
			r.add(rapid.IntRange(0, recs).Draw(t, "at"), v)
		case 2:
			if recs > 0 {
				r.del(rapid.IntRange(0, recs-1).Draw(t, "at"))
			}
		case 3:
			if recs > 0 {
				recID := r.s.Records()[rapid.IntRange(0, recs-1).Draw(t, "at")]
				ts := r.clock.Tick()
				if _, err := r.s.EditField(recID, rapid.SampledFrom(fields).Draw(t, "field"), []byte(v), r.dot(), ts); err != nil {
					t.Fatalf("EditField: %v", err)
				}
			}
		case 4:
			if recs > 0 {
				r.move(rapid.IntRange(0, recs-1).Draw(t, "from"), rapid.IntRange(0, recs-1).Draw(t, "to"))
			}
		}
		snaps = append(snaps, r.s.Clone())
	}
	return snaps
}

func pick(t *rapid.T, snaps []*listdoc.State, label string) *listdoc.State {
	return snaps[rapid.IntRange(0, len(snaps)-1).Draw(t, label)].Clone()
}

// mutator is one random op, drawn once and replayable on several copies of
// a state. Positions are fractions of the list; the dot and the timestamp
// are from a replica no history uses, the timestamp above the state's
// MaxTime, so both are valid in every state.
type mutator struct {
	kind    int
	pos, to float64
	field   string
	v       []byte
	counter uint64
	ahead   uint64
}

func genMutator(t *rapid.T) mutator {
	return mutator{
		kind:    rapid.IntRange(0, 3).Draw(t, "mut kind"),
		pos:     rapid.Float64Range(0, 0.999).Draw(t, "mut pos"),
		to:      rapid.Float64Range(0, 0.999).Draw(t, "mut to"),
		field:   rapid.SampledFrom(fields).Draw(t, "mut field"),
		v:       rapid.SliceOfN(rapid.Byte(), 0, 2).Draw(t, "mut value"),
		counter: rapid.Uint64Range(1, 5).Draw(t, "mut counter"),
		ahead:   rapid.Uint64Range(1, 3).Draw(t, "mut ahead"),
	}
}

// apply runs the mutator on s and returns its delta, or nil for an op on
// the empty list, which does not apply.
func (m mutator) apply(t *rapid.T, s *listdoc.State) *listdoc.State {
	recs := s.Records()
	n := len(recs)
	dot := clock.Dot{Replica: maxReplicas + 1, Counter: m.counter}
	ts := clock.Lamport{Time: s.MaxTime() + m.ahead, Replica: maxReplicas + 1}
	switch {
	case m.kind == 0:
		return s.AddRecord(int(m.pos*float64(n+1)), m.v, dot, ts)
	case n == 0:
		return nil
	case m.kind == 1:
		return s.DeleteRecord(int(m.pos * float64(n)))
	case m.kind == 2:
		return s.MoveRecord(int(m.pos*float64(n)), int(m.to*float64(n)), ts)
	}
	d, err := s.EditField(recs[int(m.pos*float64(n))], m.field, m.v, dot, ts)
	if err != nil {
		t.Fatalf("EditField: %v", err)
	}
	return d
}

func enc(t interface{ Fatalf(string, ...any) }, s *listdoc.State) []byte {
	b, err := s.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func join(a, b *listdoc.State) *listdoc.State {
	c := a.Clone()
	c.Join(b)
	return c
}

func equalStates(t interface{ Fatalf(string, ...any) }, a, b *listdoc.State) bool {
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

// The T2.6 criterion over random histories: the value shows exactly the
// visible records, each with its fields; Duplicates counts the repeats of
// a record ID among them.
func TestValueShowsVisibleRecordsOnly(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pick(t, genSnapshots(t), "s")
		recs := s.Records()
		var w codec.Writer
		w.Count(len(recs))
		seen := map[string]bool{}
		dups := 0
		for _, r := range recs {
			if seen[r] {
				dups++
			}
			seen[r] = true
			w.Text(r)
			var set []string
			for _, f := range fields {
				if _, ok := s.Field(r, f); ok {
					set = append(set, f)
				}
			}
			w.Count(len(set))
			for _, f := range set {
				v, _ := s.Field(r, f)
				w.Text(f)
				w.Bytes(v)
			}
		}
		if !bytes.Equal(s.ValueBytes(), w.Data()) {
			t.Fatalf("value %x, want %x", s.ValueBytes(), w.Data())
		}
		if s.Duplicates() != dups || s.Stats().Live != len(seen) {
			t.Fatalf("Duplicates %d, Live %d; want %d and %d", s.Duplicates(), s.Stats().Live, dups, len(seen))
		}
	})
}

// Join must not change or retain its argument.
func TestJoinLeavesArgumentAlone(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		before, value := enc(t, b), b.ValueBytes()
		a.Join(b)
		genMutator(t).apply(t, a)
		for len(a.Records()) > 0 {
			a.DeleteRecord(0)
		}
		if !bytes.Equal(enc(t, b), before) || !bytes.Equal(b.ValueBytes(), value) {
			t.Fatalf("Join changed its argument")
		}
	})
}

func TestT4Inflation(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := pick(t, genSnapshots(t), "s")
		m := s.Clone()
		if genMutator(t).apply(t, m) == nil && !equalStates(t, m, s) {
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
		delta := genMutator(t).apply(t, full)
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
		var d listdoc.State
		if err := d.UnmarshalBinary(enc(t, a)); err != nil {
			t.Fatalf("UnmarshalBinary: %v", err)
		}
		if !a.Leq(&d) || !d.Leq(a) || !equalStates(t, &d, a) || !bytes.Equal(d.ValueBytes(), a.ValueBytes()) ||
			d.Stats() != a.Stats() || d.MaxTime() != a.MaxTime() || d.Duplicates() != a.Duplicates() {
			t.Fatalf("decoded state differs from the original")
		}
		if same, eq := a.Leq(b) && b.Leq(a), equalStates(t, a, b); same != eq {
			t.Fatalf("states equal = %v but bytes equal = %v", same, eq)
		}
	})
}

func TestUnmarshalRejectsCorruptInput(t *testing.T) {
	k, v := uint8(crdt.KindListDoc), codec.Version
	emptyOrder := []byte{uint8(crdt.KindRGA), v, 0, 0}
	emptyFields := []byte{uint8(crdt.KindORMap), v, 0, 0}
	part := func(b []byte) []byte { return append([]byte{byte(len(b))}, b...) }
	cat := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	tests := []struct {
		name string
		in   []byte
	}{
		{"empty", nil},
		{"wrong kind", cat([]byte{uint8(crdt.KindRGA), v}, part(emptyOrder), part(emptyFields))},
		{"wrong version", cat([]byte{k, v + 1}, part(emptyOrder), part(emptyFields))},
		{"missing fields", cat([]byte{k, v}, part(emptyOrder))},
		{"parts swapped", cat([]byte{k, v}, part(emptyFields), part(emptyOrder))},
		{"corrupt order", cat([]byte{k, v}, part([]byte{uint8(crdt.KindRGA), v, 0, 0, 0}), part(emptyFields))},
		{"corrupt fields", cat([]byte{k, v}, part(emptyOrder), part([]byte{uint8(crdt.KindORMap), v, 0}))},
		{"part past the end", cat([]byte{k, v}, part(emptyOrder), []byte{9}, emptyFields)},
		{"trailing byte", cat([]byte{k, v}, part(emptyOrder), part(emptyFields), []byte{0})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newReplica(1)
			r.add(0, "keep")
			before := enc(t, r.s)
			if err := r.s.UnmarshalBinary(tt.in); !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("UnmarshalBinary(%x) = %v, want ErrCorrupt", tt.in, err)
			}
			if !bytes.Equal(enc(t, r.s), before) {
				t.Fatalf("a rejected input changed the state")
			}
		})
	}
}

// T8: any input decodes to an error or to a valid state, never a panic. A
// decoded state is canonical (re-encodes to the input) and behaves as a
// lattice element.
func FuzzStateUnmarshal(f *testing.F) {
	f.Add(enc(f, listdoc.New()))
	r := newReplica(1)
	milk, _ := r.add(0, "milk")
	r.add(1, "tea")
	if _, err := r.s.EditField(milk, "qty", []byte("2"), r.dot(), r.clock.Tick()); err != nil {
		f.Fatal(err)
	}
	r.move(0, 1)
	r.del(0)
	f.Add(enc(f, r.s))
	f.Fuzz(func(t *testing.T, data []byte) {
		var d listdoc.State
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
		if !bytes.Equal(enc(t, j), data) || !d.Leq(j) || !listdoc.New().Leq(&d) {
			t.Fatalf("decoded state is not a lattice element")
		}
		if st := d.Stats(); st.Live+d.Duplicates() != len(d.Records()) {
			t.Fatalf("Stats().Live %d + Duplicates %d != %d records", st.Live, d.Duplicates(), len(d.Records()))
		}
		d.ValueBytes()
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
		case d.Leq(x) != equalStates(t, delta, listdoc.New()):
			t.Fatalf("d ⊑ x is %v, but diff(d, x) is bottom: %v", d.Leq(x), !d.Leq(x))
		case !bytes.Equal(enc(t, d), dBefore) || !bytes.Equal(enc(t, x), xBefore):
			t.Fatal("Diff changed its arguments")
		}
	})
}

// Restrict (tech.md §22.9): s.Restrict(r) ⊑ s; restricting twice changes
// nothing; for a reachable s the join of the parts of every replica is s.
// The part of r holds no record node or field write of another replica, so
// restricting it to another replica leaves only the tombstones, and it holds
// every tombstone of both parts. Restrict changes nothing in s and shares
// nothing with it.
func TestRestrict(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		snaps := genSnapshots(t)
		s := pick(t, snaps, "s")
		before := enc(t, s)
		tombstones := s.Restrict(0) // the relay creates nothing
		all := listdoc.New()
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
				t.Fatalf("s.Restrict(%d) holds elements of replica %d", r, r+1)
			}
			all.Join(p)
		}
		if !equalStates(t, all, s) {
			t.Fatal("the join of s.Restrict(r) over every replica != s")
		}
		p := s.Restrict(clock.ReplicaID(rapid.IntRange(0, maxReplicas).Draw(t, "r")))
		p.Join(pick(t, snaps, "other"))
		genMutator(t).apply(t, p)
		if !bytes.Equal(enc(t, s), before) {
			t.Fatal("Restrict or a change of its result changed s")
		}
	})
}
