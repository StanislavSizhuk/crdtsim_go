package baseline_test

import (
	"bytes"
	"errors"
	"math"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/baseline"
	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
)

const maxReplicas = 4

var fields = []string{"name", "note", "qty", "status"}

func genGranularity(t *rapid.T) baseline.Granularity {
	return rapid.SampledFrom([]baseline.Granularity{baseline.Document, baseline.Record}).Draw(t, "granularity")
}

// device issues writes the way the baseline adapter does: every write is
// stamped with the model time plus the device's fixed clock skew, and the
// device's next dot.
type device struct {
	d    *baseline.LWWDoc
	id   clock.ReplicaID
	skew int64
	dots uint64
}

func (v *device) next(now int64) baseline.TS {
	v.dots++
	return baseline.TS{Phys: now + v.skew, Dot: clock.Dot{Replica: v.id, Counter: v.dots}}
}

// genSnapshots runs a random history of devices with skewed clocks in one
// granularity and returns a copy of every device state after every step.
func genSnapshots(t *rapid.T) []*baseline.LWWDoc {
	g := genGranularity(t)
	n := rapid.IntRange(1, maxReplicas).Draw(t, "replicas")
	devs := make([]*device, n)
	for i := range devs {
		devs[i] = &device{d: baseline.New(g), id: clock.ReplicaID(i + 1), skew: rapid.Int64Range(-30, 30).Draw(t, "skew")}
	}
	snaps := []*baseline.LWWDoc{baseline.New(g)}
	var now int64
	for range rapid.IntRange(0, 25).Draw(t, "steps") {
		now += rapid.Int64Range(0, 10).Draw(t, "gap")
		v := devs[rapid.IntRange(0, n-1).Draw(t, "device")]
		recs := v.d.Records()
		val := []byte(rapid.StringN(0, 2, -1).Draw(t, "value"))
		switch rapid.IntRange(0, 4).Draw(t, "action") {
		case 0:
			v.d.Join(devs[rapid.IntRange(0, n-1).Draw(t, "from")].d)
		case 1:
			v.d.AddRecord(rapid.IntRange(0, len(recs)).Draw(t, "at"), val, v.next(now))
		case 2:
			if len(recs) > 0 {
				v.d.DeleteRecord(rapid.IntRange(0, len(recs)-1).Draw(t, "at"), v.next(now))
			}
		case 3:
			if len(recs) > 0 {
				id := recs[rapid.IntRange(0, len(recs)-1).Draw(t, "at")]
				if _, err := v.d.EditField(id, rapid.SampledFrom(fields).Draw(t, "field"), val, v.next(now)); err != nil {
					t.Fatalf("EditField: %v", err)
				}
			}
		case 4:
			if len(recs) > 0 {
				v.d.MoveRecord(rapid.IntRange(0, len(recs)-1).Draw(t, "from"), rapid.IntRange(0, len(recs)-1).Draw(t, "to"), v.next(now))
			}
		}
		snaps = append(snaps, v.d.Clone())
	}
	return snaps
}

func pick(t *rapid.T, snaps []*baseline.LWWDoc, label string) *baseline.LWWDoc {
	return snaps[rapid.IntRange(0, len(snaps)-1).Draw(t, label)].Clone()
}

// mutator is one random op, drawn once and replayable on several copies of
// a state. Its dot is from a device no history uses, so it is fresh in
// every state; its clock reading may lie below the state's timestamps.
type mutator struct {
	kind    int
	pos, to float64
	field   string
	v       []byte
	ts      baseline.TS
}

func genMutator(t *rapid.T) mutator {
	return mutator{
		kind:  rapid.IntRange(0, 3).Draw(t, "mut kind"),
		pos:   rapid.Float64Range(0, 0.999).Draw(t, "mut pos"),
		to:    rapid.Float64Range(0, 0.999).Draw(t, "mut to"),
		field: rapid.SampledFrom(fields).Draw(t, "mut field"),
		v:     rapid.SliceOfN(rapid.Byte(), 0, 2).Draw(t, "mut value"),
		ts: baseline.TS{
			Phys: rapid.Int64Range(-50, 300).Draw(t, "mut phys"),
			Dot:  clock.Dot{Replica: maxReplicas + 1, Counter: rapid.Uint64Range(1, 5).Draw(t, "mut counter")},
		},
	}
}

// apply runs the mutator on s and returns its delta, or nil for an op on
// the empty list, which does not apply.
func (m mutator) apply(t *rapid.T, s *baseline.LWWDoc) *baseline.LWWDoc {
	recs := s.Records()
	n := len(recs)
	switch {
	case m.kind == 0:
		return s.AddRecord(int(m.pos*float64(n+1)), m.v, m.ts)
	case n == 0:
		return nil
	case m.kind == 1:
		return s.DeleteRecord(int(m.pos*float64(n)), m.ts)
	case m.kind == 2:
		return s.MoveRecord(int(m.pos*float64(n)), int(m.to*float64(n)), m.ts)
	}
	d, err := s.EditField(recs[int(m.pos*float64(n))], m.field, m.v, m.ts)
	if err != nil {
		t.Fatalf("EditField: %v", err)
	}
	return d
}

func enc(t interface{ Fatalf(string, ...any) }, s *baseline.LWWDoc) []byte {
	b, err := s.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	return b
}

func join(a, b *baseline.LWWDoc) *baseline.LWWDoc {
	c := a.Clone()
	c.Join(b)
	return c
}

func equalStates(t interface{ Fatalf(string, ...any) }, a, b *baseline.LWWDoc) bool {
	return bytes.Equal(enc(t, a), enc(t, b))
}

func TestT1Commutativity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b := pick(t, s, "a"), pick(t, s, "b")
		if !equalStates(t, join(a, b), join(b, a)) {
			t.Fatalf("a ⊔ b != b ⊔ a")
		}
	})
}

func TestT2Associativity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := genSnapshots(t)
		a, b, c := pick(t, s, "a"), pick(t, s, "b"), pick(t, s, "c")
		if !equalStates(t, join(join(a, b), c), join(a, join(b, c))) {
			t.Fatalf("(a ⊔ b) ⊔ c != a ⊔ (b ⊔ c)")
		}
	})
}

func TestT3Idempotence(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := pick(t, genSnapshots(t), "a")
		if !equalStates(t, join(a, a), a) {
			t.Fatalf("a ⊔ a != a")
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
		m := genMutator(t)
		m.ts.Phys = math.MaxInt64 // later than everything, so it changes a
		m.apply(t, a)
		for i := uint64(1); len(a.Records()) > 0; i++ {
			a.DeleteRecord(0, baseline.TS{Phys: math.MaxInt64, Dot: clock.Dot{Replica: maxReplicas + 2, Counter: i}})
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
		var d baseline.LWWDoc
		if err := d.UnmarshalBinary(enc(t, a)); err != nil {
			t.Fatalf("UnmarshalBinary: %v", err)
		}
		if !a.Leq(&d) || !d.Leq(a) || !equalStates(t, &d, a) || !bytes.Equal(d.ValueBytes(), a.ValueBytes()) ||
			d.Stats() != a.Stats() || d.Granularity() != a.Granularity() {
			t.Fatalf("decoded state differs from the original")
		}
		if same, eq := a.Leq(b) && b.Leq(a), equalStates(t, a, b); same != eq {
			t.Fatalf("states equal = %v but bytes equal = %v", same, eq)
		}
	})
}

// Stats on every reachable state: Live is the number of visible records,
// and only Record granularity keeps tombstones, whose bytes are those of
// the deleted entries (tech.md §5.3, §9).
func TestStatsOfHistories(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		for _, s := range genSnapshots(t) {
			st := s.Stats()
			if st.Live != len(s.Records()) || st.StateBytes != len(enc(t, s)) {
				t.Fatalf("Stats %+v with %d records", st, len(s.Records()))
			}
			if s.Granularity() == baseline.Document && (st.Tombstones != 0 || st.TombstoneBytes != 0) {
				t.Fatalf("a document keeps tombstones: %+v", st)
			}
			if (st.Tombstones == 0) != (st.TombstoneBytes == 0) {
				t.Fatalf("TombstoneBytes %d with %d tombstones", st.TombstoneBytes, st.Tombstones)
			}
		}
	})
}

func TestUnmarshalRejectsCorruptInput(t *testing.T) {
	k, v := uint8(crdt.KindBaselineLWW), codec.Version
	doc, rec := byte(baseline.Document), byte(baseline.Record)
	key := func(f float64) []byte { return uvarint(math.Float64bits(f)) }
	cat := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	// An entry of record "a": ts (phys 1, dot 1.1), live, then key and fields.
	entry := func(id string, k []byte, fields ...byte) []byte {
		return cat([]byte{byte(len(id))}, []byte(id), []byte{2, 1, 1, 0}, k, fields)
	}
	name := []byte{1, 4, 'n', 'a', 'm', 'e', 1, 'x'}
	tests := []struct {
		name string
		in   []byte
	}{
		{"empty", nil},
		{"wrong kind", []byte{uint8(crdt.KindListDoc), v, doc, 0, 0, 0, 0}},
		{"no granularity", []byte{k, v}},
		{"granularity 0", []byte{k, v, 0, 0, 0, 0, 0}},
		{"granularity 3", []byte{k, v, 3, 0}},
		{"bottom with a time", []byte{k, v, doc, 2, 0, 0, 0}},
		{"bottom with records", []byte{k, v, doc, 0, 0, 0, 1, 1, 'a', 0}},
		{"record twice", []byte{k, v, doc, 2, 1, 1, 2, 1, 'a', 0, 1, 'a', 0}},
		{"unknown field", []byte{k, v, doc, 2, 1, 1, 1, 1, 'a', 1, 3, 'f', 'o', 'o', 0}},
		{"fields out of order", []byte{k, v, doc, 2, 1, 1, 1, 1, 'a', 2, 3, 'q', 't', 'y', 0, 4, 'n', 'a', 'm', 'e', 0}},
		{"entries out of order", cat([]byte{k, v, rec, 2}, entry("b", key(1), name...), entry("a", key(0), name...))},
		{"entry with dot 0", cat([]byte{k, v, rec, 1, 1, 'a', 2, 1, 0, 1})},
		{"NaN key", cat([]byte{k, v, rec, 1}, entry("a", key(math.NaN()), name...))},
		{"infinite key", cat([]byte{k, v, rec, 1}, entry("a", key(math.Inf(1)), name...))},
		{"negative zero key", cat([]byte{k, v, rec, 1}, entry("a", key(math.Copysign(0, -1)), name...))},
		{"truncated", cat([]byte{k, v, rec, 1}, entry("a", key(1), name...))[:12]},
		{"trailing byte", cat([]byte{k, v, rec, 1}, entry("a", key(1), name...), []byte{0})},
	}
	if err := new(baseline.LWWDoc).UnmarshalBinary(cat([]byte{k, v, rec, 1}, entry("a", key(1), name...))); err != nil {
		t.Fatalf("the valid base of the corrupt inputs is rejected: %v", err)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := baseline.New(baseline.Record)
			s.AddRecord(0, []byte("keep"), baseline.TS{Phys: 1, Dot: clock.Dot{Replica: 1, Counter: 1}})
			before := enc(t, s)
			if err := s.UnmarshalBinary(tt.in); !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("UnmarshalBinary(%x) = %v, want ErrCorrupt", tt.in, err)
			}
			if !bytes.Equal(enc(t, s), before) {
				t.Fatalf("a rejected input changed the state")
			}
		})
	}
}

// uvarint returns the uvarint encoding of x.
func uvarint(x uint64) []byte {
	var w codec.Writer
	w.Uvarint(x)
	return w.Data()
}

// T8: any input decodes to an error or to a valid state, never a panic. A
// decoded state is canonical (re-encodes to the input) and behaves as a
// lattice element.
func FuzzStateUnmarshal(f *testing.F) {
	for _, g := range []baseline.Granularity{baseline.Document, baseline.Record} {
		f.Add(enc(f, baseline.New(g)))
		s := baseline.New(g)
		v := &device{d: s, id: 1, skew: -5}
		s.AddRecord(0, []byte("milk"), v.next(1))
		s.AddRecord(1, []byte("tea"), v.next(2))
		if _, err := s.EditField(s.Records()[0], "qty", []byte("2"), v.next(3)); err != nil {
			f.Fatal(err)
		}
		s.MoveRecord(0, 1, v.next(4))
		s.DeleteRecord(0, v.next(5))
		f.Add(enc(f, s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var d baseline.LWWDoc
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
		if !bytes.Equal(enc(t, j), data) || !d.Leq(j) || !baseline.New(d.Granularity()).Leq(&d) {
			t.Fatalf("decoded state is not a lattice element")
		}
		if st := d.Stats(); st.Live != len(d.Records()) {
			t.Fatalf("Stats().Live %d, %d records", st.Live, len(d.Records()))
		}
		d.ValueBytes()
	})
}
