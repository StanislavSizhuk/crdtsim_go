package ormap_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/ormap"
)

func dot(r clock.ReplicaID, c uint64) clock.Dot {
	return clock.Dot{Replica: r, Counter: c}
}

func ts(t uint64, r clock.ReplicaID) clock.Lamport {
	return clock.Lamport{Time: t, Replica: r}
}

func mustDelete(t *testing.T, s *ormap.State, k string) *ormap.State {
	t.Helper()
	d, err := s.Delete(k)
	if err != nil {
		t.Fatalf("Delete(%q): %v", k, err)
	}
	return d
}

func wantValue(t *testing.T, name string, s *ormap.State, k, want string) {
	t.Helper()
	if v, ok := s.Get(k); !ok || string(v) != want {
		t.Errorf("%s: Get(%q) = %q, %v; want %q, true", name, k, v, ok, want)
	}
}

// T10, add-wins keys (tech.md §5.4): Put(k) ∥ Delete(k) leaves k present
// with the value of the put, in either merge order.
func TestConcurrentPutWinsOverDelete(t *testing.T) {
	a := ormap.New()
	a.Put("k", []byte("v1"), dot(1, 1), ts(1, 1))
	b := a.Clone()
	a.Put("k", []byte("v2"), dot(1, 2), ts(2, 1)) // a overwrites k ...
	mustDelete(t, b, "k")                         // ... while b deletes the k it has seen
	if _, ok := b.Get("k"); ok {
		t.Fatal("k is visible right after its delete")
	}
	ab, ba := a.Clone(), b.Clone()
	ab.Join(b)
	ba.Join(a)
	for name, s := range map[string]*ormap.State{"a⊔b": ab, "b⊔a": ba} {
		wantValue(t, name, s, "k", "v2")
		if got := s.Keys(); !slices.Equal(got, []string{"k"}) {
			t.Errorf("%s: keys %q, want [k]", name, got)
		}
	}
}

// T10, the larger timestamp wins: of two concurrent puts both writes stay
// live, and the one with the larger Lamport gives the value, ties of time
// broken by replica.
func TestConcurrentPutsLargerTimestampWins(t *testing.T) {
	tests := []struct {
		name   string
		ta, tb clock.Lamport
		want   string
	}{
		{"later time", ts(7, 1), ts(3, 2), "a"},
		{"same time, larger replica", ts(5, 1), ts(5, 2), "b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, b := ormap.New(), ormap.New()
			a.Put("k", []byte("a"), dot(1, 1), tt.ta)
			b.Put("k", []byte("b"), dot(2, 1), tt.tb)
			ab, ba := a.Clone(), b.Clone()
			ab.Join(b)
			ba.Join(a)
			for name, s := range map[string]*ormap.State{"a⊔b": ab, "b⊔a": ba} {
				wantValue(t, name, s, "k", tt.want)
				if st := s.Stats(); st.Live != 1 || st.Tombstones != 0 {
					t.Errorf("%s: Stats() = %+v, want 1 key and no tombstones", name, st)
				}
			}
		})
	}
}

// The T2.4 criterion: an overwrite creates a tombstone for every write it
// replaces, the concurrent ones it has merged included (tech.md §5.4).
func TestOverwriteCreatesTombstone(t *testing.T) {
	s := ormap.New()
	s.Put("k", []byte("v1"), dot(1, 1), ts(1, 1))
	s.Put("k", []byte("v2"), dot(1, 2), ts(2, 1))
	wantValue(t, "after overwrite", s, "k", "v2")
	if st := s.Stats(); st.Live != 1 || st.Tombstones != 1 {
		t.Fatalf("after one overwrite Stats() = %+v, want 1 key and 1 tombstone", st)
	}
	other := ormap.New()
	other.Put("k", []byte("w"), dot(2, 1), ts(1, 2))
	s.Join(other) // two live writes of k now
	s.Put("k", []byte("v3"), dot(1, 3), ts(3, 1))
	wantValue(t, "after second overwrite", s, "k", "v3")
	if st := s.Stats(); st.Live != 1 || st.Tombstones != 3 {
		t.Fatalf("Stats() = %+v, want 1 key and 3 tombstones", st)
	}
}

// A delete removes every write of the key it has observed; the tombstones
// count the removed writes, not the removed keys.
func TestDeleteRemovesObservedWrites(t *testing.T) {
	a, b := ormap.New(), ormap.New()
	a.Put("k", []byte("a"), dot(1, 1), ts(1, 1))
	b.Put("k", []byte("b"), dot(2, 1), ts(1, 2))
	b.Put("other", []byte("o"), dot(2, 2), ts(2, 2))
	a.Join(b)
	mustDelete(t, a, "k")
	b.Join(a)
	for name, s := range map[string]*ormap.State{"a": a, "b": b} {
		if _, ok := s.Get("k"); ok {
			t.Errorf("%s: k survived a delete that observed both its writes", name)
		}
		if st := s.Stats(); st.Live != 1 || st.Tombstones != 2 || st.PayloadBytes != len("other")+len("o") {
			t.Errorf("%s: Stats() = %+v, want 1 key, 2 tombstones, 6 payload bytes", name, st)
		}
	}
	b.Put("k", []byte("again"), dot(2, 3), ts(3, 2))
	a.Join(b)
	wantValue(t, "after a re-put", a, "k", "again")
}

// A delete of a key without a live write is not applicable: it returns
// crdt.ErrNoop and changes nothing.
func TestDeleteWithoutLiveWriteIsNoop(t *testing.T) {
	s := ormap.New()
	s.Put("k", []byte("v"), dot(1, 1), ts(1, 1))
	mustDelete(t, s, "k")
	before := enc(t, s)
	for _, k := range []string{"k", "never put"} {
		d, err := s.Delete(k)
		if !errors.Is(err, crdt.ErrNoop) || d != nil {
			t.Errorf("Delete(%q) = %v, %v; want nil, ErrNoop", k, d, err)
		}
	}
	if !bytes.Equal(enc(t, s), before) {
		t.Error("a no-op delete changed the state")
	}
}

// The deltas are {Entries: {k: {dot: {v, ts}}}, Removed: live dots of k}
// and {Removed: live dots of k} (tech.md §5.4).
func TestDeltas(t *testing.T) {
	s := ormap.New()
	first := s.Put("k", []byte("v1"), dot(3, 1), ts(1, 3))
	want := ormap.New()
	want.Put("k", []byte("v1"), dot(3, 1), ts(1, 3))
	if !equalStates(t, first, want) {
		t.Error("first Put delta differs from {k: {(3,1): v1}}")
	}
	s.Put("j", []byte("x"), dot(3, 2), ts(2, 3))
	over := s.Put("k", []byte("v2"), dot(3, 3), ts(3, 3))
	if st := over.Stats(); st.Live != 1 || st.Tombstones != 1 || len(over.Keys()) != 1 {
		t.Errorf("overwrite delta Stats() = %+v, want only k with 1 tombstone", st)
	}
	wantValue(t, "overwrite delta", over, "k", "v2")
	del := mustDelete(t, s, "k")
	if st := del.Stats(); st.Live != 0 || st.Tombstones != 1 {
		t.Errorf("Delete delta Stats() = %+v, want 1 tombstone and no keys", st)
	}
}

// In delta mode an overwrite delta can arrive before the write it replaces.
// Its tombstone then masks that write when it arrives.
func TestTombstoneBeforeWrite(t *testing.T) {
	a := ormap.New()
	first := a.Put("k", []byte("v1"), dot(1, 1), ts(1, 1))
	over := a.Put("k", []byte("v2"), dot(1, 2), ts(2, 1))
	s := ormap.New()
	s.Join(over)
	s.Join(first)
	wantValue(t, "reverse order", s, "k", "v2")
	if !equalStates(t, s, a) {
		t.Fatal("the deltas in reverse order give a different state")
	}
}

// MaxTime covers every write, also removed and losing ones, since the next
// put must be later than all of them.
func TestMaxTime(t *testing.T) {
	s := ormap.New()
	if s.MaxTime() != 0 {
		t.Fatalf("MaxTime() of the empty map = %d", s.MaxTime())
	}
	s.Put("k", []byte("v"), dot(1, 1), ts(8, 1))
	s.Put("j", []byte("v"), dot(1, 2), ts(3, 1))
	mustDelete(t, s, "k")
	if got := s.MaxTime(); got != 8 {
		t.Fatalf("MaxTime() = %d, want 8 (the removed write)", got)
	}
}

func TestKeysAndValueBytes(t *testing.T) {
	s := ormap.New()
	for i, k := range []string{"b", "", "ab", "a", "B"} {
		s.Put(k, []byte{byte('0' + i)}, dot(1, uint64(i+1)), ts(uint64(i+1), 1))
	}
	mustDelete(t, s, "ab")
	want := []string{"", "B", "a", "b"}
	if got := s.Keys(); !slices.Equal(got, want) {
		t.Errorf("Keys() = %q, want %q", got, want)
	}
	var w codec.Writer
	w.Count(4)
	for _, kv := range [][2]string{{"", "1"}, {"B", "4"}, {"a", "3"}, {"b", "0"}} {
		w.Text(kv[0])
		w.Bytes([]byte(kv[1]))
	}
	if got := s.ValueBytes(); !bytes.Equal(got, w.Data()) {
		t.Errorf("ValueBytes() = %x, want %x", got, w.Data())
	}
	if got := ormap.New().ValueBytes(); !bytes.Equal(got, []byte{0}) {
		t.Errorf("ValueBytes() of the empty map = %x, want 00", got)
	}
}

// The state is the writes by key, each with its dot, timestamp and value,
// then the tombstones; dots in (replica, counter) order (tech.md §5.4).
func TestEncodingLayout(t *testing.T) {
	s := ormap.New()
	s.Put("y", []byte("Y"), dot(2, 1), ts(1, 2))
	s.Put("x", []byte("x5"), dot(1, 5), ts(4, 1))
	other := ormap.New()
	other.Put("x", []byte("x2"), dot(1, 2), ts(2, 1))
	s.Join(other)
	mustDelete(t, s, "y")
	var w codec.Writer
	w.Header(uint8(crdt.KindORMap))
	w.Count(2)
	w.Text("x")
	w.Count(2)
	w.Dot(dot(1, 2))
	w.Lamport(ts(2, 1))
	w.Bytes([]byte("x2"))
	w.Dot(dot(1, 5))
	w.Lamport(ts(4, 1))
	w.Bytes([]byte("x5"))
	w.Text("y")
	w.Count(1)
	w.Dot(dot(2, 1))
	w.Lamport(ts(1, 2))
	w.Bytes([]byte("Y"))
	w.Count(1)
	w.Dot(dot(2, 1))
	if got := enc(t, s); !bytes.Equal(got, w.Data()) {
		t.Errorf("MarshalBinary() = %x, want %x", got, w.Data())
	}
	if st := s.Stats(); st.StateBytes != len(w.Data()) || st.PayloadBytes != len("x")+len("x5") {
		t.Errorf("Stats() = %+v, want %d state bytes and 3 payload bytes", st, len(w.Data()))
	}
}

// Put copies its value and Get returns a copy, so no caller can change a
// stored write.
func TestValuesAreCopied(t *testing.T) {
	v := []byte("abc")
	s := ormap.New()
	s.Put("k", v, dot(1, 1), ts(1, 1))
	v[0] = 'X'
	got, _ := s.Get("k")
	got[1] = 'Y'
	wantValue(t, "state", s, "k", "abc")
}

func TestZeroValueIsBottom(t *testing.T) {
	var z ormap.State
	if !z.Leq(ormap.New()) || !ormap.New().Leq(&z) {
		t.Fatal("zero State is not equal to New()")
	}
	z.Put("k", []byte("v"), dot(1, 1), ts(1, 1))
	var j ormap.State
	j.Join(&z)
	wantValue(t, "join into zero", &j, "k", "v")
	var c ormap.State
	if c.Clone().Put("j", nil, dot(1, 1), ts(1, 1)); len(c.Keys()) != 0 {
		t.Fatal("Clone of the zero State shares its maps")
	}
}

func TestCloneIsDeep(t *testing.T) {
	a := ormap.New()
	a.Put("k", []byte("v"), dot(1, 1), ts(1, 1))
	c := a.Clone()
	c.Put("k", []byte("w"), dot(1, 2), ts(2, 1))
	c.Put("j", []byte("x"), dot(1, 3), ts(3, 1))
	mustDelete(t, c, "j")
	wantValue(t, "original", a, "k", "v")
	if st := a.Stats(); st.Live != 1 || st.Tombstones != 0 {
		t.Fatalf("changing the clone changed the original: %+v", st)
	}
}

func TestPutPanics(t *testing.T) {
	tests := []struct {
		name string
		dot  clock.Dot
		ts   clock.Lamport
	}{
		{"zero dot counter", clock.Dot{Replica: 1}, ts(1, 1)},
		{"zero timestamp", dot(1, 1), clock.Lamport{}},
		{"timestamp time 0", dot(1, 1), clock.Lamport{Replica: 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("Put did not panic")
				}
			}()
			ormap.New().Put("k", nil, tt.dot, tt.ts)
		})
	}
}

// One dot is one event with one write; two different writes under one dot
// mean a broken dot source.
func TestJoinPanicsOnTwoWritesOfOneDot(t *testing.T) {
	tests := []struct {
		name string
		v    string
		ts   clock.Lamport
	}{
		{"other value", "w", ts(1, 1)},
		{"other timestamp", "v", ts(2, 1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, b := ormap.New(), ormap.New()
			a.Put("k", []byte("v"), dot(1, 1), ts(1, 1))
			b.Put("k", []byte(tt.v), dot(1, 1), tt.ts)
			defer func() {
				if recover() == nil {
					t.Error("Join did not panic")
				}
			}()
			a.Join(b)
		})
	}
}

// TombstoneBytes is what a tombstone GC would free (tech.md §5.3): the
// encoding without the removed writes, the keys left without writes and the
// removed set is that of a map holding only the live writes. An overwrite
// leaves a tombstone too.
func TestTombstoneBytes(t *testing.T) {
	s := ormap.New()
	s.Put("a", []byte("1"), dot(1, 1), ts(1, 1))
	s.Put("b", []byte("2"), dot(1, 2), ts(2, 1))
	if st := s.Stats(); st.TombstoneBytes != 0 {
		t.Fatalf("TombstoneBytes without tombstones = %d, want 0", st.TombstoneBytes)
	}
	s.Put("a", []byte("3"), dot(1, 3), ts(3, 1))
	mustDelete(t, s, "b")
	live := ormap.New()
	live.Put("a", []byte("3"), dot(1, 3), ts(3, 1))
	st := s.Stats()
	if want := st.StateBytes - len(enc(t, live)); st.TombstoneBytes != want || want <= 0 {
		t.Fatalf("TombstoneBytes = %d, want %d", st.TombstoneBytes, want)
	}
	d := mustDelete(t, live, "a")
	if got, want := d.Stats().TombstoneBytes, len(enc(t, d))-len(enc(t, ormap.New())); got != want {
		t.Fatalf("TombstoneBytes of a delete delta = %d, want %d", got, want)
	}
}
