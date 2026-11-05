package orset_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/orset"
)

func dot(r clock.ReplicaID, c uint64) clock.Dot {
	return clock.Dot{Replica: r, Counter: c}
}

func mustRemove(t *testing.T, s *orset.State, e string) *orset.State {
	t.Helper()
	d, err := s.Remove(e)
	if err != nil {
		t.Fatalf("Remove(%q): %v", e, err)
	}
	return d
}

// T10, add-wins (tech.md §5.4): an add concurrent with a remove of the same
// element survives the merge, in either merge order.
func TestConcurrentAddWins(t *testing.T) {
	a := orset.New()
	a.Add("x", dot(1, 1))
	b := a.Clone()
	a.Add("x", dot(1, 2)) // a adds x again ...
	mustRemove(t, b, "x") // ... while b removes the x it has seen
	if b.Contains("x") {
		t.Fatal("x is visible right after its remove")
	}
	ab, ba := a.Clone(), b.Clone()
	ab.Join(b)
	ba.Join(a)
	for name, s := range map[string]*orset.State{"a⊔b": ab, "b⊔a": ba} {
		if !s.Contains("x") || !slices.Equal(s.Elems(), []string{"x"}) {
			t.Errorf("%s: elements %q, want [x]", name, s.Elems())
		}
		if got := s.Stats().Tombstones; got != 1 {
			t.Errorf("%s: %d tombstones, want 1 (the tag b removed)", name, got)
		}
	}
}

// A remove that observed every add of an element removes it everywhere; a
// later add brings it back.
func TestObservedRemoveAndReAdd(t *testing.T) {
	a, b := orset.New(), orset.New()
	a.Add("x", dot(1, 1))
	b.Add("x", dot(2, 1))
	a.Join(b)
	mustRemove(t, a, "x")
	b.Join(a)
	if a.Contains("x") || b.Contains("x") {
		t.Fatal("x survived a remove that observed both its tags")
	}
	b.Add("x", dot(2, 2))
	a.Join(b)
	if !a.Contains("x") {
		t.Fatal("x is missing after a re-add")
	}
}

// Tombstones count removed tags, not removed elements (tech.md §5.4).
func TestTombstonesCountRemovedTags(t *testing.T) {
	s := orset.New()
	s.Add("x", dot(1, 1))
	s.Add("x", dot(1, 2))
	s.Add("y", dot(1, 3))
	s.Add("z", dot(1, 4))
	mustRemove(t, s, "x")
	mustRemove(t, s, "y")
	st := s.Stats()
	if st.Tombstones != 3 || st.Live != 1 || st.PayloadBytes != 1 {
		t.Fatalf("Stats() = %+v, want 3 tombstones, 1 live, 1 payload byte", st)
	}
	if st.StateBytes != len(enc(t, s)) {
		t.Fatalf("StateBytes %d, encoding has %d", st.StateBytes, len(enc(t, s)))
	}
}

// A remove without a live tag of the element is not applicable: it returns
// crdt.ErrNoop and changes nothing.
func TestRemoveWithoutLiveTagIsNoop(t *testing.T) {
	s := orset.New()
	s.Add("x", dot(1, 1))
	mustRemove(t, s, "x")
	before := enc(t, s)
	for _, e := range []string{"x", "never added"} {
		d, err := s.Remove(e)
		if !errors.Is(err, crdt.ErrNoop) || d != nil {
			t.Errorf("Remove(%q) = %v, %v; want nil, ErrNoop", e, d, err)
		}
	}
	if !bytes.Equal(enc(t, s), before) {
		t.Error("a no-op remove changed the state")
	}
}

// The deltas are {Adds: {e: {dot}}} and {Removed: live tags of e}.
func TestDeltas(t *testing.T) {
	s := orset.New()
	add := s.Add("x", dot(3, 1))
	s.Add("x", dot(3, 2))
	s.Add("y", dot(3, 3))
	want := orset.New()
	want.Add("x", dot(3, 1))
	if !equalStates(t, add, want) {
		t.Errorf("Add delta differs from {x: {(3,1)}}")
	}
	rm := mustRemove(t, s, "x")
	if st := rm.Stats(); st.Tombstones != 2 || st.Live != 0 {
		t.Errorf("Remove delta Stats() = %+v, want 2 tombstones and no elements", st)
	}
}

// In delta mode a remove delta can arrive before the add it removes. The
// tombstone then masks the add when it arrives.
func TestTombstoneBeforeAdd(t *testing.T) {
	a := orset.New()
	add := a.Add("x", dot(1, 1))
	rm := mustRemove(t, a, "x")
	s := orset.New()
	s.Join(rm)
	if st := s.Stats(); st.Tombstones != 1 || st.Live != 0 {
		t.Fatalf("Stats() = %+v after the remove delta alone", st)
	}
	s.Join(add)
	if s.Contains("x") {
		t.Fatal("an add removed before it arrived is visible")
	}
	if !equalStates(t, s, a) {
		t.Fatal("the deltas in reverse order give a different state")
	}
}

func TestElemsAreSorted(t *testing.T) {
	s := orset.New()
	for i, e := range []string{"b", "", "ab", "a", "B"} {
		s.Add(e, dot(1, uint64(i+1)))
	}
	want := []string{"", "B", "a", "ab", "b"}
	if got := s.Elems(); !slices.Equal(got, want) {
		t.Errorf("Elems() = %q, want %q", got, want)
	}
	var w codec.Writer
	w.Count(len(want))
	for _, e := range want {
		w.Text(e)
	}
	if got := s.ValueBytes(); !bytes.Equal(got, w.Data()) {
		t.Errorf("ValueBytes() = %x, want %x", got, w.Data())
	}
	if got := orset.New().ValueBytes(); !bytes.Equal(got, []byte{0}) {
		t.Errorf("ValueBytes() of the empty set = %x, want 00", got)
	}
}

// The state is the adds by element, each with its dots, then the
// tombstones; dots in (replica, counter) order (tech.md §5.4).
func TestEncodingLayout(t *testing.T) {
	s := orset.New()
	s.Add("y", dot(2, 1))
	s.Add("x", dot(1, 5))
	s.Add("x", dot(1, 2))
	mustRemove(t, s, "y")
	var w codec.Writer
	w.Header(uint8(crdt.KindORSet))
	w.Count(2)
	w.Text("x")
	w.Count(2)
	w.Dot(dot(1, 2))
	w.Dot(dot(1, 5))
	w.Text("y")
	w.Count(1)
	w.Dot(dot(2, 1))
	w.Count(1)
	w.Dot(dot(2, 1))
	if got := enc(t, s); !bytes.Equal(got, w.Data()) {
		t.Errorf("MarshalBinary() = %x, want %x", got, w.Data())
	}
}

func TestZeroValueIsBottom(t *testing.T) {
	var z orset.State
	if !z.Leq(orset.New()) || !orset.New().Leq(&z) {
		t.Fatal("zero State is not equal to New()")
	}
	z.Add("x", dot(1, 1))
	var j orset.State
	j.Join(&z)
	if !j.Contains("x") {
		t.Fatal("Join into the zero State lost x")
	}
	var c orset.State
	if c.Clone().Add("y", dot(1, 1)); c.Contains("y") {
		t.Fatal("Clone of the zero State shares its maps")
	}
}

func TestCloneIsDeep(t *testing.T) {
	a := orset.New()
	a.Add("x", dot(1, 1))
	c := a.Clone()
	c.Add("x", dot(1, 2))
	c.Add("y", dot(1, 3))
	mustRemove(t, c, "x")
	if !a.Contains("x") || a.Contains("y") || a.Stats().Tombstones != 0 {
		t.Fatal("changing the clone changed the original")
	}
}

func TestAddZeroDotPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Add with a zero dot counter did not panic")
		}
	}()
	orset.New().Add("x", clock.Dot{Replica: 1})
}

// TombstoneBytes is what a tombstone GC would free (tech.md §5.3): the
// encoding without the removed tags, the elements left without tags and
// the removed set is that of a state holding only the live adds.
func TestTombstoneBytes(t *testing.T) {
	s := orset.New()
	s.Add("x", dot(1, 1))
	s.Add("x", dot(1, 2))
	s.Add("y", dot(1, 3))
	s.Add("z", dot(1, 4))
	if st := s.Stats(); st.TombstoneBytes != 0 {
		t.Fatalf("TombstoneBytes without removes = %d, want 0", st.TombstoneBytes)
	}
	mustRemove(t, s, "x")
	mustRemove(t, s, "y")
	s.Add("y", dot(1, 5))
	live := orset.New()
	live.Add("z", dot(1, 4))
	live.Add("y", dot(1, 5))
	st := s.Stats()
	if want := st.StateBytes - len(enc(t, live)); st.TombstoneBytes != want || want <= 0 {
		t.Fatalf("TombstoneBytes = %d, want %d", st.TombstoneBytes, want)
	}
	// A remove delta holds only tombstones: all of it is freed but the
	// empty state.
	d := mustRemove(t, live, "z")
	if got, want := d.Stats().TombstoneBytes, len(enc(t, d))-len(enc(t, orset.New())); got != want {
		t.Fatalf("TombstoneBytes of a remove delta = %d, want %d", got, want)
	}
}
