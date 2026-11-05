package clock_test

import (
	"maps"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
)

// genVV draws vectors over few replicas with small counters, so equal,
// ordered and concurrent pairs all occur often. Zero entries are kept on
// purpose: they must behave like missing ones.
func genVV() *rapid.Generator[clock.VersionVector] {
	return rapid.Custom(func(t *rapid.T) clock.VersionVector {
		m := rapid.MapOfN(rapid.Uint32Range(0, 3), rapid.Uint64Range(0, 3), 0, 4).Draw(t, "entries")
		v := clock.VersionVector{}
		for r, c := range m {
			v[clock.ReplicaID(r)] = c
		}
		return v
	})
}

// sameEvents is the reference equality: both vectors have seen the same
// events, so zero entries are ignored. It does not use Compare, which is
// under test.
func sameEvents(a, b clock.VersionVector) bool {
	return maps.Equal(nonZero(a), nonZero(b))
}

func nonZero(v clock.VersionVector) map[clock.ReplicaID]uint64 {
	m := map[clock.ReplicaID]uint64{}
	for r, c := range v {
		if c > 0 {
			m[r] = c
		}
	}
	return m
}

func merged(a, b clock.VersionVector) clock.VersionVector {
	c := a.Clone()
	c.Merge(b)
	return c
}

func TestVVGetAndContains(t *testing.T) {
	v := clock.VersionVector{1: 3, 2: 0}
	tests := []struct {
		d    clock.Dot
		want bool
	}{
		{clock.Dot{Replica: 1, Counter: 1}, true},
		{clock.Dot{Replica: 1, Counter: 3}, true},
		{clock.Dot{Replica: 1, Counter: 4}, false},
		{clock.Dot{Replica: 2, Counter: 1}, false},
		{clock.Dot{Replica: 9, Counter: 1}, false},
	}
	for _, tt := range tests {
		if got := v.Contains(tt.d); got != tt.want {
			t.Errorf("%v.Contains(%v) = %v, want %v", v, tt.d, got, tt.want)
		}
	}
	if got := v.Get(1); got != 3 {
		t.Errorf("Get(1) = %d, want 3", got)
	}
	if got := v.Get(9); got != 0 {
		t.Errorf("Get(missing) = %d, want 0", got)
	}
	if got := (clock.VersionVector(nil)).Get(1); got != 0 {
		t.Errorf("nil.Get(1) = %d, want 0", got)
	}
}

// Contains(d) is exactly d.Counter <= v[d.Replica] (tech.md §5.1).
func TestVVContainsMatchesDefinition(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		v := genVV().Draw(t, "v")
		d := clock.Dot{
			Replica: clock.ReplicaID(rapid.Uint32Range(0, 4).Draw(t, "replica")),
			Counter: rapid.Uint64Range(1, 5).Draw(t, "counter"),
		}
		if got, want := v.Contains(d), d.Counter <= v.Get(d.Replica); got != want {
			t.Fatalf("%v.Contains(%v) = %v, want %v", v, d, got, want)
		}
	})
}

// Each of the four outcomes, including zero entries and nil vectors.
func TestVVCompareExamples(t *testing.T) {
	tests := []struct {
		name string
		a, b clock.VersionVector
		want clock.Order
	}{
		{"both empty", clock.VersionVector{}, clock.VersionVector{}, clock.Equal},
		{"nil and empty", nil, clock.VersionVector{}, clock.Equal},
		{"zero entry equals missing", clock.VersionVector{1: 0}, nil, clock.Equal},
		{"same entries", clock.VersionVector{1: 2, 2: 1}, clock.VersionVector{2: 1, 1: 2}, clock.Equal},
		{"empty before non-empty", nil, clock.VersionVector{3: 1}, clock.Before},
		{"pointwise smaller", clock.VersionVector{1: 1, 2: 1}, clock.VersionVector{1: 2, 2: 1}, clock.Before},
		{"missing replica", clock.VersionVector{1: 2}, clock.VersionVector{1: 2, 2: 1}, clock.Before},
		{"pointwise larger", clock.VersionVector{1: 3, 2: 1}, clock.VersionVector{1: 2}, clock.After},
		{"non-empty after nil", clock.VersionVector{1: 1}, nil, clock.After},
		{"crossed entries", clock.VersionVector{1: 2, 2: 1}, clock.VersionVector{1: 1, 2: 2}, clock.Concurrent},
		{"disjoint replicas", clock.VersionVector{1: 1}, clock.VersionVector{2: 1}, clock.Concurrent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.a.Compare(tt.b); got != tt.want {
				t.Errorf("%v.Compare(%v) = %v, want %v", tt.a, tt.b, got, tt.want)
			}
		})
	}
}

// Merge is the pointwise maximum (tech.md §5.1), checked entry by entry.
func TestVVMergeIsPointwiseMax(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a, b := genVV().Draw(t, "a"), genVV().Draw(t, "b")
		bBefore := b.Clone()
		m := merged(a, b)
		for _, v := range []clock.VersionVector{a, b, m} {
			for r := range v {
				if want := max(a.Get(r), b.Get(r)); m.Get(r) != want {
					t.Fatalf("merge(%v, %v)[%d] = %d, want %d", a, b, r, m.Get(r), want)
				}
			}
		}
		if !maps.Equal(b, bBefore) {
			t.Fatalf("Merge modified its argument: %v, was %v", b, bBefore)
		}
	})
}

func TestVVMergeLaws(t *testing.T) {
	t.Run("commutative", func(t *testing.T) {
		rapid.Check(t, func(t *rapid.T) {
			a, b := genVV().Draw(t, "a"), genVV().Draw(t, "b")
			if ab, ba := merged(a, b), merged(b, a); !sameEvents(ab, ba) {
				t.Fatalf("a⊔b = %v, b⊔a = %v", ab, ba)
			}
		})
	})
	t.Run("associative", func(t *testing.T) {
		rapid.Check(t, func(t *rapid.T) {
			a, b, c := genVV().Draw(t, "a"), genVV().Draw(t, "b"), genVV().Draw(t, "c")
			if l, r := merged(merged(a, b), c), merged(a, merged(b, c)); !sameEvents(l, r) {
				t.Fatalf("(a⊔b)⊔c = %v, a⊔(b⊔c) = %v", l, r)
			}
		})
	})
	t.Run("idempotent", func(t *testing.T) {
		rapid.Check(t, func(t *rapid.T) {
			a := genVV().Draw(t, "a")
			if aa := merged(a, a); !sameEvents(aa, a) {
				t.Fatalf("a⊔a = %v, a = %v", aa, a)
			}
		})
	})
}

// Compare agrees with Merge, the join of the lattice: a ⊑ b ⇔ a⊔b = b.
func TestVVCompareConsistentWithMerge(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a, b := genVV().Draw(t, "a"), genVV().Draw(t, "b")
		m := merged(a, b)
		leq, geq := sameEvents(m, b), sameEvents(m, a)
		var want clock.Order
		switch {
		case leq && geq:
			want = clock.Equal
		case leq:
			want = clock.Before
		case geq:
			want = clock.After
		default:
			want = clock.Concurrent
		}
		if got := a.Compare(b); got != want {
			t.Fatalf("%v.Compare(%v) = %v, want %v (a⊔b = %v)", a, b, got, want, m)
		}
	})
}

// Swapping the arguments mirrors the result.
func TestVVCompareAntisymmetric(t *testing.T) {
	mirror := map[clock.Order]clock.Order{
		clock.Equal: clock.Equal, clock.Before: clock.After,
		clock.After: clock.Before, clock.Concurrent: clock.Concurrent,
	}
	rapid.Check(t, func(t *rapid.T) {
		a, b := genVV().Draw(t, "a"), genVV().Draw(t, "b")
		if ab, ba := a.Compare(b), b.Compare(a); ba != mirror[ab] {
			t.Fatalf("a.Compare(b) = %v but b.Compare(a) = %v", ab, ba)
		}
	})
}

func TestVVMergeIntoNilWithoutEntries(t *testing.T) {
	var v clock.VersionVector
	v.Merge(nil)
	v.Merge(clock.VersionVector{1: 0})
	if len(v) != 0 {
		t.Fatalf("v = %v, want empty", v)
	}
}

func TestVVCloneIsDeep(t *testing.T) {
	orig := clock.VersionVector{1: 1, 2: 2}
	c := orig.Clone()
	c[1] = 5
	c[3] = 1
	if !maps.Equal(orig, clock.VersionVector{1: 1, 2: 2}) {
		t.Fatalf("mutating the clone changed the original: %v", orig)
	}
	nc := clock.VersionVector(nil).Clone()
	if nc == nil {
		t.Fatal("nil.Clone() = nil, want an empty vector that can be merged into")
	}
	nc.Merge(clock.VersionVector{1: 1})
}
