package rga_test

import (
	"bytes"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/StanislavSizhuk/crdtsim/crdt"
	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/crdt/codec"
	"github.com/StanislavSizhuk/crdtsim/crdt/rga"
)

func id(t uint64, r clock.ReplicaID) clock.Lamport {
	return clock.Lamport{Time: t, Replica: r}
}

func vals(s *rga.State) []string {
	var out []string
	for _, v := range s.Values() {
		out = append(out, string(v))
	}
	return out
}

func wantList(t *testing.T, name string, s *rga.State, want ...string) {
	t.Helper()
	if got := vals(s); !slices.Equal(got, want) {
		t.Errorf("%s: list %q, want %q", name, got, want)
	}
}

// list returns the list of values typed front to back by replica r, with
// IDs at times 1, 2, ...
func list(r clock.ReplicaID, values ...string) *rga.State {
	s := rga.New()
	for i, v := range values {
		s.InsertAt(i, []byte(v), id(uint64(i+1), r))
	}
	return s
}

// next returns the ID a replica r would tick after merging s.
func next(s *rga.State, r clock.ReplicaID) clock.Lamport {
	return id(s.MaxTime()+1, r)
}

// T10 and the T2.5 criterion: concurrent inserts at one position are all
// present, in the same order on every replica whatever the merge order;
// children of one origin go by descending ID (tech.md §5.4).
func TestConcurrentInsertsAtOnePosition(t *testing.T) {
	base := list(1, "x", "y")
	reps := make([]*rga.State, 3)
	for i, v := range []string{"a", "b", "c"} {
		reps[i] = base.Clone()
		r := clock.ReplicaID(i + 1)
		reps[i].InsertAt(1, []byte(v), next(base, r))
		wantList(t, "own insert", reps[i], "x", v, "y")
	}
	for _, order := range [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
		s := base.Clone()
		for _, i := range order {
			s.Join(reps[i])
		}
		// All three are at time 3 after x, so the larger replica comes first;
		// y, inserted after x earlier, has the smallest ID of x's children.
		wantList(t, "merged", s, "x", "c", "b", "a", "y")
	}
}

// The T2.5 criterion, the 5.4 Lamport rule: an insert whose ID comes from a
// clock that observed every merged ID lands where it was asked, also after
// concurrent inserts at the same place merged in. An ID that is not above
// MaxTime would land after other children of its origin, so InsertAt
// refuses it.
func TestLamportRule(t *testing.T) {
	a := list(1, "x")
	b := a.Clone()
	b.InsertAt(1, []byte("b"), next(b, 2)) // b at (2,2), after x
	a.InsertAt(1, []byte("a"), next(a, 1)) // a at (2,1), after x, concurrently
	a.Join(b)
	wantList(t, "merged", a, "x", "b", "a")
	a.InsertAt(1, []byte("new"), next(a, 1)) // (3,1), after x
	wantList(t, "insert after merge", a, "x", "new", "b", "a")
	for _, stale := range []clock.Lamport{id(3, 2), id(2, 9), {}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("InsertAt with ID %v at MaxTime %d did not panic", stale, a.MaxTime())
				}
			}()
			a.InsertAt(1, []byte("stale"), stale)
		}()
	}
}

// A node whose origin has not arrived is an orphan: it and everything after
// it in its subtree stay invisible until the origin arrives (tech.md §5.4).
func TestOrphanInvisibleUntilOriginArrives(t *testing.T) {
	a := rga.New()
	dx := a.InsertAt(0, []byte("x"), id(1, 1))
	dy := a.InsertAt(1, []byte("y"), id(2, 1))
	dz := a.InsertAt(2, []byte("z"), id(3, 1))
	s := rga.New()
	s.Join(dz)
	s.Join(dy)
	if st := s.Stats(); s.Len() != 0 || st.Live != 0 || st.PayloadBytes != 0 || st.Tombstones != 0 {
		t.Fatalf("orphans are visible: Len %d, Stats %+v", s.Len(), st)
	}
	if s.MaxTime() != 3 {
		t.Fatalf("MaxTime() = %d, want 3: orphans count", s.MaxTime())
	}
	s.Join(dx)
	wantList(t, "after the origin", s, "x", "y", "z")
	if !equalStates(t, s, a) {
		t.Fatal("the deltas in reverse order give a different state")
	}
}

// A deleted node stays as an anchor: an insert after it made concurrently
// elsewhere still lands in its place (tech.md §5.4).
func TestDeletedNodeAnchorsInserts(t *testing.T) {
	a := list(1, "x", "y")
	b := a.Clone()
	a.DeleteAt(0)
	b.InsertAt(1, []byte("after x"), next(b, 2))
	a.Join(b)
	b.Join(a)
	for name, s := range map[string]*rga.State{"a": a, "b": b} {
		wantList(t, name, s, "after x", "y")
		if st := s.Stats(); st.Live != 2 || st.Tombstones != 1 {
			t.Errorf("%s: Stats() = %+v, want 2 live and 1 tombstone", name, st)
		}
	}
}

// Move = delete + insert of the same value; afterwards the value is at the
// visible index to (tech.md §5.4, D6). The expected lists come from moving
// within a plain slice.
func TestMove(t *testing.T) {
	start := []string{"a", "b", "c", "d"}
	for from := range start {
		for to := range start {
			s := list(1, start...)
			delta := s.Move(from, to, next(s, 1))
			want := slices.Insert(slices.Delete(slices.Clone(start), from, from+1), to, start[from])
			wantList(t, "moved", s, want...)
			if st := s.Stats(); st.Live != 4 || st.Tombstones != 1 {
				t.Errorf("move %d→%d: Stats() = %+v, want 4 live and 1 tombstone", from, to, st)
			}
			// The delta is the deleted ID and one new node; a joined copy of
			// the list sees the same move.
			if st := delta.Stats(); st.Tombstones != 1 {
				t.Errorf("move %d→%d: delta Stats() = %+v, want 1 tombstone", from, to, st)
			}
			j := list(1, start...)
			j.Join(delta)
			wantList(t, "joined", j, want...)
		}
	}
}

// D6: two concurrent moves of one element leave two copies of it; the
// original node is deleted once.
func TestConcurrentMovesDuplicate(t *testing.T) {
	base := list(1, "a", "b", "c")
	r1, r2 := base.Clone(), base.Clone()
	r1.Move(0, 2, next(base, 1))
	r2.Move(0, 1, next(base, 2))
	r1.Join(r2)
	r2.Join(r1)
	for name, s := range map[string]*rga.State{"r1": r1, "r2": r2} {
		wantList(t, name, s, "b", "a", "c", "a")
		if st := s.Stats(); st.Live != 4 || st.Tombstones != 1 {
			t.Errorf("%s: Stats() = %+v, want 4 live and 1 tombstone", name, st)
		}
	}
}

// MaxTime covers deleted IDs whose node has not arrived, since the next
// insert must be above every ID the replica has seen.
func TestMaxTimeCoversTombstones(t *testing.T) {
	a := list(1, "x")
	b := a.Clone()
	b.InsertAt(1, []byte("y"), id(7, 2))
	del := b.DeleteAt(1)
	a.Join(del)
	if got := a.MaxTime(); got != 7 {
		t.Fatalf("MaxTime() = %d, want 7", got)
	}
	wantList(t, "a", a, "x")
	if rga.New().MaxTime() != 0 {
		t.Fatal("MaxTime() of the empty list is not 0")
	}
}

func TestValuesAndValueBytes(t *testing.T) {
	s := list(1, "x", "", "yz")
	if s.Len() != 3 || string(s.At(2)) != "yz" || len(s.At(1)) != 0 {
		t.Fatalf("Len %d, At(2) %q, At(1) %q", s.Len(), s.At(2), s.At(1))
	}
	var w codec.Writer
	w.Count(3)
	for _, v := range []string{"x", "", "yz"} {
		w.Bytes([]byte(v))
	}
	if got := s.ValueBytes(); !bytes.Equal(got, w.Data()) {
		t.Errorf("ValueBytes() = %x, want %x", got, w.Data())
	}
	if got := rga.New().ValueBytes(); !bytes.Equal(got, []byte{0}) {
		t.Errorf("ValueBytes() of the empty list = %x, want 00", got)
	}
	st := s.Stats()
	if st.Live != 3 || st.Tombstones != 0 || st.PayloadBytes != 3 || st.StateBytes != len(enc(t, s)) {
		t.Errorf("Stats() = %+v, want 3 live, 3 payload bytes, %d state bytes", st, len(enc(t, s)))
	}
}

// InsertAt copies its value, and At and Values return copies.
func TestValuesAreCopied(t *testing.T) {
	v := []byte("abc")
	s := rga.New()
	s.InsertAt(0, v, id(1, 1))
	v[0] = 'X'
	s.At(0)[1] = 'Y'
	s.Values()[0][2] = 'Z'
	wantList(t, "list", s, "abc")
}

// The state is the nodes by ID, each with its origin and value, then the
// tombstones by ID (tech.md §5.4).
func TestEncodingLayout(t *testing.T) {
	s := rga.New()
	s.InsertAt(0, []byte("a"), id(1, 2))
	s.InsertAt(1, []byte("b"), id(2, 1))
	s.InsertAt(0, []byte("c"), id(3, 3))
	s.DeleteAt(1)
	var w codec.Writer
	w.Header(uint8(crdt.KindRGA))
	w.Count(3)
	w.Lamport(id(1, 2))
	w.Lamport(clock.Lamport{})
	w.Bytes([]byte("a"))
	w.Lamport(id(2, 1))
	w.Lamport(id(1, 2))
	w.Bytes([]byte("b"))
	w.Lamport(id(3, 3))
	w.Lamport(clock.Lamport{})
	w.Bytes([]byte("c"))
	w.Count(1)
	w.Lamport(id(1, 2))
	if got := enc(t, s); !bytes.Equal(got, w.Data()) {
		t.Errorf("MarshalBinary() = %x, want %x", got, w.Data())
	}
	wantList(t, "list", s, "c", "b")
}

func TestIndexPanics(t *testing.T) {
	tests := []struct {
		name string
		fn   func(s *rga.State)
	}{
		{"insert below 0", func(s *rga.State) { s.InsertAt(-1, nil, next(s, 1)) }},
		{"insert past the end", func(s *rga.State) { s.InsertAt(3, nil, next(s, 1)) }},
		{"delete at len", func(s *rga.State) { s.DeleteAt(2) }},
		{"delete below 0", func(s *rga.State) { s.DeleteAt(-1) }},
		{"move from len", func(s *rga.State) { s.Move(2, 0, next(s, 1)) }},
		{"move to len", func(s *rga.State) { s.Move(0, 2, next(s, 1)) }},
		{"move with a stale ID", func(s *rga.State) { s.Move(0, 1, id(2, 1)) }},
		{"at len", func(s *rga.State) { s.At(2) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := list(1, "x", "y")
			before := enc(t, s)
			defer func() {
				if recover() == nil {
					t.Error("did not panic")
				}
				if !bytes.Equal(enc(t, s), before) {
					t.Error("a refused call changed the state")
				}
			}()
			tt.fn(s)
		})
	}
	defer func() {
		if recover() == nil {
			t.Error("DeleteAt on the empty list did not panic")
		}
	}()
	rga.New().DeleteAt(0)
}

// One ID is one event with one node; two different nodes under one ID mean
// a broken clock.
func TestJoinPanicsOnTwoNodesOfOneID(t *testing.T) {
	headV := rga.New()
	headV.InsertAt(0, []byte("v"), id(2, 1)) // (2,1) after the head
	afterW := list(1, "w")
	afterW.InsertAt(1, []byte("v"), id(2, 1)) // (2,1) after w
	tests := []struct {
		name string
		a, b *rga.State
	}{
		{"other value", list(1, "x"), list(1, "y")},
		{"other origin", headV, afterW},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("Join did not panic")
				}
			}()
			tt.a.Join(tt.b)
		})
	}
}

func TestZeroValueIsBottom(t *testing.T) {
	var z rga.State
	if !z.Leq(rga.New()) || !rga.New().Leq(&z) || z.Len() != 0 {
		t.Fatal("zero State is not equal to New()")
	}
	z.InsertAt(0, []byte("x"), id(1, 1))
	var j rga.State
	j.Join(&z)
	wantList(t, "join into zero", &j, "x")
	var c rga.State
	if c.Clone().InsertAt(0, []byte("y"), id(1, 1)); c.Len() != 0 {
		t.Fatal("Clone of the zero State shares its maps")
	}
}

func TestCloneIsDeep(t *testing.T) {
	a := list(1, "x", "y")
	c := a.Clone()
	c.InsertAt(1, []byte("z"), next(c, 1))
	c.DeleteAt(0)
	c.Move(0, 1, next(c, 1))
	wantList(t, "original", a, "x", "y")
	if st := a.Stats(); st.Tombstones != 0 || a.MaxTime() != 2 {
		t.Fatalf("changing the clone changed the original: %+v", st)
	}
}

// liveEncoding parses an RGA state encoding by its layout (tech.md §5.4)
// and encodes it again without the deleted nodes and the tombstone set:
// the state a tombstone GC would leave (§5.3).
func liveEncoding(t interface{ Fatalf(string, ...any) }, b []byte) []byte {
	r := codec.NewReader(b)
	r.Header(uint8(crdt.KindRGA))
	type node struct {
		id, origin clock.Lamport
		value      []byte
	}
	nodes := make([]node, r.Count(5))
	for i := range nodes {
		nodes[i] = node{r.Lamport(), r.Lamport(), r.Bytes()}
	}
	deleted := map[clock.Lamport]bool{}
	for range r.Count(2) {
		deleted[r.Lamport()] = true
	}
	if err := r.Finish(); err != nil {
		t.Fatalf("parse state: %v", err)
	}
	nodes = slices.DeleteFunc(nodes, func(n node) bool { return deleted[n.id] })
	var w codec.Writer
	w.Header(uint8(crdt.KindRGA))
	w.Count(len(nodes))
	for _, n := range nodes {
		w.Lamport(n.id)
		w.Lamport(n.origin)
		w.Bytes(n.value)
	}
	w.Count(0)
	return w.Data()
}

// TombstoneBytes is what a tombstone GC would free (tech.md §5.3): the
// deleted nodes and the tombstone set. A deleted node goes even if it
// anchors a live one, which stays as an orphan of the encoding.
func TestTombstoneBytes(t *testing.T) {
	s := list(1, "x", "y", "z")
	if st := s.Stats(); st.TombstoneBytes != 0 {
		t.Fatalf("TombstoneBytes without deletes = %d, want 0", st.TombstoneBytes)
	}
	s.DeleteAt(2)
	if st, live := s.Stats(), list(1, "x", "y"); st.TombstoneBytes != st.StateBytes-len(enc(t, live)) {
		t.Fatalf("TombstoneBytes = %d, want %d", st.TombstoneBytes, st.StateBytes-len(enc(t, live)))
	}
	s.DeleteAt(0) // x anchors y
	var w codec.Writer
	w.Header(uint8(crdt.KindRGA))
	w.Count(1)
	w.Lamport(id(2, 1))
	w.Lamport(id(1, 1))
	w.Bytes([]byte("y"))
	w.Count(0)
	if st := s.Stats(); st.TombstoneBytes != st.StateBytes-len(w.Data()) {
		t.Fatalf("TombstoneBytes = %d, want %d", st.TombstoneBytes, st.StateBytes-len(w.Data()))
	}
}

// On every reachable state TombstoneBytes matches its definition, and it
// is 0 exactly when there are no tombstones.
func TestTombstoneBytesOfHistories(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		for _, s := range genSnapshots(t) {
			st := s.Stats()
			if want := st.StateBytes - len(liveEncoding(t, enc(t, s))); st.TombstoneBytes != want {
				t.Fatalf("TombstoneBytes = %d, want %d", st.TombstoneBytes, want)
			}
			if (st.TombstoneBytes == 0) != (st.Tombstones == 0) {
				t.Fatalf("TombstoneBytes %d with %d tombstones", st.TombstoneBytes, st.Tombstones)
			}
		}
	})
}
