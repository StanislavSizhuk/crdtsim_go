//go:build integration

package store

import (
	"context"
	"math"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

// T28 for RotateEpochs (tech.md §22.6, §22.12 v31) on a real PostgreSQL.

// lastValue is the last value the identity of table.column issued, 0 if
// none; reading it issues nothing.
func lastValue(t *testing.T, s *Store, table, column string) int64 {
	t.Helper()
	var v int64
	err := s.pool.QueryRow(context.Background(),
		"select coalesce(pg_sequence_last_value(pg_get_serial_sequence($1, $2)::regclass), 0)", table, column).Scan(&v)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// lastValues reads the identities RotateEpochs moves, in its order.
func lastValues(t *testing.T, s *Store) [3]int64 {
	t.Helper()
	return [3]int64{lastValue(t, s, "users", "id"), lastValue(t, s, "pages", "id"), lastValue(t, s, "devices", "replica")}
}

// draws returns an epoch source that hands out es in order and fails the
// test when it runs dry.
func draws(t *testing.T, es ...uint64) (func() uint64, func() int) {
	return func() uint64 {
			if len(es) == 0 {
				t.Fatal("the epoch source ran dry")
			}
			e := es[0]
			es = es[1:]
			return e
		}, func() int {
			return len(es)
		}
}

func loadSnapshot(t *testing.T, s *Store, id int64) hub.Snapshot {
	t.Helper()
	snap, err := s.LoadPage(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func TestRotateEpochs(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	alice := mustUser(t, s, "alice", false)
	if _, err := s.CreateDevice(ctx, alice, day0); err != nil {
		t.Fatal(err)
	}
	id1, p1 := newHubPage(t, s, 42)
	id2, _ := newHubPage(t, s, 43)
	// A commit gives page 1 a state, a log, seq and floor that must stay.
	if err := s.CommitPage(ctx, id1, nextCommit(t, p1, hub.NewClient(7), 1000, "milk")); err != nil {
		t.Fatal(err)
	}
	before1, before2 := loadSnapshot(t, s, id1), loadSnapshot(t, s, id2)
	last := lastValues(t, s)

	unchanged := func(name string) {
		t.Helper()
		sameSnapshot(t, loadSnapshot(t, s, id1), before1)
		sameSnapshot(t, loadSnapshot(t, s, id2), before2)
		if got := lastValues(t, s); got != last {
			t.Fatalf("%s moved the identities from %v to %v", name, last, got)
		}
	}
	failing := []struct {
		name   string
		epochs []uint64
	}{
		{"epoch 0", []uint64{0}},
		{"epoch 2^63", []uint64{1 << 63}},
		{"epoch MaxUint64", []uint64{math.MaxUint64}},
		{"a valid page 1, epoch 0 for page 2", []uint64{1001, 0}},
		{"only the old epoch", []uint64{42, 42, 42, 42, 42, 42, 42, 42, 42, 42, 42, 42, 42, 42, 42, 42}},
	}
	for _, tt := range failing {
		next, _ := draws(t, tt.epochs...)
		if n, err := s.RotateEpochs(ctx, next); err == nil {
			t.Fatalf("%s: rotated %d pages, want an error", tt.name, n)
		}
		unchanged(tt.name)
	}

	// The first draw is page 1's old epoch, so it is drawn again.
	next, left := draws(t, 42, 1001, 1002)
	n, err := s.RotateEpochs(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 || left() != 0 {
		t.Fatalf("rotated %d pages with %d draws left, want 2 and 0", n, left())
	}
	want1, want2 := before1, before2
	want1.Epoch, want2.Epoch = 1001, 1002
	sameSnapshot(t, loadSnapshot(t, s, id1), want1)
	sameSnapshot(t, loadSnapshot(t, s, id2), want2)
	if _, err := hub.LoadPage(loadSnapshot(t, s, id1), pageLimits); err != nil {
		t.Fatalf("hub.LoadPage after the rotation: %v", err)
	}

	// The next ID of every kind comes IdentityGap after the last one.
	bob := mustUser(t, s, "bob", false)
	page := mustPage(t, s, "after")
	replica, err := s.CreateDevice(ctx, bob, day0)
	if err != nil {
		t.Fatal(err)
	}
	got := [3]int64{bob, page, int64(replica)}
	for i, name := range []string{"user", "page", "replica"} {
		if want := last[i] + IdentityGap + 1; got[i] != want {
			t.Errorf("next %s %d, want %d", name, got[i], want)
		}
	}

	// A jump past the largest replica fails and changes nothing.
	exec(t, s, "select setval(pg_get_serial_sequence('devices', 'replica'), $1)", int64(math.MaxUint32-IdentityGap+1))
	before1, before2 = loadSnapshot(t, s, id1), loadSnapshot(t, s, id2)
	last = lastValues(t, s)
	next, _ = draws(t, 2001, 2002, 2003)
	if n, err := s.RotateEpochs(ctx, next); err == nil {
		t.Fatalf("rotated %d pages past the largest replica, want an error", n)
	}
	unchanged("a jump past the largest replica")
}

// TestRotateEpochsEmpty: without pages only the identities move, also the
// ones that have never issued an ID.
func TestRotateEpochsEmpty(t *testing.T) {
	s := migrated(t)
	next, _ := draws(t)
	n, err := s.RotateEpochs(context.Background(), next)
	if err != nil || n != 0 {
		t.Fatalf("RotateEpochs = %d, %v; want 0, nil", n, err)
	}
	if got := mustUser(t, s, "alice", false); got != IdentityGap+1 {
		t.Fatalf("first user %d, want %d", got, IdentityGap+1)
	}
}
