//go:build integration

package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
)

// T28 for the queries of T6.4 (tech.md §22.6, §22.12 v29): devices, page
// access, loading a page and the commit transaction on a real PostgreSQL.

func TestCreateDevice(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	alice := mustUser(t, s, "alice", false)
	bob := mustUser(t, s, "bob", false)

	var got []clock.ReplicaID
	for i := range MaxDevices {
		r, err := s.CreateDevice(ctx, alice, day0.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatalf("device %d: %v", i+1, err)
		}
		got = append(got, r)
	}
	if !slices.IsSorted(got) || got[0] < 1 || len(slices.Compact(slices.Clone(got))) != MaxDevices {
		t.Fatalf("replicas %v, want %d distinct ascending IDs from 1", got, MaxDevices)
	}
	if _, err := s.CreateDevice(ctx, alice, day0); !errors.Is(err, ErrDeviceLimit) {
		t.Fatalf("device %d: %v, want ErrDeviceLimit", MaxDevices+1, err)
	}
	// The limit is per user.
	r, err := s.CreateDevice(ctx, bob, day0)
	if err != nil {
		t.Fatal(err)
	}
	if r <= got[len(got)-1] {
		t.Errorf("replica %d of bob reuses or precedes %d", r, got[len(got)-1])
	}
	if _, err := s.CreateDevice(ctx, 999, day0); !errors.Is(err, ErrNotFound) {
		t.Errorf("device of a missing user: %v, want ErrNotFound", err)
	}
	n := count(t, s, "select count(*) from devices where user_id = $1 and created_at = last_seen_at", alice)
	if n != MaxDevices {
		t.Errorf("%d devices with created_at = last_seen_at, want %d", n, MaxDevices)
	}
}

// TestCreateDeviceConcurrent: concurrent calls never pass MaxDevices.
func TestCreateDeviceConcurrent(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	alice := mustUser(t, s, "alice", false)
	for range MaxDevices - 2 {
		if _, err := s.CreateDevice(ctx, alice, day0); err != nil {
			t.Fatal(err)
		}
	}
	const callers = 8
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Go(func() { _, errs[i] = s.CreateDevice(ctx, alice, day0) })
	}
	wg.Wait()
	ok, limit := 0, 0
	for _, err := range errs {
		switch {
		case err == nil:
			ok++
		case errors.Is(err, ErrDeviceLimit):
			limit++
		default:
			t.Fatal(err)
		}
	}
	if ok != 2 || limit != callers-2 {
		t.Errorf("%d created and %d refused, want 2 and %d", ok, limit, callers-2)
	}
	if n := count(t, s, "select count(*) from devices where user_id = $1", alice); n != MaxDevices {
		t.Errorf("%d devices, want %d", n, MaxDevices)
	}
}

func TestTouchDevice(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	alice := mustUser(t, s, "alice", false)
	bob := mustUser(t, s, "bob", false)
	r, err := s.CreateDevice(ctx, alice, day0)
	if err != nil {
		t.Fatal(err)
	}
	later := day0.Add(time.Hour)
	if err := s.TouchDevice(ctx, r, alice, later); err != nil {
		t.Fatal(err)
	}
	var seen, created time.Time
	if err := s.pool.QueryRow(ctx, "select last_seen_at, created_at from devices where replica = $1", int64(r)).Scan(&seen, &created); err != nil {
		t.Fatal(err)
	}
	if !seen.Equal(later) || !created.Equal(day0) {
		t.Errorf("last_seen_at %v, created_at %v; want %v and %v", seen, created, later, day0)
	}
	// The device check of a Hello: another user's device and an unknown
	// replica are not found and change nothing.
	if err := s.TouchDevice(ctx, r, bob, day0.Add(2*time.Hour)); !errors.Is(err, ErrNotFound) {
		t.Errorf("device of another user: %v, want ErrNotFound", err)
	}
	if err := s.TouchDevice(ctx, r+1000, alice, day0); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown device: %v, want ErrNotFound", err)
	}
	if n := count(t, s, "select count(*) from devices where last_seen_at = $1", later); n != 1 {
		t.Errorf("a refused touch changed last_seen_at")
	}
}

func TestPageAccess(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	root := mustUser(t, s, "root", true)
	alice := mustUser(t, s, "alice", false)
	bob := mustUser(t, s, "bob", false)
	carol := mustUser(t, s, "carol", false)
	page := mustPage(t, s, "Shopping")
	for user, access := range map[int64]string{alice: "read", bob: "edit", root: "read"} {
		if err := s.SetGrant(ctx, page, user, access); err != nil {
			t.Fatal(err)
		}
	}
	tests := []struct {
		page, user int64
		admin      bool
		want       string
		err        error
	}{
		{page, alice, false, "read", nil},
		{page, bob, false, "edit", nil},
		{page, carol, false, "", ErrNotFound},
		{page, root, true, "edit", nil}, // the read grant of an admin is ignored
		{page + 1, root, true, "", ErrNotFound},
		{page + 1, bob, false, "", ErrNotFound},
	}
	for _, tt := range tests {
		got, err := s.PageAccess(ctx, tt.page, tt.user, tt.admin)
		if got != tt.want || !errors.Is(err, tt.err) {
			t.Errorf("PageAccess(%d, %d, %v) = %q, %v; want %q, %v", tt.page, tt.user, tt.admin, got, err, tt.want, tt.err)
		}
	}
}

// pageLimits keep at most about two small deltas in the log, so a few
// commits truncate it.
var pageLimits = hub.Limits{MaxPageBytes: 1 << 20, LogKeepBytes: 200, LogKeepMs: 30 * 86_400_000}

// newHubPage stores a new page with the bottom state, as POST /api/pages
// does, and returns its id with the hub page that mirrors it.
func newHubPage(t *testing.T, s *Store, epoch uint64) (int64, *hub.Page) {
	t.Helper()
	p := hub.NewPage(epoch, pageLimits)
	id, err := s.CreatePage(context.Background(), "Shopping", epoch, p.Snapshot().State)
	if err != nil {
		t.Fatal(err)
	}
	return id, p
}

// nextCommit adds a record on client c and pushes it to p.
func nextCommit(t *testing.T, p *hub.Page, c *hub.Client, at int64, name string) *hub.Commit {
	t.Helper()
	push, err := c.AddRecord(0, []byte(name))
	if err != nil {
		t.Fatal(err)
	}
	_, commit, err := p.Push(at, 7, push)
	if err != nil || commit == nil {
		t.Fatalf("push %s: commit %v, %v", name, commit, err)
	}
	return commit
}

// sameSnapshot compares two snapshots, an empty log equal to a nil one.
func sameSnapshot(t *testing.T, got, want hub.Snapshot) {
	t.Helper()
	g, w := got, want
	g.Log, w.Log = nil, nil
	if fmt.Sprint(g) != fmt.Sprint(w) || len(got.Log) != len(want.Log) {
		t.Fatalf("snapshot %+v, want %+v", got, want)
	}
	for i := range got.Log {
		if fmt.Sprint(got.Log[i]) != fmt.Sprint(want.Log[i]) {
			t.Fatalf("log entry %d: %+v, want %+v", i, got.Log[i], want.Log[i])
		}
	}
}

func TestLoadPage(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	id, p := newHubPage(t, s, 42)
	got, err := s.LoadPage(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	sameSnapshot(t, got, p.Snapshot())
	if _, err := hub.LoadPage(got, pageLimits); err != nil {
		t.Errorf("hub.LoadPage of a new page: %v", err)
	}
	if _, err := s.LoadPage(ctx, id+1); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing page: %v, want ErrNotFound", err)
	}
}

// TestCommitPage: every commit is stored as the hub page holds it, and the
// log rows below the floor are deleted.
func TestCommitPage(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	id, p := newHubPage(t, s, 42)
	c := hub.NewClient(7)
	for i := range 6 {
		commit := nextCommit(t, p, c, int64(1000+i), fmt.Sprintf("record %d", i))
		if err := s.CommitPage(ctx, id, commit); err != nil {
			t.Fatalf("commit %d: %v", i+1, err)
		}
		got, err := s.LoadPage(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		sameSnapshot(t, got, p.Snapshot())
	}
	snap := p.Snapshot()
	if snap.Floor <= 1 {
		t.Fatalf("floor %d: the limits did not truncate the log", snap.Floor)
	}
	if n := count(t, s, "select count(*) from page_log where page_id = $1 and seq < $2", id, int64(snap.Floor)); n != 0 {
		t.Errorf("%d log rows below the floor %d", n, snap.Floor)
	}
	got, err := s.LoadPage(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := hub.LoadPage(got, pageLimits)
	if err != nil {
		t.Fatalf("hub.LoadPage of the stored page: %v", err)
	}
	if string(loaded.ValueBytes()) != string(c.ValueBytes()) {
		t.Error("the stored page lost a record")
	}
}

// TestCommitPageGuards: a commit on another epoch or position, or of a
// missing page, changes nothing.
func TestCommitPageGuards(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	id, p := newHubPage(t, s, 42)
	c := hub.NewClient(7)
	first := nextCommit(t, p, c, 1000, "milk")
	if err := s.CommitPage(ctx, id, first); err != nil {
		t.Fatal(err)
	}
	before, err := s.LoadPage(ctx, id)
	if err != nil {
		t.Fatal(err)
	}

	second := nextCommit(t, p, c, 1001, "bread")
	otherEpoch := *second
	otherEpoch.Update.Epoch = 43
	ahead := *second
	ahead.Entry.Seq++
	ahead.Update.Seq++
	for name, commit := range map[string]*hub.Commit{
		"replayed":    first,
		"other epoch": &otherEpoch,
		"ahead":       &ahead,
	} {
		if err := s.CommitPage(ctx, id, commit); err == nil {
			t.Errorf("%s commit stored", name)
		}
		after, err := s.LoadPage(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		sameSnapshot(t, after, before)
	}
	if err := s.CommitPage(ctx, id+1, second); !errors.Is(err, ErrNotFound) {
		t.Errorf("commit of a missing page: %v, want ErrNotFound", err)
	}
	if err := s.CommitPage(ctx, id, second); err != nil {
		t.Errorf("the right commit after the refused ones: %v", err)
	}
}

// TestCommitPageInjectedFailure: a failure in the last statement of the
// transaction leaves no partial rows (T28).
func TestCommitPageInjectedFailure(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	id, p := newHubPage(t, s, 42)
	c := hub.NewClient(7)
	if err := s.CommitPage(ctx, id, nextCommit(t, p, c, 1000, "milk")); err != nil {
		t.Fatal(err)
	}
	before, err := s.LoadPage(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	exec(t, s, `create function fail_commit() returns trigger language plpgsql as
		$$ begin raise exception 'injected failure'; end $$`)
	exec(t, s, `create trigger fail_commit before delete on page_log
		for each statement execute function fail_commit()`)

	if err := s.CommitPage(ctx, id, nextCommit(t, p, c, 1001, "bread")); err == nil {
		t.Fatal("the commit succeeded despite the failure")
	}
	after, err := s.LoadPage(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	sameSnapshot(t, after, before)
	if n := count(t, s, "select count(*) from page_log where page_id = $1", id); n != len(before.Log) {
		t.Errorf("%d log rows after the failed commit, want %d", n, len(before.Log))
	}
}
