//go:build integration

package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"
	"time"
)

// T28 for the queries of T6.3 (tech.md §22.6, §22.12 v28): users, sessions,
// pages and grants on a real PostgreSQL.

func migrated(t *testing.T) *Store {
	t.Helper()
	s := openTest(t, newDatabase(t))
	mustMigrate(t, s)
	return s
}

func mustUser(t *testing.T, s *Store, login string, admin bool) int64 {
	t.Helper()
	id, err := s.CreateUser(context.Background(), login, "hash-"+login, admin)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustPage(t *testing.T, s *Store, title string) int64 {
	t.Helper()
	id, err := s.CreatePage(context.Background(), title, 1, []byte{7, 1})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func hashOf(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }

var day0 = time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)

func mustSession(t *testing.T, s *Store, b byte, user int64) {
	t.Helper()
	if err := s.CreateSession(context.Background(), hashOf(b), user, day0, day0.Add(24*time.Hour)); err != nil {
		t.Fatal(err)
	}
}

func hasSession(t *testing.T, s *Store, b byte) bool {
	t.Helper()
	return count(t, s, "select count(*) from sessions where token_hash = $1", hashOf(b)) == 1
}

func TestUsers(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	bob := mustUser(t, s, "bob", false)
	root := mustUser(t, s, "root", true)
	alice := mustUser(t, s, "alice", false)
	if _, err := s.CreateUser(ctx, "bob", "other", true); !errors.Is(err, ErrLoginTaken) {
		t.Fatalf("duplicate login: %v, want ErrLoginTaken", err)
	}
	u, err := s.UserByLogin(ctx, "root")
	if err != nil {
		t.Fatal(err)
	}
	if u.ID != root || u.Login != "root" || u.PasswordHash != "hash-root" || !u.Admin || u.Disabled || u.CreatedAt.IsZero() {
		t.Fatalf("root = %+v", u)
	}
	if _, err := s.UserByLogin(ctx, "nobody"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown login: %v, want ErrNotFound", err)
	}
	us, err := s.Users(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, u := range us {
		ids = append(ids, u.ID)
	}
	if want := []int64{alice, bob, root}; !slices.Equal(ids, want) {
		t.Fatalf("Users ids %v, want %v (ascending login)", ids, want)
	}
}

func TestUpdateUser(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	mustUser(t, s, "root", true)
	alice := mustUser(t, s, "alice", false)
	bob := mustUser(t, s, "bob", false)
	mustSession(t, s, 1, alice)
	mustSession(t, s, 2, alice)
	mustSession(t, s, 3, bob)

	// A flag change keeps the sessions.
	yes := true
	if err := s.UpdateUser(ctx, alice, UserPatch{Admin: &yes}, nil); err != nil {
		t.Fatal(err)
	}
	if !hasSession(t, s, 1) || !hasSession(t, s, 2) {
		t.Fatal("a flag change dropped sessions")
	}
	// A new password drops every session of the user but keep.
	h := "new-hash"
	if err := s.UpdateUser(ctx, alice, UserPatch{PasswordHash: &h}, hashOf(2)); err != nil {
		t.Fatal(err)
	}
	if hasSession(t, s, 1) || !hasSession(t, s, 2) || !hasSession(t, s, 3) {
		t.Fatal("a password change must drop session 1 only")
	}
	u, _ := s.UserByLogin(ctx, "alice")
	if u.PasswordHash != "new-hash" || !u.Admin || u.Disabled {
		t.Fatalf("alice = %+v; nil fields must stay unchanged", u)
	}
	// Disabling drops all of them.
	if err := s.UpdateUser(ctx, alice, UserPatch{Disabled: &yes}, nil); err != nil {
		t.Fatal(err)
	}
	if hasSession(t, s, 2) || !hasSession(t, s, 3) {
		t.Fatal("disabling must drop every session of the user only")
	}
	if u, _ := s.UserByLogin(ctx, "alice"); u.PasswordHash != "new-hash" || !u.Disabled {
		t.Fatalf("alice = %+v", u)
	}
	if err := s.UpdateUser(ctx, 9999, UserPatch{Admin: &yes}, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing user: %v, want ErrNotFound", err)
	}
	if err := s.DeleteUser(ctx, 9999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete missing user: %v, want ErrNotFound", err)
	}
}

// TestLastAdmin: removing, disabling or demoting the last enabled admin is
// ErrLastAdmin and changes nothing (§22.7).
func TestLastAdmin(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	yes, no := true, false
	root := mustUser(t, s, "root", true)
	ghost := mustUser(t, s, "ghost", true)
	if err := s.UpdateUser(ctx, ghost, UserPatch{Disabled: &yes}, nil); err != nil {
		t.Fatal(err)
	}
	mustSession(t, s, 1, root)
	h := "other"
	for name, err := range map[string]error{
		"demote":  s.UpdateUser(ctx, root, UserPatch{Admin: &no, PasswordHash: &h}, nil),
		"disable": s.UpdateUser(ctx, root, UserPatch{Disabled: &yes}, nil),
		"delete":  s.DeleteUser(ctx, root),
	} {
		if !errors.Is(err, ErrLastAdmin) {
			t.Errorf("%s the last enabled admin: %v, want ErrLastAdmin", name, err)
		}
	}
	if u, _ := s.UserByLogin(ctx, "root"); !u.Admin || u.Disabled || u.PasswordHash != "hash-root" || !hasSession(t, s, 1) {
		t.Fatalf("a refused change changed root: %+v", u)
	}
	// A change that keeps root an enabled admin is fine, and so are changes
	// of a disabled admin.
	if err := s.UpdateUser(ctx, root, UserPatch{Admin: &yes, Disabled: &no, PasswordHash: &h}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateUser(ctx, ghost, UserPatch{Admin: &no}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteUser(ctx, ghost); err != nil {
		t.Fatal(err)
	}
	// With a second enabled admin, the first can go.
	erin := mustUser(t, s, "erin", true)
	if err := s.UpdateUser(ctx, root, UserPatch{Admin: &no}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteUser(ctx, erin); !errors.Is(err, ErrLastAdmin) {
		t.Fatalf("delete erin: %v, want ErrLastAdmin", err)
	}
	// Promoting a user is never refused.
	if err := s.UpdateUser(ctx, root, UserPatch{Admin: &yes}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteUser(ctx, erin); err != nil {
		t.Fatal(err)
	}
}

// TestLastAdminConcurrent: concurrent removals of the enabled admins leave
// exactly one, with ErrLastAdmin and no other error (no deadlock) for the
// rest (§22.6 v28: the enabled admins are locked FOR UPDATE).
func TestLastAdminConcurrent(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	no, yes := false, true
	removals := []func(id int64) error{
		func(id int64) error { return s.UpdateUser(ctx, id, UserPatch{Admin: &no}, nil) },
		func(id int64) error { return s.UpdateUser(ctx, id, UserPatch{Disabled: &yes}, nil) },
		func(id int64) error { return s.DeleteUser(ctx, id) },
	}
	n := 0
	for round := range 20 {
		const admins = 4
		var ids []int64
		for range admins {
			n++
			ids = append(ids, mustUser(t, s, fmt.Sprintf("admin%d", n), true))
		}
		// The survivor of the previous round is one of the enabled admins
		// too; demote it first, so exactly the new ones are enabled.
		if round > 0 {
			exec(t, s, "update users set is_admin = false where is_admin and not (id = any($1))", ids)
		}
		errs := make([]error, admins)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i, id := range ids {
			wg.Go(func() {
				<-start
				errs[i] = removals[(round+i)%len(removals)](id)
			})
		}
		close(start)
		wg.Wait()
		refused := 0
		for i, err := range errs {
			switch {
			case err == nil:
			case errors.Is(err, ErrLastAdmin):
				refused++
			default:
				t.Fatalf("round %d, admin %d: %v", round, i, err)
			}
		}
		left := count(t, s, "select count(*) from users where is_admin and not disabled")
		if refused != 1 || left != 1 {
			t.Fatalf("round %d: %d refused, %d enabled admins left; want 1 and 1", round, refused, left)
		}
	}
}

func TestSessions(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	alice := mustUser(t, s, "alice", false)
	mustSession(t, s, 1, alice)
	mustSession(t, s, 2, alice)
	u, err := s.SessionUser(ctx, hashOf(1), day0)
	if err != nil || u.ID != alice || u.Login != "alice" || u.PasswordHash != "hash-alice" {
		t.Fatalf("SessionUser = %+v, %v", u, err)
	}
	if _, err := s.SessionUser(ctx, hashOf(1), day0.Add(24*time.Hour-time.Microsecond)); err != nil {
		t.Fatalf("before expiry: %v", err)
	}
	if _, err := s.SessionUser(ctx, hashOf(1), day0.Add(24*time.Hour)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("at expiry: %v, want ErrNotFound", err)
	}
	if _, err := s.SessionUser(ctx, hashOf(9), day0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown token: %v, want ErrNotFound", err)
	}
	if err := s.CreateSession(ctx, hashOf(1), alice, day0, day0.Add(time.Hour)); err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("duplicate token hash: %v, want a plain error", err)
	}
	if err := s.CreateSession(ctx, hashOf(3), 9999, day0, day0.Add(time.Hour)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("session of a missing user: %v, want ErrNotFound", err)
	}

	// A disabled user has no session even if a row survived.
	exec(t, s, "update users set disabled = true where id = $1", alice)
	if _, err := s.SessionUser(ctx, hashOf(2), day0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("disabled user: %v, want ErrNotFound", err)
	}
	exec(t, s, "update users set disabled = false where id = $1", alice)

	if err := s.DeleteSession(ctx, hashOf(2)); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteSession(ctx, hashOf(2)); err != nil {
		t.Fatalf("second logout: %v, want nil", err)
	}
	if hasSession(t, s, 2) || !hasSession(t, s, 1) {
		t.Fatal("DeleteSession deleted the wrong rows")
	}

	if err := s.CreateSession(ctx, hashOf(4), alice, day0, day0.Add(48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	n, err := s.DeleteExpiredSessions(ctx, day0.Add(24*time.Hour))
	if err != nil || n != 1 {
		t.Fatalf("DeleteExpiredSessions = %d, %v; want 1", n, err)
	}
	if hasSession(t, s, 1) || !hasSession(t, s, 4) {
		t.Fatal("DeleteExpiredSessions deleted the wrong rows")
	}
}

func TestPages(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	alice := mustUser(t, s, "alice", false)
	root := mustUser(t, s, "root", true)

	p1, err := s.CreatePage(ctx, "Shopping", math.MaxInt64, []byte{7, 1, 0})
	if err != nil {
		t.Fatal(err)
	}
	var epoch, seq, floor int64
	var state []byte
	if err := s.pool.QueryRow(ctx, "select epoch, seq, floor, state from pages where id = $1", p1).
		Scan(&epoch, &seq, &floor, &state); err != nil {
		t.Fatal(err)
	}
	if epoch != math.MaxInt64 || seq != 0 || floor != 1 || !bytes.Equal(state, []byte{7, 1, 0}) {
		t.Fatalf("page row: epoch %d seq %d floor %d state %v", epoch, seq, floor, state)
	}
	for _, e := range []uint64{0, math.MaxInt64 + 1} {
		if _, err := s.CreatePage(ctx, "x", e, nil); err == nil {
			t.Errorf("epoch %d accepted", e)
		}
	}
	p2 := mustPage(t, s, "Other")
	p3 := mustPage(t, s, "Third")

	if err := s.RenamePage(ctx, p2, "Renamed"); err != nil {
		t.Fatal(err)
	}
	if err := s.RenamePage(ctx, 9999, "x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rename missing: %v", err)
	}

	if err := s.SetGrant(ctx, p3, alice, "read"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetGrant(ctx, p1, alice, "edit"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetGrant(ctx, p1, alice, "read"); err != nil {
		t.Fatal(err)
	}
	// An admin's grant is ignored in Pages.
	if err := s.SetGrant(ctx, p2, root, "read"); err != nil {
		t.Fatal(err)
	}
	got, err := s.Pages(ctx, alice, false)
	if err != nil {
		t.Fatal(err)
	}
	if want := []PageInfo{{p1, "Shopping", "read"}, {p3, "Third", "read"}}; !slices.Equal(got, want) {
		t.Fatalf("alice's pages %v, want %v", got, want)
	}
	got, err = s.Pages(ctx, root, true)
	if err != nil {
		t.Fatal(err)
	}
	if want := []PageInfo{{p1, "Shopping", "edit"}, {p2, "Renamed", "edit"}, {p3, "Third", "edit"}}; !slices.Equal(got, want) {
		t.Fatalf("admin's pages %v, want %v", got, want)
	}

	for name, err := range map[string]error{
		"missing page": s.SetGrant(ctx, 9999, alice, "read"),
		"missing user": s.SetGrant(ctx, p1, 9999, "read"),
	} {
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("SetGrant, %s: %v, want ErrNotFound", name, err)
		}
	}
	if err := s.SetGrant(ctx, p1, alice, "write"); err == nil {
		t.Error("access write accepted")
	}

	bob := mustUser(t, s, "bob", false)
	if err := s.SetGrant(ctx, p1, bob, "edit"); err != nil {
		t.Fatal(err)
	}
	gs, err := s.Grants(ctx, p1)
	if err != nil {
		t.Fatal(err)
	}
	if want := []Grant{{alice, "alice", "read"}, {bob, "bob", "edit"}}; !slices.Equal(gs, want) {
		t.Fatalf("grants %v, want %v (ascending login)", gs, want)
	}
	if gs, err := s.Grants(ctx, mustPage(t, s, "Empty")); err != nil || len(gs) != 0 {
		t.Fatalf("grants of a page without any: %v, %v", gs, err)
	}
	if _, err := s.Grants(ctx, 9999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("grants of a missing page: %v", err)
	}

	if err := s.DeleteGrant(ctx, p1, bob); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteGrant(ctx, p1, bob); err != nil {
		t.Fatalf("removing a missing grant: %v, want nil", err)
	}
	for name, err := range map[string]error{
		"missing page": s.DeleteGrant(ctx, 9999, alice),
		"missing user": s.DeleteGrant(ctx, p1, 9999),
	} {
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("DeleteGrant, %s: %v, want ErrNotFound", name, err)
		}
	}
	if gs, _ := s.Grants(ctx, p1); len(gs) != 1 || gs[0].UserID != alice {
		t.Fatalf("grants after removal %v", gs)
	}

	if err := s.DeletePage(ctx, p1); err != nil {
		t.Fatal(err)
	}
	if err := s.DeletePage(ctx, p1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete missing page: %v", err)
	}
}

// TestCascades: deleting a page removes its log and grants; deleting a user
// removes their sessions, grants and devices (§22.6).
func TestCascades(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	mustUser(t, s, "root", true)
	alice := mustUser(t, s, "alice", false)
	bob := mustUser(t, s, "bob", false)
	p1, p2 := mustPage(t, s, "One"), mustPage(t, s, "Two")
	for _, g := range [][2]int64{{p1, alice}, {p2, alice}, {p1, bob}} {
		if err := s.SetGrant(ctx, g[0], g[1], "edit"); err != nil {
			t.Fatal(err)
		}
	}
	exec(t, s, "insert into page_log (page_id, seq, origin, at_ms, delta) values ($1, 1, 1, 0, '\\x07'::bytea), ($2, 1, 1, 0, '\\x07'::bytea)", p1, p2)
	exec(t, s, "insert into devices (user_id, created_at, last_seen_at) values ($1, now(), now()), ($2, now(), now())", alice, bob)
	mustSession(t, s, 1, alice)
	mustSession(t, s, 2, bob)

	if err := s.DeletePage(ctx, p1); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, "select count(*) from page_log where page_id = $1", p1); n != 0 {
		t.Errorf("deleted page left %d log rows", n)
	}
	if n := count(t, s, "select count(*) from grants where page_id = $1", p1); n != 0 {
		t.Errorf("deleted page left %d grants", n)
	}
	if n := count(t, s, "select count(*) from page_log"); n != 1 {
		t.Errorf("%d log rows left, want the other page's", n)
	}

	if err := s.DeleteUser(ctx, alice); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"sessions", "grants", "devices"} {
		if n := count(t, s, "select count(*) from "+table+" where user_id = $1", alice); n != 0 {
			t.Errorf("deleted user left %d rows in %s", n, table)
		}
	}
	if !hasSession(t, s, 2) || count(t, s, "select count(*) from devices where user_id = $1", bob) != 1 {
		t.Error("deleting a user touched another user's rows")
	}
}

// TestReplicaNotReissuedAfterDeleteUser: the devices of a user deleted
// through the store keep their replicas out of use (§22.6, §22.12 v28).
func TestReplicaNotReissuedAfterDeleteUser(t *testing.T) {
	s := migrated(t)
	ctx := context.Background()
	mustUser(t, s, "root", true)
	device := func(user int64) int64 {
		t.Helper()
		var r int64
		if err := s.pool.QueryRow(ctx, "insert into devices (user_id, created_at, last_seen_at) values ($1, now(), now()) returning replica", user).Scan(&r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	alice := mustUser(t, s, "alice", false)
	a1, a2 := device(alice), device(alice)
	if err := s.DeleteUser(ctx, alice); err != nil {
		t.Fatal(err)
	}
	// A new user with the same login gets new replicas.
	again := mustUser(t, s, "alice", false)
	if r := device(again); r <= a2 || r == a1 {
		t.Fatalf("replica %d after %d and %d were deleted; replicas are never reissued", r, a1, a2)
	}
}
