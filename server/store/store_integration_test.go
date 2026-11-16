//go:build integration

package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
)

// T28 (tech.md §22.12) against a real PostgreSQL: make test-integration
// starts a throwaway one and sets TEST_DATABASE_URL (§22.11).

func TestMain(m *testing.M) {
	if os.Getenv("TEST_DATABASE_URL") == "" {
		fmt.Fprintln(os.Stderr, "TEST_DATABASE_URL is not set; run make test-integration")
		os.Exit(2)
	}
	os.Exit(m.Run())
}

// newDatabase creates an empty database for one test and drops it at the
// end, so tests share nothing (tech.md §14). It returns its URL.
func newDatabase(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	var suffix [6]byte
	_, _ = rand.Read(suffix[:])
	name := "t28_" + hex.EncodeToString(suffix[:])
	if _, err := admin.Exec(ctx, "create database "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		c, err := pgx.Connect(ctx, os.Getenv("TEST_DATABASE_URL"))
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close(ctx)
		if _, err := c.Exec(ctx, "drop database "+name+" with (force)"); err != nil {
			t.Error(err)
		}
	})
	u, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	return u.String()
}

func openTest(t *testing.T, connString string) *Store {
	t.Helper()
	s, err := open(context.Background(), connString)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func allVersions(t *testing.T) []int {
	t.Helper()
	ms, err := embeddedMigrations()
	if err != nil {
		t.Fatal(err)
	}
	var vs []int
	for _, m := range ms {
		vs = append(vs, m.version)
	}
	return vs
}

// column is one row of information_schema.columns.
type column struct {
	Table, Name, Type, Nullable, Default, Identity string
}

// wantColumns is the schema of tech.md §22.6, column by column. Identity is
// the generation kind of an identity column, empty otherwise.
var wantColumns = []column{
	{"devices", "replica", "bigint", "NO", "", "ALWAYS"},
	{"devices", "user_id", "bigint", "NO", "", ""},
	{"devices", "created_at", "timestamp with time zone", "NO", "", ""},
	{"devices", "last_seen_at", "timestamp with time zone", "NO", "", ""},
	{"grants", "page_id", "bigint", "NO", "", ""},
	{"grants", "user_id", "bigint", "NO", "", ""},
	{"grants", "access", "text", "NO", "", ""},
	{"page_log", "page_id", "bigint", "NO", "", ""},
	{"page_log", "seq", "bigint", "NO", "", ""},
	{"page_log", "origin", "bigint", "NO", "", ""},
	{"page_log", "at_ms", "bigint", "NO", "", ""},
	{"page_log", "delta", "bytea", "NO", "", ""},
	{"pages", "id", "bigint", "NO", "", "ALWAYS"},
	{"pages", "title", "text", "NO", "", ""},
	{"pages", "epoch", "bigint", "NO", "", ""},
	{"pages", "seq", "bigint", "NO", "0", ""},
	{"pages", "floor", "bigint", "NO", "1", ""},
	{"pages", "state", "bytea", "NO", "", ""},
	{"pages", "created_at", "timestamp with time zone", "NO", "now()", ""},
	{"schema_migrations", "version", "integer", "NO", "", ""},
	{"schema_migrations", "applied_at", "timestamp with time zone", "NO", "", ""},
	{"sessions", "token_hash", "bytea", "NO", "", ""},
	{"sessions", "user_id", "bigint", "NO", "", ""},
	{"sessions", "created_at", "timestamp with time zone", "NO", "", ""},
	{"sessions", "expires_at", "timestamp with time zone", "NO", "", ""},
	{"users", "id", "bigint", "NO", "", "ALWAYS"},
	{"users", "login", "text", "NO", "", ""},
	{"users", "password_hash", "text", "NO", "", ""},
	{"users", "is_admin", "boolean", "NO", "false", ""},
	{"users", "disabled", "boolean", "NO", "false", ""},
	{"users", "created_at", "timestamp with time zone", "NO", "now()", ""},
}

// wantKeys lists the primary keys and unique constraints of §22.6 as
// "table kind columns".
var wantKeys = []string{
	"devices PRIMARY KEY replica",
	"grants PRIMARY KEY page_id,user_id",
	"page_log PRIMARY KEY page_id,seq",
	"pages PRIMARY KEY id",
	"schema_migrations PRIMARY KEY version",
	"sessions PRIMARY KEY token_hash",
	"users PRIMARY KEY id",
	"users UNIQUE login",
}

func columns(t *testing.T, s *Store) []column {
	t.Helper()
	rows, err := s.pool.Query(context.Background(), `
		select table_name, column_name, data_type, is_nullable,
		       coalesce(column_default, ''), coalesce(identity_generation, '')
		from information_schema.columns
		where table_schema = 'public'
		order by table_name, ordinal_position`)
	if err != nil {
		t.Fatal(err)
	}
	cs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[column])
	if err != nil {
		t.Fatal(err)
	}
	return cs
}

func keys(t *testing.T, s *Store) []string {
	t.Helper()
	rows, err := s.pool.Query(context.Background(), `
		select tc.table_name || ' ' || tc.constraint_type || ' ' ||
		       string_agg(k.column_name, ',' order by k.ordinal_position)
		from information_schema.table_constraints tc
		join information_schema.key_column_usage k
		  on k.constraint_schema = tc.constraint_schema and k.constraint_name = tc.constraint_name
		where tc.table_schema = 'public' and tc.constraint_type in ('PRIMARY KEY', 'UNIQUE')
		group by tc.table_name, tc.constraint_type, tc.constraint_name
		order by 1`)
	if err != nil {
		t.Fatal(err)
	}
	ks, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return ks
}

// appliedRows returns schema_migrations as "version applied_at" lines.
func appliedRows(t *testing.T, s *Store) []string {
	t.Helper()
	rows, err := s.pool.Query(context.Background(), "select version || ' ' || applied_at::text from schema_migrations order by version")
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func mustMigrate(t *testing.T, s *Store) []int {
	t.Helper()
	applied, err := s.Migrate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return applied
}

func exec(t *testing.T, s *Store, sql string, args ...any) {
	t.Helper()
	if _, err := s.pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func count(t *testing.T, s *Store, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := s.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return n
}

func TestMigrateFromEmptyDatabase(t *testing.T) {
	s := openTest(t, newDatabase(t))
	if got := columns(t, s); len(got) != 0 {
		t.Fatalf("fresh database has columns %v", got)
	}
	if got, want := mustMigrate(t, s), allVersions(t); !slices.Equal(got, want) {
		t.Fatalf("applied %v, want %v", got, want)
	}
	if got := columns(t, s); !reflect.DeepEqual(got, wantColumns) {
		t.Errorf("columns differ from tech.md §22.6:\n got %v\nwant %v", got, wantColumns)
	}
	if got := keys(t, s); !slices.Equal(got, wantKeys) {
		t.Errorf("keys differ from tech.md §22.6:\n got %v\nwant %v", got, wantKeys)
	}
	if got := appliedRows(t, s); len(got) != len(allVersions(t)) {
		t.Errorf("schema_migrations has %v, want one row per version", got)
	}
}

func TestMigrateTwiceChangesNothing(t *testing.T) {
	s := openTest(t, newDatabase(t))
	mustMigrate(t, s)
	cols, ks, rows := columns(t, s), keys(t, s), appliedRows(t, s)
	if got := mustMigrate(t, s); len(got) != 0 {
		t.Fatalf("second run applied %v, want nothing", got)
	}
	if got := columns(t, s); !reflect.DeepEqual(got, cols) {
		t.Errorf("columns changed:\n got %v\nwant %v", got, cols)
	}
	if got := keys(t, s); !slices.Equal(got, ks) {
		t.Errorf("keys changed:\n got %v\nwant %v", got, ks)
	}
	if got := appliedRows(t, s); !slices.Equal(got, rows) {
		t.Errorf("schema_migrations changed:\n got %v\nwant %v", got, rows)
	}
}

// TestMigrateConcurrent starts several runs at once, as serve and migrate
// may be: the advisory lock lets exactly one apply each version (§22.5).
func TestMigrateConcurrent(t *testing.T) {
	conn := newDatabase(t)
	const runs = 4
	stores := make([]*Store, runs)
	for i := range stores {
		stores[i] = openTest(t, conn)
	}
	results := make([][]int, runs)
	errs := make([]error, runs)
	var wg sync.WaitGroup
	for i := range stores {
		wg.Go(func() { results[i], errs[i] = stores[i].Migrate(context.Background()) })
	}
	wg.Wait()
	var all []int
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("run %d: %v", i, errs[i])
		}
		all = append(all, results[i]...)
	}
	slices.Sort(all)
	if want := allVersions(t); !slices.Equal(all, want) {
		t.Fatalf("versions applied over all runs = %v, want each of %v once", all, want)
	}
	if got := appliedRows(t, stores[0]); len(got) != len(allVersions(t)) {
		t.Fatalf("schema_migrations = %v, want one row per version", got)
	}
}

// TestMigrateRejectsUnknownVersion: a database migrated by a newer binary
// must not be served by an older one, and the failed run changes nothing.
func TestMigrateRejectsUnknownVersion(t *testing.T) {
	s := openTest(t, newDatabase(t))
	mustMigrate(t, s)
	unknown := len(allVersions(t)) + 1
	exec(t, s, "insert into schema_migrations (version, applied_at) values ($1, now())", unknown)
	rows := appliedRows(t, s)
	_, err := s.Migrate(context.Background())
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("version %d", unknown)) {
		t.Fatalf("err = %v, want an unknown version %d error", err, unknown)
	}
	if got := appliedRows(t, s); !slices.Equal(got, rows) {
		t.Errorf("schema_migrations changed by a failed run:\n got %v\nwant %v", got, rows)
	}
}

// TestFailedMigrationLeavesNothing runs a broken second migration: the whole
// run rolls back, including the first one (§22.5, one transaction).
func TestFailedMigrationLeavesNothing(t *testing.T) {
	s := openTest(t, newDatabase(t))
	ms := []migration{
		{version: 1, name: "0001_a.sql", sql: "create table a (x int);"},
		{version: 2, name: "0002_b.sql", sql: "create table b (x int); select no_such_function();"},
	}
	if _, err := migrate(context.Background(), s.pool, ms); err == nil || !strings.Contains(err.Error(), "0002_b.sql") {
		t.Fatalf("err = %v, want a failure of 0002_b.sql", err)
	}
	if got := columns(t, s); len(got) != 0 {
		t.Fatalf("a failed run left columns %v", got)
	}
}

// TestReplicaNeverReused: a ReplicaID is issued once, also after its device
// and its user are deleted, starts at 1 (0 is the relay) and stops at
// MaxUint32 instead of wrapping (§22.6, §5.1).
func TestReplicaNeverReused(t *testing.T) {
	s := openTest(t, newDatabase(t))
	mustMigrate(t, s)
	ctx := context.Background()
	newUser := func(login string) int64 {
		var id int64
		err := s.pool.QueryRow(ctx, "insert into users (login, password_hash) values ($1, 'x') returning id", login).Scan(&id)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	newDevice := func(user int64) (int64, error) {
		var r int64
		err := s.pool.QueryRow(ctx, "insert into devices (user_id, created_at, last_seen_at) values ($1, now(), now()) returning replica", user).Scan(&r)
		return r, err
	}
	mustDevice := func(user int64) int64 {
		t.Helper()
		r, err := newDevice(user)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	alice := newUser("alice")
	var got []int64
	for range 3 {
		got = append(got, mustDevice(alice))
	}
	exec(t, s, "delete from devices where replica = $1", got[2])
	got = append(got, mustDevice(alice))
	exec(t, s, "delete from users where id = $1", alice)
	if n := count(t, s, "select count(*) from devices"); n != 0 {
		t.Fatalf("deleting a user left %d devices", n)
	}
	got = append(got, mustDevice(newUser("bob")))
	if want := []int64{1, 2, 3, 4, 5}; !slices.Equal(got, want) {
		t.Fatalf("replicas = %v, want %v", got, want)
	}

	if _, err := s.pool.Exec(ctx, "insert into devices (replica, user_id, created_at, last_seen_at) values (1, $1, now(), now())", newUser("carol")); err == nil {
		t.Fatal("an explicit replica was accepted; identity must be generated always")
	}

	exec(t, s, "select setval(pg_get_serial_sequence('devices', 'replica'), 4294967294)")
	dave := newUser("dave")
	if r := mustDevice(dave); r != 4294967295 {
		t.Fatalf("replica = %d, want MaxUint32", r)
	}
	if r, err := newDevice(dave); err == nil {
		t.Fatalf("replica %d issued after MaxUint32; the identity must not cycle", r)
	}
}

// TestSchemaRules checks the remaining §22.6 rules: defaults, the access
// check, unique logins and the cascades of a deleted page or user.
func TestSchemaRules(t *testing.T) {
	s := openTest(t, newDatabase(t))
	mustMigrate(t, s)
	ctx := context.Background()

	var user, page int64
	if err := s.pool.QueryRow(ctx, "insert into users (login, password_hash) values ('alice', 'x') returning id").Scan(&user); err != nil {
		t.Fatal(err)
	}
	if err := s.pool.QueryRow(ctx, "insert into pages (title, epoch, state) values ('p', 7, '\\x0701'::bytea) returning id").Scan(&page); err != nil {
		t.Fatal(err)
	}
	var admin, disabled bool
	var seq, floor int64
	if err := s.pool.QueryRow(ctx, "select is_admin, disabled from users where id = $1", user).Scan(&admin, &disabled); err != nil {
		t.Fatal(err)
	}
	if err := s.pool.QueryRow(ctx, "select seq, floor from pages where id = $1", page).Scan(&seq, &floor); err != nil {
		t.Fatal(err)
	}
	if admin || disabled || seq != 0 || floor != 1 {
		t.Errorf("defaults: is_admin=%v disabled=%v seq=%d floor=%d, want false false 0 1", admin, disabled, seq, floor)
	}

	if _, err := s.pool.Exec(ctx, "insert into users (login, password_hash) values ('alice', 'y')"); err == nil {
		t.Error("a second user with the same login was accepted")
	}
	if _, err := s.pool.Exec(ctx, "insert into grants (page_id, user_id, access) values ($1, $2, 'write')", page, user); err == nil {
		t.Error("grant access 'write' was accepted; only read and edit are allowed")
	}
	exec(t, s, "insert into grants (page_id, user_id, access) values ($1, $2, 'edit')", page, user)
	exec(t, s, "insert into page_log (page_id, seq, origin, at_ms, delta) values ($1, 1, 5, 0, '\\x0701'::bytea)", page)
	exec(t, s, "insert into sessions (token_hash, user_id, created_at, expires_at) values ('\\x01'::bytea, $1, now(), now())", user)

	exec(t, s, "delete from pages where id = $1", page)
	if n := count(t, s, "select count(*) from grants") + count(t, s, "select count(*) from page_log"); n != 0 {
		t.Errorf("deleting a page left %d grant and log rows", n)
	}
	exec(t, s, "delete from users where id = $1", user)
	if n := count(t, s, "select count(*) from sessions"); n != 0 {
		t.Errorf("deleting a user left %d sessions", n)
	}
}

// TestOpenErrorsHideThePassword: a failed login must not put the secret into
// an error that reaches the logs (§14).
func TestOpenErrorsHideThePassword(t *testing.T) {
	u, err := url.Parse(newDatabase(t))
	if err != nil {
		t.Fatal(err)
	}
	const secret = "wrong-secret-4f1c"
	u.User = url.UserPassword(u.User.Username(), secret)
	s, err := open(context.Background(), u.String())
	if err == nil {
		s.Close()
		t.Fatal("open with a wrong password succeeded")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error reveals the password: %v", err)
	}
}

func TestPing(t *testing.T) {
	s := openTest(t, newDatabase(t))
	if err := s.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Ping(ctx); err == nil {
		t.Fatal("ping with a cancelled context succeeded")
	}
}
