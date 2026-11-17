// Package storetest gives the integration tests outside server/store a real
// PostgreSQL (tech.md §22.12): a fresh database per test, and a way to cut
// its connections as a lost database would. Only tests import it; make
// test-integration sets TEST_DATABASE_URL (§22.11).
package storetest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// envURL names the variable with the URL of the throwaway server's
// maintenance database.
const envURL = "TEST_DATABASE_URL"

// adminConn connects to the maintenance database of TEST_DATABASE_URL.
func adminConn(t testing.TB) *pgx.Conn {
	t.Helper()
	u := os.Getenv(envURL)
	if u == "" {
		t.Fatalf("%s is not set; run make test-integration", envURL)
	}
	c, err := pgx.Connect(context.Background(), u)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// NewDatabase creates an empty database for one test, drops it when the
// test ends, and returns its URL, so tests share nothing (tech.md §14).
func NewDatabase(t testing.TB) string {
	t.Helper()
	ctx := context.Background()
	admin := adminConn(t)
	defer admin.Close(ctx)
	var suffix [6]byte
	_, _ = rand.Read(suffix[:])
	name := "test_" + hex.EncodeToString(suffix[:])
	if _, err := admin.Exec(ctx, "create database "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := adminConn(t)
		defer c.Close(ctx)
		// with (force) ends the connections the test left open.
		if _, err := c.Exec(ctx, "drop database "+pgx.Identifier{name}.Sanitize()+" with (force)"); err != nil {
			t.Error(err)
		}
	})
	u, err := url.Parse(os.Getenv(envURL))
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	return u.String()
}

// SetConnectable cuts (ok false) or restores (ok true) the connections to
// the database of dbURL. A cut refuses new connections and terminates the
// open ones, as a lost database does; it returns once they are gone.
func SetConnectable(t testing.TB, dbURL string, ok bool) {
	t.Helper()
	u, err := url.Parse(dbURL)
	if err != nil {
		t.Fatal(err)
	}
	name := strings.TrimPrefix(u.Path, "/")
	ctx := context.Background()
	admin := adminConn(t)
	defer admin.Close(ctx)
	allow := "false"
	if ok {
		allow = "true"
	}
	if _, err := admin.Exec(ctx, "alter database "+pgx.Identifier{name}.Sanitize()+" with allow_connections "+allow); err != nil {
		t.Fatal(err)
	}
	if ok {
		return
	}
	if _, err := admin.Exec(ctx,
		"select pg_terminate_backend(pid) from pg_stat_activity where datname = $1 and pid <> pg_backend_pid()", name); err != nil {
		t.Fatal(err)
	}
	// pg_terminate_backend only signals; wait until the backends exit.
	for deadline := time.Now().Add(10 * time.Second); ; {
		var n int
		if err := admin.QueryRow(ctx, "select count(*) from pg_stat_activity where datname = $1", name).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d connections to %s are still open", n, name)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
