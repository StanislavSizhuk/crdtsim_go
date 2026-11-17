package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// fakeDB answers Ping with err after release is closed (immediately if
// release is nil) and records the deadline of the last ping. The other
// methods come from memDB; the health tests never call them.
type fakeDB struct {
	*memDB
	err      error
	release  chan struct{}
	started  chan struct{}
	deadline time.Time
}

func (f *fakeDB) Ping(ctx context.Context) error {
	f.deadline, _ = ctx.Deadline()
	if f.started != nil {
		close(f.started)
	}
	if f.release != nil {
		<-f.release
	}
	return f.err
}

func quietLog() *slog.Logger { return slog.New(slog.DiscardHandler) }

func TestHealthz(t *testing.T) {
	tests := []struct {
		name     string
		method   string
		path     string
		db       error
		wantCode int
		wantBody string
	}{
		{"database answers", http.MethodGet, "/healthz", nil, http.StatusOK, "ok"},
		{"database down", http.MethodGet, "/healthz", errors.New("connection refused"), http.StatusServiceUnavailable, "unavailable"},
		{"head", http.MethodHead, "/healthz", nil, http.StatusOK, ""},
		{"post", http.MethodPost, "/healthz", nil, http.StatusMethodNotAllowed, ""},
		{"post to the static app", http.MethodPost, "/", nil, http.StatusMethodNotAllowed, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := New(Config{}, &fakeDB{err: tt.db}, quietLog())
			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, httptest.NewRequest(tt.method, tt.path, nil))
			if rec.Code != tt.wantCode {
				t.Fatalf("status = %d, want %d", rec.Code, tt.wantCode)
			}
			if tt.wantBody != "" && rec.Body.String() != tt.wantBody {
				t.Fatalf("body = %q, want %q", rec.Body.String(), tt.wantBody)
			}
			if tt.path == "/healthz" && tt.wantCode != http.StatusMethodNotAllowed && rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", rec.Header().Get("Cache-Control"))
			}
		})
	}
}

// TestHealthzBoundsThePing: a hung database must fail the check within
// pingTimeout, so the ping gets a deadline no later than that.
func TestHealthzBoundsThePing(t *testing.T) {
	db := &fakeDB{}
	s := New(Config{}, db, quietLog())
	before := time.Now()
	s.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if db.deadline.IsZero() || db.deadline.After(before.Add(pingTimeout+time.Second)) {
		t.Fatalf("ping deadline %v, want at most %v after the request", db.deadline, pingTimeout)
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func get(url string) (int, string, error) {
	resp, err := http.Get(url)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), err
}

func TestRunServesUntilCancelled(t *testing.T) {
	ln := listen(t)
	addr := ln.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- New(Config{}, &fakeDB{}, quietLog()).Run(ctx, ln) }()

	code, body, err := get("http://" + addr + "/healthz")
	if err != nil || code != http.StatusOK || body != "ok" {
		t.Fatalf("GET /healthz = %d %q %v, want 200 ok", code, body, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil after a shutdown", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the context was cancelled")
	}
	if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		c.Close()
		t.Fatal("the listener still accepts after Run returned")
	}
}

// TestRunFinishesRunningRequests: a request in flight at SIGTERM still gets
// its answer (tech.md §22.5, graceful close).
func TestRunFinishesRunningRequests(t *testing.T) {
	ln := listen(t)
	addr := ln.Addr().String()
	db := &fakeDB{release: make(chan struct{}), started: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- New(Config{}, db, quietLog()).Run(ctx, ln) }()

	type result struct {
		code int
		err  error
	}
	got := make(chan result, 1)
	go func() {
		code, _, err := get("http://" + addr + "/healthz")
		got <- result{code, err}
	}()
	<-db.started
	cancel()
	select {
	case err := <-done:
		t.Fatalf("Run returned %v while a request was running", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(db.release)
	if r := <-got; r.err != nil || r.code != http.StatusOK {
		t.Fatalf("running request = %d %v, want 200", r.code, r.err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
}

func TestRunReportsAServeError(t *testing.T) {
	ln := listen(t)
	ln.Close()
	err := New(Config{}, &fakeDB{}, quietLog()).Run(context.Background(), ln)
	if err == nil {
		t.Fatal("Run on a closed listener returned nil")
	}
}
