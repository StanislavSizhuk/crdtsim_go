package server

import (
	"net/http/httptest"
	"testing"
	"time"
)

func TestLimiterWindow(t *testing.T) {
	l := newLimiter()
	t0 := time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC)
	keys := []string{"ip:a", "login:x"}
	for i := range loginMaxFailures {
		if l.blocked(t0.Add(time.Duration(i)*time.Minute), keys) {
			t.Fatalf("blocked after %d failures", i)
		}
		l.fail(t0.Add(time.Duration(i)*time.Minute), keys)
	}
	last := t0.Add((loginMaxFailures - 1) * time.Minute)
	if !l.blocked(last, keys) || !l.blocked(last, []string{"login:x"}) || !l.blocked(last, []string{"other", "ip:a"}) {
		t.Fatal("a key with 10 failures is not blocked")
	}
	if l.blocked(last, []string{"other"}) {
		t.Fatal("an unrelated key is blocked")
	}
	// Each failure leaves the window 15 minutes after it.
	if !l.blocked(t0.Add(loginWindow-time.Nanosecond), keys) {
		t.Fatal("unblocked before the first failure left the window")
	}
	if l.blocked(t0.Add(loginWindow), keys) {
		t.Fatal("still blocked after the first failure left the window")
	}
	l.fail(t0.Add(loginWindow), keys)
	if !l.blocked(t0.Add(loginWindow), keys) {
		t.Fatal("a new failure inside the window does not block again")
	}
}

func TestLimiterPrune(t *testing.T) {
	l := newLimiter()
	t0 := time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC)
	l.fail(t0, []string{"a"})
	l.fail(t0.Add(10*time.Minute), []string{"b"})
	l.prune(t0.Add(loginWindow))
	if l.size() != 1 {
		t.Fatalf("%d keys after prune, want 1", l.size())
	}
	l.prune(t0.Add(10*time.Minute + loginWindow))
	if l.size() != 0 {
		t.Fatalf("%d keys after prune, want 0", l.size())
	}
}

// TestLimiterBounded: the HTTP layer counts only unblocked keys, so a key
// never holds more than loginMaxFailures times.
func TestLimiterBounded(t *testing.T) {
	f := newFixture(t)
	for range 3 * loginMaxFailures {
		f.login("alice", "wrong password")
	}
	f.srv.limiter.mu.Lock()
	defer f.srv.limiter.mu.Unlock()
	for k, ts := range f.srv.limiter.fails {
		if len(ts) > loginMaxFailures {
			t.Errorf("key %s holds %d failures", k, len(ts))
		}
	}
}

func TestClientIP(t *testing.T) {
	tests := []struct {
		remote string
		xff    []string
		want   string
	}{
		{"192.0.2.1:1234", nil, "192.0.2.1"},
		{"[2001:db8::1]:443", nil, "2001:db8::1"},
		{"192.0.2.1:1234", []string{"203.0.113.9"}, "203.0.113.9"},
		{"192.0.2.1:1234", []string{"10.0.0.1, 203.0.113.9"}, "203.0.113.9"},
		{"192.0.2.1:1234", []string{"10.0.0.1", "203.0.113.9"}, "203.0.113.9"},
		{"192.0.2.1:1234", []string{"203.0.113.9 , "}, "203.0.113.9"},
		{"192.0.2.1:1234", []string{" , "}, "192.0.2.1"},
		{"pipe", nil, "pipe"},
	}
	for _, tt := range tests {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = tt.remote
		for _, v := range tt.xff {
			r.Header.Add("X-Forwarded-For", v)
		}
		if got := clientIP(r); got != tt.want {
			t.Errorf("clientIP(%q, %q) = %q, want %q", tt.remote, tt.xff, got, tt.want)
		}
	}
}
