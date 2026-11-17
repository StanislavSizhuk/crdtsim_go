package server

import (
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Login rate limit of tech.md §22.7.
const (
	loginWindow      = 15 * time.Minute
	loginMaxFailures = 10
)

// limiter counts failed logins per key in a sliding window, in memory: a
// restart clears it, which is acceptable for one instance (§22.7). A key
// never holds more than loginMaxFailures times, since a blocked key is not
// counted, so the memory per key is bounded.
type limiter struct {
	mu    sync.Mutex
	fails map[string][]time.Time // ascending failure times within the window
}

func newLimiter() *limiter {
	return &limiter{fails: make(map[string][]time.Time)}
}

// expire drops the failures of key that left the window at now and deletes
// an empty key. The caller holds mu.
func (l *limiter) expire(now time.Time, key string) []time.Time {
	ts := l.fails[key]
	i := 0
	for i < len(ts) && now.Sub(ts[i]) >= loginWindow {
		i++
	}
	ts = ts[i:]
	if len(ts) == 0 {
		delete(l.fails, key)
		return nil
	}
	l.fails[key] = ts
	return ts
}

// blocked reports whether any key has loginMaxFailures failures within the
// window at now.
func (l *limiter) blocked(now time.Time, keys []string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, k := range keys {
		if len(l.expire(now, k)) >= loginMaxFailures {
			return true
		}
	}
	return false
}

// fail records a failed login at now under every key.
func (l *limiter) fail(now time.Time, keys []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, k := range keys {
		l.fails[k] = append(l.expire(now, k), now)
	}
}

// prune deletes the keys whose failures have all left the window; the hourly
// job calls it, so keys that are never tried again do not stay forever.
func (l *limiter) prune(now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for k := range l.fails {
		l.expire(now, k)
	}
}

// size is the number of keys, for tests.
func (l *limiter) size() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.fails)
}

// clientIP is the last X-Forwarded-For hop, the one Caddy appended, or the
// host of the remote address when the header is missing (§22.7). The server
// port is reachable only from Caddy, so the last hop cannot be forged.
func clientIP(r *http.Request) string {
	hops := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	for i := len(hops) - 1; i >= 0; i-- {
		if h := strings.TrimSpace(hops[i]); h != "" {
			return h
		}
	}
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}
