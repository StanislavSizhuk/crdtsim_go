package server

import (
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	loginWindow      = 15 * time.Minute
	loginMaxFailures = 10
)

type limiter struct {
	mu    sync.Mutex
	fails map[string][]time.Time
}

func newLimiter() *limiter {
	return &limiter{fails: make(map[string][]time.Time)}
}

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

func (l *limiter) fail(now time.Time, keys []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, k := range keys {
		l.fails[k] = append(l.expire(now, k), now)
	}
}

func (l *limiter) prune(now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for k := range l.fails {
		l.expire(now, k)
	}
}

func (l *limiter) size() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.fails)
}

// clientIP takes the last X-Forwarded-For hop, the one Caddy appended; the
// server port is reachable only from Caddy, so it cannot be forged.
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
