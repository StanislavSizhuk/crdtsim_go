package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// ShutdownTimeout bounds the graceful shutdown after SIGTERM (tech.md §22.5):
// requests still running after it are cut off.
const ShutdownTimeout = 10 * time.Second

// pingTimeout bounds the database ping of /healthz, so a hung database fails
// the Docker healthcheck instead of hanging it.
const pingTimeout = 2 * time.Second

// Config holds the serve settings of tech.md §22.4 other than the database
// ones, which belong to store.Config.
type Config struct {
	// ListenAddr is the TCP address of the HTTP server, reachable only from
	// Caddy on the frontend network.
	ListenAddr string
	// PublicOrigin is https://<DOMAIN>, compared with the Origin header
	// (§22.7).
	PublicOrigin string
	// SessionDays is the absolute session lifetime.
	SessionDays int
	// MaxPageBytes is the largest page state (§22.9).
	MaxPageBytes int
	// LogKeepBytes and LogKeepDays bound the delta log of a page (§22.9).
	LogKeepBytes int
	LogKeepDays  int
}

// DB is the part of the store the server uses; *store.Store implements it.
// An interface keeps the HTTP layer testable without PostgreSQL.
type DB interface {
	Ping(ctx context.Context) error
}

// Server routes the HTTP requests of the shared lists server.
type Server struct {
	cfg Config
	db  DB
	log *slog.Logger
	mux *http.ServeMux
}

// New returns a server for c that keeps its data in db and logs to log.
func New(c Config, db DB, log *slog.Logger) *Server {
	s := &Server{cfg: c, db: db, log: log, mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /healthz", s.healthz)
	return s
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// healthz answers 200 "ok" if the database answers a ping, else 503
// (tech.md §22.8). Docker and Caddy-side checks call it, so it never caches.
func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), pingTimeout)
	defer cancel()
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if err := s.db.Ping(ctx); err != nil {
		s.log.Warn("health check failed", "err", err)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "unavailable")
		return
	}
	_, _ = io.WriteString(w, "ok")
}

// Run serves HTTP on ln until ctx is done, then shuts down gracefully: it
// stops accepting, lets running requests finish for up to ShutdownTimeout and
// closes the rest. It returns nil after a shutdown and the error of a server
// that stopped by itself.
func (s *Server) Run(ctx context.Context, ln net.Listener) error {
	hs := &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(s.log.Handler(), slog.LevelWarn),
	}
	served := make(chan error, 1)
	go func() { served <- hs.Serve(ln) }()
	select {
	case err := <-served:
		return fmt.Errorf("server: %w", err)
	case <-ctx.Done():
	}

	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ShutdownTimeout)
	defer cancel()
	if err := hs.Shutdown(sctx); err != nil {
		s.log.Warn("graceful shutdown timed out, closing connections", "err", err)
		_ = hs.Close()
	}
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("server: %w", err)
	}
	return nil
}
