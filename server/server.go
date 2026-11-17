package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim/repl/hub"
	"github.com/StanislavSizhuk/crdtsim/server/store"
	"github.com/StanislavSizhuk/crdtsim/web"
)

// ShutdownTimeout bounds the graceful shutdown after SIGTERM (tech.md §22.5):
// requests still running after it are cut off.
const ShutdownTimeout = 10 * time.Second

// pingTimeout bounds the database ping of /healthz, so a hung database fails
// the Docker healthcheck instead of hanging it.
const pingTimeout = 2 * time.Second

// cleanupInterval is the period of the job that deletes expired sessions and
// stale rate-limit keys (tech.md §22.7).
const cleanupInterval = time.Hour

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
	// Commit is the build commit; it replaces __VCS_REF__ in sw.js, so
	// every release gets a new Service Worker cache (§22.8, §22.10).
	Commit string
}

// DB is the part of the store the server uses; *store.Store implements it.
// An interface keeps the HTTP layer testable without PostgreSQL. The
// methods are those of tech.md §22.6.
type DB interface {
	Ping(ctx context.Context) error

	CreateUser(ctx context.Context, login, hash string, admin bool) (int64, error)
	UserByLogin(ctx context.Context, login string) (store.User, error)
	Users(ctx context.Context) ([]store.User, error)
	UpdateUser(ctx context.Context, id int64, p store.UserPatch, keep []byte) error
	DeleteUser(ctx context.Context, id int64) error

	CreateSession(ctx context.Context, tokenHash []byte, userID int64, created, expires time.Time) error
	SessionUser(ctx context.Context, tokenHash []byte, now time.Time) (store.User, error)
	DeleteSession(ctx context.Context, tokenHash []byte) error
	DeleteExpiredSessions(ctx context.Context, now time.Time) (int64, error)

	CreatePage(ctx context.Context, title string, epoch uint64, state []byte) (int64, error)
	RenamePage(ctx context.Context, id int64, title string) error
	DeletePage(ctx context.Context, id int64) error
	Pages(ctx context.Context, userID int64, admin bool) ([]store.PageInfo, error)
	Grants(ctx context.Context, pageID int64) ([]store.Grant, error)
	SetGrant(ctx context.Context, pageID, userID int64, access string) error
	DeleteGrant(ctx context.Context, pageID, userID int64) error

	CreateDevice(ctx context.Context, userID int64, now time.Time) (clock.ReplicaID, error)
	TouchDevice(ctx context.Context, replica clock.ReplicaID, userID int64, now time.Time) error
	PageAccess(ctx context.Context, pageID, userID int64, admin bool) (string, error)
	LoadPage(ctx context.Context, id int64) (hub.Snapshot, error)
	CommitPage(ctx context.Context, id int64, c *hub.Commit) error
}

// Server routes the HTTP requests of the shared lists server.
type Server struct {
	cfg     Config
	db      DB
	log     *slog.Logger
	mux     *http.ServeMux
	limiter *limiter
	// now is the clock of sessions, rate limits and page commits; tests
	// replace it.
	now func() time.Time
	// timing holds the ping and idle intervals; tests shorten them.
	timing timing
	// relay holds the page actors and the open WebSocket connections.
	relay *relay
	// files are the static files of the web app by URL path (§22.8).
	files map[string]staticFile
	// accessMu orders the access changes, held exclusively from their
	// database change until the connections they affect are closed, and
	// the upgrades, held shared from the session check until the
	// connection is registered (§22.2 v29). So no connection is registered
	// with an access that a change has already replaced.
	accessMu sync.RWMutex
}

// New returns a server for c that keeps its data in db and logs to log. It
// panics if the embedded web app cannot be read, which only a broken build
// causes.
func New(c Config, db DB, log *slog.Logger) *Server {
	files, err := loadStatic(web.Static(), c.Commit)
	if err != nil {
		panic("server: embedded web app: " + err.Error())
	}
	s := &Server{cfg: c, db: db, log: log, mux: http.NewServeMux(), limiter: newLimiter(), now: time.Now, timing: defaultTiming, files: files}
	s.relay = newRelay(s)
	s.mux.HandleFunc("GET /healthz", s.healthz)
	s.routeAPI()
	// Without a method: a "GET /" pattern would conflict with "/api/".
	s.mux.HandleFunc("/", s.static)
	return s
}

// ServeHTTP implements http.Handler. The checks of tech.md §22.8 that do not
// depend on the route come first: Origin, then Content-Type.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !s.guard(w, r) {
		return
	}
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
// stops accepting, closes the WebSocket connections with 1001, lets running
// requests finish for up to ShutdownTimeout and closes the rest. It returns
// nil after a shutdown and the error of a server that stopped by itself.
func (s *Server) Run(ctx context.Context, ln net.Listener) error {
	hs := &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(s.log.Handler(), slog.LevelWarn),
	}
	jobCtx, stopJob := context.WithCancel(ctx)
	jobDone := make(chan struct{})
	go func() {
		defer close(jobDone)
		s.cleanupLoop(jobCtx)
	}()
	defer func() {
		stopJob()
		<-jobDone
	}()

	served := make(chan error, 1)
	go func() { served <- hs.Serve(ln) }()
	var serveErr error
	select {
	case serveErr = <-served:
	case <-ctx.Done():
	}

	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ShutdownTimeout)
	defer cancel()
	if serveErr != nil {
		// The hijacked WebSocket connections outlive the HTTP server.
		s.relay.shutdown(sctx)
		return fmt.Errorf("server: %w", serveErr)
	}
	// The hijacked WebSocket connections are not the HTTP server's: the
	// relay closes them while Shutdown waits for the other requests.
	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		s.relay.shutdown(sctx)
	}()
	if err := hs.Shutdown(sctx); err != nil {
		s.log.Warn("graceful shutdown timed out, closing connections", "err", err)
		_ = hs.Close()
	}
	<-relayDone
	if err := <-served; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("server: %w", err)
	}
	return nil
}

// cleanupLoop runs cleanup every cleanupInterval until ctx is done.
func (s *Server) cleanupLoop(ctx context.Context) {
	t := time.NewTicker(cleanupInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.cleanup(ctx)
		}
	}
}

// cleanup deletes the expired sessions and the stale rate-limit keys
// (tech.md §22.7). A failure is only logged: the next run retries, and an
// expired session is refused by SessionUser anyway.
func (s *Server) cleanup(ctx context.Context) {
	now := s.now()
	s.limiter.prune(now)
	n, err := s.db.DeleteExpiredSessions(ctx, now)
	if err != nil {
		s.log.Warn("deleting expired sessions failed", "err", err)
		return
	}
	if n > 0 {
		s.log.Info("expired sessions deleted", "count", n)
	}
}
