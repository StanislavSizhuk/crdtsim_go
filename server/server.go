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

	"github.com/StanislavSizhuk/crdtsim_go/crdt/clock"
	"github.com/StanislavSizhuk/crdtsim_go/repl/hub"
	"github.com/StanislavSizhuk/crdtsim_go/server/store"
	"github.com/StanislavSizhuk/crdtsim_go/web"
)

const ShutdownTimeout = 10 * time.Second

const pingTimeout = 2 * time.Second

const cleanupInterval = time.Hour

type Config struct {
	ListenAddr   string
	PublicOrigin string
	SessionDays  int
	MaxPageBytes int
	LogKeepBytes int
	LogKeepDays  int
	Commit       string
}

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

type Server struct {
	cfg     Config
	db      DB
	log     *slog.Logger
	mux     *http.ServeMux
	limiter *limiter
	now     func() time.Time
	timing  timing
	relay   *relay
	files   map[string]staticFile
	// accessMu is held exclusively by access changes until the affected
	// connections are closed, and shared by upgrades until the connection is
	// registered, so no connection is registered with an access that was already
	// replaced.
	accessMu sync.RWMutex
}

func New(c Config, db DB, log *slog.Logger) *Server {
	files, err := loadStatic(web.Static(), c.Commit)
	if err != nil {
		panic("server: embedded web app: " + err.Error())
	}
	s := &Server{cfg: c, db: db, log: log, mux: http.NewServeMux(), limiter: newLimiter(), now: time.Now, timing: defaultTiming, files: files}
	s.relay = newRelay(s)
	s.mux.HandleFunc("GET /healthz", s.healthz)
	s.routeAPI()
	// without a method: a "GET /" pattern would conflict with "/api/"
	s.mux.HandleFunc("/", s.static)
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !s.guard(w, r) {
		return
	}
	s.mux.ServeHTTP(w, r)
}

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
		s.relay.shutdown(sctx)
		return fmt.Errorf("server: %w", serveErr)
	}
	// hijacked websocket conns aren't the http server's: the relay closes them
	// while Shutdown waits for the other requests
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
