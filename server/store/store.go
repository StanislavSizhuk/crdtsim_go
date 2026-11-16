package store

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// port is the PostgreSQL port of the db service (tech.md §22.4).
	port = 5432
	// maxConns leaves room under max_connections=20 of the db service
	// (§22.3) for pg_dump, psql and a migrate run next to a serving server.
	maxConns = 10
	// connectTimeoutSec bounds a connection attempt, so a missing database
	// fails startup and /healthz instead of hanging them.
	connectTimeoutSec = 5
)

// Config names the database and the account of the server (tech.md §22.4).
type Config struct {
	Host     string
	Database string
	User     string
	Password string
}

// connString is a URL, so net/url escapes the password: the secret of
// make deploy-secret is base64 with '+', '/' and '='. TLS is off because the
// backend network is internal (§22.3).
func (c Config) connString() string {
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(c.User, c.Password),
		Host:   net.JoinHostPort(c.Host, strconv.Itoa(port)),
		Path:   "/" + c.Database,
		RawQuery: url.Values{
			"sslmode":          {"disable"},
			"connect_timeout":  {strconv.Itoa(connectTimeoutSec)},
			"application_name": {"crdtserver"},
		}.Encode(),
	}
	return u.String()
}

// Store is a pool of connections to the server database. It is safe for
// concurrent use.
type Store struct {
	pool *pgxpool.Pool
}

// Open connects to the database of c and pings it, so a wrong host or
// password fails at startup rather than on the first request.
func Open(ctx context.Context, c Config) (*Store, error) {
	if c.Host == "" || c.Database == "" || c.User == "" {
		return nil, errors.New("store: host, database and user are required")
	}
	return open(ctx, c.connString())
}

// open is shared with the integration tests, which connect by URL. pgx
// redacts the password in its parse and connect errors, so returning them
// keeps the secret out of the logs (§14).
func open(ctx context.Context, connString string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(connString)
	if err != nil {
		return nil, fmt.Errorf("store: parse config: %w", err)
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("store: open: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: connect: %w", err)
	}
	return &Store{pool: pool}, nil
}

// Close waits for the connections in use and closes the pool.
func (s *Store) Close() {
	s.pool.Close()
}

// Ping checks that the database answers; /healthz reports it (§22.8).
func (s *Store) Ping(ctx context.Context) error {
	if err := s.pool.Ping(ctx); err != nil {
		return fmt.Errorf("store: ping: %w", err)
	}
	return nil
}
