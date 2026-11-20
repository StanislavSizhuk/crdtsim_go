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
	port              = 5432
	maxConns          = 10
	connectTimeoutSec = 5
)

type Config struct {
	Host     string
	Database string
	User     string
	Password string
}

// connString builds a URL so the base64 password ('+', '/', '=') is escaped.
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

type Store struct {
	pool *pgxpool.Pool
}

func Open(ctx context.Context, c Config) (*Store, error) {
	if c.Host == "" || c.Database == "" || c.User == "" {
		return nil, errors.New("store: host, database and user are required")
	}
	return open(ctx, c.connString())
}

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

func (s *Store) Close() {
	s.pool.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	if err := s.pool.Ping(ctx); err != nil {
		return fmt.Errorf("store: ping: %w", err)
	}
	return nil
}
