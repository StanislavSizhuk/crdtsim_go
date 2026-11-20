package store

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// migrationFiles embeds the whole directory, so a misnamed file fails
// instead of being skipped.
//
//go:embed migrations
var migrationFiles embed.FS

const migrateLockKey int64 = 0x006372647473696d

var migrationName = regexp.MustCompile(`^([0-9]{4})_[a-z0-9_]+\.sql$`)

const createSchemaMigrations = `create table if not exists schema_migrations (
    version int primary key,
    applied_at timestamptz not null
)`

type migration struct {
	version int
	name    string
	sql     string
}

func embeddedMigrations() ([]migration, error) {
	sub, err := fs.Sub(migrationFiles, "migrations")
	if err != nil {
		return nil, fmt.Errorf("store: migrations: %w", err)
	}
	return loadMigrations(sub)
}

func loadMigrations(fsys fs.FS) ([]migration, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("store: migrations: %w", err)
	}
	if len(entries) == 0 {
		return nil, errors.New("store: migrations: none found")
	}
	ms := make([]migration, 0, len(entries))
	for i, e := range entries {
		m := migrationName.FindStringSubmatch(e.Name())
		if e.IsDir() || m == nil {
			return nil, fmt.Errorf("store: migration %q: name must match NNNN_<name>.sql", e.Name())
		}
		v, _ := strconv.Atoi(m[1])
		if v != i+1 {
			return nil, fmt.Errorf("store: migration %q: version %d, want %d", e.Name(), v, i+1)
		}
		b, err := fs.ReadFile(fsys, e.Name())
		if err != nil {
			return nil, fmt.Errorf("store: migration %q: %w", e.Name(), err)
		}
		ms = append(ms, migration{version: v, name: e.Name(), sql: string(b)})
	}
	return ms, nil
}

func (s *Store) Migrate(ctx context.Context) ([]int, error) {
	ms, err := embeddedMigrations()
	if err != nil {
		return nil, err
	}
	return migrate(ctx, s.pool, ms)
}

func migrate(ctx context.Context, pool *pgxpool.Pool, ms []migration) ([]int, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("store: migrate: %w", err)
	}
	// after a commit Rollback is a no-op; on an early return it undoes every
	// migration of this call
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock($1)", migrateLockKey); err != nil {
		return nil, fmt.Errorf("store: migrate: lock: %w", err)
	}
	if _, err := tx.Exec(ctx, createSchemaMigrations); err != nil {
		return nil, fmt.Errorf("store: migrate: create schema_migrations: %w", err)
	}
	rows, err := tx.Query(ctx, "select version from schema_migrations order by version")
	if err != nil {
		return nil, fmt.Errorf("store: migrate: read versions: %w", err)
	}
	done, err := pgx.CollectRows(rows, pgx.RowTo[int])
	if err != nil {
		return nil, fmt.Errorf("store: migrate: read versions: %w", err)
	}
	have := make(map[int]bool, len(done))
	for _, v := range done {
		if v < 1 || v > len(ms) {
			return nil, fmt.Errorf("store: migrate: the database has version %d, unknown to this build (latest %d)", v, len(ms))
		}
		have[v] = true
	}

	// empty rather than nil, so the startup log shows [] and not null
	applied := []int{}
	for _, m := range ms {
		if have[m.version] {
			continue
		}
		// without arguments pgx uses the simple protocol, which runs every statement
		// of the file
		if _, err := tx.Exec(ctx, m.sql); err != nil {
			return nil, fmt.Errorf("store: migration %s: %w", m.name, err)
		}
		if _, err := tx.Exec(ctx, "insert into schema_migrations (version, applied_at) values ($1, now())", m.version); err != nil {
			return nil, fmt.Errorf("store: migration %s: record: %w", m.name, err)
		}
		applied = append(applied, m.version)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("store: migrate: commit: %w", err)
	}
	return applied, nil
}
