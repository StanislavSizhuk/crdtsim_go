package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/StanislavSizhuk/crdtsim/crdt/clock"
)

// MaxDevices is the most devices one user may have (tech.md §22.8). Every
// browser profile is one device, so the limit only stops a runaway client
// from using up the replica IDs, which are never issued twice.
const MaxDevices = 100

// ErrDeviceLimit: the user already has MaxDevices devices (409
// device_limit, §22.8).
var ErrDeviceLimit = errors.New("store: device limit")

// CreateDevice issues a new replica ID to user userID, with created_at and
// last_seen_at set to now. It returns ErrNotFound for a missing user and
// ErrDeviceLimit when the user has MaxDevices devices.
func (s *Store) CreateDevice(ctx context.Context, userID int64, now time.Time) (clock.ReplicaID, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("store: create device: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// The row lock serializes the devices of one user. The count is a
	// separate statement, so under READ COMMITTED it sees the devices of a
	// transaction that held the lock before.
	err = tx.QueryRow(ctx, "select 1 from users where id = $1 for no key update", userID).Scan(new(int))
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("store: create device: %w", err)
	}
	var n int
	if err := tx.QueryRow(ctx, "select count(*) from devices where user_id = $1", userID).Scan(&n); err != nil {
		return 0, fmt.Errorf("store: create device: %w", err)
	}
	if n >= MaxDevices {
		return 0, ErrDeviceLimit
	}
	var replica int64
	err = tx.QueryRow(ctx,
		"insert into devices (user_id, created_at, last_seen_at) values ($1, $2, $2) returning replica",
		userID, now).Scan(&replica)
	if err != nil {
		return 0, fmt.Errorf("store: create device: %w", err)
	}
	// The identity column is bounded to the ReplicaID range (§22.6).
	if replica < 1 || replica > math.MaxUint32 {
		return 0, fmt.Errorf("store: create device: replica %d outside the ReplicaID range", replica)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("store: create device: commit: %w", err)
	}
	return clock.ReplicaID(replica), nil
}

// TouchDevice sets last_seen_at of device replica to now. It returns
// ErrNotFound unless replica is a device of user userID, so it is also the
// device check of a Hello (§22.9).
func (s *Store) TouchDevice(ctx context.Context, replica clock.ReplicaID, userID int64, now time.Time) error {
	tag, err := s.pool.Exec(ctx,
		"update devices set last_seen_at = $3 where replica = $1 and user_id = $2",
		int64(replica), userID, now)
	if err != nil {
		return fmt.Errorf("store: touch device: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
