package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// CreateSession stores a session of user userID (tech.md §22.7). Only the
// SHA-256 of the token reaches the database. It returns ErrNotFound if the
// user was deleted meanwhile.
func (s *Store) CreateSession(ctx context.Context, tokenHash []byte, userID int64, created, expires time.Time) error {
	_, err := s.pool.Exec(ctx,
		"insert into sessions (token_hash, user_id, created_at, expires_at) values ($1, $2, $3, $4)",
		tokenHash, userID, created, expires)
	if pgCode(err) == foreignKeyViolation {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("store: create session: %w", err)
	}
	return nil
}

// SessionUser returns the user of the session with tokenHash. A missing or
// expired session and a disabled user are all ErrNotFound: the request has
// no session (401), and a disable takes effect at once even if a session
// row survived it.
func (s *Store) SessionUser(ctx context.Context, tokenHash []byte, now time.Time) (User, error) {
	u, err := scanUser(s.pool.QueryRow(ctx,
		`select u.id, u.login, u.password_hash, u.is_admin, u.disabled, u.created_at
		 from sessions s join users u on u.id = s.user_id
		 where s.token_hash = $1 and s.expires_at > $2 and not u.disabled`,
		tokenHash, now))
	if errors.Is(err, pgx.ErrNoRows) {
		return User{}, ErrNotFound
	}
	if err != nil {
		return User{}, fmt.Errorf("store: session user: %w", err)
	}
	return u, nil
}

// DeleteSession deletes the session with tokenHash (logout). A missing
// session is not an error: the result is the same.
func (s *Store) DeleteSession(ctx context.Context, tokenHash []byte) error {
	if _, err := s.pool.Exec(ctx, "delete from sessions where token_hash = $1", tokenHash); err != nil {
		return fmt.Errorf("store: delete session: %w", err)
	}
	return nil
}

// DeleteExpiredSessions deletes the sessions expired at now and returns how
// many; the server runs it hourly (§22.7).
func (s *Store) DeleteExpiredSessions(ctx context.Context, now time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx, "delete from sessions where expires_at <= $1", now)
	if err != nil {
		return 0, fmt.Errorf("store: delete expired sessions: %w", err)
	}
	return tag.RowsAffected(), nil
}
