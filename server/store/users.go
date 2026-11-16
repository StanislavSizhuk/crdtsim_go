package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Sentinels of the account queries (tech.md §22.6); compare with errors.Is.
var (
	// ErrNotFound: the user, session, page or grant target does not exist.
	ErrNotFound = errors.New("store: not found")
	// ErrLoginTaken: another user has the login (409 login_taken, §22.8).
	ErrLoginTaken = errors.New("store: login taken")
	// ErrLastAdmin: the change would leave no enabled admin (409 last_admin,
	// §22.7).
	ErrLastAdmin = errors.New("store: last enabled admin")
)

// SQLSTATE codes the queries map to sentinels.
const (
	uniqueViolation     = "23505"
	foreignKeyViolation = "23503"
)

func pgCode(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

// User is one row of users (tech.md §22.6).
type User struct {
	ID           int64
	Login        string
	PasswordHash string
	Admin        bool
	Disabled     bool
	CreatedAt    time.Time
}

// UserPatch is a change of a user; nil fields stay unchanged.
type UserPatch struct {
	PasswordHash *string
	Admin        *bool
	Disabled     *bool
}

const userColumns = "id, login, password_hash, is_admin, disabled, created_at"

func scanUser(row pgx.Row) (User, error) {
	var u User
	err := row.Scan(&u.ID, &u.Login, &u.PasswordHash, &u.Admin, &u.Disabled, &u.CreatedAt)
	return u, err
}

// CreateUser inserts a user and returns its id. The login and the hash are
// stored as given: the server normalizes and hashes (§22.7).
func (s *Store) CreateUser(ctx context.Context, login, hash string, admin bool) (int64, error) {
	var id int64
	err := s.pool.QueryRow(ctx,
		"insert into users (login, password_hash, is_admin) values ($1, $2, $3) returning id",
		login, hash, admin).Scan(&id)
	if pgCode(err) == uniqueViolation {
		return 0, ErrLoginTaken
	}
	if err != nil {
		return 0, fmt.Errorf("store: create user: %w", err)
	}
	return id, nil
}

// UserByLogin returns the user with the login, ErrNotFound if there is none.
func (s *Store) UserByLogin(ctx context.Context, login string) (User, error) {
	u, err := scanUser(s.pool.QueryRow(ctx, "select "+userColumns+" from users where login = $1", login))
	if errors.Is(err, pgx.ErrNoRows) {
		return User{}, ErrNotFound
	}
	if err != nil {
		return User{}, fmt.Errorf("store: user by login: %w", err)
	}
	return u, nil
}

// Users returns every user by ascending login (GET /api/users, §22.8).
func (s *Store) Users(ctx context.Context) ([]User, error) {
	rows, err := s.pool.Query(ctx, "select "+userColumns+" from users order by login")
	if err != nil {
		return nil, fmt.Errorf("store: users: %w", err)
	}
	us, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (User, error) { return scanUser(r) })
	if err != nil {
		return nil, fmt.Errorf("store: users: %w", err)
	}
	return us, nil
}

// lockAdmins locks the row of user id and the rows of every enabled admin,
// in ascending id order, so two transactions that lock overlapping sets
// cannot deadlock. A concurrent transaction that waits here sees the
// committed state of the rows it waited for (PostgreSQL rechecks the WHERE
// clause), so the count of the other enabled admins is never stale. It
// reports whether id exists, whether it is an enabled admin, and how many
// other enabled admins there are.
func lockAdmins(ctx context.Context, tx pgx.Tx, id int64) (found, admin, disabled bool, others int, err error) {
	rows, err := tx.Query(ctx,
		"select id, is_admin, disabled from users where id = $1 or (is_admin and not disabled) order by id for update", id)
	if err != nil {
		return false, false, false, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var rid int64
		var a, d bool
		if err := rows.Scan(&rid, &a, &d); err != nil {
			return false, false, false, 0, err
		}
		if rid == id {
			found, admin, disabled = true, a, d
		} else {
			others++
		}
	}
	return found, admin, disabled, others, rows.Err()
}

// UpdateUser applies p to user id in one transaction (§22.6, §22.7). A new
// password or Disabled = true deletes the user's sessions except the one
// whose token hash is keep (nil keeps none). It returns ErrNotFound for a
// missing user and ErrLastAdmin if no enabled admin would remain.
func (s *Store) UpdateUser(ctx context.Context, id int64, p UserPatch, keep []byte) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("store: update user: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	found, admin, disabled, others, err := lockAdmins(ctx, tx, id)
	if err != nil {
		return fmt.Errorf("store: update user: %w", err)
	}
	if !found {
		return ErrNotFound
	}
	newAdmin, newDisabled := admin, disabled
	if p.Admin != nil {
		newAdmin = *p.Admin
	}
	if p.Disabled != nil {
		newDisabled = *p.Disabled
	}
	if admin && !disabled && !(newAdmin && !newDisabled) && others == 0 {
		return ErrLastAdmin
	}
	if _, err := tx.Exec(ctx,
		"update users set password_hash = coalesce($2, password_hash), is_admin = $3, disabled = $4 where id = $1",
		id, p.PasswordHash, newAdmin, newDisabled); err != nil {
		return fmt.Errorf("store: update user: %w", err)
	}
	if p.PasswordHash != nil || (p.Disabled != nil && *p.Disabled) {
		if _, err := tx.Exec(ctx,
			"delete from sessions where user_id = $1 and ($2::bytea is null or token_hash <> $2)",
			id, keep); err != nil {
			return fmt.Errorf("store: update user: drop sessions: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: update user: commit: %w", err)
	}
	return nil
}

// DeleteUser deletes user id; the cascades of §22.6 delete its sessions,
// grants and devices. It returns ErrNotFound for a missing user and
// ErrLastAdmin for the last enabled admin.
func (s *Store) DeleteUser(ctx context.Context, id int64) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("store: delete user: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	found, admin, disabled, others, err := lockAdmins(ctx, tx, id)
	if err != nil {
		return fmt.Errorf("store: delete user: %w", err)
	}
	if !found {
		return ErrNotFound
	}
	if admin && !disabled && others == 0 {
		return ErrLastAdmin
	}
	if _, err := tx.Exec(ctx, "delete from users where id = $1", id); err != nil {
		return fmt.Errorf("store: delete user: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: delete user: commit: %w", err)
	}
	return nil
}
