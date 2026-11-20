package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	ErrNotFound   = errors.New("store: not found")
	ErrLoginTaken = errors.New("store: login taken")
	ErrLastAdmin  = errors.New("store: last enabled admin")
)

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

type User struct {
	ID           int64
	Login        string
	PasswordHash string
	Admin        bool
	Disabled     bool
	CreatedAt    time.Time
}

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

// lockAdmins locks the user and every enabled admin in ascending id order,
// so overlapping transactions cannot deadlock.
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
