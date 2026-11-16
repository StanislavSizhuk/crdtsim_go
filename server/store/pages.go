package store

import (
	"context"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"
)

// PageInfo is a page as a user sees it in the list (GET /api/pages, §22.8).
type PageInfo struct {
	ID     int64
	Title  string
	Access string // read or edit
}

// Grant is the access of one user to a page (GET /api/pages/{id}/grants).
type Grant struct {
	UserID int64
	Login  string
	Access string // read or edit
}

// CreatePage inserts a page with seq 0 and floor 1 and returns its id.
// epoch is in [1, 2⁶³), so it fits bigint (§22.6).
func (s *Store) CreatePage(ctx context.Context, title string, epoch uint64, state []byte) (int64, error) {
	if epoch == 0 || epoch > math.MaxInt64 {
		return 0, fmt.Errorf("store: create page: epoch %d outside [1, 2^63)", epoch)
	}
	var id int64
	err := s.pool.QueryRow(ctx,
		"insert into pages (title, epoch, state) values ($1, $2, $3) returning id",
		title, int64(epoch), state).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("store: create page: %w", err)
	}
	return id, nil
}

// RenamePage sets the title of page id; ErrNotFound for a missing page.
func (s *Store) RenamePage(ctx context.Context, id int64, title string) error {
	tag, err := s.pool.Exec(ctx, "update pages set title = $2 where id = $1", id, title)
	if err != nil {
		return fmt.Errorf("store: rename page: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// DeletePage deletes page id with its log and grants (the cascades of
// §22.6); ErrNotFound for a missing page.
func (s *Store) DeletePage(ctx context.Context, id int64) error {
	tag, err := s.pool.Exec(ctx, "delete from pages where id = $1", id)
	if err != nil {
		return fmt.Errorf("store: delete page: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// Pages returns the pages user userID sees, by ascending id: for an admin
// every page with edit, since grants of admins are ignored (§22.7), else the
// pages with a grant.
func (s *Store) Pages(ctx context.Context, userID int64, admin bool) ([]PageInfo, error) {
	var rows pgx.Rows
	var err error
	if admin {
		rows, err = s.pool.Query(ctx, "select id, title, 'edit' from pages order by id")
	} else {
		rows, err = s.pool.Query(ctx,
			`select p.id, p.title, g.access from pages p join grants g on g.page_id = p.id
			 where g.user_id = $1 order by p.id`, userID)
	}
	if err != nil {
		return nil, fmt.Errorf("store: pages: %w", err)
	}
	ps, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (PageInfo, error) {
		var p PageInfo
		err := r.Scan(&p.ID, &p.Title, &p.Access)
		return p, err
	})
	if err != nil {
		return nil, fmt.Errorf("store: pages: %w", err)
	}
	return ps, nil
}

// Grants returns the grants of page pageID by ascending login; ErrNotFound
// for a missing page.
func (s *Store) Grants(ctx context.Context, pageID int64) ([]Grant, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("store: grants: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var exists bool
	if err := tx.QueryRow(ctx, "select exists (select 1 from pages where id = $1)", pageID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("store: grants: %w", err)
	}
	if !exists {
		return nil, ErrNotFound
	}
	rows, err := tx.Query(ctx,
		`select g.user_id, u.login, g.access from grants g join users u on u.id = g.user_id
		 where g.page_id = $1 order by u.login`, pageID)
	if err != nil {
		return nil, fmt.Errorf("store: grants: %w", err)
	}
	gs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Grant, error) {
		var g Grant
		err := r.Scan(&g.UserID, &g.Login, &g.Access)
		return g, err
	})
	if err != nil {
		return nil, fmt.Errorf("store: grants: %w", err)
	}
	return gs, nil
}

// SetGrant gives user userID access to page pageID, replacing an earlier
// grant; ErrNotFound for a missing page or user.
func (s *Store) SetGrant(ctx context.Context, pageID, userID int64, access string) error {
	_, err := s.pool.Exec(ctx,
		`insert into grants (page_id, user_id, access) values ($1, $2, $3)
		 on conflict (page_id, user_id) do update set access = excluded.access`,
		pageID, userID, access)
	if pgCode(err) == foreignKeyViolation {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("store: set grant: %w", err)
	}
	return nil
}

// DeleteGrant removes the grant of user userID on page pageID. A missing
// grant is not an error, so removal is idempotent (§22.8); a missing page or
// user is ErrNotFound.
func (s *Store) DeleteGrant(ctx context.Context, pageID, userID int64) error {
	var page, user bool
	err := s.pool.QueryRow(ctx,
		`with gone as (delete from grants where page_id = $1 and user_id = $2)
		 select exists (select 1 from pages where id = $1), exists (select 1 from users where id = $2)`,
		pageID, userID).Scan(&page, &user)
	if err != nil {
		return fmt.Errorf("store: delete grant: %w", err)
	}
	if !page || !user {
		return ErrNotFound
	}
	return nil
}
