package store

import (
	"context"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"
)

// IdentityGap is how far RotateEpochs moves the identities of users, pages
// and devices (tech.md §22.6 v31). It must exceed the IDs of each kind that
// are issued between a backup and its restore; 2²⁰ leaves room for about
// 4 096 rotations below the largest replica, 2³²−1.
const IdentityGap = 1 << 20

// identities are the identity columns that RotateEpochs moves.
var identities = []struct{ table, column string }{
	{"users", "id"},
	{"pages", "id"},
	{"devices", "replica"},
}

// RotateEpochs prepares a restored database for its clients (tech.md §22.5,
// §22.6, §22.9). Every page gets a new epoch from epoch(), other than its
// old one, so every client receives a full Update and rebases instead of
// trusting a log position the restore made meaningless. The identities of
// users, pages and devices move forward by IdentityGap, because the restore
// brought back the counters of the dump: an ID issued after the backup must
// not be issued again. It returns the number of pages.
//
// The epochs change in one transaction. setval is not transactional, so
// every check comes first and the identities move last, right before the
// commit: a failed call changes nothing, unless the commit itself fails
// after the jump, which costs IDs and nothing else.
func (s *Store) RotateEpochs(ctx context.Context, epoch func() uint64) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("store: rotate epochs: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	for _, id := range identities {
		var last, maxValue int64
		err := tx.QueryRow(ctx,
			`select coalesce(pg_sequence_last_value(q.s), 0), p.seqmax
			 from (select pg_get_serial_sequence($1, $2)::regclass as s) q
			 join pg_sequence p on p.seqrelid = q.s`,
			id.table, id.column).Scan(&last, &maxValue)
		if err != nil {
			return 0, fmt.Errorf("store: rotate epochs: read the identity of %s: %w", id.table, err)
		}
		if last > maxValue-IdentityGap {
			return 0, fmt.Errorf("store: rotate epochs: the identity of %s is at %d, a jump of %d passes its maximum %d",
				id.table, last, IdentityGap, maxValue)
		}
	}

	rows, err := tx.Query(ctx, "select id, epoch from pages order by id for update")
	if err != nil {
		return 0, fmt.Errorf("store: rotate epochs: %w", err)
	}
	type page struct{ id, epoch int64 }
	pages, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (page, error) {
		var p page
		err := r.Scan(&p.id, &p.epoch)
		return p, err
	})
	if err != nil {
		return 0, fmt.Errorf("store: rotate epochs: %w", err)
	}
	for _, p := range pages {
		e, err := nextEpoch(epoch, p.epoch)
		if err != nil {
			return 0, fmt.Errorf("store: rotate epochs: page %d: %w", p.id, err)
		}
		if _, err := tx.Exec(ctx, "update pages set epoch = $2 where id = $1", p.id, e); err != nil {
			return 0, fmt.Errorf("store: rotate epochs: %w", err)
		}
	}
	for _, id := range identities {
		// setval would also fail past the sequence's maximum, so the
		// identity of devices never leaves the ReplicaID range.
		_, err := tx.Exec(ctx,
			`select setval(s, coalesce(pg_sequence_last_value(s), 0) + $3)
			 from (select pg_get_serial_sequence($1, $2)::regclass as s) q`,
			id.table, id.column, int64(IdentityGap))
		if err != nil {
			return 0, fmt.Errorf("store: rotate epochs: move the identity of %s: %w", id.table, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("store: rotate epochs: commit: %w", err)
	}
	return len(pages), nil
}

// maxEpochDraws bounds the draws for one page. A random 63-bit epoch equals
// the old one with probability 2⁻⁶³, so only a broken source reaches it.
const maxEpochDraws = 16

// nextEpoch draws an epoch in [1, 2⁶³) other than old, the range that fits
// bigint (§22.6).
func nextEpoch(epoch func() uint64, old int64) (int64, error) {
	for range maxEpochDraws {
		e := epoch()
		if e == 0 || e > math.MaxInt64 {
			return 0, fmt.Errorf("epoch %d outside [1, 2^63)", e)
		}
		if int64(e) != old {
			return int64(e), nil
		}
	}
	return 0, fmt.Errorf("%d draws all gave the old epoch %d", maxEpochDraws, old)
}
