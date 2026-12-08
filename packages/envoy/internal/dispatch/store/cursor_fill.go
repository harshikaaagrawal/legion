package store

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/clock"
)

// CursorFill is one boot fill of a projection that its triggers keep from then on: a pass in
// keyset order over issues that runs one statement over each batch of issue keys, recorded in a
// singleton progress row whose migration_xid the pass first waits past. The fills of
// priority_members (PriorityMembersFill), of the issue fields priority_members stores
// (PriorityMembersFieldsFill) and of issue_resolved (IssueResolvedFill) are its instances; each SQL
// text, log line and error text of the pass is built here from the instance's fields, and api's
// boot loop (runUnleasedFill) names the fill, its progress table and its sentinel from them too
// (Name, Table, Gone), so the fills cannot come to differ in anything but what those fields name.
//
// It takes no lease: each batch is a short transaction on the shared pool that takes
// lockPriorityMembersQuery, the advisory transaction lock the projections' triggers take, exclusive,
// and then locks the progress row for update, so two processes booting together serialize batch by
// batch, share the remaining cursor range without repeating work, and stop as soon as done reads
// true.
type CursorFill struct {
	// name is what every line and error calls the fill, before the word "fill": the projection's
	// table, or "priority_members fields" for the fill of the fields priority_members stores; table
	// is the progress row's table; article is the one the name takes in an error ("a
	// priority_members fill batch", "an issue_resolved fill batch").
	name, table, article string
	// gone is the sentinel every read of the progress row wraps an absent row or table in
	// (progressRowGone).
	gone error
	// recompute writes the fill's rows for $1, a batch of issue keys, and nothing below them: the
	// projection's recompute, or the update of the fields priority_members stores from each row's
	// issue.
	recompute string
	// last is the statement the batch that finds no issue left runs before it records the fill
	// done, under the same lock and in the same transaction, so a read that reads the fill done
	// reads what it left; none where empty.
	last string
	// The pass's five log lines.
	beganLine, waitingLine, fillingLine, finishedLine, nothingLine string
	// batchSize is how many issues one batch recomputes, and progressEvery how often a running pass
	// logs where it has got to: the fill's batch constant and cursorFillProgressEvery. A test makes
	// the pass of a copy with both smaller, to see a pass of several batches and its progress lines
	// over a small fixture.
	batchSize     int
	progressEvery time.Duration
}

// cursorFillProgressEvery is how often a running fill logs where it has got to.
const cursorFillProgressEvery = 30 * time.Second

// cursorFillXidPoll is how often a fill checks whether every transaction older than its progress
// row's migration has ended before running its first batch.
const cursorFillXidPoll = 50 * time.Millisecond

// lockPriorityMembersQuery takes, exclusive, the one transaction-scoped advisory lock shared by the
// triggers of priority_members and issue_resolved and by every boot fill's batches, so a batch runs
// after every writer that held the lock before it and beside none (cmd/dispatch/README.md,
// "Database migrations", says which writer takes it in which mode). Migration 20261203101732's
// priority_members_lock spells the key, which both recompute functions take through the same
// function.
const lockPriorityMembersQuery = `select public.priority_members_lock()`

// fillNextKeysQuery reads the next keyset page of issues above the cursor.
const fillNextKeysQuery = `
	select key
	from issues
	where key > $1
	order by key
	limit $2`

// Name is what the fill's lines and errors call it, before the word "fill".
func (f *CursorFill) Name() string { return f.name }

// Table is the table of the fill's progress row.
func (f *CursorFill) Table() string { return f.table }

// Gone is the sentinel Run and Done wrap their error in where the progress row is not there to
// read: the row absent from its table, or the table absent from the database.
func (f *CursorFill) Gone() error { return f.gone }

// cursorQuery locks the progress row for the length of one batch transaction, after
// lockPriorityMembersQuery.
func (f *CursorFill) cursorQuery() string {
	return `select cursor, done from ` + f.table + ` for update`
}

// Done answers whether the fill has recorded itself finished. It reads the table's one row and
// takes no lock.
func (f *CursorFill) Done(ctx context.Context, s *Store) (bool, error) {
	var done bool
	if err := s.Pool.QueryRow(ctx, "select done from "+f.table).Scan(&done); err != nil {
		return false, fmt.Errorf("read whether the %s fill is finished: %w", f.name, progressRowGone(f.gone, err))
	}
	return done, nil
}

// Run writes the fill's rows for every issue stored before its trigger migrations installed their
// triggers, and answers how many issues its own batches processed. Before its first batch it waits
// until pg_snapshot_xmin(pg_current_snapshot()) is past the progress row's migration_xid, recorded
// strictly after the trigger migrations committed, so every transaction that could have written a
// source row without firing the triggers has ended and its rows are visible to the fill.
func (f *CursorFill) Run(ctx context.Context, s *Store) (int64, error) {
	fromKey, alreadyDone, err := f.waitForMigrationXid(ctx, s)
	if err != nil {
		return 0, err
	}
	if alreadyDone {
		slog.Info(f.nothingLine)
		return 0, nil
	}

	started := time.Now()
	slog.Info(f.beganLine, "from_key", fromKey, "batch", f.batchSize)
	var processed, batches int64
	said := started
	for {
		rows, finished, err := f.batch(ctx, s)
		if err != nil {
			return processed, err
		}
		processed += rows
		batches++
		if finished {
			slog.Info(f.finishedLine, "issues", processed, "batches", batches, "duration", time.Since(started))
			return processed, nil
		}
		if now := time.Now(); now.Sub(said) >= f.progressEvery {
			said = now
			slog.Info(f.fillingLine, "issues", processed, "batches", batches, "elapsed", now.Sub(started))
		}
	}
}

// waitForMigrationXid waits until every transaction with an xid at or below the progress row's
// migration_xid has ended (pg_snapshot_xmin(pg_current_snapshot()) > migration_xid), or until
// another process records done = true. It answers the cursor its last read of the row found, which
// is where the first batch starts unless another process's batch moves it first.
func (f *CursorFill) waitForMigrationXid(ctx context.Context, s *Store) (cursor string, alreadyDone bool, err error) {
	loggedWait := false
	for {
		var past, done bool
		if err := s.Pool.QueryRow(ctx, `
			select cursor, pg_snapshot_xmin(pg_current_snapshot()) > migration_xid, done
			from `+f.table+`
		`).Scan(&cursor, &past, &done); err != nil {
			return "", false, fmt.Errorf("check whether transactions older than the %s migration have ended: %w",
				f.name, progressRowGone(f.gone, err))
		}
		if done {
			return cursor, true, nil
		}
		if past {
			return cursor, false, nil
		}
		if !loggedWait {
			loggedWait = true
			slog.Info(f.waitingLine)
		}
		if err := clock.Real().Sleep(ctx, cursorFillXidPoll); err != nil {
			return "", false, err
		}
	}
}

// batch runs one batch of f.batchSize issues in a short transaction on the shared pool and commits
// it, answering how many issues it recomputed and whether the fill is finished. The batch that
// finds no issue left runs the fill's last statement, where it has one, in the transaction that
// records the fill done.
func (f *CursorFill) batch(ctx context.Context, s *Store) (int64, bool, error) {
	ctx = WithTransactionTracking(ctx)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, false, fmt.Errorf("begin %s %s fill batch: %w", f.article, f.name, err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, lockPriorityMembersQuery); err != nil {
		return 0, false, fmt.Errorf("take the priority_members lock: %w", err)
	}
	var cursor string
	var done bool
	if err := tx.QueryRow(ctx, f.cursorQuery()).Scan(&cursor, &done); err != nil {
		return 0, false, fmt.Errorf("take the %s fill's cursor: %w", f.name, progressRowGone(f.gone, err))
	}
	if done {
		if err := tx.Commit(ctx); err != nil {
			return 0, false, fmt.Errorf("commit an already-finished %s fill batch: %w", f.name, err)
		}
		return 0, true, nil
	}

	rows, err := tx.Query(ctx, fillNextKeysQuery, cursor, f.batchSize)
	if err != nil {
		return 0, false, fmt.Errorf("read the next batch of issues for %s: %w", f.name, err)
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, false, fmt.Errorf("read the issue keys for %s: %w", f.name, err)
	}

	finished := len(keys) == 0
	nextCursor := cursor
	if len(keys) > 0 {
		if _, err := tx.Exec(ctx, f.recompute, keys); err != nil {
			return 0, false, fmt.Errorf("recompute %s for a batch of %d issues: %w", f.name, len(keys), err)
		}
		nextCursor = keys[len(keys)-1]
	}
	if finished && f.last != "" {
		if _, err := tx.Exec(ctx, f.last); err != nil {
			return 0, false, fmt.Errorf("run the last statement of the %s fill: %w", f.name, err)
		}
	}
	if _, err := tx.Exec(ctx, `
		update `+f.table+`
		set cursor = $1,
		    done = $2,
		    completed_at = case when $2 then now() end
	`, nextCursor, finished); err != nil {
		return 0, false, fmt.Errorf("advance the %s fill's cursor: %w", f.name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, false, fmt.Errorf("commit %s %s fill batch: %w", f.article, f.name, err)
	}
	return int64(len(keys)), finished, nil
}
