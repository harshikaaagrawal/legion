package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// IssueSessionsFillBatch is how many rows of events one batch of FillIssueSessions reads when
// Store.IssueSessionsFillRows is zero.
const IssueSessionsFillBatch = 5000

const (
	issueSessionsFillLockRetry       = 10 * time.Millisecond
	issueSessionsFillWaitLogInterval = time.Second
	issueSessionsFillWaitLogLine     = "dispatch: the issue_sessions fill waits for the table lock"
)

// fillIssueSessionsCursorQuery reads the keyset cursor the next batch starts from, and no row once
// the fill has finished (20261204124952). It is a plain select with no `for update`: the batch
// already holds EXCLUSIVE on issue_sessions, which serializes concurrent fill processes and
// triggers on its own, and running it as a statement of its own lets Postgres plan the batch
// statement below with the cursor bound as parameters.
const fillIssueSessionsCursorQuery = `select issue_key, seq from issue_sessions_fill`

// fillIssueSessionsFirstBatchQuery runs the first batch of the fill, when both cursor columns are
// null: it reads the first $1 rows of events with a non-null issue_key in (issue_key, seq) order
// through events_issue_key_seq_key, upserts each session pair's earliest created_at under the
// insert trigger's own guard (`where excluded.first_at < issue_sessions.first_at`), and answers
// the rows written and the last (issue_key, seq) read from the batch (never from the upsert's
// returning, so a batch whose rows are all non-session events or skipped by the guard still
// advances the cursor).
const fillIssueSessionsFirstBatchQuery = `
	with batch as materialized (
		select issue_key, seq, actor, created_at
		  from events
		 where issue_key is not null
		 order by issue_key, seq
		 limit $1
	), ` + fillIssueSessionsBatchTail

// fillIssueSessionsNextBatchQuery runs every batch after the first: it reads the next $3 rows of
// events above ($1, $2) by keyset through events_issue_key_seq_key, upserts each session pair's
// earliest created_at under the insert trigger's own guard, and answers the rows written and the
// last (issue_key, seq) read from the batch.
const fillIssueSessionsNextBatchQuery = `
	with batch as materialized (
		select issue_key, seq, actor, created_at
		  from events
		 where (issue_key, seq) > ($1, $2)
		 order by issue_key, seq
		 limit $3
	), ` + fillIssueSessionsBatchTail

// fillIssueSessionsBatchTail is what the two batch statements share after their batch CTE: it
// groups the batch's session events into pairs, upserts each pair's earliest created_at under the
// insert trigger's own guard, and answers the rows written and the last (issue_key, seq) read from
// the batch.
const fillIssueSessionsBatchTail = `pairs as (
		select issue_key, actor->>'id' as session_id, min(created_at) as first_at
		  from batch
		 where actor->>'kind' = 'session' and actor->>'id' is not null
		 group by issue_key, actor->>'id'
	), filled as (
		insert into issue_sessions (issue_key, session_id, first_at)
		select issue_key, session_id, first_at from pairs
		on conflict (issue_key, session_id) do update
		   set first_at = excluded.first_at
		 where excluded.first_at < issue_sessions.first_at
		returning 1
	), last_row as (
		select issue_key, seq
		  from batch
		 order by issue_key desc, seq desc
		 limit 1
	)
	select (select count(*) from filled),
	       (select issue_key from last_row),
	       (select seq from last_row)
`

// FillIssueSessions fills 20261204124950's issue_sessions for the events stored before
// 20261204124951's triggers went live, and answers how many rows it wrote (dispatch://INFRA-7766,
// R5). Boot runs it after the migrations and before any caller of the two statements that read
// issue_sessions starts (cmd/dispatch/startup_database.go).
//
// Each batch runs in its own committed transaction under WithTransactionTracking, reading at most
// Store.IssueSessionsFillRows rows of events (IssueSessionsFillBatch where zero) by the keyset
// (issue_key, seq) through events_issue_key_seq_key:
//
//   - No lock on events blocks a write: each batch takes `lock table events in access share mode
//     nowait` (conflicting only with ACCESS EXCLUSIVE, which keeps the fill out of a deadlock cycle
//     with a test's truncate of events), then `lock table issue_sessions in exclusive mode nowait`.
//     On SQLSTATE 55P03 (lock_not_available), the batch rolls back, pauses 10 ms on the store's
//     clock (Store.clk) honouring ctx, and tries again.
//   - A write of events waits for at most one batch: a writer touches issue_sessions only in its
//     deferred triggers at commit, taking ROW EXCLUSIVE on issue_sessions. If a batch holds
//     EXCLUSIVE, the writer waits for that batch; when the batch commits, Postgres grants ROW
//     EXCLUSIVE to the waiting writer, so a later batch's nowait fails with 55P03 until the writer
//     commits. Because a batch takes all its table locks with nowait and waits for no lock after
//     them, no wait cycle forms with writers.
//   - A process that boots after the fill has ended locks neither table: FillIssueSessions first
//     reads, on the pool and outside any batch transaction, whether issue_sessions_fill holds its
//     progress row, and returns 0 and nil where it does not. Only 20261204124952 writes that row,
//     once, and only the final batch deletes it, in its own transaction, so an absence a process
//     reads is a migration that owed no fill or a delete that committed, and is final. Without
//     that read every later boot would take EXCLUSIVE on issue_sessions, which every write of
//     events touches, and retry on 55P03 behind an autovacuum or a writer's commit, only to find
//     no progress row.
//   - A process that boots while another fills returns nil only once the whole fill has ended:
//     where it reads the progress row, FillIssueSessions loops until a batch transaction holding
//     the table lock reads no progress row in issue_sessions_fill (either the batch that read no
//     more events and deleted the row, or a later batch that finds it gone). It never returns
//     early because another process holds the lock.
func (s *Store) FillIssueSessions(ctx context.Context) (int64, error) {
	var owed bool
	if err := s.Pool.QueryRow(ctx, `select exists (select from issue_sessions_fill)`).Scan(&owed); err != nil {
		return 0, fmt.Errorf("read whether the issue_sessions fill is owed: %w", err)
	}
	if !owed {
		return 0, nil
	}
	batchSize := s.IssueSessionsFillRows
	if batchSize <= 0 {
		batchSize = IssueSessionsFillBatch
	}
	started := time.Now()
	var written, batches int64
	for {
		batchStart := time.Now()
		rows, finished, retries, err := s.fillIssueSessionsBatch(ctx, batchSize)
		if err != nil {
			return written, err
		}
		written += rows
		if finished {
			if batches > 0 {
				slog.Info("dispatch: issue_sessions fill finished",
					"rows", written, "batches", batches, "retries", retries, "duration", time.Since(started))
			}
			return written, nil
		}
		batches++
		slog.Info("dispatch: issue_sessions fill committed a batch",
			"rows", rows, "written", written, "batches", batches, "retries", retries, "duration", time.Since(batchStart))
	}
}

func (s *Store) fillIssueSessionsBatch(ctx context.Context, batchSize int) (int64, bool, int, error) {
	var retries int
	var lastWaitLog time.Time
	for {
		rows, finished, locked, err := s.tryFillIssueSessionsBatch(ctx, batchSize)
		if err != nil {
			return 0, false, retries, err
		}
		if locked {
			return rows, finished, retries, nil
		}
		retries++
		now := time.Now()
		if retries == 1 || now.Sub(lastWaitLog) >= issueSessionsFillWaitLogInterval {
			lastWaitLog = now
			slog.Info(issueSessionsFillWaitLogLine, "retries", retries)
		}
		if err := s.clk().Sleep(ctx, issueSessionsFillLockRetry); err != nil {
			return 0, false, retries, err
		}
	}
}

func (s *Store) tryFillIssueSessionsBatch(ctx context.Context, batchSize int) (rows int64, finished, locked bool, err error) {
	// A batch is a transaction like any other, so it is marked like any other: nothing it runs
	// may take a second pooled connection while it is open.
	ctx = WithTransactionTracking(ctx)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, false, false, fmt.Errorf("begin an issue_sessions fill batch: %w", err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `lock table events in access share mode nowait`); err != nil {
		if isLockNotAvailable(err) {
			return 0, false, false, nil
		}
		return 0, false, false, fmt.Errorf("lock events for an issue_sessions fill batch: %w", err)
	}
	if _, err := tx.Exec(ctx, `lock table issue_sessions in exclusive mode nowait`); err != nil {
		if isLockNotAvailable(err) {
			return 0, false, false, nil
		}
		return 0, false, false, fmt.Errorf("lock issue_sessions for a fill batch: %w", err)
	}

	var cursorIssueKey *string
	var cursorSeq *int32
	if err := tx.QueryRow(ctx, fillIssueSessionsCursorQuery).Scan(&cursorIssueKey, &cursorSeq); errors.Is(err, pgx.ErrNoRows) {
		return 0, true, true, nil
	} else if err != nil {
		return 0, false, true, fmt.Errorf("read the issue_sessions fill's progress: %w", err)
	}

	var written int64
	var lastIssueKey *string
	var lastSeq *int32
	switch {
	case cursorIssueKey == nil && cursorSeq == nil:
		err = tx.QueryRow(ctx, fillIssueSessionsFirstBatchQuery, batchSize).Scan(&written, &lastIssueKey, &lastSeq)
	case cursorIssueKey != nil && cursorSeq != nil:
		err = tx.QueryRow(ctx, fillIssueSessionsNextBatchQuery, *cursorIssueKey, *cursorSeq, batchSize).Scan(&written, &lastIssueKey, &lastSeq)
	default:
		return 0, false, true, fmt.Errorf("corrupt issue_sessions_fill cursor: issue_key nil=%t, seq nil=%t", cursorIssueKey == nil, cursorSeq == nil)
	}
	if err != nil {
		return 0, false, true, fmt.Errorf("fill a batch of issue_sessions: %w", err)
	}

	if lastIssueKey == nil {
		if _, err := tx.Exec(ctx, `delete from issue_sessions_fill`); err != nil {
			return 0, false, true, fmt.Errorf("finish the issue_sessions fill: %w", err)
		}
	} else if _, err := tx.Exec(ctx, `update issue_sessions_fill set issue_key = $1, seq = $2`, *lastIssueKey, *lastSeq); err != nil {
		return 0, false, true, fmt.Errorf("move the issue_sessions fill's cursor: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, false, true, fmt.Errorf("commit an issue_sessions fill batch: %w", err)
	}
	return written, lastIssueKey == nil, true, nil
}

func isLockNotAvailable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55P03"
}
