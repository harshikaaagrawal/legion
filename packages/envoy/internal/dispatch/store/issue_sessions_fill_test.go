package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/testwait"
)

type issueSessionKey struct {
	issue   string
	session string
}

// Exported test-only aliases and helpers for external store_test tests in this package directory
// (which import events and storetest without creating an import cycle in package store).
type IssueSessionKey = issueSessionKey

func NewIssueSessionKeyForTest(issue, session string) IssueSessionKey {
	return issueSessionKey{issue: issue, session: session}
}

func OpenMigratedTestStoreForTest(t *testing.T, version int) *Store {
	t.Helper()
	return openMigratedTestStore(t, version)
}

func MigrationBeforeIssueSessionsForTest(t *testing.T) int {
	t.Helper()
	return migrationBefore(t, issueSessionsTable)
}

func LatestMigrationVersionForTest() int {
	return latestVersion
}

func ReadIssueSessionsForTest(t *testing.T, ctx context.Context, s *Store) map[IssueSessionKey]time.Time {
	t.Helper()
	return readIssueSessions(t, ctx, s)
}

func ReadMainIssueSessionsForTest(t *testing.T, ctx context.Context, s *Store) map[IssueSessionKey]time.Time {
	t.Helper()
	return readMainIssueSessions(t, ctx, s)
}

func RequireSameIssueSessionsForTest(t *testing.T, what string, got, want map[IssueSessionKey]time.Time) {
	t.Helper()
	requireSameIssueSessions(t, what, got, want)
}

// FakeClockForTest gives s a clocktest.Fake as the clock of the store's own timers (Store.clk,
// s.locking.Clock), the fill's retry pause among them, and returns it: it moves only where the
// test moves it. s must have migrated already, since the runner's pauses would run on it too.
func FakeClockForTest(s *Store) *clocktest.Fake {
	fake := clocktest.New(time.Unix(0, 0).UTC())
	s.locking.Clock = fake
	return fake
}

// FillRetryPauseForTest reads whether the fill has armed its retry pause on fake, a deadline at
// issueSessionsFillLockRetry from the fake's moment, moves the fake to that deadline when move is
// true, so the fill tries its batch again, and answers whether the pause was armed. The reading and
// the move are one hold of the fake's lock (clocktest.Fake.SetWhen), so no timer is armed between
// them, as theRunnersPause reads the runner's.
//
// The fill arms that pause only once a batch's nowait lock has failed with SQLSTATE 55P03 and
// rolled back, holding nothing (fillIssueSessionsBatch), so the armed pause is the fact that the
// fill tried a table lock and could not get it, and reading it is how a test learns of that
// without reading a clock.
func FillRetryPauseForTest(fake *clocktest.Fake, move bool) bool {
	var armed bool
	fake.SetWhen(func(now time.Time, deadlines []time.Time) (time.Time, bool) {
		due := now.Add(issueSessionsFillLockRetry)
		armed = slices.ContainsFunc(deadlines, due.Equal)
		return due, armed && move
	})
	return armed
}

// readIssueSessions reads every row of issue_sessions into a map keyed by (issue_key, session_id).
func readIssueSessions(t *testing.T, ctx context.Context, s *Store) map[issueSessionKey]time.Time {
	t.Helper()
	return readPairs(t, ctx, s, `select issue_key, session_id, first_at from issue_sessions`)
}

// readMainIssueSessions reads main's group-by answer directly from events under legion's
// `sessionWrote` predicate (legion.sessionWrote).
func readMainIssueSessions(t *testing.T, ctx context.Context, s *Store) map[issueSessionKey]time.Time {
	t.Helper()
	return readPairs(t, ctx, s, `
		select issue_key, actor->>'id', min(created_at)
		  from events
		 where issue_key is not null and actor->>'kind' = 'session' and actor->>'id' is not null
		 group by 1, 2
	`)
}

// readPairs reads the (issue_key, session_id, first_at) rows query answers into a map keyed by
// (issue_key, session_id).
func readPairs(t *testing.T, ctx context.Context, s *Store, query string) map[issueSessionKey]time.Time {
	t.Helper()
	rows, err := s.Pool.Query(ctx, query)
	if err != nil {
		t.Fatalf("read (issue_key, session_id, first_at) pairs: %v\n%s", err, query)
	}
	defer rows.Close()
	pairs := map[issueSessionKey]time.Time{}
	for rows.Next() {
		var key issueSessionKey
		var firstAt time.Time
		if err := rows.Scan(&key.issue, &key.session, &firstAt); err != nil {
			t.Fatalf("scan a (issue_key, session_id, first_at) pair: %v\n%s", err, query)
		}
		pairs[key] = firstAt
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate (issue_key, session_id, first_at) pairs: %v\n%s", err, query)
	}
	return pairs
}

func requireSameIssueSessions(t *testing.T, what string, got, want map[issueSessionKey]time.Time) {
	t.Helper()
	if ok, diff := sameIssueSessions(got, want); !ok {
		t.Fatalf("%s: %s", what, diff)
	}
}

// sameIssueSessions reports whether got and want hold the exact same (issue_key, session_id)
// pairs and first_at instants, and describes the first difference when they do not.
func sameIssueSessions(got, want map[issueSessionKey]time.Time) (bool, string) {
	if len(got) != len(want) {
		return false, fmt.Sprintf("got %d pairs %v, want %d pairs %v", len(got), got, len(want), want)
	}
	for k, wantAt := range want {
		gotAt, ok := got[k]
		if !ok {
			return false, fmt.Sprintf("missing pair %+v (want %s)", k, wantAt)
		}
		if !gotAt.Equal(wantAt) {
			return false, fmt.Sprintf("pair %+v first_at = %s, want %s", k, gotAt, wantAt)
		}
	}
	return true, ""
}

func SameIssueSessionsForTest(got, want map[IssueSessionKey]time.Time) (bool, string) {
	return sameIssueSessions(got, want)
}

// waitingBehindHolderQuery matches storetest.WaitForLockWaiters's recursive CTE (storetest cannot
// be imported from package store without cycling).
const waitingBehindHolderQuery = `
	with recursive waiting(pid) as (
		select pid from pg_locks
		where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))
		union
		select blocked.pid from pg_locks blocked, waiting
		where not blocked.granted and waiting.pid = any(pg_blocking_pids(blocked.pid))
	)
`

func waitForLockWaiters(t *testing.T, holder pgx.Tx, want int) int {
	t.Helper()
	return testwait.Until(t, fmt.Sprintf("%d backends to queue behind the held lock (the count last read)", want), func() (int, bool) {
		var count int
		if err := holder.QueryRow(context.Background(), waitingBehindHolderQuery+`select count(*) from waiting`).Scan(&count); err != nil {
			t.Fatalf("inspect database locks: %v", err)
		}
		return count, count >= want
	})
}

func waitForPIDQueuedBehind(t *testing.T, holder pgx.Tx, pid int32) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("backend %d to queue behind the held lock", pid), func() (bool, bool) {
		var queued bool
		if err := holder.QueryRow(context.Background(), waitingBehindHolderQuery+`select exists (select 1 from waiting where pid = $1)`, pid).Scan(&queued); err != nil {
			t.Fatalf("inspect database locks for pid %d: %v", pid, err)
		}
		return queued, queued
	})
}

// TestTheFillResumesAndFinishesOnce seeds pre-trigger events on a database migrated through the
// version before the issue_sessions migrations, migrates to head, stops the fill after its first
// batch, checks the persisted cursor, resumes with FillIssueSessions to completion, verifies
// issue_sessions equals main's group by over events, and verifies a second run finds no progress
// row and writes nothing.
func TestTheFillResumesAndFinishesOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := openMigratedTestStore(t, migrationBefore(t, issueSessionsTable))

	if _, err := database.Pool.Exec(ctx, `insert into projects (key, name, default_assignee) values ('FILL', 'Fill', 'alice')`); err != nil {
		t.Fatalf("seed project: %v", err)
	}
	for i, key := range []string{"FILL-1", "FILL-2", "FILL-3"} {
		if _, err := database.Pool.Exec(ctx, `
			insert into issues (key, project_key, number, title, created_by, rank)
			values ($1, 'FILL', $2, $1, '{"kind":"user","id":"alice"}', $3)
		`, key, i+1, key); err != nil {
			t.Fatalf("seed issue %s: %v", key, err)
		}
	}

	base := time.Date(2026, 10, 1, 9, 0, 0, 0, time.UTC)
	at := func(mins int) time.Time { return base.Add(time.Duration(mins) * time.Minute) }

	// Seed pre-trigger events spanning several issues and batches (at batch size 3):
	//   - FILL-1 seq 1..4: batch 1 takes (FILL-1, 1..3); (FILL-1, 4) falls in batch 2 and carries an
	//     earlier created_at for ses_a than seq 1, exercising the upsert guard across batches.
	//   - FILL-2 seq 1..3: all non-session events, so a batch that writes 0 rows still advances.
	//   - FILL-3 seq 1..3: session with empty id '', session with missing id (ignored), normal session.
	//   - One project event with null issue_key (ignored by the fill).
	type seedEvent struct {
		issueKey   *string
		projectKey *string
		seq        int
		actor      string
		createdAt  time.Time
	}
	str := func(v string) *string { return &v }
	events := []seedEvent{
		{issueKey: str("FILL-1"), seq: 1, actor: `{"kind":"session","id":"ses_a"}`, createdAt: at(30)},
		{issueKey: str("FILL-1"), seq: 2, actor: `{"kind":"session","id":"ses_b"}`, createdAt: at(20)},
		{issueKey: str("FILL-1"), seq: 3, actor: `{"kind":"user","id":"alice"}`, createdAt: at(10)},
		{issueKey: str("FILL-1"), seq: 4, actor: `{"kind":"session","id":"ses_a"}`, createdAt: at(15)},
		{issueKey: str("FILL-2"), seq: 1, actor: `{"kind":"user","id":"alice"}`, createdAt: at(40)},
		{issueKey: str("FILL-2"), seq: 2, actor: `{"kind":"user","id":"bob"}`, createdAt: at(41)},
		{issueKey: str("FILL-2"), seq: 3, actor: `{"kind":"user","id":"carol"}`, createdAt: at(42)},
		{issueKey: str("FILL-3"), seq: 1, actor: `{"kind":"session","id":""}`, createdAt: at(50)},
		{issueKey: str("FILL-3"), seq: 2, actor: `{"kind":"session"}`, createdAt: at(51)},
		{issueKey: str("FILL-3"), seq: 3, actor: `{"kind":"session","id":"ses_c"}`, createdAt: at(52)},
		{projectKey: str("FILL"), seq: 1, actor: `{"kind":"session","id":"ses_proj"}`, createdAt: at(5)},
	}
	for i, ev := range events {
		if _, err := database.Pool.Exec(ctx, `
			insert into events (issue_key, project_key, seq, type, actor, payload, notify, created_at)
			values ($1, $2, $3, 'comment.created', $4::jsonb, '{}', false, $5)
		`, ev.issueKey, ev.projectKey, ev.seq, ev.actor, ev.createdAt); err != nil {
			t.Fatalf("seed event %d: %v", i, err)
		}
	}

	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("migrate to head: %v", err)
	}

	// Before the fill, issue_sessions is empty and issue_sessions_fill holds one unstarted row.
	if got := readIssueSessions(t, ctx, database); len(got) != 0 {
		t.Fatalf("issue_sessions before fill = %v, want empty", got)
	}
	var cursorIssue *string
	var cursorSeq *int32
	if err := database.Pool.QueryRow(ctx, `select issue_key, seq from issue_sessions_fill`).Scan(&cursorIssue, &cursorSeq); err != nil {
		t.Fatalf("read initial progress row: %v", err)
	}
	if cursorIssue != nil || cursorSeq != nil {
		t.Fatalf("initial cursor = (%v, %v), want (nil, nil)", cursorIssue, cursorSeq)
	}

	database.IssueSessionsFillRows = 3

	// Stop after the first batch by running one batch directly and observing the persisted cursor.
	firstRows, firstFinished, _, err := database.fillIssueSessionsBatch(ctx, database.IssueSessionsFillRows)
	if err != nil {
		t.Fatalf("first fill batch: %v", err)
	}
	if firstFinished {
		t.Fatal("first fill batch finished unexpectedly with more events remaining")
	}
	if firstRows != 2 {
		t.Fatalf("first fill batch wrote %d rows, want 2 (ses_a and ses_b on FILL-1)", firstRows)
	}
	if err := database.Pool.QueryRow(ctx, `select issue_key, seq from issue_sessions_fill`).Scan(&cursorIssue, &cursorSeq); err != nil {
		t.Fatalf("read cursor after first batch: %v", err)
	}
	if cursorIssue == nil || *cursorIssue != "FILL-1" || cursorSeq == nil || *cursorSeq != 3 {
		t.Fatalf("cursor after first batch = (%v, %v), want (FILL-1, 3)", cursorIssue, cursorSeq)
	}
	partial := readIssueSessions(t, ctx, database)
	if got := partial[issueSessionKey{"FILL-1", "ses_a"}]; !got.Equal(at(30)) {
		t.Fatalf("after batch 1, (FILL-1, ses_a) first_at = %s, want %s before batch 2 lowers it", got, at(30))
	}

	// Resume from the persisted cursor and finish the fill.
	resumedRows, err := database.FillIssueSessions(ctx)
	if err != nil {
		t.Fatalf("resume FillIssueSessions: %v", err)
	}
	// Batch 2 lowers (FILL-1, ses_a) to at(15) (1 row), batch 3 reads FILL-2/FILL-3 (1 row: ses '' on FILL-3),
	// batch 4 reads remaining FILL-3 (1 row: ses_c on FILL-3) -> 3 rows written after batch 1.
	if resumedRows != 3 {
		t.Fatalf("resumed FillIssueSessions wrote %d rows, want 3", resumedRows)
	}

	var owed int
	if err := database.Pool.QueryRow(ctx, `select count(*) from issue_sessions_fill`).Scan(&owed); err != nil {
		t.Fatalf("count progress rows after fill: %v", err)
	}
	if owed != 0 {
		t.Fatalf("issue_sessions_fill holds %d rows after fill, want 0", owed)
	}

	want := readMainIssueSessions(t, ctx, database)
	if len(want) != 4 {
		t.Fatalf("main group-by expected 4 pairs, got %d: %v", len(want), want)
	}
	requireSameIssueSessions(t, "issue_sessions after resumed fill", readIssueSessions(t, ctx, database), want)

	// A second run finds no progress row and writes nothing.
	again, err := database.FillIssueSessions(ctx)
	if err != nil {
		t.Fatalf("second FillIssueSessions: %v", err)
	}
	if again != 0 {
		t.Fatalf("second FillIssueSessions wrote %d rows, want 0", again)
	}
	requireSameIssueSessions(t, "issue_sessions after second fill", readIssueSessions(t, ctx, database), want)
}

// TestAFinishedFillTakesNoLockOnIssueSessions holds a boot after the fill to taking no table
// lock: on a database whose fill has ended, FillIssueSessions returns 0 and nil while a helper
// transaction holds issue_sessions in ACCESS EXCLUSIVE mode, because it reads the committed
// absence of the progress row before it locks anything.
//
// The call runs on a goroutine of its own, on a store whose own timers run on a fake clock that
// nothing moves, and the test waits (testwait.Until) for the first of three facts: the call
// returned; the fill armed its retry pause, which it does only once a batch's nowait lock failed
// with 55P03 behind the helper (FillRetryPauseForTest); or a backend of the store waits on the
// helper's backend (pg_blocking_pids), as a fill that took a table lock without nowait would. The
// ended database must have returned (0, nil) with no pause armed and no backend waiting on the
// helper; a fill that took either lock path fails the test naming it. No verdict reads a clock.
//
// Negative control: a database that still owes its fill (its progress row present), under the
// same held lock, takes a lock path (it arms its retry pause, or waits on the helper) and has not
// returned; once the test cancels the call's context, the call returns context canceled.
func TestAFinishedFillTakesNoLockOnIssueSessions(t *testing.T) {
	t.Parallel()
	ctx := testwait.Context(t)

	// owing answers a database given one session event before the issue_sessions migrations and
	// then migrated to head, so its progress row is present and its fill owed.
	owing := func(t *testing.T) *Store {
		t.Helper()
		db := openMigratedTestStore(t, migrationBefore(t, issueSessionsTable))
		if _, err := db.Pool.Exec(ctx, `
			insert into projects (key, name, default_assignee) values ('END', 'End', 'alice');
			insert into issues (key, project_key, number, title, created_by, rank)
			values ('END-1', 'END', 1, 'END-1', '{"kind":"user","id":"alice"}', 'a');
			insert into events (issue_key, seq, type, actor, payload, notify, created_at)
			values ('END-1', 1, 'comment.created', '{"kind":"session","id":"ses_1"}'::jsonb, '{}', false, '2026-10-01 09:00:00+00');
		`); err != nil {
			t.Fatalf("seed a pre-trigger session event: %v", err)
		}
		if err := db.Migrate(ctx); err != nil {
			t.Fatalf("migrate to head: %v", err)
		}
		return db
	}

	// fillResult is what one call of FillIssueSessions returned.
	type fillResult struct {
		rows int64
		err  error
	}

	// heldFill is one reading of a FillIssueSessions beside the held lock: whether the call has
	// returned, and what it returned; whether the fill has armed its retry pause; and the
	// backends of the store that wait on the helper's backend.
	type heldFill struct {
		returned bool
		result   fillResult
		paused   bool
		waiting  []int32
	}

	// fillBesideHeldLock holds issue_sessions in ACCESS EXCLUSIVE mode in a helper transaction
	// until t ends, gives db a fake clock that nothing moves, starts FillIssueSessions on db on a
	// goroutine of its own under a context the test cancels, and waits for the first reading in
	// which the call returned, the fill armed its retry pause, or a backend of the store waits on
	// the helper's backend. It answers that reading, the cancel of the call's context, and the
	// channel the call's result comes on (empty where the reading took it).
	fillBesideHeldLock := func(t *testing.T, db *Store) (heldFill, context.CancelFunc, <-chan fillResult) {
		t.Helper()
		holder, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin the helper transaction: %v", err)
		}
		t.Cleanup(func() { _ = holder.Rollback(context.Background()) })
		if _, err := holder.Exec(ctx, `lock table issue_sessions in access exclusive mode`); err != nil {
			t.Fatalf("hold issue_sessions in access exclusive mode: %v", err)
		}
		var holderPID int32
		if err := holder.QueryRow(ctx, `select pg_backend_pid()`).Scan(&holderPID); err != nil {
			t.Fatalf("read the helper's backend: %v", err)
		}

		fake := FakeClockForTest(db)
		fillCtx, cancel := context.WithCancel(ctx)
		done := make(chan fillResult, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			rows, err := db.FillIssueSessions(fillCtx)
			done <- fillResult{rows: rows, err: err}
		})
		// Registered after the helper's rollback, so it runs first: the call's context ends, the
		// call returns, and only then does the helper let its lock go.
		t.Cleanup(func() {
			cancel()
			wg.Wait()
		})

		reading := testwait.Until(t, "FillIssueSessions beside the held lock of issue_sessions to return, to arm its retry pause (a batch's nowait lock failed with 55P03), or to wait on the helper's backend", func() (heldFill, bool) {
			var r heldFill
			select {
			case r.result = <-done:
				r.returned = true
			default:
			}
			r.paused = FillRetryPauseForTest(fake, false)
			if err := db.Pool.QueryRow(ctx, `
				select coalesce(array_agg(pid order by pid), '{}')
				  from pg_stat_activity
				 where datname = current_database() and $1 = any(pg_blocking_pids(pid))
			`, holderPID).Scan(&r.waiting); err != nil {
				t.Fatalf("read the backends that wait on the helper's backend %d: %v", holderPID, err)
			}
			return r, r.returned || r.paused || len(r.waiting) > 0
		})
		return reading, cancel, done
	}

	ended := owing(t)
	if rows, err := ended.FillIssueSessions(ctx); err != nil || rows != 1 {
		t.Fatalf("the fill to its end = (%d, %v), want (1, nil)", rows, err)
	}
	reading, _, _ := fillBesideHeldLock(t, ended)
	switch {
	case reading.paused:
		t.Fatalf("FillIssueSessions after the fill ended armed its retry pause beside a held lock of issue_sessions: a batch tried a table lock (nowait, 55P03) where the fill should lock nothing; reading %+v", reading)
	case len(reading.waiting) > 0:
		t.Fatalf("backends %v of the store wait on the helper that holds issue_sessions: FillIssueSessions after the fill ended waits for a table lock where it should lock nothing; reading %+v", reading.waiting, reading)
	case !reading.returned || reading.result.err != nil || reading.result.rows != 0:
		t.Fatalf("FillIssueSessions after the fill ended, beside a held lock of issue_sessions = %+v, want (0, nil)", reading)
	}

	// Negative control: the fill still owed takes the table lock it cannot get.
	reading, cancel, done := fillBesideHeldLock(t, owing(t))
	if reading.returned || (!reading.paused && len(reading.waiting) == 0) {
		t.Fatalf("control: FillIssueSessions on a database that owes its fill, beside a held lock of issue_sessions = %+v, want its retry pause armed or a backend waiting on the helper, and no return", reading)
	}
	cancel()
	result := testwait.Receive(t, "control: FillIssueSessions to return once its context is cancelled", done)
	if !errors.Is(result.err, context.Canceled) {
		t.Fatalf("control: FillIssueSessions on a database that owes its fill, after its context was cancelled = (%d, %v), want context canceled", result.rows, result.err)
	}
	t.Logf("negative control failed as required (the fill still owed): it took a lock path (%+v) and returned %v once its context was cancelled", reading, result.err)
}

// TestTheFillAndAConcurrentEventUpdateKeepTheUpdatedFirstTime verifies both interleavings between
// store.FillIssueSessions and a concurrent UPDATE of a pair's only event from 09:00 to 10:00:
//
//   - Order (i): the update (with events_issue_sessions_updated set immediate) holds its ROW
//     EXCLUSIVE lock on issue_sessions while a fill batch's nowait fails with 55P03 and retries;
//     once the update commits, the fill runs and leaves 10:00. The fill's retry pause runs on the
//     store's fake clock: the armed pause is the fact that the fill has tried the lock and not
//     finished while the update is open, and the test moves the clock past it once the update
//     commits.
//   - Order (ii): a fill batch stalls after its work and before its commit (a helper holds
//     issue_sessions_fill for update) while the update's trigger waits for it; once the batch
//     commits, the update's trigger recomputes 10:00.
//
// Negative control: running the batch statement with no table lock in order (i) reads 09:00 under
// its snapshot, blocks on the pair's row that the update locked, and once the update commits
// overwrites 10:00 with 09:00, failing the comparison against main's group by.
func TestTheFillAndAConcurrentEventUpdateKeepTheUpdatedFirstTime(t *testing.T) {
	t.Parallel()
	t0900 := time.Date(2026, 10, 1, 9, 0, 0, 0, time.UTC)
	t1000 := time.Date(2026, 10, 1, 10, 0, 0, 0, time.UTC)
	pair := issueSessionKey{issue: "UPD-1", session: "ses_1"}

	seedPreTrigger := func(t *testing.T) *Store {
		t.Helper()
		ctx := testwait.Context(t)
		db := openMigratedTestStore(t, migrationBefore(t, issueSessionsTable))
		if _, err := db.Pool.Exec(ctx, `
			insert into projects (key, name, default_assignee) values ('UPD', 'Upd', 'alice');
			insert into issues (key, project_key, number, title, created_by, rank)
			values ('UPD-1', 'UPD', 1, 'UPD-1', '{"kind":"user","id":"alice"}', 'a');
		`); err != nil {
			t.Fatalf("seed project/issue: %v", err)
		}
		if _, err := db.Pool.Exec(ctx, `
			insert into events (issue_key, seq, type, actor, payload, notify, created_at)
			values ('UPD-1', 1, 'comment.created', '{"kind":"session","id":"ses_1"}'::jsonb, '{}', false, $1)
		`, t0900); err != nil {
			t.Fatalf("seed pre-trigger event: %v", err)
		}
		if err := db.Migrate(ctx); err != nil {
			t.Fatalf("migrate to head: %v", err)
		}
		db.IssueSessionsFillRows = 2
		return db
	}

	t.Run("order_i_update_holds_row_exclusive_while_fill_retries", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := seedPreTrigger(t)

		updater, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin updater: %v", err)
		}
		defer updater.Rollback(context.Background())
		if _, err := updater.Exec(ctx, `set constraints events_issue_sessions_updated immediate`); err != nil {
			t.Fatalf("set constraints immediate: %v", err)
		}
		if _, err := updater.Exec(ctx, `update events set created_at = $1 where issue_key = 'UPD-1' and seq = 1`, t1000); err != nil {
			t.Fatalf("update event to 10:00: %v", err)
		}

		// While updater holds ROW EXCLUSIVE on issue_sessions, a fill batch's nowait fails (55P03).
		_, _, locked, err := db.tryFillIssueSessionsBatch(ctx, db.IssueSessionsFillRows)
		if err != nil {
			t.Fatalf("tryFillIssueSessionsBatch while updater open: %v", err)
		}
		if locked {
			t.Fatal("tryFillIssueSessionsBatch acquired table lock while updater held ROW EXCLUSIVE")
		}

		// Start the real FillIssueSessions in the background, its retry pause on the store's fake
		// clock: it retries on 55P03 while updater holds the lock and runs once updater commits and
		// the test moves the clock past its pause.
		fake := FakeClockForTest(db)
		fillCtx, cancelFill := context.WithCancel(ctx)
		fillDone := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := db.FillIssueSessions(fillCtx)
			fillDone <- err
		})
		defer wg.Wait()
		// Deferred after wg.Wait, so it runs first: after a failure nothing moves the clock again,
		// and the cancel ends the fill's pause.
		defer cancelFill()

		// Confirm FillIssueSessions has not finished while updater is still open: it tried the lock
		// behind updater's ROW EXCLUSIVE, got 55P03 and armed its retry pause.
		var fillErr error
		finished := false
		testwait.Until(t, "FillIssueSessions to arm its retry pause behind updater's ROW EXCLUSIVE (a batch's nowait failed with 55P03), or to return", func() (string, bool) {
			select {
			case fillErr = <-fillDone:
				finished = true
				return "FillIssueSessions returned", true
			default:
			}
			if FillRetryPauseForTest(fake, false) {
				return "the fill armed its retry pause", true
			}
			return "the fill has neither returned nor armed its retry pause", false
		})
		if finished {
			t.Fatalf("FillIssueSessions finished before updater committed: err=%v", fillErr)
		}

		if err := updater.Commit(ctx); err != nil {
			t.Fatalf("commit updater: %v", err)
		}
		testwait.Until(t, "FillIssueSessions after updater commit, the test moving the store's clock past the fill's armed retry pause at each poll", func() (string, bool) {
			select {
			case fillErr = <-fillDone:
				return "FillIssueSessions returned", true
			default:
			}
			if FillRetryPauseForTest(fake, true) {
				return "moved the store's clock past the fill's retry pause; FillIssueSessions has not returned", false
			}
			return "FillIssueSessions has not returned, and the fill has armed no retry pause", false
		})
		if fillErr != nil {
			t.Fatalf("FillIssueSessions: %v", fillErr)
		}

		got := readIssueSessions(t, ctx, db)
		want := readMainIssueSessions(t, ctx, db)
		requireSameIssueSessions(t, "order (i) after fill", got, want)
		if !got[pair].Equal(t1000) {
			t.Fatalf("order (i): first_at = %s, want %s", got[pair], t1000)
		}
	})

	t.Run("order_ii_batch_stalls_before_commit_while_update_trigger_waits", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := seedPreTrigger(t)

		// Hold the progress row for update so batch 1 stalls at its cursor update after doing its
		// upsert work and before committing.
		holder, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin holder: %v", err)
		}
		defer holder.Rollback(context.Background())
		var dummyIssue *string
		var dummySeq *int32
		if err := holder.QueryRow(ctx, `select issue_key, seq from issue_sessions_fill for update`).Scan(&dummyIssue, &dummySeq); err != nil {
			t.Fatalf("lock progress row: %v", err)
		}

		fillDone := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := db.FillIssueSessions(ctx)
			fillDone <- err
		})
		defer wg.Wait()

		waitForLockWaiters(t, holder, 1)

		updater, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin updater: %v", err)
		}
		defer updater.Rollback(context.Background())
		var updaterPID int32
		if err := updater.QueryRow(ctx, `select pg_backend_pid()`).Scan(&updaterPID); err != nil {
			t.Fatalf("updater pid: %v", err)
		}
		if _, err := updater.Exec(ctx, `set constraints events_issue_sessions_updated immediate`); err != nil {
			t.Fatalf("set constraints immediate: %v", err)
		}

		updateDone := make(chan error, 1)
		wg.Go(func() {
			_, err := updater.Exec(ctx, `update events set created_at = $1 where issue_key = 'UPD-1' and seq = 1`, t1000)
			updateDone <- err
		})

		waitForLockWaiters(t, holder, 2)
		waitForPIDQueuedBehind(t, holder, updaterPID)

		// Release the progress row so batch 1 commits and releases EXCLUSIVE on issue_sessions.
		if err := holder.Rollback(ctx); err != nil {
			t.Fatalf("release progress row: %v", err)
		}
		if err := testwait.Receive(t, "updater after batch 1 commit", updateDone); err != nil {
			t.Fatalf("update event to 10:00: %v", err)
		}
		if err := updater.Commit(ctx); err != nil {
			t.Fatalf("commit updater: %v", err)
		}
		if err := testwait.Receive(t, "FillIssueSessions completion", fillDone); err != nil {
			t.Fatalf("FillIssueSessions: %v", err)
		}

		got := readIssueSessions(t, ctx, db)
		want := readMainIssueSessions(t, ctx, db)
		requireSameIssueSessions(t, "order (ii) after fill", got, want)
		if !got[pair].Equal(t1000) {
			t.Fatalf("order (ii): first_at = %s, want %s", got[pair], t1000)
		}
	})

	t.Run("control_batch_without_table_lock_overwrites_1000_with_0900", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := seedPreTrigger(t)

		updater, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin updater: %v", err)
		}
		defer updater.Rollback(context.Background())
		if _, err := updater.Exec(ctx, `set constraints events_issue_sessions_updated immediate`); err != nil {
			t.Fatalf("set constraints immediate: %v", err)
		}
		if _, err := updater.Exec(ctx, `update events set created_at = $1 where issue_key = 'UPD-1' and seq = 1`, t1000); err != nil {
			t.Fatalf("update event to 10:00: %v", err)
		}

		// Negative control: run the batch statement with no EXCLUSIVE table lock on issue_sessions.
		// Its snapshot sees 09:00 from events, blocks on the pair's row that updater locked, and
		// once updater commits writes 09:00 over 10:00.
		ctrlTx, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin control batch: %v", err)
		}
		defer ctrlTx.Rollback(context.Background())
		ctrlDone := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			var written int64
			var lastIssue *string
			var lastSeq *int32
			err := ctrlTx.QueryRow(ctx, fillIssueSessionsFirstBatchQuery, db.IssueSessionsFillRows).Scan(&written, &lastIssue, &lastSeq)
			ctrlDone <- err
		})
		defer wg.Wait()

		waitForLockWaiters(t, updater, 1)

		if err := updater.Commit(ctx); err != nil {
			t.Fatalf("commit updater: %v", err)
		}
		if err := testwait.Receive(t, "control batch statement", ctrlDone); err != nil {
			t.Fatalf("control batch query: %v", err)
		}
		if err := ctrlTx.Commit(ctx); err != nil {
			t.Fatalf("commit control batch: %v", err)
		}

		got := readIssueSessions(t, ctx, db)
		want := readMainIssueSessions(t, ctx, db)
		ok, diff := sameIssueSessions(got, want)
		if ok {
			t.Fatalf("control without table lock unexpectedly matched main's group by (%v); expected stale 09:00 to overwrite 10:00", got)
		}
		if !got[pair].Equal(t0900) || !want[pair].Equal(t1000) {
			t.Fatalf("control got %s want %s; expected control to leave 09:00 against main's 10:00", got[pair], want[pair])
		}
		t.Logf("negative control failed as required (no table lock on batch): %s", diff)
	})
}

// TestTheTriggersWaitForAFillBatch verifies:
//
//   - (i) while a fill batch holds its locks (ACCESS SHARE on events, EXCLUSIVE on issue_sessions),
//     an insert, an update and a delete of a session event each wait at their trigger for
//     RowExclusiveLock on issue_sessions, and a truncate of events waits for AccessExclusiveLock on
//     events before its trigger runs; verified from pg_locks (relation::regclass, mode, not granted)
//     beside waitForLockWaiters.
//   - (ii) while a writer's trigger waits for a batch, and while a writer's trigger holds its lock,
//     a second batch's `lock table issue_sessions in exclusive mode nowait` fails with 55P03.
//   - (iii) reads of issue_sessions (ACCESS SHARE) run while a batch holds EXCLUSIVE.
//
// Negative control: a batch taking issue_sessions in ROW EXCLUSIVE mode lets the insert, update
// and delete triggers run beside it without waiting.
func TestTheTriggersWaitForAFillBatch(t *testing.T) {
	t.Parallel()
	t0900 := time.Date(2026, 10, 1, 9, 0, 0, 0, time.UTC)
	t0905 := t0900.Add(5 * time.Minute)
	t0910 := t0900.Add(10 * time.Minute)

	seedPreTrigger := func(t *testing.T) *Store {
		t.Helper()
		ctx := testwait.Context(t)
		db := openMigratedTestStore(t, migrationBefore(t, issueSessionsTable))
		if _, err := db.Pool.Exec(ctx, `
			insert into projects (key, name, default_assignee) values ('TRG', 'Trig', 'alice');
			insert into issues (key, project_key, number, title, created_by, rank)
			values ('TRG-1', 'TRG', 1, 'TRG-1', '{"kind":"user","id":"alice"}', 'a');
		`); err != nil {
			t.Fatalf("seed project/issue: %v", err)
		}
		if _, err := db.Pool.Exec(ctx, `
			insert into events (issue_key, seq, type, actor, payload, notify, created_at) values
				('TRG-1', 1, 'comment.created', '{"kind":"session","id":"ses_1"}'::jsonb, '{}', false, $1),
				('TRG-1', 2, 'comment.created', '{"kind":"session","id":"ses_2"}'::jsonb, '{}', false, $2)
		`, t0900, t0905); err != nil {
			t.Fatalf("seed pre-trigger events: %v", err)
		}
		if err := db.Migrate(ctx); err != nil {
			t.Fatalf("migrate to head: %v", err)
		}
		db.IssueSessionsFillRows = 1
		return db
	}

	readWaitingLock := func(t *testing.T, tx pgx.Tx, pid int32) (rel, mode string) {
		t.Helper()
		if err := tx.QueryRow(context.Background(), `
			select relation::regclass::text, mode
			  from pg_locks
			 where pid = $1 and not granted and relation is not null
			 limit 1
		`, pid).Scan(&rel, &mode); err != nil {
			t.Fatalf("read waiting pg_locks row for pid %d: %v", pid, err)
		}
		return rel, mode
	}

	assertNowaitRefused := func(t *testing.T, ctx context.Context, db *Store, why string) {
		t.Helper()
		probe, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin 55P03 probe (%s): %v", why, err)
		}
		defer probe.Rollback(context.Background())
		_, err = probe.Exec(ctx, `lock table issue_sessions in exclusive mode nowait`)
		if !isLockNotAvailable(err) {
			t.Fatalf("lock table issue_sessions exclusive nowait (%s) = %v, want SQLSTATE 55P03", why, err)
		}
	}

	t.Run("triggers_wait_for_batch_reads_run_and_nowait_refuses", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := seedPreTrigger(t)

		// Stall batch 1 of the real FillIssueSessions by holding issue_sessions_fill for update.
		holder, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin holder: %v", err)
		}
		defer holder.Rollback(context.Background())
		var dummyIssue *string
		var dummySeq *int32
		if err := holder.QueryRow(ctx, `select issue_key, seq from issue_sessions_fill for update`).Scan(&dummyIssue, &dummySeq); err != nil {
			t.Fatalf("lock progress row: %v", err)
		}

		fillDone := make(chan error, 1)
		var fillWG sync.WaitGroup
		fillWG.Go(func() {
			_, err := db.FillIssueSessions(ctx)
			fillDone <- err
		})
		defer fillWG.Wait()

		// Wait for batch 1 to take ACCESS SHARE on events and EXCLUSIVE on issue_sessions and stall
		// on holder's row lock on issue_sessions_fill.
		waitForLockWaiters(t, holder, 1)

		// (iii) Reads of issue_sessions (ACCESS SHARE) run while the batch holds EXCLUSIVE.
		if _, err := db.Pool.Exec(ctx, `select count(*) from issue_sessions`); err != nil {
			t.Fatalf("ACCESS SHARE read of issue_sessions while batch holds EXCLUSIVE: %v", err)
		}

		// (i) Each trigger waits for the expected relation and lock mode.
		cases := []struct {
			name     string
			setupSQL string
			stmtSQL  string
			args     []any
			wantRel  string
			wantMode string
			keepOpen bool
		}{
			{
				name:     "update_trigger",
				setupSQL: `set constraints events_issue_sessions_updated immediate`,
				stmtSQL:  `update events set created_at = $1 where issue_key = 'TRG-1' and seq = 1`,
				args:     []any{t0910},
				wantRel:  "issue_sessions",
				wantMode: "RowExclusiveLock",
			},
			{
				name:     "delete_trigger",
				setupSQL: `set constraints events_issue_sessions_deleted immediate`,
				stmtSQL:  `delete from events where issue_key = 'TRG-1' and seq = 2`,
				wantRel:  "issue_sessions",
				wantMode: "RowExclusiveLock",
			},
			{
				name:     "truncate_events",
				stmtSQL:  `truncate events`,
				wantRel:  "events",
				wantMode: "AccessExclusiveLock",
			},
			{
				name:     "insert_trigger",
				setupSQL: `set constraints events_issue_sessions_inserted immediate`,
				stmtSQL:  `insert into events (issue_key, seq, type, actor, payload, notify, created_at) values ('TRG-1', 3, 'comment.created', '{"kind":"session","id":"ses_3"}'::jsonb, '{}', false, $1)`,
				args:     []any{t0910},
				wantRel:  "issue_sessions",
				wantMode: "RowExclusiveLock",
				keepOpen: true,
			},
		}

		var keptWriter pgx.Tx
		var keptDone chan error
		var keptWG sync.WaitGroup
		defer func() {
			if keptWriter != nil {
				_ = keptWriter.Rollback(context.Background())
			}
			keptWG.Wait()
		}()

		for _, tc := range cases {
			wCtx, wCancel := context.WithCancel(ctx)
			wTx, err := db.Pool.Begin(wCtx)
			if err != nil {
				wCancel()
				t.Fatalf("%s: begin: %v", tc.name, err)
			}
			var wPID int32
			if err := wTx.QueryRow(wCtx, `select pg_backend_pid()`).Scan(&wPID); err != nil {
				_ = wTx.Rollback(context.Background())
				wCancel()
				t.Fatalf("%s: pid: %v", tc.name, err)
			}
			if tc.setupSQL != "" {
				if _, err := wTx.Exec(wCtx, tc.setupSQL); err != nil {
					_ = wTx.Rollback(context.Background())
					wCancel()
					t.Fatalf("%s: setup: %v", tc.name, err)
				}
			}
			done := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Go(func() {
				_, err := wTx.Exec(wCtx, tc.stmtSQL, tc.args...)
				done <- err
			})

			waitForLockWaiters(t, holder, 2)
			waitForPIDQueuedBehind(t, holder, wPID)
			gotRel, gotMode := readWaitingLock(t, holder, wPID)
			if gotRel != tc.wantRel || gotMode != tc.wantMode {
				wCancel()
				wg.Wait()
				_ = wTx.Rollback(context.Background())
				t.Fatalf("%s: waiting lock = (%s, %s), want (%s, %s)", tc.name, gotRel, gotMode, tc.wantRel, tc.wantMode)
			}

			if tc.keepOpen {
				// (ii) While a writer's trigger waits for batch 1, a second batch's nowait fails with 55P03.
				assertNowaitRefused(t, ctx, db, "while writer waits for batch 1")
				keptWriter = wTx
				keptDone = done
				keptWG.Go(func() {
					wg.Wait()
					wCancel()
				})
				break
			}

			// Cancel and roll back this waiter before moving to the next case.
			wCancel()
			<-done
			wg.Wait()
			_ = wTx.Rollback(context.Background())
			testwait.Until(t, tc.name+" waiter to clear", func() (int, bool) {
				var count int
				if err := holder.QueryRow(context.Background(), waitingBehindHolderQuery+`select count(*) from waiting`).Scan(&count); err != nil {
					t.Fatalf("count waiters after cancel: %v", err)
				}
				return count, count == 1
			})
		}

		// Release batch 1: batch 1 commits and Postgres grants ROW EXCLUSIVE to the waiting insert
		// writer, whose statement now completes while its transaction stays open.
		if err := holder.Rollback(ctx); err != nil {
			t.Fatalf("release holder: %v", err)
		}
		if err := testwait.Receive(t, "insert writer after batch 1 commits", keptDone); err != nil {
			t.Fatalf("insert writer after batch 1 commits: %v", err)
		}

		// (ii) While the writer's trigger holds ROW EXCLUSIVE on issue_sessions, a second batch's
		// `lock table issue_sessions in exclusive mode nowait` fails with 55P03.
		assertNowaitRefused(t, ctx, db, "while writer holds ROW EXCLUSIVE after batch 1")

		if err := keptWriter.Commit(ctx); err != nil {
			t.Fatalf("commit insert writer: %v", err)
		}
		keptWriter = nil

		if err := testwait.Receive(t, "FillIssueSessions completion", fillDone); err != nil {
			t.Fatalf("FillIssueSessions: %v", err)
		}
		requireSameIssueSessions(t, "after triggers and fill", readIssueSessions(t, ctx, db), readMainIssueSessions(t, ctx, db))
	})

	t.Run("control_row_exclusive_batch_lets_triggers_run_beside_it", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := seedPreTrigger(t)

		// Negative control: a batch taking ROW EXCLUSIVE instead of EXCLUSIVE on issue_sessions
		// does NOT block the insert, update or delete triggers, letting all three run beside it.
		ctrlBatch, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin control batch: %v", err)
		}
		defer ctrlBatch.Rollback(context.Background())
		if _, err := ctrlBatch.Exec(ctx, `lock table issue_sessions in row exclusive mode nowait`); err != nil {
			t.Fatalf("control batch row exclusive lock: %v", err)
		}

		runBeside := func(name, setupSQL, stmtSQL string, args ...any) {
			t.Helper()
			tx, err := db.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("control %s begin: %v", name, err)
			}
			defer tx.Rollback(context.Background())
			if _, err := tx.Exec(ctx, `set local lock_timeout = '200ms'`); err != nil {
				t.Fatalf("control %s lock_timeout: %v", name, err)
			}
			if _, err := tx.Exec(ctx, setupSQL); err != nil {
				t.Fatalf("control %s setup: %v", name, err)
			}
			if _, err := tx.Exec(ctx, stmtSQL, args...); err != nil {
				t.Fatalf("control %s unexpectedly waited or failed beside ROW EXCLUSIVE batch: %v", name, err)
			}
		}

		runBeside("insert", `set constraints events_issue_sessions_inserted immediate`,
			`insert into events (issue_key, seq, type, actor, payload, notify, created_at) values ('TRG-1', 3, 'comment.created', '{"kind":"session","id":"ses_3"}'::jsonb, '{}', false, $1)`, t0910)
		runBeside("update", `set constraints events_issue_sessions_updated immediate`,
			`update events set created_at = $1 where issue_key = 'TRG-1' and seq = 1`, t0910)
		runBeside("delete", `set constraints events_issue_sessions_deleted immediate`,
			`delete from events where issue_key = 'TRG-1' and seq = 2`)

		t.Logf("negative control failed as required (ROW EXCLUSIVE batch): insert, update and delete triggers all ran beside the batch without waiting")
	})
}
