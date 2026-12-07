package store_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testwait"
)

func isPGCode(err error, code string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code
}

// requireNoWaitCycle reads, in one query, every backend of db's database and the backends each
// one waits on (pg_blocking_pids), and fails t naming each cycle it finds in that wait-for graph,
// of any length, with the statement each backend of the cycle runs. A deadlock is such a cycle,
// and pg_blocking_pids names both the backends holding a lock a backend waits for and those queued
// ahead of it for one, so the read sees at least what Postgres's deadlock check sees, and sees it
// without waiting for deadlock_timeout. when names the step of the test the read is made at.
func requireNoWaitCycle(t *testing.T, ctx context.Context, db *store.Store, when string) {
	t.Helper()
	rows, err := db.Pool.Query(ctx, `
		select pid, pg_blocking_pids(pid), coalesce(query, '')
		  from pg_stat_activity
		 where datname = current_database()
	`)
	if err != nil {
		t.Fatalf("read the wait-for graph of the test's database %s: %v", when, err)
	}
	defer rows.Close()
	waitsOn := map[int32][]int32{}
	statements := map[int32]string{}
	for rows.Next() {
		var pid int32
		var blockers []int32
		var statement string
		if err := rows.Scan(&pid, &blockers, &statement); err != nil {
			t.Fatalf("scan a backend of the wait-for graph %s: %v", when, err)
		}
		waitsOn[pid] = blockers
		statements[pid] = statement
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate the wait-for graph of the test's database %s: %v", when, err)
	}
	cycles := waitCycles(waitsOn)
	if len(cycles) == 0 {
		return
	}
	named := make([]string, 0, len(cycles))
	for _, cycle := range cycles {
		steps := make([]string, 0, len(cycle)+1)
		for _, pid := range cycle {
			steps = append(steps, fmt.Sprintf("backend %d (%q)", pid, statements[pid]))
		}
		steps = append(steps, fmt.Sprintf("backend %d", cycle[0]))
		named = append(named, strings.Join(steps, " waits on "))
	}
	t.Fatalf("%s, the wait-for graph of the test's database holds %d wait cycle(s), each a deadlock:\n%s", when, len(cycles), strings.Join(named, "\n"))
}

// waitCycles answers each cycle a depth-first walk of the wait-for graph waitsOn closes (a backend
// to the backends it waits on), once each, as the backends along it starting from its least pid.
func waitCycles(waitsOn map[int32][]int32) [][]int32 {
	const (
		unseen = iota
		onPath
		walked
	)
	state := map[int32]int{}
	var path []int32
	seen := map[string]bool{}
	var cycles [][]int32
	var walk func(pid int32)
	walk = func(pid int32) {
		state[pid] = onPath
		path = append(path, pid)
		for _, next := range waitsOn[pid] {
			switch state[next] {
			case onPath:
				cycle := path[slices.Index(path, next):]
				least := slices.Index(cycle, slices.Min(cycle))
				cycle = append(slices.Clone(cycle[least:]), cycle[:least]...)
				if key := fmt.Sprint(cycle); !seen[key] {
					seen[key] = true
					cycles = append(cycles, cycle)
				}
			case unseen:
				walk(next)
			}
		}
		path = path[:len(path)-1]
		state[pid] = walked
	}
	for _, pid := range slices.Sorted(maps.Keys(waitsOn)) {
		if state[pid] == unseen {
			walk(pid)
		}
	}
	return cycles
}

func backendPID(t *testing.T, ctx context.Context, tx pgx.Tx) uint32 {
	t.Helper()
	var pid int32
	if err := tx.QueryRow(ctx, `select pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatalf("read pg_backend_pid: %v", err)
	}
	return uint32(pid)
}

func waitForPIDQueuedBehind(t *testing.T, holder pgx.Tx, pid uint32) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("backend %d to queue behind held lock", pid), func() (bool, bool) {
		queued, err := storetest.QueuedBehind(context.Background(), holder, pid)
		if err != nil {
			t.Fatalf("QueuedBehind(%d): %v", pid, err)
		}
		return queued, queued
	})
}

func seedProjectAndIssues(t *testing.T, ctx context.Context, db *store.Store, project string, issues ...string) {
	t.Helper()
	if _, err := db.Pool.Exec(ctx, `insert into projects (key, name, default_assignee) values ($1, $1, 'alice')`, project); err != nil {
		t.Fatalf("seed project %s: %v", project, err)
	}
	for i, key := range issues {
		if _, err := db.Pool.Exec(ctx, `
			insert into issues (key, project_key, number, title, created_by, rank)
			values ($1, $2, $3, $1, '{"kind":"user","id":"alice"}', $4)
		`, key, project, i+1, fmt.Sprintf("r%04d", i+1)); err != nil {
			t.Fatalf("seed issue %s: %v", key, err)
		}
	}
}

func insertSessionEventRaw(t *testing.T, ctx context.Context, exec interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, issueKey string, seq int, sessionID string, at time.Time) {
	t.Helper()
	actor := fmt.Sprintf(`{"kind":"session","id":%q}`, sessionID)
	if _, err := exec.Exec(ctx, `
		insert into events (issue_key, seq, type, actor, payload, notify, created_at)
		values ($1, $2, 'comment.created', $3::jsonb, '{}', false, $4)
	`, issueKey, seq, actor, at); err != nil {
		t.Fatalf("insert raw event (%s, %d, %s): %v", issueKey, seq, sessionID, err)
	}
}

func syncIssueLastSeq(t *testing.T, ctx context.Context, db *store.Store, issueKey string) {
	t.Helper()
	if _, err := db.Pool.Exec(ctx, `
		update issues
		   set last_seq = coalesce((select max(seq) from events where issue_key = $1), 0)
		 where key = $1
	`, issueKey); err != nil {
		t.Fatalf("sync last_seq for %s: %v", issueKey, err)
	}
}

func appendSessionEvent(ctx context.Context, broker *events.Broker, tx pgx.Tx, issueKey, sessionID string) (model.Event, error) {
	ik := issueKey
	return broker.Append(ctx, tx, model.Event{
		IssueKey: &ik,
		Type:     "comment.created",
		Actor:    model.Actor{Kind: "session", ID: sessionID},
		Payload:  map[string]any{},
	})
}

// TestAnEventUpdateAndAnAppendOfItsPairKeepMainsFirstTime verifies the six concurrent pair-write
// cases against recompute_issue_session and events_issue_sessions_inserted/updated/deleted,
// checking issue_sessions against main's group by both BEFORE and AFTER store.FillIssueSessions
// runs (so the fill cannot mask a missing row in case (vi)). Cases with an insert run both through
// events.Broker.Append and as a bare INSERT INTO events.
//
// Negative controls (each in its own database, paused deterministically with an advisory lock):
//   - an update function with no row lock pausing between read and write leaves 12:00 in (i);
//   - a recompute that locks only an existing row (guard where none) leaves 09:00 in (iv);
//   - a two-statement recompute (`on conflict do nothing`, pause on target pair, then
//     `select ... for update`) leaves no row in (vi) before the fill where main gives 11:00.
func TestAnEventUpdateAndAnAppendOfItsPairKeepMainsFirstTime(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 10, 1, 9, 0, 0, 0, time.UTC)
	t0900 := base
	t1000 := base.Add(1 * time.Hour)
	t1100 := base.Add(2 * time.Hour)
	t1130 := base.Add(2*time.Hour + 30*time.Minute)
	t1200 := base.Add(3 * time.Hour)

	pair := store.NewIssueSessionKeyForTest("CONC-1", "ses_1")

	// Case (i): an existing pair's only event moves from 11:00 to 12:00 while an 11:30 event of
	// the pair is inserted -> 11:30.
	for _, viaBroker := range []bool{false, true} {
		mode := "bare_insert"
		if viaBroker {
			mode = "broker_append"
		}
		t.Run("case_i_update_moves_later_while_insert_adds_middle/"+mode, func(t *testing.T) {
			t.Parallel()
			ctx := testwait.Context(t)
			db := store.OpenMigratedTestStoreForTest(t, store.LatestMigrationVersionForTest())
			seedProjectAndIssues(t, ctx, db, "CONC", "CONC-1")

			var oldAt, newAt, wantInsertAt time.Time
			if viaBroker {
				var dbNow time.Time
				if err := db.Pool.QueryRow(ctx, `select now()`).Scan(&dbNow); err != nil {
					t.Fatalf("read db now: %v", err)
				}
				// Anchor around DB now() so Broker.Append's default now() lands strictly between
				// oldAt (like 11:00) and newAt (like 12:00).
				oldAt = dbNow.Add(-30 * time.Minute).UTC().Truncate(time.Microsecond)
				newAt = dbNow.Add(30 * time.Minute).UTC().Truncate(time.Microsecond)
			} else {
				oldAt = t1100
				newAt = t1200
				wantInsertAt = t1130
			}
			insertSessionEventRaw(t, ctx, db.Pool, "CONC-1", 1, "ses_1", oldAt)
			syncIssueLastSeq(t, ctx, db, "CONC-1")

			tx1, err := db.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin tx1: %v", err)
			}
			defer tx1.Rollback(context.Background())
			if _, err := tx1.Exec(ctx, `set constraints events_issue_sessions_updated immediate`); err != nil {
				t.Fatalf("tx1 set constraints immediate: %v", err)
			}
			if _, err := tx1.Exec(ctx, `update events set created_at = $1 where issue_key = 'CONC-1' and seq = 1`, newAt); err != nil {
				t.Fatalf("tx1 update: %v", err)
			}

			tx2, err := db.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			defer tx2.Rollback(context.Background())
			if _, err := tx2.Exec(ctx, `set constraints events_issue_sessions_inserted immediate`); err != nil {
				t.Fatalf("tx2 set constraints immediate: %v", err)
			}

			broker := events.NewBroker()
			tx2Done := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Go(func() {
				if viaBroker {
					ev, err := appendSessionEvent(ctx, broker, tx2, "CONC-1", "ses_1")
					if err == nil {
						wantInsertAt = ev.CreatedAt
					}
					tx2Done <- err
					return
				}
				_, err := tx2.Exec(ctx, `
					insert into events (issue_key, seq, type, actor, payload, notify, created_at)
					values ('CONC-1', 2, 'comment.created', '{"kind":"session","id":"ses_1"}'::jsonb, '{}', false, $1)
				`, t1130)
				tx2Done <- err
			})
			defer wg.Wait()

			storetest.WaitForLockWaiters(t, tx1, 1)

			if err := tx1.Commit(ctx); err != nil {
				t.Fatalf("commit tx1: %v", err)
			}
			if err := testwait.Receive(t, "tx2 insert after tx1 commit", tx2Done); err != nil {
				t.Fatalf("tx2 insert: %v", err)
			}
			if err := tx2.Commit(ctx); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}

			got := store.ReadIssueSessionsForTest(t, ctx, db)
			want := store.ReadMainIssueSessionsForTest(t, ctx, db)
			store.RequireSameIssueSessionsForTest(t, "case (i) before fill", got, want)
			if !got[pair].Equal(wantInsertAt) {
				t.Fatalf("case (i) (%s): first_at = %s, want %s", mode, got[pair], wantInsertAt)
			}

			if _, err := db.FillIssueSessions(ctx); err != nil {
				t.Fatalf("FillIssueSessions: %v", err)
			}
			store.RequireSameIssueSessionsForTest(t, "case (i) after fill", store.ReadIssueSessionsForTest(t, ctx, db), store.ReadMainIssueSessionsForTest(t, ctx, db))
		})
	}

	// Case (ii): insert of a 10:00 event of a new pair holds open while an update moves an 11:00
	// event into that pair -> 10:00.
	// Case (iii): the same two writes in the other order -> 10:00.
	for _, tc := range []struct {
		name        string
		insertFirst bool
		viaBroker   bool
	}{
		{name: "case_ii_insert_holds_while_update_waits/bare_insert", insertFirst: true, viaBroker: false},
		{name: "case_ii_insert_holds_while_update_waits/broker_append", insertFirst: true, viaBroker: true},
		{name: "case_iii_update_holds_while_insert_waits/bare_insert", insertFirst: false, viaBroker: false},
		{name: "case_iii_update_holds_while_insert_waits/broker_append", insertFirst: false, viaBroker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := testwait.Context(t)
			db := store.OpenMigratedTestStoreForTest(t, store.LatestMigrationVersionForTest())
			seedProjectAndIssues(t, ctx, db, "CONC", "CONC-1")

			var insertAt, movedAt time.Time
			if tc.viaBroker {
				var dbNow time.Time
				if err := db.Pool.QueryRow(ctx, `select now()`).Scan(&dbNow); err != nil {
					t.Fatalf("read db now: %v", err)
				}
				movedAt = dbNow.Add(1 * time.Hour).UTC().Truncate(time.Microsecond)
			} else {
				insertAt = t1000
				movedAt = t1100
			}
			// Existing non-target event (seq 1) to be updated into (CONC-1, ses_1).
			insertSessionEventRaw(t, ctx, db.Pool, "CONC-1", 1, "ses_other", movedAt)
			syncIssueLastSeq(t, ctx, db, "CONC-1")

			broker := events.NewBroker()
			runInsert := func(tx pgx.Tx) error {
				if tc.viaBroker {
					ev, err := appendSessionEvent(ctx, broker, tx, "CONC-1", "ses_1")
					if err == nil {
						insertAt = ev.CreatedAt
					}
					return err
				}
				_, err := tx.Exec(ctx, `
					insert into events (issue_key, seq, type, actor, payload, notify, created_at)
					values ('CONC-1', 2, 'comment.created', '{"kind":"session","id":"ses_1"}'::jsonb, '{}', false, $1)
				`, t1000)
				return err
			}
			runUpdate := func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `
					update events
					   set actor = '{"kind":"session","id":"ses_1"}'::jsonb
					 where issue_key = 'CONC-1' and seq = 1
				`)
				return err
			}

			tx1, err := db.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin tx1: %v", err)
			}
			defer tx1.Rollback(context.Background())
			tx2, err := db.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			defer tx2.Rollback(context.Background())

			if _, err := tx1.Exec(ctx, `set constraints events_issue_sessions_inserted, events_issue_sessions_updated immediate`); err != nil {
				t.Fatalf("tx1 set constraints immediate: %v", err)
			}
			if _, err := tx2.Exec(ctx, `set constraints events_issue_sessions_inserted, events_issue_sessions_updated immediate`); err != nil {
				t.Fatalf("tx2 set constraints immediate: %v", err)
			}

			var wg sync.WaitGroup
			tx2Done := make(chan error, 1)
			if tc.insertFirst {
				if err := runInsert(tx1); err != nil {
					t.Fatalf("tx1 insert: %v", err)
				}
				wg.Go(func() { tx2Done <- runUpdate(tx2) })
			} else {
				if err := runUpdate(tx1); err != nil {
					t.Fatalf("tx1 update: %v", err)
				}
				wg.Go(func() { tx2Done <- runInsert(tx2) })
			}
			defer wg.Wait()

			storetest.WaitForLockWaiters(t, tx1, 1)

			if err := tx1.Commit(ctx); err != nil {
				t.Fatalf("commit tx1: %v", err)
			}
			if err := testwait.Receive(t, "tx2 after tx1 commit", tx2Done); err != nil {
				t.Fatalf("tx2 write: %v", err)
			}
			if err := tx2.Commit(ctx); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}

			got := store.ReadIssueSessionsForTest(t, ctx, db)
			want := store.ReadMainIssueSessionsForTest(t, ctx, db)
			store.RequireSameIssueSessionsForTest(t, tc.name+" before fill", got, want)
			if !got[pair].Equal(insertAt) {
				t.Fatalf("%s: first_at = %s, want %s", tc.name, got[pair], insertAt)
			}

			if _, err := db.FillIssueSessions(ctx); err != nil {
				t.Fatalf("FillIssueSessions: %v", err)
			}
			store.RequireSameIssueSessionsForTest(t, tc.name+" after fill", store.ReadIssueSessionsForTest(t, ctx, db), store.ReadMainIssueSessionsForTest(t, ctx, db))
		})
	}

	// Case (iv): two deletes, each of one of a pair's two events written before the trigger
	// migration (so the pair has no row in issue_sessions) -> no row.
	t.Run("case_iv_two_concurrent_deletes_of_pre_trigger_pair_leave_no_row", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := store.OpenMigratedTestStoreForTest(t, store.MigrationBeforeIssueSessionsForTest(t))
		seedProjectAndIssues(t, ctx, db, "CONC", "CONC-1")
		insertSessionEventRaw(t, ctx, db.Pool, "CONC-1", 1, "ses_1", t0900)
		insertSessionEventRaw(t, ctx, db.Pool, "CONC-1", 2, "ses_1", t1000)
		if err := db.Migrate(ctx); err != nil {
			t.Fatalf("migrate to head: %v", err)
		}

		// Pair has no row before the concurrent deletes.
		if got := store.ReadIssueSessionsForTest(t, ctx, db); len(got) != 0 {
			t.Fatalf("issue_sessions before deletes = %v, want empty", got)
		}

		tx1, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin tx1: %v", err)
		}
		defer tx1.Rollback(context.Background())
		if _, err := tx1.Exec(ctx, `set constraints events_issue_sessions_deleted immediate`); err != nil {
			t.Fatalf("tx1 set constraints immediate: %v", err)
		}
		if _, err := tx1.Exec(ctx, `delete from events where issue_key = 'CONC-1' and seq = 1`); err != nil {
			t.Fatalf("tx1 delete seq 1: %v", err)
		}

		tx2, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin tx2: %v", err)
		}
		defer tx2.Rollback(context.Background())
		if _, err := tx2.Exec(ctx, `set constraints events_issue_sessions_deleted immediate`); err != nil {
			t.Fatalf("tx2 set constraints immediate: %v", err)
		}

		tx2Done := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := tx2.Exec(ctx, `delete from events where issue_key = 'CONC-1' and seq = 2`)
			tx2Done <- err
		})
		defer wg.Wait()

		storetest.WaitForLockWaiters(t, tx1, 1)

		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("commit tx1: %v", err)
		}
		if err := testwait.Receive(t, "tx2 delete after tx1 commit", tx2Done); err != nil {
			t.Fatalf("tx2 delete: %v", err)
		}
		if err := tx2.Commit(ctx); err != nil {
			t.Fatalf("commit tx2: %v", err)
		}

		got := store.ReadIssueSessionsForTest(t, ctx, db)
		want := store.ReadMainIssueSessionsForTest(t, ctx, db)
		store.RequireSameIssueSessionsForTest(t, "case (iv) before fill", got, want)
		if len(got) != 0 {
			t.Fatalf("case (iv) before fill: got %v, want empty", got)
		}

		if _, err := db.FillIssueSessions(ctx); err != nil {
			t.Fatalf("FillIssueSessions: %v", err)
		}
		gotAfter := store.ReadIssueSessionsForTest(t, ctx, db)
		store.RequireSameIssueSessionsForTest(t, "case (iv) after fill", gotAfter, store.ReadMainIssueSessionsForTest(t, ctx, db))
		if len(gotAfter) != 0 {
			t.Fatalf("case (iv) after fill: got %v, want empty", gotAfter)
		}
	})

	// Case (v): an update that moves an 11:00 event into a pair with no row, beside a delete of
	// that pair's only other event at 09:00 -> 11:00 (both orders).
	for _, updateFirst := range []bool{true, false} {
		order := "delete_first"
		if updateFirst {
			order = "update_first"
		}
		t.Run("case_v_update_into_unfilled_pair_beside_delete/"+order, func(t *testing.T) {
			t.Parallel()
			ctx := testwait.Context(t)
			db := store.OpenMigratedTestStoreForTest(t, store.MigrationBeforeIssueSessionsForTest(t))
			seedProjectAndIssues(t, ctx, db, "CONC", "CONC-1")
			insertSessionEventRaw(t, ctx, db.Pool, "CONC-1", 1, "ses_1", t0900)
			// Second event is a person event so only the moved target pair matters before fill.
			if _, err := db.Pool.Exec(ctx, `
				insert into events (issue_key, seq, type, actor, payload, notify, created_at)
				values ('CONC-1', 2, 'comment.created', '{"kind":"user","id":"alice"}'::jsonb, '{}', false, $1)
			`, t1100); err != nil {
				t.Fatalf("seed non-session event: %v", err)
			}
			if err := db.Migrate(ctx); err != nil {
				t.Fatalf("migrate to head: %v", err)
			}

			tx1, err := db.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin tx1: %v", err)
			}
			defer tx1.Rollback(context.Background())
			tx2, err := db.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			defer tx2.Rollback(context.Background())

			if _, err := tx1.Exec(ctx, `set constraints events_issue_sessions_updated, events_issue_sessions_deleted immediate`); err != nil {
				t.Fatalf("tx1 set constraints immediate: %v", err)
			}
			if _, err := tx2.Exec(ctx, `set constraints events_issue_sessions_updated, events_issue_sessions_deleted immediate`); err != nil {
				t.Fatalf("tx2 set constraints immediate: %v", err)
			}

			doUpdate := func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `update events set actor = '{"kind":"session","id":"ses_1"}'::jsonb where issue_key = 'CONC-1' and seq = 2`)
				return err
			}
			doDelete := func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `delete from events where issue_key = 'CONC-1' and seq = 1`)
				return err
			}

			tx2Done := make(chan error, 1)
			var wg sync.WaitGroup
			if updateFirst {
				if err := doUpdate(tx1); err != nil {
					t.Fatalf("tx1 update: %v", err)
				}
				wg.Go(func() { tx2Done <- doDelete(tx2) })
			} else {
				if err := doDelete(tx1); err != nil {
					t.Fatalf("tx1 delete: %v", err)
				}
				wg.Go(func() { tx2Done <- doUpdate(tx2) })
			}
			defer wg.Wait()

			storetest.WaitForLockWaiters(t, tx1, 1)

			if err := tx1.Commit(ctx); err != nil {
				t.Fatalf("commit tx1: %v", err)
			}
			if err := testwait.Receive(t, "tx2 after tx1 commit", tx2Done); err != nil {
				t.Fatalf("tx2 write: %v", err)
			}
			if err := tx2.Commit(ctx); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}

			got := store.ReadIssueSessionsForTest(t, ctx, db)
			want := store.ReadMainIssueSessionsForTest(t, ctx, db)
			store.RequireSameIssueSessionsForTest(t, "case (v) "+order+" before fill", got, want)
			if !got[pair].Equal(t1100) {
				t.Fatalf("case (v) (%s) before fill: first_at = %s, want %s", order, got[pair], t1100)
			}

			if _, err := db.FillIssueSessions(ctx); err != nil {
				t.Fatalf("FillIssueSessions: %v", err)
			}
			store.RequireSameIssueSessionsForTest(t, "case (v) "+order+" after fill", store.ReadIssueSessionsForTest(t, ctx, db), store.ReadMainIssueSessionsForTest(t, ctx, db))
		})
	}

	// Case (vi): an update moving an 11:00 event into a pair whose only committed event and
	// derived row are at 09:00, beside a concurrent delete of that 09:00 event and its derived
	// row, in both orders -> 11:00 BEFORE FillIssueSessions runs, and again after.
	for _, deleteFirst := range []bool{true, false} {
		order := "update_first"
		if deleteFirst {
			order = "delete_first"
		}
		t.Run("case_vi_update_into_committed_pair_beside_delete/"+order, func(t *testing.T) {
			t.Parallel()
			ctx := testwait.Context(t)
			db := store.OpenMigratedTestStoreForTest(t, store.LatestMigrationVersionForTest())
			seedProjectAndIssues(t, ctx, db, "CONC", "CONC-1")
			insertSessionEventRaw(t, ctx, db.Pool, "CONC-1", 1, "ses_1", t0900)
			if _, err := db.Pool.Exec(ctx, `
				insert into events (issue_key, seq, type, actor, payload, notify, created_at)
				values ('CONC-1', 2, 'comment.created', '{"kind":"user","id":"alice"}'::jsonb, '{}', false, $1)
			`, t1100); err != nil {
				t.Fatalf("seed non-session event: %v", err)
			}

			// Confirm the 09:00 derived row is committed in issue_sessions.
			if before := store.ReadIssueSessionsForTest(t, ctx, db); !before[pair].Equal(t0900) {
				t.Fatalf("initial derived row = %v, want 09:00", before)
			}

			tx1, err := db.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin tx1: %v", err)
			}
			defer tx1.Rollback(context.Background())
			tx2, err := db.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			defer tx2.Rollback(context.Background())

			if _, err := tx1.Exec(ctx, `set constraints events_issue_sessions_updated, events_issue_sessions_deleted immediate`); err != nil {
				t.Fatalf("tx1 set constraints immediate: %v", err)
			}
			if _, err := tx2.Exec(ctx, `set constraints events_issue_sessions_updated, events_issue_sessions_deleted immediate`); err != nil {
				t.Fatalf("tx2 set constraints immediate: %v", err)
			}

			doDelete := func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `delete from events where issue_key = 'CONC-1' and seq = 1`)
				return err
			}
			doUpdate := func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `update events set actor = '{"kind":"session","id":"ses_1"}'::jsonb where issue_key = 'CONC-1' and seq = 2`)
				return err
			}

			tx2Done := make(chan error, 1)
			var wg sync.WaitGroup
			if deleteFirst {
				if err := doDelete(tx1); err != nil {
					t.Fatalf("tx1 delete: %v", err)
				}
				wg.Go(func() { tx2Done <- doUpdate(tx2) })
			} else {
				if err := doUpdate(tx1); err != nil {
					t.Fatalf("tx1 update: %v", err)
				}
				wg.Go(func() { tx2Done <- doDelete(tx2) })
			}
			defer wg.Wait()

			storetest.WaitForLockWaiters(t, tx1, 1)

			if err := tx1.Commit(ctx); err != nil {
				t.Fatalf("commit tx1: %v", err)
			}
			if err := testwait.Receive(t, "tx2 after tx1 commit", tx2Done); err != nil {
				t.Fatalf("tx2 write: %v", err)
			}
			if err := tx2.Commit(ctx); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}

			got := store.ReadIssueSessionsForTest(t, ctx, db)
			want := store.ReadMainIssueSessionsForTest(t, ctx, db)
			store.RequireSameIssueSessionsForTest(t, "case (vi) "+order+" before fill", got, want)
			if !got[pair].Equal(t1100) {
				t.Fatalf("case (vi) (%s) before fill: first_at = %s, want %s", order, got[pair], t1100)
			}

			if _, err := db.FillIssueSessions(ctx); err != nil {
				t.Fatalf("FillIssueSessions: %v", err)
			}
			store.RequireSameIssueSessionsForTest(t, "case (vi) "+order+" after fill", store.ReadIssueSessionsForTest(t, ctx, db), store.ReadMainIssueSessionsForTest(t, ctx, db))
		})
	}

	// Negative control 1 (case (i)): an update function with no row lock that pauses between its
	// read and its write leaves 12:00 in case (i), failing against main's 11:30.
	t.Run("control_1_no_row_lock_leaves_1200_in_case_i", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := store.OpenMigratedTestStoreForTest(t, store.LatestMigrationVersionForTest())
		seedProjectAndIssues(t, ctx, db, "CONC", "CONC-1")
		insertSessionEventRaw(t, ctx, db.Pool, "CONC-1", 1, "ses_1", t1100)

		const pauseKey = 776601
		if _, err := db.Pool.Exec(ctx, fmt.Sprintf(`
			create or replace function recompute_issue_session(p_issue_key text, p_session_id text) returns void language plpgsql as $$
			declare
				earliest timestamptz;
			begin
				-- Control: NO row lock before reading events.
				select min(e.created_at) into earliest
				  from public.events e
				 where e.issue_key = p_issue_key
				   and e.actor->>'kind' = 'session'
				   and e.actor->>'id' = p_session_id;
				-- Deterministic pause between read and write.
				perform pg_advisory_xact_lock(%d);
				if earliest is null then
					delete from public.issue_sessions s where s.issue_key = p_issue_key and s.session_id = p_session_id;
				else
					update public.issue_sessions s set first_at = earliest where s.issue_key = p_issue_key and s.session_id = p_session_id;
				end if;
			end;
			$$;
		`, pauseKey)); err != nil {
			t.Fatalf("install control 1 function: %v", err)
		}

		gate, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin gate: %v", err)
		}
		defer gate.Rollback(context.Background())
		if _, err := gate.Exec(ctx, `select pg_advisory_xact_lock($1)`, pauseKey); err != nil {
			t.Fatalf("gate lock: %v", err)
		}

		tx1, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin tx1: %v", err)
		}
		defer tx1.Rollback(context.Background())
		if _, err := tx1.Exec(ctx, `set constraints events_issue_sessions_updated immediate`); err != nil {
			t.Fatalf("tx1 set constraints immediate: %v", err)
		}

		tx1Done := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := tx1.Exec(ctx, `update events set created_at = $1 where issue_key = 'CONC-1' and seq = 1`, t1200)
			tx1Done <- err
		})
		defer wg.Wait()

		// Wait until tx1 has read 12:00 and paused at the advisory lock before writing.
		storetest.WaitForLockWaiters(t, gate, 1)

		// Concurrent insert of 11:30 runs and commits while tx1 is paused.
		insertSessionEventRaw(t, ctx, db.Pool, "CONC-1", 2, "ses_1", t1130)

		// Release tx1 to finish its stale write of 12:00 and commit.
		if err := gate.Rollback(ctx); err != nil {
			t.Fatalf("release gate: %v", err)
		}
		if err := testwait.Receive(t, "tx1 control 1 update", tx1Done); err != nil {
			t.Fatalf("tx1 update: %v", err)
		}
		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("commit tx1: %v", err)
		}

		got := store.ReadIssueSessionsForTest(t, ctx, db)
		want := store.ReadMainIssueSessionsForTest(t, ctx, db)
		ok, diff := store.SameIssueSessionsForTest(got, want)
		if ok {
			t.Fatalf("control 1 unexpectedly matched main's group by (%v); want 12:00 against main's 11:30", got)
		}
		if !got[pair].Equal(t1200) || !want[pair].Equal(t1130) {
			t.Fatalf("control 1 got %s want %s; expected 12:00 vs 11:30", got[pair], want[pair])
		}
		t.Logf("negative control 1 failed as required (no row lock in case (i)): %s", diff)
	})

	// Negative control 2 (case (iv)): a recompute that locks only an existing row (guard where
	// none) leaves 09:00 in case (iv) when both pre-trigger events are deleted concurrently.
	t.Run("control_existing_row_only_lock_leaves_0900_in_case_iv", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := store.OpenMigratedTestStoreForTest(t, store.MigrationBeforeIssueSessionsForTest(t))
		seedProjectAndIssues(t, ctx, db, "CONC", "CONC-1")
		insertSessionEventRaw(t, ctx, db.Pool, "CONC-1", 1, "ses_1", t0900)
		insertSessionEventRaw(t, ctx, db.Pool, "CONC-1", 2, "ses_1", t1000)
		if err := db.Migrate(ctx); err != nil {
			t.Fatalf("migrate to head: %v", err)
		}

		const pauseKey = 776602
		if _, err := db.Pool.Exec(ctx, fmt.Sprintf(`
			create or replace function recompute_issue_session(p_issue_key text, p_session_id text) returns void language plpgsql as $$
			declare
				earliest timestamptz;
			begin
				-- Existing-row-only lock control: lock only an existing row (locks 0 rows when no row exists).
				perform 1 from public.issue_sessions s
				 where s.issue_key = p_issue_key and s.session_id = p_session_id
				   for update;

				select min(e.created_at) into earliest
				  from public.events e
				 where e.issue_key = p_issue_key
				   and e.actor->>'kind' = 'session'
				   and e.actor->>'id' = p_session_id;

				-- Pause the deleter that read 10:00 so the sibling deleter runs before it writes.
				if earliest = '%s'::timestamptz then
					perform pg_advisory_xact_lock(%d);
				end if;

				if earliest is null then
					delete from public.issue_sessions s where s.issue_key = p_issue_key and s.session_id = p_session_id;
				else
					insert into public.issue_sessions (issue_key, session_id, first_at)
					values (p_issue_key, p_session_id, earliest)
					on conflict (issue_key, session_id) do update
					   set first_at = excluded.first_at
					 where excluded.first_at < public.issue_sessions.first_at;
				end if;
			end;
			$$;
		`, t1000.Format(time.RFC3339Nano), pauseKey)); err != nil {
			t.Fatalf("install control 2 function: %v", err)
		}

		gate, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin gate: %v", err)
		}
		defer gate.Rollback(context.Background())
		if _, err := gate.Exec(ctx, `select pg_advisory_xact_lock($1)`, pauseKey); err != nil {
			t.Fatalf("gate lock: %v", err)
		}

		tx2, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin tx2: %v", err)
		}
		defer tx2.Rollback(context.Background())
		if _, err := tx2.Exec(ctx, `set constraints events_issue_sessions_deleted immediate`); err != nil {
			t.Fatalf("tx2 set constraints immediate: %v", err)
		}

		tx2Done := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			// Deletes 09:00, sees no existing issue_sessions row, reads 10:00, pauses on gate.
			_, err := tx2.Exec(ctx, `delete from events where issue_key = 'CONC-1' and seq = 1`)
			tx2Done <- err
		})
		defer wg.Wait()

		storetest.WaitForLockWaiters(t, gate, 1)

		// Sibling deleter deletes 10:00, sees no existing issue_sessions row, reads uncommitted 09:00,
		// inserts 09:00 into issue_sessions and commits.
		tx1, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin tx1: %v", err)
		}
		defer tx1.Rollback(context.Background())
		if _, err := tx1.Exec(ctx, `set constraints events_issue_sessions_deleted immediate`); err != nil {
			t.Fatalf("tx1 set constraints immediate: %v", err)
		}
		if _, err := tx1.Exec(ctx, `delete from events where issue_key = 'CONC-1' and seq = 2`); err != nil {
			t.Fatalf("tx1 delete seq 2: %v", err)
		}
		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("commit tx1: %v", err)
		}

		// Release tx2: its guarded upsert (where 10:00 < 09:00) keeps 09:00 and commits.
		if err := gate.Rollback(ctx); err != nil {
			t.Fatalf("release gate: %v", err)
		}
		if err := testwait.Receive(t, "tx2 control 2 delete", tx2Done); err != nil {
			t.Fatalf("tx2 delete: %v", err)
		}
		if err := tx2.Commit(ctx); err != nil {
			t.Fatalf("commit tx2: %v", err)
		}

		got := store.ReadIssueSessionsForTest(t, ctx, db)
		want := store.ReadMainIssueSessionsForTest(t, ctx, db)
		ok, diff := store.SameIssueSessionsForTest(got, want)
		if ok {
			t.Fatalf("control 2 unexpectedly matched main's group by (%v); expected stale 09:00 row", got)
		}
		if !got[pair].Equal(t0900) || len(want) != 0 {
			t.Fatalf("control 2 got %v want empty; expected control to leave 09:00", got)
		}
		t.Logf("negative control 2 failed as required (existing-row-only lock in case (iv)): %s", diff)
	})

	// Negative control 3 (case (vi)): a two-statement recompute (`on conflict do nothing`, pause
	// on the target pair, then `select ... for update`) leaves no row in case (vi) before the
	// fill where main gives 11:00.
	t.Run("control_two_statement_recompute_leaves_no_row_in_case_vi", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := store.OpenMigratedTestStoreForTest(t, store.LatestMigrationVersionForTest())
		seedProjectAndIssues(t, ctx, db, "CONC", "CONC-1")
		insertSessionEventRaw(t, ctx, db.Pool, "CONC-1", 1, "ses_1", t0900)
		if _, err := db.Pool.Exec(ctx, `
			insert into events (issue_key, seq, type, actor, payload, notify, created_at)
			values ('CONC-1', 2, 'comment.created', '{"kind":"user","id":"alice"}'::jsonb, '{}', false, $1)
		`, t1100); err != nil {
			t.Fatalf("seed non-session event: %v", err)
		}

		const pauseKey = 776603
		if _, err := db.Pool.Exec(ctx, fmt.Sprintf(`
			create or replace function recompute_issue_session(p_issue_key text, p_session_id text) returns void language plpgsql as $$
			declare
				earliest timestamptz;
			begin
				-- Two-statement recompute control: on conflict do nothing, then select ... for update.
				insert into public.issue_sessions (issue_key, session_id, first_at)
				values (p_issue_key, p_session_id, 'infinity')
				on conflict (issue_key, session_id) do nothing;

				-- Pause the updater between statement 1 and statement 2 on the target pair.
				if exists (
					select 1 from public.events e
					 where e.issue_key = p_issue_key
					   and e.actor->>'kind' = 'session'
					   and e.actor->>'id' = p_session_id
					   and e.created_at = '%s'::timestamptz
				) then
					perform pg_advisory_xact_lock(%d);
				end if;

				perform 1 from public.issue_sessions s
				 where s.issue_key = p_issue_key and s.session_id = p_session_id
				   for update;

				select min(e.created_at) into earliest
				  from public.events e
				 where e.issue_key = p_issue_key
				   and e.actor->>'kind' = 'session'
				   and e.actor->>'id' = p_session_id;

				if earliest is null then
					delete from public.issue_sessions s where s.issue_key = p_issue_key and s.session_id = p_session_id;
				else
					update public.issue_sessions s set first_at = earliest where s.issue_key = p_issue_key and s.session_id = p_session_id;
				end if;
			end;
			$$;
		`, t1100.Format(time.RFC3339Nano), pauseKey)); err != nil {
			t.Fatalf("install control 3 function: %v", err)
		}

		gate, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin gate: %v", err)
		}
		defer gate.Rollback(context.Background())
		if _, err := gate.Exec(ctx, `select pg_advisory_xact_lock($1)`, pauseKey); err != nil {
			t.Fatalf("gate lock: %v", err)
		}

		tx2, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin tx2: %v", err)
		}
		defer tx2.Rollback(context.Background())
		if _, err := tx2.Exec(ctx, `set constraints events_issue_sessions_updated immediate`); err != nil {
			t.Fatalf("tx2 set constraints immediate: %v", err)
		}

		tx2Done := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := tx2.Exec(ctx, `update events set actor = '{"kind":"session","id":"ses_1"}'::jsonb where issue_key = 'CONC-1' and seq = 2`)
			tx2Done <- err
		})
		defer wg.Wait()

		// Updater finished `on conflict do nothing` (took no lock) and paused before `for update`.
		storetest.WaitForLockWaiters(t, gate, 1)

		// Concurrent delete of 09:00 removes the derived row and commits while updater is paused.
		tx1, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin tx1: %v", err)
		}
		defer tx1.Rollback(context.Background())
		if _, err := tx1.Exec(ctx, `set constraints events_issue_sessions_deleted immediate`); err != nil {
			t.Fatalf("tx1 set constraints immediate: %v", err)
		}
		if _, err := tx1.Exec(ctx, `delete from events where issue_key = 'CONC-1' and seq = 1`); err != nil {
			t.Fatalf("tx1 delete seq 1: %v", err)
		}
		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("commit tx1: %v", err)
		}

		// Release updater: `select ... for update` finds 0 rows and `update` writes 0 rows.
		if err := gate.Rollback(ctx); err != nil {
			t.Fatalf("release gate: %v", err)
		}
		if err := testwait.Receive(t, "tx2 control 3 update", tx2Done); err != nil {
			t.Fatalf("tx2 update: %v", err)
		}
		if err := tx2.Commit(ctx); err != nil {
			t.Fatalf("commit tx2: %v", err)
		}

		got := store.ReadIssueSessionsForTest(t, ctx, db)
		want := store.ReadMainIssueSessionsForTest(t, ctx, db)
		ok, diff := store.SameIssueSessionsForTest(got, want)
		if ok {
			t.Fatalf("control 3 unexpectedly matched main's group by (%v); expected missing row before fill", got)
		}
		if len(got) != 0 || !want[pair].Equal(t1100) {
			t.Fatalf("control 3 got %v want %v; expected empty issue_sessions against main's 11:00", got, want)
		}
		t.Logf("negative control 3 failed as required (two-statement recompute in case (vi)): %s", diff)
	})
}

// TestAWriterOfSeveralIssuesAndSessionsWaitsForAtMostOneFillBatch verifies the bound of one
// batch on a writer's wait:
//
//   - Pre-trigger events span three batches at IssueSessionsFillRows = 2.
//   - A helper holds issue_sessions_fill for update so batch 1 stalls after its work, before commit.
//   - A writer appends an event of session S1 on issue A and an event of session S2 on issue B in
//     one transaction through events.Broker.Append. Both inserts return while batch 1 is open
//     (deferred trigger).
//   - `set constraints events_issue_sessions_inserted immediate` waits for batch 1; while it waits,
//     a second batch's `lock table issue_sessions in exclusive mode nowait` fails with 55P03.
//   - Once batch 1 commits, the writer acquires ROW EXCLUSIVE on issue_sessions and reads the
//     fill's cursor inside its own transaction: it is batch 1's end (batch 2 did not run ahead of
//     the writer). Then the writer commits, the fill finishes, and issue_sessions equals main's
//     group by.
//
// Negative control: a keyed session lock (a lock per session bucket): batch 1 holds S1's lock,
// the writer waits for it, batch 2 takes S2's lock while the writer still waits, then batch 1
// commits; the writer waits a second time for batch 2 and reads batch 2's end from the cursor.
func TestAWriterOfSeveralIssuesAndSessionsWaitsForAtMostOneFillBatch(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 10, 1, 9, 0, 0, 0, time.UTC)

	seedThreeBatches := func(t *testing.T) *store.Store {
		t.Helper()
		ctx := testwait.Context(t)
		db := store.OpenMigratedTestStoreForTest(t, store.MigrationBeforeIssueSessionsForTest(t))
		seedProjectAndIssues(t, ctx, db, "WAIT", "A", "B", "P-1", "P-2", "P-3")
		// 5 pre-trigger events over P-1, P-2, P-3 -> 3 batches at IssueSessionsFillRows = 2:
		// batch 1 covers (P-1, 1..2), batch 2 covers (P-2, 1..2), batch 3 covers (P-3, 1).
		insertSessionEventRaw(t, ctx, db.Pool, "P-1", 1, "S1", base)
		insertSessionEventRaw(t, ctx, db.Pool, "P-1", 2, "S1", base.Add(1*time.Minute))
		insertSessionEventRaw(t, ctx, db.Pool, "P-2", 1, "S2", base.Add(2*time.Minute))
		insertSessionEventRaw(t, ctx, db.Pool, "P-2", 2, "S2", base.Add(3*time.Minute))
		insertSessionEventRaw(t, ctx, db.Pool, "P-3", 1, "S3", base.Add(4*time.Minute))
		if err := db.Migrate(ctx); err != nil {
			t.Fatalf("migrate to head: %v", err)
		}
		db.IssueSessionsFillRows = 2
		return db
	}

	t.Run("table_lock_bounds_writer_to_batch_1", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := seedThreeBatches(t)

		// Hold the progress row for update so batch 1 stalls after its work, before its commit.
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

		storetest.WaitForLockWaiters(t, holder, 1)

		writer, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin writer: %v", err)
		}
		defer writer.Rollback(context.Background())
		writerPID := backendPID(t, ctx, writer)

		broker := events.NewBroker()
		ikA, ikB := "A", "B"
		evA := model.Event{IssueKey: &ikA, Type: "comment.created", Actor: model.Actor{Kind: "session", ID: "S1"}, Payload: map[string]any{}}
		evB := model.Event{IssueKey: &ikB, Type: "comment.created", Actor: model.Actor{Kind: "session", ID: "S2"}, Payload: map[string]any{}}
		if err := broker.LockOwners(ctx, writer, evA, evB); err != nil {
			t.Fatalf("LockOwners: %v", err)
		}
		// Both appends return while batch 1 is open because the insert trigger is deferred.
		if _, err := broker.Append(ctx, writer, evA); err != nil {
			t.Fatalf("append (A, S1): %v", err)
		}
		if _, err := broker.Append(ctx, writer, evB); err != nil {
			t.Fatalf("append (B, S2): %v", err)
		}

		// Trigger fires immediately on set constraints immediate and waits for batch 1.
		triggerDone := make(chan error, 1)
		wg.Go(func() {
			_, err := writer.Exec(ctx, `set constraints events_issue_sessions_inserted immediate`)
			triggerDone <- err
		})

		storetest.WaitForLockWaiters(t, holder, 2)
		waitForPIDQueuedBehind(t, holder, writerPID)

		// While the writer waits for batch 1, a second batch's nowait fails with 55P03.
		probe, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin probe: %v", err)
		}
		defer probe.Rollback(context.Background())
		if _, err := probe.Exec(ctx, `lock table issue_sessions in exclusive mode nowait`); !isPGCode(err, "55P03") {
			t.Fatalf("second batch nowait while writer waits = %v, want SQLSTATE 55P03", err)
		}
		_ = probe.Rollback(ctx)

		// Let batch 1 commit; Postgres grants ROW EXCLUSIVE to the waiting writer ahead of batch 2.
		if err := holder.Rollback(ctx); err != nil {
			t.Fatalf("release holder: %v", err)
		}
		if err := testwait.Receive(t, "writer set constraints immediate after batch 1", triggerDone); err != nil {
			t.Fatalf("writer set constraints immediate: %v", err)
		}

		// Inside its own transaction, read the fill's cursor: must be batch 1's end (P-1, 2).
		var curIssue *string
		var curSeq *int32
		if err := writer.QueryRow(ctx, `select issue_key, seq from issue_sessions_fill`).Scan(&curIssue, &curSeq); err != nil {
			t.Fatalf("writer read cursor: %v", err)
		}
		if curIssue == nil || *curIssue != "P-1" || curSeq == nil || *curSeq != 2 {
			t.Fatalf("cursor after writer acquired lock = (%v, %v), want batch 1's end (P-1, 2)", curIssue, curSeq)
		}

		if err := writer.Commit(ctx); err != nil {
			t.Fatalf("commit writer: %v", err)
		}
		if err := testwait.Receive(t, "FillIssueSessions completion", fillDone); err != nil {
			t.Fatalf("FillIssueSessions: %v", err)
		}
		store.RequireSameIssueSessionsForTest(t, "after writer and fill", store.ReadIssueSessionsForTest(t, ctx, db), store.ReadMainIssueSessionsForTest(t, ctx, db))
	})

	// Negative control: the keyed session lock (a lock per session bucket). Batch 1 locks S1,
	// writer waits on S1, batch 2 locks S2 while writer still waits, batch 1 commits; writer waits
	// a second time on S2 and observes batch 2's end on the cursor.
	t.Run("control_keyed_session_lock_waits_for_two_batches", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := seedThreeBatches(t)

		// Replace the insert trigger function with a per-session keyed advisory lock.
		if _, err := db.Pool.Exec(ctx, `
			create or replace function events_issue_sessions_inserted() returns trigger language plpgsql as $$
			begin
				perform pg_advisory_xact_lock(776613, hashtext(new.actor->>'id'));
				insert into public.issue_sessions (issue_key, session_id, first_at)
				values (new.issue_key, new.actor->>'id', new.created_at)
				on conflict (issue_key, session_id) do update
				   set first_at = excluded.first_at
				 where excluded.first_at < public.issue_sessions.first_at;
				return null;
			end;
			$$;
		`); err != nil {
			t.Fatalf("install the keyed session lock trigger: %v", err)
		}

		// Control batch 1 holds S1's bucket lock.
		batch1, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin control batch 1: %v", err)
		}
		defer batch1.Rollback(context.Background())
		if _, err := batch1.Exec(ctx, `select pg_advisory_xact_lock(776613, hashtext('S1'))`); err != nil {
			t.Fatalf("batch 1 lock S1: %v", err)
		}

		writer, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin writer: %v", err)
		}
		defer writer.Rollback(context.Background())
		writerPID := backendPID(t, ctx, writer)

		broker := events.NewBroker()
		ikA, ikB := "A", "B"
		evA := model.Event{IssueKey: &ikA, Type: "comment.created", Actor: model.Actor{Kind: "session", ID: "S1"}, Payload: map[string]any{}}
		evB := model.Event{IssueKey: &ikB, Type: "comment.created", Actor: model.Actor{Kind: "session", ID: "S2"}, Payload: map[string]any{}}
		if err := broker.LockOwners(ctx, writer, evA, evB); err != nil {
			t.Fatalf("LockOwners: %v", err)
		}
		if _, err := broker.Append(ctx, writer, evA); err != nil {
			t.Fatalf("append (A, S1): %v", err)
		}
		if _, err := broker.Append(ctx, writer, evB); err != nil {
			t.Fatalf("append (B, S2): %v", err)
		}

		triggerDone := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := writer.Exec(ctx, `set constraints events_issue_sessions_inserted immediate`)
			triggerDone <- err
		})
		defer wg.Wait()

		// Writer waits on batch 1's lock of S1.
		storetest.WaitForLockWaiters(t, batch1, 1)
		waitForPIDQueuedBehind(t, batch1, writerPID)

		// While writer still waits on S1, control batch 2 takes S2's lock cleanly!
		batch2, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin control batch 2: %v", err)
		}
		defer batch2.Rollback(context.Background())
		if _, err := batch2.Exec(ctx, `select pg_advisory_xact_lock(776613, hashtext('S2'))`); err != nil {
			t.Fatalf("batch 2 lock S2: %v", err)
		}

		// Batch 1 advances the cursor to (P-1, 2) and commits.
		if _, err := batch1.Exec(ctx, `update issue_sessions_fill set issue_key = 'P-1', seq = 2`); err != nil {
			t.Fatalf("batch 1 advance cursor: %v", err)
		}
		if err := batch1.Commit(ctx); err != nil {
			t.Fatalf("commit batch 1: %v", err)
		}

		// Writer finishes S1's trigger, reaches S2's trigger, and waits A SECOND TIME behind batch 2.
		storetest.WaitForLockWaiters(t, batch2, 1)
		waitForPIDQueuedBehind(t, batch2, writerPID)

		// Batch 2 advances the cursor to (P-2, 2) and commits.
		if _, err := batch2.Exec(ctx, `update issue_sessions_fill set issue_key = 'P-2', seq = 2`); err != nil {
			t.Fatalf("batch 2 advance cursor: %v", err)
		}
		if err := batch2.Commit(ctx); err != nil {
			t.Fatalf("commit batch 2: %v", err)
		}

		if err := testwait.Receive(t, "control writer set constraints immediate", triggerDone); err != nil {
			t.Fatalf("control writer trigger: %v", err)
		}

		var curIssue *string
		var curSeq *int32
		if err := writer.QueryRow(ctx, `select issue_key, seq from issue_sessions_fill`).Scan(&curIssue, &curSeq); err != nil {
			t.Fatalf("control writer read cursor: %v", err)
		}
		if curIssue != nil && *curIssue == "P-1" && curSeq != nil && *curSeq == 2 {
			t.Fatalf("keyed session lock control unexpectedly saw batch 1's end (P-1, 2); expected writer to wait for batch 2")
		}
		if curIssue == nil || *curIssue != "P-2" || curSeq == nil || *curSeq != 2 {
			t.Fatalf("keyed session lock control cursor = (%v, %v), want batch 2's end (P-2, 2)", curIssue, curSeq)
		}
		t.Logf("negative control failed as required (keyed session lock): writer waited a second time and read cursor=(%s, %d) instead of batch 1's end (P-1, 2)", *curIssue, *curSeq)
	})
}

// TestTheFillNeverDeadlocksWithAWriter verifies that beside a running fill at
// IssueSessionsFillRows = 2:
//
//   - (i) a writer appending (B, S) then (A, S);
//   - (ii) a writer inserting events of two sessions, S2 then S1;
//   - (iii) `truncate events restart identity cascade`, whose trigger asks for issue_sessions;
//
// all end with no error, and issue_sessions equals main's group by (empty after the truncate).
//
// No wait is held past the server's deadlock_timeout. Once every wait of a case is queued behind
// the helper that stalls batch 1, nothing in the case moves, and the test reads the waits as a
// wait-for graph in one query (requireNoWaitCycle): a cycle in it, a deadlock, fails the test
// naming each backend on it. In (iii) the store's own timers run on a fake clock. After batch 1
// commits, the truncate holds ACCESS EXCLUSIVE on events and ROW EXCLUSIVE on issue_sessions, so a
// later batch's nowait fails with 55P03, and the fill's armed retry pause
// (store.FillRetryPauseForTest) is that fact. The test reads the graph at each poll while the
// truncate runs and while it waits for that pause, once more before the truncate commits, and then
// moves the clock past each armed pause until the fill returns.
//
// Negative control: a batch taking issue_sessions EXCLUSIVE and then waiting for ACCESS SHARE on
// events with no nowait, beside the truncate in (iii), fails with SQLSTATE 40P01 (deadlock
// detected).
func TestTheFillNeverDeadlocksWithAWriter(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 10, 1, 9, 0, 0, 0, time.UTC)

	seedPreTrigger := func(t *testing.T) *store.Store {
		t.Helper()
		ctx := testwait.Context(t)
		db := store.OpenMigratedTestStoreForTest(t, store.MigrationBeforeIssueSessionsForTest(t))
		seedProjectAndIssues(t, ctx, db, "DLK", "A", "B", "C")
		insertSessionEventRaw(t, ctx, db.Pool, "A", 1, "S1", base)
		insertSessionEventRaw(t, ctx, db.Pool, "A", 2, "S2", base.Add(1*time.Minute))
		insertSessionEventRaw(t, ctx, db.Pool, "B", 1, "S1", base.Add(2*time.Minute))
		insertSessionEventRaw(t, ctx, db.Pool, "B", 2, "S2", base.Add(3*time.Minute))
		insertSessionEventRaw(t, ctx, db.Pool, "C", 1, "S", base.Add(4*time.Minute))
		syncIssueLastSeq(t, ctx, db, "A")
		syncIssueLastSeq(t, ctx, db, "B")
		syncIssueLastSeq(t, ctx, db, "C")
		if err := db.Migrate(ctx); err != nil {
			t.Fatalf("migrate to head: %v", err)
		}
		db.IssueSessionsFillRows = 2
		return db
	}

	t.Run("case_i_writer_appends_B_S_then_A_S", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := seedPreTrigger(t)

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

		storetest.WaitForLockWaiters(t, holder, 1)

		writer, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin writer: %v", err)
		}
		defer writer.Rollback(context.Background())
		writerPID := backendPID(t, ctx, writer)

		broker := events.NewBroker()
		ikB, ikA := "B", "A"
		evB := model.Event{IssueKey: &ikB, Type: "comment.created", Actor: model.Actor{Kind: "session", ID: "S"}, Payload: map[string]any{}}
		evA := model.Event{IssueKey: &ikA, Type: "comment.created", Actor: model.Actor{Kind: "session", ID: "S"}, Payload: map[string]any{}}
		if err := broker.LockOwners(ctx, writer, evB, evA); err != nil {
			t.Fatalf("LockOwners: %v", err)
		}
		if _, err := broker.Append(ctx, writer, evB); err != nil {
			t.Fatalf("append (B, S): %v", err)
		}
		if _, err := broker.Append(ctx, writer, evA); err != nil {
			t.Fatalf("append (A, S): %v", err)
		}

		commitDone := make(chan error, 1)
		wg.Go(func() { commitDone <- writer.Commit(ctx) })

		storetest.WaitForLockWaiters(t, holder, 2)
		waitForPIDQueuedBehind(t, holder, writerPID)

		// Every wait of the case is queued, and nothing moves while the holder holds: batch 1 waits
		// on the holder, the writer's commit on batch 1's EXCLUSIVE on issue_sessions.
		requireNoWaitCycle(t, ctx, db, "while the writer's commit waits on batch 1")

		if err := holder.Rollback(ctx); err != nil {
			t.Fatalf("release holder: %v", err)
		}
		if err := testwait.Receive(t, "writer commit (B, S) then (A, S)", commitDone); err != nil {
			t.Fatalf("writer commit: %v", err)
		}
		if err := testwait.Receive(t, "FillIssueSessions completion", fillDone); err != nil {
			t.Fatalf("FillIssueSessions: %v", err)
		}
		store.RequireSameIssueSessionsForTest(t, "case (i)", store.ReadIssueSessionsForTest(t, ctx, db), store.ReadMainIssueSessionsForTest(t, ctx, db))
	})

	t.Run("case_ii_writer_inserts_S2_then_S1", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := seedPreTrigger(t)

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

		storetest.WaitForLockWaiters(t, holder, 1)

		writer, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin writer: %v", err)
		}
		defer writer.Rollback(context.Background())
		writerPID := backendPID(t, ctx, writer)

		insertSessionEventRaw(t, ctx, writer, "A", 3, "S2", base.Add(-1*time.Minute))
		insertSessionEventRaw(t, ctx, writer, "B", 3, "S1", base.Add(-2*time.Minute))

		commitDone := make(chan error, 1)
		wg.Go(func() { commitDone <- writer.Commit(ctx) })

		storetest.WaitForLockWaiters(t, holder, 2)
		waitForPIDQueuedBehind(t, holder, writerPID)

		// Every wait of the case is queued, and nothing moves while the holder holds: batch 1 waits
		// on the holder, the writer's commit on batch 1's EXCLUSIVE on issue_sessions.
		requireNoWaitCycle(t, ctx, db, "while the writer's commit waits on batch 1")

		if err := holder.Rollback(ctx); err != nil {
			t.Fatalf("release holder: %v", err)
		}
		if err := testwait.Receive(t, "writer commit S2 then S1", commitDone); err != nil {
			t.Fatalf("writer commit: %v", err)
		}
		if err := testwait.Receive(t, "FillIssueSessions completion", fillDone); err != nil {
			t.Fatalf("FillIssueSessions: %v", err)
		}
		store.RequireSameIssueSessionsForTest(t, "case (ii)", store.ReadIssueSessionsForTest(t, ctx, db), store.ReadMainIssueSessionsForTest(t, ctx, db))
	})

	t.Run("case_iii_truncate_events_beside_fill", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := seedPreTrigger(t)
		fake := store.FakeClockForTest(db)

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

		fillCtx, cancelFill := context.WithCancel(ctx)
		fillDone := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := db.FillIssueSessions(fillCtx)
			fillDone <- err
		})
		defer wg.Wait()
		// Deferred after wg.Wait, so it runs first: after a failure nothing moves the clock again,
		// and the cancel ends the fill's pause, or the statement it waits in.
		defer cancelFill()

		storetest.WaitForLockWaiters(t, holder, 1)

		truncTx, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin truncate tx: %v", err)
		}
		defer truncTx.Rollback(context.Background())
		truncPID := backendPID(t, ctx, truncTx)

		truncDone := make(chan error, 1)
		wg.Go(func() {
			_, err := truncTx.Exec(ctx, `truncate events restart identity cascade`)
			truncDone <- err
		})
		// Deferred after the truncate's rollback, so it runs first: after a failure, the fill's
		// cancel ends whatever the truncate waits on of the fill's, and the truncate's statement
		// returns before its transaction rolls back on the same connection.
		defer func() {
			cancelFill()
			wg.Wait()
		}()

		storetest.WaitForLockWaiters(t, holder, 2)
		waitForPIDQueuedBehind(t, holder, truncPID)

		// Every wait of the case is queued, and nothing moves while the holder holds: batch 1 waits
		// on the holder, the truncate on batch 1's ACCESS SHARE on events.
		requireNoWaitCycle(t, ctx, db, "while the truncate waits on batch 1's ACCESS SHARE on events")

		if err := holder.Rollback(ctx); err != nil {
			t.Fatalf("release holder: %v", err)
		}
		// Batch 1 commits, and the truncate takes ACCESS EXCLUSIVE on events, then its trigger ROW
		// EXCLUSIVE on issue_sessions. A batch that waited for one table's lock while it held the
		// other's would close a cycle with the truncate here, which the read at each poll names
		// before Postgres's deadlock check could end it.
		var truncErr error
		testwait.Until(t, "the truncate to return once batch 1 has committed, the wait-for graph read at each poll", func() (string, bool) {
			requireNoWaitCycle(t, ctx, db, "while the truncate runs after batch 1 committed")
			select {
			case truncErr = <-truncDone:
				return "the truncate returned", true
			default:
				return "the truncate has not returned", false
			}
		})
		if truncErr != nil {
			t.Fatalf("truncate events: %v", truncErr)
		}

		// The truncate holds both locks until it commits, so the fill's next batch fails its nowait
		// with 55P03, rolls back and arms its retry pause.
		var fillErr error
		fillReturned := false
		testwait.Until(t, "FillIssueSessions to arm its retry pause behind the truncate (a batch's nowait failed with 55P03), or to return", func() (string, bool) {
			requireNoWaitCycle(t, ctx, db, "while the fill retries behind the truncate")
			select {
			case fillErr = <-fillDone:
				fillReturned = true
				return "FillIssueSessions returned", true
			default:
			}
			if store.FillRetryPauseForTest(fake, false) {
				return "the fill armed its retry pause", true
			}
			return "the fill has neither returned nor armed its retry pause", false
		})
		if fillReturned {
			t.Fatalf("FillIssueSessions returned (err=%v) while the truncate held ACCESS EXCLUSIVE on events, want it to retry on 55P03 until the truncate commits", fillErr)
		}
		requireNoWaitCycle(t, ctx, db, "while the fill pauses behind the truncate's locks")

		if err := truncTx.Commit(ctx); err != nil {
			t.Fatalf("commit truncate: %v", err)
		}
		testwait.Until(t, "FillIssueSessions after the truncate committed, the test moving the store's clock past the fill's armed retry pause at each poll", func() (string, bool) {
			select {
			case fillErr = <-fillDone:
				return "FillIssueSessions returned", true
			default:
			}
			if store.FillRetryPauseForTest(fake, true) {
				return "moved the store's clock past the fill's retry pause; FillIssueSessions has not returned", false
			}
			return "FillIssueSessions has not returned, and the fill has armed no retry pause", false
		})
		if fillErr != nil {
			t.Fatalf("FillIssueSessions: %v", fillErr)
		}

		got := store.ReadIssueSessionsForTest(t, ctx, db)
		want := store.ReadMainIssueSessionsForTest(t, ctx, db)
		store.RequireSameIssueSessionsForTest(t, "case (iii) after truncate", got, want)
		if len(got) != 0 {
			t.Fatalf("case (iii): issue_sessions after truncate = %v, want empty", got)
		}
	})

	// Negative control: a batch taking issue_sessions EXCLUSIVE and then waiting for ACCESS SHARE
	// on events with no nowait, beside truncate events restart identity cascade, fails with
	// SQLSTATE 40P01 (deadlock detected).
	t.Run("control_batch_exclusive_then_blocking_access_share_deadlocks_with_truncate", func(t *testing.T) {
		t.Parallel()
		ctx := testwait.Context(t)
		db := seedPreTrigger(t)

		// Control batch takes EXCLUSIVE on issue_sessions first (reversed lock order, no nowait).
		ctrlBatch, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin control batch: %v", err)
		}
		defer ctrlBatch.Rollback(context.Background())
		if _, err := ctrlBatch.Exec(ctx, `lock table issue_sessions in exclusive mode`); err != nil {
			t.Fatalf("control batch lock issue_sessions: %v", err)
		}

		// Truncate takes ACCESS EXCLUSIVE on events, then its after-truncate trigger blocks on
		// ROW EXCLUSIVE on issue_sessions held by ctrlBatch.
		truncTx, err := db.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin truncate tx: %v", err)
		}
		defer truncTx.Rollback(context.Background())
		truncPID := backendPID(t, ctx, truncTx)

		truncDone := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := truncTx.Exec(ctx, `truncate events restart identity cascade`)
			truncDone <- err
		})
		defer wg.Wait()

		storetest.WaitForLockWaiters(t, ctrlBatch, 1)
		waitForPIDQueuedBehind(t, ctrlBatch, truncPID)

		// Now ctrlBatch asks for ACCESS SHARE on events with NO nowait -> closes the lock cycle!
		_, batchErr := ctrlBatch.Exec(ctx, `lock table events in access share mode`)
		if batchErr != nil {
			_ = ctrlBatch.Rollback(ctx)
		} else {
			_ = ctrlBatch.Commit(ctx)
		}
		truncErr := testwait.Receive(t, "control truncate result", truncDone)
		_ = truncTx.Rollback(context.Background())

		if !isPGCode(batchErr, "40P01") && !isPGCode(truncErr, "40P01") {
			t.Fatalf("control reverse-order lock beside truncate: batchErr=%v, truncErr=%v; want SQLSTATE 40P01 (deadlock detected)", batchErr, truncErr)
		}
		t.Logf("negative control failed as required (deadlock detected, SQLSTATE 40P01): batchErr=%v, truncErr=%v", batchErr, truncErr)
	})
}
