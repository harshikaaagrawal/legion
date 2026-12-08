package store

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// cursorFillCase is one boot fill of this release on CursorFill, with what the tests below need
// of it. The log test runs one body over every case, and the wait test over every case that has a
// wait fixture (seedWaiting), so each fill's own wiring - its progress row, its recompute, its
// lines and the exported calls the boot loop makes - runs under the same assertions.
type cursorFillCase struct {
	name string
	// fill is the package's instance of the fill. The log test makes its pass on a copy with a
	// smaller batch and progress period; every other pass is the exported call's (run).
	fill CursorFill
	// run makes the fill's pass and done reads its record, the calls the boot loop makes.
	run  func(*Store, context.Context) (int64, error)
	done func(*Store, context.Context) (bool, error)
	// batch is the fill's batch constant, the size the exported pass logs.
	batch int
	// The pass's five lines, the package's constants for the fill, so a fill that logs another's
	// lines fails here.
	beganLine, waitingLine, fillingLine, finishedLine, nothingLine string
	// tableVersion is the fill's first migration, which creates its projection's table.
	tableVersion int

	// seedLogged writes the log test's fixture: a project, count issues the projection lacks the
	// rows of, and what else the projection reads beside them.
	seedLogged func(t *testing.T, ctx context.Context, database *Store, count int)
	// filled, where set, holds the projection's rows after the log test's pass.
	filled func(t *testing.T, ctx context.Context, database *Store, count int)

	// seedWaiting writes the wait test's fixture before the fill's migrations run. The wait test
	// runs no case that has none: the fill of the fields priority_members stores has none.
	seedWaiting func(t *testing.T, ctx context.Context, database *Store)
	// whileWaiting, where set, holds the projection while the pass waits; inOlderTransaction, where
	// set, writes in the transaction older than the migration before it commits; and waited, where
	// set, holds the projection after the pass.
	whileWaiting       func(t *testing.T, ctx context.Context, database *Store)
	inOlderTransaction func(t *testing.T, ctx context.Context, tx pgx.Tx)
	waited             func(t *testing.T, ctx context.Context, database *Store)
}

// execFixture runs one statement of a test's fixture on database, failing the test with what it
// writes if the statement fails.
func execFixture(t *testing.T, ctx context.Context, database *Store, what, sql string, arguments ...any) {
	t.Helper()
	if _, err := database.Pool.Exec(ctx, sql, arguments...); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

// seedPriorityMembersLogged is the log test's fixture of the two fills of priority_members: a
// project, count issues, a priority tuple of the first, and no row of priority_members.
func seedPriorityMembersLogged(t *testing.T, ctx context.Context, database *Store, count int) {
	execFixture(t, ctx, database, "seed project", `insert into projects (key, name, default_assignee) values ('PMFL', 'Priority Fill', 'alice@d.example')`)
	execFixture(t, ctx, database, "seed issues", `
		insert into issues (key, project_key, number, title, created_by, rank)
		select 'PMFL-' || lpad(n::text, 2, '0'), 'PMFL', n, 'Issue ' || n, '{"kind":"user","id":"alice"}', lpad(n::text, 8, '0')
		from generate_series(1, $1::int) n
	`, count)
	execFixture(t, ctx, database, "seed priority tuple", `
		insert into priority_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted)
		values ('issue', 'PMFL-01', 'advances', 'priority', 'prio-a', now(), '{"kind":"user","id":"alice"}', 0, true)
	`)
	execFixture(t, ctx, database, "clear priority_members", `delete from priority_members`)
}

// cursorFillCases are the fills of priority_members (PriorityMembersFill), of the fields it
// stores (PriorityMembersFieldsFill) and of issue_resolved (IssueResolvedFill).
var cursorFillCases = []cursorFillCase{
	{
		name: "priority_members", fill: PriorityMembersFill,
		run: (*Store).FillPriorityMembers, done: (*Store).PriorityMembersFillDone, batch: PriorityMembersBatch,
		beganLine: priorityMembersFillBeganLine, waitingLine: priorityMembersFillWaitingLine,
		fillingLine: priorityMembersFillFillingLine, finishedLine: priorityMembersFillFinishedLine,
		nothingLine:  priorityMembersFillNothingLine,
		tableVersion: priorityMembersTableVersion,
		seedLogged:   seedPriorityMembersLogged,
		seedWaiting: func(t *testing.T, ctx context.Context, database *Store) {
			execFixture(t, ctx, database, "seed project", `insert into projects (key, name, default_assignee) values ('XIDW', 'Xid Wait', 'alice@d.example')`)
			execFixture(t, ctx, database, "seed issue", `
		insert into issues (key, project_key, number, title, created_by, rank)
		values ('XIDW-1', 'XIDW', 1, 'Root', '{"kind":"user","id":"alice"}', '00000001')
	`)
		},
	},
	{
		name: "priority_members_fields", fill: PriorityMembersFieldsFill,
		run: (*Store).FillPriorityMembersFields, done: (*Store).PriorityMembersFieldsFillDone, batch: PriorityMembersBatch,
		beganLine: priorityMembersFieldsFillBeganLine, waitingLine: priorityMembersFieldsFillWaitingLine,
		fillingLine: priorityMembersFieldsFillFillingLine, finishedLine: priorityMembersFieldsFillFinishedLine,
		nothingLine: priorityMembersFieldsFillNothingLine,
		seedLogged:  seedPriorityMembersLogged,
	},
	{
		name: "issue_resolved", fill: IssueResolvedFill,
		run: (*Store).FillIssueResolved, done: (*Store).IssueResolvedFillDone, batch: IssueResolvedBatch,
		beganLine: issueResolvedFillBeganLine, waitingLine: issueResolvedFillWaitingLine,
		fillingLine: issueResolvedFillFillingLine, finishedLine: issueResolvedFillFinishedLine,
		nothingLine:  issueResolvedFillNothingLine,
		tableVersion: issueResolvedTableVersion,
		seedLogged: func(t *testing.T, ctx context.Context, database *Store, count int) {
			execFixture(t, ctx, database, "seed project", `insert into projects (key, name, default_assignee) values ('IRFL', 'Resolved Fill', 'alice@d.example')`)
			execFixture(t, ctx, database, "seed issues", `
		insert into issues (key, project_key, number, title, parent_key, priority, created_by, rank)
		select 'IRFL-' || lpad(n::text, 2, '0'), 'IRFL', n, 'Issue ' || n,
		       case when n > 1 then 'IRFL-01' end, case when n = 1 then 2 end,
		       '{"kind":"user","id":"alice"}', lpad(n::text, 8, '0')
		from generate_series(1, $1::int) n
		order by n
	`, count)
			execFixture(t, ctx, database, "clear issue_resolved", `delete from issue_resolved`)
		},
		filled: func(t *testing.T, ctx context.Context, database *Store, count int) {
			var inherited int
			if err := database.Pool.QueryRow(ctx, `
		select count(*) from issue_resolved
		where issue_key like 'IRFL-%' and priority = 2
		  and priority_source is not distinct from case when issue_key = 'IRFL-01' then null else 'IRFL-01' end`).Scan(&inherited); err != nil {
				t.Fatalf("count the filled rows: %v", err)
			}
			if inherited != count {
				t.Errorf("the fill wrote %d rows that resolve IRFL-01's priority, want %d", inherited, count)
			}
		},
		// A root and its child written before the triggers exist, so no trigger fires for them:
		// neither has a row while the fill waits, and each resolves its values from the chain after
		// it, which the fill alone can have written. A child the older transaction writes under the
		// root once the triggers exist resolves the root's values too.
		seedWaiting: func(t *testing.T, ctx context.Context, database *Store) {
			execFixture(t, ctx, database, "seed project", `insert into projects (key, name, default_assignee) values ('IRXW', 'Xid Wait', 'alice@d.example')`)
			execFixture(t, ctx, database, "seed the issues written before the triggers", `
		insert into issues (key, project_key, number, title, parent_key, priority, repo, created_by, rank)
		values ('IRXW-1', 'IRXW', 1, 'Root', null, 0, 'acme/irxw', '{"kind":"user","id":"alice"}', '00000001'),
		       ('IRXW-3', 'IRXW', 3, 'Written before the triggers', 'IRXW-1', null, null, '{"kind":"user","id":"alice"}', '00000003')
	`)
		},
		whileWaiting: func(t *testing.T, ctx context.Context, database *Store) {
			var early int
			if err := database.Pool.QueryRow(ctx, `select count(*) from issue_resolved where issue_key in ('IRXW-1', 'IRXW-3')`).Scan(&early); err != nil {
				t.Fatalf("count the rows of the issues written before the triggers: %v", err)
			}
			if early != 0 {
				t.Fatalf("issue_resolved holds %d rows of the issues written before the triggers while the fill waits, want none", early)
			}
		},
		inOlderTransaction: func(t *testing.T, ctx context.Context, tx pgx.Tx) {
			if _, err := tx.Exec(ctx, `
		insert into issues (key, project_key, number, title, parent_key, created_by, rank)
		values ('IRXW-2', 'IRXW', 2, 'Child', 'IRXW-1', '{"kind":"user","id":"alice"}', '00000002')
	`); err != nil {
				t.Fatalf("write the child in the pre-migration transaction: %v", err)
			}
		},
		waited: func(t *testing.T, ctx context.Context, database *Store) {
			for _, want := range []struct {
				key, repo, source string
			}{
				{"IRXW-1", "acme/irxw", ""},
				{"IRXW-3", "acme/irxw", "IRXW-1"},
				{"IRXW-2", "acme/irxw", "IRXW-1"},
			} {
				var repo, source string
				var priority *int16
				if err := database.Pool.QueryRow(ctx, `select coalesce(repo, ''), priority, coalesce(priority_source, '') from issue_resolved where issue_key = $1`, want.key).Scan(&repo, &priority, &source); err != nil {
					t.Fatalf("read %s's row after the fill: %v", want.key, err)
				}
				if repo != want.repo || priority == nil || *priority != 0 || source != want.source {
					t.Errorf("after the fill %s's row resolves repository %q and priority %v from %q, want %q and 0 from %q", want.key, repo, priority, source, want.repo, want.source)
				}
			}
		},
	},
}

// TestEachCursorFillLogsItsStartItsProgressAndItsFinish verifies, of each fill, that a pass of
// several batches writes the projection of every issue it lacks, logs its start, intermediate
// progress lines, and its finish with issue and batch counts and duration, and that the exported
// pass logs its single nothing-to-do line when called again after done is true.
func TestEachCursorFillLogsItsStartItsProgressAndItsFinish(t *testing.T) {
	// Not parallel: it swaps the default logger (logtest.SetDefault), whose lines it reads, and so
	// does each of its subtests.
	for _, fill := range cursorFillCases {
		t.Run(fill.name, func(t *testing.T) {
			ctx := context.Background()
			database := openMigratedTestStore(t, latestVersion)
			const issueCount = 12
			fill.seedLogged(t, ctx, database, issueCount)

			// A pass of four issues a batch, which logs where it has got to after every batch.
			paced := fill.fill
			paced.batchSize, paced.progressEvery = 4, 0
			records := &logtest.Recorder{}
			logtest.SetDefault(t, records)

			if done, err := fill.done(database, ctx); err != nil || done {
				t.Fatalf("%s.done = %t (%v) before the fill ran, want false", fill.fill.table, done, err)
			}
			processed, err := paced.Run(ctx, database)
			if err != nil {
				t.Fatalf("fill %s: %v", fill.name, err)
			}
			if processed != issueCount {
				t.Errorf("the %s fill processed %d issues, want %d", fill.name, processed, issueCount)
			}
			done, err := fill.done(database, ctx)
			if err != nil {
				t.Fatalf("read %s.done after the fill: %v", fill.fill.table, err)
			}
			if !done {
				t.Errorf("%s.done = false after the fill finished, want true", fill.fill.table)
			}
			if fill.filled != nil {
				fill.filled(t, ctx, database, issueCount)
			}

			began := oneLine(t, records, fill.beganLine)
			if from := loggedAttr(t, began, "from_key").String(); from != "" {
				t.Errorf("from_key = %q, want empty cursor", from)
			}
			if batch := loggedAttr(t, began, "batch").Int64(); batch != 4 {
				t.Errorf("batch = %d, want 4", batch)
			}
			filling := loggedLines(records, fill.fillingLine)
			if len(filling) == 0 {
				t.Fatal("expected at least one intermediate progress line")
			}
			var climbed int64
			for _, line := range filling {
				issues := loggedAttr(t, line, "issues").Int64()
				if issues <= climbed {
					t.Errorf("progress issues = %d after %d; want strictly increasing", issues, climbed)
				}
				climbed = issues
			}
			finished := oneLine(t, records, fill.finishedLine)
			if issues := loggedAttr(t, finished, "issues").Int64(); issues != issueCount {
				t.Errorf("finish issues = %d, want %d", issues, issueCount)
			}
			if batches := loggedAttr(t, finished, "batches").Int64(); batches < 3 {
				t.Errorf("finish batches = %d, want >= 3", batches)
			}
			if duration := loggedAttr(t, finished, "duration").Duration(); duration <= 0 {
				t.Errorf("finish duration = %v, want > 0", duration)
			}

			// A second call reads done = true and logs nothing-to-do once.
			after := &logtest.Recorder{}
			restore := logtest.Swap(t, after)
			defer restore()
			again, err := fill.run(database, ctx)
			if err != nil {
				t.Fatalf("run the finished %s fill again: %v", fill.name, err)
			}
			if again != 0 {
				t.Errorf("a second %s fill processed %d issues, want 0", fill.name, again)
			}
			oneLine(t, after, fill.nothingLine)
		})
	}
}

// TestEachCursorFillWaitsForTransactionsOlderThanTheMigration proves, of each fill that has a wait
// fixture (seedWaiting), that its exported pass holds off until every transaction whose xid is at
// or below its progress row's migration_xid has ended, keeping the row's done false throughout that
// wait, and that it then makes its pass at its batch constant. The store is migrated to the version
// before the fill's first migration, as a deployment stands before its release, and the fixture
// written there fires no trigger of the fill's projection.
func TestEachCursorFillWaitsForTransactionsOlderThanTheMigration(t *testing.T) {
	// Not parallel: it swaps the default logger (logtest.SetDefault), whose waiting line it reads,
	// and so does each of its subtests.
	for _, fill := range cursorFillCases {
		if fill.seedWaiting == nil {
			continue
		}
		t.Run(fill.name, func(t *testing.T) {
			ctx := context.Background()
			database := openMigratedTestStore(t, migrationBefore(t, fill.tableVersion))
			fill.seedWaiting(t, ctx, database)

			// A transaction opened before the fill's migrations run, with an xid strictly older than
			// its progress row's migration_xid.
			oldConn, err := pgx.ConnectConfig(ctx, database.Pool.Config().ConnConfig)
			if err != nil {
				t.Fatalf("connect the pre-migration writer: %v", err)
			}
			defer oldConn.Close(ctx)
			oldTx, err := oldConn.Begin(ctx)
			if err != nil {
				t.Fatalf("begin the pre-migration transaction: %v", err)
			}
			defer oldTx.Rollback(ctx)
			if _, err := oldTx.Exec(ctx, `select pg_current_xact_id()`); err != nil {
				t.Fatalf("assign an xid to the pre-migration transaction: %v", err)
			}
			if err := database.Migrate(ctx); err != nil {
				t.Fatalf("migrate with the pre-migration transaction open: %v", err)
			}

			records := &logtest.Recorder{}
			logtest.SetDefault(t, records)
			fillDone := make(chan error, 1)
			go func() {
				_, err := fill.run(database, ctx)
				fillDone <- err
			}()
			testwait.Eventually(t, "the "+fill.name+" fill to wait for the pre-migration xid", func() bool {
				return len(loggedLines(records, fill.waitingLine)) > 0
			})
			if done, err := fill.done(database, ctx); err != nil || done {
				t.Fatalf("%s.done = %t (%v) while a pre-migration transaction was still open, want false", fill.fill.table, done, err)
			}
			if fill.whileWaiting != nil {
				fill.whileWaiting(t, ctx, database)
			}
			select {
			case err := <-fillDone:
				t.Fatalf("the %s fill returned early (%v) while a pre-migration transaction was still open", fill.name, err)
			default:
			}

			if fill.inOlderTransaction != nil {
				fill.inOlderTransaction(t, ctx, oldTx)
			}
			if err := oldTx.Commit(ctx); err != nil {
				t.Fatalf("commit the pre-migration transaction: %v", err)
			}
			if err := testwait.Receive(t, "the "+fill.name+" fill to finish after the pre-migration transaction committed", fillDone); err != nil {
				t.Fatalf("the %s fill failed: %v", fill.name, err)
			}
			if batch := loggedAttr(t, oneLine(t, records, fill.beganLine), "batch").Int64(); batch != int64(fill.batch) {
				t.Errorf("the %s fill began with batch = %d, want its batch constant %d", fill.name, batch, fill.batch)
			}
			if fill.waited != nil {
				fill.waited(t, ctx, database)
			}
			done, err := fill.done(database, ctx)
			if err != nil {
				t.Fatalf("read %s.done after the fill: %v", fill.fill.table, err)
			}
			if !done {
				t.Errorf("%s.done = false after the fill completed, want true", fill.fill.table)
			}
		})
	}
}
