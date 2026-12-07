package store

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The first and the last of issue_resolved's migrations: the table with its triggers on issues,
// then the triggers on issue_components, then the fill's progress row.
const (
	issueResolvedTableVersion = 20261205103100
	issueResolvedFillVersion  = 20261205103102
)

// issueResolvedMigrationFiles are the three migrations of issue_resolved, in the order a runner
// applies them: each trigger migration takes SHARE ROW EXCLUSIVE on its one table and names that
// table alone, and the fill's progress row locks no existing table.
var issueResolvedMigrationFiles = []migrationLockSpec{
	{"20261205103100_issue_resolved.up.sql", map[string][]string{"issues": {"ShareRowExclusiveLock"}},
		"set and create table and create function and create trigger", []string{"issues"}},
	{"20261205103101_issue_resolved_components.up.sql", map[string][]string{"issue_components": {"ShareRowExclusiveLock"}},
		"set and create function and create trigger", []string{"issue_components"}},
	{"20261205103102_issue_resolved_fill.up.sql", map[string][]string{}, "", []string{"issue_resolved_fill"}},
}

// TestTheIssueResolvedMigrationsTakeNoAccessExclusiveLockOnReadTables proves that applying the
// three issue_resolved migrations waits for no reader and takes no ACCESS EXCLUSIVE lock on an
// existing table, and that each takes SHARE ROW EXCLUSIVE on one existing table at most, as
// TestPriorityMembersMigrationsTakeNoAccessExclusiveLockOnReadTables proves of priority_members'
// (requireMigrationsTakeNoAccessExclusiveLock says how).
//
// Negative controls: an `alter table issues add column zz int;` added to 20261205103100 asks ACCESS
// EXCLUSIVE on issues, which the reader holds, and the test fails naming issues and
// AccessExclusiveLock as soon as that request waits; an INSERT statement added to 20261205103100
// removes its catalog-only exemption and fails the 1-byte census check.
func TestTheIssueResolvedMigrationsTakeNoAccessExclusiveLockOnReadTables(t *testing.T) {
	t.Parallel()
	requireMigrationsTakeNoAccessExclusiveLock(t, issueResolvedTableVersion, issueResolvedFillVersion, issueResolvedMigrationFiles, nil)
}

// TestTheIssueResolvedMigrationsApplyBesideWritesInBothLockOrders proves that the three
// issue_resolved migrations apply beside two writes that lock issue_components and issues in
// opposite orders, that neither write ever waits on a session that waits on it, and that no
// migration of the set locks both tables, as
// TestThePriorityMembersMigrationsApplyBesideWritesInBothLockOrders proves of priority_members'
// (requireMigrationsApplyBesideWritesInBothLockOrders says how). The two writes:
//
//   - a component write, which inserts an issue's issue_components row and then appends the
//     issue's event, whose append runs `update issues … where issues.key = $1` (events/broker.go);
//   - an issue write, which inserts an issue with a parent and then its issue_components row, as an
//     issue made with its components writes them (api/issue_create.go).
//
// 20261205103100 takes SHARE ROW EXCLUSIVE on issues and 20261205103101 on issue_components, each
// in a migration of its own, so neither holds one table while it waits for the other: once the
// issue write commits, the first applies and lets the component write's event through, and the
// second waits only for that write's commit. That is the structure the deploy of these migrations
// needs: each migration locks at most one existing table, so a write waits behind a migration for
// at most the runner's lock_timeout. This test's two-table check holds it, and so does
// TestTheIssueResolvedMigrationsTakeNoAccessExclusiveLockOnReadTables.
//
// Negative control: one migration that creates the triggers on both tables, 20261205103101's
// function and triggers moved into 20261205103100, 20261205103101 removed with its census, and
// its entry removed from issueResolvedMigrationFiles. The two-table check fails it on every
// machine, naming 20261205103100, issues and issue_components, since it reads the migration's
// statements and no timing. The cycle read fails it only when the cycle forms before the
// migration's 500 ms lock_timeout ends its first attempt, reading the component write waiting on
// the migration's backend while that backend waits on the component write; where that attempt
// gives up first, the second applies with no write open and no cycle forms.
func TestTheIssueResolvedMigrationsApplyBesideWritesInBothLockOrders(t *testing.T) {
	t.Parallel()
	const insertComponents = `insert into issue_components (issue_key, mode, reason) values ($1, 'none', 'Lock order')`
	requireMigrationsApplyBesideWritesInBothLockOrders(t, migrationLockOrder{
		projection: "issue_resolved",
		first:      issueResolvedTableVersion,
		last:       issueResolvedFillVersion,
		count:      len(issueResolvedMigrationFiles),
		tables:     [2]string{"issues", "issue_components"},
		setup: []lockOrderStatement{
			{"the project", `insert into projects (key, name, default_assignee) values ('IRLO', 'Lock order', 'alice@d.example')`, nil},
			{"the parent issue", `
		insert into issues (key, project_key, number, title, created_by, rank)
		values ('IRLO-1', 'IRLO', 1, 'Parent', '{"kind":"user","id":"alice"}', '00000001')`, nil},
		},
		held: lockOrderWrite{name: "component write",
			first:     lockOrderStatement{"attachment", insertComponents, []any{"IRLO-1"}},
			second:    lockOrderStatement{"event", `update issues set last_seq = last_seq + 1 where issues.key = $1`, []any{"IRLO-1"}},
			committed: `select exists (select from issue_components where issue_key = 'IRLO-1')`},
		other: lockOrderWrite{name: "issue write",
			first: lockOrderStatement{"issue", `
		insert into issues (key, project_key, number, title, parent_key, created_by, rank)
		values ('IRLO-2', 'IRLO', 2, 'Child', 'IRLO-1', '{"kind":"user","id":"alice"}', '00000002')`, nil},
			second:    lockOrderStatement{"attachment", insertComponents, []any{"IRLO-2"}},
			committed: `select exists (select from issues where key = 'IRLO-2') and exists (select from issue_components where issue_key = 'IRLO-2')`},
	})
}

// TestIssueResolvedRecomputeRefusesAFixedSnapshot holds issue_resolved_recompute, the table's one
// writer, to refusing REPEATABLE READ and SERIALIZABLE, under which its reads would not see a write
// committed while it waited for the lock, and to running under READ COMMITTED.
func TestIssueResolvedRecomputeRefusesAFixedSnapshot(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := openMigratedTestStore(t, issueResolvedFillVersion)
	for _, isolation := range []pgx.TxIsoLevel{pgx.RepeatableRead, pgx.Serializable, pgx.ReadCommitted} {
		tx, err := database.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: isolation})
		if err != nil {
			t.Fatalf("begin %s: %v", isolation, err)
		}
		_, err = tx.Exec(ctx, `select public.issue_resolved_recompute(array['NONE-1'], true)`)
		_ = tx.Rollback(ctx)
		var pgErr *pgconn.PgError
		refused := errors.As(err, &pgErr) && pgErr.Code == "55000"
		if want := isolation != pgx.ReadCommitted; refused != want {
			t.Errorf("issue_resolved_recompute under %s: refused %t (%v), want refused %t", isolation, refused, err, want)
		}
	}
}

// TestAnIssueDeleteTakesItsIssueResolvedRow holds issue_resolved's key to issues (on delete
// cascade, 20261205103100): an issue's delete takes the issue's row with it and leaves the row of
// the issue above it, so no row outlives its issue.
func TestAnIssueDeleteTakesItsIssueResolvedRow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := openMigratedTestStore(t, issueResolvedFillVersion)
	if _, err := database.Pool.Exec(ctx, `insert into projects (key, name, default_assignee) values ('IRDL', 'Resolved Delete', 'alice@d.example')`); err != nil {
		t.Fatalf("seed project: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `
		insert into issues (key, project_key, number, title, parent_key, priority, created_by, rank)
		values ('IRDL-1', 'IRDL', 1, 'Root', null, 1, '{"kind":"user","id":"alice"}', '00000001'),
		       ('IRDL-2', 'IRDL', 2, 'Child', 'IRDL-1', null, '{"kind":"user","id":"alice"}', '00000002')
	`); err != nil {
		t.Fatalf("seed issues: %v", err)
	}
	rows := func() []string {
		t.Helper()
		var keys []string
		if err := database.Pool.QueryRow(ctx, `select coalesce(array_agg(issue_key order by issue_key), '{}') from issue_resolved where issue_key like 'IRDL-%'`).Scan(&keys); err != nil {
			t.Fatalf("read the rows of IRDL: %v", err)
		}
		return keys
	}
	if got := rows(); !slices.Equal(got, []string{"IRDL-1", "IRDL-2"}) {
		t.Fatalf("issue_resolved holds rows %v after the inserts, want IRDL-1 and IRDL-2", got)
	}
	if _, err := database.Pool.Exec(ctx, `delete from issues where key = 'IRDL-2'`); err != nil {
		t.Fatalf("delete IRDL-2: %v", err)
	}
	if got := rows(); !slices.Equal(got, []string{"IRDL-1"}) {
		t.Fatalf("issue_resolved holds rows %v after IRDL-2's delete, want IRDL-1 alone", got)
	}
}

// TestTheIssueResolvedFillLogsItsStartItsProgressAndItsFinish verifies that FillIssueResolved
// writes the row of every issue the table lacks, logs its start, intermediate progress lines, and
// its finish with issue and batch counts and duration, and logs its single nothing-to-do line when
// called again after done is true.
func TestTheIssueResolvedFillLogsItsStartItsProgressAndItsFinish(t *testing.T) {
	// Not parallel: it swaps the default logger (logtest.SetDefault) and the package's batch size
	// and progress period, which every fill of this package reads.
	ctx := context.Background()
	database := openMigratedTestStore(t, latestVersion)

	const issueCount = 12
	if _, err := database.Pool.Exec(ctx, `insert into projects (key, name, default_assignee) values ('IRFL', 'Resolved Fill', 'alice@d.example')`); err != nil {
		t.Fatalf("seed project: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `
		insert into issues (key, project_key, number, title, parent_key, priority, created_by, rank)
		select 'IRFL-' || lpad(n::text, 2, '0'), 'IRFL', n, 'Issue ' || n,
		       case when n > 1 then 'IRFL-01' end, case when n = 1 then 2 end,
		       '{"kind":"user","id":"alice"}', lpad(n::text, 8, '0')
		from generate_series(1, $1::int) n
		order by n
	`, issueCount); err != nil {
		t.Fatalf("seed issues: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `delete from issue_resolved`); err != nil {
		t.Fatalf("clear issue_resolved: %v", err)
	}

	setCursorFillPace(t, &IssueResolvedFill, 4, 0)
	records := &logtest.Recorder{}
	logtest.SetDefault(t, records)

	if done, err := database.IssueResolvedFillDone(ctx); err != nil || done {
		t.Fatalf("issue_resolved_fill.done = %t (%v) before the fill ran, want false", done, err)
	}
	processed, err := database.FillIssueResolved(ctx)
	if err != nil {
		t.Fatalf("fill issue_resolved: %v", err)
	}
	if processed != issueCount {
		t.Errorf("FillIssueResolved processed %d issues, want %d", processed, issueCount)
	}
	if done, err := database.IssueResolvedFillDone(ctx); err != nil || !done {
		t.Errorf("issue_resolved_fill.done = %t (%v) after the fill finished, want true", done, err)
	}
	var inherited int
	if err := database.Pool.QueryRow(ctx, `
		select count(*) from issue_resolved
		where issue_key like 'IRFL-%' and priority = 2
		  and priority_source is not distinct from case when issue_key = 'IRFL-01' then null else 'IRFL-01' end`).Scan(&inherited); err != nil {
		t.Fatalf("count the filled rows: %v", err)
	}
	if inherited != issueCount {
		t.Errorf("the fill wrote %d rows that resolve IRFL-01's priority, want %d", inherited, issueCount)
	}

	began := oneLine(t, records, issueResolvedFillBeganLine)
	if from := loggedAttr(t, began, "from_key").String(); from != "" {
		t.Errorf("from_key = %q, want empty cursor", from)
	}
	if batch := loggedAttr(t, began, "batch").Int64(); batch != 4 {
		t.Errorf("batch = %d, want 4", batch)
	}
	filling := loggedLines(records, issueResolvedFillFillingLine)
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
	finished := oneLine(t, records, issueResolvedFillFinishedLine)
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
	again, err := database.FillIssueResolved(ctx)
	if err != nil {
		t.Fatalf("run the finished fill again: %v", err)
	}
	if again != 0 {
		t.Errorf("a second FillIssueResolved processed %d issues, want 0", again)
	}
	oneLine(t, after, issueResolvedFillNothingLine)
}

// TestIssueResolvedFillWaitsForTransactionsOlderThanTheMigration proves that FillIssueResolved
// holds off until every transaction whose xid is at or below issue_resolved_fill.migration_xid has
// ended, keeping issue_resolved_fill.done false throughout that wait, and that it then writes the
// rows the triggers never wrote. The store is migrated to the version before 20261205103100, as a
// deployment stands before this release, and a root and its child are written there, so no
// trigger fires for them: neither has a row while the fill waits, and each resolves its values
// from the chain after it, which the fill alone can have written. A child the older transaction
// writes under the root once the triggers exist resolves the root's values too.
func TestIssueResolvedFillWaitsForTransactionsOlderThanTheMigration(t *testing.T) {
	// Not parallel: it swaps the default logger (logtest.SetDefault), whose waiting line it reads.
	ctx := context.Background()
	database := openMigratedTestStore(t, migrationBefore(t, issueResolvedTableVersion))
	if _, err := database.Pool.Exec(ctx, `insert into projects (key, name, default_assignee) values ('IRXW', 'Xid Wait', 'alice@d.example')`); err != nil {
		t.Fatalf("seed project: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `
		insert into issues (key, project_key, number, title, parent_key, priority, repo, created_by, rank)
		values ('IRXW-1', 'IRXW', 1, 'Root', null, 0, 'acme/irxw', '{"kind":"user","id":"alice"}', '00000001'),
		       ('IRXW-3', 'IRXW', 3, 'Written before the triggers', 'IRXW-1', null, null, '{"kind":"user","id":"alice"}', '00000003')
	`); err != nil {
		t.Fatalf("seed the issues written before the triggers: %v", err)
	}

	// A transaction opened before the issue_resolved migrations run, with an xid strictly older
	// than 20261205103102's migration_xid, which writes a child under the root once they have.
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
		_, err := database.FillIssueResolved(ctx)
		fillDone <- err
	}()
	testwait.Eventually(t, "FillIssueResolved to wait for the pre-migration xid", func() bool {
		return len(loggedLines(records, issueResolvedFillWaitingLine)) > 0
	})
	if done, err := database.IssueResolvedFillDone(ctx); err != nil || done {
		t.Fatalf("issue_resolved_fill.done = %t (%v) while a pre-migration transaction was still open, want false", done, err)
	}
	var early int
	if err := database.Pool.QueryRow(ctx, `select count(*) from issue_resolved where issue_key in ('IRXW-1', 'IRXW-3')`).Scan(&early); err != nil {
		t.Fatalf("count the rows of the issues written before the triggers: %v", err)
	}
	if early != 0 {
		t.Fatalf("issue_resolved holds %d rows of the issues written before the triggers while the fill waits, want none", early)
	}
	select {
	case err := <-fillDone:
		t.Fatalf("FillIssueResolved returned early (%v) while a pre-migration transaction was still open", err)
	default:
	}

	if _, err := oldTx.Exec(ctx, `
		insert into issues (key, project_key, number, title, parent_key, created_by, rank)
		values ('IRXW-2', 'IRXW', 2, 'Child', 'IRXW-1', '{"kind":"user","id":"alice"}', '00000002')
	`); err != nil {
		t.Fatalf("write the child in the pre-migration transaction: %v", err)
	}
	if err := oldTx.Commit(ctx); err != nil {
		t.Fatalf("commit the pre-migration transaction: %v", err)
	}
	if err := testwait.Receive(t, "FillIssueResolved to finish after the pre-migration transaction committed", fillDone); err != nil {
		t.Fatalf("FillIssueResolved failed: %v", err)
	}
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
	if done, err := database.IssueResolvedFillDone(ctx); err != nil || !done {
		t.Errorf("issue_resolved_fill.done = %t (%v) after the fill completed, want true", done, err)
	}
}
