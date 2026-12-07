package store

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// setCursorFillPace sets fill's batch size and progress period for the length of t, so a test
// forces a multi-batch pass over a small fixture and sees its progress lines.
func setCursorFillPace(t *testing.T, fill *CursorFill, size int, every time.Duration) {
	t.Helper()
	prevSize, prevEvery := *fill.batchSize, *fill.progressEvery
	t.Cleanup(func() { *fill.batchSize, *fill.progressEvery = prevSize, prevEvery })
	*fill.batchSize, *fill.progressEvery = size, every
}

// TestThePriorityMembersFillLogsItsStartItsProgressAndItsFinish verifies that FillPriorityMembers
// logs its start, intermediate progress lines, finish line with issue/batch counts and duration,
// and logs its single nothing-to-do line when called again after done is true.
func TestThePriorityMembersFillLogsItsStartItsProgressAndItsFinish(t *testing.T) {
	// Not parallel: it swaps the default logger (logtest.SetDefault) and the batch size and the
	// progress interval every fill of this package reads.
	priorityMembersPassLogs(t, &PriorityMembersFill)
}

// TestThePriorityMembersFieldsFillLogsItsStartItsProgressAndItsFinish verifies the same lines of
// FillPriorityMembersFields, the fill of the fields priority_members stores, with its own record
// (priority_members_fields_fill) read done before and after.
func TestThePriorityMembersFieldsFillLogsItsStartItsProgressAndItsFinish(t *testing.T) {
	// Not parallel: it swaps the default logger (logtest.SetDefault) and the batch size and the
	// progress interval every fill of this package reads.
	priorityMembersPassLogs(t, &PriorityMembersFieldsFill)
}

// priorityMembersPassLogs runs pass over a fresh store of 12 issues in batches of 4, and holds the
// lines it logs and its record's done before and after, then runs it again and holds it to its
// nothing-to-do line.
func priorityMembersPassLogs(t *testing.T, pass *CursorFill) {
	t.Helper()
	ctx := context.Background()
	database := openMigratedTestStore(t, latestVersion)

	const issueCount = 12
	if _, err := database.Pool.Exec(ctx, `insert into projects (key, name, default_assignee) values ('PMFL', 'Priority Fill', 'alice@d.example')`); err != nil {
		t.Fatalf("seed project: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `
		insert into issues (key, project_key, number, title, created_by, rank)
		select 'PMFL-' || lpad(n::text, 2, '0'), 'PMFL', n, 'Issue ' || n, '{"kind":"user","id":"alice"}', lpad(n::text, 8, '0')
		from generate_series(1, $1::int) n
	`, issueCount); err != nil {
		t.Fatalf("seed issues: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `
		insert into priority_tuples (from_kind, from_id, kind, to_kind, to_id, at, who, source_event, asserted)
		values ('issue', 'PMFL-01', 'advances', 'priority', 'prio-a', now(), '{"kind":"user","id":"alice"}', 0, true)
	`); err != nil {
		t.Fatalf("seed priority tuple: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `delete from priority_members`); err != nil {
		t.Fatalf("clear priority_members: %v", err)
	}

	setCursorFillPace(t, pass, 4, 0)
	records := &logtest.Recorder{}
	logtest.SetDefault(t, records)

	doneBefore, err := pass.Done(ctx, database)
	if err != nil {
		t.Fatalf("read done before fill: %v", err)
	}
	if doneBefore {
		t.Fatalf("%s.done = true before fill ran, want false", pass.table)
	}

	processed, err := pass.Run(ctx, database)
	if err != nil {
		t.Fatalf("run the %s fill: %v", pass.name, err)
	}
	if processed != issueCount {
		t.Errorf("the %s fill processed %d issues, want %d", pass.name, processed, issueCount)
	}

	doneAfter, err := pass.Done(ctx, database)
	if err != nil {
		t.Fatalf("read done after fill: %v", err)
	}
	if !doneAfter {
		t.Errorf("%s.done = false after fill finished, want true", pass.table)
	}

	began := oneLine(t, records, pass.beganLine)
	if from := loggedAttr(t, began, "from_key").String(); from != "" {
		t.Errorf("from_key = %q, want empty cursor", from)
	}
	if batch := loggedAttr(t, began, "batch").Int64(); batch != 4 {
		t.Errorf("batch = %d, want 4", batch)
	}

	filling := loggedLines(records, pass.fillingLine)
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

	finished := oneLine(t, records, pass.finishedLine)
	if issues := loggedAttr(t, finished, "issues").Int64(); issues != issueCount {
		t.Errorf("finish issues = %d, want %d", issues, issueCount)
	}
	if batches := loggedAttr(t, finished, "batches").Int64(); batches < 3 {
		t.Errorf("finish batches = %d, want >= 3", batches)
	}
	if duration := loggedAttr(t, finished, "duration").Duration(); duration <= 0 {
		t.Errorf("finish duration = %v, want > 0", duration)
	}

	// Second call reads done=true and logs nothing-to-do once.
	after := &logtest.Recorder{}
	restore := logtest.Swap(t, after)
	defer restore()
	again, err := pass.Run(ctx, database)
	if err != nil {
		t.Fatalf("run finished fill again: %v", err)
	}
	if again != 0 {
		t.Errorf("the second %s fill processed %d issues, want 0", pass.name, again)
	}
	oneLine(t, after, pass.nothingLine)
}

// TestPriorityMembersFillWaitsForTransactionsOlderThanTheMigration proves that FillPriorityMembers
// holds off until every transaction whose xid is at or below priority_members_fill.migration_xid
// has ended, keeping priority_members_fill.done false throughout that wait.
func TestPriorityMembersFillWaitsForTransactionsOlderThanTheMigration(t *testing.T) {
	// Not parallel: it swaps the default logger (logtest.SetDefault) to read the line the fill logs while it waits.
	ctx := context.Background()
	beforeVersion := migrationBefore(t, priorityMembersTableVersion)
	database := openMigratedTestStore(t, beforeVersion)

	if _, err := database.Pool.Exec(ctx, `insert into projects (key, name, default_assignee) values ('XIDW', 'Xid Wait', 'alice@d.example')`); err != nil {
		t.Fatalf("seed project: %v", err)
	}
	if _, err := database.Pool.Exec(ctx, `
		insert into issues (key, project_key, number, title, created_by, rank)
		values ('XIDW-1', 'XIDW', 1, 'Root', '{"kind":"user","id":"alice"}', '00000001')
	`); err != nil {
		t.Fatalf("seed issue: %v", err)
	}

	// Open a transaction BEFORE the priority_members migrations run and force an xid assignment so
	// its xid is strictly older than 20261203101734's migration_xid.
	oldConn, err := pgx.ConnectConfig(ctx, database.Pool.Config().ConnConfig)
	if err != nil {
		t.Fatalf("connect pre-migration holder: %v", err)
	}
	defer oldConn.Close(ctx)
	oldTx, err := oldConn.Begin(ctx)
	if err != nil {
		t.Fatalf("begin pre-migration tx: %v", err)
	}
	defer oldTx.Rollback(ctx)
	if _, err := oldTx.Exec(ctx, `select pg_current_xact_id()`); err != nil {
		t.Fatalf("assign xid to pre-migration tx: %v", err)
	}

	// Apply the three priority_members migrations while oldTx stays open.
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("migrate with oldTx open: %v", err)
	}

	records := &logtest.Recorder{}
	logtest.SetDefault(t, records)

	fillDone := make(chan error, 1)
	go func() {
		_, err := database.FillPriorityMembers(ctx)
		fillDone <- err
	}()

	testwait.Eventually(t, "FillPriorityMembers to wait for pre-migration xid", func() bool {
		return len(loggedLines(records, priorityMembersFillWaitingLine)) > 0
	})

	done, err := database.PriorityMembersFillDone(ctx)
	if err != nil {
		t.Fatalf("read done while waiting: %v", err)
	}
	if done {
		t.Fatal("priority_members_fill.done became true while a pre-migration transaction was still open")
	}
	select {
	case err := <-fillDone:
		t.Fatalf("FillPriorityMembers returned early (%v) while a pre-migration transaction was still open", err)
	default:
	}

	if err := oldTx.Commit(ctx); err != nil {
		t.Fatalf("commit pre-migration tx: %v", err)
	}
	if err := testwait.Receive(t, "FillPriorityMembers to finish after pre-migration tx committed", fillDone); err != nil {
		t.Fatalf("FillPriorityMembers failed: %v", err)
	}
	done, err = database.PriorityMembersFillDone(ctx)
	if err != nil {
		t.Fatalf("read done after fill: %v", err)
	}
	if !done {
		t.Error("priority_members_fill.done = false after fill completed")
	}
}
