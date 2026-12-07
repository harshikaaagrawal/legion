package store

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/record"
)

const checkOfEachMergeVersion = 20261207001429

const checkEachMergeIssue = `insert into issues (key, tree, project, title, phase, generation, status, rank, last_dispatch_seq)
	values ('LEGION-208', 'LEGION-208', 'LEGION', 'root', 'verifying', 4, 'testing', 'A', 1)`
const checkEachMergeRow = `insert into production_checks (issue, project, tree, repo, pr_number, merge_sha, opened_at, bound_at)
	values ('LEGION-208', 'LEGION', 'LEGION-208', 'acme/widgets', 42, 'old', '2026-11-28 08:00:00Z', '2026-12-12 08:00:00Z')`
const checkEachMergeKey = `select pg_get_constraintdef(oid) from pg_constraint where conrelid = 'production_checks'::regclass and contype = 'p'`

func TestTheCheckOfTheReleaseBeforeReadsWithGenerationZeroAndNoTask(t *testing.T) {
	t.Parallel()
	st := emptyStore(t)
	migrateThrough(t, st, checkOfEachMergeVersion-1)
	execAll(t, st, checkEachMergeIssue, checkEachMergeRow)
	bound, err := record.NewOutboxRow("LEGION-208", record.CheckBound{}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := Transact(t.Context(), st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return record.NewStore().Enqueue(ctx, tx, bound)
	}); err != nil {
		t.Fatal(err)
	}
	if got := rowsAsText(t, st, `select generation::text from production_checks`); !slices.Equal(got, []string{"0"}) {
		t.Fatalf("release-before generation = %v, want zero", got)
	}
	if _, err := st.Pool().Exec(t.Context(), "select task from production_checks"); err == nil || !strings.Contains(err.Error(), "42703") {
		t.Fatalf("read task before migration = %v, want undefined column", err)
	}
	if _, err := st.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade after done-by-checks: %v", err)
	}
	if got := rowsAsText(t, st, checkEachMergeKey); !slices.Equal(got, []string{"PRIMARY KEY (issue, opened_at)"}) {
		t.Fatalf("upgraded key = %v, want (issue, opened_at)", got)
	}
	opened := time.Date(2026, 11, 28, 8, 0, 0, 0, time.UTC)
	var boundOpening *time.Time
	if err := st.Pool().QueryRow(t.Context(), `select (payload->>'openedAt')::timestamptz from outbox where kind = 'check_bound'`).Scan(&boundOpening); err != nil {
		t.Fatal(err)
	}
	if boundOpening == nil || !boundOpening.Equal(opened) {
		t.Fatalf("legacy bound openedAt = %v, want %s", boundOpening, opened)
	}
	if err := Transact(t.Context(), st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		checks := record.NewStore()
		for _, at := range []time.Time{opened, {}} {
			row, err := checks.ProductionCheckAt(t.Context(), tx, "LEGION-208", at)
			if err != nil {
				return err
			}
			if row == nil || row.Generation != 0 || row.Task != "" || row.MergeSHA != "old" || row.Number != 42 || !row.Open() || !row.OpenedAt.Equal(opened) {
				t.Fatalf("legacy check read at %s = %+v, want original open row with generation zero and no task", at, row)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestTheWayBackOfTheCheckOfEachMergeRestoresTheKeyByIssue(t *testing.T) {
	t.Parallel()
	st := emptyStore(t)
	migrateThrough(t, st, checkOfEachMergeVersion)
	execAll(t, st, checkEachMergeIssue, checkEachMergeRow,
		`update production_checks set generation = 4, task = 'first'`,
		`insert into production_checks (issue, project, tree, repo, pr_number, merge_sha, opened_at, bound_at, generation, task)
		 values ('LEGION-208', 'LEGION', 'LEGION-208', 'acme/widgets', 43, 'new', '2026-11-28 09:00:00Z', '2026-12-12 09:00:00Z', 4, 'second')`)
	for _, at := range []string{"2026-11-28T08:00:00Z", "2026-11-28T09:00:00Z"} {
		row, err := record.NewOutboxRow("LEGION-208", record.CheckBound{OpenedAt: mustCheckOpening(t, at)}, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if err := Transact(t.Context(), st.Pool(), func(ctx context.Context, tx pgx.Tx) error { return record.NewStore().Enqueue(ctx, tx, row) }); err != nil {
			t.Fatal(err)
		}
	}
	block := wayBackOf(t, checkOfEachMergeVersion, "production check of each merge")
	const list = "select issue, generation, count(*) from production_checks group by issue, generation having count(*) > 1"
	if !strings.HasPrefix(block, "begin;\n"+list+";") {
		t.Fatal("the way back must list affected issues before deleting rows")
	}
	if got := rowsAsText(t, st, "select row(affected.*)::text from ("+list+") affected"); !slices.Equal(got, []string{"(LEGION-208,4,2)"}) {
		t.Fatalf("rollback review list = %v, want LEGION-208 generation 4 with two checks", got)
	}
	execAll(t, st, block)
	if got := rowsAsText(t, st, checkEachMergeKey); !slices.Equal(got, []string{"PRIMARY KEY (issue)"}) {
		t.Fatalf("restored key = %v, want (issue)", got)
	}
	if got := rowsAsText(t, st, `select row(pr_number, merge_sha, generation)::text from production_checks`); !slices.Equal(got, []string{"(43,new,4)"}) {
		t.Fatalf("checks after rollback = %v, want newest row, including its generation", got)
	}
	if _, err := st.Pool().Exec(t.Context(), "select task from production_checks"); err == nil || !strings.Contains(err.Error(), "42703") {
		t.Fatalf("read task after rollback = %v, want undefined column", err)
	}
	if got := rowsAsText(t, st, `select payload::text from outbox where kind = 'check_bound'`); !slices.Equal(got, []string{"{}"}) {
		t.Fatalf("queued bounds after rollback = %v, want only the retained check's bound in the old shape", got)
	}
	if _, err := st.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade again after rollback: %v", err)
	}
}

func mustCheckOpening(t *testing.T, at string) time.Time {
	t.Helper()
	opened, err := time.Parse(time.RFC3339, at)
	if err != nil {
		t.Fatal(err)
	}
	return opened
}
