package record

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestTwoChecksOfOneIssueStandSideBySide(t *testing.T) {
	ctx := t.Context()
	st := migratedStore(t)
	records := NewStore()
	issue := issueFixture("LEGION-320")
	at := time.Date(2026, 11, 28, 8, 0, 0, 0, time.UTC)
	first := ProductionCheck{Issue: issue.Key, Project: issue.Project, Tree: issue.Tree,
		OpenedAt: at, BoundAt: at.Add(time.Hour), MergeSHA: "first", Generation: 3, Looks: 1}
	second := first
	second.OpenedAt, second.MergeSHA = at.Add(time.Minute), "second"
	first.Task, second.Task = "first-task", "second-task"
	inTx(t, st, func(tx pgx.Tx) {
		must(t, records.PutIssue(ctx, tx, issue))
		must(t, records.PutProductionCheck(ctx, tx, first))
		must(t, records.PutProductionCheck(ctx, tx, second))
		first.Looks++
		must(t, records.PutProductionCheck(ctx, tx, first))
		checks, err := records.OpenProductionChecksOfTree(ctx, tx, issue.Tree)
		must(t, err)
		if len(checks) != 2 || !sameProductionCheck(&checks[0], first) || !sameProductionCheck(&checks[1], second) {
			t.Fatalf("open checks = %+v, want the first at look 2 and the second unchanged", checks)
		}
		got, err := records.ProductionCheckAt(ctx, tx, issue.Key, first.OpenedAt)
		must(t, err)
		if !sameProductionCheck(got, first) {
			t.Fatalf("check at the first opening = %+v, want %+v", got, first)
		}
		for _, missing := range []time.Time{{}, at.Add(time.Second)} {
			got, err := records.ProductionCheckAt(ctx, tx, issue.Key, missing)
			must(t, err)
			if got != nil {
				t.Fatalf("check at %s = %+v, want none", missing, got)
			}
		}
		checks, err = records.ProductionChecksOf(ctx, tx, issue.Key, first.Generation)
		must(t, err)
		if len(checks) != 2 || !sameProductionCheck(&checks[0], first) || !sameProductionCheck(&checks[1], second) {
			t.Fatalf("checks of generation %d = %+v, want both in opening order", first.Generation, checks)
		}
		checks, err = records.ProductionChecksOf(ctx, tx, issue.Key, first.Generation+1)
		must(t, err)
		if len(checks) != 0 {
			t.Fatalf("checks of another generation = %+v, want none", checks)
		}
	})
}
