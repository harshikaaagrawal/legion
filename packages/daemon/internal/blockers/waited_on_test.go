package blockers

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// WaitedOn judges the line over the project's own slots: a slot another project's issue holds in
// the same database is no holder of this project's, so the stored decision, which names no
// holder, stays current and orders the line.
func TestWaitedOnJudgesTheLineOverTheProjectsOwnSlots(t *testing.T) {
	pool := migratedPool(t)
	records := record.NewStore()
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	const first, second, other = "LEGION-1", "LEGION-2", "OTHER-1"
	issue := func(key, project, status string, at phase.Phase) record.Issue {
		return record.Issue{Key: key, Tree: key, Project: project, Title: key, Phase: at, Generation: 1, Status: status,
			HandedOver: true, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets"}
	}
	inTx(t, pool, func(tx pgx.Tx) {
		for _, put := range []record.Issue{
			issue(first, testProject, "todo", phase.Admitted),
			issue(second, testProject, "todo", phase.Admitted),
			issue(other, "OTHER", "in_progress", phase.Implementing),
		} {
			if err := records.PutIssue(ctx, tx, put); err != nil {
				t.Fatalf("put %s: %v", put.Key, err)
			}
		}
		if err := records.PutSlot(ctx, tx, record.Slot{Issue: other, Index: 0, AdmittedAt: now.Add(-time.Hour)}); err != nil {
			t.Fatalf("put the slot of %s: %v", other, err)
		}
		decision := record.RankDecision{Project: testProject, Setting: record.BoardRankAlone, ReadAt: now.Add(-time.Minute),
			Bands: []record.RankBand{{Band: record.BandAll, Starting: []string{second, first}}}, Holders: []record.RankHolder{},
			First: second, Waiting: []string{first, second}}
		if err := records.PutRankState(ctx, tx, testProject, record.RankState{Decision: &decision}); err != nil {
			t.Fatalf("put the rank state: %v", err)
		}
	})
	inTx(t, pool, func(tx pgx.Tx) {
		_, _, facts, line, err := waitedOnJudgement(ctx, tx, records, testProject, nil, now)
		if err != nil {
			t.Fatalf("judge what %s waits on: %v", testProject, err)
		}
		if !facts.RankCurrent {
			t.Errorf("the decision is not current (%q), want it current: %s's slot is no holder of %s", facts.RankReason, other, testProject)
		}
		waiting := make([]string, len(line))
		for i, entry := range line {
			waiting[i] = entry.Issue.Key
		}
		if want := []string{second, first}; !slices.Equal(waiting, want) {
			t.Errorf("the line = %v, want %v in the decision's order", waiting, want)
		}
	})
}
