package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// The retro after a close keeps the issue's pod while any production check of the issue is open,
// not only the newest (stopIssueAfterRetro): here the check of the issue's first merge is still
// open, and a later merge's check, the newest row, has closed. The retro's report closes the
// retro's agent and writes no IssueSuspend, since the open check's close writes it. A read of the
// newest check alone finds it closed and takes the pod from under the open check's look.
func TestARetroAfterACloseKeepsThePodWhileTheOlderOfTwoChecksIsOpen(t *testing.T) {
	t.Parallel()
	r := newRetroRig(t)
	r.root(t, phase.Implementing)
	r.member(t, "LEGION-209", "LEGION-208", phase.Admitted, 43)
	r.runTo(t, "LEGION-209", phase.Testing)
	r.apply("merged-43", intake.PullRequestMerged{Repo: "sjawhar/legion", Number: 43, MergeSHA: "merge-43"})
	r.person(t, "LEGION-209", "done")
	var open []record.ProductionCheck
	seedRecord(t, r.pool, func(tx pgx.Tx) error {
		var err error
		open, err = record.NewStore().OpenProductionChecksOfIssue(t.Context(), tx, "LEGION-209")
		return err
	})
	if len(open) != 1 {
		t.Fatalf("open checks of LEGION-209 after its done = %+v, want the check of merge-43 alone", open)
	}
	newer := open[0]
	newer.OpenedAt = open[0].OpenedAt.Add(time.Minute)
	newer.BoundAt = newer.OpenedAt.Add(48 * time.Hour)
	newer.Number, newer.MergeSHA = 44, "merge-44"
	closed := newer.OpenedAt.Add(time.Minute)
	newer.ClosedAt, newer.Outcome, newer.LookOpen = &closed, record.CheckRecorded, false
	putProductionCheck(t, r.pool, newer)

	mark := r.mark(t)
	if result := r.report(t, "LEGION-209", 3); result.Refusal != nil {
		t.Fatalf("the retro's report was refused: %+v", result.Refusal)
	}
	supervises := supervisesSince(t, r.pool, "LEGION-209", mark)
	if closes := stopsOf(supervises, claim.RoleImplementer); len(closes) != 1 || closes[0].Op != "issue_close" {
		t.Fatalf("stops of the retro's agent at its report = %+v, want its claim closed", closes)
	}
	if got := rowsSince(t, r.pool, "LEGION-209", string(record.OutboxKindIssueSuspend), mark); len(got) != 0 {
		t.Fatalf("issue_suspend rows at the report = %d, want none: the check of merge-43 is still open", len(got))
	}
}

// The end of a child's retro after its close, the last open retro of a closed, lingering tree,
// leaves the root's pod while any production check of the root is open, not only the newest
// (suspendRootPod): here the root's check of an earlier merge is still open and a later merge's
// check, the newest row, has closed. The child's own pod goes (stopIssueAfterRetro), and the root's
// stays for its open check, whose close writes the suspension.
func TestTheEndOfAChildsRetroKeepsTheRootsPodWhileTheOlderOfItsTwoChecksIsOpen(t *testing.T) {
	t.Parallel()
	const root, child = "LEGION-208", "LEGION-209"
	r := newRetroRig(t)
	r.root(t, phase.Implementing)
	r.member(t, child, root, phase.Admitted, 43)
	r.runTo(t, child, phase.Implementing)
	r.person(t, child, "done")
	r.person(t, root, "done")
	lingering(t, r.pool, root)
	if result := r.report(t, root, 1); result.Refusal != nil {
		t.Fatalf("the report of the root's retro was refused: %+v", result.Refusal)
	}
	older := record.ProductionCheck{Issue: root, Project: "LEGION", Tree: root, Repo: "sjawhar/legion", Number: 41, MergeSHA: "merge-41",
		Role: claim.RoleTester, OpenedAt: retroOpened.Add(time.Minute), BoundAt: retroOpened.Add(49 * time.Hour), Looks: 1,
		Generation: 1, OpenedGeneration: 1}
	newer := older
	newer.Number, newer.MergeSHA = 42, "merge-42"
	newer.OpenedAt, newer.BoundAt = older.OpenedAt.Add(time.Minute), older.BoundAt.Add(time.Minute)
	closed := newer.OpenedAt.Add(time.Minute)
	newer.ClosedAt, newer.Outcome = &closed, record.CheckRecorded
	putProductionCheck(t, r.pool, older)
	putProductionCheck(t, r.pool, newer)

	r.at(10 * time.Minute)
	mark := r.mark(t)
	if result := r.report(t, child, 3); result.Refusal != nil {
		t.Fatalf("the report of the child's retro was refused: %+v", result.Refusal)
	}
	if got := rowsSince(t, r.pool, child, string(record.OutboxKindIssueSuspend), mark); len(got) != 1 {
		t.Fatalf("issue_suspend rows of %s at the end of its retro = %d, want one", child, len(got))
	}
	if got := rowsSince(t, r.pool, root, string(record.OutboxKindIssueSuspend), mark); len(got) != 0 {
		t.Fatalf("issue_suspend rows of %s at the end of the child's retro = %d, want none: its check of merge-41 is still open", root, len(got))
	}
}

// A run that leaves the workflow with no merge closes as not run every check that an earlier run
// of the issue left open (closeCheckOfARunThatLeft), not only the first: here a child holds both
// checks of its earlier run's two merges, one run back, and its run leaves done with no pull
// request merged.
func TestARunThatLeftWithNoMergeClosesEachCheckOfItsEarlierRun(t *testing.T) {
	t.Parallel()
	rig, first, second := twoMergeChecks(t, phase.Done, "done")
	rig.seedChild(waitChild, phase.Done, "done")
	child := rig.issue(waitChild)
	for _, check := range []*record.ProductionCheck{&first, &second} {
		check.Issue, check.Generation, check.OpenedGeneration = child.Key, child.Generation-1, child.Generation-1
	}
	seedRecord(t, rig.pool, func(tx pgx.Tx) error {
		records := record.NewStore()
		if err := records.PutProductionCheck(t.Context(), tx, first); err != nil {
			return err
		}
		return records.PutProductionCheck(t.Context(), tx, second)
	})
	factTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
		return rig.engine.leave(ctx, tx, child, "done")
	})
	for _, check := range []record.ProductionCheck{first, second} {
		if got := readNamedCheck(t, rig, check); got.Open() || got.Outcome != record.CheckNotRun {
			t.Fatalf("the check of %s after the run left = %+v, want it closed as not run", check.MergeSHA, got)
		}
	}
}

// The merge of a new run, as it stands the issue in verifying, closes as not run every check that
// an earlier run of the issue left open (closeEarlierCheck), not only the first: here a child holds
// both checks of its earlier run's two merges, one run back.
func TestTheMergeOfANewRunClosesEachCheckOfItsEarlierRun(t *testing.T) {
	t.Parallel()
	rig, first, second := twoMergeChecks(t, phase.Done, "done")
	rig.seedChild(waitChild, phase.Verifying, "testing")
	child := rig.issue(waitChild)
	for _, check := range []*record.ProductionCheck{&first, &second} {
		check.Issue, check.Generation, check.OpenedGeneration = child.Key, child.Generation-1, child.Generation-1
	}
	seedRecord(t, rig.pool, func(tx pgx.Tx) error {
		records := record.NewStore()
		if err := records.PutProductionCheck(t.Context(), tx, first); err != nil {
			return err
		}
		return records.PutProductionCheck(t.Context(), tx, second)
	})
	factTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
		return rig.engine.closeEarlierCheck(ctx, tx, child)
	})
	for _, check := range []record.ProductionCheck{first, second} {
		if got := readNamedCheck(t, rig, check); got.Open() || got.Outcome != record.CheckNotRun {
			t.Fatalf("the check of %s after the new run's merge = %+v, want it closed as not run", check.MergeSHA, got)
		}
	}
}
