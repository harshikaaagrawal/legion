package workflow

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

func TestConfirmedConflictTellsTheCurrentRoleOncePerHead(t *testing.T) {
	t.Parallel()
	const key = "LEGION-208"
	for _, tc := range []struct {
		phase phase.Phase
		role  claim.Role
	}{
		{phase.Admitted, claim.RoleArchitect},
		{phase.Implementing, claim.RoleImplementer},
		{phase.Planning, claim.RolePlanner},
		{phase.Testing, claim.RoleTester},
		{phase.Reviewing, claim.RoleReviewer},
		{phase.Accepting, claim.RoleArchitect},
		{phase.Retro, claim.RoleImplementer},
	} {
		t.Run(string(tc.phase), func(t *testing.T) {
			status := PhaseStatus(tc.phase)
			if tc.phase == phase.Admitted {
				status = "in_progress"
			}
			pool := seedConflictIssue(t, tc.phase, status, settledGreen("ci"))
			var reads []string
			applyRefusingNothing(t, pool, readingEngine(&reads), basePushOntoMain)
			if !reflect.DeepEqual(reads, []string{key}) {
				t.Errorf("base push in %s queued reads for %v, want [%s]", tc.phase, reads, key)
			}
			rules := &record.BaseRules{Required: []string{"ci"}}
			applyRefusingNothing(t, pool, readsAfter(0), conflictingRead(rules))
			assertRoleMessages(t, pool, key, nil)
			applyRefusingNothing(t, pool, readsAfter(conflictConfirmWait), conflictingRead(rules))
			pr := recordedPR(t, pool, key)
			if pr.MergeState != record.MergeStateDirty || pr.ConflictingHead != conflictHead || pr.MergeForward != nil {
				t.Fatalf("after confirmation, merge state = %s, conflict = %q, ask = %+v; want a confirmed conflict with no ask", pr.MergeState, pr.ConflictingHead, pr.MergeForward)
			}
			notice := func(head string) record.RoleMessage {
				return record.RoleMessage{Role: treeRoleToken(t, key, tc.role),
					Body: record.ConflictNotice(&record.PullRequest{Repo: pr.Repo, Number: pr.Number, HeadSHA: head, Base: pr.Base})}
			}
			assertRoleMessages(t, pool, key, []record.RoleMessage{notice(conflictHead)})

			// A repeated read and a clean answer followed by another conflict on the same head
			// do not tell the role again, even though the latter needs its own two reads.
			applyRefusingNothing(t, pool, readsAfter(2*time.Minute), conflictingRead(rules))
			applyRefusingNothing(t, pool, readsAfter(3*time.Minute), intake.PullRequestMergeability{
				Repo: pr.Repo, Number: pr.Number, Base: pr.Base, HeadSHA: conflictHead,
				Mergeable: record.MergeabilityMergeable, MergeState: record.MergeStateClean})
			push := basePushOntoMain
			push.After = "base-3"
			applyRefusingNothing(t, pool, readsAfter(4*time.Minute), push, conflictingRead(rules))
			applyRefusingNothing(t, pool, readsAfter(4*time.Minute+conflictConfirmWait), conflictingRead(rules))
			assertRoleMessages(t, pool, key, []record.RoleMessage{notice(conflictHead)})

			// With no required checks on this base, the new head also needs no merge forward.
			applyRefusingNothing(t, pool, readsAfter(6*time.Minute), intake.PullRequestSynchronized{
				Repo: pr.Repo, Number: pr.Number, Branch: pr.Branch, Base: pr.Base, HeadSHA: forwardHead})
			next := conflictingRead(&record.BaseRules{})
			next.HeadSHA = forwardHead
			applyRefusingNothing(t, pool, readsAfter(6*time.Minute), next)
			applyRefusingNothing(t, pool, readsAfter(6*time.Minute+conflictConfirmWait), next)
			assertRoleMessages(t, pool, key, []record.RoleMessage{notice(conflictHead), notice(forwardHead)})
			if got := issuePhase(t, pool); got != tc.phase {
				t.Fatalf("after both conflicting heads, phase = %s, want %s", got, tc.phase)
			}
		})
	}
	t.Run("a merge request already covers the conflict", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Implementing, "in_progress", record.PullRequest{})
		confirmsConflict(t, pool, &record.BaseRules{Required: []string{"ci"}})
		askedOnce(t, pool, phase.Implementing, "in_progress", record.ConflictCheckNotGreen, "", "ci")
		assertRoleMessages(t, pool, key, nil)
	})
	t.Run("a held tester is told on the tester topic", func(t *testing.T) {
		pool := seedConflictIssue(t, phase.Testing, "testing", record.PullRequest{})
		holdFrom(t, pool, key, phase.Testing)
		confirmsConflict(t, pool, &record.BaseRules{Strict: true})
		pr := recordedPR(t, pool, key)
		assertRoleMessages(t, pool, key, []record.RoleMessage{{
			Role: treeRoleToken(t, key, claim.RoleTester), Body: record.ConflictNotice(&pr),
		}})
	})
}

func TestDroppingAMergeRequestTellsTheImplementerOfTheConflict(t *testing.T) {
	t.Parallel()
	const key = "LEGION-208"
	pool := seedConflictIssue(t, phase.Reviewing, "needs_review", record.PullRequest{})
	rules := &record.BaseRules{Required: []string{"ci"}}
	applyRefusingNothing(t, pool, readsAfter(0), conflictingRead(rules))
	applyRefusingNothing(t, pool, readsAfter(30*time.Second), intake.HandoffComplete{
		Generation: 1, Issue: key, Role: claim.RoleReviewer, Claim: "reviewer-claim",
		Commit: conflictHead, Summary: "technical review finished", HandoffRecord: "review-1", HandoffVersion: 1,
	})
	applyRefusingNothing(t, pool, readsAfter(time.Minute), conflictingRead(rules))
	pr := recordedPR(t, pool, key)
	if ask, owed := record.OwedMergeForward(pr, phase.Reviewing); !owed || ask.Asked() != claim.RoleImplementer {
		t.Fatalf("merge request = %+v, owed = %t; want a request that covers the conflict", ask, owed)
	}
	assertRoleMessages(t, pool, key, nil)

	seedClaimSession(t, pool, reviewClaim, "ses-reviewer")
	applyRefusingNothing(t, pool, readsAfter(2*time.Minute), intake.PullRequestReview{
		Repo: pr.Repo, Number: pr.Number, ID: 1, State: "changes_requested", CommitID: conflictHead,
		Author: testReviewApp, Body: reviewBody("fix the defect in the change", conflictHead),
		SubmittedAt: firstConflictRead.Add(2 * time.Minute),
	})
	if got := issuePhase(t, pool); got != phase.Implementing {
		t.Fatalf("phase after requesting changes = %s, want implementing", got)
	}
	pr = recordedPR(t, pool, key)
	if pr.MergeForward != nil || pr.ConflictingHead != conflictHead {
		t.Fatalf("after the move back, merge request = %+v, conflict = %q; want a conflict with no request", pr.MergeForward, pr.ConflictingHead)
	}
	want := []record.RoleMessage{{Role: treeRoleToken(t, key, claim.RoleImplementer), Body: record.ConflictNotice(&pr)}}
	assertRoleMessages(t, pool, key, want)
	applyRefusingNothing(t, pool, readsAfter(3*time.Minute), conflictingRead(&record.BaseRules{}))
	assertRoleMessages(t, pool, key, want)
}

// A delivered notice is of its head alone (record.PullRequest.ConflictNotice): a head that moves
// away and comes back finds no delivery standing, so a conflict confirmed at it again tells the
// tester again. A delivery that survived the return would leave that conflict told to nobody.
func TestAHeadThatReturnsIsToldOfItsConflictAgain(t *testing.T) {
	t.Parallel()
	const key = "LEGION-208"
	pool := seedConflictIssue(t, phase.Testing, "testing", record.PullRequest{})
	rules := &record.BaseRules{Strict: true}
	confirmsConflict(t, pool, rules)
	pr := recordedPR(t, pool, key)
	notice := []record.RoleMessage{{Role: treeRoleToken(t, key, claim.RoleTester), Body: record.ConflictNotice(&pr)}}
	assertRoleMessages(t, pool, key, notice)
	conflictNoticeRowDelivered(t, pool, readsAfter(2*time.Minute))
	if got := recordedPR(t, pool, key).ConflictNotice; got == nil || !got.Delivered || got.Head != conflictHead {
		t.Fatalf("after its delivery the record's notice is %+v, want it delivered at %s", got, conflictHead)
	}

	for i, move := range []struct{ from, to string }{{conflictHead, forwardHead}, {forwardHead, conflictHead}} {
		applyRefusingNothing(t, pool, readsAfter(time.Duration(3+i)*time.Minute), intake.PullRequestSynchronized{
			Repo: pr.Repo, Number: pr.Number, Branch: pr.Branch, Base: pr.Base, HeadSHA: move.to, Before: move.from})
		if got := recordedPR(t, pool, key); got.HeadSHA != move.to || got.ConflictNotice != nil {
			t.Fatalf("after the move from %s to %s the record stands at %s with notice %+v, want no notice",
				move.from, move.to, got.HeadSHA, got.ConflictNotice)
		}
	}
	applyRefusingNothing(t, pool, readsAfter(5*time.Minute), conflictingRead(rules))
	applyRefusingNothing(t, pool, readsAfter(5*time.Minute+conflictConfirmWait), conflictingRead(rules))
	assertRoleMessages(t, pool, key, notice)
}

// conflictNoticeRowDelivered is the daemon's executor delivering LEGION-208's one queued conflict
// notice to launch 1 of its owner's claim: under the fact lock (intake.SerializeFacts) the row
// leaves the outbox, and the workflow records its delivered end (ConflictNoticeEnded).
func conflictNoticeRowDelivered(t *testing.T, pool *pgxpool.Pool, engine *Engine) {
	t.Helper()
	applyInTx(t, pool, engine, func(ctx context.Context, tx pgx.Tx) error {
		if err := intake.SerializeFacts(ctx, tx); err != nil {
			return err
		}
		var payload []byte
		if err := tx.QueryRow(ctx, `delete from outbox where kind = $1 and issue = 'LEGION-208' and payload->'conflict' is not null returning payload`,
			string(record.OutboxKindRoleMessage)).Scan(&payload); err != nil {
			return err
		}
		var row record.RoleMessage
		if err := json.Unmarshal(payload, &row); err != nil {
			return err
		}
		return ConflictNoticeEnded(ctx, engine.store, tx, "LEGION-208", *row.Conflict, claim.Token(row.Role), true, 1, 0, engine.now())
	})
}
