package admit

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// reviewedRoot records key as a root of a live tree of its own in reviewing, holding the cap's
// slot index since keptAdmittedAt and waiting on the Dispatch issues waits names, with what a
// review of its round reads: its approved design gate, its pull request #42 open at head-42 and
// mergeable, and its reviewer's round completed on that head. It answers the slot.
func reviewedRoot(t *testing.T, pool *pgxpool.Pool, key string, index int, waits ...string) record.Slot {
	t.Helper()
	return reviewedRootOnPR(t, pool, key, index, 42, waits...)
}

// reviewedRootOnPR is reviewedRoot with a distinct pull request number in a shared repository.
func reviewedRootOnPR(t *testing.T, pool *pgxpool.Pool, key string, index, number int, waits ...string) record.Slot {
	t.Helper()
	slot := slottedRoot(t, pool, key, phase.Reviewing, "needs_review", "B", index, waits...)
	seedGate(t, pool, record.DesignGate{Issue: key, ArtifactID: "spec-" + key, LatestVersion: 1, ApprovedVersion: new(1)})
	pwPullRequestNumbered(t, pool, key, number, record.PullRequestOpen)
	spSeedPhase(t, pool, record.PhaseRow{Issue: key, Role: claim.RoleReviewer, Claim: "reviewer", Summary: pwReviewSummary,
		HandoffCommit: "head-42", HandoffRecord: "review-1", HandoffVersion: 1, CompletedAt: fixedNow.Add(-time.Hour),
		Entry: 1, EntryRaisedAt: fixedNow.Add(-2 * time.Hour)})
	return slot
}

// approve applies a maintainer's approval of head-42 as the daemon applies a GitHub fact: through
// the mirror of Dispatch's issues, the workflow engine and the admission pass, in one transaction
// (pwApplied). It fails unless the approval moves key from reviewing to accepting.
func approve(t *testing.T, pool *pgxpool.Pool, admission *Admission, key string) {
	t.Helper()
	pwApplied(t, pool, admission, "github", "approval-"+key, pwReview("APPROVED", "the change is right"))
	standsIn(t, pool, key, phase.Accepting, "the approval of the head the reviewer completed its round on moves it to its acceptance")
}

// queuedWork records the work the cap and the P0 bound hold back in every case below: a P0 issue
// that already holds a slot, which puts the P0 bound of one at its bound, and two issues that never
// started, one P0 and one ordinary, each waiting in the line for its first phase. It answers the
// P0 holder's slot.
func queuedWork(t *testing.T, pool *pgxpool.Pool) record.Slot {
	t.Helper()
	p0Holder(t, pool, "LEGION-1", "A", record.P0)
	p0Queued(t, pool, "LEGION-90", "0", record.P0, nil)
	seedWaiting(t, pool, "LEGION-91", "Z")
	var held record.Slot
	for _, slot := range slots(t, pool) {
		if slot.Issue == "LEGION-1" {
			held = slot
		}
	}
	return held
}

// startsNoQueuedWork fails unless neither issue queuedWork left waiting holds a slot: a reviewed
// issue's continuation starts no P0 issue past the bound and no issue that never started.
func startsNoQueuedWork(t *testing.T, pool *pgxpool.Pool, why string) {
	t.Helper()
	for _, key := range []string{"LEGION-90", "LEGION-91"} {
		if holdsSlot(t, pool, key) {
			t.Fatalf("slots = %#v, want %s holding none: %s", slots(t, pool), key, why)
		}
	}
}

// TestARealApprovalKeepsApprovedWorkMovingUnderTheCap applies GitHub approvals in the same
// transaction as admission. An approval of the current head keeps the old slot or restores one
// even under a full cap. The approved work's next start can be claimed, but no new work takes
// a slot. An old-head approval and an owner's sign-off without a review restore nothing.
func TestARealApprovalKeepsApprovedWorkMovingUnderTheCap(t *testing.T) {
	t.Parallel()
	t.Run("the approval keeps the slot, and a send-back runs on it before any pass", func(t *testing.T) {
		pool := migratedPool(t)
		admission := pwAdmission(t, 1)
		admission.UseP0Bound(new(1))
		const reviewed = "LEGION-200"
		kept := reviewedRoot(t, pool, reviewed, 0)
		p0 := queuedWork(t, pool)

		tick(t, pool, admission, "pass-in-reviewing")
		assertSlots(t, pool, []record.Slot{kept, p0})
		startsNoQueuedWork(t, pool, "the cap and the P0 bound are full")

		approve(t, pool, admission, reviewed)
		assertSlots(t, pool, []record.Slot{kept, p0})
		startsNoQueuedWork(t, pool, "the approval's pass gives no slot to work that never started")

		// The engine alone applies the move back, so the reading after it is of the start the
		// transition wrote, before any admission pass could grant the issue a slot.
		by, generation, entry := rootArchitectsRead(t, pool, reviewed)
		accepted(t, pool, "sent-back", intake.BackwardMove{Issue: reviewed, Requester: claim.RoleArchitect,
			To: phase.Implementing, Reason: "the change needs work the acceptance found", By: by, Generation: generation, Entry: entry},
			admission.engine)
		standsIn(t, pool, reviewed, phase.Implementing, "the architect sent the work back to implementing")
		onItsSlot(t, pool, reviewed, claim.RoleImplementer, "the send-back starts the implementer on the slot the issue kept")
		assertSlots(t, pool, []record.Slot{kept, p0})

		tick(t, pool, admission, "pass-after-the-send-back")
		assertSlots(t, pool, []record.Slot{kept, p0})
		onItsSlot(t, pool, reviewed, claim.RoleImplementer, "the pass after the send-back leaves the implementer on the same slot")
		startsNoQueuedWork(t, pool, "the send-back takes no new slot")
	})

	t.Run("the approval restores the slot work gave back for a wait", func(t *testing.T) {
		pool := migratedPool(t)
		admission := pwAdmission(t, 1)
		admission.UseP0Bound(new(1))
		const released, prerequisite = "LEGION-220", "LEGION-920"
		reviewedRoot(t, pool, released, 0, prerequisite)
		seedMirror(t, pool, prerequisite, "in_progress")
		queuedWork(t, pool)

		tick(t, pool, admission, "pass-in-reviewing")
		if got := issue(t, pool, released); holdsSlot(t, pool, released) || got.ReleasedForWaitAt == nil {
			t.Fatalf("%s on slots %#v carries the release mark %v, want its slot given back for its wait on %s",
				released, slots(t, pool), got.ReleasedForWaitAt, prerequisite)
		}
		if !holdsSlot(t, pool, "LEGION-91") || holdsSlot(t, pool, "LEGION-90") {
			t.Fatalf("slots = %#v, want the slot the wait gave back on the ordinary issue at the head of the line, and none on the P0 issue past the bound",
				slots(t, pool))
		}
		holders := slots(t, pool)
		const waiting = "LEGION-92"
		seedWaiting(t, pool, waiting, "A")

		approve(t, pool, admission, released)
		keptAdmittedNow(t, pool, released)
		if got := holdersNow(t, pool); got.Capped != 2 || got.P0 != 1 {
			t.Fatalf("holders after approval = %+v, want two ordinary holders at cap one and the same P0 holder", got)
		}
		restored := slots(t, pool)
		for _, slot := range holders {
			if !slices.ContainsFunc(restored, func(got record.Slot) bool {
				return got.Issue == slot.Issue && got.Index == slot.Index && got.AdmittedAt.Equal(slot.AdmittedAt)
			}) {
				t.Fatalf("slots after approval = %+v, want the competing slot unchanged: %+v", restored, slot)
			}
		}
		assertUnstarted := func() {
			t.Helper()
			for _, key := range []string{"LEGION-90", waiting} {
				heldWithNoSlot(t, pool, key)
			}
		}
		assertUnstarted()

		signOffForKeptSlot(t, pool, admission, released)
		standsIn(t, pool, released, phase.Retro, "the sign-off starts its retro")
		onItsSlot(t, pool, released, claim.RoleImplementer, "the retro runs on the restored slot")
		retro, _ := keptWorkerStart(t, pool, released, claim.RoleImplementer)
		keptClaimsStartOf(t, pool, retro, claim.RoleImplementer, phase.Retro)
		// Any new grant in a later pass would now have a different grant time.
		admission.now = func() time.Time { return fixedNow.Add(time.Minute) }
		tick(t, pool, admission, "pass-after-sign-off")
		assertSlots(t, pool, restored)
		assertUnstarted()

		// In implementing the wait would give back the slot again. End it before sending
		// the work back, so the next pass tests the send-back rather than the link rule.
		pwApplied(t, pool, admission, "dispatch", "prerequisite-done", intake.DispatchIssue{
			Key: prerequisite, ResolvedRepo: "acme/widgets", Seq: 2, Type: "issue.updated", Status: "done", Title: prerequisite,
		})
		sendBackKeptWork(t, pool, admission, released, phase.Retro)
		onItsSlot(t, pool, released, claim.RoleImplementer, "the send-back runs on the restored slot")
		implementer, _ := keptWorkerStart(t, pool, released, claim.RoleImplementer)
		keptClaimsStartOf(t, pool, implementer, claim.RoleImplementer, phase.Implementing)
		tick(t, pool, admission, "pass-after-send-back")
		assertSlots(t, pool, restored)
		assertUnstarted()
	})

	t.Run("approval of an earlier head restores no slot", func(t *testing.T) {
		pool := migratedPool(t)
		admission := pwAdmission(t, 1)
		const reviewed, prerequisite = "LEGION-220", "LEGION-920"
		reviewedRoot(t, pool, reviewed, 0, prerequisite)
		seedMirror(t, pool, prerequisite, "in_progress")
		seedWaiting(t, pool, "LEGION-91", "Z")
		inTx(t, pool, func(tx pgx.Tx) {
			records, ctx := record.NewStore(), t.Context()
			pr, err := records.PullRequest(ctx, tx, reviewed)
			if err != nil || pr == nil {
				t.Fatalf("read the pull request of %s: %v", reviewed, err)
			}
			pr.HeadSHA = "head-after-the-review"
			if err := records.PutPullRequest(ctx, tx, *pr); err != nil {
				t.Fatalf("record the pull request's newer head: %v", err)
			}
		})
		tick(t, pool, admission, "release-before-approval")
		heldWithNoSlot(t, pool, reviewed)
		holders := slots(t, pool)

		review := pwReview("APPROVED", "the earlier head is right")
		review.HeadSHA = "head-after-the-review"
		pwApplied(t, pool, admission, "github", "approval-of-earlier-head", review)
		standsIn(t, pool, reviewed, phase.Reviewing, "the reviewer's round and the approval concern an earlier head")
		heldWithNoSlot(t, pool, reviewed)
		assertSlots(t, pool, holders)
	})

	for _, tc := range []struct {
		name  string
		next  phase.Phase
		steps []string
	}{
		{"an owner plan has no review", phase.Retro, []string{"implementer", "acceptance:owner"}},
		{"an owner plan accepts before review", phase.Reviewing, []string{"implementer", "acceptance:owner", "reviewer"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := migratedPool(t)
			admission := pwAdmission(t, 1)
			const work, prerequisite = "LEGION-230", "LEGION-930"
			slottedRoot(t, pool, work, phase.Implementing, "in_progress", "B", 0, prerequisite)
			seedGate(t, pool, record.DesignGate{Issue: work, ArtifactID: "spec-" + work, LatestVersion: 1, ApprovedVersion: new(1)})
			pwPullRequest(t, pool, work, record.PullRequestOpen)
			seedKeptSlotPlan(t, pool, work, 1, tc.steps...)
			seedMirror(t, pool, prerequisite, "in_progress")
			seedWaiting(t, pool, "LEGION-91", "Z")
			tick(t, pool, admission, "release-in-implementing")
			heldWithNoSlot(t, pool, work)
			holders := slots(t, pool)

			accepted(t, pool, "implementation-complete", intake.HandoffComplete{Issue: work, Role: claim.RoleImplementer,
				Generation: 1, Claim: "claim-" + work, Commit: "head-42", Summary: "implemented",
				HandoffRecord: "implement-1", HandoffVersion: 1}, admission.engine, admission)
			standsIn(t, pool, work, phase.Accepting, "the implementer handed work to its owner, not a reviewer")
			heldWithNoSlot(t, pool, work)
			assertSlots(t, pool, holders)

			signOffForKeptSlot(t, pool, admission, work)
			standsIn(t, pool, work, tc.next, "the owner signed off without a reviewer approval")
			assertSlots(t, pool, holders)
			role := phase.RoleFor(tc.next)
			id, marked := keptWorkerStart(t, pool, work, role)
			if tc.next == phase.Reviewing {
				if !marked || keptDue(t, pool, work, id) {
					t.Fatalf("the review start %d is marked %t, want it marked and not due: review still needs an ordinary slot", id, marked)
				}
				if _, claimed := keptClaim(t, pool, id); claimed {
					t.Fatalf("the review start %d was claimed before it got an ordinary slot", id)
				}
			} else {
				claimableWithoutSlot(t, pool, work, role, "an owner's sign-off alone does not bind a slot")
				if _, claimed := keptClaim(t, pool, id); !claimed {
					t.Fatalf("the unmarked retro start %d could not be claimed without a slot", id)
				}
			}
		})
	}
}

// seedKeptSlotPlan records the owner's plan with task a already running at the named step.
func seedKeptSlotPlan(t *testing.T, pool *pgxpool.Pool, key string, position int, words ...string) {
	t.Helper()
	version, tasks, _ := ownersPlanRows(t, key, key, 1, record.PlanTask{
		State: record.TaskRunning, Place: record.TaskPlace{Kind: record.PlaceStep, Position: position},
	})
	roles := plan.BuiltinRoles()
	steps := make([]record.PlanStep, 0, len(words))
	for i, word := range words {
		role, agent, _ := strings.Cut(word, ":")
		steps = append(steps, record.PlanStep{Issue: key, Generation: version.Generation, Task: tasks[0].Task,
			Position: i + 1, Role: role, Type: roles[role].Type, AgentKey: agent})
	}
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutPlan(t.Context(), tx, version, tasks, steps); err != nil {
			t.Fatalf("seed the plan of %s: %v", key, err)
		}
	})
}

// signOffForKeptSlot applies the owner's sign-off with the generation and step its route reads.
func signOffForKeptSlot(t *testing.T, pool *pgxpool.Pool, admission *Admission, key string) {
	t.Helper()
	by, generation, entry := rootArchitectsRead(t, pool, key)
	accepted(t, pool, "sign-off-"+key, intake.SignOff{Issue: key, By: by, Generation: generation, Entry: entry},
		admission.engine, admission)
}

// claimableWithoutSlot checks the outbox lists a phase worker's start with no slot mark.
func claimableWithoutSlot(t *testing.T, pool *pgxpool.Pool, key string, role claim.Role, why string) {
	t.Helper()
	if start := claimableFor(t, pool, key, role, why); start.needsSlot {
		t.Fatalf("the start of %s = %+v, want no slot mark: %s", key, start, why)
	}
}
