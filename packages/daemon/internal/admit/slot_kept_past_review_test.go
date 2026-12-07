package admit

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// keptAdmittedAt is when every slot the fixtures below seed was granted: an hour before the clock
// admission grants a slot by (fixedNow). A slot released and granted again in any pass carries the
// pass's own time, so it reads as another tuple whatever index it lands on (assertSlots compares
// the issue, the index and the time).
var keptAdmittedAt = fixedNow.Add(-time.Hour)

// slottedRoot records key as a root of a live tree of its own standing in stands, with the
// Dispatch status that phase shows and the Dispatch issues it waits on, holding the cap's slot
// index since keptAdmittedAt. It answers that slot.
func slottedRoot(t *testing.T, pool *pgxpool.Pool, key string, stands phase.Phase, status, rank string, index int, waits ...string) record.Slot {
	t.Helper()
	putIssue(t, pool, record.Issue{Key: key, Tree: key, Repo: "acme/widgets", DefaultBranch: "main",
		GitHubRepo: "acme/widgets", Project: testProject, Title: key, Phase: stands, Generation: 1,
		Status: status, DispatchStatus: status, Rank: rank, HandedOver: true, LastDispatchSeq: 1})
	seedMirror(t, pool, key, status, waits...)
	seedLifecycle(t, pool, key)
	slot := record.Slot{Issue: key, Index: index, AdmittedAt: keptAdmittedAt}
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutSlot(context.Background(), tx, slot); err != nil {
			t.Fatalf("put the slot of %s: %v", key, err)
		}
		if record.PastReviewSlotPhase(stands) {
			binding := record.SlotBinding{Tree: key, Generation: 1, Task: "default", PullRequest: 42,
				ReviewEntry: 1, Head: "approved-head", ApprovedAt: keptAdmittedAt}
			if err := record.NewStore().BindSlot(t.Context(), tx, key, binding); err != nil {
				t.Fatalf("bind the approved slot of %s: %v", key, err)
			}
		}
	})
	return slot
}

// accepted applies fact through handlers and fails unless the daemon accepted it: an error and a
// refusal both fail it, so a reading after it is a reading of what the fact did.
// If the handlers include admission, its committed rank reads finish before the fixture reads it.
func accepted(t *testing.T, pool *pgxpool.Pool, id string, fact intake.Fact, handlers ...intake.Handler) {
	t.Helper()
	result, err := applyRankedFact(t, context.Background(), pool, "dispatch", id, fact, handlers...)
	if err != nil {
		t.Fatalf("apply %s: %v", id, err)
	}
	if result.Refusal != nil {
		t.Fatalf("apply %s: refused %+v", id, result.Refusal)
	}
}

// standsIn fails unless key stands in want.
func standsIn(t *testing.T, pool *pgxpool.Pool, key string, want phase.Phase, why string) {
	t.Helper()
	if got := issue(t, pool, key); got.Phase != want {
		t.Fatalf("%s stands in %s, want %s: %s", key, got.Phase, want, why)
	}
}

// claimableFor fails unless key holds one start, role's, carrying a task, and the outbox's own
// reading (record.Store.DueRows) lets a lane run it now. It answers the start.
func claimableFor(t *testing.T, pool *pgxpool.Pool, key string, role claim.Role, why string) midPhaseStart {
	t.Helper()
	start := theOneStart(t, pool, key)
	if start.role != role || start.task == "" || !start.claimable {
		t.Fatalf("the start of %s = %+v, want the %s's, carrying its task and claimable now: %s", key, start, role, why)
	}
	return start
}

// onItsSlot fails unless key's one start is role's, carrying a task, marked for the issue's
// admission slot and claimable now: the start runs on the slot the issue holds.
func onItsSlot(t *testing.T, pool *pgxpool.Pool, key string, role claim.Role, why string) {
	t.Helper()
	if start := claimableFor(t, pool, key, role, why); !start.needsSlot {
		t.Fatalf("the start of %s = %+v, want it marked for the issue's slot: %s", key, start, why)
	}
}

// heldWithNoSlot is the control each reading below is made beside: competitor is at work, holds
// no slot and the cap has none to give, so its start must stay unclaimable in the same reading
// that calls another start claimable.
func heldWithNoSlot(t *testing.T, pool *pgxpool.Pool, competitor string) {
	t.Helper()
	if holdsSlot(t, pool, competitor) {
		t.Fatalf("slots = %#v, want %s holding none: the cap is full", slots(t, pool), competitor)
	}
	if claimableStart(t, pool, competitor) {
		t.Fatalf("the starts of %s = %+v, want none claimable: it holds no slot and the cap has none to give",
			competitor, startsOf(t, pool, competitor))
	}
}

// competing records competitor as an issue at work that holds no slot, with its implementer's start
// owed: it stands in the waiting line and takes the first slot a pass frees.
func competing(t *testing.T, pool *pgxpool.Pool, competitor string) {
	t.Helper()
	slotlessRoot(t, pool, competitor, phase.Implementing, "in_progress", "C")
	oweMemberStart(t, pool, competitor, competitor, phase.Implementing)
}

// An issue keeps its admission slot from the reviewer's approval through its acceptance and its
// merge: accepting, retro and merging keep the slot the issue held in reviewing when the
// effective review approval of its head binds it (record.SlotRule.KeepsSlotAt). Each worker's
// start waits on that slot, which the issue already holds, so it is claimable as soon as it is written.
//
// Every case runs under a full cap with an issue at work that holds no slot (heldWithNoSlot), so a
// slot released by any pass goes to that issue, and a slot granted again carries the pass's clock
// rather than keptAdmittedAt: a kept slot is the same issue, index and grant time. The readings of
// claimability are the outbox's own (record.Store.DueRows, through startsOf); nothing here launches
// an agent.
func TestSlotKeptFromApprovalToMerge(t *testing.T) {
	t.Parallel()
	const competitor = "LEGION-300"

	t.Run("the approved issue keeps its slot through its acceptance, retro and merge", func(t *testing.T) {
		pool := migratedPool(t)
		admission := quiet(t, 1)
		const approved = "LEGION-200"
		kept := []record.Slot{slottedRoot(t, pool, approved, phase.Accepting, "needs_review", "B", 0)}
		seedGate(t, pool, record.DesignGate{Issue: approved, ArtifactID: "spec-200", LatestVersion: 1, ApprovedVersion: new(1)})
		competing(t, pool, competitor)

		tick(t, pool, admission, "pass-in-accepting")
		assertSlots(t, pool, kept)
		heldWithNoSlot(t, pool, competitor)

		by, generation, entry := rootArchitectsRead(t, pool, approved)
		accepted(t, pool, "sign-off", intake.SignOff{Issue: approved, By: by, Generation: generation, Entry: entry},
			admission.engine, admission)
		standsIn(t, pool, approved, phase.Retro, "it walks the default steps, and the sign-off moves it from accepting to its retro")
		assertSlots(t, pool, kept)
		onItsSlot(t, pool, approved, claim.RoleImplementer, "the retro runs on the slot the issue kept")
		heldWithNoSlot(t, pool, competitor)

		runStart(t, pool, approved)
		accepted(t, pool, "retro-complete", intake.HandoffComplete{Issue: approved, Role: claim.RoleImplementer,
			Generation: 1, Claim: "claim-" + approved, Commit: "retro-head"}, admission.engine, admission)
		standsIn(t, pool, approved, phase.Merging, "the retro's completion moves it to its merge")
		assertSlots(t, pool, kept)
		onItsSlot(t, pool, approved, claim.RoleMerger, "the merger runs on the slot the issue kept")
		heldWithNoSlot(t, pool, competitor)

		// The issue leaves the workflow, which is where the slot ends: the competitor takes it, and
		// the control's start, held until now, is claimable on it.
		closeTree(t, pool, admission, "closed", approved, "B")
		if holdsSlot(t, pool, approved) {
			t.Fatalf("slots = %#v, want %s holding none once it left the workflow", slots(t, pool), approved)
		}
		if !holdsSlot(t, pool, competitor) || !claimableStart(t, pool, competitor) {
			t.Fatalf("the starts of %s = %+v on slots %#v, want its implementer's start claimable on the slot the close freed",
				competitor, startsOf(t, pool, competitor), slots(t, pool))
		}
	})

	t.Run("an architect's send-back starts the implementer on the slot the issue kept", func(t *testing.T) {
		pool := migratedPool(t)
		admission := quiet(t, 1)
		const sentBack = "LEGION-400"
		kept := []record.Slot{slottedRoot(t, pool, sentBack, phase.Accepting, "needs_review", "B", 0)}
		competing(t, pool, competitor)

		tick(t, pool, admission, "pass-in-accepting")
		assertSlots(t, pool, kept)
		heldWithNoSlot(t, pool, competitor)

		// The engine alone applies the move back, so the reading after it is of the start the
		// transition wrote, before any admission pass could grant the issue a slot.
		by, generation, entry := rootArchitectsRead(t, pool, sentBack)
		accepted(t, pool, "sent-back", intake.BackwardMove{Issue: sentBack, Requester: claim.RoleArchitect,
			To: phase.Implementing, Reason: "the change needs work the acceptance found", By: by, Generation: generation, Entry: entry},
			admission.engine)
		standsIn(t, pool, sentBack, phase.Implementing, "the architect sent the work back to implementing")
		assertSlots(t, pool, kept)
		onItsSlot(t, pool, sentBack, claim.RoleImplementer, "the implementer's start waits for no new grant")
		heldWithNoSlot(t, pool, competitor)

		tick(t, pool, admission, "pass-after-the-send-back")
		assertSlots(t, pool, kept)
		onItsSlot(t, pool, sentBack, claim.RoleImplementer, "the pass after the send-back leaves the implementer on the same slot")
		heldWithNoSlot(t, pool, competitor)
	})

	t.Run("an unfinished prerequisite takes no slot from work past its review", func(t *testing.T) {
		pool := migratedPool(t)
		admission := quiet(t, 1)
		const merging, prerequisite = "LEGION-500", "LEGION-900"
		kept := []record.Slot{slottedRoot(t, pool, merging, phase.Merging, "in_progress", "B", 0, prerequisite)}
		seedMirror(t, pool, prerequisite, "in_progress")
		// The merger's start, as the retro's completion writes it (workflow.StartOrOwe).
		oweMemberStart(t, pool, merging, merging, phase.Merging)
		competing(t, pool, competitor)

		tick(t, pool, admission, "pass-in-merging")
		assertSlots(t, pool, kept)
		onItsSlot(t, pool, merging, claim.RoleMerger, "a Dispatch prerequisite still open holds no merge on the slot")
		heldWithNoSlot(t, pool, competitor)
	})

	// An issue that stood past its review on a release that kept no slot there holds none. Its
	// next worker is started as it was before that release: the start is claimable in the same
	// reading, under the full cap, beside the control that is not.
	t.Run("work past its review that holds no slot is not stopped", func(t *testing.T) {
		pool := migratedPool(t)
		admission := quiet(t, 1)
		const holder, approved, merging = "LEGION-100", "LEGION-210", "LEGION-510"
		kept := []record.Slot{slottedRoot(t, pool, holder, phase.Admitted, "in_progress", "A", 0)}
		slotlessRoot(t, pool, approved, phase.Accepting, "needs_review", "D")
		seedGate(t, pool, record.DesignGate{Issue: approved, ArtifactID: "spec-210", LatestVersion: 1, ApprovedVersion: new(1)})
		slotlessRoot(t, pool, merging, phase.Merging, "in_progress", "E")
		competing(t, pool, competitor)

		tick(t, pool, admission, "pass-past-review")
		assertSlots(t, pool, kept)
		heldWithNoSlot(t, pool, competitor)

		by, generation, entry := rootArchitectsRead(t, pool, approved)
		accepted(t, pool, "sign-off", intake.SignOff{Issue: approved, By: by, Generation: generation, Entry: entry},
			admission.engine, admission)
		standsIn(t, pool, approved, phase.Retro, "the sign-off moves it to its retro")
		claimableFor(t, pool, approved, claim.RoleImplementer, "the retro of work accepted before it held a slot is not stopped")
		heldWithNoSlot(t, pool, competitor)

		runStart(t, pool, approved)
		accepted(t, pool, "retro-complete", intake.HandoffComplete{Issue: approved, Role: claim.RoleImplementer,
			Generation: 1, Claim: "claim-" + approved, Commit: "retro-head"}, admission.engine, admission)
		standsIn(t, pool, approved, phase.Merging, "the retro's completion moves it to its merge")
		claimableFor(t, pool, approved, claim.RoleMerger, "the merge of work accepted before it held a slot is not stopped")
		heldWithNoSlot(t, pool, competitor)

		// A merger's start written in merging, as a retry or the repair of a worker with no task
		// writes one (workflow.StartOrOwe).
		startSlotless(t, pool, merging, phase.Merging, claim.RoleMerger, "Merge the change.")
		tick(t, pool, admission, "pass-in-merging")
		claimableFor(t, pool, merging, claim.RoleMerger, "the merge of work merging before it held a slot is not stopped")
		heldWithNoSlot(t, pool, competitor)
		if !holdsSlot(t, pool, holder) {
			t.Fatalf("slots = %#v, want %s keeping its slot", slots(t, pool), holder)
		}
	})

	// An issue gives its slot back while it waits on another issue before its approval
	// (admit's releaseSlotsForWaits), and its reviewer works on (the slot is accounting only), so
	// the approval can find it holding none. Its acceptance's sign-off then starts its retro as the
	// sign-off of an issue that never gave a slot back does: claimable in the same reading, under
	// the full cap, beside the control that is not.
	t.Run("work that gave its slot back for a wait before its approval is not stopped past it", func(t *testing.T) {
		pool := migratedPool(t)
		admission := quiet(t, 1)
		const released, prerequisite, control = "LEGION-220", "LEGION-920", "LEGION-310"
		slottedRoot(t, pool, released, phase.Reviewing, "needs_review", "B", 0, prerequisite)
		seedMirror(t, pool, prerequisite, "in_progress")
		seedGate(t, pool, record.DesignGate{Issue: released, ArtifactID: "spec-220", LatestVersion: 1, ApprovedVersion: new(1)})
		competing(t, pool, competitor)

		tick(t, pool, admission, "pass-in-reviewing")
		if got := issue(t, pool, released); holdsSlot(t, pool, released) || got.ReleasedForWaitAt == nil {
			t.Fatalf("%s on slots %#v carries the release mark %v, want its slot given back for its wait on %s",
				released, slots(t, pool), got.ReleasedForWaitAt, prerequisite)
		}
		if !holdsSlot(t, pool, competitor) {
			t.Fatalf("slots = %#v, want %s holding the slot the wait gave back", slots(t, pool), competitor)
		}

		// The reviewer's approval, at the fixture boundary: the issue stands in accepting with
		// the record the pass left, its release mark included.
		approvedRecord := issue(t, pool, released)
		approvedRecord.Phase, approvedRecord.Status, approvedRecord.DispatchStatus = phase.Accepting, "needs_review", "needs_review"
		putIssue(t, pool, approvedRecord)
		competing(t, pool, control)
		tick(t, pool, admission, "pass-in-accepting")
		heldWithNoSlot(t, pool, control)

		by, generation, entry := rootArchitectsRead(t, pool, released)
		accepted(t, pool, "sign-off", intake.SignOff{Issue: released, By: by, Generation: generation, Entry: entry},
			admission.engine, admission)
		standsIn(t, pool, released, phase.Retro, "the sign-off moves it to its retro")
		claimableFor(t, pool, released, claim.RoleImplementer, "the retro of work accepted while it held no slot is not stopped")
		heldWithNoSlot(t, pool, control)
	})

	// A plan whose task has no acceptance step moves from its review's approval straight to its
	// retro, so the transition that writes the approval's binding also writes the retro's start,
	// which reads the binding from the task's scope. The start is marked for the slot only where the
	// approval writes the binding on the scope itself (workflow's transition, oweSlot on s.issue),
	// not on a copy of the scope's issue.
	t.Run("an approval straight to the retro starts the retro on the slot the approval kept", func(t *testing.T) {
		pool := migratedPool(t)
		admission := pwAdmission(t, 1)
		const work = "LEGION-260"
		kept := []record.Slot{reviewedRoot(t, pool, work, 0)}
		seedKeptSlotPlan(t, pool, work, 2, "implementer", "reviewer")
		competing(t, pool, competitor)

		pwApplied(t, pool, admission, "github", "approval-"+work, pwReview("APPROVED", "the change is right"))
		standsIn(t, pool, work, phase.Retro, "a task with no acceptance step goes from its review to its retro")
		if got := issue(t, pool, work).SlotBinding; got == nil || got.Task != "a" {
			t.Fatalf("binding after the approval = %+v, want one of task a", got)
		}
		assertSlots(t, pool, kept)
		onItsSlot(t, pool, work, claim.RoleImplementer, "the retro the approval started runs on the slot the approval kept")
		heldWithNoSlot(t, pool, competitor)
	})
}

// TestASendBackFromRetroOrMergingKeepsItsSlot applies a real approval and then sends the same
// task back to implementing while another issue waits for the only slot. The implementer acts
// from retro and the merger acts from merging: a BackwardMove belongs to the current phase's
// role, and both moves are allowed while the pull request remains open. The engine handles the
// move alone so the start must be claimable before any pass can grant another slot.
func TestASendBackFromRetroOrMergingKeepsItsSlot(t *testing.T) {
	t.Parallel()
	for _, from := range []phase.Phase{phase.Retro, phase.Merging} {
		t.Run(string(from), func(t *testing.T) {
			pool := migratedPool(t)
			admission := pwAdmission(t, 1)
			const approved, competitor = "LEGION-240", "LEGION-300"
			kept := []record.Slot{reviewedRoot(t, pool, approved, 0)}
			competing(t, pool, competitor)

			approve(t, pool, admission, approved)
			signOffForKeptSlot(t, pool, admission, approved)
			if from == phase.Merging {
				runStart(t, pool, approved)
				completeKeptRetro(t, pool, admission, approved)
			}
			standsIn(t, pool, approved, from, "the approved task reached the phase it will be sent back from")
			tick(t, pool, admission, "pass-before-send-back")
			assertSlots(t, pool, kept)
			onItsSlot(t, pool, approved, phase.RoleFor(from), "the start before the send-back uses the kept slot")
			heldWithNoSlot(t, pool, competitor)
			runStart(t, pool, approved)

			sendBackKeptWork(t, pool, admission, approved, from)
			assertSlots(t, pool, kept)
			onItsSlot(t, pool, approved, claim.RoleImplementer, "the send-back starts before any new grant")
			heldWithNoSlot(t, pool, competitor)

			tick(t, pool, admission, "pass-after-send-back")
			assertSlots(t, pool, kept)
			onItsSlot(t, pool, approved, claim.RoleImplementer, "the pass leaves the implementation start claimable")
			heldWithNoSlot(t, pool, competitor)
			id, _ := keptWorkerStart(t, pool, approved, claim.RoleImplementer)
			keptClaimsStartOf(t, pool, id, claim.RoleImplementer, phase.Implementing)
		})
	}
}

// completeKeptRetro moves a default task from retro to merging using the implementer's handoff.
func completeKeptRetro(t *testing.T, pool *pgxpool.Pool, admission *Admission, key string) {
	t.Helper()
	accepted(t, pool, "retro-complete-"+key, intake.HandoffComplete{Issue: key, Role: claim.RoleImplementer,
		Generation: 1, Claim: claim.Token("claim-" + key), Commit: "head-42"}, admission.engine, admission)
}

// sendBackKeptWork applies the current worker's move to implementing with no admission pass.
func sendBackKeptWork(t *testing.T, pool *pgxpool.Pool, admission *Admission, key string, from phase.Phase) {
	t.Helper()
	role := phase.RoleFor(from)
	entry := spPhaseRow(t, pool, key, role).Entry
	accepted(t, pool, "sent-back-"+key, intake.BackwardMove{Issue: key, Requester: role,
		To: phase.Implementing, Reason: "the change needs another implementation pass", PhaseEntry: entry}, admission.engine)
	standsIn(t, pool, key, phase.Implementing, "the worker sent the task back to implementing")
}
