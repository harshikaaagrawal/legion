package admit

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// TestTheBindingEndsWhereTheApprovalOfTheCurrentHeadNoLongerHolds starts each case with an
// effective GitHub approval and another issue waiting for the only admission slot. It follows
// the stored approval, the complete slot tuple, and the outbox lane's listing and claim of
// queued starts. No agent process needs to run to show which starts admission lets through.
// The fixtures start at a completed review round, with a plan already in force where the
// case needs one. The member fixtures supply the old tree and the child's membership before
// its approval, so the case starts with the child's slot rather than starting the whole tree.
// The no-carry case presents that real approval at the adoption boundary with no task to carry;
// it does not ask another tree to adopt a member whose task is still running.
// The merge-forward case supplies an outstanding request to merge the base, so the synchronize
// fact must record its landing rather than just move the head.
// The carry's new branch is treated as delivered at the same boundary as the other
// admission tests (runBranchRows), so it cannot mask the new start's slot requirement.
func TestTheBindingEndsWhereTheApprovalOfTheCurrentHeadNoLongerHolds(t *testing.T) {
	t.Parallel()
	const work, competitor = pathsChild, "LEGION-300"
	setup := func(t *testing.T, withPlan, member bool) (*pgxpool.Pool, *Admission, record.SlotBinding, record.Slot) {
		t.Helper()
		pool, admission := migratedPool(t), pwAdmission(t, 1)
		kept := reviewedRoot(t, pool, work, 0)
		if member {
			slotlessRoot(t, pool, pathsRoot, phase.Implementing, "in_progress", "A")
			child := issue(t, pool, work)
			child.Tree, child.Parent = pathsRoot, new(pathsRoot)
			putIssue(t, pool, child)
			seedMirrorChild(t, pool, work, "needs_review", pathsRoot)
		}
		task := "default"
		if withPlan {
			seedKeptSlotPlan(t, pool, work, 2, "implementer", "reviewer", "acceptance:owner")
			task = "a"
		}
		competing(t, pool, competitor)
		approve(t, pool, admission, work)
		want := record.SlotBinding{Tree: work, Generation: 1, Task: task, PullRequest: 42, Head: "head-42", ReviewEntry: 1, ApprovedAt: fixedNow}
		if member {
			want.Tree = pathsRoot
		}
		assertLiveApproval(t, pool, work, want)
		assertSlots(t, pool, []record.Slot{kept})
		assertBindingEndsStartHeld(t, pool, competitor)
		return pool, admission, want, kept
	}
	takesSlot := func(t *testing.T, pool *pgxpool.Pool) {
		t.Helper()
		assertSlots(t, pool, []record.Slot{{Issue: competitor, Index: 0, AdmittedAt: fixedNow}})
		assertBindingEndsStart(t, pool, competitor, phase.Implementing, true)
	}
	status := func(key, to string, seq int64) intake.DispatchIssue {
		return intake.DispatchIssue{Key: key, ResolvedRepo: "acme/widgets", Seq: seq,
			Type: "issue.updated", Status: to, Title: key, Rank: "B", HandedOver: true}
	}
	stop := func(t *testing.T, pool *pgxpool.Pool, admission *Admission) {
		t.Helper()
		pwApplied(t, pool, admission, "api", "stop-task", intake.TaskStopped{Issue: work, Task: "a", By: architectClaim(t, work), Generation: 1})
		if got := issue(t, pool, work); !record.HeldFor(got, record.HoldTaskStopped) || got.Hold.From != phase.Accepting {
			t.Fatalf("stopped task stands in %s with hold %+v, want a stopped task held from accepting", got.Phase, got.Hold)
		}
	}
	version := func(t *testing.T, number int, task string, steps ...plan.Step) intake.PlanGiven {
		t.Helper()
		return intake.PlanGiven{Issue: work, Generation: 1, GivenBy: architectClaim(t, work),
			Plan: plan.Plan{ArtifactID: pathsArtifact, Version: number, Tasks: []plan.Task{{ID: task, Text: "Build the replacement widget.", Steps: steps}}}}
	}

	t.Run("a new pull request", func(t *testing.T) {
		pool, admission, _, kept := setup(t, false, false)
		signOffForKeptSlot(t, pool, admission, work)
		id, marked := keptWorkerStart(t, pool, work, claim.RoleImplementer)
		if !marked || !keptDue(t, pool, work, id) {
			t.Fatalf("retro start %d before replacement: marked %t, want marked and due on the approved slot", id, marked)
		}
		assertSlots(t, pool, []record.Slot{kept})

		pwApplied(t, pool, admission, "github", "replacement-opened", intake.PullRequestOpened{Repo: "acme/widgets", Number: 43,
			Branch: claim.IssueBranch(work), Base: "main", HeadSHA: "head-43", UpdatedAt: fixedNow.Add(time.Minute)})
		standsIn(t, pool, work, phase.Retro, "recording another pull request does not move the task")
		if pr := bindingEndsPullRequest(t, pool, work); pr.Number != 43 || pr.HeadSHA != "head-43" {
			t.Fatalf("recorded pull request = #%d at %s, want #43 at head-43", pr.Number, pr.HeadSHA)
		}
		assertEndedApproval(t, pool, work, "the replacement pull request opened")
		if got, _ := keptWorkerStart(t, pool, work, claim.RoleImplementer); got != id {
			t.Fatalf("retro starts on replacement: got %d, want original start %d unmarked in place", got, id)
		}
		assertBindingEndsStart(t, pool, work, phase.Retro, false)
		takesSlot(t, pool)
	})

	t.Run("a restart of the task", func(t *testing.T) {
		pool, admission, binding, kept := setup(t, true, false)
		stop(t, pool, admission)
		assertLiveApproval(t, pool, work, binding)
		pwApplied(t, pool, admission, "dispatch", "person-restarts-stopped-task", status(work, "todo", 2))
		assertEndedApproval(t, pool, work, "the same task restarted at its first step")
		standsIn(t, pool, work, phase.Implementing, "a person's todo restarts the stopped task")
		if task := taskOf(t, pool, work); task.Task != binding.Task || task.Place.Position != 1 {
			t.Fatalf("restarted task = %s at %+v, want task %s at step 1", task.Task, task.Place, binding.Task)
		}
		assertSlots(t, pool, []record.Slot{kept})
		assertBindingEndsStartHeld(t, pool, competitor)
		assertBindingEndsStart(t, pool, work, phase.Implementing, true)
		if got := workerStarts(t, pool, work); len(got) != 0 {
			t.Fatalf("starts after claiming the restarted first step = %v, want no starts past review", got)
		}
	})

	t.Run("a replacement of the task", func(t *testing.T) {
		pool, admission, binding, kept := setup(t, true, false)
		stop(t, pool, admission)
		assertLiveApproval(t, pool, work, binding)
		// Observe the real deletion in this fact's transaction. The restart that follows the
		// plan write also clears the binding, so an outside read could not distinguish the two.
		records := &bindingAtTaskDeletion{Store: record.NewStore(), key: work, task: binding.Task}
		admission.engine = workflow.New(records, workflow.Config{Project: testProject, Repositories: testRepositories,
			Steps: config.DesignGateRootIssues.Steps(), Clock: func() time.Time { return fixedNow }}, silent())
		applyOwnersCall(t, pool, admission, "replace-stopped-task", version(t, 2, "b", plan.Step{Role: "implementer"}))
		if !records.deleted {
			t.Fatalf("the replacement did not delete task %s", binding.Task)
		}
		assertEndedApproval(t, pool, work, "the new plan replaced task a with task b")
		if task := taskOf(t, pool, work); task.Task != "b" || task.PlanVersion != 2 || task.Place.Position != 1 {
			t.Fatalf("replacement task = %s at %+v of version %d, want task b at step 1 of version 2", task.Task, task.Place, task.PlanVersion)
		}
		standsIn(t, pool, work, phase.Implementing, "the replacement first step needs an ordinary slot")
		assertSlots(t, pool, []record.Slot{kept})
		assertBindingEndsStartHeld(t, pool, competitor)
		assertBindingEndsStart(t, pool, work, phase.Implementing, true)

		// Task b has no reviewer. Finishing its first step starts its retro on no slot.
		accepted(t, pool, "replacement-implemented", intake.HandoffComplete{Issue: work, Role: claim.RoleImplementer,
			Generation: 1, Claim: claim.Token("claim-" + work), Commit: "head-42",
			Summary: "Implemented task b.", HandoffRecord: "implement-b", HandoffVersion: 1}, admission.engine, admission)
		standsIn(t, pool, work, phase.Retro, "the replacement has no review or acceptance step")
		assertEndedApproval(t, pool, work, "the replacement reached retro without a review")
		assertBindingEndsStart(t, pool, work, phase.Retro, false)
		takesSlot(t, pool)
	})

	t.Run("a reset of the tree generation", func(t *testing.T) {
		pool, admission, binding, _ := setup(t, false, true)
		signOffForKeptSlot(t, pool, admission, work)
		standsIn(t, pool, work, phase.Retro, "the approved member queued its retro start")
		pwApplied(t, pool, admission, "dispatch", "park-tree", status(pathsRoot, "backlog", 2))
		assertLiveApproval(t, pool, work, binding)
		assertSlots(t, pool, []record.Slot{{Issue: competitor, Index: 0, AdmittedAt: fixedNow}})
		// Parking drops the original start with the member's suspended claims. Queue a
		// start through the normal writer to exercise a pending row at the reset boundary.
		oweMemberStart(t, pool, pathsRoot, work, phase.Retro)
		id, marked := keptWorkerStart(t, pool, work, claim.RoleImplementer)
		if !marked {
			t.Fatalf("member's queued retro start %d was not marked before the reset", id)
		}
		pwApplied(t, pool, admission, "dispatch", "reset-tree", status(pathsRoot, "todo", 3))
		if got := issue(t, pool, pathsRoot); got.Generation != 2 || got.Phase != phase.Admitted || got.Lingers() {
			t.Fatalf("re-admitted tree root = generation %d at %s, lingering %t; want generation 2 at admitted, no linger", got.Generation, got.Phase, got.Lingers())
		}
		assertEndedApproval(t, pool, work, "the tree reset, even though only its root was set to todo")
		if got, marked := keptWorkerStart(t, pool, work, claim.RoleImplementer); got != id || marked {
			t.Fatalf("member's queued retro start after the reset = %d, marked %t; want original start %d unmarked", got, marked, id)
		}
		takesSlot(t, pool)
	})

	t.Run("a leave followed by a rerun", func(t *testing.T) {
		t.Run("park and rerun a root", func(t *testing.T) {
			pool, admission, _, _ := setup(t, false, false)
			pwApplied(t, pool, admission, "dispatch", "park-approved-issue", status(work, "backlog", 2))
			standsIn(t, pool, work, phase.Done, "the issue left the workflow")
			assertEndedApproval(t, pool, work, "the issue left, before the rerun clears its generation")
			pwApplied(t, pool, admission, "dispatch", "rerun-approved-issue", status(work, "todo", 3))
			if got := issue(t, pool, work); got.Generation != 2 || got.Phase != phase.Admitted || got.Lingers() {
				t.Fatalf("rerun = generation %d at %s, lingering %t; want generation 2 at admitted, no linger", got.Generation, got.Phase, got.Lingers())
			}
			assertEndedApproval(t, pool, work, "the rerun has not had a new review")
			takesSlot(t, pool)
		})
		for _, tc := range []struct {
			name    string
			lingers bool
		}{
			{"a member merges in a running tree", false},
			{"a member merges in a lingering tree", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				pool, admission, binding, _ := setup(t, false, true)
				signOffForKeptSlot(t, pool, admission, work)
				runStart(t, pool, work)
				completeKeptRetro(t, pool, admission, work)
				standsIn(t, pool, work, phase.Merging, "the approved member is ready to merge")
				assertBindingEndsStart(t, pool, work, phase.Merging, true)
				if tc.lingers {
					pwApplied(t, pool, admission, "dispatch", "park-tree-before-merge", status(pathsRoot, "backlog", 2))
				}
				assertLiveApproval(t, pool, work, binding)
				pwApplied(t, pool, admission, "github", "merged", intake.PullRequestMerged{
					Repo: "acme/widgets", Number: 42, HeadSHA: "head-42", MergeSHA: "merge-42"})
				standsIn(t, pool, work, phase.Verifying, "GitHub merged the member's pull request, and its close waits for its checks")
				assertEndedApproval(t, pool, work, "the member's merge moved it out of merging")
				takesSlot(t, pool)
			})
		}
	})

	t.Run("the same task keeps its binding", func(t *testing.T) {
		t.Run("a send-back", func(t *testing.T) {
			pool, admission, binding, kept := setup(t, false, false)
			signOffForKeptSlot(t, pool, admission, work)
			runStart(t, pool, work)
			sendBackKeptWork(t, pool, admission, work, phase.Retro)
			tick(t, pool, admission, "pass-after-send-back")
			assertLiveApproval(t, pool, work, binding)
			assertSlots(t, pool, []record.Slot{kept})
			assertBindingEndsStartHeld(t, pool, competitor)
			assertBindingEndsStart(t, pool, work, phase.Implementing, true)
		})
		t.Run("a clean forward merge", func(t *testing.T) {
			pool, admission, binding, kept := setup(t, false, false)
			signOffForKeptSlot(t, pool, admission, work)
			pr := bindingEndsPullRequest(t, pool, work)
			pr.MergeForward = &record.MergeForward{Head: binding.Head, Base: "main", Role: claim.RoleImplementer}
			inTx(t, pool, func(tx pgx.Tx) {
				if err := record.NewStore().PutPullRequest(t.Context(), tx, pr); err != nil {
					t.Fatalf("record the outstanding merge-forward request: %v", err)
				}
			})
			const head = "head-with-main-merged-in"
			pwApplied(t, pool, admission, "github", "forward-merge-pushed", intake.PullRequestSynchronized{Repo: "acme/widgets",
				Number: 42, Branch: claim.IssueBranch(work), Base: "main", Before: binding.Head, HeadSHA: head, UpdatedAt: fixedNow.Add(time.Minute)})
			if landed := bindingEndsPullRequest(t, pool, work).MergeForward; landed == nil || landed.Landed != head {
				t.Fatalf("merge-forward request after synchronize = %+v, want the landing at %s recorded", landed, head)
			}
			pwApplied(t, pool, admission, "github", "forward-merge-is-clean", intake.PullRequestMergeability{Repo: "acme/widgets",
				Number: 42, Base: "main", HeadSHA: head, Mergeable: record.MergeabilityMergeable, MergeState: record.MergeStateClean,
				ReadAt: fixedNow.Add(2 * time.Minute)})
			pr = bindingEndsPullRequest(t, pool, work)
			if pr.Number != 42 || pr.HeadSHA != head || pr.MergeState != record.MergeStateClean {
				t.Fatalf("pull request after merge forward = #%d at %s (%s), want #42 clean at %s",
					pr.Number, pr.HeadSHA, pr.MergeState, head)
			}
			standsIn(t, pool, work, phase.Retro, "the forward merge does not restart its task")
			assertLiveApproval(t, pool, work, binding)
			assertSlots(t, pool, []record.Slot{kept})
			assertBindingEndsStartHeld(t, pool, competitor)
			assertBindingEndsStart(t, pool, work, phase.Retro, true)
		})
		t.Run("an edit to the plan text", func(t *testing.T) {
			pool, admission, binding, kept := setup(t, true, false)
			applyOwnersCall(t, pool, admission, "edit-only-the-text", version(t, 2, "a",
				plan.Step{Role: "implementer"}, plan.Step{Role: "reviewer"}, plan.Step{Role: "acceptance", Key: "owner"}))
			if task := taskOf(t, pool, work); task.Task != "a" || task.PlanVersion != 2 {
				t.Fatalf("task after the text edit = %s of version %d, want a of version 2", task.Task, task.PlanVersion)
			}
			standsIn(t, pool, work, phase.Accepting, "a text edit leaves the same task at acceptance")
			signOffForKeptSlot(t, pool, admission, work)
			assertLiveApproval(t, pool, work, binding)
			assertSlots(t, pool, []record.Slot{kept})
			assertBindingEndsStartHeld(t, pool, competitor)
			assertBindingEndsStart(t, pool, work, phase.Retro, true)
		})
	})

	t.Run("an orphan keeps only the approval of a carried task", func(t *testing.T) {
		t.Run("the task carries", func(t *testing.T) {
			pool, admission, binding, _ := setup(t, false, true)
			signOffForKeptSlot(t, pool, admission, work)
			runStart(t, pool, work)
			pwApplied(t, pool, admission, "dispatch", "close-source-tree", status(pathsRoot, "done", 2))
			pwApplied(t, pool, admission, "timer", "source-linger-ended", intake.LingerExpired{Issue: pathsRoot, Generation: 1})
			handover := status(work, "todo", 2)
			handover.Parent, handover.DaemonActor = pathsRoot, true
			pwApplied(t, pool, admission, "dispatch", "carry-orphan", handover)
			assertCarriedOrphan(t, pool, phase.Retro, nil)
			binding.Tree, binding.Generation = work, 2
			assertLiveApproval(t, pool, work, binding)
			assertSlots(t, pool, []record.Slot{{Issue: competitor, Index: 0, AdmittedAt: fixedNow}})
			assertBindingEndsStart(t, pool, competitor, phase.Implementing, true)
			pwApplied(t, pool, admission, "dispatch", "competitor-leaves", status(competitor, "backlog", 2))
			assertSlots(t, pool, []record.Slot{{Issue: work, Index: 0, AdmittedAt: fixedNow}})
			runBranchRows(t, pool, work)
			assertBindingEndsStart(t, pool, work, phase.Retro, true)
		})
		t.Run("the task does not carry", func(t *testing.T) {
			pool, admission, binding, _ := setup(t, false, true)
			pwApplied(t, pool, admission, "dispatch", "close-source-tree", status(pathsRoot, "done", 2))
			pwApplied(t, pool, admission, "timer", "source-linger-ended", intake.LingerExpired{Issue: pathsRoot, Generation: 1})
			// The release only takes members that stand at admitted in the closed tree.
			child := issue(t, pool, work)
			child.Phase, child.Status, child.DispatchStatus = phase.Admitted, "backlog", "backlog"
			putIssue(t, pool, child)
			assertLiveApproval(t, pool, work, binding)
			const target = "LEGION-400"
			slotlessRoot(t, pool, target, phase.Accepting, "needs_review", "A")
			pwApplied(t, pool, admission, "api", "adopt-without-task", intake.ChildAdoption{Tree: target,
				Children: []intake.AdoptedChild{{Issue: work, Parent: target, Seq: 2}}})
			if got := issue(t, pool, work); got.Tree != target || got.Generation != 2 || got.Phase != phase.Done {
				t.Fatalf("adopted member = tree %s, generation %d, phase %s; want %s, generation 2 parked at done",
					got.Tree, got.Generation, got.Phase, target)
			}
			assertEndedApproval(t, pool, work, "the member joined another tree without its old task")
			takesSlot(t, pool)
		})
	})
}

// assertLiveApproval reads the identity of the approval from the issue, including where it is
// live. A new grant, a different head or a binding left on the old tree is not the same approval.
func assertLiveApproval(t *testing.T, pool *pgxpool.Pool, key string, want record.SlotBinding) {
	t.Helper()
	got := issue(t, pool, key)
	live := got.LiveSlotBinding()
	if live == nil || live.Tree != want.Tree || live.Generation != want.Generation || live.Task != want.Task ||
		live.PullRequest != want.PullRequest || live.Head != want.Head || live.ReviewEntry != want.ReviewEntry ||
		!live.ApprovedAt.Equal(want.ApprovedAt) || live.Owed != want.Owed {
		t.Fatalf("%s has binding %+v (live %t), want live approval %+v", key, got.SlotBinding, live != nil, want)
	}
}

// assertEndedApproval requires the stored binding to be gone, not just hidden by a newer
// generation or by a phase that does not use it.
func assertEndedApproval(t *testing.T, pool *pgxpool.Pool, key, moved string) {
	t.Helper()
	if got := issue(t, pool, key); got.SlotBinding != nil {
		t.Fatalf("%s kept binding %+v after %s, want no stored approval", key, got.SlotBinding, moved)
	}
}

// assertBindingEndsStartHeld checks both reads of the waiting implementer's marked start.
// The lane cannot list it or claim it by id while another issue uses the only slot.
func assertBindingEndsStartHeld(t *testing.T, pool *pgxpool.Pool, key string) {
	t.Helper()
	heldWithNoSlot(t, pool, key)
	id, marked := keptWorkerStart(t, pool, key, claim.RoleImplementer)
	due := keptDue(t, pool, key, id)
	_, claimed := keptClaim(t, pool, id)
	if !marked || due || claimed {
		t.Fatalf("waiting start of %s: marked %t, due %t, claimed %t; want marked but not due or claimed", key, marked, due, claimed)
	}
}

// assertBindingEndsStart checks the actual outbox listing and leases the start, including one
// that needs no slot. It finishes the delivery so it cannot be mistaken for a later start.
func assertBindingEndsStart(t *testing.T, pool *pgxpool.Pool, key string, at phase.Phase, needsSlot bool) {
	t.Helper()
	role := phase.RoleFor(at)
	id, marked := keptWorkerStart(t, pool, key, role)
	if marked != needsSlot || !keptDue(t, pool, key, id) {
		t.Fatalf("start %d of %s in %s: marked %t, want due with needsSlot=%t", id, key, at, marked, needsSlot)
	}
	if needsSlot {
		keptClaimsStartOf(t, pool, id, role, at)
		return
	}
	row, claimed := keptClaim(t, pool, id)
	if !claimed {
		t.Fatalf("unmarked start %d of %s in %s was not claimable without a slot", id, key, at)
	}
	payload, err := record.DecodeOutboxPayload(row)
	if start, ok := payload.(record.SuperviseRequest); err != nil || !ok || start.Role != role || start.Phase != at || start.NeedsSlot {
		t.Fatalf("claimed row %d = %+v, %v; want the unmarked %s start of %s", id, payload, err, role, at)
	}
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().FinishOutbox(t.Context(), tx, id, row.LeaseToken); err != nil {
			t.Fatalf("finish start %d: %v", id, err)
		}
	})
}

// bindingEndsPullRequest reads the recorded pull request, so an ignored fact cannot pass a case
// that expects either a new number or a new head on the same number.
func bindingEndsPullRequest(t *testing.T, pool *pgxpool.Pool, key string) record.PullRequest {
	t.Helper()
	var pr *record.PullRequest
	inTx(t, pool, func(tx pgx.Tx) {
		var err error
		if pr, err = record.NewStore().PullRequest(t.Context(), tx, key); err != nil || pr == nil {
			t.Fatalf("read the pull request of %s: %v, %v", key, pr, err)
		}
	})
	return *pr
}

// bindingAtTaskDeletion delegates to PostgreSQL. It reads the issue immediately after the old
// task is deleted, before a restart of the new task can clear the old approval independently.
type bindingAtTaskDeletion struct {
	record.Store
	key, task string
	deleted   bool
}

// DeleteTasks checks that the version which removes the task also ends that task's approval.
func (s *bindingAtTaskDeletion) DeleteTasks(ctx context.Context, tx pgx.Tx, key string, generation uint64, tasks []string) error {
	if err := s.Store.DeleteTasks(ctx, tx, key, generation, tasks); err != nil {
		return err
	}
	if key != s.key || !slices.Contains(tasks, s.task) {
		return nil
	}
	got, err := s.Issue(ctx, tx, key)
	if err != nil {
		return err
	}
	if got == nil || got.SlotBinding != nil {
		return fmt.Errorf("%s still has approval for deleted task %s before the replacement's restart", key, s.task)
	}
	s.deleted = true
	return nil
}
