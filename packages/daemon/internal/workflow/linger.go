package workflow

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/wait"
)

// leave is an issue leaving the workflow for status (done, backlog, icebox, or triage). A root
// takes its tree with it into linger.
// A stacked merge does not delay the close. Only its production check waits for the merge
// that carries the change to the default branch.
// The root's production check (openCheckIfMerged) opens behind the linger's rows: the root's own
// IssueSuspend finishes without acting on the check's start (store.IssueSuspension's restarted
// fence), and the start resumes the checking role in the still-live pod. A child ends only itself:
// it leaves the table, its phase parked in done, so no transition or status write follows the
// human's move; the architect above it is told, and decides what the rest of its tree does, as the
// shipped daemon routes a child's close to the architect. A later todo re-enters the child. What
// becomes of the child's claims is the status's: a child parked in backlog, icebox or triage has
// every claim suspended with its session, for a later todo to resume; a child closed as done with
// no merged pull request (close_root, a human's done) is finished, so each of its claims is
// closed (issue_close: retired, its session kept for a later todo). Its pod goes either way, and
// the disk it ran on with it, so its Sandbox is deleted either way (record.IssueSuspend), while
// its parent keeps running in a pod of its own. A merged child closes on its checks once its
// production check closed in verifying; a person's done after its merge can close it with that
// check still to open or open, which the close spares the checking role for (podFree, below). A
// project whose `production_check` is off checks nothing in production, so its merged child
// close is like any other done: every claim is closed and the Sandbox deleted with the pod and the
// disk it ran on.
// A done child set back to todo opens a new run, and each of its claims comes back on the session
// it kept when a start of its role reaches it: the architect's and the planner's at its next first
// phase start. Every claim above is one of Legion's own; the issue's Dispatch claim is the
// board's, and Dispatch releases one at a close alone, so every departure short of a close queues
// the row that releases it (record.ClaimRelease).
//
// The merged pull request of each rule here is the issue's merge, the pull request of its task that
// merges (record.Store.MergePullRequestRow), which this function reads, as openCheckIfMerged and
// closeCheckOfARunThatLeft do: a merged pull request of another task of its plan is the work of a
// task that does not merge, and a done beside it is a done with no merged pull request.
//
// A done is also where the retro of the issue's run is owed (retroAtClose): a run that started and
// had no retro row gets its retro after the close. The close spares the retro's agent, which holds
// the pod, so no IssueSuspend is written while it is spared, and it spares the checking role of a
// merged child, which holds the pod while that child's check of its generation and merge is still
// to open or open; a check that closed already, as one that closed while the child waited in
// verifying, leaves the pod to the close, which writes the one IssueSuspend where nothing else is
// spared (podFree). It opens the retro once its stops are queued (openRetroAfterClose); the
// retro's end stops that agent and writes the suspension (finishRetroAfterClose). A retro running
// at the close keeps its turn, and the agent of a retro after an earlier close that is still open
// is spared by any later move of the issue too. A root whose park lingered its tree leaves no
// second time, but its later done is the close that owes its retro.
//
// A member's leave may be the last one a merged issue above it waited for: an issue whose pull
// request merged stands in verifying while any issue beneath it is in the workflow (its close's
// Beneath term, record.CloseFacts), and closes once nothing beneath it or open under it in Dispatch
// holds it and its checks pass. That is the tree root for a member of its tree, and any parent
// between them for a member below it, so the leave queues a read of the checks of every ancestor in
// verifying the departing issue stood beneath, which reads the children from Dispatch after the
// leave, and judges each of them (judgeClose). Every way a member stops holding one runs this
// function — a status moving to backlog, icebox, triage or done (dispatchIssue), a phase reaching
// done (transition), the architect's close_root, and LeaveUnslotted — and the controller's tick is
// the backstop. The child's check opens after that close, so its start row follows the linger's
// suspends and resumes the checking role as a root's own check does, rather than being stopped by
// them.
//
// Whatever the departure, the held start goes with the phase it was held in: an issue that leaves
// from awaiting_children stands at done holding nothing (record.Issue.ChildrenWait, the children
// of the wait among it, which the record's shape ties to that phase), as a held issue's hold goes
// with its leave, while the fact of its run that outlives the phase, the moment it last waited,
// stays on the record. A root a person moves to the backlog while it waits on its children leaves
// like any root moved to the backlog, and a person's todo re-admits it as a new generation
// (admit's readmit).
//
// Whatever the departure, the issue carries no mark of a slot released for a wait afterwards.
// The mark is the daemon's answer to "this issue was started and its row is gone because it
// waits on another issue" (record.Issue.ReleasedForWaitAt, which lists every write that clears
// it). Admission's release reads the project's live issues alone (admit's releaseSlots), and a
// child this function parks at phase.Done is in neither half of that read
// (record.Postgres.LiveIssues) and may never see its tree re-admitted, so without this write
// nothing would ever clear it. Left standing, a person's later todo would
// re-enter the issue carrying it, and the line would stand it among the issues whose work came
// back, at a moment from before the leave, rather than among the issues whose first phase can
// start, which are ordered by Dispatch rank (record.Waiting). The write is made whatever the
// record in hand says, because that copy may have been read before the release wrote the mark,
// and a departure is rare enough that one statement costs nothing.
//
// Nor does the pull request of any of its tasks keep a merge forward (clearMergeForward): the ask
// and its landing are of the run that is leaving, which ends the work of every task, and a run that
// comes back asks about a conflict afresh. This is the one place an issue leaves the workflow, so
// it is the one clear of a departure.
//
// The leave closes an earlier run's open production check as not run before closing any
// claim, unless closeCheckOfARunThatLeft leaves it open for openCheck to replace.
// A root whose tree an operator holds leaves through leaveUnderOperator, which skips
// openCheckIfMerged. A check kept for replacement stays open in that branch.
// Closing the check does not write Dispatch status, close the issue, or suspend the pod.
// The leave decides those as it does for an issue with no check.
func (e *Engine) leave(ctx context.Context, tx pgx.Tx, issue record.Issue, status string) error {
	e.logOnCommit(ctx, "workflow: issue left the workflow", "issue", issue.Key, "tree", issue.Tree, "status", status)
	if err := e.endSlotBinding(ctx, tx, &issue); err != nil {
		return err
	}
	if err := e.store.ClearReleasedForWait(ctx, tx, issue.Key); err != nil {
		return fmt.Errorf("clear the slot release of %s for what it waits on: %w", issue.Key, err)
	}
	if status != record.DoneStatus {
		if err := e.store.ClearStackedCheckWaits(ctx, tx, issue.Key); err != nil {
			return err
		}
	}
	if err := e.untellUnresumedChanges(ctx, tx, issue); err != nil {
		return err
	}
	if _, err := e.clearMergeForward(ctx, tx, issue.Key); err != nil {
		return err
	}
	if err := e.closeCheckOfARunThatLeft(ctx, tx, issue, status); err != nil {
		return err
	}
	if claim.IsTreeRoot(issue.Key, issue.Tree) {
		if issue.Lingers() {
			// A root a park lingered leaves no second time, but a later done is its close, and
			// owes its run's retro as any close does (retroAtClose): its claims stand as the park
			// left them, and the retro's start resumes its agent.
			plan, err := e.retroAtClose(ctx, tx, issue, status)
			if err != nil {
				return err
			}
			pr, err := e.taskPullRequest(ctx, tx, issue, plan)
			if err != nil {
				return err
			}
			return e.openRetroAfterClose(ctx, tx, issue, plan, pr)
		}
		// A root whose step rests on an ancestor's approval ends here the wait that ancestor's
		// sign-off and close hold for it (dispatch://INFRA-3320, R8), whichever way it leaves, so
		// that ancestor's architect is told, and a step of it that waits on an ancestor's approval
		// request ends that wait with nobody told, so no approval opens it later (leaveBases).
		if err := e.leaveBases(ctx, tx, issue, status); err != nil {
			return err
		}
		if held, err := record.OperatorHoldsTree(ctx, e.store, tx, issue); err != nil || held {
			if err != nil {
				return err
			}
			return e.leaveUnderOperator(ctx, tx, issue, status)
		}
		// The root's retro is decided as it stands, before its linger writes it done.
		plan, err := e.retroAtClose(ctx, tx, issue, status)
		if err != nil {
			return err
		}
		var retroAgent claim.Token
		if plan.kind != retroCloseNone {
			retroAgent = plan.agent
		}
		if err := e.beginLinger(ctx, tx, issue, status, retroAgent); err != nil {
			return err
		}
		if err := e.releaseParkedClaim(ctx, tx, issue, status); err != nil {
			return err
		}
		if status != "done" {
			return nil
		}
		pr, err := e.taskPullRequest(ctx, tx, issue, plan)
		if err != nil {
			return err
		}
		if err := e.openRetroAfterClose(ctx, tx, issue, plan, pr); err != nil {
			return err
		}
		mergedPR, err := e.store.MergePullRequestRow(ctx, tx, issue.Key)
		if err != nil {
			return err
		}
		path, err := e.checkPathAtClose(ctx, tx, mergedPR)
		if err != nil {
			return err
		}
		return e.openCheckIfMerged(ctx, tx, issue, mergedPR, path, false)
	}
	// The child's retro is decided as it stands, before the leave writes it done.
	plan, err := e.retroAtClose(ctx, tx, issue, status)
	if err != nil {
		return err
	}
	// The leave ends the child's task with its run, where it stands (endTaskWithLeave).
	if issue.Phase != phase.Done {
		if err := e.endTaskWithLeave(ctx, tx, &issue, status); err != nil {
			return err
		}
	}
	pr, err := e.store.MergePullRequestRow(ctx, tx, issue.Key)
	if err != nil {
		return err
	}
	merged := status == "done" && pr != nil && pr.State == record.PullRequestMerged
	var path stackedCheckPath
	if merged {
		path, err = e.checkPathAtClose(ctx, tx, pr)
		if err != nil {
			return err
		}
	}
	op := record.SuperviseOp("suspend")
	if status == "done" {
		op = "issue_close"
	}
	// The close spares the claims that still work the issue after it: the agent of the retro the
	// close starts or keeps, the agent of a retro after an earlier close that is still open, and
	// the claim of the worker on the checking role's step of a merged child whose close opens a
	// production check or records a wait for one (Engine.workerClaim, the claim the check's close
	// reaches). A spared retro agent holds the pod. The checking role's claim holds it while the
	// child's check of this generation and merge is still to open or open, or while the check waits
	// for its base to merge; a check that closed already, as one that closed while the child waited
	// in verifying, closed the checking role's claim and deleted nothing of the pod, so the close
	// writes the one IssueSuspend (podFree).
	var spared []claim.Token
	if plan.kind != retroCloseNone {
		spared = spareClaim(spared, plan.agent)
	}
	if spared, err = e.spareRetroAgent(ctx, tx, issue, spared); err != nil {
		return err
	}
	podFree := len(spared) == 0
	if (path.carrier != nil || path.waitFor != "") && e.checkRole() != "" {
		checks, err := e.store.ProductionChecksOfIssue(ctx, tx, issue.Key)
		if err != nil {
			return err
		}
		if path.carrier == nil {
			podFree = false
		} else {
			merge := carriedMerge(issue, *path.carrier)
			hasCheck := slices.ContainsFunc(checks, func(check record.ProductionCheck) bool {
				return e.checkStands(issue, check, merge)
			})
			podFree = podFree && hasCheck && !slices.ContainsFunc(checks, record.ProductionCheck.Open)
		}
		checking, err := e.workerClaim(ctx, tx, issue, e.checkRole())
		if err != nil {
			return err
		}
		spared = spareClaim(spared, checking)
	}
	if err := e.everyClaim(ctx, tx, issue, op, fmt.Sprintf("%s is %s", issue.Key, status), spared...); err != nil {
		return err
	}
	if err := e.releaseParkedClaim(ctx, tx, issue, status); err != nil {
		return err
	}
	members, err := e.treeMembers(ctx, tx, issue)
	if err != nil {
		return err
	}
	above := record.Above(issue, members)
	var root *record.Issue
	for i := range members {
		if members[i].Key == issue.Tree {
			root = &members[i]
			break
		}
	}
	if root == nil {
		return fmt.Errorf("suspend issue %s: tree root %s is not recorded", issue.Key, issue.Tree)
	}
	// A spared claim holds the pod, so the Sandbox stays while any claim is spared but a checking
	// role whose check closed already (podFree): the close of the check, or the end of the retro,
	// writes the suspension (closeCheck, finishRetroAfterClose).
	if podFree {
		if err := e.enqueue(ctx, tx, issue.Key, record.IssueSuspend{
			Tree: issue.Tree, Generation: issue.Generation, TreeGeneration: root.TreeRun(),
		}); err != nil {
			return err
		}
	}
	kind := record.NoticeKind("child-status")
	if status == "done" {
		kind = "child-closed"
	}
	if err := e.notice(ctx, tx, issue.Key, record.Notice{Kind: kind, Role: claim.RoleArchitect, Reason: leftNotice(issue, status, pr, members)}); err != nil {
		return err
	}
	// This departure may be the last one any merged ancestor of the issue waited for, and not
	// only the tree root's: the wait reads the issues beneath an issue (record.OpenBeneath), so a
	// child that merged before the grandchild under it stands in verifying too. Each ancestor in
	// verifying has its checks read again, which reads its children from Dispatch after this leave
	// (D15), and is judged on what it holds now. Each ancestor's record is read again rather than
	// taken from the snapshot above, because closing the nearest one leaves (closeOnChecks's own
	// leave) and may close the ones above it on the way. The same departure may be the last one an
	// ancestor held before its retro waited for, a parent whose last step is not the owner's
	// acceptance (record.HoldForChildren): the fact's settle starts its retro (releaseHeldParents),
	// as it does for every other change of what stands beneath it.
	for _, ancestor := range above {
		current, err := e.store.Issue(ctx, tx, ancestor.Key)
		if err != nil {
			return err
		}
		if current == nil || current.Phase != phase.Verifying {
			continue
		}
		if err := e.askCloseRead(ctx, tx, *current); err != nil {
			return err
		}
		if err := e.judgeClose(ctx, tx, *current); err != nil {
			return err
		}
	}
	// The retro opens after the close, as the check does, so its start follows the stops above.
	if err := e.openRetroAfterClose(ctx, tx, issue, plan, pr); err != nil {
		return err
	}
	if !merged {
		return nil
	}
	lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree)
	if err != nil {
		return err
	}
	return e.openCheckIfMerged(ctx, tx, issue, pr, path, lingers)
}

// leaveState is the state the task of w is in once its issue leaves the workflow at status: done
// where the status is done, which is a merged pull request's close and a person's close alike, and
// left at any other status (backlog, icebox, triage), where the issue goes out before its task is
// done. Either way the task keeps its place. A task that already left at an earlier leave of its
// run, done or left, keeps the state that leave wrote, since nothing moves it again.
func leaveState(w Walk, status string) record.TaskState {
	switch {
	case w.State == record.TaskDone || w.State == record.TaskLeft:
		return w.State
	case status == "done":
		return record.TaskDone
	}
	return record.TaskLeft
}

// endTaskWithLeave writes issue out of the workflow at status: each task of its run ends where it
// stands, in the state its leave gives it (endTasks), which writes the phase done, and its hold,
// its wait on a person and the start it held while it waited on its children
// (record.Issue.ChildrenWait) are cleared, in the caller's transaction (WriteIssue, where the issue
// stands where its tasks put it), whatever the plan's count of tasks. Every leave ends its tasks
// here: a child's (leave), a root's that begins its linger (beginLinger) and a waiting root's
// while the operator runs a tree under its key (leaveUnderOperator). issue is the caller's record,
// which it writes with any field it set, and which stands as written after: the issue itself, read
// for none of its tasks.
func (e *Engine) endTaskWithLeave(ctx context.Context, tx pgx.Tx, issue *record.Issue, status string) error {
	if err := e.endTasks(ctx, tx, issue, phase.Done, status); err != nil {
		return err
	}
	issue.Phase, issue.Hold, issue.Awaiting, issue.ChildrenWait = phase.Done, nil, nil, nil
	return e.WriteIssue(ctx, tx, *issue)
}

// endTasks ends each task of issue's run where it stands, in the state a leave at status gives it,
// with the phase to (moveTask on each task's scope, leaveState), at the place the task stands
// (Walk.Place), whether to is done or verifying, on the scopes read on issue as the caller passes
// it, and gives issue the running steps the last move left. A leave ends its tasks here
// (endTaskWithLeave), and so does the end of a next change with no pull request (endChange).
func (e *Engine) endTasks(ctx context.Context, tx pgx.Tx, issue *record.Issue, to phase.Phase, status string) error {
	scopes, err := e.scopes(ctx, tx, *issue)
	if err != nil {
		return err
	}
	for i := range scopes {
		s := &scopes[i]
		if err := e.moveTask(ctx, tx, s, to, s.walk.Place, leaveState(s.walk, status)); err != nil {
			return err
		}
		// The issue stands where the last move left its running steps, read fresh after it.
		issue.Running = s.issue.Running
	}
	return nil
}

// releaseParkedClaim queues the row that clears the issue's Dispatch claim when the issue is
// parked rather than closed: Dispatch releases a claim at a close alone. The row carries
// nothing of the holder, which it reads with the issue's record when it runs.
func (e *Engine) releaseParkedClaim(ctx context.Context, tx pgx.Tx, issue record.Issue, status string) error {
	if status == "done" {
		return nil
	}
	return e.enqueue(ctx, tx, issue.Key, record.ClaimRelease{})
}

// leftNotice is the reason of the child-closed or child-status notice that tells the architect
// above child that it left the workflow at status (leave). It starts with "<KEY> is <status>",
// and it names after that what the move leaves for that architect to act on
// (dispatch://INFRA-3178/spec R4). The first is the child's pull request, the one of its merge
// (leave's read, record.Store.MergePullRequestRow), while it is open: the daemon closes no pull
// request, and a merge of it later closes nothing (merged). The second is each recorded issue
// under the child that is not done, with its status, in key order: the move ends the child alone,
// so an issue under it in the workflow runs on, and one out of the workflow stays out
// (record.Beneath, over members, the tree's records). A child with nothing to name gets the first
// sentence alone, so every reader of that bare reason stays valid. The record holds no state that
// says a pull request is in the merge queue (the daemon hears only GitHub's removal from it,
// intake.PullRequestDequeued), so the notice cannot say so.
func leftNotice(child record.Issue, status string, pr *record.PullRequest, members []record.Issue) string {
	reason := fmt.Sprintf("%s is %s", child.Key, status)
	if pr != nil && pr.State == record.PullRequestOpen {
		reason += fmt.Sprintf(". Its pull request #%d is open", pr.Number)
	}
	under := record.Beneath(child, members)
	slices.SortFunc(under, func(a, b record.Issue) int { return strings.Compare(a.Key, b.Key) })
	var open []string
	for _, member := range under {
		if member.Status != record.DoneStatus {
			open = append(open, fmt.Sprintf("%s (%s)", member.Key, member.Status))
		}
	}
	if len(open) > 0 {
		reason += ". Under it, not done: " + strings.Join(open, ", ")
	}
	return reason
}

// leaveUnderOperator takes a waiting root out of the workflow while the operator runs a tree under
// its key: its record's phase is done, so todo with the label re-admits it as a closed root's does,
// and its task, where it has one, ends as a leave's does. Its claims, its pod and its tree's
// cleanup are the operator's, which share the root's tokens and names, so no suspend,
// IssueSuspend, linger close or disarm is queued for the workflow's record, and the workflow never
// ran a phase of it to check in production. The one row it queues is the move's Dispatch claim
// release (releaseParkedClaim), as every move short of a close does: it releases nothing while the
// operator holds the tree, and writes why into the root's record (operator-tree), so a role that
// reads the record learns why the claim stays; and if the operator's hold has ended by the time it
// runs, it judges the claim as any move's row does.
func (e *Engine) leaveUnderOperator(ctx context.Context, tx pgx.Tx, root record.Issue, status string) error {
	e.logOnCommit(ctx, "workflow: a waiting root left the workflow while the operator runs a tree under its key; the operator's tree is left alone",
		"issue", root.Key, "tree", root.Tree, "status", status)
	// The record's phase is done, and its task ends with its run where it stands, as every leave's
	// does (endTaskWithLeave), though the workflow never started it: the operator's tree runs the
	// work under this key. A todo re-admits it as a closed root's does.
	if err := e.endTaskWithLeave(ctx, tx, &root, status); err != nil {
		return err
	}
	return e.releaseParkedClaim(ctx, tx, root, status)
}

// LeaveUnslotted takes out of the workflow a root admission found in it with neither a slot nor a
// place in the waiting line (admit's releaseUnslotted), as a status leaving todo takes a waiting root
// out (leave, at the status the root stands at): its phase is done and its tree lingers, so nothing
// starts for it, and a todo with the label re-admits it as a lingering root's does. That status is
// the move, so no status write the daemon queued before it lands over it, as for any move out of
// the workflow (dispatchIssue).
func (e *Engine) LeaveUnslotted(ctx context.Context, tx pgx.Tx, root record.Issue) error {
	if err := e.store.DropStatusWrites(ctx, tx, root.Key); err != nil {
		return err
	}
	return e.leave(ctx, tx, root, root.Status)
}

// checkPathAtClose finds what the check will use or wait for before the close retires claims.
func (e *Engine) checkPathAtClose(ctx context.Context, tx pgx.Tx, pr *record.PullRequest) (stackedCheckPath, error) {
	if pr == nil || pr.State != record.PullRequestMerged {
		return stackedCheckPath{}, nil
	}
	if pr.MergedIntoIssueBase {
		return e.stackedMergePath(ctx, tx, pr, nil)
	}
	return stackedCheckPath{carrier: pr}, nil
}

// openCheckIfMerged opens the production check on the carrying merge when the project checks
// production. If that merge is still owed, it records a wait on pr, the merged pull request the
// caller read, only when a checking role is configured. pr is the pull request of issue's task
// that merges (record.Store.MergePullRequestRow), so a merged pull request of another task of its
// plan opens no check. With neither a carrier nor a wait, it records nothing and logs the missing
// path if pr is merged and the project checks production.
func (e *Engine) openCheckIfMerged(ctx context.Context, tx pgx.Tx, issue record.Issue, pr *record.PullRequest, path stackedCheckPath, wake bool) error {
	if path.waitFor != "" && e.checkRole() != "" {
		e.logOnCommit(ctx, "workflow: production check waits for a later merge to carry the change past other issues' branches",
			"issue", issue.Key, "pullRequest", pr.Number, "base", path.waitFor, "defaultBranch", issue.DefaultBranch)
		return e.store.SetStackedCheckWait(ctx, tx, issue.Key, pr.Branch, path.waitFor, path.after)
	}
	if path.carrier == nil {
		if pr != nil && pr.State == record.PullRequestMerged && e.checkRole() != "" {
			e.logOnCommit(ctx, "workflow: the recorded merges could not be followed, so no production check opened",
				"issue", issue.Key, "pullRequest", pr.Number, "base", pr.Base, "defaultBranch", issue.DefaultBranch, "mergedAt", pr.MergedAt)
		}
		return nil
	}
	return e.openCheck(ctx, tx, issue, carriedMerge(issue, *path.carrier), wake)
}

// closeCheckOfARunThatLeft closes an earlier run's open production check as not run.
// On done, it keeps the check open for replacement if the pull request of the issue's task that
// merges (record.Store.MergePullRequestRow, the merge the same leave's openCheckIfMerged reads) is
// merged and both its merge and the check path's merge differ from the earlier check's merge.
// The check path can use the issue's own merge or, for a stacked merge, a later merge of the
// base that carries the change out of other issues' branches. A wait or a missing path cannot
// replace the check. A stacked merge (record.PullRequest.MergedIntoIssueBase) is no merge of the
// issue, so it is never read as the issue's merge snapshot (mergeOf), which names an earlier
// run's merge where one stands: only its check path is read.
// A root whose tree an operator holds leaves through leaveUnderOperator, which skips
// openCheckIfMerged. A check kept for replacement stays open in that branch.
//
// markCheckClosed ends the check and its look's task, but does not write Dispatch status, close
// the issue, or suspend the pod. The leave decides those. An issue whose generation did not
// increase, such as a done child that a person parks and sets done again, keeps its check.
func (e *Engine) closeCheckOfARunThatLeft(ctx context.Context, tx pgx.Tx, issue record.Issue, status string) error {
	checks, err := e.earlierRunsOpenChecks(ctx, tx, issue)
	if err != nil || len(checks) == 0 {
		return err
	}
	var pr *record.PullRequest
	var path stackedCheckPath
	if status == record.DoneStatus {
		pr, err = e.store.MergePullRequestRow(ctx, tx, issue.Key)
		if err != nil {
			return err
		}
		if pr != nil && pr.State == record.PullRequestMerged {
			path, err = e.checkPathAtClose(ctx, tx, pr)
			if err != nil {
				return err
			}
		}
	}
	for _, check := range checks {
		message := "workflow: production check of a run that left with no merge closes as not run"
		if pr != nil && pr.State == record.PullRequestMerged && (pr.MergedIntoIssueBase || !e.checksMerge(check, mergeOf(issue, *pr))) {
			if path.carrier != nil && !e.checksMerge(check, carriedMerge(issue, *path.carrier)) {
				continue
			}
			message = "workflow: production check closes as not run because the new run's merge opens no check now"
		}
		e.logOnCommit(ctx, message, "issue", issue.Key, "mergeCommit", check.MergeSHA, "status", status,
			"generation", issue.Generation, "openedGeneration", check.OpenedGeneration)
		if err := e.markCheckClosed(ctx, tx, &check, record.CheckNotRun, ""); err != nil {
			return err
		}
	}
	return nil
}

// awaitsMerge says whether issue awaits its merge: it stands in merging (record.StandsIn), held
// from it included, as by a failed merger's claim, an escalation, a stopped task's hold or the hold
// the upgrade's data move left an issue that was held in production_check. The merge is what ends
// merging, so a merged pull request there is a merge still to be taken rather than a merger still
// at work. It stays a question of its own rather than folding into record.Accepted: a root in
// retro has been accepted and does not await its merge, and this is what takes an issue's merge
// (merged, closeMerged), what takes a merge already recorded at the boot (sweepMerged) and what
// keeps that merge against a later pull request (pullRequestOpened, through waitsToCloseOnMerge).
func awaitsMerge(issue record.Issue) bool {
	return record.StandsIn(issue, phase.Merging)
}

// waitsToCloseOnMerge says whether issue waits to close on a merge the record holds for it, so a
// pull request opened from its branch later is not recorded over that merge (pullRequestOpened):
// GitHub never sends the merge again. It awaits its merge (awaitsMerge), or it is a parent held for
// its children (record.HeldForChildren), whose release leads it into merging, where the merge
// already made is taken (closeMerged: into verifying, or done where its close waits for nothing):
// the release itself moves it there where the hold is from merging (StartHeldRetro), and the
// completion of the retro the release starts does where the hold is from retro, on a run whose row
// of run_retros holds retro_beside_merge false (transition). An issue that waits in verifying on
// its merge keeps that merge too, which pullRequestOpened reads beside this.
func waitsToCloseOnMerge(issue record.Issue) bool {
	return awaitsMerge(issue) || record.HeldForChildren(issue)
}

// InWorkflow says whether an issue is in the workflow: its status is one the workflow runs in and
// its phase short of done. One still admitted counts, since it will run — a root reopened inside
// its linger (admit's readmit) stands in `admitted` with no role's phase until its architect
// reaches planning, and is running again from the reopen. It is the production check's "runs
// again" predicate (check.go) and the outbox's (checkLookHolds): a look of an issue that runs
// again would resume the implementer and relaunch its Sandbox under the run, so none starts.
//
// The rule itself is pods.Standing.InWorkflow, which the pod gate reads with the issue's linger
// (pods.InWorkflowNotLingering) and this reads without it: one statement, so a terminal phase
// added to it moves admission, the linger, the production check and the release gate together.
func InWorkflow(issue record.Issue) bool {
	return issue.Standing().InWorkflow(record.OutOfWorkflow)
}

// beginLinger suspends the root's whole tree and arms its linger deadline, ending the root's hold
// if it has one, as a child's leave does, and its task with the state its leave at status gives it
// (leaveState). Its one caller (leave) calls it once per close: a root that already lingers leaves
// no second time. The suspension spares the agent of every retro of no phase open in the tree: a
// retro after a close, or a retro beside the merge of a member in merging. It spares too
// rootRetro, the agent of the retro the root's own close starts or keeps ("" for none). Each keeps
// its turn, its session and its issue's pod, so no IssueSuspend is written for an issue with a
// spared claim, and the retro's end writes it (finishRetroAfterClose).
func (e *Engine) beginLinger(ctx context.Context, tx pgx.Tx, root record.Issue, status string, rootRetro claim.Token) error {
	until := e.lingerAt()
	members, err := e.treeMembers(ctx, tx, root)
	if err != nil {
		return err
	}
	open, err := e.store.OpenRetrosOfTree(ctx, tx, root.Tree)
	if err != nil {
		return err
	}
	spared := map[string][]claim.Token{}
	for _, retro := range open {
		spared[retro.Issue] = spareClaim(spared[retro.Issue], retro.Agent)
	}
	if rootRetro != "" {
		spared[root.Key] = spareClaim(spared[root.Key], rootRetro)
	}
	root.LingerUntil = &until
	// The root's leave writes it done, and ends its task where it stands (endTaskWithLeave).
	if err := e.endTaskWithLeave(ctx, tx, &root, status); err != nil {
		return err
	}
	for _, member := range members {
		if err := e.everyClaim(ctx, tx, member, "suspend", fmt.Sprintf("the tree of %s lingers", root.Key), spared[member.Key]...); err != nil {
			return err
		}
		if len(spared[member.Key]) > 0 {
			continue
		}
		if err := e.enqueue(ctx, tx, member.Key, record.IssueSuspend{
			Tree: member.Tree, Generation: member.Generation, TreeGeneration: root.TreeRun(),
		}); err != nil {
			return err
		}
	}
	if err := e.enqueueAt(ctx, tx, root.Key, record.LingerClose{Generation: root.Generation}, until); err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: tree lingers", "tree", root.Key, "generation", root.Generation, "until", until)
	return nil
}

// unfinishedHandOvers is every member the close of a root's linger hands to Legion as a root of
// its own (handOver). A root that stayed done hands over every member it leaves in the workflow,
// whatever phase that member stands in. A root that did not stay done hands over only a member
// standing at phase.Merging whose pull request is still open, and nothing else. It is read
// before the close's own writes, because what the close hands over is also what it does not warn
// about: a decision a person made on one of these members, or on an issue below one, is owed to
// that member's architect once it is re-admitted, not left behind by this tree
// (warnKeptDecisionsOfAClosedTree).
//
// A reopen inside the linger resumes those members in the old tree instead: lingerExpired is
// fenced on the root generation, and the durable hand-over record makes a late daemon PATCH a
// no-op when the root came back before its event arrives. Each hand-over keeps the member's
// phase, gate, phase rows and pull request across a new root generation; promotion starts the
// phase's role again in that phase. A member that never started a phase carries no run
// (record.Issue.CarriesRun is false at phase.Admitted), so the new root carries none either, and
// its re-admission is another tree's work arriving rather than its own coming back: it is
// checked against its blockers as any other arrival is (blockers.Exempt).
//
// Under a done root the rule is the member's own state and not why it waited: its tree closed
// and it never started. A member standing at admitted is handed over whatever held it there — an
// unfinished Dispatch blocker, an ancestor the daemon had accepted (record.HeldUnderAccepted),
// such an ancestor that left the workflow during the linger, the children-first wait of a parent
// whose own children are still open, or the admission cap alone, which counts issues and so
// leaves a released child standing at admitted for a slot. The last two are ordinary rather than
// rare under that cap, which is why the state and not the hold is read. Nothing would start such
// a member where it stands: its tree has closed, the line offers a slot to nothing of a closed
// tree, and a status it already carries moves nobody, so a member left todo at admitted in a
// closed tree is left there for good — which is the whole of what the hand-over prevents. The
// hold is not read because it can be gone by the expiry while the member still stands there: an
// ancestor that held it can merge, or be moved to done or to backlog, during the linger.
//
// It is the record's status (record.Issue.Status) that says a member is in the workflow, under
// either rule, and under a done root the phase is not read at all: a member a person took out of
// the workflow is left with the tree (record.OutOfWorkflow), an unreleased child among them,
// while a member whose phase is done that a person set back to todo during the linger is handed
// over, and is admitted fresh because its phase carries no run.
//
// The clause for a root that did not stay done — one a person or a controller parked — is narrow
// on purpose. Such a root can be re-admitted, and a re-admission resumes a member of any other
// phase where it stood (admit's startMidPhaseMembers), so nothing of it is stranded by waiting.
// The one thing a re-admission cannot do is make the merge the park stopped: the merge is the
// merger's own call, made in its own turn, and that turn ended with the park. So the member this
// guard would otherwise strand is exactly the one holding an open pull request of its merge with no
// live tree left to merge it — green and approved, with nothing in the workflow that would ever
// merge it. Whether that pull request is open is the one fact here that record.Issue does not
// carry, so it is read from the pull_requests row of the member's task that merges alone
// (record.Store.MergePullRequestRow): an open pull request of another task of its plan is no merge
// the park stopped, and its state is all this reads, so the read loads none of what the pull
// request remembers of its settled heads. It is read only for a member of a non-done root's tree
// that this clause could take — one at phase.Merging that is in the workflow — so a tree of many
// members costs a handful of reads at most.
//
// What the close does around the hand-over, for a member handed over under either rule: the same
// expiry still queues a tree_close for every role of every member and a workspace removal for
// every member, handed over or not (lingerExpired), so a handed member's claims are retired, their
// sessions kept, and its workspace removed here with the rest of the tree. Its workspace comes
// back when the first start of its new generation reaches one of those retired claims (the
// promotion's start of its architect, or the start of its phase role): the outbox's start row
// provisions the workspace in its supervise.StateRetired branch and then relaunches the claim
// (internal/daemon/outbox.go). The phase it comes back in is the phase its record carries, and a
// member carried in merging is merged by its own merger under its new tree, since the park
// stopped the merge that tree's merger had not made. A member added to the handed set also takes
// the decisions parked on it with it: warnKeptDecisionsOfAClosedTree logs those as carried to the
// child's own architect rather than warning that this close left them behind.
//
// The non-done clause reads the member's phase itself rather than a predicate written over a
// hold, because the phase is the spec's own rule and a hold from the merge phase is a state no
// live daemon writes: a hold is written only where phase.RoleFor(record.StandsAt(issue)) is the
// role whose claim died (claimFailed), and the merger holds that phase, so its own death leaves
// the issue held from merging with its claim failed rather than held from a phase nobody works.
func (e *Engine) unfinishedHandOvers(ctx context.Context, tx pgx.Tx, root record.Issue, members []record.Issue) ([]record.Issue, error) {
	done := root.Status == "done"
	var handed []record.Issue
	for _, member := range members {
		if member.Key == root.Key || record.OutOfWorkflow(member.Status) {
			continue
		}
		if !done {
			if member.Phase != phase.Merging {
				continue
			}
			pr, err := e.store.MergePullRequestRow(ctx, tx, member.Key)
			if err != nil {
				return nil, err
			}
			if pr == nil || pr.State != record.PullRequestOpen {
				continue
			}
		}
		handed = append(handed, member)
	}
	return handed, nil
}

// handOver writes the durable fence before queuing the one Dispatch PATCH that sets the child todo
// and adds the legion label. intake consumes its daemon-authored event only while the fence names a
// root that still lingers at this generation; the direct child re-admission then carries state into
// the child's independent tree.
func (e *Engine) handOver(ctx context.Context, tx pgx.Tx, root, child record.Issue) error {
	if err := e.store.PutHandover(ctx, tx, record.Handover{Issue: child.Key, Tree: root.Tree, Generation: root.Generation}); err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a finished root hands its unfinished child to Legion", "issue", child.Key, "tree", root.Key,
		"phase", child.Phase, "status", child.Status)
	return e.enqueue(ctx, tx, child.Key, record.HandOverStatusWrite("todo", child.Status, root.Tree, root.Generation))
}

// lingerExpired closes the tree whose root's linger elapsed at the generation the fact names, at
// its deadline: a tree_close of every member's claims, the removal of every member's workspace
// (closeTreeRows), and the hand-over of each member unfinishedHandOvers names — every member a
// root that stayed done left in the workflow, or, under a root that did not, one left awaiting its
// merge with its pull request open. The close waits while a member's production check is open:
// the check's looks run in the tree's Sandbox, on its volume, which the close deletes, so the fact
// returns a wait naming the moment the earliest open check is bound to have ended its last look
// (its bound plus the look bound), rolls back unapplied, and its row runs again then — or sooner,
// since the close of the tree's last open check the close waits on re-arms the row (closeCheck).
// It waits only on the checks a tree waited on before a check outlived a child's re-entry
// (checksTheLingerWaitsOn).
//
// An open retro after a close holds no other issue (P8 of dispatch://INFRA-5602, as its architect
// ruled in dispatch://INFRA-5602/comment/cb340baf-4cb2-4c11-8ae2-801e623daa5e): the retro moves
// nothing, so it delays no hand-over, admission or start. The close applies at its deadline with
// such a retro open, hands each member over as it does with none, and writes every close row but
// the tree_close rows and the workspace removal of each member whose retro after its close is open:
// that retro keeps its agent and its pod. Nor is the tree's cleanup reserved while it is open
// (store's ReserveWorkflowTreeCleanup), so the tree's lifecycle stays open for the retro's agent,
// which an idle release takes and a message to its role topic wakes, and for the root architect a
// finding of it wakes (retroWake), which the close retired. The end of the tree's last open retro
// writes the close of what is left once the hour Envoy keeps a finding's message has passed
// (closeTreeAfterRetros): a fact naming RetrosEnded is that close coming due (closeAfterRetros). A
// fact naming RetrosEnded while the linger still runs is the stop of the root architect that the
// end of the tree's last retro after a close inside the linger left to that hour
// (suspendArchitectAfterRetros, suspendAfterRetros): it deletes no Sandbox but the root's, and that
// one only while no production check of the root is open (suspendRootPod), so no open production
// check of another member holds it. A tree whose root was reopened, or that lingers at a later
// generation, changes nothing.
func (e *Engine) lingerExpired(ctx context.Context, tx pgx.Tx, fact intake.LingerExpired) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil || issue.Generation != fact.Generation || !issue.Lingers() {
		return intake.Result{}, err
	}
	if fact.RetrosEnded != nil && record.Lingering(*issue, e.now()) {
		return e.suspendAfterRetros(ctx, tx, *issue, *fact.RetrosEnded)
	}
	open, err := e.checksTheLingerWaitsOn(ctx, tx, issue.Tree)
	if err != nil {
		return intake.Result{}, err
	}
	if len(open) > 0 {
		earliest := slices.MinFunc(open, func(a, b record.ProductionCheck) int { return a.BoundAt.Compare(b.BoundAt) })
		return intake.Result{}, wait.Until(earliest.BoundAt.Add(CheckLookBound),
			fmt.Sprintf("tree %s lingers past its deadline; member %s's production check is open", issue.Key, earliest.Issue))
	}
	if fact.RetrosEnded != nil {
		return e.closeAfterRetros(ctx, tx, *issue, *fact.RetrosEnded)
	}
	retros, err := e.store.OpenRetrosOfTree(ctx, tx, issue.Tree)
	if err != nil {
		return intake.Result{}, err
	}
	members, err := e.treeMembers(ctx, tx, *issue)
	if err != nil {
		return intake.Result{}, err
	}
	var closing []record.Issue
	var kept []string
	for _, member := range members {
		if slices.ContainsFunc(retros, func(retro record.RunRetro) bool { return retro.Issue == member.Key }) {
			kept = append(kept, member.Key)
			continue
		}
		closing = append(closing, member)
	}
	if err := e.closeTreeRows(ctx, tx, *issue, closing); err != nil {
		return intake.Result{}, err
	}
	// The line names the members whose close an open retro after a close defers, and only when
	// there are some, so a tree with none logs its close as it always did.
	closed := []any{"tree", issue.Key, "generation", issue.Generation, "issues", len(members)}
	if len(kept) > 0 {
		closed = append(closed, "retrosOpen", kept)
	}
	e.logOnCommit(ctx, "workflow: linger closed the tree", closed...)
	handed, err := e.unfinishedHandOvers(ctx, tx, *issue, members)
	if err != nil {
		return intake.Result{}, err
	}
	// The close ends the merge of each member it neither hands over nor leaves an open pull request:
	// that merge can no longer land, and the record keeps no mark of the close for the fact's settle
	// to read (closeLinger, mergeCanLand).
	if err := e.closeLinger(ctx, issue.Tree); err != nil {
		return intake.Result{}, err
	}
	if err := e.warnKeptDecisionsOfAClosedTree(ctx, tx, *issue, handed); err != nil {
		return intake.Result{}, err
	}
	for _, child := range handed {
		if err := e.handOver(ctx, tx, *issue, child); err != nil {
			return intake.Result{}, err
		}
	}
	return intake.Result{}, nil
}

// checksTheLingerWaitsOn is every open production check of tree that the close of its linger
// waits on (lingerExpired, closeCheck's re-arm, and the close the end of the tree's last retro
// after a close queues, closeTreeAfterRetros): each open check but one whose issue ran again
// since the check opened (ranAgain). Such a check is one a release before dispatch://INFRA-3518
// closed at the child's re-entry. It now stays open while the run holds the issue, starts no look
// there (endLookPending, checkWakeDue), and ends at the run's merge (closeEarlierCheck), at the
// run's leave with no merge (leave) or at its own bound (checkBound). A child re-enters only under a
// live tree (ReenterChild), but its root can leave while the child runs, which lingers the tree
// with the child still in the workflow, and the close of that tree hands the child over or leaves
// it in its phase. A wait on its check would hold the tree's Sandbox up to that check's bound, past
// the moment the tree closed before (decision 10 of dispatch://INFRA-3518/spec), and no look of
// that check runs in the Sandbox the close deletes. A root's own check never counts here: a root
// that ran again lingers only through its leave, which closes such a check. Each check's issue is
// read as recorded, since an issue handed over as a root of its own keeps its check's tree.
func (e *Engine) checksTheLingerWaitsOn(ctx context.Context, tx pgx.Tx, tree string) ([]record.ProductionCheck, error) {
	open, err := e.store.OpenProductionChecksOfTree(ctx, tx, tree)
	if err != nil {
		return nil, err
	}
	waits := open[:0]
	for _, check := range open {
		issue, err := e.store.Issue(ctx, tx, check.Issue)
		if err != nil {
			return nil, err
		}
		if issue != nil && ranAgain(*issue, check) {
			continue
		}
		waits = append(waits, check)
	}
	return waits, nil
}

// closeTreeRows queues the close of root's tree over members, its issues: a tree_close of every
// claim of every member, and the removal of every member's workspace. The rows are the ones every
// request of every claim of a member writes (claimTargets): one for each stored claim, which names
// it only where it is not its role's own token, and one by the role alone for each role the member
// can hold whose step's claim is none of those, so a claim that comes up after this read gets its
// close when the row runs. The executor closes the claim each row stands for
// (record.SuperviseRequest.ClaimOf). Each row names the root generation whose linger it closes: a
// member keeps its own generation across re-admission, so only that tells this linger's rows from
// a later one's. The linger's expiry writes them for every member but one whose retro after its
// close is open
// (lingerExpired). The close the end of the tree's last open retro queued writes them for each
// member whose retro after a close ended at the linger's deadline or later, and for the root where
// a retro's wake brought its architect back or where the tree's cleanup is not reserved yet, so
// that a tree_close of the tree reserves that cleanup even once each such member has left the tree
// (closeAfterRetros, rootCloseOwed).
func (e *Engine) closeTreeRows(ctx context.Context, tx pgx.Tx, root record.Issue, members []record.Issue) error {
	for _, member := range members {
		targets, err := e.claimTargets(ctx, tx, member)
		if err != nil {
			return err
		}
		for _, target := range targets {
			closeRow := record.SuperviseRequest{Op: "tree_close", Tree: member.Tree, Role: target.role, Claim: target.token,
				Generation: member.Generation, Linger: root.Generation}
			if err := e.enqueue(ctx, tx, member.Key, closeRow); err != nil {
				return err
			}
		}
		if err := e.enqueue(ctx, tx, member.Key, record.WorkspaceRemove{Linger: root.Generation, Tree: member.Tree}); err != nil {
			return err
		}
	}
	return nil
}

// warnKeptDecisionsOfAClosedTree names every decision a person made while nobody in this tree
// could hear it that the tree's close leaves behind: every row whose issue stands in this tree
// now, in whatever state — kept for a start or a catch-up to name, claimed by one, or held by the
// unconfirmed task queued on an architect's claim (Store.ParkedDecisions, whose reading is by the
// issue each row was decided on). The tree closes for good here, so no start task and no catch-up
// of it names them to an architect again, and each is one Warn line of its own, written once the
// close has committed (warnOnCommit), so a row run again after a failed commit writes nothing
// twice. The controller was told each when it was kept — that is what a person's decision on a
// tree nobody in it hears reaches (record.RelayParkedDecision's notice) — so the line says where
// the decision stands rather than that it is lost.
//
// A decision this same close hands to a child is no such decision: one made on a member the close
// hands to Legion (handed) goes with that member into the tree of its own, where it stands under
// its own issue with nothing to move, and that member's architect is told it at its start. Those
// are logged as handed over rather than warned about, so the Warn lines name what this close
// really leaves standing. A member the close leaves behind — one already out of the workflow,
// below a handed child or not — keeps what was decided on it in this closing tree, and that is a
// Warn line.
func (e *Engine) warnKeptDecisionsOfAClosedTree(ctx context.Context, tx pgx.Tx, root record.Issue, handed []record.Issue) error {
	goesWithAChild := make(map[string]bool, len(handed))
	for _, child := range handed {
		goesWithAChild[child.Key] = true
	}
	kept, err := e.store.ParkedDecisions(ctx, tx, root.Key)
	if err != nil {
		return err
	}
	for _, decision := range kept {
		e.keptDecisionOfAClosedTree(ctx, root.Key, decision.Ref, decision.Issue, keptDecisionStands(decision), goesWithAChild)
	}
	return nil
}

// keptDecisionStands names, for the close's line, where a decision the closing tree still owes
// stands now: held by the unconfirmed task queued on an architect's claim, claimed by a start or
// a catch-up that has not settled it, or kept for the next one to name.
func keptDecisionStands(decision record.ParkedDecision) string {
	switch {
	case decision.HeldBy.Claim != "":
		return "held by its architect's unconfirmed task"
	case decision.ClaimedBy != 0:
		return "claimed by a start or a catch-up"
	default:
		return "kept for its issue's tree"
	}
}

// keptDecisionOfAClosedTree writes the one line this decision gets: the Warn for a decision the
// close leaves standing, and an Info for one that goes with a child the same close hands over,
// which names the child's own architect's start as what tells it.
func (e *Engine) keptDecisionOfAClosedTree(ctx context.Context, root, ref, issue, where string, goesWithAChild map[string]bool) {
	if goesWithAChild[issue] {
		e.logOnCommit(ctx, "workflow: the tree closed owing a person's decision; it goes to the architect of the child this close handed to Legion",
			"ref", ref, "root", root, "issue", issue, "where", where)
		return
	}
	e.warnOnCommit(ctx, "workflow: the tree closed while it still owed a person's decision to an architect; the controller already has its parked-decision notice",
		"ref", ref, "root", root, "issue", issue, "where", where)
}
