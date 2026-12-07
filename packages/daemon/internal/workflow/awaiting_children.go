package workflow

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// A parent starts no phase while a Dispatch child of it is open (dispatch://INFRA-3320 R9). In
// place of a start of planning, implementing, testing, reviewing or accepting, the daemon moves
// the parent to awaiting_children, where it holds no admission slot and no role of it works, and
// keeps the start it held for the moment no open child is left (record.Issue.ChildrenWait). This
// file holds the one move every door takes — the transition's guard (Engine.transition), the
// release of a hold (retryPhase), the restart of a stopped task (startAtFirstStep), the first step
// of a task that comes due while the run is under way (startReady, holdFirstStep) and the admission
// pass (StopForChildren) — what the move says, and the return the admission pass makes once no
// open child is left (ReturnFromChildren).

// AwaitingChildrenNoticeKind is the kind of the notice a parent's architect is told when the
// parent enters awaiting_children (awaitingChildrenNotice). It replaces the phase-finished notice
// of the start the move held, since that notice tells the architect that a phase started
// (dispatch://INFRA-3320 R10).
const AwaitingChildrenNoticeKind = record.NoticeKind("awaiting-children")

// waitingOnChildren is the refusal code of request_backward_move, sign_off and stop_task on a
// parent in awaiting_children (waitingRefusal), and of a stop of its task the daemon makes itself
// there (stopRefusal): each acts on a phase or on the task standing in one, and the parent stands
// in none (dispatch://INFRA-3320 R11).
const waitingOnChildren = "WAITING_ON_CHILDREN"

// parentWaitsLine and parentReturnsLine are the lines the engine writes once its fact commits at
// each move of a parent into awaiting_children (awaitChildren) and, for each task whose held start
// it sends back, at each return out of it (ReturnFromChildren).
const (
	parentWaitsLine   = "workflow: a parent waits on its open children"
	parentReturnsLine = "workflow: a parent's open children are finished, so it goes back to the step its return takes"
)

// childrenHold is one move of a parent into awaiting_children (Engine.awaitChildren): the start
// the move holds and what the move tells. Each caller fills it from what it has already read —
// the transition from the row it chose and the task it built, the release of a hold from the
// phase it restores, and the admission pass from the phase the parent stands in (StopForChildren)
// — so the one move writes the same record, the same notice and the same message whichever door
// it came through.
type childrenHold struct {
	// Start is the phase whose start the move holds, one of planning through accepting
	// (record.OpenChildHolds).
	Start phase.Phase
	// Task is the task that start gives its worker, which the return carries
	// (record.ChildrenWait.Task): the task a transition built, a retry's, or the task the role's
	// phases row keeps as the one its worker was given for the entry the phase stands on, a start
	// of which is written and not delivered or in whose middle its worker stands (entryWork). Each
	// is kept as it was composed, with none of the daemon's decorations of a send, the base-merge
	// sentence and the reviewer's round sentences (task, record.PhaseRow.Given). The return starts
	// it where the start goes back as it was held, and builds a task of its own where a held
	// testing, reviewing or accepting comes back as the first step of the walk after the
	// implementer's (ReturnFromChildren); the start decorates either once (start).
	Task string
	// Cause is what the start was for: the reason the notice the move replaces carried — a worker's
	// own move back with its words — or else the completion, review, retry or stop that raised it
	// (heldCause). The move adds the open children to it for the held start's reason
	// (childrenWaitReason).
	Cause string
	// Open is each open Dispatch child of the parent, with the status that holds it and the issue
	// above it a blocked_by link of its own names (record.OpenChild, Engine.childrenOpen). A move
	// names at least one.
	Open []record.OpenChild
	// Summary and Verdict are the worker's summary and the tester's verdict the replaced
	// phase-finished notice carried, and empty where it carried none.
	Summary, Verdict string
	// Ended is the role whose phase the move ends and that is told so on its own topic
	// (record.PhaseEnded): the worker the admission pass stops in the middle of its phase, and ""
	// for a move the transition's guard holds.
	Ended claim.Role
	// Back is the phase the return starts for Start where the pull request has not merged
	// (record.ReturnStep on the walk of the issue's run), which the notice names; the move fills
	// it (awaitChildren), and "" reads as Start.
	Back phase.Phase
	// Readmission is the person's re-admission the held start would have named, which the wait
	// keeps (record.ChildrenWait.Readmission, record.HeldStart.Readmission) and the return's start
	// names (ReturnFromChildren, start), nil for none: a held root's
	// release names its todo (retryPhase, startAtFirstStep, and a move of a review round the release
	// settled, holdForChildren, each reading withReadmission), a re-admitted tree's member brought
	// back names the tree's (holdPromotedStart), a task's first step names what its start would
	// have (holdFirstStep), and the admission pass's stop names the one its queued start named
	// (StopForChildren, queuedReadmission).
	Readmission *record.Readmission
}

// awaitChildren moves the issue of s into awaiting_children in place of the start hold names, and
// is the one move into that phase: the transition's guard, the release of a hold, the restart of a
// stopped task at its first step (startAtFirstStep), the first step of a task that comes due
// (holdFirstStep) and the admission pass all write it here. s's walk is where the caller holds its
// task, after any move of it (moveTask): each door has read it already, so the move reads it no
// second time. In one transaction it
//
//   - writes in_progress where the record shows another status (Engine.status): the parent's
//     work is under way in its children (dispatch://INFRA-3320 R11). Where that write would
//     replace a status that accepts the parent (record.AcceptedStatus, retro), it first ends every
//     step of another root that waits on the parent's approval request (endsAcceptedBases);
//   - writes the phase with the held start — its phase, its task, its reason naming the open
//     children, the moment the wait began and the keys of those children, which the return reads
//     for the ones that merged (record.ChildrenWait) — and the moment of the move, which outlives
//     the phase (record.Issue.ChildrenWaitedAt, leftItsPhase), through the one write of an issue
//     on s (putScope), which writes an issue with plan rows in awaiting_children over its task
//     standing at the place of the held start: the transition's guard (holdForChildren), the
//     restart of a stopped task (startAtFirstStep) and the first step of a task that comes due
//     (holdFirstStep) move the task there, and the release of a hold and the admission pass hold
//     the start of the phase the task already stands at. Where the plan holds several tasks
//     (waitsByTask), it first writes the held start on s's task, and the issue's wait is written
//     from the tasks' held starts, the first task's in task id order, the moment the first of them
//     was held and every child any of them named (heldWait), so each task keeps its own start for
//     the return to send (ReturnFromChildren);
//   - marks the issue moved, since this is a phase write (the rule in dispatchIssue);
//   - cancels every open backstop of the parent's pod, since no role of it has a phase for one to
//     wake it into (R11), where the engine holds the pod tables (Config.Pods);
//   - drops the merge forward the record holds on the pull request of each task of the issue
//     (clearMergeForward), as a move into implementing drops its task's, so every queued message of
//     them finishes undelivered (MergeForwardAt) and wakes no role of the waiting parent (R11);
//   - tells the parent's architect once (awaitingChildrenNotice), in place of the phase-finished
//     notice the start would have sent (R10);
//   - tells the role whose phase the move ends, where there is one, that its phase ended
//     and no task of it follows (record.PhaseEnded into awaiting_children);
//   - and, where the merge forward it drops on the pull request of s's task, the task whose start
//     the wait holds and whose worker the move ends, is the open ask of the head
//     (record.OpenMergeForward: not landed, on a pull request that is open) and the implementer was
//     not told it is no longer its work (record.MergeForward.Withdrawn), tells the role it was asked of
//     (record.MergeForward.Asked, the implementer for an ask that names none) of it, named with
//     its head and its base, and of what to do with a merge of it begun or not (R10): in the
//     phase-ended message where the phase the move ends is that role's, and otherwise in one role
//     message on that role's topic (record.DroppedMergeForward.RoleMessageBody), addressed as
//     mergeForward addresses its ask
//     (addressRoles). The phase-ended message of any other worker carries it too, and tells that
//     worker to write and push nothing more, since the role asked may be merging in the
//     workspace they share (record.PhaseEnded.Message). A merge forward that landed, one on a
//     pull request that closed, and one withdrawn are dropped with no word of it: a role told to
//     merge nothing for the head, or a pull request that takes no push, leaves no merge to finish.
//
// A released role gets nothing of that role message, which the outbox ends with no publish and no
// wake as it ends every role message to a released role (the daemon's outbox.roleMessage).
//
// A task whose own start the wait holds already is left as it stands and nothing is sent again: for
// a plan of one task and a run with no plan rows, an issue already in awaiting_children, whose copy
// stands there. No door passes one — each moves an issue standing in planning through accepting,
// except startAtFirstStep, whose issue stands in the phase its stopped task's hold is from (its
// from), the retro or the merge among them, and holdFirstStep, whose copy of a task waiting for its
// first step stands at admitted, and the admission pass's next look at a parent that
// waits adds any child newly open under it to the wait's children (KeepWaitChildren) and moves
// nothing — so that test is a defensive one. A parent of several tasks that already waits holding
// another task's start is no such issue: the copy of s's task stands at its own place while its
// issue waits (scopeStanding), its next start is held as any is, and the move writes that task's
// start, writes the issue's wait again from the tasks, which keeps the status, the moment the wait
// began and ChildrenWaitedAt as they stand, and sends what the move of that task sends, its notice
// among it. It writes no count: a move back counted before the call counts what it counts today
// (recordPass, recordRound), and the move itself counts nothing more (R10).
//
// s is the scope of the task whose start the wait holds, its copy standing where the move found it
// and its walk where the task stands for the wait (the place of the held start); the issue is
// written where its tasks put it, in awaiting_children over that start (putScope).
//
// The admission pass (internal/admit) reaches it through StopForChildren, which moves a parent in
// accepting, one whose start is written and not delivered, and one whose worker is in the middle
// of a phase through this same function.
func (e *Engine) awaitChildren(ctx context.Context, tx pgx.Tx, s TaskScope, hold childrenHold) error {
	issue, w := s.issue, s.walk
	if issue.Phase == phase.AwaitingChildren && (!waitsByTask(s) || w.HeldStart.Start != "") {
		return nil
	}
	if !record.OpenChildHolds(hold.Start) || hold.Task == "" || hold.Cause == "" || len(hold.Open) == 0 {
		return fmt.Errorf("a move of %s into awaiting_children holds a start of planning through accepting with its task and its cause, for an open child; this one holds %q with a task of %d bytes, cause %q and %d open children",
			issue.Key, hold.Start, len(hold.Task), hold.Cause, len(hold.Open))
	}
	hold.Back = record.ReturnStep(w.steps(), hold.Start)
	from, now := issue.Phase, e.now()
	reason := childrenWaitReason(issue.Key, hold)
	status := PhaseStatus(phase.AwaitingChildren)
	if err := e.endsAcceptedBases(ctx, tx, issue, status); err != nil {
		return err
	}
	if err := e.status(ctx, tx, issue, status, ""); err != nil {
		return err
	}
	wait, stored, err := e.heldWait(ctx, tx, &s, record.HeldStart{Start: hold.Start, Task: hold.Task, Reason: reason, Readmission: hold.Readmission}, hold.Open, now)
	if err != nil {
		return err
	}
	if !waitsByTask(s) || s.issue.ChildrenWait == nil {
		s.issue.ChildrenWaitedAt = &now
	}
	s.issue.Phase, s.issue.Hold, s.issue.Status, s.issue.ChildrenWait = phase.AwaitingChildren, nil, status, &wait
	// Where heldWait read the plan after it wrote the task's start, no write of a task comes
	// between, so the issue is written where its tasks put it on that plan (tasksStandingOn).
	if stored == nil {
		_, err = e.putScope(ctx, tx, &s)
	} else {
		at, held := tasksStandingOn(s, stored)
		_, err = e.putStanding(ctx, tx, &s, at, held, stored)
	}
	if err != nil {
		return err
	}
	issue = s.issue
	if err := e.store.MarkIssueMoved(ctx, tx, issue.Key, now); err != nil {
		return err
	}
	if e.cfg.Pods != nil {
		if err := e.cfg.Pods.CancelPodBackstops(ctx, tx, issue.Key); err != nil {
			return err
		}
	}
	// Nothing asks again during the wait (no merge forward stands in awaiting_children, which is on
	// no task's line, classify.MergeForwardStands), and the return asks for none: a conflict still there fails the
	// tester's merge with the base, and the implementer merges forward once GitHub reads the pull
	// request CONFLICTING (R10). The merge forward the clear drops on the pull request of s's task
	// (pullRequestTask) is named to the role it was asked of where it was the open ask of the head
	// (record.OpenMergeForward) and not withdrawn, as withdrawnBy reads it: the implementer for an
	// ask made before merging, and the merger for one made in merging that a move back out of
	// merging left in the record. The phase the issue stands in does not decide it, as it decides
	// record.MergeForwardOwedAt, since a merger moved back may still be at work on it. The asks the
	// clear drops on the pull requests of the other tasks are named to nobody: their queued rows end
	// undelivered, as every row of a waiting parent's does.
	cleared, err := e.clearMergeForward(ctx, tx, issue.Key)
	if err != nil {
		return err
	}
	var dropped *record.DroppedMergeForward
	if before := pullRequestOfTaskIn(cleared, s.pullRequestTask()); before != nil {
		if asked, open := record.OpenMergeForward(*before); open && !asked.Withdrawn {
			dropped = &record.DroppedMergeForward{Head: asked.Head, Base: asked.Base, Role: asked.Asked()}
		}
	}
	e.logOnCommit(ctx, parentWaitsLine, "issue", issue.Key, "tree", issue.Tree,
		"from", from, "holds", hold.Start, "children", openChildNames(hold.Open))
	if err := e.notice(ctx, tx, issue.Key, awaitingChildrenNotice(issue.Key, from, hold)); err != nil {
		return err
	}
	if dropped != nil && hold.Ended != dropped.Role {
		addressed, err := e.addressRoles(ctx, tx, issue.Project, []roleRecipient{{issue: issue.Key, role: dropped.Role, row: issue.Key}}, nil, nil)
		if err != nil {
			return err
		}
		for _, to := range addressed {
			if err := e.enqueue(ctx, tx, to.issue, record.RoleMessage{Role: string(to.token), Body: dropped.RoleMessageBody(issue.Key)}); err != nil {
				return err
			}
		}
	}
	if hold.Ended == "" {
		return nil
	}
	return e.enqueue(ctx, tx, issue.Key, record.PhaseEnded{Role: hold.Ended, From: from, To: phase.AwaitingChildren, Reason: reason,
		MergeForward: dropped})
}

// heldWait is the wait on children the move of s's task into awaiting_children writes on its issue
// (record.Issue.ChildrenWait), held being the start the move holds, with its task and its reason,
// open the open children that hold it and now the moment of the move, with the plan it read, nil
// where it read none. Where s's run keeps the start on the issue alone (waitsByTask: a plan of one
// task, a run with no plan rows), it is held with the moment of the move and the key of each of
// open, and no plan is read. Where the run keeps a start on each task, it first writes held on s's
// task (record.Store.SetHeldStart, Walk.HeldStart), in the transaction of the move, and the wait
// is written from the tasks' starts as the store holds them then, read once, so no read sees the
// two disagree: the start, the task and the reason of the first task, in task id order, that holds
// one; the moment the wait began, which the move of a later task leaves as it is; and the children
// the issue's wait is on, with each of open it does not hold yet added (addOpenChildren).
func (e *Engine) heldWait(ctx context.Context, tx pgx.Tx, s *TaskScope, held record.HeldStart, open []record.OpenChild, now time.Time) (record.ChildrenWait, *record.StoredPlan, error) {
	wait := record.ChildrenWait{Start: held.Start, Task: held.Task, Reason: held.Reason, Since: now, Readmission: held.Readmission}
	if !waitsByTask(*s) {
		wait.Children = make([]string, len(open))
		for i, child := range open {
			wait.Children[i] = child.Key
		}
		return wait, nil, nil
	}
	issue := s.issue
	if err := e.store.SetHeldStart(ctx, tx, issue.Key, issue.Generation, s.walk.Task, held); err != nil {
		return record.ChildrenWait{}, nil, err
	}
	s.walk.HeldStart = held
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return record.ChildrenWait{}, nil, err
	}
	var tasks []record.PlanTask
	if stored != nil {
		tasks = stored.Tasks
	}
	first := slices.IndexFunc(tasks, func(task record.PlanTask) bool { return task.HeldStart.Start != "" })
	if first < 0 {
		return record.ChildrenWait{}, nil, fmt.Errorf("move %s into awaiting_children at generation %d: its plan holds no held start after task %s's was written",
			issue.Key, issue.Generation, s.walk.Task)
	}
	wait = tasks[first].HeldStart.Wait(wait)
	if issue.ChildrenWait != nil {
		wait.Since, wait.Children = issue.ChildrenWait.Since, slices.Clone(issue.ChildrenWait.Children)
	}
	wait.Children = addOpenChildren(wait.Children, open)
	return wait, stored, nil
}

// addOpenChildren is children with the key of each of open it does not hold yet appended, in
// open's order: the children a wait is on once each open child under its parent holds it
// (heldWait, KeepWaitChildren). It appends to children, so each caller hands it a slice of its own.
func addOpenChildren(children []string, open []record.OpenChild) []string {
	for _, child := range open {
		if !slices.Contains(children, child.Key) {
			children = append(children, child.Key)
		}
	}
	return children
}

// endsAcceptedBases ends, before awaitChildren's status write to status, every step of another
// root that waits, closed, on a request of issue (endPendingOn), where that write is the daemon's
// own overwrite of a status that accepts issue: Engine.status queues it only for a status the
// record does not show, and its write lands only while Dispatch still shows the record's status
// (record.StatusWrite.ObservedStatus), here retro (record.AcceptedStatus). The authority is what the
// store shows now under the fact lock (record.BasisAcceptance), never that status alone, and the
// end names it as the pending-basis seed's read would (ancestorLeft): a seed the same event queued
// (readBasisOnCue) can run after this write lands and read issue in_progress, the same status
// it read before the acceptance, so without this the wait would outlive the
// acceptance (dispatch://INFRA-3320 R1). The move still enters awaiting_children and writes
// in_progress (R11); a write from any other status ends nothing here, and its waits are left to
// the seed's read.
func (e *Engine) endsAcceptedBases(ctx context.Context, tx pgx.Tx, issue record.Issue, status string) error {
	if status == issue.Status || !record.AcceptedStatus(issue.Status) {
		return nil
	}
	why, _, err := record.BasisAcceptance(ctx, e.store, tx, issue.Key)
	if err != nil || why == "" {
		return err
	}
	return e.endPendingOn(ctx, tx, issue.Key, ancestorLeft(issue.Key, why, "", true))
}

// childrenHolding is the open Dispatch children of issue that hold its start of to (R9's guard),
// none where the rule does not reach that start. It reaches a start of planning through accepting
// of an issue standing in one of those phases (record.OpenChildHolds) whose pull request has not
// merged as its own merge, so it leaves out the first phase (from admitted), a role's move back
// from retro or merging, and the sign-off into retro. The open children are read whatever the
// tree's design gate stands at (childrenOpen).
func (e *Engine) childrenHolding(ctx context.Context, tx pgx.Tx, issue record.Issue, to phase.Phase, pr *record.PullRequest) ([]record.OpenChild, error) {
	if !record.OpenChildHolds(issue.Phase) {
		return nil, nil
	}
	return e.childrenHoldingStart(ctx, tx, issue, to, pr)
}

// childrenHoldingStart is R9's guard on a start of to whatever issue stands in: the open Dispatch
// children of issue that hold it, none where to is no phase of planning through accepting or the
// pull request has merged. A merge into another issue's branch
// (record.PullRequest.MergedIntoIssueBase) is no merge of the issue, so its children hold the start
// as an unmerged issue's do. The guard of a move between phases reads it after the phase the issue
// leaves (childrenHolding); the restart of a stopped task at its first step reads it alone
// (startAtFirstStep), since that start is raised from held whatever place the stop stood at.
func (e *Engine) childrenHoldingStart(ctx context.Context, tx pgx.Tx, issue record.Issue, to phase.Phase, pr *record.PullRequest) ([]record.OpenChild, error) {
	if !record.OpenChildHolds(to) || record.IssueMerged(pr) {
		return nil, nil
	}
	return e.childrenOpen(ctx, tx, issue, nil)
}

// childrenHoldingSamePhaseStart is R9's guard on a start of the step s's copy stands in, which a
// retry of a held phase (retryPhase) and the promotion of a re-admitted tree's mid-phase worker
// (holdPromotedStart) each make: the open Dispatch children of the issue that hold it
// (childrenHoldingStart, which holds no start once the pull request has merged, other than into
// another issue's branch), none where the role of that step stands on an entry R9 exempts
// (samePhaseExempt). The pull request is that of s's task (scopePullRequest), read whole, which it
// answers too: the retry composes its task from it, reads its review round on it and hands it to
// the move a settled round makes (settleRound, transition), whether or not children hold the start.
func (e *Engine) childrenHoldingSamePhaseStart(ctx context.Context, tx pgx.Tx, s TaskScope) ([]record.OpenChild, *record.PullRequest, error) {
	issue := s.issue
	pr, err := e.scopePullRequest(ctx, tx, s)
	if err != nil {
		return nil, nil, err
	}
	open, err := e.childrenHoldingStart(ctx, tx, issue, issue.Phase, pr)
	if err != nil || len(open) == 0 {
		return nil, pr, err
	}
	if _, exempt, err := e.samePhaseExempt(ctx, tx, s); err != nil || exempt {
		return nil, pr, err
	}
	return open, pr, nil
}

// samePhaseExempt says whether R9 leaves alone a start of the step s's copy stands in that open
// children would hold, because the role of that step stands on an entry a move out of retro or
// merging raised (acceptedEntry), and answers that role's phases row, read on s's walk
// (phaseRowOn). The role is that of the step of s's own task (Walk.endingRole: the step at the
// task's place on a task with plan rows, the phase's role on an issue with none), not the role of
// the first step that runs at the phase the copy stands in, which at step, where every role of the
// deployment runs, can be another task's.
func (e *Engine) samePhaseExempt(ctx context.Context, tx pgx.Tx, s TaskScope) (record.PhaseRow, bool, error) {
	entry, err := e.phaseRowOn(ctx, tx, s.issue, s.walk, s.walk.endingRole(s.issue.Phase))
	if err != nil {
		return record.PhaseRow{}, false, err
	}
	return entry, acceptedEntry(entry), nil
}

// holdForChildren moves the issue of s to awaiting_children in place of the start of to that
// trigger's row of s's walk chose for it (awaitChildren). The move first names the end of the step
// the copy stood in as the move would have (nameMoveEnd): the parent's wait is what follows the
// step, not how it ended. The task then moves to place, the place of the move's row (moveTask), as
// a move into to moves it, and stands there through the wait, which the issue's write holds it to
// (putScope). The hold keeps the task the start would have given its worker, built as transition
// builds one (task) on a copy of the issue standing in to, at the standing of the work there
// (standingPart), as it was composed, with none of the decorations the start would have added,
// which the return's start adds once to the task it gives, after the words that name the return
// and the children that merged (ReturnFromChildren, start). So the testing task the return builds
// for a held testing that the implementer's completion raised opens with the held task, since both
// are built over the implementer's handoff. The release of a hold (retryPhase) holds the task the
// same way, built on the issue it has put back in the held phase. The notice it sends carries what
// the one it replaces (noticeFor) would have carried, with ended, the role whose step the move
// ends. It tells no role that its phase ended: each move it holds is the completion or the move
// back of the role it leaves, or the daemon's own move on a review it read, which leaves the
// reviewer that has just made that review.
func (e *Engine) holdForChildren(ctx context.Context, tx pgx.Tx, s TaskScope, trigger TriggerKind, to phase.Phase,
	place record.TaskPlace, handoff record.PhaseRow, pr *record.PullRequest, reason string, open []record.OpenChild, ended claim.Role,
) error {
	issue := s.issue
	if err := e.nameMoveEnd(ctx, s.walk, issue, trigger, placeNamed(place, to), handoff); err != nil {
		return err
	}
	replaced := noticeFor(trigger, issue, issue.Phase, to, handoff, reason, ended)
	moved := s
	if err := e.moveTask(ctx, tx, &moved, to, place, record.TaskRunning); err != nil {
		return err
	}
	at, err := e.standingPart(ctx, tx, moved, nil)
	if err != nil {
		return err
	}
	// The wait is written on the copy as the move found it, its task where the move put it.
	waiting := s
	waiting.walk = moved.walk
	return e.awaitChildren(ctx, tx, waiting, childrenHold{Start: to, Task: task(moved.issue, at, handoff, pr, reason),
		Cause: heldCause(trigger, issue.Phase, replaced, reason), Open: open,
		Summary: replaced.Summary, Verdict: replaced.Verdict, Readmission: readmissionIn(ctx, issue.Key)})
}

// heldCause is what a start the transition's guard held was for (childrenHold.Cause): the reason
// the notice the move replaces carried — a worker's own move back, with the phase it asked for, the
// role and its words (noticeFor) — and otherwise the completion or the review that raised the
// start, with the review's own words where it asked for changes.
func heldCause(trigger TriggerKind, from phase.Phase, replaced record.Notice, reason string) string {
	switch {
	case replaced.Reason != "":
		return replaced.Reason
	case trigger == TriggerReviewApproved:
		return "a review approved the head"
	case trigger == TriggerReviewRejected && reason != "":
		return "a review asked for changes: " + reason
	case trigger == TriggerReviewRejected:
		return "a review asked for changes"
	}
	return fmt.Sprintf("the %s completed %s", RoleFor(from), from)
}

// childrenWaitReason is the reason the held start keeps (record.ChildrenWait.Reason) and the
// phase-ended message carries: what the start was for, and the open children that held it.
func childrenWaitReason(parent string, hold childrenHold) string {
	return fmt.Sprintf("%s, while these Dispatch children of %s were open: %s", hold.Cause, parent, openChildNames(hold.Open))
}

// openChildNames names each open child with the status Dispatch shows it in, as the sign-off's
// refusal and the children-first notice name them: "LEGION-209 (todo), LEGION-210 (backlog)".
func openChildNames(open []record.OpenChild) string {
	named := make([]string, len(open))
	for i, child := range open {
		named[i] = fmt.Sprintf("%s (%s)", child.Key, child.Status)
	}
	return strings.Join(named, ", ")
}

// awaitingChildrenNotice is what the parent's architect is told when the parent moves out of from
// into awaiting_children (awaitChildren): the parent, the start it holds and what that start was
// for, each open child with its Dispatch status, each child whose own blocked_by link names an
// issue above it on its parent chain (ChildCycleReason), since that wait never ends by itself,
// what ends the wait, and the step the return goes to where that is not the held start
// (childrenHold.Back). It carries the summary and the verdict the phase-finished notice it
// replaces carried, and the phase the parent left. The architect's levers are the children: the
// notice names no move of a child under another started issue, which would make that issue wait
// too (dispatch://INFRA-3320 R11).
func awaitingChildrenNotice(parent string, from phase.Phase, hold childrenHold) record.Notice {
	reason := fmt.Sprintf("%s is in awaiting_children, holding the start of %s: %s. No phase of %s starts while Dispatch shows an open child under it: %s.",
		parent, hold.Start, hold.Cause, parent, openChildNames(hold.Open)) + childCycleSentences(hold.Open)
	back := ""
	if hold.Back != "" && hold.Back != hold.Start {
		back = fmt.Sprintf(", as %s unless its pull request merged meanwhile (a merge into another issue's branch is no merge of it)", hold.Back)
	}
	reason += fmt.Sprintf(" The wait ends when no child under %[1]s is open: each one released and run until it leaves the workflow, closed, moved to icebox, or moved out from under %[1]s to an issue outside its tree or to no parent."+
		" Then %[1]s goes back to the start it held by itself%[4]s, on a task that names each child that merged during the wait; the return asks for no forward merge, and each testing round of %[1]s runs on its head merged with the tip of the pull request's base branch."+
		" It holds no admission slot while it waits, and request_backward_move, sign_off and stop_task on it are refused (%[2]s)."+
		" %[3]s",
		parent, waitingOnChildren, childrenLeave, back)
	return record.Notice{Kind: AwaitingChildrenNoticeKind, Role: claim.RoleArchitect, Phase: from, Summary: hold.Summary, Verdict: hold.Verdict, Reason: reason}
}

// StopForChildren is the admission pass's move of a started parent that an open Dispatch child
// now holds (dispatch://INFRA-3320 R9), through the one move into awaiting_children
// (awaitChildren), and answers whether it moved the parent. open is the parent's open children as
// the pass judged them (record.LineFacts.StartedParentWaits), and owed the starts the parent owes
// its workers that no lane holds (its own rows of record.LineFacts.OwedRows). The pass meets three
// cases no transition raises:
//
//   - a parent in accepting, where no worker runs: it holds accepting, with the task that start
//     is given (task, over the handoff of the step before accepting, acceptedRoleOn, as the
//     sign-off reads it);
//   - a parent whose start is written and not yet delivered — a start of the phase it stands in,
//     owed its worker at its own generation: it holds that start with the task the role's phases
//     row keeps as the one its worker was given for the entry the phase stands on (entryWork),
//     which each start of that entry the daemon writes is composed from — the transition's raise
//     of the entry and a retry of it each write it there first, the send of the entry to a claim
//     behind it sends the text that raise stored, and a resume task sent at no entry names none of
//     the entry's work — and no role is told, since none has been given that phase;
//   - a parent whose worker is in the middle of its phase: it holds that phase with the task that
//     same row keeps (entryWork) — after the architect's retry or the operator's restart, the
//     retry's own, and otherwise the work the entry was raised with — whether or not the turn
//     that took that task has ended, and that worker is told on its own topic that its phase
//     ended (childrenHold.Ended, record.PhaseEnded), which wakes a pod the idle rule released.
//
// Each of those tasks is held as it was composed, before the daemon decorated its send with the
// base-merge sentence of a testing task of a parent and the reviewer's round sentences: the row
// keeps the task that way (record.PhaseRow.Given), a fact of the record rather than a reading of
// the task's text, and the return's start decorates the task it gives once (start). A row that
// keeps no such task for its entry in the issue's generation, as on an entry a release before this
// one raised, has entryWork say what is held for it.
//
// Every start the parent owes is finished in the same transaction (Store.FinishOutbox), so none
// delivers later: the wait keeps its start on the record (record.ChildrenWait), and the return
// writes a start of its own from the moment the wait ended (ReturnFromChildren). The phase stops
// at this pass, and the slot it held is the pass's own release to free, since awaiting_children
// keeps none (record.PhaseKeepsSlot). Where a start of the stopped role's phase is still queued,
// the person's re-admission it names (queuedReadmission) is the held start's, which the return's
// start names in its place, so a held root's release whose child opened before the outbox ran its
// start launches its worker at the return without waiting out the hour.
//
// A parent standing anywhere else is left as it stands, by the phase check that opens this
// function (record.OpenChildHolds): held, whose release is a start the guard in retryPhase reads,
// retro, merging, admitted, and awaiting_children itself, so that a second pass sends nothing
// again. So is a parent whose pull request has merged, whose worker R9 leaves unmessaged, but for
// a merge into another issue's branch (record.PullRequest.MergedIntoIssueBase), no merge of the
// parent, which stops it as an unmerged parent is stopped.
//
// So is a parent whose phase's role stands on an entry a move out of retro or merging raised
// (record.PhaseRow.EntryFrom, acceptedEntry): a role's move back after the daemon accepted the
// issue, the implementer's out of retro or the merger's out of merging. R9 holds only the starts
// each from a phase before retro, and the transition's guard leaves that move's start alone
// (childrenHolding), so the pass leaves it too, whether that start is still written and not
// delivered or its worker is in the middle of the phase it gave. The exemption is that entry's
// alone: the parent's next start, out of that phase, is a start from a phase before retro, and the
// transition's guard holds it while a child is open.
//
// The worker the move stops has the task its claim holds for the stopped phase retired, in this
// transaction (a `retire_task` row, record.SuperviseRequest, which the outbox runs through
// supervise.Machine.RetireStoppedTask), bounded by the run and by the entry the phase stood on,
// so the return's own start, on an entry of its own, is never taken. While the parent waits,
// every send of a pending delivery drops such a task already (supervise's PhaseHolds), but the
// return puts the issue back in that same phase at the same run, where a task held back all the
// wait would pass that question again and reach the worker before the return's start has its
// slot.
func (e *Engine) StopForChildren(ctx context.Context, tx pgx.Tx, issue record.Issue, open []record.OpenChild, owed []record.OwedStart) (bool, error) {
	if !record.OpenChildHolds(issue.Phase) || len(open) == 0 {
		return false, nil
	}
	// The task whose step the stop holds is the one that stands where the issue stands
	// (standingScope), and the pull request, the entry R9's exemption reads and the role whose step
	// the stop ends are that task's: its pull request's row alone among each task's
	// (pullRequestOfTaskIn), the issue's own for a plan of one task and a run with no plan rows, the
	// entry of its step's role (samePhaseExempt), and that role (Walk.endingRole), which the
	// undelivered start, the retirement, the stopped worker's claim and the phase-ended message
	// each name. The first step that runs at the issue's phase (record.Issue.WorkerAt, over
	// record.Issue.RunningAt) can be another task's, held, which the scope passes over.
	s, err := e.standingScope(ctx, tx, issue)
	if err != nil {
		return false, err
	}
	prs, err := e.store.TaskPullRequestRows(ctx, tx, issue.Key)
	if err != nil {
		return false, err
	}
	pr := pullRequestOfTaskIn(prs, s.pullRequestTask())
	if record.IssueMerged(pr) {
		return false, nil
	}
	entry, exempt, err := e.samePhaseExempt(ctx, tx, s)
	if err != nil || exempt {
		return false, err
	}
	role := s.walk.endingRole(issue.Phase)
	w := s.walk
	at, err := e.standingPart(ctx, tx, s, nil)
	if err != nil {
		return false, err
	}
	hold := childrenHold{Start: issue.Phase, Open: open}
	if issue.Phase == phase.Accepting {
		accepted, err := acceptedRoleOn(issue, w)
		if err != nil {
			return false, err
		}
		report, err := e.phaseRowOn(ctx, tx, issue, w, accepted)
		if err != nil {
			return false, err
		}
		hold.Task, hold.Cause = task(issue, at, report, pr, ""), "the head the step before accepting passed waited in accepting for the architect's sign-off"
	} else {
		hold.Task = entryWork(issue, entry, at)
		if hold.Readmission, err = e.queuedReadmission(ctx, tx, issue, role); err != nil {
			return false, err
		}
		if undeliveredStart(issue, role, owed) {
			hold.Cause = fmt.Sprintf("its start of %s was written and had not reached the %s", issue.Phase, role)
		} else {
			hold.Cause, hold.Ended = fmt.Sprintf("the admission pass stopped the %s's %s phase", role, issue.Phase), role
			if err := e.enqueue(ctx, tx, issue.Key, record.SuperviseRequest{Op: "retire_task", Tree: issue.Tree, Role: role,
				Generation: issue.Generation, Phase: issue.Phase, Entry: entry.Entry}); err != nil {
				return false, err
			}
		}
	}
	for _, start := range owed {
		if err := e.store.FinishOutbox(ctx, tx, start.ID, start.LeaseToken); err != nil {
			return false, fmt.Errorf("finish the start of %s's %s before its wait on its children: %w", issue.Key, start.Role, err)
		}
	}
	return true, e.awaitChildren(ctx, tx, s, hold)
}

// StopPromotedWorker moves issue to awaiting_children through the admission pass's stop
// (StopForChildren), owed being its owed starts, where open Dispatch children hold the phase it
// stands in, and otherwise changes nothing. It answers whether it moved the issue.
func (e *Engine) StopPromotedWorker(ctx context.Context, tx pgx.Tx, issue record.Issue, owed []record.OwedStart) (bool, error) {
	open, err := e.childrenHoldingStart(ctx, tx, issue, issue.Phase, nil)
	if err != nil {
		return false, err
	}
	return e.StopForChildren(ctx, tx, issue, open, owed)
}

// queuedReadmission is the person's re-admission that the newest queued start of issue's role for
// the phase issue stands in names (record.SuperviseRequest.Readmission), nil for none or where the
// role's key makes no claim token: the start the admission pass's stop holds for open children
// (StopForChildren), which keeps the re-admission for the return's start. A start the outbox ran
// is no longer queued, and the claim took its re-admission when it ran.
func (e *Engine) queuedReadmission(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role) (*record.Readmission, error) {
	project, err := claim.ProjectToken(e.cfg.Project)
	if err != nil {
		return nil, err
	}
	token, err := claim.NewToken(project, issue.Key, role)
	if err != nil {
		return nil, nil
	}
	run, err := e.store.RoleRun(ctx, tx, token, issue, role)
	if err != nil {
		return nil, err
	}
	var readmission *record.Readmission
	for _, queued := range run.Queued {
		if startActs(queued, 0, issue.Phase) && queued.Request.Readmission != nil {
			readmission = queued.Request.Readmission
		}
	}
	return readmission, nil
}

// holdPromotedStart is R9's guard on a phase worker's start at promotion or the first pass that
// finds its re-admitted tree running. It returns true when the issue moves to awaiting_children
// holding the resume task, without a launch, a new entry or a phase-ended message. Besides the
// merged pull request and accepted-entry exemptions (childrenHoldingSamePhaseStart), carriedSlot
// exempts the start: it is k12's exemption of "a root handed over from another tree carrying its
// slot in `implementing` (`record.QueuedRoot`)".
func (e *Engine) holdPromotedStart(ctx context.Context, tx pgx.Tx, s TaskScope, role claim.Role, task string, carriedSlot bool,
	readmission *record.Readmission) (bool, error) {
	if carriedSlot {
		return false, nil
	}
	issue := s.issue
	open, _, err := e.childrenHoldingSamePhaseStart(ctx, tx, s)
	if err != nil || len(open) == 0 {
		return false, err
	}
	e.logOnCommit(ctx, "workflow: a re-admitted tree's first run holds a member's phase for its open Dispatch children", "issue", issue.Key,
		"tree", issue.Tree, "phase", issue.Phase, "role", role, "children", openChildNames(open))
	return true, e.awaitChildren(ctx, tx, s, childrenHold{Start: issue.Phase, Task: task, Open: open,
		Cause: fmt.Sprintf("the re-admitted tree's first run brought the %s's %s phase back", role, issue.Phase), Readmission: readmission})
}

// undeliveredStart says whether owed holds a start of the phase issue stands in that it owes role,
// the worker of the step the stop holds (StopForChildren), at its own generation: a start written
// and not yet delivered, which StopForChildren finishes undelivered with every start the parent
// owes, names in the held start's cause, and tells no worker of. The held task is the one the
// role's phases row keeps (entryWork), as for a phase stopped in its middle, and never the start
// row's own.
func undeliveredStart(issue record.Issue, role claim.Role, owed []record.OwedStart) bool {
	for _, start := range owed {
		if start.Phase == issue.Phase && start.Generation == issue.Generation && start.Role == role {
			return true
		}
	}
	return false
}

// acceptedEntry says whether row's entry was raised by a move out of retro or merging, the phases
// past the daemon's acceptance of the issue (record.PhaseRow.EntryFrom): a role's move back out of
// one of them, whose start R9 does not hold. samePhaseExempt reads it, for StopForChildren,
// retryPhase and holdPromotedStart.
func acceptedEntry(row record.PhaseRow) bool {
	return record.AcceptedPhase(row.EntryFrom)
}

// ReturnFromChildren takes issue back from awaiting_children (dispatch://INFRA-3320 R12), with
// nobody acting: issue is a parent in awaiting_children under which no open Dispatch child stands
// any longer. An issue in any other phase, or one that holds no start, is left as it stands.
//
//   - A held start of planning or implementing starts that phase, with the task the start held,
//     which carries the reason its transition wrote. A held start of testing, reviewing or
//     accepting starts the first step of the issue's walk after the implementer's, which stands
//     at or before the held start (record.ReturnStep): testing on today's line, and reviewing on
//     a walk of an implementer, a reviewer and the owner's acceptance, since no round before the
//     wait ran on a base that carries the children's merges. That step's worker, read on its
//     task's walk at the place the return moved it to (Walk.endingRole), gets a task of its own that
//     carries the Handoff line of the implementer's last handoff and names the held start and its
//     reason (returnTask).
//   - A return onto a step whose role the engine's deployment no longer defines (Walk.lostAt)
//     starts no role: the task moves to that step as the return moves it (goBack). The return
//     then writes the issue once, as for every return, where its tasks put it with that task at
//     step, and writes the status of that phase once. After that write, the task stops at step
//     as stop_task stops it, naming the step and the role (stopLostRole), on its scope read again
//     (scopeAgain). Where no other task of the issue runs, the stop holds the issue from step and
//     keeps the status the return wrote; where another task runs, the issue stands where its tasks
//     then put it, as after every stop_task. The task's owner is told once. Only a rebuilt return
//     lands on such a step: a step that runs as a phase of its own is one of Legion's own roles,
//     which every deployment defines, and a role of a deployment's own runs as step. Nothing below
//     is made for that task (childrenBack.stopped): no task is built, no handoff cleared and no
//     start sent, and a return that starts no task queues no news.
//   - Each task it starts names every child of the wait (record.ChildrenWait.Children) that
//     merged during it, with its pull request (mergedChildren). The task is composed here, and
//     its start decorates it once, as every start into a phase does (start, enter): a testing
//     task of a parent ends with the base-merge sentence (withBaseMergeRun), and a reviewer's
//     with the sentences of its round, which name the entry the return raises
//     (namingTheReviewRound); the held task carries neither (childrenHold.Task). No task asks for
//     a forward merge: the tester's merge with the base finds a conflict that is still there, and
//     the implementer merges forward once GitHub reads the pull request CONFLICTING (R10).
//   - A parent whose pull request merged during the wait goes back to the very start it held, on
//     the task it held, and keeps today's path for a merged pull request from there: the return
//     starts what a move into that phase starts (start). A merge into another issue's branch
//     (record.PullRequest.MergedIntoIssueBase) is no merge of the parent, which comes back as an
//     unmerged parent does. A held accepting goes back to accepting, where no worker starts: a
//     child's own architect whose claim failed is started again (reviveArchitect), as at every
//     phase start of a child, and the accepting step starts under the architect that owns the
//     issue, so the sign_off ends its run. Its architect learns of an issue entering accepting
//     from the notice of the move that took it there, which the wait's own notice replaced, so
//     the return tells it once, under the wait's kind (AwaitingChildrenNoticeKind), that the
//     issue waits on its sign_off. A held accepting on a walk with no step between the
//     implementer's and the owner's acceptance comes back to accepting whatever its pull request
//     did, and is told the same way.
//   - The start raises a new phase entry (enter, through start), not a resend of the entry the
//     wait stopped (restart), and marks it as a move back's out of awaiting_children
//     (record.PhaseRow.EntryMovedBack, record.PhaseRow.EntryFrom): the return asks for the
//     phase's work to be done again now that the children's work is in, so the entry fence
//     (intake.EntryFence, which the completion route judges and the workflow's handoff again)
//     refuses a completion of an entry from before the wait whatever head it names, the head the
//     record holds among them (HANDOFF_STALE_ENTRY), and leftItsPhase refuses one of a phase the
//     issue has left. The starting role's handoff is cleared, as a transition clears it
//     (clearHandoff).
//   - The held start goes with the phase (record.Issue.ChildrenWait), and the moment of the last
//     wait stays (record.Issue.ChildrenWaitedAt), which leftItsPhase reads after the return.
//   - A parent of several tasks whose tasks hold starts of their own (waitingStarts) sends the
//     start of each task that holds one, in task id order, each as above and to its own task's
//     agent (start names that task as its plan task), with the task's start and reason and the
//     moment and the children of the issue's wait, and clears it (record.Store.SetHeldStart). A
//     task that holds none is started by nothing here, whatever step it stands at: its step runs
//     on, or its next start was held. The issue is written once, where its tasks put it, with no
//     wait, and Dispatch is written the status of that phase once (tasksStanding), never the
//     status of the phase a sent task goes back to where that is another. A parent of one task
//     and a run with no plan rows send the issue's held start, on the task that stands in
//     awaiting_children over it.
//   - News of the approved design reaches the return as it reaches every move into a phase. The
//     start the return makes carries what its holder is owed when the start runs, as every
//     entry's start does (the daemon's start executor), so the held task is sent with that news
//     once and the merged children's sentence and the base-merge sentence once each: the held task
//     carries none of the three (record.PhaseRow.Given). A task of news alone that the holder has
//     not taken gives way to that start, since it raises an entry (supervise's queue). The return
//     then queues the reconcile of the tree's news where the move leaves the holder owed news
//     (queueMovedNews), as a transition does, so news whose change set no start could carry yet
//     is sent once the reconcile has recorded it. While the parent waits it is owed nothing
//     (record.UntoldAwaitingChildren).
//
// It counts nothing — no pass, no pair, no round — and does not wait for the design gate, which
// holds no phase already under way. The start goes through the one writer of a phase worker's
// start (start, StartOrOwe), and the parent holds no admission slot, since awaiting_children
// keeps none: a start of planning through reviewing therefore waits in the line for one, among the
// issues whose work came back, from the moment this return wrote it (record.Waiting, OwedStart),
// or there as a waiting issue while a blocked_by link still holds the parent
// (record.LineWaitingOnIssue), ordered by that same moment.
func (e *Engine) ReturnFromChildren(ctx context.Context, tx pgx.Tx, issue record.Issue) error {
	if issue.Phase != phase.AwaitingChildren || issue.ChildrenWait == nil {
		return nil
	}
	backs, err := e.waitingStarts(ctx, tx, issue)
	if err != nil {
		return err
	}
	prs, err := e.store.TaskPullRequestRows(ctx, tx, issue.Key)
	if err != nil {
		return err
	}
	for i := range backs {
		if err := e.goBack(ctx, tx, &backs[i], prs); err != nil {
			return err
		}
	}
	// The issue is written once, after every task the return sends is moved and holds no start,
	// through the scope of the first: where its tasks put it (putStanding), with the one status of
	// the phase they put it in (tasksStanding, read once for both), so Dispatch is written that
	// status alone, and none of the phase a sent task goes back to where the tasks put the issue
	// elsewhere. For a parent of one task and a run with no plan rows that phase is the one the task
	// goes back to.
	first := &backs[0].back
	at, hold, stored, err := e.tasksStanding(ctx, tx, *first)
	if err != nil {
		return err
	}
	status := PhaseStatus(at)
	if err := e.status(ctx, tx, issue, status, ""); err != nil {
		return err
	}
	if status != "" {
		first.issue.Status = status
	}
	if _, err := e.putStanding(ctx, tx, first, at, hold, stored); err != nil {
		return err
	}
	for i := range backs[1:] {
		other := &backs[i+1].back
		other.issue.Status, other.issue.TakenBack, other.plan = first.issue.Status, first.issue.TakenBack, first.plan
	}
	if err := e.store.MarkIssueMoved(ctx, tx, issue.Key, e.now()); err != nil {
		return err
	}
	// Each task the return moved onto a step whose role the deployment no longer defines stops
	// there only now, after the one write of the issue, on its scope read again (scopeAgain): no
	// stop writes the issue while another task still holds its start, and the status above is
	// written once.
	for _, c := range backs {
		if !c.stopped {
			continue
		}
		s, err := e.scopeAgain(ctx, tx, c.back)
		if err != nil {
			return err
		}
		if err := e.stopLostRole(ctx, tx, s, c.lost, stepStopped); err != nil {
			return err
		}
	}
	for _, c := range backs {
		if c.stopped {
			continue
		}
		e.logOnCommit(ctx, parentReturnsLine, "issue", issue.Key,
			"tree", issue.Tree, "task", c.back.walk.Task, "held", c.held.Start, "to", c.back.issue.Phase, "merged", c.merged)
		if _, err := e.clearHandoff(ctx, tx, c.back.issue, c.back.walk, c.role); err != nil {
			return err
		}
		// The return's start tells the task its wait held as written, as a move back out of
		// awaiting_children; where the step's agent does a step of another task, the step waits for
		// it and keeps that task and that mark (Engine.start).
		if err := e.start(ctx, tx, c.back, c.role, record.WaitedStart{StartTask: c.work, StepWaitFrom: phase.AwaitingChildren, StartMovedBack: true,
			Readmission: c.held.Readmission}); err != nil {
			return err
		}
	}
	if slices.ContainsFunc(backs, func(c childrenBack) bool { return !c.stopped }) {
		if err := e.queueMovedNews(ctx, tx, first.issue); err != nil {
			return err
		}
	}
	for _, c := range backs {
		if c.starts || c.stopped {
			continue
		}
		why := "its pull request merged during the wait"
		if !c.merged {
			why = fmt.Sprintf("its walk holds no step between the implementer's and %s", c.back.issue.Phase)
		}
		if err := e.notice(ctx, tx, issue.Key, record.Notice{Kind: AwaitingChildrenNoticeKind, Role: claim.RoleArchitect, Phase: phase.AwaitingChildren,
			Reason: fmt.Sprintf("%s left awaiting_children: no Dispatch child of it is open now, and %s, so it is back in %s with no forward merge. It waits on your sign_off, as an issue in %s does.",
				issue.Key, why, c.back.issue.Phase, c.back.issue.Phase)}); err != nil {
			return err
		}
	}
	return nil
}

// childrenBack is one start the return out of awaiting_children sends (ReturnFromChildren): back,
// the scope of the task it is of, and held, the wait that start was held on (waitingStarts); then,
// once the task is taken back (goBack), back moved where the return takes it, the role the return
// starts there and the task it gives that role, whether it starts a worker at all (starts),
// whether the pull request of the task merged during the wait, and whether the return moved the
// task instead onto a step whose role the engine's deployment no longer defines (stopped), at the
// place lost, for which the return sends nothing. The return stops that task at lost after its
// one write of the issue.
type childrenBack struct {
	back                    TaskScope
	held                    record.ChildrenWait
	role                    claim.Role
	work                    string
	lost                    record.TaskPlace
	starts, merged, stopped bool
}

// waitingStarts is each start the wait on children of issue holds, in task id order, with the
// scope of the task it is of, which the return out of awaiting_children sends (ReturnFromChildren).
// Where the tasks of issue's plan hold starts of their own (record.StoredPlan.HoldsStarts), which a
// parent of several tasks writes (waitsByTask, awaitChildren), it is the start of each task that
// holds one, held on that task's start and reason with the moment the issue's wait began and the
// children it was on (record.HeldStart.Wait), and no task that holds none. Where none does, it is
// the issue's own wait, on the task whose copy stands in awaiting_children over its start
// (standingScopeOn, scopeStanding), whose pull request the return reads (pullRequestOfTaskIn): the
// one task of a plan of one, a run with no plan rows (noPlanScope) and a wait the release before
// wrote.
func (e *Engine) waitingStarts(ctx context.Context, tx pgx.Tx, issue record.Issue) ([]childrenBack, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return nil, err
	}
	if !stored.HoldsStarts() {
		s, err := standingScopeOn(issue, stored)
		if err != nil {
			return nil, err
		}
		return []childrenBack{{back: s, held: *issue.ChildrenWait}}, nil
	}
	var backs []childrenBack
	for _, s := range scopesOn(issue, stored) {
		if s.walk.HeldStart.Start != "" {
			backs = append(backs, childrenBack{back: s, held: s.walk.HeldStart.Wait(*issue.ChildrenWait)})
		}
	}
	return backs, nil
}

// goBack takes the task of c back from awaiting_children to where the return takes the start c
// holds (ReturnFromChildren), and composes what the return starts there, prs being every pull
// request of the issue's tasks (record.Store.TaskPullRequestRows). It clears the task's own start
// where it holds one (record.Store.SetHeldStart), so no later return sends it again, moves the task
// (moveTask), and fills in c's role, task and pull request's merge; or, where the step it moved the
// task to names a role the engine's deployment no longer defines, marks c stopped at that step
// (childrenBack.lost). It writes no status and stops no task: ReturnFromChildren writes the issue
// and its status once, and then stops that task (stopLostRole).
func (e *Engine) goBack(ctx context.Context, tx pgx.Tx, c *childrenBack, prs []record.PullRequest) error {
	s, held := c.back, c.held
	if s.walk.HeldStart != (record.HeldStart{}) {
		if err := e.store.SetHeldStart(ctx, tx, s.issue.Key, s.issue.Generation, s.walk.Task, record.HeldStart{}); err != nil {
			return err
		}
		s.walk.HeldStart = record.HeldStart{}
	}
	// The pull request the return reads is that of the task whose start it sends: its row alone
	// among each task's (pullRequestOfTaskIn), the issue's own for a plan of one task and a run with
	// no plan rows.
	pr := pullRequestOfTaskIn(prs, s.pullRequestTask())
	w := s.walk
	back := s
	back.issue.Phase, back.issue.Hold, back.issue.ChildrenWait = held.Start, nil, nil
	// A merge into another issue's branch (record.PullRequest.MergedIntoIssueBase) is no merge of
	// the parent, which returns as an unmerged parent does.
	merged := record.IssueMerged(pr)
	rebuilt := !merged && record.ReturnsPastImplementing(held.Start)
	to := held.Start
	// The run's task goes where the return goes, as a move into that phase moves it: an issue with
	// plan rows stood at the place of the held start through the wait (awaitChildren), and a return
	// to an earlier step moves it to the place of that step (Walk.returnPlace). A walk with plan
	// rows whose task stands at no place of the held start refuses the return (noPlaceOfStart),
	// which would otherwise read the miss as the place of a task at no act.
	place, found := w.placeIn(held.Start)
	if !found && w.Stored {
		return w.noPlaceOfStart(s.issue.Key, held.Start)
	}
	if rebuilt {
		place, to = w.returnPlace(held.Start)
	}
	if err := e.moveTask(ctx, tx, &back, to, place, record.TaskRunning); err != nil {
		return err
	}
	// A return onto the step of a role the deployment no longer defines starts no role: the task
	// stays at that step, where the return moved it, and c is marked stopped there. The task is not
	// stopped here: a stop writes the issue, and a later task can still hold its start. The return
	// writes the issue once, then stops the task (ReturnFromChildren).
	if lost, ok := back.walk.lostAt(place, e.cfg.Deployment); ok {
		c.back, c.merged, c.stopped, c.lost = back, merged, true, lost
		return nil
	}
	// The role the return starts is read on the walk moveTask moved: the role the step at the task's
	// place names (Walk.endingRole), so a step of the task is never read as another task's step at
	// the same phase.
	role := back.walk.endingRole(back.issue.Phase)
	starts := role != "" && role != claim.RoleArchitect
	// The owner's acceptance starts no worker, and its owner is told it with the whole task the
	// agent of the step would get, as a worker's start is given its own (start,
	// tellOwnersAcceptance): the held task, which holdForChildren built for the place of the
	// acceptance, with the children that merged during the wait.
	tells := back.issue.Phase == phase.Accepting
	work := ""
	if starts || tells {
		at, err := e.standingPart(ctx, tx, back, nil)
		if err != nil {
			return err
		}
		if work, err = e.returnTask(ctx, tx, held, back.issue, back.walk, at, pr, rebuilt); err != nil {
			return err
		}
	}
	c.back, c.role, c.work, c.starts, c.merged = back, role, work, starts, merged
	return nil
}

// returnTask is the task the return out of awaiting_children hands the role it starts, back being
// the issue in the phase the return takes it to (ReturnFromChildren), as it is composed: the start
// decorates it once (start). rebuilt is a held testing, reviewing or accepting that comes back on
// an open pull request as the first step of the walk after the implementer's (record.ReturnStep):
// its task is built as a transition builds one (task) over the implementer's phases row, so it
// carries the Handoff line of the implementer's last handoff, which that step's worker reads, with
// a reason that names the step it starts, the held start and its reason. Every other start goes
// back on the task it held, which carries the reason its transition wrote. Either task names the
// children of held that merged during the wait (mergedChildren).
// at is the standing of the work in the phase back stands in (standingPart), which a task built
// here carries as every start's task does, and w the walk of back's run, which the implementer's
// row is read on (phaseRowOn).
func (e *Engine) returnTask(ctx context.Context, tx pgx.Tx, held record.ChildrenWait, back record.Issue, w Walk, at Standing, pr *record.PullRequest,
	rebuilt bool,
) (string, error) {
	merged, err := e.mergedChildren(ctx, tx, back.Key, held.Children)
	if err != nil {
		return "", err
	}
	if !rebuilt {
		work := held.Task
		if merged != "" {
			work += " " + merged + "."
		}
		return work, nil
	}
	implementer, err := e.phaseRowOn(ctx, tx, back, w, claim.RoleImplementer)
	if err != nil {
		return "", err
	}
	instead := fmt.Sprintf("%s, the start it held", back.Phase)
	if held.Start != back.Phase {
		instead = fmt.Sprintf("%s in place of the start of %s it held", back.Phase, held.Start)
	}
	ran := "tested its head"
	if back.Phase != phase.Testing {
		ran = "ran"
	}
	reason := fmt.Sprintf("%s goes back from awaiting_children now that no Dispatch child of it is open, and starts %s, since no round before the wait %s on a base that carries its children's merges. The held start of %s was for this: %s",
		back.Key, instead, ran, held.Start, held.Reason)
	if merged != "" {
		reason += ". " + merged
	}
	return task(back, at, implementer, pr, reason), nil
}

// mergedChildren names each of children, the children a wait of parent was on
// (record.ChildrenWait.Children), whose record stands at done with its pull request recorded
// merged, each with that pull request, in the order the wait recorded them: the words with which a
// task the return starts names the children that merged during the wait, "" where none did. A
// child the daemon holds no record of, one that left the workflow another way, one whose pull
// request did not merge and one whose pull request merged into another issue's branch
// (record.PullRequest.MergedIntoIssueBase), which is no merge of the child, is no child that merged.
func (e *Engine) mergedChildren(ctx context.Context, tx pgx.Tx, parent string, children []string) (string, error) {
	if len(children) == 0 {
		return "", nil
	}
	records, err := e.store.IssuesOf(ctx, tx, e.cfg.Project, children)
	if err != nil {
		return "", err
	}
	var done []string
	for _, child := range records {
		if child.Phase == phase.Done {
			done = append(done, child.Key)
		}
	}
	if len(done) == 0 {
		return "", nil
	}
	prs, err := e.store.PullRequestsOf(ctx, tx, done)
	if err != nil {
		return "", err
	}
	var named []string
	for _, key := range children {
		if pr, ok := prs[key]; ok && record.IssueMerged(&pr) {
			named = append(named, fmt.Sprintf("%s (pull request #%d)", key, pr.Number))
		}
	}
	if len(named) == 0 {
		return "", nil
	}
	return fmt.Sprintf("These Dispatch children of %s merged during the wait: %s", parent, strings.Join(named, ", ")), nil
}

// KeepWaitChildren adds to the children issue's wait was on (record.ChildrenWait.Children) each of
// open, the children the admission pass finds open under it while it waits in awaiting_children
// (admit's childrenWaits), that the list does not hold yet: a child filed or released under the
// parent during the wait holds the wait as one the move named does, and the return names each of
// them that merged (ReturnFromChildren). It answers whether it wrote. It moves nothing and marks
// no movement, since the parent stays where it stands.
func (e *Engine) KeepWaitChildren(ctx context.Context, tx pgx.Tx, issue record.Issue, open []record.OpenChild) (bool, error) {
	if issue.Phase != phase.AwaitingChildren || issue.ChildrenWait == nil {
		return false, nil
	}
	wait := *issue.ChildrenWait
	wait.Children = addOpenChildren(slices.Clip(wait.Children), open)
	if len(wait.Children) == len(issue.ChildrenWait.Children) {
		return false, nil
	}
	issue.ChildrenWait = &wait
	return true, e.WriteIssue(ctx, tx, issue)
}

// waitingRefusal refuses act — request_backward_move, sign_off or stop_task (actBackwardMove,
// actSignOff, actStopTask) — of requester on issue, which stands in awaiting_children
// (WAITING_ON_CHILDREN, dispatch://INFRA-3320 R11): each acts on a phase or on the task standing
// in one, and the parent stands in none, so none writes anything. The reason names the open
// children as the daemon reads them now, the start the parent holds and where the return takes it
// on w, the walk of its run, which the caller has read (goesBack). To the architect, whose
// sign-off, move back and stop these are, it ends with the architect's levers, which are the
// children, the sentence on a status not taken yet and the rules for ending a child
// (record.StatusNotTakenYet, record.EndChildRule), as every refusal over children still in the
// workflow does. A phase worker's move back is refused here before the guard reads its role
// (backward), and a worker acts on no child, so its refusal ends by naming the architect that does
// instead. A parent whose last open child has gone since the last admission pass is told that the
// next pass brings it back.
func (e *Engine) waitingRefusal(ctx context.Context, tx pgx.Tx, issue record.Issue, w Walk, act architectAct, requester claim.Role) (intake.Result, error) {
	open, err := e.childrenOpen(ctx, tx, issue, nil)
	if err != nil {
		return intake.Result{}, err
	}
	held := phase.Phase("")
	if issue.ChildrenWait != nil {
		held = issue.ChildrenWait.Start
	}
	back := goesBack(held, record.ReturnStep(w.steps(), held))
	if len(open) == 0 {
		return refused(waitingOnChildren, fmt.Sprintf("%s waits in awaiting_children, holding the start of %s, and no Dispatch child of it is open now: at the next admission pass it %s. It stands in no phase that %s acts on, so this %s changed nothing",
			issue.Key, held, back, act, act)), nil
	}
	var ending string
	if requester == claim.RoleArchitect {
		ending = fmt.Sprintf("Act on the children: release one that should run, or move one out from under %s to an issue outside its tree or to no parent. %s %s",
			issue.Key, otherProjectChild, endChildWords)
	} else {
		ending = fmt.Sprintf("The architect of %s acts on its children; tell it what you found.", issue.Key)
	}
	return refused(waitingOnChildren, fmt.Sprintf("%[1]s waits in awaiting_children on these open Dispatch children of it: %[2]s. It stands in no phase that %[3]s acts on, so this %[3]s changed nothing; once no child under it is open, %[1]s %[4]s. %[5]s",
		issue.Key, openChildNames(open), act, back, ending)), nil
}

// returnPlace is where the return out of awaiting_children takes a start held at start, on w, the
// walk of the issue's run, whose task stood at the held start's place through the wait
// (awaitChildren): the place it starts and the phase that place runs as. A held testing,
// reviewing or accepting whose place stands after the implementer's step comes back as the first
// step after it, read by its place, so a step of a role the deployment defines there is the one at
// that place and not the first that runs as step. Every other held start comes back at its own
// place. A walk that holds no place of start answers the zero place and start itself: a walk with
// no plan rows moves no task (moveTask), and the return of a walk with plan rows whose task stands
// at no place of start is refused before it asks (noPlaceOfStart).
func (w Walk) returnPlace(start phase.Phase) (record.TaskPlace, phase.Phase) {
	held, ok := w.placeIn(start)
	if !ok || !record.ReturnsPastImplementing(start) || held.Kind != record.PlaceStep {
		return held, start
	}
	steps := w.steps()
	implementing := slices.Index(steps, phase.Implementing)
	if implementing < 0 || held.Position-1 <= implementing {
		return held, start
	}
	return placeAt(w.Line, implementing+1), steps[implementing+1]
}

// noPlaceOfStart is the error that refuses the return out of awaiting_children of w's task, the
// task of issue key on a walk with plan rows, to start, where the task stands at no place of start
// (Walk.placeIn): its line holds no such phase, or the task stands at a place that runs as another.
func (w Walk) noPlaceOfStart(key string, start phase.Phase) error {
	if _, onLine := w.PlaceOf(start); !onLine {
		return fmt.Errorf("move task %s of %s to %s: its line %v holds no such phase", w.Task, key, start, w.Line)
	}
	return fmt.Errorf("move task %s of %s to %s: it stands at %+v of its line %v, which runs as %q", w.Task, key, start, w.Place, w.Line,
		record.PhaseAt(w.Line, w.Place, record.TaskRunning))
}

// goesBack is where the return takes a parent holding the start of held, as the refusals of an
// act on it say (waitingRefusal), back being the step the walk of its run returns that start to
// (record.ReturnStep): a held testing, reviewing or accepting to the first step of the walk after
// the implementer's, where that step stands at or before the held start, testing on today's line,
// unless its pull request merged during the wait (ReturnFromChildren); and to the held start
// itself where the walk holds no such step, where the start is a held planning or implementing,
// or where the pull request merged during the wait.
func goesBack(held, back phase.Phase) string {
	if back != held {
		return fmt.Sprintf("goes back to %s by itself, or to %s, the start it holds, if its pull request merged during the wait (a merge into another issue's branch is no merge of it)", back, held)
	}
	return fmt.Sprintf("goes back to %s, the start it holds, by itself", held)
}
