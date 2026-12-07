package workflow

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// needsDone says whether each task that task needs is done in stored, the plan of its run. A need
// the plan does not hold is never done: a later version that removes a task another needs is
// refused (plan.Validate).
func needsDone(stored *record.StoredPlan, task record.PlanTask) bool {
	for _, need := range task.Needs {
		if row, ok := stored.TaskOf(need); !ok || row.State != record.TaskDone {
			return false
		}
	}
	return true
}

// tasksWaitingOn is each task of stored, the plan of a run, that needs task, directly or through
// other tasks, and is neither done nor left, in task id order: the tasks a stop of task holds,
// while each other task goes on (taskStopped). None for no plan.
func tasksWaitingOn(stored *record.StoredPlan, task string) []string {
	if stored == nil {
		return nil
	}
	needing := map[string]bool{task: true}
	for grew := true; grew; {
		grew = false
		for _, row := range stored.Tasks {
			if !needing[row.Task] && slices.ContainsFunc(row.Needs, func(need string) bool { return needing[need] }) {
				needing[row.Task], grew = true, true
			}
		}
	}
	var waiting []string
	for _, row := range stored.Tasks {
		if row.Task != task && needing[row.Task] && row.State != record.TaskDone && row.State != record.TaskLeft {
			waiting = append(waiting, row.Task)
		}
	}
	return waiting
}

// startReady is the one place a task of a plan starts at its first step, whatever the plan's count
// of tasks, in the caller's transaction, on stored, the plan of issue's run as the caller read it
// (nil for none, which starts nothing). It starts each task that waits and each of whose needs is
// done, in task id order. It runs at the gate's opening (gateOpened, trigger TriggerGateOpened), at
// each move of a task to done (transition, on that move's trigger), and after each version of the
// plan taken once the work started (afterVersion, on none). cause is what made the tasks ready, as
// a start that open children hold names it (childrenHold.Cause): the task that passed its last
// step, or the version. No setting bounds how many tasks run at one time: the plan bounds it with
// each task's needs, so tasks that need nothing of each other start in one transaction.
//
// Each start gives its task its branch first (startTaskCopy), and then does what the move out of
// admitted does (transition): the task arrives at its first step, running (arrive: the Dispatch
// status of the phase its tasks then put the issue in, the move, the issue's write, its movement
// and the run's start), the step's role is started (start,
// which starts the owner's acceptance under the agent its step names where that is the first
// step), the reconcile of the tree's news is queued (queueMovedNews), and the merge forward
// follows the start (mergeForwardOnEntry). No start names a pull request, as the move out of
// admitted names none. A task whose first step names a role the engine's deployment no longer
// defines starts nothing: it stops at no act, naming the step (stopLostRole), as a move into such a
// step stops its task (transition), and the next task reads the issue that stop wrote.
//
// The guard of an open Dispatch child does not reach the gate's opening, the move out of admitted
// (childrenHolding), so none is read there. Every other start is the first step of a run already
// under way, a phase start as a restart's is (startAtFirstStep): where an open Dispatch child of
// the issue holds it (childrenHoldingStart, on the pull request of the task), the task moves to its
// first step all the same and the issue waits in awaiting_children holding that start in its place
// (holdFirstStep), so no role of the task starts while the parent waits, and the return starts it
// (ReturnFromChildren).
//
// At the gate's opening the run's plan node is written once, after the first task's status and
// before its start (writePlanOn), and the architect is told the gate's opening once, after that
// start (noticeFor), so the rows read status, node, start, notice for every plan; a gate that
// starts no task writes neither. Each task's scope is read on stored as the writes before it left
// it (TaskScope.plan), so a ready start reads the plan twice: where the start gives the task its
// branch (startTaskCopy) and where it writes the issue and its status (arrive's tasksStanding).
//
// At the gate's opening of a next change, each task's first start names each reason the change
// carries, whatever its kind (carriedByChange, withChangeReasons, D7), as transition's start names
// them on a run with no plan rows: each task the change starts works on what the change is for.
// Every other start names no reason, and reads none.
func (e *Engine) startReady(ctx context.Context, tx pgx.Tx, issue record.Issue, stored *record.StoredPlan, trigger TriggerKind, cause string) error {
	if stored == nil {
		return nil
	}
	var ready []string
	for _, row := range stored.Tasks {
		if row.State == record.TaskWaiting && needsDone(stored, row) {
			ready = append(ready, row.Task)
		}
	}
	// opening holds until the first task the gate's opening starts has written the plan node and
	// the notice, each once.
	opening := trigger == TriggerGateOpened
	changing, err := e.carriedByChange(ctx, tx, trigger, issue)
	if err != nil {
		return err
	}
	startReason := withChangeReasons("", changing)
	written := issue
	// readAgain reads the issue and the plan again after a write of a task that wrote the issue
	// too, the hold of a start, so the next task reads both as written.
	readAgain := func() error {
		now, err := e.store.Issue(ctx, tx, issue.Key)
		if err != nil {
			return err
		}
		if now == nil {
			return fmt.Errorf("start the tasks of %s: the issue is no longer recorded", issue.Key)
		}
		if stored, err = e.store.Plan(ctx, tx, issue.Key, issue.Generation); err != nil {
			return err
		}
		written = *now
		return nil
	}
	for _, id := range ready {
		s, ok := scopeOn(written, stored, id)
		if !ok {
			return fmt.Errorf("start task %s of %s: its plan holds no such task", id, issue.Key)
		}
		firstPlace := record.TaskPlace{Kind: record.PlaceStep, Position: 1}
		if lost, ok := s.walk.lostAt(firstPlace, e.cfg.Deployment); ok {
			if err := e.stopLostRole(ctx, tx, s, lost, stepStopped); err != nil {
				return err
			}
			if err := readAgain(); err != nil {
				return err
			}
			continue
		}
		if err := e.startTaskCopy(ctx, tx, &s); err != nil {
			return err
		}
		steps := s.walk.steps()
		if len(steps) == 0 {
			return fmt.Errorf("start task %s of %s: its line %v holds no first step", id, issue.Key, s.walk.Line)
		}
		// The person's re-admission a held root's release left on the task's row for this start
		// (waitAtNoAct), read before the task's arrival at its first step clears it.
		var readmission *record.Readmission
		if row, ok := stored.TaskOf(id); ok {
			readmission = row.Readmission
		}
		if trigger != TriggerGateOpened {
			pr, err := e.scopePullRequest(ctx, tx, s)
			if err != nil {
				return err
			}
			open, err := e.childrenHoldingStart(ctx, tx, s.issue, steps[0], pr)
			if err != nil {
				return err
			}
			if len(open) > 0 {
				if err := e.holdFirstStep(ctx, tx, s, steps[0], cause, open, readmission); err != nil {
					return err
				}
				if err := readAgain(); err != nil {
					return err
				}
				continue
			}
		}
		from, moved, err := e.arrive(ctx, tx, &s, trigger, steps[0], firstPlace, nil, record.PhaseRow{}, nil, "")
		if err != nil {
			return err
		}
		written, stored = moved, s.plan
		// The role the start starts, read after arrive, on the walk moveTask moved to the task's
		// first step: the role that step names (Walk.endingRole), at step a role the deployment
		// defines, as transition reads the role it starts.
		role := s.walk.endingRole(steps[0])
		if _, err := e.clearHandoff(ctx, tx, s.issue, s.walk, role); err != nil {
			return err
		}
		if opening {
			if err := e.writePlanOn(ctx, tx, s.issue, s.walk); err != nil {
				return err
			}
		}
		// The first start of a task names no pull request, as the move out of admitted never named
		// one, and no report; its reason names what a next change carries (startReason, changing),
		// and is empty for every other start.
		if err := e.start(ctx, tx, s, role, record.WaitedStart{StepWaitFrom: from, StartReason: startReason, Readmission: readmission}); err != nil {
			return err
		}
		if err := e.queueMovedNews(ctx, tx, s.issue); err != nil {
			return err
		}
		if opening {
			if err := e.notice(ctx, tx, issue.Key, noticeFor(TriggerGateOpened, s.issue, from, steps[0], record.PhaseRow{}, "", "")); err != nil {
				return err
			}
			opening = false
		}
		if err := e.mergeForwardOnEntry(ctx, tx, s); err != nil {
			return err
		}
	}
	return nil
}

// holdFirstStep holds the start of s's task's first step, of the phase first, for open, the open
// Dispatch children of s's issue that hold it, in the caller's transaction, as the transition's
// guard holds the start its row chose (holdForChildren): the task, which waits for that step, moves
// to it, running (moveTask), and the issue moves to awaiting_children in place of the start
// (awaitChildren), holding it on the task's row with the task the step's worker would have been
// given, composed as startReady's start composes it (task), cause, what made the task ready, as
// what the start was for, and readmission, the person's re-admission the task's row kept for that
// start (waitAtNoAct), which the return's start names. No role is started, and no step ends, since
// the task stood at no act.
func (e *Engine) holdFirstStep(ctx context.Context, tx pgx.Tx, s TaskScope, first phase.Phase, cause string, open []record.OpenChild,
	readmission *record.Readmission) error {
	moved := s
	if err := e.moveTask(ctx, tx, &moved, first, record.TaskPlace{Kind: record.PlaceStep, Position: 1}, record.TaskRunning); err != nil {
		return err
	}
	at, err := e.standingPart(ctx, tx, moved, nil)
	if err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a task's first step waits on the issue's open Dispatch children", "issue", s.issue.Key, "tree", s.issue.Tree,
		"task", s.walk.Task, "holds", first, "cause", cause)
	// The wait is written on the copy as the task stood, its task where the move put it.
	waiting := s
	waiting.walk = moved.walk
	return e.awaitChildren(ctx, tx, waiting, childrenHold{Start: first, Task: task(moved.issue, at, record.PhaseRow{}, nil, ""), Cause: cause, Open: open,
		Readmission: readmission})
}
