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
)

// stopTask stops s's task where it stands, in the caller's transaction, or answers why the task
// cannot stop there (stopRefusal) and writes nothing. Every stop of a task comes here, so
// no stop writes a hold the record cannot hold. A run with no plan rows stands before its first step,
// the one place taskStopped stops such a run: once the stop is judged, the plan that step would walk
// is settled (planFirstStep), the newest plan its owner gave or the project's default steps, and the
// task stops there, standing stopped before its first step (waitForFirstStep brings it back).
//
// The stop itself: the end of the step the copy stands in is named as end says (nameEnd), which
// the fact's settle writes, since the stopped task stands in no step (standingStep reads its plan's
// hold), the task becomes stopped with why (record.Store.StopTask), and the task's copy is held
// for the stopped task (record.HoldTaskStopped) from the phase the copy stands at
// (record.StandsAt), as a failed claim's hold is written (claimFailed); the issue is written where
// its tasks then put it (putScope): held for the stop only while no other task runs, so the stop of
// one task of several holds the tasks that need it, which wait for it (startReady), and each other
// task goes on. A stop that puts the issue in held records the moment its hold began where the
// issue was not held already (holdBegan). The task keeps its place where that phase is its place's
// (record.PlacedAt). Where it is not, as for a parent held from merging for its children, the task
// moves first to the place of that phase (moveTask), its retro's, where a parent so held stands on
// a run whose run_retros row holds retro_beside_merge false, so the hold and the place agree
// (putScope derives the hold from the place). The hold keeps the slot of the phase it is from
// (record.KeepsSlot reads record.StandsAt), and it writes no Dispatch status, since held has none
// (PhaseStatus). The process of the step's role is stopped with its session kept (the op
// step_stop, whose source is the daemon's, said as its reason), except for accepting, whose
// architect is the owner itself and runs no process of Legion's for the step, and a phase no role
// works. The task's state is the caller's to have read: a task done or left is no task to stop
// (StopTask refuses it).
func (e *Engine) stopTask(ctx context.Context, tx pgx.Tx, s TaskScope, why, said string, end StepEnd) (*intake.Refusal, error) {
	if refusal := stopRefusal(s.issue, s.walk.Task); refusal != nil {
		return refusal, nil
	}
	if !s.walk.Stored {
		if err := e.planFirstStep(ctx, tx, s.issue); err != nil {
			return nil, err
		}
		// The scope of the stopped task of the plan the first step settled.
		var err error
		if s, err = e.scopeOf(ctx, tx, s.issue, s.walk.Task); err != nil {
			return nil, err
		}
	}
	from := record.StandsAt(s.issue)
	if step, ok := standingStep(s.walk, s.issue); ok {
		if err := e.nameEnd(ctx, s.issue, step, end); err != nil {
			return nil, err
		}
	}
	// The task held for its children moves running to that phase's place, its retro's (Walk.PlaceOf,
	// which reads the retro's place on the line of the retro beside the merge too), since a move of
	// a held task ends its hold (record.Store.MoveTask, which writes no hold: holdTask does), and the
	// stop below stops it there.
	if record.PlacedAt(s.issue) != from {
		place, ok := s.walk.PlaceOf(from)
		if !ok {
			return nil, fmt.Errorf("stop task %s of %s: its line %v holds no place of %s", s.walk.Task, s.issue.Key, s.walk.Line, from)
		}
		if err := e.moveTask(ctx, tx, &s, from, place, record.TaskRunning); err != nil {
			return nil, err
		}
	}
	if err := e.store.StopTask(ctx, tx, s.issue.Key, s.issue.Generation, s.walk.Task, why); err != nil {
		return nil, err
	}
	// Where the issue stood before the stop, which holdBegan reads: the record's own phase, not the
	// copy's, since the copy of a task that waits stands at admitted while another task's stop
	// holds the issue.
	stood, err := e.store.Issue(ctx, tx, s.issue.Key)
	if err != nil {
		return nil, err
	}
	if stood == nil {
		return nil, fmt.Errorf("stop task %s of %s: the record holds no such issue", s.walk.Task, s.issue.Key)
	}
	left := stood.Phase
	s.walk.State, s.walk.StoppedReason = record.TaskStopped, why
	s.issue.Phase, s.issue.Hold = phase.Held, &record.Hold{From: from, Reason: record.HoldTaskStopped}
	written, err := e.putScope(ctx, tx, &s)
	if err != nil {
		return nil, err
	}
	issue, w := s.issue, s.walk
	// The stop takes the issue into held, which is a phase change and so a movement (the rule in
	// dispatchIssue), as a failed claim's hold is; the stop of one task of several, while another
	// runs, is a movement of the same kind: that task stopped where it stood.
	if err := e.store.MarkIssueMoved(ctx, tx, issue.Key, e.now()); err != nil {
		return nil, err
	}
	// A stop that puts the issue in held is one of the four moves into held, so its hold begins
	// now (holdBegan), unless the issue stood held already, as one a failed claim holds does: its
	// hold keeps the moment it began. The stop of one task while another runs holds no issue and
	// dates none.
	if standsHeld(written) {
		if err := e.holdBegan(ctx, tx, issue.Key, left); err != nil {
			return nil, err
		}
	}
	e.logOnCommit(ctx, "workflow: a task is stopped", "issue", issue.Key, "tree", issue.Tree, "task", w.Task, "from", from, "reason", why)
	role, err := StoppedStepRole(ctx, e.store, tx, issue)
	if err != nil || role == "" {
		return nil, err
	}
	return nil, e.enqueue(ctx, tx, issue.Key, record.SuperviseRequest{Op: "step_stop", Tree: issue.Tree, Role: role, Generation: issue.Generation, Reason: said})
}

// StoppedStepRole is the role whose process the stop of issue's task stopped (stopTask's
// step_stop): the role that works the step the task stands at while a task-stopped hold holds the
// issue (record.Store.StoppedStep, read in tx on s, since a stopped task's step is no running
// step), at step the role of the deployment that runs it, and no role for an issue held for any
// other reason or not held, for a stop at no act, and for a stop at accepting, whose architect is
// the owner itself and runs no process of Legion's for the step. That role starts again only when
// its task does: a later version of the plan that starts the task again, or a person's todo on a
// stopped root, clears the hold in the same write that queues the role's start
// (startAtFirstStep), and every other start of that role while the hold stands finishes without
// acting where every start of a role is run (the daemon outbox's start).
func StoppedStepRole(ctx context.Context, s record.Store, tx pgx.Tx, issue record.Issue) (claim.Role, error) {
	stopped, ok, err := s.StoppedStep(ctx, tx, issue)
	if err != nil || !ok || stopped.Role == claim.RoleArchitect {
		return "", err
	}
	return stopped.Role, nil
}

// heldStepRole is the role of the step that works issue at the phase it stands at
// (record.StandsAt: the phase its hold is from while it is held, and its retro for a parent held
// for its children): of a copy of the issue read for one task (record.Issue.ViewTask), that task's
// running step there, else the first of the roles that work issue there (record.WorkingRoles: its
// running step there, or the step its stopped task's stop ended), and where no step stands there,
// the role of that phase (RoleFor). Every step of a plan of one task is its one task's, so its copy
// reads the first of them, as the issue itself does. It is the role a held issue's notice names
// (HeldNotice) and a retry starts again (retryPhase), which of a plan of several tasks is the role
// of the held task's own step, whatever other task works a step of the same phase.
func heldStepRole(ctx context.Context, s record.Store, tx pgx.Tx, issue record.Issue) (claim.Role, error) {
	at := record.StandsAt(issue)
	if issue.ViewTask != "" {
		for _, step := range issue.RunningAt(at) {
			if step.Task == issue.ViewTask {
				return step.Role, nil
			}
		}
	}
	roles, err := record.WorkingRoles(ctx, s, tx, issue, at)
	if err != nil || len(roles) == 0 {
		return RoleFor(at), err
	}
	return roles[0], nil
}

// stopRefusal is the refusal of a stop of task of issue where issue stands, and nil where the
// stop's hold can stand there. No hold is from awaiting_person or awaiting_children: the issues
// table refuses such a hold (issues_held_from_check). A root that waits on a person before its
// first step stands in awaiting_person, and the table refuses a wait's columns outside it
// (issues_awaiting_shape), so its task cannot stop there, and the owner changes it with a later
// version of its plan, or stops it once the person has answered (TaskAwaitsPerson). The task of a
// parent that waits in awaiting_children cannot stop there either (WAITING_ON_CHILDREN). The
// owner's stop_task there is refused before it comes this far, with the open children named
// (waitingRefusal), so this refusal, which reads no children, answers a stop the daemon makes
// itself: at its boot, a parent may wait there with no child of it open, until the next admission
// pass takes it back (ReturnFromChildren). The stop's hold is from the phase the issue stands at
// (record.StandsAt, as stopTask writes it), and every other phase an issue of the workflow stands
// at is one a hold can be from, a held issue's among them: the phase its hold is from, or its
// retro for a parent held for its children.
func stopRefusal(issue record.Issue, task string) *intake.Refusal {
	at := record.StandsAt(issue)
	if at == phase.AwaitingPerson {
		return intake.TaskAwaitsPerson(issue.Key, task)
	}
	if at == phase.AwaitingChildren {
		return refused(waitingOnChildren, fmt.Sprintf("%s waits in awaiting_children, which no hold is from, so Legion cannot stop task %s there. This stop changed nothing.",
			issue.Key, task)).Refusal
	}
	return nil
}

// stopUnreturned stops s's task, whose step standing in its copy's phase failed with no step
// before it of the type implementation to take its work back (returnTarget), as stop_task
// stops it (stopTask), its step ending as end says; and tells the task's owner once, in a notice
// of kind task-stopped whose reason names the task and the step. No return happened, so no pass,
// pair, round or hook is counted. A failed step stands in the phase of its role, where a hold
// always stands, so the stop's refusal is an error.
func (e *Engine) stopUnreturned(ctx context.Context, tx pgx.Tx, s TaskScope, end StepEnd) error {
	issue, w := s.issue, s.walk
	place, _ := w.placeIn(issue.Phase)
	why := fmt.Sprintf("step %d (%s) failed and no earlier step of the type implementation can take the work", place.Position, w.Steps[place.Position-1].Role)
	said := fmt.Sprintf("task %s of %s was stopped: %s", w.Task, issue.Key, why)
	refusal, err := e.stopTask(ctx, tx, s, why, said, end)
	if err != nil {
		return err
	}
	if refusal != nil {
		return fmt.Errorf("stop task %s of %s after its failed step: %s", w.Task, issue.Key, refusal.Message)
	}
	return e.notice(ctx, tx, issue.Key, record.Notice{Kind: "task-stopped", Role: claim.Role(w.Steps[place.Position-1].Role), Phase: issue.Phase, Reason: said})
}

// taskStopped is the owner's stop_task of one task of a recorded issue: the task stops where it
// stands, in the fact's own transaction, as stopTask stops it, its running step ending stopped,
// with the reason that its owner stopped it, and each other task of its plan goes on, the tasks
// that need it waiting for it. The architect the issue's notices reach is told in a task-stopped
// notice of the phase the stop holds the issue from (stopTask) that names the architect that made
// the call (Notice.StoppedBy): the daemon's notice executor publishes it only where that is another
// claim, since the caller is answered by its own call. Where tasks of the plan need the stopped
// task and are neither done nor left (tasksWaitingOn), the notice names them and says that each
// other task goes on; a plan of one task has no such task, so its notice says nothing of them.
//
// Apply judged the stop already on the record as the fact reads it (requestRefusal): an
// architect that owns the issue no longer, or a stop of a run the issue has left since its route
// read it (TaskStaleGeneration), is refused there, unspent, before this reads anything.
//
// An issue the record does not hold, or one with no plan rows whose work started before Legion
// took plans, has no task to stop, and a task the plan does not hold is none either (TaskNotFound,
// which lists the plan's tasks only where it has some): an issue with no plan rows changes
// nothing. An issue that stands before its first step has no plan rows yet, and its task is one
// that is not done: its task is one of the plan that step would walk, the newest plan its owner
// gave or the project's default steps, and stopTask settles that plan as it stops the task. A task
// that plan does not hold is refused first, naming the plan's tasks, and nothing is written. A
// stop of a task already stopped changes nothing and is no refusal, so a retry of a stop already
// applied finds it stopped. A task that is done, or left the workflow with its issue before it was
// done, has nothing left to stop (FinishedTask): each is refused here, before the store's
// stop, which refuses both states itself and would fail the whole fact, and before the linger a
// root's leave begins, since the task's own state is the truer answer. A stop in a lingering tree
// changes nothing and says so, and so does a stop where its hold cannot stand: a root that waits on
// a person before its first step (stopRefusal), and a parent waiting in awaiting_children, which no
// hold is from either (issues_held_from_check): its stop is refused WAITING_ON_CHILDREN, naming
// its open children and the architect's levers over them, as its sign-off and its move back are
// (waitingRefusal, dispatch://INFRA-3320 R11).
//
// An issue whose group runs the project's default steps (groupOf, takesNoPlan) takes no stop of
// its tasks from its owner: the experiment decides how the issue is done. The stop is
// answered PLAN_NOT_TAKEN before anything else is read, and the task goes on as it stood, so a
// parent of such a group in awaiting_children is answered PLAN_NOT_TAKEN, not WAITING_ON_CHILDREN.
func (e *Engine) taskStopped(ctx context.Context, tx pgx.Tx, fact intake.TaskStopped) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil {
		return intake.Result{}, err
	}
	if issue == nil {
		return intake.Result{Refusal: intake.TaskNotFound(fact.Issue, fact.Task, nil)}, nil
	}
	group, err := e.groupOf(ctx, tx, issue.Key)
	if err != nil {
		return intake.Result{}, err
	}
	if takesNoPlan(group) {
		return intake.Result{Refusal: intake.TaskNotStopped(issue.Key, group)}, nil
	}
	// The stopped task is read on its own scope (scopeOrNoPlan), whatever the plan's count of tasks;
	// a run with no plan rows is its issue (noPlanScope).
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return intake.Result{}, err
	}
	target, onPlan := scopeOrNoPlan(*issue, stored, fact.Task)
	if !onPlan {
		var tasks []string
		for _, task := range stored.Tasks {
			tasks = append(tasks, task.Task)
		}
		return intake.Result{Refusal: intake.TaskNotFound(issue.Key, fact.Task, tasks)}, nil
	}
	switch {
	case !target.walk.Stored && beforeItsWork(*issue):
		// The stop's task is one of the plan the issue's first step would walk: the newest its
		// owner gave, or the task default of the project's default steps.
		waiting, err := record.OwnersNewestPlan(ctx, e.store, tx, *issue)
		if err != nil {
			return intake.Result{}, err
		}
		tasks := []string{defaultTask}
		if waiting != nil {
			tasks = tasks[:0]
			for _, task := range waiting.Tasks {
				tasks = append(tasks, task.Task)
			}
		}
		if !slices.Contains(tasks, fact.Task) {
			return intake.Result{Refusal: intake.TaskNotFound(issue.Key, fact.Task, tasks)}, nil
		}
		target.walk.Task = fact.Task
	case !target.walk.Stored:
		return intake.Result{Refusal: intake.TaskNotFound(issue.Key, fact.Task, nil)}, nil
	case target.walk.State == record.TaskStopped:
		return intake.Result{}, nil
	}
	w := target.walk
	if issue.Phase == phase.AwaitingChildren {
		return e.waitingRefusal(ctx, tx, *issue, w, actStopTask, claim.RoleArchitect)
	}
	if refusal := intake.FinishedTask(issue.Key, w.Task, w.State, intake.StopOfTask); refusal != nil {
		return intake.Result{Refusal: refusal}, nil
	}
	lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree)
	if err != nil {
		return intake.Result{}, err
	}
	if lingers {
		return refusedLingering(*issue, fmt.Sprintf("the owner's stop of task %s", w.Task)), nil
	}
	from := record.StandsAt(target.issue)
	why := fmt.Sprintf("task %s of %s was stopped by its owner", w.Task, issue.Key)
	refusal, err := e.stopTask(ctx, tx, target, why, why, stepStopped)
	if err != nil || refusal != nil {
		return intake.Result{Refusal: refusal}, err
	}
	// The role of the step the stop ended, read on the stopped task's walk as it stood before the
	// stop (Walk.endingRole): at step the role of the step at the task's place, never another task's
	// step there, and the role of the phase everywhere else: the architect at admitted, before the
	// task's first step.
	notice := record.Notice{Kind: "task-stopped", Role: target.walk.endingRole(from), Phase: from, StoppedBy: fact.By,
		Reason: why + ", the architect " + string(fact.By)}
	// The tasks that need the stopped task wait for it, and the notice names them (tasksWaitingOn).
	switch waiting := tasksWaitingOn(stored, w.Task); len(waiting) {
	case 0:
	case 1:
		notice.Reason += fmt.Sprintf(". Task %s needs it and waits; each other task goes on.", waiting[0])
	default:
		notice.Reason += fmt.Sprintf(". Tasks %s need it and wait; each other task goes on.", strings.Join(waiting, ", "))
	}
	return intake.Result{}, e.notice(ctx, tx, issue.Key, notice)
}

// startAtFirstStep starts s's task again at its first step, in the caller's transaction, for
// reason, which that step's worker is told, whatever the plan's count of tasks: the one restart of
// a stopped task. It runs on a person's todo on a root held for the stopped task, where the work
// of that task ran: it stood at an act of its line (releaseHeldRoot, record.TaskPlace.Started); a
// task stopped there before its first step went out takes the way into that step instead
// (waitForFirstStep). It runs too for a later version of the plan that changes the stopped task or
// replaces it with a task of another id, once the run's work started: a task of the version before
// stood at an act of its line (afterVersion, writtenVersion.started), whatever the stopped task's
// own place; before the work started the task takes the way into its first step instead. s is the
// scope the caller read, its copy carrying any observation the caller keeps: the stopped task, or
// the new task of a later version, waiting at no act.
//
// Where its work ran (record.TaskPlace.Started) its pass is raised, so a completion of this run
// takes a key of its own (the completion key names the task and its pass), and no pair, round or
// hook is counted, since no step failed; a task stopped before its first step went out, and a new
// task, keep their counts. Where a task it needs is not done, it waits at no act, its stop's reason
// gone (moveTask), and starts when its needs are done (startReady); the issue stands where its tasks
// then put it (putScope). Else it takes its branch (startTaskCopy: the one it was given at its first
// start, or its first), the hold is cleared, the task runs at step 1 with its stop's reason gone
// (moveTask), and the issue stands where its tasks then put it (putScope): for a task alone, the
// phase of step 1. The Dispatch status of that phase is queued over the status Dispatch shows, not
// through Engine.status: a hold changes no status, so the record still reads the status of the phase
// the hold is from (releaseHeldRoot says the same of a release). Step 1's role is started at a
// raised entry (start), which writes the start of its step, and its entry counts as a move back,
// since it asks for the work again from the first step. The step the task stood in ended when it
// stopped (stopTask), so none is ended here. After the start, the restart does what a move does
// after its start: it queues the reconcile of the tree's news (queueMovedNews), and it acts on the
// pull request's merge forward as a move from the phase the hold is from into step 1's phase does
// (mergeForwardOnEntry), so a restart into implementing drops
// an ask made before the hold, which would otherwise hold back every later ask of its head
// (mergeForward asks once for each head). The act is task_restarted, which the log line names: no
// row of the table moves a held issue.
//
// The start of step 1 is a phase start like any other (dispatch://INFRA-3320 R9): where a Dispatch
// child of the issue is open and its pull request has not merged, the task moves to step 1 all the
// same, and the issue waits in awaiting_children holding that start, with the task step 1's worker
// would have been given and the restart's reason as its cause (awaitChildren), in place of the
// start, so no role is started and Dispatch is written the status of awaiting_children over the
// one it shows. The guard reads the start alone (childrenHoldingStart), since the restart raises
// it from held whatever place the stop stood at, the retro or the merge among them. The return
// starts step 1 once no child is open (ReturnFromChildren).
//
// Its callers hand it a stopped task, or the new task of a later version, waiting: a task held
// for its stop is never done or left, since each write of done or left clears the issue's hold in
// the same write (endTaskWithLeave, and the merge of an issue that awaits it).
func (e *Engine) startAtFirstStep(ctx context.Context, tx pgx.Tx, s TaskScope, reason string) error {
	steps := s.walk.steps()
	if !s.walk.Stored || len(steps) == 0 {
		return fmt.Errorf("restart task %s of %s: its line %v holds no first step", s.walk.Task, s.issue.Key, s.walk.Line)
	}
	row, ok := s.plan.TaskOf(s.walk.Task)
	if !ok {
		return fmt.Errorf("restart task %s of %s: its plan holds no such task", s.walk.Task, s.issue.Key)
	}
	if s.issue.SlotBinding != nil && s.issue.SlotBinding.Task == s.walk.Task {
		if err := e.endSlotBinding(ctx, tx, &s.issue); err != nil {
			return err
		}
	}
	issue := s.issue
	if s.walk.Place.Started() {
		counts, err := e.store.ReturnCounts(ctx, tx, issue.Key, issue.Generation, s.walk.Task)
		if err != nil {
			return err
		}
		counts.Pass++
		if err := e.store.PutReturnCounts(ctx, tx, issue.Key, issue.Generation, s.walk.Task, counts); err != nil {
			return err
		}
	}
	if !needsDone(s.plan, row) {
		if _, err := e.waitAtNoAct(ctx, tx, &s); err != nil {
			return err
		}
		e.logOnCommit(ctx, "workflow: a stopped task waits for the tasks it needs", "issue", issue.Key, "tree", issue.Tree, "task", s.walk.Task,
			"act", "task_released", "needs", s.walk.Needs, "reason", reason)
		return nil
	}
	if err := e.startTaskCopy(ctx, tx, &s); err != nil {
		return err
	}
	from, first := record.StandsAt(issue), steps[0]
	if from == phase.Merging {
		if err := e.endRetroAtReturn(ctx, tx, issue); err != nil {
			return err
		}
	}
	pr, err := e.store.PullRequestRow(ctx, tx, issue.Key)
	if err != nil {
		return err
	}
	open, err := e.childrenHoldingStart(ctx, tx, issue, first, pr)
	if err != nil {
		return err
	}
	to := first
	if len(open) > 0 {
		to = phase.AwaitingChildren
	}
	status := PhaseStatus(to)
	if status != issue.DispatchStatus {
		if err := e.enqueue(ctx, tx, issue.Key, record.OrdinaryStatusWrite(status, issue.DispatchStatus, "")); err != nil {
			return err
		}
	}
	if err := e.moveTask(ctx, tx, &s, first, record.TaskPlace{Kind: record.PlaceStep, Position: 1}, record.TaskRunning); err != nil {
		return err
	}
	s.issue.Hold, s.issue.Status = nil, status
	moved := s.issue
	begun := record.WaitedStart{StartReport: startReport(moved, record.PhaseRow{}, pr), StartReason: reason, StepWaitFrom: phase.Held, StartMovedBack: true,
		Readmission: readmissionIn(ctx, issue.Key)}
	if len(open) > 0 {
		at, err := e.standingPart(ctx, tx, s, nil)
		if err != nil {
			return err
		}
		e.logOnCommit(ctx, "workflow: a stopped task's restart at its first step waits on the issue's open Dispatch children", "issue", issue.Key,
			"tree", issue.Tree, "task", s.walk.Task, "act", "task_restarted", "from", from, "holds", first, "reason", reason)
		waiting := s
		waiting.issue.Phase = from
		return e.awaitChildren(ctx, tx, waiting, childrenHold{Start: first, Task: startTaskOf(begun, moved, at), Cause: reason, Open: open,
			Readmission: begun.Readmission})
	}
	if _, err := e.putScope(ctx, tx, &s); err != nil {
		return err
	}
	// The restart takes the issue out of held into a phase, which is a movement (the rule in
	// dispatchIssue).
	if err := e.store.MarkIssueMoved(ctx, tx, issue.Key, e.now()); err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a stopped task starts again at its first step", "issue", issue.Key, "tree", issue.Tree, "task", s.walk.Task,
		"act", "task_restarted", "from", from, "to", first, "reason", reason)
	role := s.walk.endingRole(first)
	if _, err := e.clearHandoff(ctx, tx, s.issue, s.walk, role); err != nil {
		return err
	}
	if err := e.start(ctx, tx, s, role, begun); err != nil {
		return err
	}
	if err := e.queueMovedNews(ctx, tx, s.issue); err != nil {
		return err
	}
	return e.mergeForwardOnEntry(ctx, tx, s)
}

// waitForFirstStep ends the stop of s's task, a task stopped before its first step went out, which
// stands at no act (record.TaskPlace.Started), in the caller's transaction, for reason, which its
// log line names. It runs where startAtFirstStep runs for a task whose work ran. Nothing of the task
// ran, so it goes back the way a task that was never stopped goes into its first step: it waits at
// no act again with its stop's reason gone (moveTask), the hold is cleared, and the issue stands
// where its tasks put it (putScope): for a task alone, admitted, where the hold is from, since no
// stop holds a root that waits on a person (stopRefusal). Nothing starts here: the design gate, the
// waiting line and admission decide when the first step starts (StartFirstPhase), and no count is
// raised, since no run of the task ended. Admitted has no Dispatch status of its own
// (PhaseStatus), so none is written. The issue leaves held, which is a movement (the rule in
// dispatchIssue). The act is task_released, which the log line names.
func (e *Engine) waitForFirstStep(ctx context.Context, tx pgx.Tx, s TaskScope, reason string) error {
	written, err := e.waitAtNoAct(ctx, tx, &s)
	if err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a task stopped before its first step waits for that step again", "issue", written.Key, "tree", written.Tree,
		"task", s.walk.Task, "act", "task_released", "to", s.issue.Phase, "reason", reason)
	return nil
}

// waitAtNoAct ends the stop of s's task into a wait at no act, in the caller's transaction, and
// answers the issue as written: the task waits again with its stop's reason gone (moveTask), the
// hold is cleared, the issue is written where its tasks put it (putScope), and its leaving held is
// marked as a movement (the rule in dispatchIssue). Its callers each log their own act:
// waitForFirstStep, and startAtFirstStep for a task a need of which is not done. Where a held
// root's release ends the stop (withReadmission), the task's row keeps that person's re-admission
// for the start of its first step (record.Store.SetStartReadmission), which admission or the
// completion of a need makes on a later fact (startReady), so that start names it.
func (e *Engine) waitAtNoAct(ctx context.Context, tx pgx.Tx, s *TaskScope) (record.Issue, error) {
	if err := e.moveTask(ctx, tx, s, phase.Admitted, record.TaskPlace{}, record.TaskWaiting); err != nil {
		return record.Issue{}, err
	}
	if readmission := readmissionIn(ctx, s.issue.Key); readmission != nil {
		if err := e.store.SetStartReadmission(ctx, tx, s.issue.Key, s.issue.Generation, s.walk.Task, readmission); err != nil {
			return record.Issue{}, err
		}
	}
	s.issue.Hold = nil
	written, err := e.putScope(ctx, tx, s)
	if err != nil {
		return record.Issue{}, err
	}
	return written, e.store.MarkIssueMoved(ctx, tx, written.Key, e.now())
}
