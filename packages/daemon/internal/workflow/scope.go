package workflow

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// TaskScope is one task of an issue's run that a step handler acts on, read once in the handler's
// transaction: the copy of the issue read for that task, the task's walk, and the plan both were
// read from. For a run with plan rows the copy stands where its task stands (scopeOn) and names
// the task (record.Issue.ViewTask, which the store refuses to write), whatever the plan's count of
// tasks; a run with no plan rows is its issue itself, walking today's line (noPlanScope). Every
// function that starts, moves, holds, stops or restarts a step takes one, and its fields are
// unexported, so no package but workflow can make or change a scope: a bare record.Issue reaches
// no step, and the one place a run with no plan rows becomes a scope is noPlanScope.
type TaskScope struct {
	issue record.Issue
	walk  Walk
	plan  *record.StoredPlan
}

// Task is the id of s's task: a task of the plan, or defaultTask for a run with no plan rows.
func (s TaskScope) Task() string { return s.walk.Task }

// textNamesTask says whether arrive's journal line and the held notice's summary (heldSummary)
// name s's task: they do only where s's plan holds more than one task, and a plan of one task, and
// a run with no plan rows, write them with no task in them. These two texts alone read it. The
// texts about a task's returns name the task whatever the plan's count of tasks, for every run
// with plan rows: the notices and the prompts (taskLabel) and the messages on the issue
// (taskSentence). Every other reader of the plan's count of tasks decides something only for a
// plan of several tasks, so a plan of one task, and a run with no plan rows, go where they went
// before tasks: whom a work-back hook prompts (hookReachesTaskAlone), where a wait on children
// keeps the start it holds (waitsByTask), which steps a CI settlement tells and wakes
// (settlementReach), where a completion is keyed and judged (api's handoffPosition), which task's
// branch the start read looks a missing pull request up on (record's
// HandedOffWithoutOpenOrMergedPullRequest), whether the per-issue read reads the implementer's
// phases row to judge a task (daemon's implementerDecides), and the refusal of a plan of several
// tasks at its registration (plan.Supported).
func textNamesTask(s TaskScope) bool { return s.plan != nil && len(s.plan.Tasks) > 1 }

// waitsByTask is the one rule of where the move of s's task into awaiting_children writes the start
// it holds (awaitChildren): on the task's own row (record.PlanTask.HeldStart, Walk.HeldStart) where
// s's plan holds a choice of tasks, so each task keeps the start its issue's open children hold and
// the return sends each of them to its own task's agent (ReturnFromChildren), with the issue's wait
// written from those starts; and on the issue alone (record.Issue.ChildrenWait) for a plan of one
// task: it writes its wait on the issue, as a run with no plan rows does, and only the words that
// name its task differ. The readers of a wait read it by what the tasks hold
// (record.StoredPlan.HoldsStarts), not by this count.
func waitsByTask(s TaskScope) bool { return s.plan != nil && len(s.plan.Tasks) > 1 }

// hookReachesTaskAlone is the one rule of whom a work-back hook that s's task's returns fired
// prompts (hookReaches): where s's plan holds a choice of tasks, each role the hook names that
// works a phase of s's task's line (taskWorks) and no other, since a role's latest step can be
// another task's; for a plan of one task, and a run with no plan rows, each role the hook names.
// Each prompt names its role alone (record.HookPrompt), and the outbox publishes it to that role's
// own claim on the issue (internal/daemon's hookPrompt, roleToken), so a hook prompts each role
// hookReaches admits at the role's own claim. A plan of one task prompts the same roles at the
// same claims as a run with no plan rows, and only the words that name its task differ
// (taskLabel, taskSentence).
func hookReachesTaskAlone(s TaskScope) bool { return s.plan != nil && len(s.plan.Tasks) > 1 }

// heldSummary is what a held notice of s's task says of the step it holds (heldTaskSummary): its
// owner reads which of its tasks is held only where the plan holds a choice of them
// (textNamesTask), so a plan of one task, and a run with no plan rows, say none.
func heldSummary(s TaskScope) string {
	if !textNamesTask(s) {
		return ""
	}
	return heldTaskSummary(s.walk)
}

// heldTaskSummary is what the held notice of one task of a plan of several says of the step it
// holds, so its owner reads which of its tasks is held: `task <id>, step <i>`, or the task's retro
// or its merge.
func heldTaskSummary(w Walk) string {
	switch w.Place.Kind {
	case record.PlaceRetro:
		return fmt.Sprintf("task %s, its retro", w.Task)
	case record.PlaceMerge:
		return fmt.Sprintf("task %s, its merge", w.Task)
	}
	return fmt.Sprintf("task %s, step %d", w.Task, w.Place.Position)
}

// scopeOn is the scope of task of stored, the plan of issue's run, which the caller read and which
// is not nil, whatever its count of tasks (scopeOfRow). False where the plan holds no such task.
func scopeOn(issue record.Issue, stored *record.StoredPlan, task string) (TaskScope, bool) {
	row, ok := stored.TaskOf(task)
	if !ok {
		return TaskScope{}, false
	}
	merging, _ := stored.MergingTask()
	return scopeOfRow(issue, stored, row, merging), true
}

// scopeOfRow is the scope of row, a task of stored, the plan of issue's run, whose task that
// merges is merging (record.StoredPlan.MergingTask), "" for none: the task's walk (walkOfTask), and
// the copy of issue named for the task (record.Issue.ViewTask), standing where the task stands
// (scopeStanding).
func scopeOfRow(issue record.Issue, stored *record.StoredPlan, row record.PlanTask, merging string) TaskScope {
	w := walkOfTask(issue.Key, stored, row, merging)
	issue.Phase, issue.Hold = scopeStanding(issue, stored, row, w)
	issue.ViewTask = row.Task
	return TaskScope{issue: issue, walk: w, plan: stored}
}

// scopeStanding is where the copy of issue read for row's task, of stored, stands, w being that
// task's walk: record.StandingOfTask on the line the task walks (Walk.Line), the one rule of where
// a task stands, which the completion route also reads for a task of a plan of several (api's
// handoffPosition).
func scopeStanding(issue record.Issue, stored *record.StoredPlan, row record.PlanTask, w Walk) (phase.Phase, *record.Hold) {
	return record.StandingOfTask(issue, stored, row, w.Line)
}

// noPlanScope is the scope of a run with no plan rows: the issue itself, walking today's line as
// the task default (todaysWalk). It is the one adapter of such a run, which reads no plan: a run
// that started with no plan rows, a generation not started, and a run resumed after a rollback.
func noPlanScope(issue record.Issue) TaskScope {
	issue.ViewTask = ""
	return TaskScope{issue: issue, walk: todaysWalk()}
}

// scopesOn is the scope of each task of stored, the plan of issue's run, in task id order
// (scopeOfRow, on the task that merges read once, as walksOf reads it), and the one scope
// noPlanScope makes where stored is nil.
func scopesOn(issue record.Issue, stored *record.StoredPlan) []TaskScope {
	if stored == nil {
		return []TaskScope{noPlanScope(issue)}
	}
	merging, _ := stored.MergingTask()
	scopes := make([]TaskScope, len(stored.Tasks))
	for at, row := range stored.Tasks {
		scopes[at] = scopeOfRow(issue, stored, row, merging)
	}
	return scopes
}

// scopeOrNoPlan is the scope of task of stored, the plan of issue's run at the generation issue
// names, which the caller read: noPlanScope where stored is nil, whatever task is named; false
// where the plan holds no such task (scopeOn).
func scopeOrNoPlan(issue record.Issue, stored *record.StoredPlan, task string) (TaskScope, bool) {
	if stored == nil {
		return noPlanScope(issue), true
	}
	return scopeOn(issue, stored, task)
}

// scopeOf is the scope of task of issue's run, read in tx (scopeOrNoPlan), for a task the caller
// holds from the plan (a task of a fact, a stopped task): noPlanScope for a run with no plan rows,
// whatever task is named; a task the plan does not hold is an error.
func (e *Engine) scopeOf(ctx context.Context, tx pgx.Tx, issue record.Issue, task string) (TaskScope, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return TaskScope{}, err
	}
	s, ok := scopeOrNoPlan(issue, stored, task)
	if !ok {
		return s, fmt.Errorf("read %s at generation %d for task %s: its plan holds no such task", issue.Key, issue.Generation, task)
	}
	return s, nil
}

// scopes is the scope of each task of issue's run, in task id order, read in tx (scopesOn): a
// reader that reads every step of the issue reads each of them.
func (e *Engine) scopes(ctx context.Context, tx pgx.Tx, issue record.Issue) ([]TaskScope, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return nil, err
	}
	return scopesOn(issue, stored), nil
}

// mergingScope is the scope of the task of issue's plan whose work is the issue's that merges
// (record.StoredPlan.MergingTask), read in tx: the task a fact that names no task of its own and
// reaches none by its claim or its branch acts on, and the one whose retro, merge and pull request
// are the issue's own (record.Store.MergePullRequest), whatever the plan's count of tasks. A run
// with no plan rows is its issue (noPlanScope). A plan with no task that merges is an error.
func (e *Engine) mergingScope(ctx context.Context, tx pgx.Tx, issue record.Issue) (TaskScope, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil || stored == nil {
		return noPlanScope(issue), err
	}
	return mergingScopeOn(issue, stored)
}

// mergingScopeOn is mergingScope on stored, the plan of issue's run, which the caller read and
// which is not nil.
func mergingScopeOn(issue record.Issue, stored *record.StoredPlan) (TaskScope, error) {
	task, ok := stored.MergingTask()
	if !ok {
		return TaskScope{}, fmt.Errorf("read %s at generation %d: its plan of %d tasks holds no one task that merges", issue.Key, issue.Generation, len(stored.Tasks))
	}
	if s, on := scopeOn(issue, stored, task); on {
		return s, nil
	}
	return TaskScope{}, fmt.Errorf("read %s at generation %d: its plan of %d tasks holds no one task that merges", issue.Key, issue.Generation, len(stored.Tasks))
}

// standingScope is the scope of the task of issue's run whose copy stands where issue stands (its
// phase), the first in task id order, else the task that merges (mergingScopeOn), read in tx: the
// scope a reader of the step issue itself stands in reads where nothing names a task, as the
// admission pass's stop of a parent for its children (StopForChildren) and the return out of
// awaiting_children (ReturnFromChildren) do, and the line a reader outside the engine names
// (LineOf). A run with no plan rows is its issue (noPlanScope).
func (e *Engine) standingScope(ctx context.Context, tx pgx.Tx, issue record.Issue) (TaskScope, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return TaskScope{}, err
	}
	return standingScopeOn(issue, stored)
}

// standingScopeOn is standingScope on stored, the plan of issue's run, which the caller read: the
// first task that stands at issue's phase (actScopeOn), else the task that merges; noPlanScope
// where stored is nil.
func standingScopeOn(issue record.Issue, stored *record.StoredPlan) (TaskScope, error) {
	if stored == nil {
		return noPlanScope(issue), nil
	}
	if s, ok := actScopeOn(issue, stored, issue.Phase); ok {
		return s, nil
	}
	return mergingScopeOn(issue, stored)
}

// pullRequestScope is the scope a fact of pr, a pull request of issue, is read on, from the plan
// of issue's run at its generation as store holds it in tx: the task whose branch pr is on
// (pullRequestScopeOn), whatever task its row was recorded under, so a fact of one task's pull
// request moves that task and no other, and one of a done or left task's moves none, its copy
// standing in done; else the task that merges (mergingScopeOn), whose pull request is the issue's
// own where no one task holds the branch. A run with no plan rows is its issue, whatever branch
// the pull request is on. Every handler of a fact of a pull request reads its task here, never the
// phase the issue's tasks derive: the opened (pullRequestOpened, on the plan it read,
// pullRequestScopeIn), and through issueOfPullRequest the synchronize, the push, the merge state's
// read and its failed read, the review, the merge and the close.
func pullRequestScope(ctx context.Context, store record.Store, tx pgx.Tx, issue record.Issue, pr record.PullRequest) (TaskScope, error) {
	stored, err := store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return noPlanScope(issue), err
	}
	return pullRequestScopeIn(issue, stored, pr)
}

// pullRequestScopeIn is pullRequestScope on stored, the plan of issue's run, which the caller read:
// noPlanScope where stored is nil.
func pullRequestScopeIn(issue record.Issue, stored *record.StoredPlan, pr record.PullRequest) (TaskScope, error) {
	if stored == nil {
		return noPlanScope(issue), nil
	}
	if s, ok := pullRequestScopeOn(issue, stored, pr); ok {
		return s, nil
	}
	return mergingScopeOn(issue, stored)
}

// pullRequestScopeOn is the scope of the task of stored, the plan of issue's run, which the caller
// read and which is not nil, whose branch pr is on (record.StoredPlan.TaskOfBranch, the rule every
// read of a pull request's task reads by, record.PullRequest.Task). False where no one task of
// stored holds the branch (scopeOn).
func pullRequestScopeOn(issue record.Issue, stored *record.StoredPlan, pr record.PullRequest) (TaskScope, bool) {
	task, ok := stored.TaskOfBranch(issue.Key, pr.Branch)
	if !ok {
		return TaskScope{}, false
	}
	return scopeOn(issue, stored, task)
}

// issueOfPullRequest is the issue pr is recorded for, read through the engine's store on pr's
// scope (pullRequestIssueScope, pullRequestScope): what each handler of a fact of the pull request
// acts on. ok is false where the record holds no such issue.
func (e *Engine) issueOfPullRequest(ctx context.Context, tx pgx.Tx, pr record.PullRequest) (TaskScope, bool, error) {
	return pullRequestIssueScope(ctx, e.store, tx, pr)
}

// StandingOfPullRequest is the issue pr is recorded for as it stands for pr's task, and the line of
// phases that task walks (Walk.Line), as store holds them in tx: the copy of the issue and the walk
// of the scope each handler of a fact of the pull request acts on (issueOfPullRequest), and the
// issue itself on today's line for a run with no plan rows. ok is false where the record holds no
// such issue. It is the one reader of them outside the engine, as LineOf is of the line of the
// scope that stands where the issue stands: the daemon's read of a head GitHub answers
// conflicting asks on them whether that read reads the head's checks too
// (classify.ConflictReadsHeadChecks, the daemon's conflictReadsHeadChecks), which the decision on
// a confirmed conflict waits on there (mergeability).
func StandingOfPullRequest(ctx context.Context, store record.Store, tx pgx.Tx, pr record.PullRequest) (record.Issue, []phase.Phase, bool, error) {
	s, ok, err := pullRequestIssueScope(ctx, store, tx, pr)
	if err != nil || !ok {
		return record.Issue{}, nil, false, err
	}
	return s.issue, s.walk.Line, true, nil
}

// pullRequestIssueScope is the scope of the issue pr is recorded for, read through store in tx on
// pr's scope (pullRequestScope), the one body of issueOfPullRequest and StandingOfPullRequest. ok
// is false where the record holds no such issue.
func pullRequestIssueScope(ctx context.Context, store record.Store, tx pgx.Tx, pr record.PullRequest) (TaskScope, bool, error) {
	issue, err := store.Issue(ctx, tx, pr.Issue)
	if err != nil || issue == nil {
		return TaskScope{}, false, err
	}
	s, err := pullRequestScope(ctx, store, tx, *issue, pr)
	return s, err == nil, err
}

// settlementReach is the copy of issue a CI settlement of pr, a pull request of issue, is told and
// woken on (tellChecks, settlementWakeRoles), and the task whose steps alone it reaches (ownSteps):
// where issue's plan holds several tasks, the task whose branch pr is on (pullRequestScopeOn) and
// the copy read for it, which stands where that task stands, so no step of another task hears of
// it. A plan of one task, a run with no plan rows, and a pull request on a branch no one task of a
// plan of several holds reach issue itself and each of its steps (task ""), as before tasks held
// branches of their own. A pull request whose branch is no task's (record.PullRequest.Task "",
// read from the plan at the issue's generation in this transaction), which every pull request of a
// run with no plan rows is, reaches issue itself with no read of the plan.
func (e *Engine) settlementReach(ctx context.Context, tx pgx.Tx, issue record.Issue, pr record.PullRequest) (record.Issue, string, error) {
	if pr.Task == "" {
		return issue, "", nil
	}
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil || stored == nil || len(stored.Tasks) <= 1 {
		return issue, "", err
	}
	s, ok := pullRequestScopeOn(issue, stored, pr)
	if !ok {
		return issue, "", nil
	}
	return s.issue, s.walk.Task, nil
}

// ownSteps is each of steps that is a step of task (record.RunningStep.Task), and each of them for
// task "", a settlement that reaches every step of its issue (settlementReach).
func ownSteps(steps []record.RunningStep, task string) []record.RunningStep {
	if task == "" {
		return steps
	}
	return slices.DeleteFunc(slices.Clone(steps), func(step record.RunningStep) bool { return step.Task != task })
}

// scopeOfStep is the scope a reader that weighs or gives step its work reads, read in tx from its
// run's plan rows (scopeOfStepOn): the silence repair's (phaseWorkerRecord). The boot's resume
// (suspendedPhaseOwners) and the ready of a claim (readyWorkerTask) take their scope from
// scopeOfStepOn, on the plan each read once: the resume for each running step of the issue it
// resumes, and the ready for the ask and the hold too (claimReady).
func (e *Engine) scopeOfStep(ctx context.Context, tx pgx.Tx, issue record.Issue, step record.RunningStep) (TaskScope, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return TaskScope{}, err
	}
	return scopeOfStepOn(issue, stored, step)
}

// scopeOfStepOn is scopeOfStep on stored, the plan of issue's run, which the caller read: the scope
// of step's task on the issue standing at the phase step runs as (IssueAtStep, scopeOrNoPlan), so a
// walk of it and the resume composed on it (ResumeTask) are that task's; for a run with no plan
// rows that issue itself. What the reader queues for the step names the step's phase, so two steps
// of one issue at two phases are two starts rather than one start of the issue's phase.
func scopeOfStepOn(issue record.Issue, stored *record.StoredPlan, step record.RunningStep) (TaskScope, error) {
	issue = IssueAtStep(issue, step)
	s, ok := scopeOrNoPlan(issue, stored, step.Task)
	if !ok {
		return TaskScope{}, fmt.Errorf("read %s at generation %d for the step of task %s: its plan holds no such task", issue.Key, issue.Generation, step.Task)
	}
	return s, nil
}

// scopeOfRole is the scope of the task whose step a fact of role is of, for a fact that names no
// claim (intake.ClaimFailed, intake.RestartPhase): the task of the first running step of role
// (record.Issue.Running, a held step among them, in task id order), else the first held or stopped
// task whose step at its place is role's (Walk.endingRole, at the phase its copy's hold is from,
// record.StandsAt: the copy of a held or stopped task stands held), since a stopped task's step is
// no running step. Where role runs no step of the plan and stands at no held or stopped one, the
// fact is read on the task that stands where the issue stands (standingScopeOn, on the plan read
// here), whose phase the role works or not. A run with no plan rows is its issue.
func (e *Engine) scopeOfRole(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role) (TaskScope, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil || stored == nil {
		return noPlanScope(issue), err
	}
	for _, step := range issue.Running {
		if step.Role == role {
			return scopeOrStanding(issue, stored, step.Task)
		}
	}
	if s, ok := heldOrStoppedOf(issue, stored, role); ok {
		return s, nil
	}
	return standingScopeOn(issue, stored)
}

// heldOrStoppedOf is the scope of the held or stopped task of stored, the plan of issue's run, whose
// step at its place is role's (Walk.endingRole), first in task id order: a stopped task's step is no
// running step, so a fact of role reaches it here (scopeOfRole, completionScope). ok is false where
// no such task stands.
func heldOrStoppedOf(issue record.Issue, stored *record.StoredPlan, role claim.Role) (TaskScope, bool) {
	for _, s := range scopesOn(issue, stored) {
		if (s.walk.State == record.TaskHeld || s.walk.State == record.TaskStopped) && s.walk.endingRole(record.StandsAt(s.issue)) == role {
			return s, true
		}
	}
	return TaskScope{}, false
}

// scopeOrStanding is the scope of task of stored, the plan of issue's run, which the caller read
// and which is not nil (scopeOn), else, where the plan holds no such task, the scope of the task
// that stands where issue stands (standingScopeOn).
func scopeOrStanding(issue record.Issue, stored *record.StoredPlan, task string) (TaskScope, error) {
	if s, ok := scopeOn(issue, stored, task); ok {
		return s, nil
	}
	return standingScopeOn(issue, stored)
}

// tokenAgent is the agent whose claim token is token (claim.Token.Cut), "" for a token that names
// none.
func tokenAgent(token claim.Token) claim.Agent {
	_, agent, _ := token.Cut()
	return agent
}

// factAgent is the agent a fact of role's claim token is of: the agent token names (tokenAgent),
// and role's own where it names none, the agent of a step with no agent of its own (as every step
// of a run with no plan rows is, record.RunningOf): a fact built without its claim is of the role's
// own.
func factAgent(role claim.Role, token claim.Token) claim.Agent {
	if agent := tokenAgent(token); agent != "" {
		return agent
	}
	return claim.Agent(role)
}

// factClaim is the claim a fact of role's claim token is of on issue, as a phases row names it
// (record.PhaseRow.Claim): token where it names an agent, and role's own token (claim.NewToken)
// where it names none, as factAgent reads it; none where issue names no claims (recordsSteps) or
// role is no role, which claim.NewToken refuses.
func factClaim(issue record.Issue, role claim.Role, token claim.Token) claim.Token {
	if tokenAgent(token) != "" {
		return token
	}
	if !recordsSteps(issue) {
		return ""
	}
	own, err := stepClaim(issue, issue.Key, role)
	if err != nil {
		return ""
	}
	return own
}

// completionScope is the scope a completion (fact, intake.HandoffComplete) is read on: the task the
// route named (fact.Task); for a fact that names none, the task of the step the claim's agent runs
// now (record.Issue.StepOfAgent), else the task of the latest phases row that names the claim (a
// completion of a step the task has left), else the held or stopped task whose step at its place is
// the role's (heldOrStoppedOf: the report of the run a stop ended), the claim and its agent read as
// factClaim and factAgent read them. A completion of the role's own claim (claim.NewToken) that
// none of them reaches is of the plan's merging task: the claim of a row raised before the plan, or
// of a step a later version took off the task's line. A keyed agent's claim that none of them
// reaches runs no step of the plan, and ok is false: the completion is of no step, and moves no
// task. A run with no plan rows is its issue.
func (e *Engine) completionScope(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.HandoffComplete) (TaskScope, bool, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil || stored == nil {
		return noPlanScope(issue), err == nil, err
	}
	task := fact.Task
	if task == "" {
		if step, ok := issue.StepOfAgent(factAgent(fact.Role, fact.Claim)); ok {
			task = step.Task
		}
	}
	token := factClaim(issue, fact.Role, fact.Claim)
	if task == "" && token != "" {
		rows, err := e.store.Phases(ctx, tx, issue.Key)
		if err != nil {
			return TaskScope{}, false, err
		}
		// A row names the claim its completion carried (handoff writes it) or the claim its entry
		// wrote (enter), so either reading of the fact's claim finds its row.
		var latest int64
		for _, row := range rows {
			named := row.Claim == token || fact.Claim != "" && row.Claim == fact.Claim
			if named && row.StepTask != "" && row.Entry > latest {
				task, latest = row.StepTask, row.Entry
			}
		}
	}
	if task == "" && token != "" {
		if s, ok := heldOrStoppedOf(issue, stored, fact.Role); ok {
			return s, true, nil
		}
		if own, err := stepClaim(issue, issue.Key, fact.Role); err == nil && token == own {
			task, _ = stored.MergingTask()
		}
	}
	s, ok := scopeOn(issue, stored, task)
	return s, ok, nil
}

// actScope is the scope an owner's call on the act at answers is read on (sign_off and the
// architect's move back, at accepting): the task the call names, or, where it names none, the one
// task that stands at at. A named task that does not stand at at is refused (intake.TaskNotAtPhase),
// and so is a call that names none while two or more tasks stand there (intake.TaskRequired). With
// none there ok is false: the issue stands at another act, and each call refuses it with the
// issue's own phase. A run with no plan rows is its issue, which holds no task: a call that names
// one is refused (intake.TaskOfNoPlan), and one that names none stands at at only where the issue's
// own phase is at.
func (e *Engine) actScope(ctx context.Context, tx pgx.Tx, issue record.Issue, task string, at phase.Phase) (TaskScope, bool, *intake.Refusal, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	switch {
	case err != nil:
		return TaskScope{}, false, nil, err
	case stored == nil && task != "":
		return TaskScope{}, false, intake.TaskOfNoPlan(issue.Key, task), nil
	case stored == nil:
		return noPlanScope(issue), issue.Phase == at, nil, nil
	}
	s, ok, refusal := actScopeWith(issue, stored, task, at)
	return s, ok, refusal, nil
}

// actScopeWith is actScope on stored, the plan of issue's run, which the caller read and which is
// not nil.
func actScopeWith(issue record.Issue, stored *record.StoredPlan, task string, at phase.Phase) (TaskScope, bool, *intake.Refusal) {
	if task != "" {
		s, ok := scopeOn(issue, stored, task)
		switch {
		case !ok:
			return TaskScope{}, false, intake.TaskNotAtPhase(issue.Key, task, "", at)
		case s.issue.Phase != at:
			return TaskScope{}, false, intake.TaskNotAtPhase(issue.Key, task, s.issue.Phase, at)
		}
		return s, true, nil
	}
	var standing []TaskScope
	var ids []string
	for _, s := range scopesOn(issue, stored) {
		if s.issue.Phase == at {
			standing, ids = append(standing, s), append(ids, s.walk.Task)
		}
	}
	switch len(standing) {
	case 0:
		return TaskScope{}, false, nil
	case 1:
		return standing[0], true, nil
	}
	return TaskScope{}, false, intake.TaskRequired(issue.Key, ids, at)
}

// actScopeOn is the first task of stored that stands at at, in task id order, for readers that pick
// one task standing at issue's phase (standingScopeOn).
func actScopeOn(issue record.Issue, stored *record.StoredPlan, at phase.Phase) (TaskScope, bool) {
	for _, s := range scopesOn(issue, stored) {
		if s.issue.Phase == at {
			return s, true
		}
	}
	return TaskScope{}, false
}

// backwardScope is the scope a move back (fact) is read on: the owner's, at accepting, on the task
// it names or the one task there (actScopeWith); a phase worker's on the task its route names
// (intake.BackwardMove.Task), else the task of the step its claim's agent runs, else the plan's
// task that merges (mergingScopeOn, which a merge row's nameless agent takes too). The owner's
// move that names no task while none stands at accepting is read on the task that merges, whose
// phase the table's guard (or waitingRefusal) refuses as before. A run with no plan rows is its
// issue, which holds no task, so a move that names one, the owner's or a phase worker's, is refused
// (intake.TaskOfNoPlan).
func (e *Engine) backwardScope(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.BackwardMove) (TaskScope, *intake.Refusal, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	switch {
	case err != nil:
		return TaskScope{}, nil, err
	case stored == nil && fact.Task != "":
		return TaskScope{}, intake.TaskOfNoPlan(issue.Key, fact.Task), nil
	case stored == nil:
		return noPlanScope(issue), nil, nil
	}
	if fact.Requester == claim.RoleArchitect {
		s, ok, refusal := actScopeWith(issue, stored, fact.Task, phase.Accepting)
		if refusal != nil || ok {
			return s, refusal, nil
		}
		s, err = mergingScopeOn(issue, stored)
		return s, nil, err
	}
	task := fact.Task
	if task == "" {
		if step, ok := issue.StepOfAgent(tokenAgent(fact.By)); ok {
			task = step.Task
		}
	}
	if task != "" {
		if s, ok := scopeOn(issue, stored, task); ok {
			return s, nil, nil
		}
	}
	s, err := mergingScopeOn(issue, stored)
	return s, nil, err
}

// heldScope is the scope of the held task an owner's decision on a hold is of (retryOrEscalate):
// the task it names; else the one held task of the plan; and with none held, the first stopped task
// in task id order, whose hold its stop is (planHoldRefusal refuses its release). A task stands held
// where its copy does (scopeStanding, standsHeld): a held task, and a running task whose issue the
// release before held from its phase. A named task that does not stand held is refused
// (intake.TaskNotAtPhase), and so is a decision that names no task while two or more tasks are
// held (intake.TaskRequired). With no task held or stopped the scope is the zero one, which stands
// in no hold, and the decision changes nothing. A run with no plan rows is its issue where that
// issue stands held, and holds no task, so a decision that names one is refused
// (intake.TaskOfNoPlan).
func (e *Engine) heldScope(ctx context.Context, tx pgx.Tx, issue record.Issue, task string) (TaskScope, *intake.Refusal, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	switch {
	case err != nil:
		return TaskScope{}, nil, err
	case stored == nil && task != "":
		return TaskScope{}, intake.TaskOfNoPlan(issue.Key, task), nil
	case stored == nil && !standsHeld(issue):
		return TaskScope{}, nil, nil
	case stored == nil:
		return noPlanScope(issue), nil, nil
	}
	if task != "" {
		s, ok := scopeOn(issue, stored, task)
		switch {
		case !ok:
			return TaskScope{}, intake.TaskNotAtPhase(issue.Key, task, "", phase.Held), nil
		case !standsHeld(s.issue):
			return TaskScope{}, intake.TaskNotAtPhase(issue.Key, task, s.issue.Phase, phase.Held), nil
		}
		return s, nil, nil
	}
	scopes := scopesOn(issue, stored)
	// Which tasks stand held, held or stopped, is the one rule record.HeldTasks reads, which a
	// retry of a held claim reads too (api's heldTaskOfRole); each is taken on its scope.
	var held, stopped []TaskScope
	for _, task := range record.HeldTasks(issue, stored) {
		s := scopes[slices.IndexFunc(scopes, func(s TaskScope) bool { return s.walk.Task == task.Task })]
		if task.Stopped {
			stopped = append(stopped, s)
		} else {
			held = append(held, s)
		}
	}
	switch {
	case len(held) == 0 && len(stopped) > 0:
		return stopped[0], nil, nil
	case len(held) == 0:
		return TaskScope{}, nil, nil
	case len(held) == 1:
		return held[0], nil, nil
	}
	heldIDs := make([]string, len(held))
	for i, s := range held {
		heldIDs[i] = s.walk.Task
	}
	return TaskScope{}, intake.TaskRequired(issue.Key, heldIDs, phase.Held), nil
}

// standsHeld says whether issue, or a copy of it read for one task, stands held: in the phase held,
// with the hold it stands in.
func standsHeld(issue record.Issue) bool {
	return issue.Phase == phase.Held && issue.Hold != nil
}

// scopeAgain is s read again from the record in tx: the issue as it stands now and the scope of s's
// task on it (scopeOf), for a writer that acts on several tasks of one issue in one transaction
// (releaseHeldRoot, stopLostRoles, ReturnFromChildren), whose write for one task moved the issue
// the copy of the next was read from.
func (e *Engine) scopeAgain(ctx context.Context, tx pgx.Tx, s TaskScope) (TaskScope, error) {
	issue, err := e.store.Issue(ctx, tx, s.issue.Key)
	if err != nil {
		return TaskScope{}, err
	}
	if issue == nil {
		return TaskScope{}, fmt.Errorf("read %s again for task %s: the record holds no such issue", s.issue.Key, s.walk.Task)
	}
	return e.scopeOf(ctx, tx, *issue, s.walk.Task)
}

// scopePullRequest is the pull request of s's task, read whole (record.Store.PullRequestOfTask):
// the row on the branch s's task holds (record.PullRequest.Task, pullRequestTask), nil where it has
// none.
func (e *Engine) scopePullRequest(ctx context.Context, tx pgx.Tx, s TaskScope) (*record.PullRequest, error) {
	return e.store.PullRequestOfTask(ctx, tx, s.issue.Key, s.pullRequestTask())
}

// scopePullRequestRow is scopePullRequest's pull request as its row alone, among each task's rows
// (record.Store.TaskPullRequestRows): none of what it remembers of its settled heads, and a record
// PutPullRequest refuses. It is the read of a handler that writes the record back nowhere and reads
// neither its SettledHeads nor its head run's Settled (handoff, backward, signOff and the sign_off
// route's judgement, SignOffRefusal), which read the issue's row alone before tasks had pull
// requests of their own (record.Store.PullRequestRow).
func (e *Engine) scopePullRequestRow(ctx context.Context, tx pgx.Tx, s TaskScope) (*record.PullRequest, error) {
	prs, err := e.store.TaskPullRequestRows(ctx, tx, s.issue.Key)
	if err != nil {
		return nil, err
	}
	task := s.pullRequestTask()
	at := slices.IndexFunc(prs, func(pr record.PullRequest) bool { return pr.Task == task })
	if at < 0 {
		return nil, nil
	}
	return &prs[at], nil
}

// pullRequestTask is the task a pull request of s's task names (record.PullRequest.Task), which
// record.Store.PullRequestOfTask reads by: s's task, and "" for a run with no plan rows, whose row
// is the issue's own. The one task of a plan of one holds the issue's branch
// (record.StoredPlan.TaskOfBranch), so each of them reads the issue's pull request.
func (s TaskScope) pullRequestTask() string {
	if s.plan == nil {
		return ""
	}
	return s.walk.Task
}

// PromotedScope is the scope a re-admitted tree's promotion starts role on (admit's
// startMidPhaseMembers): the scope of the task whose step role works among the steps that take
// work (OpenStepsOf, the first in task id order, as the promotion takes each role once), else the
// plan's task that merges. The promotion starts the role (StartPromotedWorker) on it, and
// admission's repair of a slot whose worker has no task
// sends that worker its owed entry on it (admit's resumeSlottedWorkers, SendOwedEntry). A run with
// no plan rows is its issue.
func (e *Engine) PromotedScope(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role) (TaskScope, error) {
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil || stored == nil {
		return noPlanScope(issue), err
	}
	open := OpenStepsOf(issue)
	if at := slices.IndexFunc(open, func(step record.RunningStep) bool { return step.Role == role }); at >= 0 {
		if s, ok := scopeOn(issue, stored, open[at].Task); ok {
			return s, nil
		}
	}
	return mergingScopeOn(issue, stored)
}

// putScope is the one writer of the issue a step handler acts on: it writes the issue s's copy
// was read from where its tasks put it, and answers the issue as written. A run with no plan rows
// is written as given. A run with plan rows stands where its tasks put it (derivedStanding, over
// the plan read again in tx, which holds every write of s's task the caller made before), whatever
// the plan's count of tasks: a root that waits on a person before its first step stands in
// awaiting_person over the admitted its tasks derive, a parent that waits on its open Dispatch
// children stands in awaiting_children over the phase of the start it holds, and a hold the release
// before wrote on the issue alone beside s's running task stands (heldBefore). Every writer that
// holds or stops s's task sets that state on s's walk before it calls, so no other hold of the copy
// outlives the derivation.
//
// Where the issue stands where s's copy stands, which is every write of an issue whose plan holds
// one task, the caller's own status and run mark are written as given; where its tasks put it
// elsewhere, it takes the Dispatch status of that phase where it has one and the issue shows
// another, and the run's mark (record.Issue.TakenBack) where that phase carries a run. s's copy
// keeps standing where its task stands, takes the status and the mark the write gave the issue,
// and its plan is the one read.
func (e *Engine) putScope(ctx context.Context, tx pgx.Tx, s *TaskScope) (record.Issue, error) {
	at, hold, stored, err := e.tasksStanding(ctx, tx, *s)
	if err != nil {
		return record.Issue{}, err
	}
	return e.putStanding(ctx, tx, s, at, hold, stored)
}

// putStanding is putScope's write of the issue once its standing is read (tasksStanding): at and
// hold where its tasks put it, and stored the plan they were read from. A caller that writes a
// status of its own from that standing before the write (arrive) reads it once and hands it here,
// so the write reads the plan no second time.
func (e *Engine) putStanding(ctx context.Context, tx pgx.Tx, s *TaskScope, at phase.Phase, hold *record.Hold, stored *record.StoredPlan) (record.Issue, error) {
	written := s.issue
	written.ViewTask = ""
	if s.plan == nil {
		return written, e.store.PutIssue(ctx, tx, written)
	}
	written.Phase, written.Hold = at, hold
	if written.Phase != s.issue.Phase {
		if status := PhaseStatus(written.Phase); status != "" && status != written.Status {
			if err := e.status(ctx, tx, written, status, ""); err != nil {
				return record.Issue{}, err
			}
			written.Status = status
		}
		if written.CarriesRun() {
			written.TakenBack = true
		}
	}
	if err := e.store.PutIssue(ctx, tx, written); err != nil {
		return record.Issue{}, err
	}
	s.issue.Status, s.issue.TakenBack, s.plan = written.Status, written.TakenBack, stored
	return written, nil
}

// tasksStanding is where the issue s's copy was read from stands for its tasks as tx holds them now
// (derivedStanding, over the plan read again, which holds every write of a task the caller made
// before), with that plan: the phase and the hold putScope writes it in. A run with no plan rows
// stands where its copy does, with no plan. The return out of awaiting_children
// (ReturnFromChildren) and the move of a task (arrive) read it before their write, for the one
// status of the phase its tasks put the issue in.
func (e *Engine) tasksStanding(ctx context.Context, tx pgx.Tx, s TaskScope) (phase.Phase, *record.Hold, *record.StoredPlan, error) {
	if s.plan == nil {
		return s.issue.Phase, s.issue.Hold, nil, nil
	}
	stored, err := e.store.Plan(ctx, tx, s.issue.Key, s.issue.Generation)
	if err != nil {
		return "", nil, nil, err
	}
	if stored == nil {
		return "", nil, nil, fmt.Errorf("put %s at generation %d: its plan rows are gone", s.issue.Key, s.issue.Generation)
	}
	at, hold := tasksStandingOn(s, stored)
	return at, hold, stored, nil
}

// tasksStandingOn is tasksStanding on stored, the plan of s's run, which is not nil and which the
// caller read after its last write of a task (awaitChildren, on the plan heldWait read), so no plan
// is read again.
func tasksStandingOn(s TaskScope, stored *record.StoredPlan) (phase.Phase, *record.Hold) {
	return derivedStanding(s.issue, walksOf(s.issue.Key, stored), heldBefore(s))
}

// derivedStanding is where an issue standing as issue stands for its tasks, the walk of each
// (issuePhaseOfTasks), with four readings of the issue's own standing kept over it: a root that
// waits on a person before its first step stands in awaiting_person over admitted; a merged issue
// whose close waits stands in verifying over the done of its tasks, the task that merges done at
// its merge (enterVerifying), since issuePhaseOfTasks reads no wait after the last task's end; a
// parent that waits on its open Dispatch children stands in awaiting_children, whatever phase its
// other tasks stand at, where a running task stands at the start the wait holds of it
// (startHeldAt, awaitChildren): its own start (Walk.HeldStart) where the tasks hold starts of
// their own, which a parent of several tasks writes (waitsByTask), and otherwise the issue's
// (record.ChildrenWait.Start, runsAt), which a plan of one task keeps alone; and, where keepsHold
// says issue's hold is one the release before wrote on the issue alone beside its running task
// (heldBefore, heldBeforeOver), that hold stands where the tasks derive none and put the issue in
// the phase it is from.
//
// The wait is kept where any running task stands at its start, not only where that start is the
// phase the tasks derive, the first of them in today's order: a parent of several tasks waits
// holding the start of the task the child holds, which can stand after another task's. A task's
// own start is read whatever the copy issue is, which stands where the task it was read for
// stands: a write of another task while the parent waits keeps the parent in awaiting_children.
// Of a plan of one task the running task is the one the issue derives, so its wait is kept exactly
// where its start is that phase.
func derivedStanding(issue record.Issue, tasks []Walk, keepsHold bool) (phase.Phase, *record.Hold) {
	at, hold := issuePhaseOfTasks(tasks)
	switch {
	case at == phase.Admitted && issue.Phase == phase.AwaitingPerson:
		return issue.Phase, nil
	case at == phase.Done && issue.Phase == phase.Verifying:
		return issue.Phase, nil
	case startHeldAt(tasks):
		return phase.AwaitingChildren, nil
	case issue.Phase == phase.AwaitingChildren && issue.ChildrenWait != nil && runsAt(tasks, issue.ChildrenWait.Start):
		return issue.Phase, nil
	case keepsHold && hold == nil && issue.Phase == phase.Held && issue.Hold != nil && issue.Hold.From == at:
		return issue.Phase, issue.Hold
	}
	return at, hold
}

// startHeldAt says whether a task of tasks runs at the start that its issue's wait on children
// holds of it (Walk.HeldStart): its state is running, and its place stands in the phase of that
// start, where the move into awaiting_children put it (awaitChildren).
func startHeldAt(tasks []Walk) bool {
	return slices.ContainsFunc(tasks, func(w Walk) bool {
		at, _ := taskStanding(w)
		return w.State == record.TaskRunning && w.HeldStart.Start != "" && w.HeldStart.Start == at
	})
}

// runsAt says whether a task of tasks runs at the phase p: its state is running, and its place
// stands in p (taskStanding). A running task leaves its issue no hold (issuePhaseOfTasks).
func runsAt(tasks []Walk, p phase.Phase) bool {
	return slices.ContainsFunc(tasks, func(w Walk) bool {
		at, _ := taskStanding(w)
		return w.State == record.TaskRunning && at == p
	})
}

// heldBefore says whether s's copy holds a hold the release before wrote on the issue alone beside
// s's task, which the store holds running (scopeStanding's first reading): s's task runs, and the
// copy is held from that task's own phase. A hold of s's task itself holds or stops the task
// (record.Store.HoldTask, StopTask), and its writer sets that state on s's walk, so a stop of one
// task holds the issue only where no other task runs.
func heldBefore(s TaskScope) bool {
	at, _ := taskStanding(s.walk)
	return s.walk.State == record.TaskRunning && s.issue.Phase == phase.Held && s.issue.Hold != nil && s.issue.Hold.From == at
}

// heldBeforeOver says whether a hold of an issue whose tasks are tasks can be one the release
// before wrote on the issue alone, for a write of the issue itself (WriteIssue), which holds no
// task of its own: a task runs, and no task is held or stopped, so the phase the hold is from is a
// running task's.
func heldBeforeOver(tasks []Walk) bool {
	running := false
	for _, w := range tasks {
		switch w.State {
		case record.TaskHeld, record.TaskStopped:
			return false
		case record.TaskRunning:
			running = true
		}
	}
	return running
}

// holdTask holds s's task at its place for reason (record.Store.HoldTask), for a run with plan
// rows whatever the plan's count of tasks, and sets that state on s's walk, which putScope's
// derivation reads: every hold of a step is written on its task row, so the issue's hold is derived
// from its tasks. A run with no plan rows has no task row to hold.
func (e *Engine) holdTask(ctx context.Context, tx pgx.Tx, s *TaskScope, reason record.HoldReason) error {
	if !s.walk.Stored {
		return nil
	}
	if err := e.store.HoldTask(ctx, tx, s.issue.Key, s.issue.Generation, s.walk.Task, reason); err != nil {
		return err
	}
	s.walk.State, s.walk.HoldReason = record.TaskHeld, reason
	return nil
}

// releaseTask writes s's task running again at its place with no hold reason
// (record.Store.ReleaseTask) where it is held, and sets that state on s's walk: the scope's release
// of its own held task, which the retry of a held step makes before it writes the issue
// (retryPhase), so a retry releases the task it is of and no other. A task that is not held, and a
// run with no plan rows, have nothing to release. The writes that end an issue's hold with no task
// of their own release each held task of the issue (ReleaseHeldTasks).
func (e *Engine) releaseTask(ctx context.Context, tx pgx.Tx, s *TaskScope) error {
	if !s.walk.Stored || s.walk.State != record.TaskHeld {
		return nil
	}
	if err := e.store.ReleaseTask(ctx, tx, s.issue.Key, s.issue.Generation, s.walk.Task); err != nil {
		return err
	}
	s.walk.State, s.walk.HoldReason = record.TaskRunning, ""
	return nil
}
