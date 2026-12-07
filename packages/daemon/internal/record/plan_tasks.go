package record

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/plan"
)

// AssignTaskBranch gives task of the plan of issue at generation its GitHub branch and answers it:
// the branch its row holds already, else the first name the generation has not given, in this
// order: the issue's own branch (claim.IssueBranch), then each give of the task's slug
// (claim.TaskBranchOfGive over plan.TaskSlug), legion/<issue>.<slug> first. GitHub keeps a branch
// and its commits after the task that held it was stopped and a later version removed it, so a
// name is given where the generation gave it (plan_branches, which neither DeleteTasks nor
// DeletePlan deletes) and where another task of the generation holds it (BranchOf): a task that a
// release before this one started works on the issue's own branch with no branch on its row, so
// the issue's branch counts as given while such a task stands. So two tasks never share one name,
// a task that starts after the first task to start was removed does not take the issue's branch,
// and a removed id that comes back takes a later give of its slug.
//
// One case is different, so that a plan of one task goes on on the issue's branch: where the plan
// holds this task alone and the generation gave each name it gave to the one task of a plan of one
// (plan_branches.one_task), the names the generation gave are not counted, and the task takes the
// issue's branch again. That is the one task a later version of a plan of one task gives in place
// of its stopped task, which goes on on the issue's branch and its pull request, as the task before
// it did. Once the generation gave a name to a task of a plan of several, no name is given twice in
// it, whatever its plan holds later.
//
// The name is written on the task's row and among the names the generation gave, with whether the
// plan held the task alone. The generation's task rows are locked first, so two transactions that
// start two tasks of the issue at one time give their names one after the other. A task the plan
// does not hold is refused, naming it.
func (s *Postgres) AssignTaskBranch(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string) (string, error) {
	describe := fmt.Sprintf("give task %s of %s at generation %d its branch", task, issue, generation)
	rows, err := tx.Query(ctx, `select task, branch, state from plan_tasks where issue = $1 and generation = $2
		order by task for update`, issue, int64(generation))
	if err != nil {
		return "", fmt.Errorf("%s: %w", describe, err)
	}
	type taskRow struct {
		task, branch string
		state        TaskState
	}
	tasks, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (taskRow, error) {
		var r taskRow
		return r, row.Scan(&r.task, &r.branch, &r.state)
	})
	if err != nil {
		return "", fmt.Errorf("%s: %w", describe, err)
	}
	given := map[string]bool{}
	held := false
	for _, r := range tasks {
		switch {
		case r.task == task && r.branch != "":
			return r.branch, nil
		case r.task == task:
			held = true
		case r.state != TaskWaiting || r.branch != "":
			given[PlanTask{Branch: r.branch}.BranchOf(issue)] = true
		}
	}
	if !held {
		return "", fmt.Errorf("%s: the plan holds no such task", describe)
	}
	names, err := tx.Query(ctx, `select branch, one_task from plan_branches where issue = $1 and generation = $2`, issue, int64(generation))
	if err != nil {
		return "", fmt.Errorf("%s: %w", describe, err)
	}
	type nameRow struct {
		branch  string
		oneTask bool
	}
	gave, err := pgx.CollectRows(names, func(row pgx.CollectableRow) (nameRow, error) {
		var r nameRow
		return r, row.Scan(&r.branch, &r.oneTask)
	})
	if err != nil {
		return "", fmt.Errorf("%s: %w", describe, err)
	}
	alone := len(tasks) == 1
	if !alone || slices.ContainsFunc(gave, func(r nameRow) bool { return !r.oneTask }) {
		for _, r := range gave {
			given[r.branch] = true
		}
	}
	branch, slug := claim.IssueBranch(issue), plan.TaskSlug(task)
	for give := 1; given[branch]; give++ {
		branch = claim.TaskBranchOfGive(issue, slug, give)
	}
	// The one name the generation can give again is the issue's branch, to the task a plan of one
	// holds alone, so that name keeps its first row.
	if _, err := tx.Exec(ctx, `insert into plan_branches (issue, generation, branch, one_task) values ($1, $2, $3, $4)
		on conflict (issue, generation, branch) do nothing`, issue, int64(generation), branch, alone); err != nil {
		return "", fmt.Errorf("%s: %w", describe, err)
	}
	if _, err := tx.Exec(ctx, `update plan_tasks set branch = $4 where issue = $1 and generation = $2 and task = $3`,
		issue, int64(generation), task, branch); err != nil {
		return "", fmt.Errorf("%s: %w", describe, err)
	}
	noteRecordWrite(ctx)
	return branch, nil
}

// SetJoinConflicts writes needs as the needs of task of the plan of issue at generation whose merge
// into the task's branch GitHub refused as a conflict, in place of what the row held: each
// task_branch row of the task joins its needs again, so the newest join is the one its first step
// repairs. A task the plan does not hold is refused, naming it.
func (s *Postgres) SetJoinConflicts(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, needs []string) error {
	describe := fmt.Sprintf("write the needs whose join conflicted of task %s of %s at generation %d", task, issue, generation)
	if needs == nil {
		needs = []string{}
	}
	tag, err := tx.Exec(ctx, `update plan_tasks set join_conflicts = $4 where issue = $1 and generation = $2 and task = $3`,
		issue, int64(generation), task, needs)
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s: the plan holds no such task", describe)
	}
	noteRecordWrite(ctx)
	return nil
}

// HoldTask writes task of the plan of issue at generation held for reason, at the place it stands:
// "" for the failed claim of the agent at its running step, HoldEscalated where its owner escalated
// that hold, and HoldForChildren where the task waits before its retro for the issues beneath its
// issue. A held task takes the new reason, as the failed claim its owner escalates does. The reason
// of a stop is StopTask's, and any other reason, a task that is not running or held, and a task the
// plan does not hold are refused, naming it.
func (s *Postgres) HoldTask(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, reason HoldReason) error {
	describe := fmt.Sprintf("hold task %s of %s at generation %d for %q", task, issue, generation, reason)
	switch reason {
	case "", HoldEscalated, HoldForChildren:
	case HoldTaskStopped:
		return fmt.Errorf("%s: a stop is StopTask's, which records why", describe)
	default:
		return fmt.Errorf("%s: a task is held for no such reason", describe)
	}
	tag, err := tx.Exec(ctx, `update plan_tasks set state = 'held', hold_reason = $4
		where issue = $1 and generation = $2 and task = $3 and state in ('running', 'held')`, issue, int64(generation), task, string(reason))
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s: the plan holds no such task that is running or held", describe)
	}
	noteRecordWrite(ctx)
	return nil
}

// ReleaseTask writes the held task of the plan of issue at generation running at the place it
// stands, with no hold reason: the end of its hold, which moves it nowhere. A task that is not
// held, and a task the plan does not hold, are refused, naming it.
func (s *Postgres) ReleaseTask(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string) error {
	describe := fmt.Sprintf("release task %s of %s at generation %d", task, issue, generation)
	tag, err := tx.Exec(ctx, `update plan_tasks set state = 'running', hold_reason = ''
		where issue = $1 and generation = $2 and task = $3 and state = 'held'`, issue, int64(generation), task)
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s: the plan holds no such task that is held", describe)
	}
	noteRecordWrite(ctx)
	return nil
}

// SetStepWait writes what the step at the place of the running task of the plan of issue at
// generation waits for, since at: StepWaitAgent with the moment its wait began, and StepWaitNone
// with a nil at, which ends a wait. A step that waits is one whose start was not delivered, which
// only a running task's place holds, and a later wait takes its own moment. A wait with no moment,
// no wait with one, a wait of no kind, a task that is not running and a task the plan does not hold
// are refused, naming it.
func (s *Postgres) SetStepWait(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, wait StepWait, at *time.Time) error {
	describe := fmt.Sprintf("write what the step of task %s of %s at generation %d waits for, %q", task, issue, generation, wait)
	switch {
	case wait != StepWaitNone && wait != StepWaitAgent:
		return fmt.Errorf("%s: a step waits for no such thing", describe)
	case (wait == StepWaitNone) != (at == nil):
		return fmt.Errorf("%s: a wait names the moment it began, and no wait names one", describe)
	}
	tag, err := tx.Exec(ctx, `update plan_tasks set step_wait = $4, step_wait_since = $5
		where issue = $1 and generation = $2 and task = $3 and state = 'running'`, issue, int64(generation), task, string(wait), at)
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s: the plan holds no such task that is running", describe)
	}
	noteRecordWrite(ctx)
	return nil
}

// KeepWaitedStart writes start as what the start of the step at the place of the running task of
// the plan of issue at generation kept for after the wait of that step for its agent
// (PlanTask.WaitedStart), in place of what the row kept: the workflow's Engine.start writes it in
// the transaction that finds the step waiting, after its wait (SetStepWait), so the start after the
// wait raises the entry and tells the task that start would have. Every move and every stop of the
// task clears it (MoveTask, StopTask), and a carry that carries its run copies it (CarryPlan). A
// task that is not running, whose step does not wait for its agent, or that the plan does not hold
// is refused, naming it.
func (s *Postgres) KeepWaitedStart(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, start WaitedStart) error {
	describe := fmt.Sprintf("keep the start of the step of task %s of %s at generation %d for after its wait", task, issue, generation)
	tag, err := tx.Exec(ctx, `update plan_tasks set step_wait_from = $4, start_report = $5, start_reason = $6, start_task = $7, start_moved_back = $8,
		start_readmission = $9
		where issue = $1 and generation = $2 and task = $3 and state = 'running' and step_wait = 'agent'`,
		issue, int64(generation), task, string(start.StepWaitFrom), start.StartReport, start.StartReason, start.StartTask, start.StartMovedBack,
		readmissionColumn(start.Readmission))
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s: the plan holds no such task that is running with a step that waits for its agent", describe)
	}
	noteRecordWrite(ctx)
	return nil
}

// SetStartReadmission writes r as the person's re-admission the next start of task of the plan of
// issue at generation names (PlanTask.WaitedStart.Readmission), where the task waits at no act for
// that start: a person's todo on a held root that leaves a stopped task waiting for its first step,
// or for the tasks it needs, writes it (workflow's waitAtNoAct), so the start of that step, which
// admission or a need's completion makes on a later fact (workflow's startReady), names it too.
// The task's arrival at that step clears it (MoveTask), and a nil r
// writes none. A task that is not waiting at no act, or that the plan does not hold, is refused,
// naming it.
func (s *Postgres) SetStartReadmission(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, r *Readmission) error {
	describe := fmt.Sprintf("keep the re-admission of the next start of task %s of %s at generation %d", task, issue, generation)
	tag, err := tx.Exec(ctx, `update plan_tasks set start_readmission = $4
		where issue = $1 and generation = $2 and task = $3 and state = 'waiting' and running_kind = ''`,
		issue, int64(generation), task, readmissionColumn(r))
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s: the plan holds no such task that waits at no act", describe)
	}
	noteRecordWrite(ctx)
	return nil
}

// SetHeldStart writes start as the start of task of the plan of issue at generation that the open
// Dispatch children of its issue hold (PlanTask.HeldStart), in place of what the task held: the
// move into awaiting_children writes it on a task of a plan of several, which stands running at the
// place of that start, and the return out of awaiting_children clears it with the zero HeldStart as
// it sends it (workflow's awaitChildren and ReturnFromChildren). A start holds its phase, one
// OpenChildHolds accepts, its task and its reason, and the zero HeldStart none of them. A start
// that is neither, a start on a task that is not running, and a task the plan does not hold are
// refused, naming it; the zero HeldStart clears the start of a task in any state.
func (s *Postgres) SetHeldStart(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, start HeldStart) error {
	describe := fmt.Sprintf("write the held start %q of task %s of %s at generation %d", start.Start, task, issue, generation)
	held := start != HeldStart{}
	if held && (!OpenChildHolds(start.Start) || start.Task == "" || start.Reason == "") {
		return fmt.Errorf("%s: a held start is of planning through accepting or of step, with its task and its reason; this one has a task of %d bytes and reason %q",
			describe, len(start.Task), start.Reason)
	}
	tag, err := tx.Exec(ctx, `update plan_tasks set children_wait_start = $4, children_wait_task = $5, children_wait_reason = $6,
		children_wait_readmission = $8
		where issue = $1 and generation = $2 and task = $3 and (not $7 or state = 'running')`,
		issue, int64(generation), task, string(start.Start), start.Task, start.Reason, held, readmissionColumn(start.Readmission))
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if tag.RowsAffected() == 0 {
		if held {
			return fmt.Errorf("%s: the plan holds no such task that is running", describe)
		}
		return fmt.Errorf("%s: the plan holds no such task", describe)
	}
	noteRecordWrite(ctx)
	return nil
}
