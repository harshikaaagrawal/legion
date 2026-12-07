package api

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
)

// completionPosition is where issue key stands as the completion route reads it, in one repeatable-read
// snapshot: the issue record, its tree's generation (the root's) and whether the tree lingers, the
// task of its plan whose step completes (completingTask; "" for an issue with no plan rows at its
// generation, which walks today's line), its pass — that task's count of returns to an earlier
// step, which an issue with no plan rows keeps on its implementer's phases row
// (record.ImplementerCounts), which tells each implementing, testing, and reviewing pass from the
// last — the place the task stands at (record.PlanTask.Place) and the task's steps, the issue's
// phases rows, its pull request record, nil while none is recorded — the completion route judges
// the head a completion names against it, and the owed route reads it in merging, where a merged
// pull request is what finishes the phase (record.MergedInMerging), and for the merge forward that
// holds the asking role (record.MergeForwardHolds) — the production check at the requested opening,
// nil if no opening is requested or none is recorded there, and, where an opening is requested or
// the issue is done, the newest open check, which only a refusal's text reads (checkReport,
// doneNotServed). The snapshot also holds the newest run with a retro opened after
// the issue's close (record.RunRetro.AfterClose), open or ended, nil if none. Each route reads a
// role's row where the task stands (roleRow).
//
// Of a plan of any count of tasks, one among them, the position is the completing task's: task is
// its id, the pass is that task's, its place, its steps and whether it merges are that task's, the
// pull request is that task's own row among the issue's rows (record.Store.TaskPullRequestRows),
// which for the one task of a plan of one is the issue's merge pull request, and branch its branch
// (record.PlanTask.BranchOf), and taskState its state. Of a plan of several tasks, issue stands
// where the issue stands for that task alone (record.StandingOfTask); of a plan of one task, issue
// is the issue itself, as before tasks. recorded is the issue itself whatever its plan, the record
// a refusal about the issue reads (the done issue's, CHECK_LOOK_NOT_SERVED). noStep says the
// completion is of no task of the plan, and of no phase of it. Of an issue with no plan rows, task
// and taskState are "", branch the issue's own and the pull request the issue's own row, as before
// tasks.
type completionPosition struct {
	issue           *record.Issue
	recorded        *record.Issue
	taskState       record.TaskState
	treeGeneration  uint64
	lingers         bool
	task            string
	noStep          bool
	branch          string
	pass            int
	at              record.TaskPlace
	steps           []record.PlanStep
	merges          bool
	rows            []record.PhaseRow
	pullRequest     *record.PullRequest
	check           *record.ProductionCheck
	newestOpenCheck *record.ProductionCheck
	retro           *record.RunRetro
}

// roleRow is role's row where the task stands (record.PhaseRowAt, on the task's place, its steps
// and the phase the issue stands in for that task, by the rule of record.RoleRowAt). The routes
// read from it the phase entry the role's current phase is on (record.PhaseRow.Entry, 0 on a row
// no start has stamped) and whether the start that raised it moved the issue back
// (record.PhaseRow.EntryMovedBack), whether the row records its completion of that phase
// (record.PhaseRow.Completed, which the owed route reads and the completion route does not), and,
// of the implementer's row, the handoff record it last named for a file-backed phase
// (record.PhaseRow.LastHandoff). p holds an issue.
func (p completionPosition) roleRow(role claim.Role) record.PhaseRow {
	return record.PhaseRowAt(p.rows, role, p.task, p.at, p.steps, p.merges, record.StandsAt(*p.issue))
}

// handoffPosition reads the completing claim's task and, if named, the production check
// opened at checkOpenedAt. An unrecorded issue is a position with no issue and no error.
func (s *server) handoffPosition(ctx context.Context, key string, completing claim.Token, checkOpenedAt *time.Time) (completionPosition, error) {
	var position completionPosition
	err := store.TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead}, func(ctx context.Context, tx pgx.Tx) error {
		issue, err := s.records.Issue(ctx, tx, key)
		if err != nil || issue == nil {
			return err
		}
		root := issue
		if !claim.IsTreeRoot(issue.Key, issue.Tree) {
			if root, err = s.records.Issue(ctx, tx, issue.Tree); err != nil {
				return err
			}
			if root == nil {
				return fmt.Errorf("the tree root %s of %s is not recorded", issue.Tree, issue.Key)
			}
		}
		rows, err := s.records.Phases(ctx, tx, key)
		if err != nil {
			return err
		}
		stored, err := s.records.Plan(ctx, tx, key, issue.Generation)
		if err != nil {
			return err
		}
		pos := completionPosition{issue: issue, recorded: issue, treeGeneration: root.TreeRun(), lingers: root.Lingers(), branch: claim.IssueBranch(key),
			rows: rows}
		counts := record.ImplementerCounts(rows)
		if stored != nil {
			task, ok := completingTask(*issue, stored, rows, completing)
			if !ok {
				pos.noStep = true
			} else {
				merging, merges := stored.MergingTask()
				pos.task, pos.taskState, pos.branch, counts = task.Task, task.State, task.BranchOf(key), task.Counts
				pos.at, pos.steps, pos.merges = task.Place, stored.Steps[task.Task], merges && task.Task == merging
				// A completion of a plan of several tasks is keyed and judged where its task
				// stands, by the rule the workflow reads its copy of the issue for that task with
				// (workflow's scopeStanding, over record.StandingOfTask), on the line that task
				// walks, read from the plan as the workflow reads it (walkOfTask): a task whose
				// agent runs no step, a late report, a step that waits or a stopped task among
				// them, stands where its own place puts it. The merger's owed completion in
				// verifying reaches the workflow rather than being refused as a finished task's,
				// by the case of record.StandingOfTask that holds it. An issue whose plan holds
				// one task is keyed and judged where it stands itself, as before tasks, wherever
				// its task stands.
				if len(stored.Tasks) > 1 {
					standing := *issue
					standing.Phase, standing.Hold = record.StandingOfTask(*issue, stored, task, record.Line(stored.Steps[task.Task], pos.merges))
					pos.issue = &standing
				}
			}
		}
		pos.pass = counts.Pass
		if !pos.noStep {
			prs, err := s.records.TaskPullRequestRows(ctx, tx, key)
			if err != nil {
				return err
			}
			if at := slices.IndexFunc(prs, func(pr record.PullRequest) bool { return pr.Task == pos.task }); at >= 0 {
				pr := prs[at]
				pos.pullRequest = &pr
			}
		}
		if checkOpenedAt != nil {
			if pos.check, err = s.records.ProductionCheckAt(ctx, tx, key, *checkOpenedAt); err != nil {
				return err
			}
		}
		if checkOpenedAt != nil || issue.Phase == phase.Done {
			if pos.newestOpenCheck, err = s.records.NewestOpenProductionCheck(ctx, tx, key); err != nil {
				return err
			}
		}
		if pos.retro, err = s.records.NewestRetroAfterClose(ctx, tx, key); err != nil {
			return err
		}
		position = pos
		return nil
	})
	return position, err
}

// completingTask is the task of stored, the plan of issue's run, whose step the claim completing
// completes: the task of the running step the claim's agent works (record.Issue.StepOfAgent); for
// an agent that works none, the task of the step the latest phases row of rows that names the claim
// runs (latestStepTask), which a completion reports that arrives after its step ended or its task
// was stopped, or before its start was delivered; and for a claim that no row names a step for, the
// task that merges (record.StoredPlan.MergingTask), whose work a row raised before the plan is of.
// ok is false where none of these is a task of stored: the completion is of no step of the plan.
func completingTask(issue record.Issue, stored *record.StoredPlan, rows []record.PhaseRow, completing claim.Token) (record.PlanTask, bool) {
	_, agent, _ := completing.Cut()
	if step, running := issue.StepOfAgent(agent); running {
		return stored.TaskOf(step.Task)
	}
	id := latestStepTask(rows, completing)
	if id == "" {
		id, _ = stored.MergingTask()
	}
	return stored.TaskOf(id)
}

// latestStepTask is the task of the step the latest row of rows that names token runs
// (record.PhaseRow.StepTask), by the moment its entry was raised and then by its entry: "" where no
// row names token, and where the latest one names no step, as a row raised before the plan does.
func latestStepTask(rows []record.PhaseRow, token claim.Token) string {
	var latest *record.PhaseRow
	for at := range rows {
		row := &rows[at]
		if row.Claim == token && (latest == nil || row.EntryRaisedAt.After(latest.EntryRaisedAt) ||
			row.EntryRaisedAt.Equal(latest.EntryRaisedAt) && row.Entry > latest.Entry) {
			latest = row
		}
	}
	if latest == nil {
		return ""
	}
	return latest.StepTask
}
