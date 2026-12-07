package record

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/steprecord"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/pods"
)

// The plan of an issue is three tables (store migration 20261117034837_issue_plans): the versions
// given for it (issue_plans), the tasks of the plan (plan_tasks), each with where it stands and its
// counts of returns, and the steps of each task (plan_steps). Every row is keyed by the issue and
// its generation, and no row names an issues row, because an owner can give a plan before the
// daemon records its issue: such a plan is written at generation 0. An issue that ran before plans
// has no rows, and goes on as it did then. The count of starts of a step is not the plan's: it lives
// in step_starts alone, at the place TaskPlace.StepPlace names. Beside them, plan_branches holds
// each branch name a generation of the issue gave to one of its tasks (store migration
// 20261202072600_task_copies): AssignTaskBranch (plan_tasks.go) writes it at each name it gives and
// decides by it, a carried CarryPlan copies it, and neither DeleteTasks nor DeletePlan deletes it.
// A task's hold is a column of its row (store migration 20261204000100_task_held), and so are the
// wait of the step at its place and the reason a start of that step that waits for its agent kept
// (store migration 20261204000200_step_wait), and what else that start kept for after the wait
// (store migration 20261204000201_waited_starts).

const (
	// PlanSourceOwner is a version the issue's owner gave (register_plan), at the version of its
	// document.
	PlanSourceOwner = "owner"
	// PlanSourceDefault is the project's default steps as one task, written at the start of the
	// work of a generation no owner's plan reached, or whose experiment's group takes no plan from
	// its owner: version 0, no document and no giver. A later version an owner gives an issue of
	// that group, which changes nothing but the text of its running task default (the workflow's
	// versionRefusal), keeps this source, since the issue still runs the default steps, and names
	// its document, its version and its giver.
	PlanSourceDefault = "default"
)

// TaskState is the state of a task (PlanTask.State). A task whose issue leaves the workflow before
// the task is done is left: it keeps its place, and the reason it was stopped for where it was
// stopped, and nothing starts it again, since a todo opens a new run with rows of its own. A held
// task stands where it stood, for the reason its hold reads (PlanTask.HoldReason), until its
// release writes it running at the same place (HoldTask, ReleaseTask), a move writes its state and
// place (MoveTask), or a stop writes it stopped (StopTask), each of which ends the hold: each
// reader of a running task reads a held task as it reads a running task of a held issue.
type TaskState string

// The states of a task, each the word plan_tasks.state stores.
const (
	TaskWaiting TaskState = "waiting"
	TaskRunning TaskState = "running"
	TaskHeld    TaskState = "held"
	TaskDone    TaskState = "done"
	TaskStopped TaskState = "stopped"
	TaskLeft    TaskState = "left"
)

// RunningOrHeld says whether state is running (TaskRunning) or held (TaskHeld): a held task stands
// at its place as a running task of a held issue does, so each reader of a running task reads it as
// one.
func (state TaskState) RunningOrHeld() bool { return state == TaskRunning || state == TaskHeld }

// StepWait is what the step at a running task's place waits for before its start is delivered
// (PlanTask.StepWait): nothing, or its agent, which runs a step of another task of the issue. A step
// that waits is no running step (Issue.Running): nothing of it has started.
type StepWait string

const (
	// StepWaitNone is a step that waits for nothing.
	StepWaitNone StepWait = ""
	// StepWaitAgent is a step that waits for its agent, which runs a step of another task.
	StepWaitAgent StepWait = "agent"
)

// The kinds of act a task stands at (TaskPlace.Kind), which are the kinds the count of starts keys
// a place by (StepPlace.Kind) and a step record names: a step of the task, from place 1, and the
// task's retro and its merge, at place 0, which no plan names. Each is the word contracts gives
// the kind of a step record (steprecord). A task at no act has the kind "" at place 0.
const (
	PlaceStep  = steprecord.KindStep
	PlaceRetro = steprecord.KindRetro
	PlaceMerge = steprecord.KindMerge
)

// PlanVersion is one version of the plan of an issue at one generation. The highest version of a
// generation is the plan in force. An owner's version is the version of its document (ArtifactID)
// it gave; a default plan has version 0, no document and no giver, and a later version of it an
// owner gave (PlanSourceDefault) names all three. GivenBy is the claim token of the giver the
// store added last, and GivenAt the time of that giver's first give of the version.
// A give by an owner the version names already, as GivenBy or among EarlierGivers, changes nothing
// (AddPlanGiver), so an earlier giver that gives the version again stays an earlier giver: GivenBy
// is not always the owner that gave the version last, nor GivenAt the time of its last give.
// EarlierGivers is each other owner the store added as a giver of the same version at the same
// generation before GivenBy (store migration 20261124033010_plan_earlier_givers), nil for none: a
// version's givers are a set, and an owner's give of a version in force that names another giver
// adds that owner (AddPlanGiver). A version is its owners' while one of its givers is an architect
// of the issue's tree (GivenByOwner).
type PlanVersion struct {
	Issue         string
	Generation    uint64
	Version       int
	ArtifactID    string
	Source        string
	GivenBy       claim.Token
	GivenAt       time.Time
	EarlierGivers []claim.Token
}

// Givers is every owner that gave v, the giver the store added last (GivenBy) first, and none for a
// default plan.
func (v PlanVersion) Givers() []claim.Token {
	if v.GivenBy == "" {
		return v.EarlierGivers
	}
	return slices.Concat([]claim.Token{v.GivenBy}, v.EarlierGivers)
}

// GivenByOwner says whether a giver of version (PlanVersion.Givers) is an architect of issue's tree
// now, as store reads the tree (ArchitectOfTree): the one rule by which a version is its owners'.
// A default plan has no giver and is nobody's. Each reader of an owner's plans judges by it through
// the store its caller hands (GivenByEarlierOwners, OwnersNewestPlan, PlansOfEarlierOwners,
// PlansOfOwners), so the workflow, which hands its own store, judges a give of a plan and the first
// step of a run by the one tree the routes read too.
func GivenByOwner(ctx context.Context, store Store, tx pgx.Tx, version PlanVersion, issue Issue) (bool, error) {
	for _, giver := range version.Givers() {
		owner, err := ArchitectOfTree(ctx, store, tx, giver, issue)
		if err != nil || owner {
			return owner, err
		}
	}
	return false, nil
}

// GivenByEarlierOwners says whether version, the plan in force of a generation of issue, is one
// that only earlier owners gave: an owner's version (PlanSourceOwner) of which no giver is an
// architect of issue's tree now (GivenByOwner). The owner of an issue changes where an orphan is
// admitted again as a root of its own and where an adoption moves a member to another tree, and a
// version that only earlier owners gave is not the new owner's to run: the issue's first step
// passes it over (PlansOfEarlierOwners, workflow's passOverEarlierOwners), so a give of a plan
// before that step is judged as though the version were gone (workflow's versionRefusal), and a
// plan given at generation 0 still waits there while the issue's own generation holds only such a
// version (workflow's waitsAtZero).
func GivenByEarlierOwners(ctx context.Context, store Store, tx pgx.Tx, version PlanVersion, issue Issue) (bool, error) {
	if version.Source != PlanSourceOwner {
		return false, nil
	}
	owners, err := GivenByOwner(ctx, store, tx, version, issue)
	return !owners && err == nil, err
}

// TaskPlace is where a task stands: at a step (PlaceStep, Position from 1), at its retro or its
// merge (Position 0), or at no act (Kind "", Position 0).
type TaskPlace struct {
	Kind     string
	Position int
}

// StepPlace is the place task stands at as the count of starts keys it: the start of the step
// running there raises that count (RaiseStepStarts), and its record's id names it.
func (p TaskPlace) StepPlace(task string) StepPlace {
	return StepPlace{Task: task, Kind: p.Kind, Place: p.Position}
}

// Started says whether a task standing at p has started its work: it stands at a step, its retro
// or its merge. A task at no act has not: it waits there for its first step, and a stop keeps it
// there (StopTask keeps the place), so a task stopped at no act is one whose work never ran.
func (p TaskPlace) Started() bool {
	return p != TaskPlace{}
}

// Rank orders the places of one task's line: no act first, then each step by its place, then the
// retro, then the merge. A move back goes to a place of a lower rank, and a step that ran stands
// at a lower rank than the place the task stands at, whatever phase each runs as: every step of a
// role the deployment defines runs as step, so only the place tells two of them apart.
func (p TaskPlace) Rank() int {
	switch p.Kind {
	case PlaceStep:
		return p.Position
	case PlaceRetro:
		return math.MaxInt - 1
	case PlaceMerge:
		return math.MaxInt
	}
	return 0
}

// nearest folds the places of a role seen in line order into the one nearest the place whose Rank
// is rank: the latest at or before it, else the first after it; ok is false while it has seen
// none. A role can stand at two places of a task, and the one a reader with no run to go by means
// is the one the task stands at or left last, or, before the first, the first: the place of the
// role's row where the task stands.
type nearest struct {
	rank  int
	place TaskPlace
	ok    bool
}

// see folds place, the next in line order, into n.
func (n *nearest) see(place TaskPlace) {
	if !n.ok || place.Rank() <= n.rank {
		n.place, n.ok = place, true
	}
}

// valid says whether p is a place a task can stand at.
func (p TaskPlace) valid() bool {
	switch p.Kind {
	case PlaceStep:
		return p.Position >= 1
	case "", PlaceRetro, PlaceMerge:
		return p.Position == 0
	}
	return false
}

// ReturnCounts are the counts of returns of one task, which an issue with no plan rows keeps on its
// implementer's phases row (PhaseRow's Pass, Rounds, ConflictRounds, BackwardMoves and CapTold, each
// documented there). BackwardMoves is nil where no move back was counted.
type ReturnCounts struct {
	Pass, Rounds, ConflictRounds int
	BackwardMoves                map[string]int
	CapTold                      int
}

// PlanTask is one task of a plan. PlanVersion is the version that wrote its text; BlockText, Needs,
// PartOf, ParentRef, OwnerRole, Merges and StepsByDefault are what that version's block says.
// State, StoppedReason, HoldReason, Place and Counts are where the task stands, which the walk
// writes (MoveTask, StopTask, PutReturnCounts), and a hold and its release (HoldTask, ReleaseTask):
// HoldReason is why a held task is held, "" for one whose agent's claim failed and for every task
// that is not held. Branch is the GitHub branch the task works on, "" until its first start gives
// it one (AssignTaskBranch), and JoinConflicts is the id of each need whose merge into that branch
// GitHub refused as a conflict (SetJoinConflicts). Needs and JoinConflicts are nil where they hold
// none. HeldStart is the start of the task that the open Dispatch children of its issue hold, where
// the plan holds several tasks (SetHeldStart), and the zero HeldStart for every other task.
// StepWait and StepWaitSince are what the step at a running task's place waits for and since when,
// StepWaitNone and nil where it waits for nothing (SetStepWait); a move and a stop of the task end
// its wait. WaitedStart is what the start that found that step waiting for its agent kept for the
// start after the wait (KeepWaitedStart), the zero WaitedStart where no start kept one and after
// any later move or stop.
type PlanTask struct {
	Issue       string
	Generation  uint64
	Task        string
	PlanVersion int
	BlockText   string
	Needs       []string
	PartOf      string
	// ParentRef is the block's `parent` whole, as the version gave it (plan.Task.ParentRef), "" for
	// none: a later version that changes it for a running task is refused (plan.RunningChange).
	ParentRef string
	OwnerRole string
	Merges    bool
	// StepsByDefault says that the block names no step, so the task's steps (PlanStep) are the
	// default steps it runs (plan.StepsOf), not steps its block names: a later version is compared
	// with the block as it was given, which names none (plan.ChangedTasks).
	StepsByDefault bool
	State          TaskState
	StoppedReason  string
	Place          TaskPlace
	Counts         ReturnCounts
	Branch         string
	JoinConflicts  []string
	HoldReason     HoldReason
	HeldStart      HeldStart
	StepWait       StepWait
	StepWaitSince  *time.Time
	WaitedStart
}

// WaitedStart is what the start of the step at a running task's place keeps on the task's row when
// it finds that step waiting for its agent (KeepWaitedStart, store migration
// 20261204000201_waited_starts), so that the start after the wait, once the agent is free (the
// workflow's hand-on), raises the entry and tells the task that start would have, had the step
// waited for nothing. StepWaitFrom is the phase the start moved the issue from, which its entry
// names (PhaseRow.EntryFrom), and StartMovedBack whether that move was a move back
// (PhaseRow.EntryMovedBack). StartReport is what the start tells between where the work stands and
// its reason: the report of the step before it and the task's pull request, as the move read them;
// StartReason is the start's reason, a move back's or a restart's (store migration
// 20261204000200_step_wait); and StartTask is a task the start tells as written in place of one
// composed, the task the return out of awaiting_children hands its start. Readmission is the
// person's re-admission the start names (SuperviseRequest.Readmission, plan_tasks.start_readmission),
// kept so the start after the wait names it too; it is also what the
// first start of a task a person's todo on its held root left waiting at no act names, which the
// task's row keeps until that start (SetStartReadmission, workflow's waitAtNoAct and startReady).
// Each is empty, or false, or nil, where the start held none of it, and the zero WaitedStart is the
// row of every task whose step waited for nothing since its last move.
type WaitedStart struct {
	StepWaitFrom   phase.Phase
	StartReport    string
	StartReason    string
	StartTask      string
	StartMovedBack bool
	Readmission    *Readmission
}

// BranchOf is the GitHub branch task works on, for the task of the issue keyed issueKey: the branch
// its row holds, or the issue's own branch (claim.IssueBranch) where it holds none, which is the
// branch of every task of a release before tasks had branches of their own. Each reader of a task's
// branch reads it here.
func (t PlanTask) BranchOf(issueKey string) string {
	if t.Branch == "" {
		return claim.IssueBranch(issueKey)
	}
	return t.Branch
}

// PlanStep is one step of a task, at its place from 1: the role that runs it, the type of its
// role's work (plan.Type), the agent key the plan names for it ("" for none) and the name of its
// agent (Agent; plan.StoredAgentName is the one rule for a step's stored name, which AgentName
// applies).
type PlanStep struct {
	Issue      string
	Generation uint64
	Task       string
	Position   int
	Role       string
	Type       plan.Type
	AgentKey   string
	// Agent is the name of the step's agent, the last part of its claim token, which NameAgents
	// gives before the step is written and nothing else writes. A step of the key owner holds
	// none (20261128145833 named every other step a release before the column wrote).
	Agent claim.Agent
}

// PlanAgent is the agent of the step (plan.AgentOf): the agent of its key, which every step of that
// key shares in any task, or for a step with no key the agent of that step alone.
func (s PlanStep) PlanAgent() plan.Agent {
	return plan.AgentOf(s.Task, s.Position, plan.Step{Role: s.Role, Key: s.AgentKey})
}

// AgentName is the step's agent as plan.StoredAgentName names it from the step's key and stored
// name: its stored name, or none for the owner step.
func (s PlanStep) AgentName() claim.Agent {
	return plan.StoredAgentName(s.AgentKey, s.Agent)
}

// StoredPlan is the plan of an issue at one generation: the version in force, every task ordered by
// its id, and the steps of each task by its id, ordered by place. Steps is never nil.
// RetroBesideMerge is the line the generation's run walks, as its row of run_retros records it
// (RunRetro.RetroBesideMerge), and false for a run with no such row: such a run, and one whose row
// holds false, as migration 20261201090000 wrote on every row it found, walks Line.
type StoredPlan struct {
	Version          PlanVersion
	Tasks            []PlanTask
	Steps            map[string][]PlanStep
	RetroBesideMerge bool
}

// Task is the plan's one task, the task its run is on whatever that task's state: this release's
// plans hold one (plan.Supported). A plan that holds none, or more than one, is an error.
func (p *StoredPlan) Task() (PlanTask, error) {
	if len(p.Tasks) != 1 {
		return PlanTask{}, fmt.Errorf("the plan of %s at generation %d holds %d tasks, and this release walks one", p.Version.Issue, p.Version.Generation, len(p.Tasks))
	}
	return p.Tasks[0], nil
}

// TaskOf is the task of p whose id is id, and whether p holds one: a nil plan, of a generation with
// no plan rows, holds none.
func (p *StoredPlan) TaskOf(id string) (PlanTask, bool) {
	if p == nil {
		return PlanTask{}, false
	}
	at := slices.IndexFunc(p.Tasks, func(task PlanTask) bool { return task.Task == id })
	if at < 0 {
		return PlanTask{}, false
	}
	return p.Tasks[at], true
}

// MergingTask is the task of p whose work is the issue's that merges: the one task no task needs
// (plan.Sinks), whatever the plan's count of tasks, and none (false) where the plan holds no task,
// or more than one task no task needs, which plan.Supported refuses. It is the one rule by which
// the record reads the task that merges: the read of an issue's merge pull request
// (MergePullRequest), the task that takes the issue's branch before its start
// (takesIssueBranch), the merge a clear saves (clearedMerge) and the line of each task (Line),
// whose retro and merge are that task's alone (Running, and the workflow's walk of each task,
// Walk.Merges).
func (p *StoredPlan) MergingTask() (string, bool) {
	tasks := make([]plan.Task, len(p.Tasks))
	for i, row := range p.Tasks {
		tasks[i] = plan.Task{ID: row.Task, Needs: row.Needs}
	}
	if sinks := plan.Sinks(tasks); len(sinks) == 1 {
		return sinks[0], true
	}
	return "", false
}

// BaseOf returns the base of a task's pull request: the default branch for a task with no needs,
// the task that merges and a task with no step of the type implementation, the need's branch for a
// task with one need, and the task's join branch (claim.JoinBranchSuffix) for any other. A task
// the plan does not hold, or a need of the task it does not hold, is an error naming it.
func (p StoredPlan) BaseOf(issue Issue, id string) (string, error) {
	task, ok := p.TaskOf(id)
	if !ok {
		return "", fmt.Errorf("the base of task %s of %s: its plan holds no such task", id, issue.Key)
	}
	var first PlanTask
	for i, name := range task.Needs {
		need, ok := p.TaskOf(name)
		if !ok {
			return "", fmt.Errorf("the base of task %s of %s: it needs %s, which its plan holds no task of", id, issue.Key, name)
		}
		if i == 0 {
			first = need
		}
	}
	merging, _ := p.MergingTask()
	switch {
	case len(task.Needs) == 0 || id == merging || !p.implements(id):
		return issue.DefaultBranch, nil
	case len(task.Needs) == 1:
		return first.BranchOf(issue.Key), nil
	default:
		return task.BranchOf(issue.Key) + claim.JoinBranchSuffix, nil
	}
}

// implements reports whether the task has a step of type implementation.
func (p StoredPlan) implements(id string) bool {
	return slices.ContainsFunc(p.Steps[id], func(step PlanStep) bool { return step.Type == plan.TypeImplementation })
}

// HoldsStarts says whether a task of p holds the start that the open Dispatch children of its issue
// hold (PlanTask.HeldStart): the one rule by which the workflow reads a wait on children for each
// task, from the task's own start, rather than from the issue's wait alone (Issue.ChildrenWait).
// The move into awaiting_children writes a start on a task of a plan of several, and none on the
// task of a plan of one, so the wait of an issue of one task, and a wait a release before this one
// wrote, are read from the issue. A nil plan, of a generation with no plan rows, holds none.
func (p *StoredPlan) HoldsStarts() bool {
	return p != nil && slices.ContainsFunc(p.Tasks, func(task PlanTask) bool { return task.HeldStart != HeldStart{} })
}

// TaskOfBranch is the task of p whose branch branch is, for the issue keyed issueKey, and whether
// one is: the one rule by which a pull request on branch is a task's (PullRequest.Task). A task
// whose row holds branch is its task. A task whose row holds none (BranchOf reads the issue's own
// branch for it, claim.IssueBranch) holds that branch, while no task's row holds it, in two cases
// alone. It started (unstarted) on that branch; each start now gives a task its branch
// (AssignTaskBranch, which counts the issue's branch given while a started task holds none). Or
// it has not started and takes the issue's branch at its first start (takesIssueBranch). Any
// other task that has not started was given no branch, and its first start can give it another
// than the issue's, so it holds none: no pull request on the issue's branch is its own before
// then. A started task holds the branch before one that has not. In the daemon a row of a started
// task holds no branch only for that task of the release before, which ran plans of one task
// (plan.Supported); where several such started tasks hold the branch, it is no one task's, and the
// answer is none.
func (p StoredPlan) TaskOfBranch(issueKey, branch string) (string, bool) {
	if branch == "" {
		return "", false
	}
	for _, task := range p.Tasks {
		if task.Branch == branch {
			return task.Task, true
		}
	}
	if branch != claim.IssueBranch(issueKey) {
		return "", false
	}
	merging, merges := p.MergingTask()
	var started, takes string
	var starts int
	for _, task := range p.Tasks {
		if task.Branch != "" {
			continue
		}
		if !task.unstarted() {
			started, starts = task.Task, starts+1
		} else if takesIssueBranch(task, merging, merges) {
			takes = task.Task
		}
	}
	switch {
	case starts == 1:
		return started, true
	case starts > 1:
		return "", false
	}
	return takes, takes != ""
}

// takesIssueBranch says whether task, a task of a plan whose task that merges is merging (ok false
// where it holds none, StoredPlan.MergingTask), takes the issue's own branch at its first start
// before any other task can start: it is the task that merges and needs none, so it is the whole
// of the issue's work and its first start is the generation's first, which AssignTaskBranch gives
// the issue's branch. A plan whose task that merges needs another starts that other first, and
// which of its tasks starts first is not known before then.
func takesIssueBranch(task PlanTask, merging string, ok bool) bool {
	return ok && merging == task.Task && len(task.Needs) == 0
}

// unstarted says whether t has not started its work: it waits, or a stop took it before its first
// step, at no act (TaskPlace.Started).
func (t PlanTask) unstarted() bool {
	return t.State == TaskWaiting || t.State == TaskStopped && !t.Place.Started()
}

// BuiltinDeployment is the deployment of Legion's own roles of a step alone (plan.BuiltinRoles),
// read once, for a reader that judges or types steps with no deployment of its own to read.
var BuiltinDeployment = plan.Deployment{Roles: plan.BuiltinRoles()}

// NamedSteps is steps as a plan names them (plan.Step), each its role and the key of the agent it
// names: what a task's line is read from (Line), what a run's plan node and a started worker's
// task write (plan.Words) and what a later version is compared with (the workflow's heldPlan).
func NamedSteps(steps []PlanStep) []plan.Step {
	named := make([]plan.Step, len(steps))
	for i, step := range steps {
		named[i] = plan.Step{Role: step.Role, Key: step.AgentKey}
	}
	return named
}

// Block returns the task attributes stored on this row. NamedSteps reads the steps from separate rows.
func (t *PlanTask) Block() plan.Task {
	return plan.Task{
		ID:        t.Task,
		Needs:     t.Needs,
		PartOf:    t.PartOf,
		ParentRef: t.ParentRef,
		Owner:     t.OwnerRole,
		Merges:    t.Merges,
		Text:      t.BlockText,
	}
}

// Line is the line of phases a task on steps walks (plan.Line): the phase each step's role runs
// as (plan.RunsAs) in the steps' order, step for a role the deployment defines, then the retro and
// the merge where the task merges (merges: it is its plan's task that merges, MergingTask). A run
// whose row of run_retros holds retro_beside_merge false, or that has no such row, walks it to its
// end. The line of the retro beside the merge, the steps then the merge alone, is the workflow's
// (Walk.walkLine), its one reader: no reader here reads it otherwise, since PlaceOn answers the
// retro and the merge before it reads the line, and PhaseAt reads only LineSteps, which answers the
// same steps on every line of one task's steps.
func Line(steps []PlanStep, merges bool) []phase.Phase {
	return plan.Line(NamedSteps(steps), merges)
}

// LineSteps is the part of line (Line) each step runs: all of it but the merge that ends the line
// of a task that merges, and the retro just before it where the line holds one; and all of it for
// the line of a task that does not merge, which ends at its last step. So every line of one task's
// steps answers the same steps. It is the one reading of that shape, for PhaseAt and the
// workflow's walk (Walk.steps).
func LineSteps(line []phase.Phase) []phase.Phase {
	end := len(line)
	if end > 0 && line[end-1] == phase.Merging {
		end--
	}
	if end > 0 && line[end-1] == phase.Retro {
		end--
	}
	return line[:end]
}

// PhaseAt is the one mapping of where a task stands to a phase: the phase an issue whose one task
// stands at place in state, on line (Line), stands in. It is done for a task that is done or left
// the workflow before it was done (TaskLeft), whatever its place, which is the phase of an issue
// out of the workflow; the phase of the step at place, retro or merging at the task's retro or
// merge; and admitted for a task at no act, which has not started. A task stopped or held keeps
// its place, and the hold overlays this phase (Hold.From). A step place the line does not hold
// derives no phase. The workflow writes an issue's phase from it (moveTask, putScope), and
// Running reads the role of a running task's act from it.
func PhaseAt(line []phase.Phase, place TaskPlace, state TaskState) phase.Phase {
	if state == TaskDone || state == TaskLeft {
		return phase.Done
	}
	switch place.Kind {
	case PlaceRetro:
		return phase.Retro
	case PlaceMerge:
		return phase.Merging
	case PlaceStep:
		if steps := LineSteps(line); place.Position >= 1 && place.Position <= len(steps) {
			return steps[place.Position-1]
		}
		return ""
	}
	return phase.Admitted
}

// PlaceOn is where a task on line (Line) stands while its issue stands in p, PhaseAt read the
// other way round: the step of the line that runs as p, at its place from 1, or the retro or the
// merge at place 0. A phase the line does not hold has no place.
func PlaceOn(line []phase.Phase, p phase.Phase) (TaskPlace, bool) {
	switch p {
	case phase.Retro:
		return TaskPlace{Kind: PlaceRetro}, true
	case phase.Merging:
		return TaskPlace{Kind: PlaceMerge}, true
	}
	if at := slices.Index(LineSteps(line), p); at >= 0 {
		return TaskPlace{Kind: PlaceStep, Position: at + 1}, true
	}
	return TaskPlace{}, false
}

// StepAt is the row of steps, a task's steps by place from 1, at place, and whether place is a
// step steps hold: the retro, the merge and no act, which no plan names, hold none, and nor does a
// step place past the task's steps. StepRoleAt reads the role the plan names there from it, and
// the workflow's stepOfWalk the role and the type a step record names.
func StepAt(steps []PlanStep, place TaskPlace) (PlanStep, bool) {
	if place.Kind != PlaceStep || place.Position < 1 || place.Position > len(steps) {
		return PlanStep{}, false
	}
	return steps[place.Position-1], true
}

// StepRoleAt is the role the plan names for the step at place (StepAt), and none where steps hold
// no step there. It is the role roleAt reads beside PhaseAt's phase where Running reads a running
// task's act.
func StepRoleAt(steps []PlanStep, place TaskPlace) claim.Role {
	if step, ok := StepAt(steps, place); ok {
		return claim.Role(step.Role)
	}
	return ""
}

// Running is each running task of p (TaskRunning), each held task among them (TaskHeld), and where
// it stands, in the order of p's tasks, which is the order of their ids; nil where no task runs. A
// held task is read as a running one (TaskState.RunningOrHeld). Each RunningStep holds the task,
// its place and the role that works its act, by the rule an issue's own read of its running steps
// reads (roleAt, as stepOfRow reads it for RunningOf): at the phase the act runs as (PhaseAt on
// the task's Line, whose retro and merge are the task that merges' alone), with the role the plan
// names for the step there (StepRoleAt). register_plan's answer names those three, the agent an
// owner tells of a decision for the act that runs now, since the task's text carries the decision
// to every later start of the task, and the agent already at work reads no new start. A running
// task at no act, which PhaseAt reads as admitted and so as the architect's, or at a step its steps
// do not hold, is an error: no plan this release takes writes one, and no answer names a running
// task with no role.
func (p *StoredPlan) Running() ([]RunningStep, error) {
	var running []RunningStep
	merging, merges := p.MergingTask()
	for _, task := range p.Tasks {
		if !task.State.RunningOrHeld() {
			continue
		}
		var role claim.Role
		if task.Place.Started() {
			steps := p.Steps[task.Task]
			role = roleAt(PhaseAt(Line(steps, merges && task.Task == merging), task.Place, task.State), StepRoleAt(steps, task.Place))
		}
		if role == "" {
			return nil, fmt.Errorf("task %s of %s runs at %q %d, which no role of this release works", task.Task, task.Issue, task.Place.Kind, task.Place.Position)
		}
		running = append(running, RunningStep{Task: task.Task, Place: task.Place, Role: role})
	}
	return running, nil
}

// PutPlan stores version v of the plan of v.Issue at v.Generation, with the tasks it gives and the
// steps of those tasks. The same version given twice is refused, and so is a task or a step of
// another issue or generation, or a step of a task v does not give, whose step the write would
// leave beside a task that keeps its own; each refusal is made before anything is written, so the
// transaction stays usable. A task the generation holds already takes v's text and attributes and
// keeps where it stands, which the walk writes; a new task is written as given. The steps of each
// task v gives are replaced by the steps v gives it, each with the name of its agent as it is given
// (NameAgents names them before this write; PutPlan has no rule of its own).
func (s *Postgres) PutPlan(ctx context.Context, tx pgx.Tx, v PlanVersion, tasks []PlanTask, steps []PlanStep) error {
	describe := fmt.Sprintf("put version %d of the plan of %s at generation %d", v.Version, v.Issue, v.Generation)
	given := make([]string, 0, len(tasks))
	for _, task := range tasks {
		if task.Issue != v.Issue || task.Generation != v.Generation {
			return fmt.Errorf("%s: task %s is of %s at generation %d", describe, task.Task, task.Issue, task.Generation)
		}
		given = append(given, task.Task)
	}
	for _, step := range steps {
		if step.Issue != v.Issue || step.Generation != v.Generation {
			return fmt.Errorf("%s: step %d of task %s is of %s at generation %d", describe, step.Position, step.Task, step.Issue, step.Generation)
		}
		if !slices.Contains(given, step.Task) {
			return fmt.Errorf("%s: step %d names task %s, which the version does not give", describe, step.Position, step.Task)
		}
	}
	tag, err := tx.Exec(ctx, `insert into issue_plans (issue, generation, version, source, artifact_id, given_by, given_at)
		values ($1, $2, $3, $4, $5, $6, $7) on conflict (issue, generation, version) do nothing`,
		v.Issue, int64(v.Generation), v.Version, v.Source, v.ArtifactID, string(v.GivenBy), v.GivenAt)
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s: that version is stored already", describe)
	}
	for _, task := range tasks {
		moves, err := encodeBackwardMoves(task.Counts.BackwardMoves)
		if err != nil {
			return fmt.Errorf("%s: task %s: %w", describe, task.Task, err)
		}
		needs := task.Needs
		if needs == nil {
			needs = []string{}
		}
		if _, err := tx.Exec(ctx, `insert into plan_tasks (issue, generation, task, plan_version, block_text, needs, part_of, parent_ref, owner_role, merges,
			steps_by_default, state, stopped_reason, running_kind, position, pass, rounds, conflict_rounds, backward_moves, cap_told)
			values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
			on conflict (issue, generation, task) do update set plan_version = excluded.plan_version, block_text = excluded.block_text,
			needs = excluded.needs, part_of = excluded.part_of, parent_ref = excluded.parent_ref, owner_role = excluded.owner_role,
			merges = excluded.merges, steps_by_default = excluded.steps_by_default`,
			v.Issue, int64(v.Generation), task.Task, task.PlanVersion, task.BlockText, needs, task.PartOf, task.ParentRef, task.OwnerRole, task.Merges,
			task.StepsByDefault, task.State, task.StoppedReason, task.Place.Kind, task.Place.Position,
			task.Counts.Pass, task.Counts.Rounds, task.Counts.ConflictRounds, moves, task.Counts.CapTold); err != nil {
			return fmt.Errorf("%s: task %s: %w", describe, task.Task, err)
		}
	}
	if _, err := tx.Exec(ctx, `delete from plan_steps where issue = $1 and generation = $2 and task = any($3)`,
		v.Issue, int64(v.Generation), given); err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	for _, step := range steps {
		if _, err := tx.Exec(ctx, `insert into plan_steps (issue, generation, task, position, role, type, agent_key, agent)
			values ($1, $2, $3, $4, $5, $6, $7, $8)`,
			v.Issue, int64(v.Generation), step.Task, step.Position, step.Role, step.Type, step.AgentKey, string(step.Agent)); err != nil {
			return fmt.Errorf("%s: step %d of task %s: %w", describe, step.Position, step.Task, err)
		}
	}
	noteRecordWrite(ctx)
	return nil
}

const planVersionColumns = `issue, generation, version, source, artifact_id, given_by, given_at, earlier_givers`

// AddPlanGiver adds giver to the givers of version of the plan of issue at generation
// (PlanVersion.EarlierGivers): the giver it named moves to the end of the earlier givers, and
// giver, at at, becomes GivenBy, which a release before this column reads as the one giver. It
// answers whether it changed the row: a giver the version names already, as GivenBy or among the
// earlier givers, changes nothing, so an earlier giver never becomes GivenBy again; and so does a
// version the store does not hold. A change keeps the mark of a write to a plan's rows
// (noteRowsWritten), which admission reads (RecordsWritten).
func (s *Postgres) AddPlanGiver(ctx context.Context, tx pgx.Tx, issue string, generation uint64, version int, giver claim.Token, at time.Time) (bool, error) {
	tag, err := tx.Exec(ctx, `update issue_plans set earlier_givers = earlier_givers || given_by, given_by = $4, given_at = $5
		where issue = $1 and generation = $2 and version = $3 and given_by <> $4 and not ($4 = any(earlier_givers))`,
		issue, int64(generation), version, string(giver), at)
	if err != nil {
		return false, fmt.Errorf("add %s to the givers of version %d of the plan of %s at generation %d: %w", giver, version, issue, generation, err)
	}
	noteRowsWritten(ctx, tag)
	return tag.RowsAffected() > 0, nil
}

// Plan is the plan of issue at generation, or nil where that generation has no plan rows. The line
// the run walks (StoredPlan.RetroBesideMerge) is read in the read of the version, from the run's
// row of run_retros.
func (s *Postgres) Plan(ctx context.Context, tx pgx.Tx, issue string, generation uint64) (*StoredPlan, error) {
	describe := fmt.Sprintf("read the plan of %s at generation %d", issue, generation)
	var besideMerge bool
	version, err := scanPlanVersion(tx.QueryRow(ctx, "select "+planVersionColumns+`,
		coalesce((select run_retros.retro_beside_merge from run_retros
			where run_retros.issue = issue_plans.issue and run_retros.generation = issue_plans.generation), false)
		from issue_plans where issue = $1 and generation = $2 order by version desc limit 1`, issue, int64(generation)), &besideMerge)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", describe, err)
	}
	plan := &StoredPlan{Version: version, Steps: map[string][]PlanStep{}, RetroBesideMerge: besideMerge}
	rows, err := tx.Query(ctx, `select `+planTaskColumns+` from plan_tasks
		where plan_tasks.issue = $1 and plan_tasks.generation = $2 order by plan_tasks.task`, issue, int64(generation))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", describe, err)
	}
	if plan.Tasks, err = scanPlanTasks(rows); err != nil {
		return nil, fmt.Errorf("%s: %w", describe, err)
	}
	steps, err := tx.Query(ctx, `select task, position, role, type, agent_key, agent
		from plan_steps where issue = $1 and generation = $2 order by task, position`, issue, int64(generation))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", describe, err)
	}
	defer steps.Close()
	for steps.Next() {
		step := PlanStep{Issue: issue, Generation: generation}
		if err := steps.Scan(&step.Task, &step.Position, &step.Role, &step.Type, &step.AgentKey, &step.Agent); err != nil {
			return nil, fmt.Errorf("%s: %w", describe, err)
		}
		plan.Steps[step.Task] = append(plan.Steps[step.Task], step)
	}
	if err := steps.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", describe, err)
	}
	return plan, nil
}

// PlanStepsOf is every plan_steps row of issue, of every generation, each with the name of its agent,
// ordered by generation, task and place: what NameAgents reads as earlier before a version's steps
// are written (PutPlan deletes the steps of each task it gives), so a step keeps the name an earlier
// version or generation gave it.
func (s *Postgres) PlanStepsOf(ctx context.Context, tx pgx.Tx, issue string) ([]PlanStep, error) {
	describe := fmt.Sprintf("read every step of the plans of %s", issue)
	rows, err := tx.Query(ctx, `select generation, task, position, role, type, agent_key, agent
		from plan_steps where issue = $1 order by generation, task, position`, issue)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", describe, err)
	}
	defer rows.Close()
	var steps []PlanStep
	for rows.Next() {
		step := PlanStep{Issue: issue}
		var generation int64
		if err := rows.Scan(&generation, &step.Task, &step.Position, &step.Role, &step.Type, &step.AgentKey, &step.Agent); err != nil {
			return nil, fmt.Errorf("%s: %w", describe, err)
		}
		step.Generation = uint64(generation)
		steps = append(steps, step)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", describe, err)
	}
	return steps, nil
}

// PlanTasksOf is every task of the plan of each issue of the Dispatch project at the issue's
// current generation, ordered by issue and then task, in one read: the tasks a generation holds
// are the tasks of its plan in force (PutPlan, DeleteTasks). An issue with no plan rows at its
// generation has none, whether it ran before plans or its rows are of an earlier generation, a run
// that is over. As Assignments does, the read is joined to the issue records of project, since the
// database is shared by every project's daemon. The state's projection reads it once for every
// issue it serves.
func (s *Postgres) PlanTasksOf(ctx context.Context, tx pgx.Tx, project string) ([]PlanTask, error) {
	rows, err := tx.Query(ctx, `select `+planTaskColumns+` from plan_tasks
		join issues on issues.key = plan_tasks.issue and issues.generation = plan_tasks.generation
		where issues.project = $1
		order by plan_tasks.issue, plan_tasks.task`, project)
	if err != nil {
		return nil, fmt.Errorf("read the plan tasks of every issue of %s: %w", project, err)
	}
	tasks, err := scanPlanTasks(rows)
	if err != nil {
		return nil, fmt.Errorf("read the plan tasks of every issue of %s: %w", project, err)
	}
	return tasks, nil
}

// planTaskColumns is the columns of a plan_tasks row, named by their table so a read joined to
// another table names no column twice, in the order scanPlanTasks reads them.
const planTaskColumns = `plan_tasks.issue, plan_tasks.generation, plan_tasks.task, plan_tasks.plan_version,
	plan_tasks.block_text, plan_tasks.needs, plan_tasks.part_of, plan_tasks.parent_ref, plan_tasks.owner_role, plan_tasks.merges,
	plan_tasks.steps_by_default, plan_tasks.state, plan_tasks.stopped_reason, plan_tasks.running_kind, plan_tasks.position,
	plan_tasks.pass, plan_tasks.rounds, plan_tasks.conflict_rounds, plan_tasks.backward_moves, plan_tasks.cap_told,
	plan_tasks.branch, plan_tasks.join_conflicts, plan_tasks.hold_reason,
	plan_tasks.children_wait_start, plan_tasks.children_wait_task, plan_tasks.children_wait_reason, plan_tasks.children_wait_readmission,
	plan_tasks.step_wait, plan_tasks.step_wait_since, plan_tasks.start_reason,
	plan_tasks.step_wait_from, plan_tasks.start_report, plan_tasks.start_task, plan_tasks.start_moved_back, plan_tasks.start_readmission`

// scanPlanTasks reads every row of a query of planTaskColumns and closes rows.
func scanPlanTasks(rows pgx.Rows) ([]PlanTask, error) {
	defer rows.Close()
	var tasks []PlanTask
	for rows.Next() {
		var task PlanTask
		var generation int64
		var moves, heldReadmission, startReadmission []byte
		if err := rows.Scan(&task.Issue, &generation, &task.Task, &task.PlanVersion, &task.BlockText, &task.Needs, &task.PartOf, &task.ParentRef,
			&task.OwnerRole, &task.Merges, &task.StepsByDefault, &task.State, &task.StoppedReason, &task.Place.Kind, &task.Place.Position,
			&task.Counts.Pass, &task.Counts.Rounds, &task.Counts.ConflictRounds, &moves, &task.Counts.CapTold,
			&task.Branch, &task.JoinConflicts, &task.HoldReason, &task.HeldStart.Start, &task.HeldStart.Task, &task.HeldStart.Reason, &heldReadmission,
			&task.StepWait, &task.StepWaitSince, &task.StartReason,
			&task.StepWaitFrom, &task.StartReport, &task.StartTask, &task.StartMovedBack, &startReadmission); err != nil {
			return nil, err
		}
		task.Generation = uint64(generation)
		if len(task.Needs) == 0 {
			task.Needs = nil
		}
		if len(task.JoinConflicts) == 0 {
			task.JoinConflicts = nil
		}
		var err error
		if task.Counts.BackwardMoves, err = decodeBackwardMoves(moves); err != nil {
			return nil, fmt.Errorf("task %s of %s: %w", task.Task, task.Issue, err)
		}
		if task.HeldStart.Readmission, err = readmissionFrom(heldReadmission); err != nil {
			return nil, fmt.Errorf("task %s of %s: %w", task.Task, task.Issue, err)
		}
		if task.Readmission, err = readmissionFrom(startReadmission); err != nil {
			return nil, fmt.Errorf("task %s of %s: %w", task.Task, task.Issue, err)
		}
		tasks = append(tasks, task)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return tasks, nil
}

// inForce selects, of issue $1, each owner's version that is the plan in force of its generation:
// the highest version there.
const inForce = `source = 'owner' and issue = $1
	and version = (select max(version) from issue_plans newest where newest.issue = issue_plans.issue and newest.generation = issue_plans.generation)`

// PlansInForce is each owner's version of the plan of issue that is the plan in force of its
// generation, generation 0 among them, which holds a plan given before the daemon recorded the
// issue, and each copy a carry wrote to a later generation (CarryPlan) among them, in the order
// they were given (PlanVersion.GivenAt, the first give of the giver the store added last), and of
// two given at one moment the earlier generation's first. A default plan is nobody's, so none is
// among them. It judges no giver: OwnersNewestPlan, PlansOfEarlierOwners and PlansOfOwners judge
// each version through the store their caller hands (GivenByOwner).
func (s *Postgres) PlansInForce(ctx context.Context, tx pgx.Tx, issue string) ([]PlanVersion, error) {
	rows, err := tx.Query(ctx, "select "+planVersionColumns+` from issue_plans where `+inForce+`
		order by given_at, generation`, issue)
	if err != nil {
		return nil, fmt.Errorf("read the plans in force of %s: %w", issue, err)
	}
	given, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (PlanVersion, error) { return scanPlanVersion(row) })
	if err != nil {
		return nil, fmt.Errorf("read the plans in force of %s: %w", issue, err)
	}
	return given, nil
}

// OwnersNewestPlan is the newest plan in force that an owner of issue gave, of any generation
// (Store.PlansInForce), generation 0 among them, which holds a plan given before the daemon
// recorded the issue: the latest given of which a giver is an architect of the issue's tree now,
// as store reads the tree (GivenByOwner), and of two given at one moment the later generation's.
// nil where no owner gave a plan that is in force. The versions are read, and their rows closed,
// before each giver is judged, since a transaction runs one statement at a time.
func OwnersNewestPlan(ctx context.Context, store Store, tx pgx.Tx, issue Issue) (*StoredPlan, error) {
	given, err := store.PlansInForce(ctx, tx, issue.Key)
	if err != nil {
		return nil, err
	}
	for _, version := range slices.Backward(given) {
		owner, err := GivenByOwner(ctx, store, tx, version, issue)
		if err != nil {
			return nil, fmt.Errorf("read the newest plan an owner gave for %s: %w", issue.Key, err)
		}
		if owner {
			return store.Plan(ctx, tx, issue.Key, version.Generation)
		}
	}
	return nil, nil
}

// PlansOfEarlierOwners is each plan in force of issue (Store.PlansInForce) that only earlier owners
// gave, as store reads the issue's tree (GivenByEarlierOwners), in the order they were given: the
// plans the issue's first step passes over. The architect of the tree's root and each
// sub-architect of the tree are owners, so no plan one of them gave is among them.
func PlansOfEarlierOwners(ctx context.Context, store Store, tx pgx.Tx, issue Issue) ([]PlanVersion, error) {
	return plansInForceWhere(ctx, store, tx, issue, fmt.Sprintf("read the plans of %s that earlier owners gave", issue.Key), GivenByEarlierOwners)
}

// PlansOfOwners is each plan in force of issue (Store.PlansInForce) of which a giver is an
// architect of the issue's tree now, as store reads the tree (GivenByOwner), in the order they
// were given: every plan an owner gave that a first step could take, generation 0 and each copy a
// carry wrote among them.
func PlansOfOwners(ctx context.Context, store Store, tx pgx.Tx, issue Issue) ([]PlanVersion, error) {
	return plansInForceWhere(ctx, store, tx, issue, fmt.Sprintf("read the plans of %s that its owners gave", issue.Key), GivenByOwner)
}

// plansInForceWhere is each plan in force of issue (Store.PlansInForce) that keep keeps, judged
// through store, in the order they were given; describe names the read in an error. The versions
// are read, and their rows closed, before keep judges any, since a transaction runs one statement
// at a time.
func plansInForceWhere(ctx context.Context, store Store, tx pgx.Tx, issue Issue, describe string,
	keep func(context.Context, Store, pgx.Tx, PlanVersion, Issue) (bool, error)) ([]PlanVersion, error) {
	given, err := store.PlansInForce(ctx, tx, issue.Key)
	if err != nil {
		return nil, err
	}
	var plans []PlanVersion
	for _, version := range given {
		kept, err := keep(ctx, store, tx, version, issue)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", describe, err)
		}
		if kept {
			plans = append(plans, version)
		}
	}
	return plans, nil
}

// CarryPlan copies the plan of issue at generation from to generation to: every version with its
// givers, every task and every step. carried is a hand-over that carries its run, whose tasks go
// on where they stood, so each task keeps its state, its hold's reason, its place, its counts, its
// branch, the needs whose join conflicted, the start a wait on children holds of it (HeldStart),
// since the carried run keeps its phase and its wait (Issue.ChildrenWait), whose return sends each
// task's held start, and the wait of its step for its agent since when (StepWait, StepWaitSince)
// with what the start that found it waiting kept for the start after the wait (WaitedStart), since
// a step that waits goes on waiting for an agent that still runs another task's step; and to keeps
// every name from gave a task (AssignTaskBranch), since the run goes on in those branches. Without
// carried, the plan starts from its start: each task waits at no act with no hold, no held start,
// no step wait and no kept start, every count 0 and no branch, and to has given no name yet, so the
// first of its tasks to start takes the issue's branch. Neither copies a count of starts, which
// step_starts keeps by place alone. Where from has no plan rows it writes nothing, so an issue that
// ran before plans goes on as it did; a generation to that holds a plan already is refused.
func (s *Postgres) CarryPlan(ctx context.Context, tx pgx.Tx, issue string, from, to uint64, carried bool) error {
	describe := fmt.Sprintf("carry the plan of %s from generation %d to %d", issue, from, to)
	if from == to {
		return fmt.Errorf("%s: a generation is not carried onto itself", describe)
	}
	var held, taken bool
	if err := tx.QueryRow(ctx, `select exists (select 1 from issue_plans where issue = $1 and generation = $2),
		exists (select 1 from issue_plans where issue = $1 and generation = $3)`, issue, int64(from), int64(to)).Scan(&held, &taken); err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if !held {
		return nil
	}
	if taken {
		return fmt.Errorf("%s: generation %d holds a plan already", describe, to)
	}
	tasks := `insert into plan_tasks (issue, generation, task, plan_version, block_text, needs, part_of, parent_ref, owner_role, merges,
		steps_by_default, state)
		select issue, $3, task, plan_version, block_text, needs, part_of, parent_ref, owner_role, merges, steps_by_default, 'waiting'
		from plan_tasks where issue = $1 and generation = $2`
	var names []string
	if carried {
		tasks = `insert into plan_tasks (issue, generation, task, plan_version, block_text, needs, part_of, parent_ref, owner_role, merges,
			steps_by_default, state, stopped_reason, hold_reason, running_kind, position, pass, rounds, conflict_rounds, backward_moves,
			cap_told, branch, join_conflicts, children_wait_start, children_wait_task, children_wait_reason, children_wait_readmission,
			step_wait, step_wait_since, start_reason, step_wait_from, start_report, start_task, start_moved_back, start_readmission)
			select issue, $3, task, plan_version, block_text, needs, part_of, parent_ref, owner_role, merges, steps_by_default,
			state, stopped_reason, hold_reason, running_kind, position, pass, rounds, conflict_rounds, backward_moves,
			cap_told, branch, join_conflicts, children_wait_start, children_wait_task, children_wait_reason, children_wait_readmission,
			step_wait, step_wait_since, start_reason, step_wait_from, start_report, start_task, start_moved_back, start_readmission
			from plan_tasks where issue = $1 and generation = $2`
		names = []string{`insert into plan_branches (issue, generation, branch, one_task)
			select issue, $3, branch, one_task from plan_branches where issue = $1 and generation = $2 on conflict do nothing`}
	}
	for _, statement := range append([]string{
		`insert into issue_plans (issue, generation, version, source, artifact_id, given_by, given_at, earlier_givers)
			select issue, $3, version, source, artifact_id, given_by, given_at, earlier_givers from issue_plans where issue = $1 and generation = $2`,
		tasks,
		`insert into plan_steps (issue, generation, task, position, role, type, agent_key, agent)
			select issue, $3, task, position, role, type, agent_key, agent
			from plan_steps where issue = $1 and generation = $2`,
	}, names...) {
		if _, err := tx.Exec(ctx, statement, issue, int64(from), int64(to)); err != nil {
			return fmt.Errorf("%s: %w", describe, err)
		}
	}
	noteRecordWrite(ctx)
	return nil
}

// DeletePlan deletes the plan of issue at generation, every row of it in each of the three tables
// (the tasks and the steps go with their versions, on delete cascade).
func (s *Postgres) DeletePlan(ctx context.Context, tx pgx.Tx, issue string, generation uint64) error {
	tag, err := tx.Exec(ctx, `delete from issue_plans where issue = $1 and generation = $2`, issue, int64(generation))
	if err != nil {
		return fmt.Errorf("delete the plan of %s at generation %d: %w", issue, generation, err)
	}
	noteRowsWritten(ctx, tag)
	return nil
}

// DeleteTasks deletes each of tasks from the plan of issue at generation, with its steps: what a
// later version that removes a task writes. Only a waiting or a stopped task is removed, since a
// later version changes nothing that runs or ran; a name that is neither, or that the plan does not
// hold, is refused, naming it.
func (s *Postgres) DeleteTasks(ctx context.Context, tx pgx.Tx, issue string, generation uint64, tasks []string) error {
	describe := fmt.Sprintf("delete tasks %v of the plan of %s at generation %d", tasks, issue, generation)
	rows, err := tx.Query(ctx, `delete from plan_tasks where issue = $1 and generation = $2 and task = any($3)
		and state in ('waiting', 'stopped') returning task`, issue, int64(generation), tasks)
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	deleted, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	var kept []string
	for _, task := range tasks {
		if !slices.Contains(deleted, task) && !slices.Contains(kept, task) {
			kept = append(kept, task)
		}
	}
	if len(kept) > 0 {
		return fmt.Errorf("%s: the plan holds no waiting or stopped task %v", describe, kept)
	}
	if len(deleted) > 0 {
		noteRecordWrite(ctx)
	}
	return nil
}

// MoveTask writes where task stands in the plan of issue at generation, and its state: the one
// write of the walk's moveTask. A stop is StopTask's, which records why, and a hold HoldTask's, so
// the states stopped and held are refused here. A move takes a stop's reason away, but a move to
// left (TaskLeft): a stopped task whose issue leaves the workflow keeps why it was stopped, the one
// record of why it was not done. A move ends a hold's reason, since only a held task holds one, the
// task's held start (HeldStart), which was the start of the place it moves from, and the wait of
// the step it stood at (StepWait), whose start it no longer waits to deliver, with what that start
// kept for after the wait (WaitedStart): the start that follows the move writes its own where its
// step waits. A place no task can stand at, a step the task does not have, a task the plan does not
// hold and a task that left the workflow, which nothing moves again, are refused.
func (s *Postgres) MoveTask(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, place TaskPlace, state TaskState) error {
	describe := fmt.Sprintf("move task %s of %s at generation %d to %s %d, %s", task, issue, generation, place.Kind, place.Position, state)
	switch state {
	case TaskWaiting, TaskRunning, TaskDone, TaskLeft:
	case TaskStopped:
		return fmt.Errorf("%s: a stop is StopTask's, which records why", describe)
	case TaskHeld:
		return fmt.Errorf("%s: a hold is HoldTask's, which records why", describe)
	default:
		return fmt.Errorf("%s: no task has that state", describe)
	}
	if !place.valid() {
		return fmt.Errorf("%s: no task stands at that place", describe)
	}
	tag, err := tx.Exec(ctx, `update plan_tasks set running_kind = $4, position = $5, state = $6,
		stopped_reason = case when $6 = 'left' then stopped_reason else '' end, hold_reason = '',
		children_wait_start = '', children_wait_task = '', children_wait_reason = '', children_wait_readmission = null,
		`+endsStepWait+`
		where issue = $1 and generation = $2 and task = $3 and state <> 'left'
		and ($4 <> 'step' or exists (select 1 from plan_steps where plan_steps.issue = $1 and plan_steps.generation = $2
			and plan_steps.task = $3 and plan_steps.position = $5))`,
		issue, int64(generation), task, place.Kind, place.Position, state)
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s: the plan holds no such task that is in the workflow, or the task no such step", describe)
	}
	noteRecordWrite(ctx)
	return nil
}

// StopTask writes task of the plan of issue at generation stopped for reason, at the place it
// stands, which a later start of the task reads. A stop of a held task ends its hold, and with it
// the hold's reason, and a stop ends the task's held start (HeldStart), whose start a restart at
// the task's first step makes again, and the wait of the step at its place (StepWait), with what
// its start kept for after the wait (WaitedStart): a stopped task's step waits for nothing, and
// its restart is a start of its own. A stop without its reason, of a task that is done or left the
// workflow, or of a task the plan does not hold, is refused.
func (s *Postgres) StopTask(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task, reason string) error {
	describe := fmt.Sprintf("stop task %s of %s at generation %d", task, issue, generation)
	if reason == "" {
		return fmt.Errorf("%s: a stop records why", describe)
	}
	tag, err := tx.Exec(ctx, `update plan_tasks set state = 'stopped', stopped_reason = $4, hold_reason = '',
		children_wait_start = '', children_wait_task = '', children_wait_reason = '', children_wait_readmission = null,
		`+endsStepWait+`
		where issue = $1 and generation = $2 and task = $3 and state not in ('done', 'left')`, issue, int64(generation), task, reason)
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s: the plan holds no such task that is not done and in the workflow", describe)
	}
	noteRecordWrite(ctx)
	return nil
}

// endsStepWait is the assignments of an update of plan_tasks that end the wait of the step at a
// task's place (StepWait) and what its start kept for after the wait (WaitedStart): the one list a
// move (MoveTask) and a stop (StopTask) each write, so a later column of the wait is cleared in one
// place.
const endsStepWait = `step_wait = '', step_wait_since = null, start_reason = '',
	step_wait_from = '', start_report = '', start_task = '', start_moved_back = false, start_readmission = null`

// AgentWaiters is each step of the plan of issue at generation whose task is running and whose
// step waits for its agent (StepWaitAgent), as a running step is read (pods.AgentWaitersColumn,
// stepOfRow), the one that has waited longest first: by the moment its wait began
// (PlanTask.StepWaitSince), then by task id. A task that is not running has no step that waits,
// whatever its row still holds, and a run with no plan rows has none.
func (s *Postgres) AgentWaiters(ctx context.Context, tx pgx.Tx, issue string, generation uint64) ([]RunningStep, error) {
	describe := fmt.Sprintf("read the steps of %s at generation %d that wait for their agent", issue, generation)
	var raw []byte
	if err := tx.QueryRow(ctx, agentWaitersQuery, issue, int64(generation)).Scan(&raw); err != nil {
		return nil, fmt.Errorf("%s: %w", describe, err)
	}
	rows, _, err := pods.DecodeRunning(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", describe, err)
	}
	steps := make([]RunningStep, len(rows))
	for i, row := range rows {
		steps[i] = stepOfRow(row)
	}
	return steps, nil
}

// IssuesWithAgentWaiters is each of keys whose issue's run, at the issue's generation, holds a
// step that waits for its agent (AgentWaiters answers one), in one query for all of keys; an issue
// the record does not hold holds none.
func (s *Postgres) IssuesWithAgentWaiters(ctx context.Context, tx pgx.Tx, keys []string) ([]string, error) {
	rows, err := tx.Query(ctx, issuesWithAgentWaitersQuery, keys)
	if err != nil {
		return nil, fmt.Errorf("read which of %d issues hold a step that waits for its agent: %w", len(keys), err)
	}
	waited, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("read which of %d issues hold a step that waits for its agent: %w", len(keys), err)
	}
	return waited, nil
}

// agentWaitersQuery is the read AgentWaiters makes, over the issue's key and generation, and
// issuesWithAgentWaitersQuery the read IssuesWithAgentWaiters makes of the same column, over an
// array of keys, each at its issue's generation.
var (
	agentWaitersQuery           = "select " + pods.AgentWaitersColumn("$1::text", "$2::bigint")
	issuesWithAgentWaitersQuery = "select i.key from issues i where i.key = any($1::text[]) and json_array_length(" +
		pods.AgentWaitersColumn("i.key", "i.generation") + ") > 0"
)

// hasPlan says whether issue has plan rows at generation.
func (s *Postgres) hasPlan(ctx context.Context, tx pgx.Tx, issue string, generation uint64) (bool, error) {
	var has bool
	if err := tx.QueryRow(ctx, `select exists (select 1 from issue_plans where issue = $1 and generation = $2)`,
		issue, int64(generation)).Scan(&has); err != nil {
		return false, fmt.Errorf("read whether %s has a plan at generation %d: %w", issue, generation, err)
	}
	return has, nil
}

// ReturnCounts is the counts of returns of task: on the task, for an issue with plan rows at
// generation, where a task the plan does not hold is refused; for an issue with none, on its
// implementer's phases row (ImplementerCounts).
func (s *Postgres) ReturnCounts(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string) (ReturnCounts, error) {
	describe := fmt.Sprintf("read the counts of returns of task %s of %s at generation %d", task, issue, generation)
	has, err := s.hasPlan(ctx, tx, issue, generation)
	if err != nil {
		return ReturnCounts{}, err
	}
	if !has {
		rows, err := s.Phases(ctx, tx, issue)
		if err != nil {
			return ReturnCounts{}, fmt.Errorf("%s: %w", describe, err)
		}
		return ImplementerCounts(rows), nil
	}
	var counts ReturnCounts
	var moves []byte
	err = tx.QueryRow(ctx, `select pass, rounds, conflict_rounds, backward_moves, cap_told from plan_tasks
		where issue = $1 and generation = $2 and task = $3`, issue, int64(generation), task).
		Scan(&counts.Pass, &counts.Rounds, &counts.ConflictRounds, &moves, &counts.CapTold)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReturnCounts{}, fmt.Errorf("%s: the plan holds no such task", describe)
	}
	if err != nil {
		return ReturnCounts{}, fmt.Errorf("%s: %w", describe, err)
	}
	if counts.BackwardMoves, err = decodeBackwardMoves(moves); err != nil {
		return ReturnCounts{}, fmt.Errorf("%s: %w", describe, err)
	}
	return counts, nil
}

// ImplementerCounts is the counts of returns of an issue with no plan rows, on its implementer's
// phases row among rows, where they lived before plans; the zero counts where rows hold no such
// row. An issue with plan rows keeps them on its task instead (PlanTask.Counts).
func ImplementerCounts(rows []PhaseRow) ReturnCounts {
	row := PhaseRowOf(rows, claim.RoleImplementer)
	return ReturnCounts{Pass: row.Pass, Rounds: row.Rounds, ConflictRounds: row.ConflictRounds, BackwardMoves: row.BackwardMoves, CapTold: row.CapTold}
}

// PutReturnCounts writes the counts of returns of task where ReturnCounts reads them, and nothing
// else: the task's other columns, or every other column of the implementer's phases row, which it
// reads and writes back whole (a row the record does not hold yet is written for the implementer
// with the counts alone).
func (s *Postgres) PutReturnCounts(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, c ReturnCounts) error {
	describe := fmt.Sprintf("put the counts of returns of task %s of %s at generation %d", task, issue, generation)
	has, err := s.hasPlan(ctx, tx, issue, generation)
	if err != nil {
		return err
	}
	if !has {
		rows, err := s.Phases(ctx, tx, issue)
		if err != nil {
			return fmt.Errorf("%s: %w", describe, err)
		}
		row := PhaseRowOf(rows, claim.RoleImplementer)
		row.Issue, row.Role = issue, claim.RoleImplementer
		row.Pass, row.Rounds, row.ConflictRounds, row.BackwardMoves, row.CapTold = c.Pass, c.Rounds, c.ConflictRounds, c.BackwardMoves, c.CapTold
		return s.PutPhase(ctx, tx, row)
	}
	moves, err := encodeBackwardMoves(c.BackwardMoves)
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	tag, err := tx.Exec(ctx, `update plan_tasks set pass = $4, rounds = $5, conflict_rounds = $6, backward_moves = $7, cap_told = $8
		where issue = $1 and generation = $2 and task = $3`,
		issue, int64(generation), task, c.Pass, c.Rounds, c.ConflictRounds, moves, c.CapTold)
	if err != nil {
		return fmt.Errorf("%s: %w", describe, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%s: the plan holds no such task", describe)
	}
	noteRecordWrite(ctx)
	return nil
}

// scanPlanVersion reads one issue_plans row of planVersionColumns, then into extra each column the
// query selects after them.
func scanPlanVersion(row scanner, extra ...any) (PlanVersion, error) {
	var version PlanVersion
	var generation int64
	var givenBy string
	var earlier []string
	if err := row.Scan(append([]any{&version.Issue, &generation, &version.Version, &version.Source, &version.ArtifactID, &givenBy, &version.GivenAt, &earlier}, extra...)...); err != nil {
		return PlanVersion{}, err
	}
	version.Generation, version.GivenBy, version.GivenAt = uint64(generation), claim.Token(givenBy), version.GivenAt.UTC()
	for _, giver := range earlier {
		version.EarlierGivers = append(version.EarlierGivers, claim.Token(giver))
	}
	return version, nil
}

// encodeBackwardMoves is the jsonb a column of backward move counts holds: the empty object for no
// move counted, as PutPhase writes it.
func encodeBackwardMoves(moves map[string]int) ([]byte, error) {
	if len(moves) == 0 {
		return []byte("{}"), nil
	}
	encoded, err := json.Marshal(moves)
	if err != nil {
		return nil, fmt.Errorf("encode the backward move counts: %w", err)
	}
	return encoded, nil
}

// decodeBackwardMoves reads such a column back: nil for the empty object, as scanPhase reads it.
// The empty object is what nearly every row holds, and this decode runs on every phase row of
// every state read, so those bytes answer the nil map without a decode of their own. Any other
// bytes, a null among them, still go through json.Unmarshal and still answer its error.
func decodeBackwardMoves(raw []byte) (map[string]int, error) {
	if bytes.Equal(raw, []byte("{}")) {
		return nil, nil
	}
	moves := map[string]int{}
	if err := json.Unmarshal(raw, &moves); err != nil {
		return nil, fmt.Errorf("decode the backward move counts: %w", err)
	}
	if len(moves) == 0 {
		return nil, nil
	}
	return moves, nil
}
