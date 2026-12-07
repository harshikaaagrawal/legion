package workflow

import (
	"context"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// booted is the daemon's boot (intake.DaemonBooted). It does three things, in this order.
//
// First, the upgrade's sweep (sweepMerged): an issue of this project that awaits its merge on a
// pull request already merged is one a release before left there, and the merge will never come
// again, so the boot takes it as the merge would have (closeMerged): the issue waits in verifying,
// where its close waits for the issues beneath it and its checks, and no running child is
// suspended under a mass of lingers. Each issue in verifying is then read again and judged.
//
// Second, the status repair (correctStatuses): every issue the daemon works whose recorded
// Dispatch status is not the status of its phase gets the Dispatch status write that corrects it,
// so a write the daemon lost before the restart is put back by it. The controller tick runs the
// same repair, so no later loss waits for a restart.
//
// Third, the resume by rule: every claim of this project that owns its issue's current phase and
// that the daemon or its own exit suspended (supervise's ByRule) is started again. Nothing else
// would start it: the phase's start ran before the restart, a re-admission's starts are queued
// only when a tree is re-admitted, and the next start is the next phase's. This is the one trigger
// main did not have, so it acts on no other source: a suspension that holds stays until a resume
// lifts it, and a suspension recorded before the source existed (unknown) may be
// a drain made before the upgrade, so both are left as they are. A released claim is the one ByRule
// source the boot leaves too: the daemon released its idle pod, which held no unpushed work, and
// what brings the pod back is the next wake for its role, not a daemon restart, so a boot that
// started it would raise a pod nothing asked for. Two other boot steps can start a released claim.
// Admission's pass at the boot sends the work of an entry to a released claim that stands behind
// the entry its phases row names (admit's owedEntryRoles), as each of its passes does. And the
// cutover's repair (cutoverMergerRepair), a fact of its own that the boot applies once per project,
// before its consumers start, owes a start to each merger the `awaiting_merge` cutover left
// released with no wake to come.
//
// The claims it weighs are the suspended owners of the project's unfinished phases in running
// trees (suspendedPhaseOwners), the read the cutover's repair picks its mergers from too, and it
// starts each of them whose claim a ByRule source suspended. Each is given the start
// admission gives a re-admitted tree's mid-phase child, built where every start of a phase worker
// is built (Engine.started) and so written through the outbox's start like every other
// (StartOrOwe), and what that start carries is decided by the entry the role's phases row names,
// read here as the ready of such a claim reads it (catch_up.go's readyWorkerTask) and admission
// reads it for the same decision (admit's owedEntryRoles). A claim behind that entry is sent the
// work of that entry at that entry (startSuspendedOwner: OwedEntry, sendOwedEntry), which is the
// task the transition wrote when it raised the number: the resume says to carry the existing phase
// work on, and the work of an entry this claim was never given is work it does not have, so the
// resume would spend the claim's first turn after the boot on the wrong prompt and the completion
// it answered with would be refused as behind that entry. A claim level with that entry is sent
// the task that takes its phase on (ResumeTask), which the outbox does not deliver to a claim
// still holding its phase's task. Either start resumes the claim by rule and takes the slot mark
// the slot rule gives its phase (StartOrOwe), as every start of a phase worker does, so it waits
// for the issue's admission slot in a phase that keeps one and for none in accepting, retro or merging. A role a start
// already covers (StartFor) gets no second.
//
// The sweep runs first so the resume reads the trees it closed as lingering. The stop of each task
// a step of a role the deployment no longer defines still has to run (stopLostRoles) comes next,
// so the resume finds each of those issues held, or waiting where no role works, on a person or
// on its children, and starts no lost role. The owners' read
// (suspendedPhaseOwners) comes next, and the status repair runs on the issues and running roots
// that read holds, before any start. The read writes nothing, and the repair writes none of the
// pull requests, claims and queued starts the read takes beside the issues, so the read answers
// what it would answer after the repair.
func (e *Engine) booted(ctx context.Context, tx pgx.Tx, _ intake.DaemonBooted) (intake.Result, error) {
	if err := e.sweepMerged(ctx, tx); err != nil {
		return intake.Result{}, err
	}
	if err := e.stopLostRoles(ctx, tx); err != nil {
		return intake.Result{}, err
	}
	owners, err := e.suspendedPhaseOwners(ctx, tx)
	if err != nil {
		return intake.Result{}, err
	}
	if err := e.correctStatuses(ctx, tx, owners.issues, owners.running, "boot"); err != nil {
		return intake.Result{}, err
	}
	for _, owner := range owners.suspended {
		issue, held := owner.scope.issue, owner.run.Claim
		if !held.SuspendedBy.ByRule() || !StartFor(owner.run, owner.root, issue.Generation, issue.Phase) {
			continue
		}
		row, err := e.phaseRowOn(ctx, tx, issue, owner.scope.walk, owner.role)
		if err != nil {
			return intake.Result{}, err
		}
		behind, err := e.startSuspendedOwner(ctx, tx, owner, row)
		if err != nil {
			return intake.Result{}, err
		}
		if behind {
			e.logOnCommit(ctx, "workflow: the boot starts a suspended claim behind the entry its phases row names on that entry's work",
				"issue", issue.Key, "role", owner.role, "phase", issue.Phase, "entry", row.Entry, "suspendedBy", held.SuspendedBy)
			continue
		}
		e.logOnCommit(ctx, "workflow: the boot starts a suspended claim that owns its issue's phase", "issue", issue.Key, "role", owner.role,
			"phase", issue.Phase, "suspendedBy", held.SuspendedBy)
	}
	return intake.Result{}, nil
}

// suspendedOwner is a claim that owns its issue's unfinished phase in a running tree and stands
// suspended (suspendedPhaseOwners), with what a start of it is weighed against and built from:
// the scope of the owner's step's task (scopeOfStepOn), whose copy of the issue is the issue every
// reader of the owner reads, and on which the start the boot gives the claim is built; its tree
// root, which StartFor and OwedEntry read; the role that works the phase; that role's claim token;
// and the role's queued rows and claim at the issue's generation, whose Claim is never nil.
type suspendedOwner struct {
	scope TaskScope
	root  record.Issue
	role  claim.Role
	token claim.Token
	run   record.RoleRun
}

// phaseOwners is what suspendedPhaseOwners reads: every issue the store holds, which the daemon's
// store holds of the project alone (internal/daemon's projectRecords); the roots of the project's
// trees that run (record.RunningRoots); and the suspended owners of the project's unfinished
// phases in those trees, in the order the store lists the issues.
type phaseOwners struct {
	issues    []record.Issue
	running   map[string]struct{}
	suspended []suspendedOwner
}

// suspendedPhaseOwners reads, for each issue of the project, the suspended owner of its phase
// while that phase is unfinished and the issue's tree runs. The boot's resume by rule (booted) and
// the cutover's repair of the mergers the `awaiting_merge` cutover left stopped
// (cutoverMergerRepair) both read their owners here, and each narrows them by terms of its own,
// booted to a claim a ByRule source suspended and the repair to a merger the idle release
// suspended, so a change to how either picks a suspended owner reaches both. Admission's pass at
// the boot reads its phase workers by a read of its own (admit's phaseWorkers) and sends only the
// work of an entry a claim stands behind (owedEntryRoles). It writes nothing.
//
// The phase's owners are the workers of the issue's steps that take work (OpenStepsOf: each
// running step that is not held and is no architect's) on an issue in the
// workflow whose tree is running — this generation of it, by the one rule every reader of that
// question asks (record.RunningRoots, record.TreeRuns): its lifecycle stands open under the
// workflow, its root does not linger, and its root is not itself waiting in the line for the
// tree to be opened. A lingering tree's claims stay suspended until re-admission runs the tree
// again, and a queued root's members are started by the promotion that opens the tree, which
// gives each mid-phase member its own start (admit's startMidPhaseMembers): a start queued for
// such an owner instead would re-point the claim at a tree with no lifecycle, and would put the
// member in the line's first part ahead of its own root. It is the lifecycle rather than the
// root's row because a row says the daemon has started that one issue and nothing about the
// tree: a root that arrived from another tree carries one while the tree of its own has still to
// be opened (record.KeepsSlot).
// A phase its own terminating fact has already met is given no owner either (PhaseFinished): a
// root whose pull request merged into another issue's branch stands in merging, since that merge
// moves nothing (record.PullRequest.MergedIntoIssueBase), until a person closes it, and resuming
// its merger there would hand it the same phase again at every boot, for days.
// The owner of admitted and of accepting is an architect and no phase worker, so no issue in
// either is given one. On a root it is the root's own architect, which admission starts with the
// tree. On a child it is the architect that owns it: its own while that claim holds its role,
// else the one above. At admitted that is the one above, since the child's own has not started
// yet or a leave suspended or retired it, unless a person set the child back to todo while it ran
// or was held: that re-entry starts and stops nothing, so a child's own architect that held its
// role still holds it (ReenterChild). An owner is answered only while its claim at the issue's
// generation stands suspended, whatever the source: which sources a start may act on is each
// caller's to judge.
func (e *Engine) suspendedPhaseOwners(ctx context.Context, tx pgx.Tx) (phaseOwners, error) {
	issues, err := e.store.Issues(ctx, tx)
	if err != nil {
		return phaseOwners{}, err
	}
	byKey := make(map[string]record.Issue, len(issues))
	for _, issue := range issues {
		byKey[issue.Key] = issue
	}
	facts, err := record.ReadLineFactsUnder(ctx, tx, e.store, e.cfg.Project, issues, e.cfg.Steps, e.cfg.SlotRule)
	if err != nil {
		return phaseOwners{}, err
	}
	owners := phaseOwners{issues: issues, running: record.RunningRoots(issues, facts)}
	for _, issue := range issues {
		steps := OpenRoleSteps(issue)
		if len(steps) == 0 || record.OutOfWorkflow(issue.Status) {
			continue
		}
		root, ok := byKey[issue.Tree]
		if !ok {
			continue
		}
		// The tree must be running — this generation of it, by the one rule every reader of that
		// question asks (record.TreeRuns, read here through record.RunningRoots): the workflow has
		// opened its lifecycle and not closed it, the root does not linger, and the root is not
		// itself waiting in the line for the tree to be opened, whose architect's first task comes
		// with its promotion.
		if _, runs := owners.running[root.Key]; !runs {
			continue
		}
		finished, err := e.phaseFinished(ctx, tx, issue)
		if err != nil {
			return phaseOwners{}, err
		}
		if finished {
			continue
		}
		// Each running step's worker is an owner of its own, read at the phase its step runs as
		// (IssueAtStep), and one role that works two of them is answered once (OpenRoleSteps). The
		// worker is the claim the record gives the role's step (record.WorkerClaim, over one read
		// of the issue's phases rows), so a suspended agent on a step of another role is found
		// under its own claim, and one claim that works the steps of two roles is answered once,
		// for the first. The plan of the issue's run is read once, at its first suspended owner, for
		// the scope of each.
		workers, err := e.workersOf(ctx, tx, issue)
		if err != nil {
			return phaseOwners{}, err
		}
		var answered []claim.Token
		var stored *record.StoredPlan
		planRead := false
		for _, step := range steps {
			token, err := workers.of(step.Role)
			if err != nil {
				return phaseOwners{}, err
			}
			if slices.Contains(answered, token) {
				continue
			}
			answered = append(answered, token)
			run, err := e.store.RoleRun(ctx, tx, token, issue, step.Role)
			if err != nil {
				return phaseOwners{}, err
			}
			if held := run.Claim; held == nil || held.State != supervise.StateSuspended {
				continue
			}
			if !planRead {
				if stored, err = e.store.Plan(ctx, tx, issue.Key, issue.Generation); err != nil {
					return phaseOwners{}, err
				}
				planRead = true
			}
			standing, err := scopeOfStepOn(issue, stored, step)
			if err != nil {
				return phaseOwners{}, err
			}
			owners.suspended = append(owners.suspended, suspendedOwner{scope: standing, root: root, role: step.Role, token: token, run: run})
		}
	}
	return owners, nil
}

// startSuspendedOwner owes owner the start the boot gives a claim the daemon itself suspended,
// built from the entry row names, and says whether the claim stands behind that entry. A claim
// behind it (OwedEntry, which reads the owner's root for a tree close) is sent the work of that
// entry at that entry (sendOwedEntry). A claim level with it is sent the phase's resume task
// (ResumeTask) at entry 0: that start hands the role the work it is already on rather than a
// new entry, so it moves no phases row either. The boot's resume by rule (booted) and the
// cutover's repair of a merger the `awaiting_merge` cutover left released (oweCutoverMerger) both
// build their start here, so the two are built alike. Neither hands it a claim under a suspension
// that holds: such a suspension stays until a resume lifts it.
//
// Neither start raises an entry (Engine.enter is called on neither): the boot hands the role no
// number the record does not already name. The ruleResume mark is what tells the outbox to
// finish the row rather than retry a claim that spends its launch budget resuming
// (record.SuperviseRequest.RuleResume). It names this door, the boot's start of a claim the
// daemon itself suspended, by rule (booted) or by the idle release (cutoverMergerRepair), and not
// the task's text, so both starts carry it.
//
// Both starts are re-assertions (startMarks.reasserts): the boot is the daemon coming back, no
// fact of the issue, and the work each sends is work the record already owes the role, so neither
// marks a movement of the issue. sendOwedEntry sets the mark itself on the start it writes, and
// the resume task's start sets it here.
func (e *Engine) startSuspendedOwner(ctx context.Context, tx pgx.Tx, owner suspendedOwner, row record.PhaseRow) (behind bool, err error) {
	if OwedEntry(owner.run, owner.root, row.Entry) {
		return true, e.sendOwedEntry(ctx, tx, owner.scope, owner.role, row, nil, startMarks{ruleResume: true})
	}
	resume, err := e.ResumeTask(ctx, tx, owner.scope)
	if err != nil {
		return false, err
	}
	return false, e.started(ctx, tx, owner.scope, owner.role, resume, 0, startMarks{resumeTask: true, ruleResume: true, reasserts: true})
}

// sweepMerged takes every merge of the project's issues that GitHub already reported while the
// issue awaited it (booted): the merge of the pull request of its task that merges
// (record.Store.MergePullRequestRow), which that task takes (pullRequestScope), so a merged pull
// request of another task of its plan takes nothing. A release before left such an issue in
// merging, waiting for the issues beneath it, and the boot moves it into verifying, whose close
// waits for those issues as a term (closeMerged; D16, door 4). Each is re-read before its move: a
// child's close may have moved the merged issues above it. An issue it moves is told close-waits
// once, at that move. The sweep skips merges recorded as merges into the branches of other issues'
// pull requests (record.PullRequest.MergedIntoIssueBase). Then it reads again, completes the merge
// snapshot of each issue in verifying whose snapshot is not complete (record.Merge.Complete) from
// its merged row (completeSnapshotFromRow), since a release before could enter verifying with
// none, and judges each issue that stands in verifying (judgeEachVerifying): a read whose row a
// restart stopped runs again as the durable row it is, and one queued where none stands answers a
// read the release before never made. The read the boot asks of an issue whose snapshot its row
// could not complete fills the fields that row lacks from GitHub (daemon's closeRead). Nothing is
// told again of a wait that stood in verifying before the boot.
func (e *Engine) sweepMerged(ctx context.Context, tx pgx.Tx) error {
	issues, err := e.store.Issues(ctx, tx)
	if err != nil {
		return err
	}
	for _, listed := range issues {
		if !awaitsMerge(listed) {
			continue
		}
		pr, err := e.store.MergePullRequestRow(ctx, tx, listed.Key)
		if err != nil || pr == nil || pr.State != record.PullRequestMerged {
			if err != nil {
				return err
			}
			continue
		}
		issue, err := e.store.Issue(ctx, tx, listed.Key)
		if err != nil || issue == nil || !awaitsMerge(*issue) {
			if err != nil {
				return err
			}
			continue
		}
		if pr.MergedIntoIssueBase {
			continue
		}
		s, err := pullRequestScope(ctx, e.store, tx, *issue, *pr)
		if err != nil {
			return err
		}
		if err := e.closeMerged(ctx, tx, s, pr); err != nil {
			return err
		}
		e.logOnCommit(ctx, "workflow: the boot takes the merge of an issue whose pull request merged before the upgrade", "issue", issue.Key,
			"tree", issue.Tree, "pullRequest", pr.Number, "phase", issue.Phase)
	}
	issues, err = e.store.Issues(ctx, tx)
	if err != nil {
		return err
	}
	// The list is read in this transaction just above, and the loop writes only the merge columns of
	// the issue it reaches and the never-merged confirmation, which record.Issue does not hold, so
	// each listed copy is the issue as it stands: no read again is needed.
	for i := range issues {
		issue := &issues[i]
		if issue.Phase != phase.Verifying || issue.Merge.Complete() {
			continue
		}
		pr, err := e.store.MergePullRequestRow(ctx, tx, issue.Key)
		if err != nil {
			return err
		}
		if err := e.completeSnapshotFromRow(ctx, tx, issue, pr); err != nil {
			return err
		}
	}
	return e.judgeEachVerifying(ctx, tx, issues)
}
