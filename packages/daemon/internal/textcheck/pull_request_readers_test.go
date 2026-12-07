package textcheck

// The list of every reader of an issue's pull request stands here, beside the list of the readers
// of phase.RoleFor (role_for_readers_test.go), for the same reason: it reads every Go file of
// packages/daemon, test files included, for the test names the list points at, and a test of
// internal/record or internal/workflow that read them would put every test file of the module on
// the filter of the daemon's Go job.
//ci:reads packages/daemon/**/*.go walks every .go file under packages/daemon (../..) and TestEveryReaderOfAnIssuesPullRequestNamesWhichTasksItReads parses each one

import (
	"go/ast"
	"slices"
	"testing"
)

// pullRequestReader is what the reader list pins for one site: each read of an issue's pull request
// the function makes, in the order the source holds them (pullRequestReads); the class of what it
// must read, one of the pullRequestClass values; the part of the plan that makes it read that
// class (P2 for the readers this part moved); and the behaviour test that holds it, which that part
// writes.
type pullRequestReader struct {
	reads []string
	class pullRequestClass
	part  string
	test  string
}

// pullRequestClass is what a reader of an issue's pull request must read. Every class but theIssues
// names whose pull request among the tasks of the issue the reader reads.
type pullRequestClass string

const (
	// theIssues is the issue's own pull request, its row on the issue's branch
	// (record.Store.PullRequest, PullRequestRow): the one row of an issue of one task. A reader of
	// this class is one a later part moves to the class of the table, the part its row names.
	theIssues pullRequestClass = "the issue's, which a later part moves"
	// theMerge is the pull request of the task that merges, the one task of the plan that no task
	// needs (record.Store.MergePullRequest, or its row alone, MergePullRequestRow): the issue's merge,
	// which finishes its merging, closes it and opens its production check; the issue's own for a
	// plan of one task and a run with no plan rows.
	theMerge pullRequestClass = "the task that merges"
	// itsBranch is the row of the branch the pull request a fact or a write names is on: the row a
	// write keyed by the issue and the branch replaces (record.Store.PutPullRequest), so the
	// pull request of one task never takes the place of another's; the branch a missing pull
	// request is told for, its task's; and the row of the pull request a read follows the head of,
	// its task's own.
	itsBranch pullRequestClass = "the row of its own branch"
	// itsNumber is the row of the pull request number a merge-forward message or a conflict notice
	// carries (record.MergeForwardMessage.PullRequest, record.ConflictDelivery.Number), or the second
	// read of a conflicting head reads again (record.ConflictConfirm.Number, the outbox's
	// conflictConfirm), whichever task's it is.
	itsNumber pullRequestClass = "the number its message names"
	// itsFact is the row of the pull request number a fact names, among the rows of each task of the
	// issue (record.Store.TaskPullRequests).
	itsFact pullRequestClass = "the number its fact names, among each task's"
	// itsScope is the pull request of the task a step handler's scope is read for
	// (record.Store.PullRequestOfTask, or its row alone among each task's rows,
	// TaskPullRequestRows): the held task a retry releases, the task whose step a promotion starts,
	// the task whose step a move enters, the task whose start a parent's wait holds; the issue's own
	// for a plan of one task and a run with no plan rows.
	itsScope pullRequestClass = "the task its scope is read for"
	// itsAgent is the pull request of the task whose running step the agent of a role holds
	// (workflow's agentTask, record.Issue.StepOfAgent), read whole (PullRequestOfTask) or as its
	// row alone among each task's rows (TaskPullRequestRows, or through the scope of the completion
	// the agent sends, Engine.scopePullRequestRow); the issue's own for a plan of one task and a run
	// with no plan rows.
	itsAgent pullRequestClass = "the task its role's agent works"
	// itsAct is the pull request of the task an act moves, read as its row alone through the act's
	// scope (Engine.scopePullRequestRow): the task a move back or a sign-off names, else the one
	// task that stands at the owner's act (workflow's actScope, which refuses TASK_REQUIRED where
	// two do), else for a worker's move back the task of the step its agent runs (backwardScope);
	// the issue's own for a plan of one task and a run with no plan rows.
	itsAct pullRequestClass = "the task its act moves"
	// itsRead is the pull request of the task the per-issue read judges (daemon's judgedTask): the
	// task a completion names, else the task of the step the implementer's phases row runs, else
	// the task that merges; the issue's own for a run with no plan rows.
	itsRead pullRequestClass = "the named task's, else the implementer's, else the one that merges"
	// eachTask is the pull request of each task of the issue (record.Store.TaskPullRequests): a write
	// that ends the work of every task, as a leave does.
	eachTask pullRequestClass = "each task's"
)

// pullRequestReads are the reads of the record whose call the list counts: the two reads of the
// issue's own pull request, which later parts move away from, and the reads of one task's, the
// task that merges, each task's and one branch's, each whole and as its row alone where a reader
// has one. The workflow's reads of the pull request of a scope's task, whole
// (Engine.scopePullRequest) and as its row alone (Engine.scopePullRequestRow), are two too, so
// each handler that reads its task's pull request through one is a row of its own, with the class
// of the task its scope is.
var pullRequestReads = []string{
	"PullRequest", "PullRequestRow",
	"PullRequestOfTask", "MergePullRequest", "MergePullRequestRow", "TaskPullRequests", "TaskPullRequestRows",
	"PullRequestOnBranch", "PullRequestRowOnBranch",
	"scopePullRequest", "scopePullRequestRow",
}

// issuePullRequestReads are the two reads of pullRequestReads of the issue's own pull request,
// which a reader of class theIssues reads and no reader of another class does.
var issuePullRequestReads = []string{"PullRequest", "PullRequestRow"}

// pullRequestReaders is every non-test reader of an issue's pull request in the daemon, with the
// class of what it must read, the part that moves it there and the behaviour test of that part. A
// reader is a call of one of pullRequestReads, or such a read passed as a value to a function that
// calls it (workflow's mergeForwardPullRequest). The readers of class theIssues read the issue's own
// pull request, which is the one pull request of an issue of one task, and each later part
// changes the class of the rows it moves; part P8 deletes the issue's reads, and from then no row
// of class theIssues is left.
//
// A reader this list does not hold fails the test, and so does a row whose function no longer
// reads what the row pins, so a new reader is decided rather than reading whichever row of the
// issue comes first.
var pullRequestReaders = map[readerSite]pullRequestReader{
	{file: "internal/admit/admit.go", fn: "Admission.readmit"}: {reads: []string{"PullRequest"}, class: theIssues, part: "P8",
		test: "TestAReadmittedOrphanCarriesEachTasksPullRequest"},
	{file: "internal/api/handoff_position.go", fn: "server.handoffPosition"}: {reads: []string{"TaskPullRequestRows"}, class: itsAgent, part: "P5",
		test: "TestACompletionsKeyNamesItsTasksPhase"},
	{file: "internal/daemon/conflict_confirm.go", fn: "outbox.conflictConfirm"}: {reads: []string{"TaskPullRequestRows"}, class: itsNumber, part: "P5",
		test: "TestAConflictSecondReadRowReadsTheHeadAgain"},
	{file: "internal/daemon/issue_reads.go", fn: "issueRecord"}: {reads: []string{"TaskPullRequestRows"}, class: itsRead, part: "P5",
		test: "TestTheReadJudgesTheNamedTaskElseTheImplementersElseTheOneThatMerges"},
	{file: "internal/daemon/pull_request_reads.go", fn: "workflowRuntime.openRecord"}: {reads: []string{"PullRequestRowOnBranch"}, class: itsBranch, part: "P5",
		test: "TestTheStartReadReadsTheOpenPullRequestOfEachTask"},
	{file: "internal/daemon/repositories.go", fn: "workflowRuntime.recordWithPullRequest"}: {reads: []string{"PullRequest"}, class: theIssues, part: "P8",
		test: "TestARepositoryCorrectionMovesEachTasksPullRequest"},
	{file: "internal/daemon/specs.go", fn: "workflowRuntime.reviewHead"}: {reads: []string{"PullRequest"}, class: theIssues, part: "P7",
		test: "TestAStartReadsItsTasksPullRequestOnce"},
	{file: "internal/record/record.go", fn: "FillIdleClaims"}: {reads: []string{"MergePullRequestRow"}, class: theMerge, part: "P2",
		test: "TestTheIdleViewReadsTheMergingTasksPullRequest"},
	{file: "internal/workflow/awaiting_children.go", fn: "Engine.childrenHoldingSamePhaseStart"}: {reads: []string{"scopePullRequest"}, class: itsScope, part: "P4",
		test: "TestParentWaitsHoldsEveryPhaseStart"},
	{file: "internal/workflow/awaiting_children.go", fn: "Engine.StopForChildren"}: {reads: []string{"TaskPullRequestRows"}, class: itsScope, part: "P4",
		test: "TestParentWaitsHoldsEveryPhaseStart"},
	{file: "internal/workflow/awaiting_children.go", fn: "Engine.ReturnFromChildren"}: {reads: []string{"TaskPullRequestRows"}, class: itsScope, part: "P4",
		test: "TestParentWaitsHoldsEveryPhaseStart"},
	{file: "internal/workflow/conflict_notice.go", fn: "ConflictNoticeAt"}: {reads: []string{"TaskPullRequestRows"}, class: itsNumber, part: "P4",
		test: "TestAConflictOfATaskOfAnotherRoleIsAskedForItsOwnPullRequest"},
	{file: "internal/workflow/conflict_notice.go", fn: "Engine.conflictNoticesAtLaunch"}: {reads: []string{"TaskPullRequestRows"}, class: itsAgent, part: "P4",
		test: "TestAConflictOfATaskOfAnotherRoleIsAskedForItsOwnPullRequest"},
	{file: "internal/workflow/conflict_notice.go", fn: "ConflictNoticeEnded"}: {reads: []string{"TaskPullRequestRows"}, class: itsNumber, part: "P4",
		test: "TestAConflictOfATaskOfAnotherRoleIsAskedForItsOwnPullRequest"},
	{file: "internal/workflow/cutover_merger_repair.go", fn: "Engine.cutoverStoppedMerger"}: {reads: []string{"MergePullRequestRow"}, class: theMerge, part: "P4",
		test: "TestTheMergeOfAnIssueIsItsMergingTasksPullRequest"},
	{file: "internal/workflow/effects.go", fn: "phaseFinishedBy"}: {reads: []string{"MergePullRequestRow"}, class: theMerge, part: "P4",
		test: "TestTheMergeOfAnIssueIsItsMergingTasksPullRequest"},
	{file: "internal/workflow/engine.go", fn: "Engine.handoff"}: {reads: []string{"scopePullRequestRow"}, class: itsAgent, part: "P5",
		test: "TestTwoCompletionsOfOneRoleAreOfTheirOwnTasks"},
	{file: "internal/workflow/engine.go", fn: "Engine.backward"}: {reads: []string{"scopePullRequestRow"}, class: itsAct, part: "P5",
		test: "TestAWorkersMoveBackOfAPlanOfOneTaskNamesItsTask"},
	{file: "internal/workflow/engine.go", fn: "Engine.signOff"}: {reads: []string{"scopePullRequestRow"}, class: itsAct, part: "P5",
		test: "TestASignOffNamesItsTask"},
	{file: "internal/workflow/engine.go", fn: "Engine.SignOffRefusal"}: {reads: []string{"scopePullRequestRow"}, class: itsAct, part: "P5",
		test: "TestASignOffNamesItsTask"},
	{file: "internal/workflow/linger.go", fn: "Engine.leave"}: {reads: []string{"MergePullRequestRow", "MergePullRequestRow"}, class: theMerge, part: "P4",
		test: "TestTheMergeOfAnIssueIsItsMergingTasksPullRequest"},
	{file: "internal/workflow/linger.go", fn: "Engine.closeCheckOfARunThatLeft"}: {reads: []string{"MergePullRequestRow"}, class: theMerge, part: "P4",
		test: "TestTheMergeOfAnIssueIsItsMergingTasksPullRequest"},
	{file: "internal/workflow/linger.go", fn: "Engine.unfinishedHandOvers"}: {reads: []string{"MergePullRequestRow"}, class: theMerge, part: "P4",
		test: "TestTheMergeOfAnIssueIsItsMergingTasksPullRequest"},
	{file: "internal/workflow/merge_forward.go", fn: "Engine.mergeForwardOnEntry"}: {reads: []string{"PullRequestOfTask"}, class: itsScope, part: "P4",
		test: "TestAConflictOfATaskOfAnotherRoleIsAskedForItsOwnPullRequest"},
	{file: "internal/workflow/merge_forward.go", fn: "Engine.holdSentWorker"}: {reads: []string{"TaskPullRequestRows"}, class: itsAgent, part: "P4",
		test: "TestAConflictOfATaskOfAnotherRoleIsAskedForItsOwnPullRequest"},
	{file: "internal/workflow/merge_forward.go", fn: "askAgain"}: {reads: []string{"TaskPullRequestRows"}, class: itsAgent, part: "P4",
		test: "TestAConflictOfATaskOfAnotherRoleIsAskedForItsOwnPullRequest"},
	{file: "internal/workflow/merge_forward.go", fn: "recordAskEnd"}: {reads: []string{"TaskPullRequests"}, class: itsNumber, part: "P2",
		test: "TestAnAskEndAndAConflictConfirmWriteOnlyTheirOwnTasksRow"},
	{file: "internal/workflow/merge_forward.go", fn: "Engine.owedAskClause"}: {reads: []string{"PullRequestOfTask"}, class: itsAgent, part: "P4",
		test: "TestAConflictOfATaskOfAnotherRoleIsAskedForItsOwnPullRequest"},
	{file: "internal/workflow/merge_forward.go", fn: "Engine.clearMergeForward"}: {reads: []string{"TaskPullRequests"}, class: eachTask, part: "P4",
		test: "TestALeaveClearsTheMergeForwardOfEachTasksPullRequest"},
	{file: "internal/workflow/merge_forward.go", fn: "MergeForwardAt"}: {reads: []string{"TaskPullRequestRows"}, class: itsNumber, part: "P2",
		test: "TestAMergeForwardMessageIsJudgedAgainstTheRowItsNumberNames"},
	{file: "internal/workflow/merge_forward.go", fn: "Engine.conflictConfirmDone"}: {reads: []string{"TaskPullRequests"}, class: itsFact, part: "P2",
		test: "TestAnAskEndAndAConflictConfirmWriteOnlyTheirOwnTasksRow"},
	{file: "internal/workflow/next_change.go", fn: "Engine.changeOpenedNoPullRequest"}: {reads: []string{"MergePullRequestRow"}, class: theMerge, part: "P4",
		test: "TestTheMergeOfAnIssueIsItsMergingTasksPullRequest"},
	{file: "internal/workflow/plan_stop.go", fn: "Engine.startAtFirstStep"}: {reads: []string{"PullRequestRow"}, class: theIssues, part: "P7",
		test: "TestAResumedStepNamesItsTasksPullRequest"},
	{file: "internal/workflow/pullrequest.go", fn: "Engine.putPullRequest"}: {reads: []string{"PullRequestRowOnBranch"}, class: itsBranch, part: "P5",
		test: "TestAReviewOfOneTasksPullRequestMovesThatTask"},
	{file: "internal/workflow/pullrequest.go", fn: "Engine.pullRequestOpened"}: {reads: []string{"PullRequestOnBranch"}, class: itsBranch, part: "P5",
		test: "TestAFactOfThePullRequestOnTheIssuesBranchReachesTheTaskThatHoldsIt"},
	{file: "internal/workflow/pullrequest.go", fn: "MergingAt"}: {reads: []string{"MergePullRequestRow"}, class: theMerge, part: "P4",
		test: "TestTheMergeOfAnIssueIsItsMergingTasksPullRequest"},
	{file: "internal/workflow/pullrequest.go", fn: "Engine.pullRequestMissing"}: {reads: []string{"PullRequestRowOnBranch"}, class: itsBranch, part: "P5",
		test: "TestAMissingPullRequestIsOfTheCompletingTask"},
	{file: "internal/workflow/resume.go", fn: "Engine.sweepMerged"}: {reads: []string{"MergePullRequestRow", "MergePullRequestRow"}, class: theMerge, part: "P4",
		test: "TestTheMergeOfAnIssueIsItsMergingTasksPullRequest"},
	{file: "internal/workflow/retro.go", fn: "Engine.taskPullRequest"}: {reads: []string{"PullRequestRow"}, class: theIssues, part: "P7",
		test: "TestAStartReadsItsTasksPullRequestOnce"},
	{file: "internal/workflow/retro_hold.go", fn: "Engine.StartHeldRetro"}: {reads: []string{"scopePullRequestRow"}, class: itsScope, part: "INFRA-6539 slice 1",
		test: "TestTheReleaseOfAHeldParentOfTwoTasksNamesTheMergingTasksPullRequest"},
	{file: "internal/workflow/review.go", fn: "Engine.askMergeState"}: {reads: []string{"PullRequestRow"}, class: theIssues, part: "P5",
		test: "TestTheReadAfterACompletionJudgesTheCompletingTasksPullRequest"},
	{file: "internal/workflow/run_end.go", fn: "Engine.mergeCanLand"}: {reads: []string{"MergePullRequestRow"}, class: theMerge, part: "P4",
		test: "TestTheMergeOfAnIssueIsItsMergingTasksPullRequest"},
	{file: "internal/workflow/scope.go", fn: "Engine.scopePullRequest"}: {reads: []string{"PullRequestOfTask"}, class: itsScope, part: "P4",
		test: "TestARetryOfATaskOfAnotherRoleIsToldItsOwnPullRequest"},
	{file: "internal/workflow/scope.go", fn: "Engine.scopePullRequestRow"}: {reads: []string{"TaskPullRequestRows"}, class: itsScope, part: "P5",
		test: "TestTwoCompletionsOfOneRoleAreOfTheirOwnTasks"},
	{file: "internal/workflow/tasks.go", fn: "Engine.startReady"}: {reads: []string{"scopePullRequest"}, class: itsScope, part: "P4",
		test: "TestAParentOfTwoTasksOfTwoRolesWaitsHoldingTheStartOfOne"},
}

// The reader list is complete, each reader reads what its row pins,
// and nothing reads an issue's pull request that this test does not hold. A row of class theIssues
// reads only the issue's own pull request and names the later part that moves it; a row of any
// other class reads none of it and names a behaviour test that a test file of the daemon declares.
// The daemon's packages are parsed from the module root by the walk the test of the readers of
// RoleFor parses them with (walkDaemonSources); test files are left out of the reader list and read
// for the test names the list points at.
func TestEveryReaderOfAnIssuesPullRequestNamesWhichTasksItReads(t *testing.T) {
	found := map[readerSite][]string{}
	declared := walkDaemonSources(t, func(site readerSite, node ast.Node) {
		for _, read := range pullRequestReadsIn(node) {
			found[site] = append(found[site], read)
		}
	})

	for _, site := range sortedSites(pullRequestReaders) {
		pinned := pullRequestReaders[site]
		reads, ok := found[site]
		switch {
		case !ok:
			t.Errorf("%s's %s reads an issue's pull request in this test's table and not in the source: remove the entry, or name the function that reads it now", site.file, site.fn)
		case !slices.Equal(reads, pinned.reads):
			t.Errorf("%s's %s reads %v, want the %v this test's table pins: decide which task's pull request each read must read", site.file, site.fn, reads, pinned.reads)
		}
		issues := slices.ContainsFunc(pinned.reads, func(read string) bool { return slices.Contains(issuePullRequestReads, read) })
		switch {
		case pinned.class == theIssues && (pinned.part == "P2" || slices.ContainsFunc(pinned.reads, func(read string) bool { return !slices.Contains(issuePullRequestReads, read) })):
			t.Errorf("%s's %s is of the class %q and pins %v of part %s, want the issue's own reads alone and the later part that moves it", site.file, site.fn, pinned.class, pinned.reads, pinned.part)
		case pinned.class != theIssues && issues:
			t.Errorf("%s's %s is of the class %q and pins %v, which read the issue's own pull request: read the pull request its class names", site.file, site.fn, pinned.class, pinned.reads)
		case pinned.class != theIssues && !declared[pinned.test]:
			t.Errorf("%s's %s names the behaviour test %s, which no test file of the daemon declares", site.file, site.fn, pinned.test)
		}
	}
	for _, site := range sortedSites(found) {
		if _, pinned := pullRequestReaders[site]; !pinned {
			t.Errorf("%s's %s reads %v and is in no entry of this test's table: decide which task's pull request it must read, and write the site, its class, the part and the test that holds it here",
				site.file, site.fn, found[site])
		}
	}
}

// pullRequestReadsIn is each read of pullRequestReads under node, in source order: a call of one
// through a selector (store.MergePullRequest(ctx, tx, key)), or one passed as a value
// (e.store.TaskPullRequestRows). PullRequest is a type of package record and a field of a
// merge-forward message too, so only its call with the three arguments of the read (ctx, tx and
// the issue) is one.
func pullRequestReadsIn(node ast.Node) []string {
	var reads []string
	called := map[*ast.SelectorExpr]bool{}
	ast.Inspect(node, func(node ast.Node) bool {
		switch read := node.(type) {
		case *ast.CallExpr:
			selector, ok := read.Fun.(*ast.SelectorExpr)
			if !ok || !slices.Contains(pullRequestReads, selector.Sel.Name) {
				return true
			}
			called[selector] = true
			if selector.Sel.Name != "PullRequest" || len(read.Args) == 3 {
				reads = append(reads, selector.Sel.Name)
			}
		case *ast.SelectorExpr:
			if !called[read] && read.Sel.Name != "PullRequest" && slices.Contains(pullRequestReads, read.Sel.Name) {
				reads = append(reads, read.Sel.Name)
			}
		}
		return true
	})
	return reads
}
