package classify

import (
	"slices"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// issueIn is the issue these tests decide on, standing in at.
func issueIn(at phase.Phase) record.Issue { return record.Issue{Key: "LEGION-208", Phase: at} }

// heldFrom is that issue held from at.
func heldFrom(at phase.Phase) record.Issue {
	return record.Issue{Key: "LEGION-208", Phase: phase.Held, Hold: &record.Hold{From: at}}
}

var (
	// The line of `implementer acceptance:owner reviewer`, whose acceptance the reviewer step follows.
	reviewedAfter = []phase.Phase{phase.Implementing, phase.Accepting, phase.Reviewing, phase.Retro, phase.Merging}
	// The line of `implementer planner`, whose planner's step follows the implementer.
	plannedAfter = []phase.Phase{phase.Implementing, phase.Planning, phase.Retro, phase.Merging}
	// The line of `implementer checker`, whose step of a role the deployment defines follows the
	// implementer.
	checkedAfter = []phase.Phase{phase.Implementing, phase.Step, phase.Retro, phase.Merging}
)

// A confirmed conflict is acted on only when the issue's next step needs a head that merges, and
// the first of R0's reasons that holds is the one the act records (dispatch://INFRA-4374 R0): the
// merge is next in merging, rules the daemon could not read tell it nothing, a base that requires
// a current head holds this one whatever its checks say, and a check the base requires that has
// not passed on the head holds it once no check of the head is running. These rows read no rollup
// of the head's checks (record.HeadChecksUnread), which decides as checks that ended;
// TestConflictNeedsMergeWaitsWhileTheHeadsChecksRun holds the wait while they run. Where the merge
// comes next before merging (MergeComesNext) - retro, or accepting where no step of the task
// follows the acceptance, which on the default steps is every accepting, or held from one of
// them - nothing is acted on, whatever the rules: the conflict waits for merging, where the merger
// merges the base forward. So is a parent held for its children, from merging or from retro: both
// stand at their retro (record.StandsAt). Testing and active review do not request a merge for any
// rule. A
// required context is green by a check run on the head that succeeded, or by a success status the
// record keeps for the head once a settlement stands for it; a failed run, a run or a status of
// another head, and a status kept while no settlement stands for the head are not green. Each
// reason the decision answers is one a merge forward's ask can be queued with, to the role it goes
// to, naming the required checks with no pass where the reason is theirs, so no act can name a
// reason its message cannot state.
func TestConflictNeedsMergeAnswersTheFirstReasonThatHolds(t *testing.T) {
	const head, other = "h2", "h1"
	settled := func(runs []record.AttemptRun, statuses ...record.CommitStatus) record.PullRequest {
		return record.PullRequest{HeadSHA: head, CheckedHead: head, Failing: []string{}, CheckRuns: runs, Statuses: statuses}
	}
	passed := func(name, on string) record.AttemptRun {
		return record.AttemptRun{Name: name, ID: 1, Head: on, Conclusion: record.RunSucceeded}
	}
	failed := record.AttemptRun{Name: "ci", ID: 2, Head: head, Conclusion: record.RunFailed}
	green := settled([]record.AttemptRun{passed("ci", head), passed("pr-title", head)})
	requires := func(contexts ...string) *record.BaseRules { return &record.BaseRules{Required: contexts} }
	strict := &record.BaseRules{Required: []string{"ci"}, Strict: true}
	// A status of ci kept for the head, but recorded while the pull request's checked head is
	// another: no settlement stands for the head, so the status says nothing of it.
	unsettled := record.PullRequest{HeadSHA: head, CheckedHead: other, Failing: []string{},
		Statuses: []record.CommitStatus{keptStatus("ci", record.CommitStatusSuccess, 1, head)}}
	for _, tc := range []struct {
		name  string
		issue record.Issue
		line  []phase.Phase
		pr    record.PullRequest
		rules *record.BaseRules
		want  record.ConflictWhy
	}{
		{"accepting, before the rules are read", issueIn(phase.Accepting), phase.Order, green, nil, ""},
		{"accepting, a required check with no run", issueIn(phase.Accepting), phase.Order, settled(nil), requires("ci"), ""},
		{"retro, every check green", issueIn(phase.Retro), phase.Order, green, requires("ci"), ""},
		{"retro under a strict ruleset", issueIn(phase.Retro), phase.Order, green, strict, ""},
		{"held from accepting", heldFrom(phase.Accepting), phase.Order, green, requires("ci"), ""},
		{"merging under a strict ruleset", issueIn(phase.Merging), phase.Order, green, strict, record.ConflictMergeNext},
		{"merging, every check green", issueIn(phase.Merging), phase.Order, green, requires("ci"), record.ConflictMergeNext},
		{"held from merging", heldFrom(phase.Merging), phase.Order, green, requires("ci"), record.ConflictMergeNext},
		{"held from merging for its children, on the line of the retro beside the merge, under a strict ruleset",
			record.Issue{Key: "LEGION-208", Phase: phase.Held, Hold: &record.Hold{From: phase.Merging, Reason: record.HoldForChildren}},
			[]phase.Phase{phase.Implementing, phase.Reviewing, phase.Merging}, green, strict, ""},
		{"accepting a step follows, every check green", issueIn(phase.Accepting), reviewedAfter, green, requires("ci"), ""},
		{"accepting a step follows, before the rules are read", issueIn(phase.Accepting), reviewedAfter, green, nil, record.ConflictRulesUnread},
		{"accepting a step follows, a required check with no run", issueIn(phase.Accepting), reviewedAfter, settled(nil), requires("ci"), record.ConflictCheckNotGreen},
		{"held from accepting a step follows, a required check with no run", heldFrom(phase.Accepting), reviewedAfter, settled(nil), requires("ci"), record.ConflictCheckNotGreen},
		{"accepting on a line that holds no acceptance, before the rules are read", issueIn(phase.Accepting),
			[]phase.Phase{phase.Implementing, phase.Reviewing, phase.Retro, phase.Merging}, green, nil, record.ConflictRulesUnread},
		{"accepting on the line of the retro beside the merge, a required check with no run", issueIn(phase.Accepting),
			[]phase.Phase{phase.Implementing, phase.Reviewing, phase.Accepting, phase.Merging}, settled(nil), requires("ci"), ""},
		{"retro of a task whose acceptance a step follows, under a strict ruleset", issueIn(phase.Retro), reviewedAfter, green, strict, ""},
		{"merging of a task whose acceptance a step follows", issueIn(phase.Merging), reviewedAfter, green, requires("ci"), record.ConflictMergeNext},
		{"testing, no rules read", issueIn(phase.Testing), phase.Order, green, nil, ""},
		{"reviewing, the read failed under what would be a strict ruleset", issueIn(phase.Reviewing), phase.Order, green,
			&record.BaseRules{Required: []string{"ci"}, Strict: true, Unread: "HTTP 502"}, ""},
		{"implementing, a strict ruleset with every check green", issueIn(phase.Implementing), phase.Order, green, strict, record.ConflictRequiresCurrent},
		{"testing, a required check with no run", issueIn(phase.Testing), phase.Order, settled(nil), requires("ci"), ""},
		{"testing, a required check whose run failed", issueIn(phase.Testing), phase.Order, settled([]record.AttemptRun{failed}), requires("ci"), ""},
		{"held from testing, a required check with no run", heldFrom(phase.Testing), phase.Order, settled(nil), requires("ci"), ""},
		{"testing, a required check with no run under a strict ruleset", issueIn(phase.Testing), phase.Order, settled(nil), strict, ""},
		{"reviewing, a required check with no run", issueIn(phase.Reviewing), phase.Order, settled(nil), requires("ci"), ""},
		{"reviewing, a required check whose run failed", issueIn(phase.Reviewing), phase.Order, settled([]record.AttemptRun{failed}), requires("ci"), ""},
		{"implementing, one of two required checks green", issueIn(phase.Implementing), phase.Order, settled([]record.AttemptRun{passed("ci", head)}), requires("ci", "pr-title"), record.ConflictCheckNotGreen},
		{"implementing, a required check that passed on another head", issueIn(phase.Implementing), phase.Order, settled([]record.AttemptRun{passed("ci", other)}), requires("ci"), record.ConflictCheckNotGreen},
		{"implementing, a required status kept for another head", issueIn(phase.Implementing), phase.Order,
			settled(nil, keptStatus("ci", record.CommitStatusSuccess, 1, other)), requires("ci"), record.ConflictCheckNotGreen},
		{"implementing, a required status that failed", issueIn(phase.Implementing), phase.Order,
			settled(nil, keptStatus("ci", record.CommitStatusFailure, 1, head)), requires("ci"), record.ConflictCheckNotGreen},
		{"implementing, a success status while no settlement stands for the head", issueIn(phase.Implementing), phase.Order, unsettled, requires("ci"), record.ConflictCheckNotGreen},
		{"implementing, every required check green by a run", issueIn(phase.Implementing), phase.Order, green, requires("ci", "pr-title"), ""},
		{"implementing, a required check green by a success status of the settled head", issueIn(phase.Implementing), phase.Order,
			settled([]record.AttemptRun{passed("pr-title", head)}, keptStatus("ci", record.CommitStatusSuccess, 1, head)), requires("ci", "pr-title"), ""},
		{"implementing, a plan with no rulesets: nothing is required", issueIn(phase.Implementing), phase.Order, settled(nil), &record.BaseRules{}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			contexts := GreenContexts(tc.pr)
			got := ConflictNeedsMerge(tc.issue, tc.line, &tc.pr, nil, tc.rules, contexts)
			if got != tc.want {
				t.Fatalf("ConflictNeedsMerge = %q, want %q", got, tc.want)
			}
			if got == "" {
				return
			}
			at := record.StandsAt(tc.issue)
			ask := record.MergeForwardMessage{Role: record.MergeForwardAsker(at), Step: record.MergeForwardAsk, Head: head, Base: "main",
				Phase: at, PullRequest: 42, Why: got}
			if got == record.ConflictCheckNotGreen {
				if ask.Checks = RequiredWithNoPass(tc.rules, contexts); len(ask.Checks) == 0 {
					t.Fatalf("ConflictNeedsMerge = %q, but RequiredWithNoPass names no check for the ask to name", got)
				}
			}
			if _, err := record.NewOutboxRow(tc.issue.Key, ask, time.Date(2026, 11, 19, 1, 0, 0, 0, time.UTC)); err != nil {
				t.Fatalf("the merge forward's ask with why %q cannot be queued: %v", got, err)
			}
		})
	}
}

func TestConflictNeedsMergeAfterTechnicalReviewDependsOnMissingChecks(t *testing.T) {
	const head = "h2"
	issue := record.Issue{Phase: phase.Reviewing}
	reviewer := record.PhaseRow{HandoffRecord: "review", HandoffCommit: head}
	requiresCI := &record.BaseRules{Required: []string{"ci"}, Strict: true}
	for _, tc := range []struct {
		name   string
		checks record.HeadChecks
		runs   []record.AttemptRun
		rules  *record.BaseRules
		want   record.ConflictWhy
	}{
		{name: "required check missing", checks: record.HeadChecksConcluded, rules: requiresCI, want: record.ConflictCheckNotGreen},
		{name: "other check running", checks: record.HeadChecksRunning, rules: requiresCI},
		{name: "rollup unread", checks: record.HeadChecksUnread, rules: requiresCI},
		{name: "required check failed", checks: record.HeadChecksConcluded, runs: []record.AttemptRun{{Name: "ci", Head: head, Conclusion: record.RunFailed}}, rules: requiresCI},
		{name: "required check ran on old head", checks: record.HeadChecksConcluded, runs: []record.AttemptRun{{Name: "ci", Head: "h1"}}, rules: requiresCI, want: record.ConflictCheckNotGreen},
		{name: "rules unread", checks: record.HeadChecksConcluded, want: record.ConflictRulesUnread},
		{name: "rules unread while a check runs", checks: record.HeadChecksRunning},
		{name: "strict rules alone", checks: record.HeadChecksConcluded, rules: &record.BaseRules{Strict: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pr := record.PullRequest{State: record.PullRequestOpen, HeadSHA: head, ConflictingHead: head,
				HeadChecks: tc.checks, CheckRuns: tc.runs}
			if got := ConflictNeedsMerge(issue, phase.Order, &pr, &reviewer, tc.rules, GreenContexts(pr)); got != tc.want {
				t.Errorf("ConflictNeedsMerge = %q, want %q", got, tc.want)
			}
		})
	}
	// Held from reviewing is no technical handoff: the reviewer's round defers the conflict.
	t.Run("held from reviewing", func(t *testing.T) {
		held := record.Issue{Phase: phase.Held, Hold: &record.Hold{From: phase.Reviewing}}
		pr := record.PullRequest{State: record.PullRequestOpen, HeadSHA: head, ConflictingHead: head}
		if got := ConflictNeedsMerge(held, phase.Order, &pr, &reviewer, nil, nil); got != "" {
			t.Errorf("ConflictNeedsMerge = %q, want none", got)
		}
	})
}

// A head that conflicts with its base can still have checks running, and a merge pushed onto it
// while they run cancels them. So in each phase where ConflictNeedsMerge
// decides a confirmed conflict by the base's rules - implementing, a planner's step after the
// implementer, a step of a role the deployment defines, and an acceptance a step of the task
// follows - and held from each, a required check with no pass on the head asks for nothing while
// the read shows a check of the head running (record.HeadChecksRunning), and asks for the merge
// (record.ConflictCheckNotGreen) once the read shows the checks ended, naming the required check
// with no pass (RequiredWithNoPass). A read that gave no rollup decides as one that
// showed the checks ended. The other reasons keep their order and their answers while the checks
// run: the merge is next in merging, and rules the daemon could not read or a base that requires
// a current head ask for the merge at once; a head whose every required check passed asks for
// nothing, and so do testing, reviewing, retro and an acceptance no step of the task follows.
func TestConflictNeedsMergeWaitsWhileTheHeadsChecksRun(t *testing.T) {
	const head = "h2"
	// The base requires ci and lint; ci passed on the head, and lint has no result on it.
	requires := &record.BaseRules{Required: []string{"ci", "lint"}}
	passedAlone := &record.BaseRules{Required: []string{"ci"}}
	strict := &record.BaseRules{Required: []string{"ci", "lint"}, Strict: true}
	type row struct {
		name   string
		issue  record.Issue
		line   []phase.Phase
		checks record.HeadChecks
		rules  *record.BaseRules
		want   record.ConflictWhy
	}
	var rows []row
	for _, at := range []struct {
		name  string
		issue record.Issue
		line  []phase.Phase
	}{
		{"implementing", issueIn(phase.Implementing), phase.Order},
		{"held from implementing", heldFrom(phase.Implementing), phase.Order},
		{"a planner's step after the implementer", issueIn(phase.Planning), plannedAfter},
		{"held from a planner's step after the implementer", heldFrom(phase.Planning), plannedAfter},
		{"a step of a role the deployment defines", issueIn(phase.Step), checkedAfter},
		{"held from a step of a role the deployment defines", heldFrom(phase.Step), checkedAfter},
		{"accepting a step follows", issueIn(phase.Accepting), reviewedAfter},
		{"held from accepting a step follows", heldFrom(phase.Accepting), reviewedAfter},
	} {
		rows = append(rows,
			row{at.name + ", a check of the head running", at.issue, at.line, record.HeadChecksRunning, requires, ""},
			row{at.name + ", the head's checks ended", at.issue, at.line, record.HeadChecksConcluded, requires, record.ConflictCheckNotGreen})
	}
	rows = append(rows,
		row{"implementing, no rollup read", issueIn(phase.Implementing), phase.Order, record.HeadChecksUnread, requires, record.ConflictCheckNotGreen},
		row{"implementing, every required check passed while another check runs", issueIn(phase.Implementing), phase.Order, record.HeadChecksRunning, passedAlone, ""},
		row{"implementing, the base's rules unread while a check runs", issueIn(phase.Implementing), phase.Order, record.HeadChecksRunning, nil, record.ConflictRulesUnread},
		row{"implementing, the read of the base's rules failed while a check runs", issueIn(phase.Implementing), phase.Order, record.HeadChecksRunning,
			&record.BaseRules{Required: []string{"ci", "lint"}, Unread: "HTTP 502"}, record.ConflictRulesUnread},
		row{"accepting a step follows, the base's rules unread while a check runs", issueIn(phase.Accepting), reviewedAfter, record.HeadChecksRunning, nil, record.ConflictRulesUnread},
		row{"implementing, a strict ruleset while a check runs", issueIn(phase.Implementing), phase.Order, record.HeadChecksRunning, strict, record.ConflictRequiresCurrent},
		row{"held from a planner's step after the implementer, a strict ruleset while a check runs", heldFrom(phase.Planning), plannedAfter, record.HeadChecksRunning, strict, record.ConflictRequiresCurrent},
		row{"merging while a check runs", issueIn(phase.Merging), phase.Order, record.HeadChecksRunning, requires, record.ConflictMergeNext},
		row{"held from merging while a check runs", heldFrom(phase.Merging), phase.Order, record.HeadChecksRunning, requires, record.ConflictMergeNext},
		row{"testing while a check runs", issueIn(phase.Testing), phase.Order, record.HeadChecksRunning, requires, ""},
		row{"testing, the head's checks ended", issueIn(phase.Testing), phase.Order, record.HeadChecksConcluded, requires, ""},
		row{"reviewing while a check runs", issueIn(phase.Reviewing), phase.Order, record.HeadChecksRunning, requires, ""},
		row{"retro while a check runs", issueIn(phase.Retro), phase.Order, record.HeadChecksRunning, requires, ""},
		row{"accepting no step follows while a check runs", issueIn(phase.Accepting), phase.Order, record.HeadChecksRunning, requires, ""},
		row{"accepting no step follows, a strict ruleset while a check runs", issueIn(phase.Accepting), phase.Order, record.HeadChecksRunning, strict, ""},
	)
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			pr := record.PullRequest{State: record.PullRequestOpen, HeadSHA: head, ConflictingHead: head, CheckedHead: head, Failing: []string{},
				HeadChecks: tc.checks, CheckRuns: []record.AttemptRun{{Name: "ci", ID: 1, Head: head, Conclusion: record.RunSucceeded}}}
			green := GreenContexts(pr)
			got := ConflictNeedsMerge(tc.issue, tc.line, &pr, nil, tc.rules, green)
			if got != tc.want {
				t.Fatalf("ConflictNeedsMerge = %q, want %q", got, tc.want)
			}
			if got != record.ConflictCheckNotGreen {
				return
			}
			if named := RequiredWithNoPass(tc.rules, green); !slices.Equal(named, []string{"lint"}) {
				t.Fatalf("RequiredWithNoPass = %q, want the one required check with no pass on the head, lint", named)
			}
		})
	}
}

// A merge-state read that finds a head conflicting reads the head's checks wherever the decision
// on the conflict reads them: in each phase where ConflictNeedsMerge
// decides by the base's rules, and held from each, since a required check with no pass waits
// there while a check of the head runs; and in reviewing itself after a technical handoff at the
// head, where technicalReviewNeedsMerge decides on concluded checks alone. Nowhere else does the
// decision read them: testing, reviewing without that handoff or held from it, retro, merging, and
// an acceptance no step of the task follows. It is asked at the read that confirms the conflict as
// well as at a later read, so a pull request whose record does not name the head as conflicting
// yet answers as one that does.
func TestAConfirmedConflictReadsTheHeadsChecks(t *testing.T) {
	const head = "h2"
	handoff := &record.PhaseRow{HandoffRecord: "review", HandoffCommit: head}
	olderHandoff := &record.PhaseRow{HandoffRecord: "review", HandoffCommit: "h1"}
	decided := &record.PhaseRow{HandoffRecord: "review", HandoffCommit: head, Decision: &record.ReviewDecision{State: "approved", Head: head}}
	for _, tc := range []struct {
		name     string
		issue    record.Issue
		line     []phase.Phase
		reviewer *record.PhaseRow
		want     bool
	}{
		{"implementing", issueIn(phase.Implementing), phase.Order, nil, true},
		{"held from implementing", heldFrom(phase.Implementing), phase.Order, nil, true},
		{"a planner's step after the implementer", issueIn(phase.Planning), plannedAfter, nil, true},
		{"held from a planner's step after the implementer", heldFrom(phase.Planning), plannedAfter, nil, true},
		{"a step of a role the deployment defines", issueIn(phase.Step), checkedAfter, nil, true},
		{"held from a step of a role the deployment defines", heldFrom(phase.Step), checkedAfter, nil, true},
		{"accepting a step follows", issueIn(phase.Accepting), reviewedAfter, nil, true},
		{"held from accepting a step follows", heldFrom(phase.Accepting), reviewedAfter, nil, true},
		{"reviewing after a technical handoff at the head", issueIn(phase.Reviewing), phase.Order, handoff, true},
		{"reviewing with no technical handoff", issueIn(phase.Reviewing), phase.Order, nil, false},
		{"reviewing after a technical handoff at an older head", issueIn(phase.Reviewing), phase.Order, olderHandoff, false},
		{"reviewing after a decision on the head", issueIn(phase.Reviewing), phase.Order, decided, false},
		{"held from reviewing after a technical handoff at the head", heldFrom(phase.Reviewing), phase.Order, handoff, false},
		{"testing", issueIn(phase.Testing), phase.Order, nil, false},
		{"held from testing", heldFrom(phase.Testing), phase.Order, nil, false},
		{"retro", issueIn(phase.Retro), phase.Order, nil, false},
		{"retro of a task whose acceptance a step follows", issueIn(phase.Retro), reviewedAfter, nil, false},
		{"merging", issueIn(phase.Merging), phase.Order, nil, false},
		{"held from merging", heldFrom(phase.Merging), phase.Order, nil, false},
		{"accepting no step follows", issueIn(phase.Accepting), phase.Order, nil, false},
		{"held from accepting no step follows", heldFrom(phase.Accepting), phase.Order, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, read := range []struct {
				name string
				pr   record.PullRequest
			}{
				{"the confirmed conflict", record.PullRequest{State: record.PullRequestOpen, HeadSHA: head, ConflictingHead: head}},
				{"the read that confirms it", record.PullRequest{State: record.PullRequestOpen, HeadSHA: head,
					ConflictRead: &record.ConflictRead{Head: head, Base: "main"}}},
			} {
				if got := ConflictReadsHeadChecks(tc.issue, tc.line, tc.reviewer, read.pr); got != tc.want {
					t.Errorf("at %s, ConflictReadsHeadChecks = %t, want %t", read.name, got, tc.want)
				}
			}
		})
	}
}
