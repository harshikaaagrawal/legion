package daemon

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
)

// phaseRowsRecords is records whose Phases answers rows for every issue, so a reader of an
// issue's phases rows can be handed several rows of one role in any order. Every other read is
// the embedded store's.
type phaseRowsRecords struct {
	record.Store
	rows []record.PhaseRow
}

func (r phaseRowsRecords) Phases(context.Context, pgx.Tx, string) ([]record.PhaseRow, error) {
	return r.rows, nil
}

// Of a run with no plan rows, the missing pull request is told at the commit of the implementer's
// row now (record.PhaseRowOf), the row with the highest entry, and at no commit another row of the
// role holds, whether that row comes before it or after it.
func TestAMissingPullRequestIsToldAtTheImplementersRowNow(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	seedUnrecorded(t, pool, "step-3-head")
	collector := &factCollector{}
	w := &workflowRuntime{pool: pool, handlers: []intake.Handler{collector}, dispatchProject: "CAPTURE", log: quietLogger(),
		records: phaseRowsRecords{Store: record.NewStore(), rows: []record.PhaseRow{
			{Issue: "CAPTURE-1", Role: claim.RoleImplementer, StepTask: "a", StepPlace: 1, Entry: 1, HandoffCommit: "step-1-head"},
			{Issue: "CAPTURE-1", Role: claim.RoleImplementer, StepTask: "a", StepPlace: 3, Entry: 3, HandoffCommit: "step-3-head"},
			{Issue: "CAPTURE-1", Role: claim.RoleImplementer, StepTask: "a", StepPlace: 2, Entry: 2, HandoffCommit: "step-2-head"},
		}}}
	// A run with no plan rows: the read judges the issue's own work on the issue's branch.
	issue := record.Issue{Key: "CAPTURE-1", Project: "CAPTURE", GitHubRepo: "acme/widgets", Phase: phase.Implementing, Generation: 1}
	w.tellMissing(context.Background(), issueRecords{issue: &issue, branch: claim.IssueBranch(issue.Key), judged: true}, nil)
	if len(collector.facts) != 1 {
		t.Fatalf("the read applied %d facts, want one: %+v", len(collector.facts), collector.facts)
	}
	if missing, ok := collector.facts[0].(intake.PullRequestMissing); !ok || missing.HandoffCommit != "step-3-head" {
		t.Fatalf("the read applied %+v, want the missing pull request told at step-3-head, the commit of the implementer's row now", collector.facts[0])
	}
}

// Of a plan of several tasks, the missing pull request of a task is told at the commit of that
// task's own implementer's step (record.StepRowOf, on the step tellMissing's implementing found),
// the row the workflow compares the fact's commit with (workflow's pullRequestMissing), whatever
// row of the role stands above it. CAPTURE-1's tasks a and b stand at their implementer's steps:
// b's implementer completed at handoff-b with no pull request recorded on b's branch
// legion/CAPTURE-1.b, where GitHub lists none either, and a's implementer started since, so a's
// row, which holds no commit, is the implementer's row now (record.PhaseRowOf). The read of b's
// pull request after b's completion, and the daemon's start read, each list b's branch alone and
// tell the architect pull-request-missing naming legion/CAPTURE-1.b and handoff-b.
//
// The faults it catches are the read telling the commit of the implementer's row now, a's, which
// holds none, so no fact is applied and nobody is told that b's pull request is missing (its
// control: `if false {` in place of `if recorded.planned {` in tellMissing in
// internal/daemon/issue_reads.go, so the commit is read off `record.PhaseRowOf(rows,
// claim.RoleImplementer)` for every run, under which neither read tells anything); and the start
// reading the task of the implementer's row now, a's, in b's place (its control: the read the
// start makes of each task that handed off with no task named, `taskRead{issue:
// handedOff.Issue.Key}` in issuesInWorkflow in internal/daemon/issue_reads.go, under which the
// start lists a's branch legion/CAPTURE-1 and tells nothing).
func TestAMissingPullRequestIsToldAtItsOwnTasksImplementerWhileAnotherTasksRowIsNewer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		read func(w *workflowRuntime) error
	}{
		{"the read after b's completion", func(w *workflowRuntime) error {
			_, err := w.readIssuePullRequest(context.Background(), "CAPTURE-1", "b")
			return err
		}},
		{"the start read", func(w *workflowRuntime) error {
			w.readIssuesAtStart(context.Background())
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pool := isolatedOutboxPool(t)
			seedTasks(t, pool, []string{"a", "b"}, "")
			if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
				return record.NewStore().PutPhase(ctx, tx, record.PhaseRow{Issue: "CAPTURE-1", Role: claim.RoleImplementer, Claim: "implement-claim-a",
					StepTask: "a", StepPlace: 1, Entry: 1})
			}); err != nil {
				t.Fatalf("seed the row of a's implementer's step above b's: %v", err)
			}
			server, listed := listingStandIn(t)
			w := readRuntime(pool, server.URL, quietLogger())

			err := tc.read(w)
			if got := listed(); err != nil || len(got) != 1 || got[0] != "acme:legion/CAPTURE-1.b" {
				t.Fatalf("the read listed the open pull requests on %v, %v; want b's branch alone, no error", got, err)
			}
			reasons := noticeReasons(t, pool, "pull-request-missing")
			if len(reasons) != 1 || !strings.Contains(reasons[0], "legion/CAPTURE-1.b") || !strings.Contains(reasons[0], "handoff-b") {
				t.Fatalf("the read told pull-request-missing %q, want one naming b's branch legion/CAPTURE-1.b and b's handoff commit handoff-b", reasons)
			}
		})
	}
}

// A conflicting head's read reads the head's checks wherever the decision on the conflict reads
// them (classify.ConflictReadsHeadChecks), on the issue as it stands for
// the pull request's task (workflow.StandingOfPullRequest): in implementing whatever the
// reviewer's rows hold, and in reviewing where the reviewer's row now (record.PhaseRowOf), the row
// with the highest entry, reviewed the head, and not where only another row of the role did. In
// testing it reads none, whatever the reviewer's rows hold.
func TestAConflictingHeadIsWeighedAgainstTheReviewersRowNow(t *testing.T) {
	t.Parallel()
	reviewer := func(entry int64, head string) record.PhaseRow {
		return record.PhaseRow{Issue: "CAPTURE-1", Role: claim.RoleReviewer, StepTask: "a", StepPlace: int(entry), Entry: entry,
			HandoffRecord: "review", HandoffVersion: 1, HandoffCommit: head}
	}
	rowNowReviewed := []record.PhaseRow{reviewer(1, "earlier"), reviewer(3, "conflicting"), reviewer(2, "older")}
	anotherReviewed := []record.PhaseRow{reviewer(1, "conflicting"), reviewer(3, "earlier"), reviewer(2, "conflicting")}
	pr := record.PullRequest{Issue: "CAPTURE-1", Repo: "acme/widgets", Number: 86, State: record.PullRequestOpen, HeadSHA: "conflicting"}
	for _, tc := range []struct {
		name   string
		from   phase.Phase
		status string
		rows   []record.PhaseRow
		reads  bool
	}{
		{"reviewing, the row now reviewed the head", phase.Reviewing, "needs_review", rowNowReviewed, true},
		{"reviewing, only another row reviewed the head", phase.Reviewing, "needs_review", anotherReviewed, false},
		{"implementing, only another row reviewed the head", phase.Implementing, "in_progress", anotherReviewed, true},
		{"testing, the row now reviewed the head", phase.Testing, "testing", rowNowReviewed, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := isolatedOutboxPool(t)
			seedCapture(t, pool, tc.from, tc.status)
			w := &workflowRuntime{pool: pool, records: phaseRowsRecords{Store: record.NewStore(), rows: tc.rows}}
			reads, err := w.conflictReadsHeadChecks(context.Background(), pr)
			if err != nil {
				t.Fatalf("weigh the conflicting head: %v", err)
			}
			if reads != tc.reads {
				t.Fatalf("the read reads the head's checks: %t, want %t", reads, tc.reads)
			}
		})
	}
}
