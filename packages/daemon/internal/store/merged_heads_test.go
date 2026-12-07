package store

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// mergedHeadsProject is the project token the merged heads are read for, the claims' spelling,
// whose records carry the Dispatch key it lowercases ("LEGION").
const mergedHeadsProject = "legion"

func mergedHead(digit string) string { return strings.Repeat(digit, 40) }

// mergedHeadsRecord writes, through the record's and the store's own writes, what an issue's
// record can name a merged head in.
type mergedHeadsRecord struct {
	t  *testing.T
	st *Store
}

func (r mergedHeadsRecord) write(what string, write func(ctx context.Context, tx pgx.Tx, records *record.Postgres) error) {
	r.t.Helper()
	if err := Transact(context.Background(), r.st.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return write(ctx, tx, record.NewStore())
	}); err != nil {
		r.t.Fatalf("%s: %v", what, err)
	}
}

func (r mergedHeadsRecord) issue(key, tree string) {
	r.t.Helper()
	putRunIssue(r.t, r.st, record.Issue{Key: key, Project: "LEGION", Tree: tree, Repo: "acme/widgets", GitHubRepo: "acme/widgets",
		DefaultBranch: "main", Title: key, Phase: phase.Implementing, Generation: 1, Status: "in_progress", Rank: "U", LastDispatchSeq: 1})
}

func (r mergedHeadsRecord) merged(key string, number int, head string) {
	r.t.Helper()
	r.write("record the merge of "+key, func(ctx context.Context, tx pgx.Tx, records *record.Postgres) error {
		_, err := records.PutMergeSnapshot(ctx, tx, key, record.Merge{Number: number, Head: head, SHA: mergedHead("e"), Base: "main", Repo: "acme/widgets"})
		return err
	})
}

func (r mergedHeadsRecord) pullRequest(key, branch string, number int, head string, state record.PullRequestState) {
	r.t.Helper()
	r.write("record pull request #"+branch, func(ctx context.Context, tx pgx.Tx, records *record.Postgres) error {
		return records.PutPullRequest(ctx, tx, record.PullRequest{State: state, Issue: key, Repo: "acme/widgets", Number: number,
			Branch: branch, HeadSHA: head, Failing: []string{}})
	})
}

// queuedStart queues a start of key's implementer on a next change, written with head as the
// merged head the start subtracts ("" for a start that names none), as the workflow queues it.
func (r mergedHeadsRecord) queuedStart(key, tree, head string) {
	r.t.Helper()
	row, err := record.NewOutboxRow(key, record.SuperviseRequest{Op: "start", Tree: tree, Role: claim.RoleImplementer, Generation: 1,
		Phase: phase.Implementing, Task: "Implement the next change.",
		StartAt: &record.StartAt{Bookmark: "legion/" + key, Base: "main", MergedHead: head}}, time.Now().UTC())
	if err != nil {
		r.t.Fatalf("encode the start of %s: %v", key, err)
	}
	r.write("queue the start of "+key, func(ctx context.Context, tx pgx.Tx, records *record.Postgres) error {
		return records.Enqueue(ctx, tx, row)
	})
}

// delivery puts a claim of role on key in tree holding a pending task that starts the working copy
// at the issue's branch with head as its merged head ("" for a task that starts nothing).
func (r mergedHeadsRecord) delivery(key, tree string, role claim.Role, head string) {
	r.t.Helper()
	ctx := context.Background()
	token, err := claim.NewToken(mergedHeadsProject, key, role)
	if err != nil {
		r.t.Fatal(err)
	}
	c := tmuxClaim(token)
	c.Tree, c.Issue, c.Role = tree, key, role
	if err := r.st.PutClaim(ctx, c); err != nil {
		r.t.Fatalf("put the claim %s: %v", token, err)
	}
	pending := supervise.Delivery{ID: "outbox:7", Task: "Implement the next change.", Phase: phase.Implementing, QueuedAt: at(1)}
	if head != "" {
		pending.StartAt = supervise.StartAt{StartAt: runtime.StartAt{Bookmark: "legion/" + key, Base: "main", MergedHead: head}}
	}
	if err := r.st.PutDelivery(ctx, token, pending); err != nil {
		r.t.Fatalf("put the delivery of %s: %v", token, err)
	}
}

// MergedHeads answers each merged head the issue's record names, each once and sorted, from every
// place the record keeps one: the merge snapshot's head, also while a new pull request of the
// issue stands open on its branch; a head a start was written with that no other place names, in
// a queued start's outbox row and in a pending task delivery of one of the issue's claims, a claim
// of a child issue whose tree is its root's among them; and the final head of a task's pull request
// that merged, never an open or a closed one's. A record that names no merged head, or names only
// a value that is no commit id, answers none, and so does an issue of another project or another
// issue's record. Each case fails where the read drops the place it names, reads one place too many,
// or answers a head twice.
func TestMergedHeadsAreEveryMergedHeadTheIssuesRecordNames(t *testing.T) {
	t.Parallel()
	st := migratedStore(t)
	r := mergedHeadsRecord{t: t, st: st}
	snapshot, started, delivered, task := mergedHead("9"), mergedHead("1"), mergedHead("2"), mergedHead("3")
	for _, tc := range []struct {
		name  string
		issue string
		seed  func(issue string)
		want  []string
	}{
		{name: "the merge snapshot's head", issue: "LEGION-801", want: []string{snapshot},
			seed: func(issue string) { r.issue(issue, issue); r.merged(issue, 7, snapshot) }},
		{name: "the snapshot's head while a new pull request of the issue stands open on its branch", issue: "LEGION-802", want: []string{snapshot},
			seed: func(issue string) {
				r.issue(issue, issue)
				r.pullRequest(issue, "legion/"+issue, 7, snapshot, record.PullRequestMerged)
				// A pull request opened again from the branch replaces the merged one's row and
				// saves its merge as the issue's snapshot (record.Postgres.PutPullRequest).
				r.pullRequest(issue, "legion/"+issue, 8, mergedHead("4"), record.PullRequestOpen)
			}},
		{name: "a head only a queued start names, beside the snapshot's", issue: "LEGION-803", want: []string{started, snapshot},
			seed: func(issue string) {
				r.issue(issue, issue)
				r.merged(issue, 7, snapshot)
				r.queuedStart(issue, issue, started)
			}},
		{name: "a head only a pending delivery of a claim of the issue names, beside the snapshot's", issue: "LEGION-805", want: []string{delivered, snapshot},
			seed: func(issue string) {
				// The issue is a child of LEGION-804, whose tree its claims are in; the root's own
				// claim holds another head, which is the root's and not the child's.
				r.issue("LEGION-804", "LEGION-804")
				r.issue(issue, "LEGION-804")
				r.merged(issue, 7, snapshot)
				r.delivery(issue, "LEGION-804", claim.RoleImplementer, delivered)
				r.delivery("LEGION-804", "LEGION-804", claim.RoleImplementer, mergedHead("5"))
			}},
		{name: "a task's merged pull request's head, and not an open or a closed one's", issue: "LEGION-806", want: []string{task},
			seed: func(issue string) {
				r.issue(issue, issue)
				r.pullRequest(issue, "legion/"+issue+"-a", 1, task, record.PullRequestMerged)
				r.pullRequest(issue, "legion/"+issue+"-b", 2, mergedHead("6"), record.PullRequestOpen)
				r.pullRequest(issue, "legion/"+issue+"-c", 3, mergedHead("7"), record.PullRequestClosed)
			}},
		{name: "none for a record that names no merged head", issue: "LEGION-807",
			seed: func(issue string) {
				r.issue(issue, issue)
				r.merged(issue, 7, "c0de")
				r.pullRequest(issue, "legion/"+issue, 8, mergedHead("8"), record.PullRequestOpen)
				r.queuedStart(issue, issue, "")
				r.delivery(issue, issue, claim.RoleImplementer, "")
				r.delivery(issue, issue, claim.RoleTester, "not-a-commit")
			}},
		{name: "each head once where every place names it", issue: "LEGION-808", want: []string{snapshot},
			seed: func(issue string) {
				r.issue(issue, issue)
				r.pullRequest(issue, "legion/"+issue+"-a", 7, snapshot, record.PullRequestMerged)
				r.merged(issue, 7, snapshot)
				r.queuedStart(issue, issue, snapshot)
				r.delivery(issue, issue, claim.RoleImplementer, snapshot)
			}},
		{name: "nothing of another issue", issue: "LEGION-810",
			seed: func(issue string) {
				r.issue(issue, issue)
				r.issue("LEGION-809", "LEGION-809")
				r.merged("LEGION-809", 7, snapshot)
				r.pullRequest("LEGION-809", "legion/LEGION-809-a", 1, task, record.PullRequestMerged)
				r.queuedStart("LEGION-809", "LEGION-809", started)
				r.delivery("LEGION-809", "LEGION-809", claim.RoleImplementer, delivered)
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r.t = t
			tc.seed(tc.issue)
			got, err := st.MergedHeads(context.Background(), mergedHeadsProject, tc.issue)
			if err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("MergedHeads(%s) = %q, %v; want %q", tc.issue, got, err, tc.want)
			}
		})
	}
	// The record of another project answers none for a project that does not record it, whatever
	// its record names.
	if got, err := st.MergedHeads(context.Background(), "acme", "LEGION-801"); err != nil || got != nil {
		t.Fatalf("MergedHeads of acme's LEGION-801 = %q, %v; want none: legion records it", got, err)
	}
}
