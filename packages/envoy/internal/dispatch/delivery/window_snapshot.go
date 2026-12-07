package delivery

import (
	"context"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
)

// windowIssuesQuery reads each issue of $1 as the window ranks it: its project, its own board
// rank, and the priority it resolves to (refs.IssuePriorityTerms).
var windowIssuesQuery = `
	with recursive subjects as (select unnest($1::text[]) as key), ` + refs.IssuePriorityTerms + `
	select i.key, i.project_key, i.rank, ` + refs.IssuePriorityResolved + `
	from issues i
	` + refs.IssuePriorityJoin + `
	where i.key = any($1)`

// windowStore is what LoadWindowSnapshot and ReadWindowTail read from: anything that opens
// transactions, a pool or a connection.
type windowStore interface {
	BeginTx(ctx context.Context, options pgx.TxOptions) (pgx.Tx, error)
}

// windowSnapshotTx is LoadWindowSnapshot's and ReadWindowTail's transaction: read-only, REPEATABLE READ.
var windowSnapshotTx = pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead}

// LoadWindowSnapshot maps the facts read by ReadWindow into the verdict engine's types
// (WindowSnapshotInput), with the rank of each issue the pull requests name. It reads in one
// read-only REPEATABLE READ transaction, so the facts and the queue record it reads are one
// snapshot of the database: a queue read writes both in one transaction, and one that commits
// between two of its statements changes neither, rather than leaving facts older than the record,
// which BuildSnapshot would take for a record a later queue fact contradicts.
func LoadWindowSnapshot(ctx context.Context, db windowStore, repo string, now time.Time) (mergewindow.Snapshot, error) {
	tx, err := db.BeginTx(ctx, windowSnapshotTx)
	if err != nil {
		return mergewindow.Snapshot{}, err
	}
	defer tx.Rollback(ctx)
	read, err := ReadWindow(ctx, tx, repo)
	if err != nil {
		return mergewindow.Snapshot{}, err
	}
	in := WindowSnapshotInput(read, repo)
	var keys []string
	for _, p := range in.PullRequests {
		if p.IssueKey != "" {
			keys = append(keys, p.IssueKey)
		}
	}
	if len(keys) == 0 {
		return mergewindow.BuildSnapshot(in, now), nil
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	rows, err := tx.Query(ctx, windowIssuesQuery, keys)
	if err != nil {
		return mergewindow.Snapshot{}, err
	}
	var key string
	var issue mergewindow.IssueFacts
	if _, err := pgx.ForEachRow(rows, []any{&key, &issue.Project, &issue.Rank, &issue.Priority}, func() error {
		in.Issues[key] = issue
		return nil
	}); err != nil {
		return mergewindow.Snapshot{}, err
	}
	return mergewindow.BuildSnapshot(in, now), nil
}

// WindowSnapshotInput is read, ReadWindow's answer for repo, as the snapshot's rules take it,
// with no issue ranked yet (SnapshotInput.Issues empty). The issue key, its checked time, whether a
// link's read of it is owed and the selected in-repository stack layer come from that read; this
// adapter neither rereads a head's issue link nor chooses a different stack branch. A queue stay
// comes from the same row as the pull request's queue facts, and the merge queue from the last
// read of it recorded.
func WindowSnapshotInput(read WindowRead, repo string) mergewindow.SnapshotInput {
	in := mergewindow.SnapshotInput{Repo: repo, MergeGroups: read.MergeGroups, Queue: read.Queue, QueueReadAt: read.QueueReadAt, Issues: map[string]mergewindow.IssueFacts{}}
	if r := read.Repository; r != nil {
		in.ReadAt, in.DefaultBranch, in.BaseSHA, in.RequiredChecks = &r.ReadAt, r.DefaultBranch, r.BaseSHA, r.RequiredChecks
	}
	for _, p := range read.PullRequests {
		pr := mergewindow.SnapshotPullRequest{PullRequest: windowPullRequest(p), CheckedAt: p.Head.CheckedAt, LinkReadOwed: p.LinkReadOwed}
		pr.QueueStay = read.Repository != nil && p.Facts != nil && p.Facts.queueStay
		if p.Head.IssueKey != nil {
			pr.IssueKey = *p.Head.IssueKey
		}
		in.PullRequests = append(in.PullRequests, pr)
	}
	return in
}

// windowPullRequest is one pull request ReadWindow read, as the window judges it: its standing
// approvals, each with the time it was given, its facts at the head they were read at (none, and
// its state unread, where no facts row is), GitHub's conflict answer at its head and base, and its
// stack, known where it was read at its head and base. Only the layer selected by ReadWindow keeps
// a HeadRef, so forks and alternate candidates cannot define a second chain.
func windowPullRequest(p WindowPullRequest) mergewindow.PullRequest {
	pr := mergewindow.PullRequest{Number: p.Head.Number, Head: p.Head.HeadSHA, HeadRef: p.Head.HeadRef, BaseRef: p.Head.BaseRef}
	if !p.SelectedLayer {
		pr.HeadRef = ""
	}
	for _, r := range p.Reviews {
		if r.State == "APPROVED" {
			pr.Approvals = append(pr.Approvals, mergewindow.Approval{Reviewer: r.Reviewer, Commit: r.CommitSHA, At: r.SubmittedAt})
		}
	}
	f := p.Facts
	if f == nil {
		pr.Unread = []string{mergewindow.UnreadState}
		return pr
	}
	pr.FactsHead, pr.Queued, pr.QueueHead, pr.FailedChecks, pr.ChecksHead, pr.Unread = f.HeadSHA, f.Queued, f.QueueHead, f.FailedChecks, f.ChecksHead, f.Unread
	pr.Conflicting = f.Conflicting
	if f.Draft != nil {
		pr.Draft = *f.Draft
	}
	// A stack read at the head and base is known; one GitHub answered with a number and no trunk
	// is a stack the window cannot place, and so not known.
	pr.StackKnown = f.StackHead == p.Head.HeadSHA && f.StackBase == p.Head.BaseRef && (f.StackNumber == nil) == (f.StackBaseRef == nil)
	if pr.StackKnown && f.StackNumber != nil {
		pr.Stack = &mergewindow.StackPlace{Number: *f.StackNumber, Trunk: *f.StackBaseRef}
	}
	return pr
}
