package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// mergedHeadsSQL is MergedHeads' one statement, over the issue's row ($2) of the project whose
// token is $1, which every part reads through an index:
//
//   - the merge snapshot's head (issues.merge_head, record.Merge.Head), on the issue's row read by
//     its key (issues_pkey) and held to the project as projectRecordsIssue holds it: issues.project
//     is the Dispatch key the project's token lowercases;
//   - the head a start was written with in each queued start of the issue (the `supervise` outbox
//     rows' startAt.mergedHead, record.SuperviseRequest.StartAt), read by outbox_issue (issue, id);
//   - the same head as a claim's pending task delivery keeps it (pending_task_deliveries.start_at's
//     mergedHead, supervise.Delivery.StartAt), of each claim of the issue: the claims of the issue's
//     tree read by claims_tree (tree), held to the issue and to the project's token
//     (claims.project), and each one's delivery by that table's key (claim_token);
//   - the final head (head_sha) of each of the issue's pull requests that merged, of any task, read
//     by pull_requests' key (issue, branch).
//
// Only a value of a commit id's shape is a head, so a null, an empty value and anything else a row
// holds there answer none. Each head is answered once, in byte order.
const mergedHeadsSQL = `select heads.head from issues i
	cross join lateral (
		select i.merge_head
		union all
		select o.payload->'startAt'->>'mergedHead' from outbox o where o.issue = i.key and o.kind = 'supervise'
		union all
		select d.start_at->>'mergedHead' from claims c join pending_task_deliveries d on d.claim_token = c.token
			where c.tree = i.tree and c.issue = i.key and c.project = $1
		union all
		select p.head_sha from pull_requests p where p.issue = i.key and p.state = 'merged'
	) heads (head)
	where i.key = $2 and lower(i.project) = $1 and heads.head ~ '^[0-9a-f]{40}$'
	group by heads.head
	order by heads.head collate "C"`

// MergedHeads is every merged head the record of issue names, each once and sorted, read for the
// project whose token is project (claim.ProjectToken) in one statement (mergedHeadsSQL): the head
// of the issue's merge snapshot, the head a start of a next change was written with, in a queued
// start's outbox row and in the pending task delivery of a claim of the issue, which keeps it until
// the task ends, and the final head of each of the issue's pull requests that merged, a task's
// included. The record names a head whatever pull request of the issue is open now. None is nil.
//
// The daemon sends them with every read of the issue's workspace (shimwire.WorkspaceWork's
// MergedHeads), which leaves each head and its ancestors out of the work it counts: a squash merge
// leaves a pull request's final head on no branch of origin once GitHub deletes the branch, while
// the pod's clone keeps it visible, so a working copy that still stands on it would read as work
// origin does not hold and keep the pod. An issue project does not record names none.
func (s *Store) MergedHeads(ctx context.Context, project, issue string) ([]string, error) {
	what := "read the merged heads of " + issue
	return ReadOnly(ctx, s.pool, what, func(ctx context.Context, tx pgx.Tx) ([]string, error) {
		rows, err := tx.Query(ctx, mergedHeadsSQL, project, issue)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", what, err)
		}
		heads, err := pgx.AppendRows([]string(nil), rows, pgx.RowTo[string])
		if err != nil {
			return nil, fmt.Errorf("%s: %w", what, err)
		}
		return heads, nil
	})
}
