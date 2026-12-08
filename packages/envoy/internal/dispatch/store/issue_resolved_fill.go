package store

import (
	"context"
	"errors"
)

// ErrIssueResolvedProgressGone is the progress row 20261205103102 creates for the issue_resolved
// fill not being there to read: the row absent from the table, or the table absent from the
// database. Every read of that row wraps Postgres's own error in this sentinel so the boot loop
// (api.RunIssueResolvedFill) stops for good rather than retrying forever.
var ErrIssueResolvedProgressGone = errors.New("the issue_resolved fill has no progress row to read")

// IssueResolvedBatch is how many issues one transaction of FillIssueResolved recomputes, as
// PriorityMembersBatch is FillPriorityMembers'. Each batch holds priority_members_lock, which the
// commit of every write that fires a trigger of either projection takes too, until it commits, so
// the size bounds how long such a write waits behind the fill: one batch. A larger batch makes
// fewer transactions and longer waits, a smaller one the reverse.
const IssueResolvedBatch = 500

const (
	issueResolvedFillBeganLine    = "dispatch: the issue_resolved fill began"
	issueResolvedFillWaitingLine  = "dispatch: the issue_resolved fill is waiting for transactions older than the migration"
	issueResolvedFillFillingLine  = "dispatch: the issue_resolved fill is filling"
	issueResolvedFillFinishedLine = "dispatch: the issue_resolved fill finished"
	issueResolvedFillNothingLine  = "dispatch: the issue_resolved fill has nothing to do: every issue stored before this release has its row"
)

// IssueResolvedFill writes issue_resolved's row of every issue stored before migrations
// 20261205103100 and 20261205103101 installed their triggers, recording its progress in the row
// 20261205103102 creates, strictly after both trigger migrations committed.
var IssueResolvedFill = CursorFill{
	name: "issue_resolved", table: "issue_resolved_fill", article: "an",
	gone:          ErrIssueResolvedProgressGone,
	recompute:     `select public.issue_resolved_recompute($1::text[], false)`,
	beganLine:     issueResolvedFillBeganLine,
	waitingLine:   issueResolvedFillWaitingLine,
	fillingLine:   issueResolvedFillFillingLine,
	finishedLine:  issueResolvedFillFinishedLine,
	nothingLine:   issueResolvedFillNothingLine,
	batchSize:     IssueResolvedBatch,
	progressEvery: cursorFillProgressEvery,
}

// IssueResolvedFillDone answers whether the issue_resolved boot fill has recorded itself
// finished. It reads the table's one row and takes no lock.
func (s *Store) IssueResolvedFillDone(ctx context.Context) (bool, error) {
	return IssueResolvedFill.Done(ctx, s)
}

// FillIssueResolved writes issue_resolved's row of every issue stored before its triggers, and
// answers how many issues its own batches processed (CursorFill.Run says how it waits and
// batches).
func (s *Store) FillIssueResolved(ctx context.Context) (int64, error) {
	return IssueResolvedFill.Run(ctx, s)
}
