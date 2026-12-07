package delivery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// merges.go owns what Dispatch knows of the merge of an issue's work: which merged pull
// requests are an issue's, in its own repository and in a repository it links one in, newest
// merge first (MergeOfIssue, MergeIn); which merged pull requests landed a branch on the base it
// merged into (LandingOf); one merged pull request by its number (MergedPullRequestOf); and
// whether a commit's history holds a merge commit (CommitHolds).
// The results read (api/results_merge.go) chooses from these the merge each branch a check is
// compared with must hold, and holds no store or GitHub read of its own.

// MergedPullRequest is one merged pull request as pull_request_heads stores it: what a reader
// needs to name the merge it made and to order it among others. HeadSHA is its final head, the
// commit the merge commit merged. MergeCommitSHA is "" where no write has carried it yet, and
// MergedAt nil where no write has carried the time, which a reader that orders two or more such
// rows refreshes first (api's fillMergeTimes). AttributionRule is the rule that last judged the
// row: the reconcile offers a row an older rule judged once more, and also, whatever its rule, one
// that a write left unread (UpsertPullRequestHead, ListStalePullRequestHeads).
type MergedPullRequest struct {
	Repo            string
	Number          int
	BaseRef         string
	HeadSHA         string
	MergeCommitSHA  string
	MergedAt        *time.Time
	AttributionRule int
}

// MergeTime is pull's row as a read orders merged pull requests by when each merged
// (api's fillMergeTimes), as AttributedHead.MergeTime is a head's.
func (pull MergedPullRequest) MergeTime() MergeTime {
	return MergeTime{Repo: pull.Repo, Number: pull.Number, MergedAt: pull.MergedAt, AttributionRule: pull.AttributionRule}
}

// mergedColumns are the columns every read of merged rows here takes, in readMerged's order.
const mergedColumns = `repo, number, base_ref, head_sha, merge_commit_sha, merged_at, attribution_rule`

// newestMergeFirst is the order of every list of merged rows here: the latest merge first, a row
// whose time no write has carried after every row whose time one has, and the higher number
// first where two share a time, so a list does not turn on the order the planner returned rows
// in. It is not event_at, the newest event's updated_at, which an edit of a pull request that
// merged earlier moves past a later merge.
const newestMergeFirst = `merged_at desc nulls last, number desc`

// readMerged runs query, which selects mergedColumns, and reads its rows; what names them in an
// error.
func readMerged(ctx context.Context, q refs.Queryer, answers HeadAnswers, what string, statement headsStatement, parameters ...any) ([]MergedPullRequest, error) {
	query, args := statement.query(answers, parameters...)
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", what, err)
	}
	defer rows.Close()
	var merged []MergedPullRequest
	for rows.Next() {
		var pull MergedPullRequest
		if err := rows.Scan(&pull.Repo, &pull.Number, &pull.BaseRef, &pull.HeadSHA, &pull.MergeCommitSHA,
			&pull.MergedAt, &pull.AttributionRule); err != nil {
			return nil, fmt.Errorf("read %s: %w", what, err)
		}
		merged = append(merged, pull)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", what, err)
	}
	return merged, nil
}

// MergeOfIssue is every merged pull request attributed to issueKey, newest merge first
// (newestMergeFirst): the merges of the issue's work in the repository it resolves to, each on
// the branch it merged into. The rows are read through pull_request_heads_issue_head's leading
// column.
func (a *Attributor) MergeOfIssue(ctx context.Context, q refs.Queryer, issueKey string, answers HeadAnswers) ([]MergedPullRequest, error) {
	return readMerged(ctx, q, answers, "the merged pull requests of "+issueKey, mergeOfIssueRead, issueKey)
}

var mergeOfIssueQuery = `
	select ` + mergedColumns + ` from pull_request_heads
	where issue_key = $1 and state = 'merged'
	order by ` + newestMergeFirst

var mergeOfIssueRead = newHeadsStatement("", mergeOfIssueQuery, 1, "")

// MergeIn is MergeOfIssue for repoFull, a repository issueKey does not resolve to: every merged
// pull request the issue's external links name there (linkedPullRequestTerms), newest merge
// first. A repository the issue resolves to answers none. A pull request two links name is listed
// once.
func (a *Attributor) MergeIn(ctx context.Context, q refs.Queryer, issueKey, repoFull string, answers HeadAnswers) ([]MergedPullRequest, error) {
	return readMerged(ctx, q, answers, fmt.Sprintf("the merged pull requests %s links in %s", issueKey, repoFull),
		a.mergeInRead, issueKey, repoFull)
}

// LandingOf is every merged pull request of repo whose head was branch, newest merge first: the
// pull requests that landed branch on the base each merged into. A reader that follows an
// issue's merge on an integration branch to the default branch asks it of that branch, and takes
// the newest one whose final head holds the merge it follows (api/results_merge.go). repo is
// compared without case, as HeadStoredAt compares it, since a row an envelope wrote carries
// GitHub's spelling; the branch is compared as it is, since a git branch name is case-sensitive.
// The read is one lookup on pull_request_heads_merged_head_ref (migration 20261125125702).
func LandingOf(ctx context.Context, q refs.Queryer, repo, branch string, answers HeadAnswers) ([]MergedPullRequest, error) {
	return readMerged(ctx, q, answers, fmt.Sprintf("the merged pull requests of %s from %s", repo, branch), landingRead, repo, branch)
}

var landingQuery = `
	select ` + mergedColumns + ` from pull_request_heads
	where lower(repo) = lower($1) and head_ref = $2 and state = 'merged'
	order by ` + newestMergeFirst

var landingRead = newHeadsStatement("", landingQuery, 2, "")

// MergedPullRequestOf is pull request number of repo as pull_request_heads stores it where it
// merged, and false where no merged row of it is stored: the read a results read makes of a row
// it has just refreshed (Attributor.RefreshPullRequestHead, which answers only whether the
// refresh failed, and nothing where GitHub answered 404 and the row was stamped), to learn the
// merge commit and the time of merge the refresh stored (api/results_merge.go). repo is compared
// without case, as LandingOf compares it.
func MergedPullRequestOf(ctx context.Context, q refs.Queryer, repo string, number int, answers HeadAnswers) (MergedPullRequest, bool, error) {
	merged, err := readMerged(ctx, q, answers, fmt.Sprintf("the merged pull request %s#%d", repo, number), mergedPullRequestRead, repo, number)
	if err != nil || len(merged) == 0 {
		return MergedPullRequest{}, false, err
	}
	return merged[0], true, nil
}

var mergedPullRequestOfQuery = `
	select ` + mergedColumns + ` from pull_request_heads
	where lower(repo) = lower($1) and number = $2 and state = 'merged'`

var mergedPullRequestRead = newHeadsStatement("", mergedPullRequestOfQuery, 2, "")

// headForRefresh is the current request's row that a writer's unreadable refresh would stamp.
// It uses the same head relation as every comparison, including earlier local learning.
func headForRefresh(ctx context.Context, q refs.Queryer, repo string, number int, answers HeadAnswers) (PullRequestHead, bool, error) {
	query, args := headForRefreshRead.query(answers, repo, number)
	var head PullRequestHead
	err := q.QueryRow(ctx, query, args...).Scan(&head.Repo, &head.Number, &head.HeadSHA, &head.HeadRef,
		&head.BaseRef, &head.State, &head.IssueKey, &head.EventAt, &head.MergeCommitSHA, &head.MergedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return PullRequestHead{}, false, nil
	}
	if err != nil {
		return PullRequestHead{}, false, fmt.Errorf("read the current pull request head a refresh would stamp: %w", err)
	}
	return head, true, nil
}

var headForRefreshQuery = `
	select repo, number, head_sha, head_ref, base_ref, state, issue_key, event_at,
		merge_commit_sha, merged_at
	from pull_request_heads where repo = $1 and number = $2`

var headForRefreshRead = newHeadsStatement("", headForRefreshQuery, 2, "")

// HoldAnswer is what Dispatch can say about one commit's history holding one merge commit.
// HoldUnknown is that it cannot say now: the read failed, or the App cannot read the repository.
// It is kept apart from DoesNotHold, as BranchAnswer keeps BranchUnknown apart, because a read
// that failed is no verdict about the work.
type HoldAnswer int

const (
	// HoldUnknown is no answer: nothing stored answers, and GitHub could not be read.
	HoldUnknown HoldAnswer = iota
	// Holds is that the commit is the merge commit or a later commit whose history holds it.
	Holds
	// DoesNotHold is that the commit's history does not hold the merge commit.
	DoesNotHold
)

// String names the answer for a log line and a test's failure message.
func (a HoldAnswer) String() string {
	switch a {
	case Holds:
		return "holds"
	case DoesNotHold:
		return "does not hold"
	default:
		return "unknown"
	}
}

// CommitHolds answers whether commit's history holds merge, in repoFull, the repository of the
// commit. A stored answer answers first; else GitHub's compare of commit with merge
// (githubapp.Client.CommitOnBranch with commit as its base side: `behind` and `identical` say the
// commit holds the merge) is asked, and its answer stored in commit_holds and kept for good, a no
// as a yes is, since two commits never change. GitHub's 422 `not_available`, a diff it cannot
// build, is such a no, which CommitOnBranch answers as it answers `ahead`. A read that fails is
// stored nowhere and answers HoldUnknown, so the next read asks GitHub again: a 403 or a 404 (the
// App cannot read the repository, or the repository does not hold one of the commits) as a rate
// limit, a 5xx or a timeout does. The repository is lowercased in the key, as branch_commits keys
// its own (readBranchCommit), since one repository reaches here under GitHub's spelling and under
// the lowercased one an issue's repository is stored under.
func (c *Branches) CommitHolds(
	ctx context.Context, pool *store.Pool, client *githubapp.Client, repoFull, commit, merge string, now time.Time, readOnly bool,
) HoldAnswer {
	answer, _ := c.commitHolds(ctx, pool, client, repoFull, commit, merge, now, readOnly)
	return answer
}

// commitHolds is CommitHolds with GitHub's failure beside HoldUnknown, and nil beside every other
// answer, so the attribution step reads from the failure itself whether it is the pair's
// (pairFailure) and asks GitHub nothing more to learn it.
func (c *Branches) commitHolds(
	ctx context.Context, pool *store.Pool, client *githubapp.Client, repoFull, commit, merge string, now time.Time, readOnly bool,
) (HoldAnswer, error) {
	var holds bool
	err := pool.QueryRow(ctx, `
		select holds from commit_holds where repo = lower($1) and commit_sha = $2 and merge_sha = $3
	`, repoFull, commit, merge).Scan(&holds)
	switch {
	case err == nil:
		return holdAnswerOf(holds), nil
	case !errors.Is(err, pgx.ErrNoRows):
		slog.Warn("dispatch: read whether a commit holds a merge", "repo", repoFull, "commit", commit, "merge", merge, "error", err)
	}
	owner, repo, token, err := repositoryRead(ctx, client, repoFull)
	if err == nil {
		holds, err = client.CommitOnBranch(ctx, token, owner, repo, commit, merge)
	}
	if err != nil {
		if !cannotSeeRepository(err) {
			slog.Warn("dispatch: ask whether a commit holds a merge", "repo", repoFull, "commit", commit, "merge", merge, "error", err)
		}
		return HoldUnknown, err
	}
	if readOnly {
		return holdAnswerOf(holds), nil
	}
	storeCommitHolds(ctx, pool, repoFull, commit, merge, holds, now)
	return holdAnswerOf(holds), nil
}

// pairFailure reports whether err, the failure commitHolds answers beside HoldUnknown, is the
// pair's, so that only the read of the deploy's commit can say whose failure it is
// (firstHoldingDeploy). It reads the tag githubapp.Client.CommitOnBranch puts on the pair's
// failures, githubapp.ErrCompareNotFound, and classes nothing itself: CommitOnBranch decides how
// GitHub's answer to the compare is classed. Every failure without that tag is the repository's,
// the compare's and those of the reads before it (repositoryRead's) alike. GitHub's 422
// `not_available` is no failure but an answer, "does not hold", which commitHolds stores in
// commit_holds as it stores any answer, so it never reaches here.
func pairFailure(err error) bool {
	return errors.Is(err, githubapp.ErrCompareNotFound)
}

// storeCommitHolds stores GitHub's answer for one pair, whether commit's history holds merge in
// repoFull, in commit_holds under the repository in lower case, checked at now, and keeps it for
// good: a pair that already has an answer keeps it. It is the one write of commit_holds, for the
// compare's answer (CommitHolds) and for the attribution step's proof that the repository does not
// hold commit (firstHoldingDeploy, from readDeployCommit's deployCommitAbsent). A write that fails
// is logged and stores nothing, so the next read of the pair asks GitHub again.
func storeCommitHolds(ctx context.Context, pool *store.Pool, repoFull, commit, merge string, holds bool, now time.Time) {
	if _, err := pool.Exec(ctx, `
		insert into commit_holds (repo, commit_sha, merge_sha, holds, checked_at)
		values (lower($1), $2, $3, $4, $5)
		on conflict (repo, commit_sha, merge_sha) do nothing
	`, repoFull, commit, merge, holds, now); err != nil {
		slog.Warn("dispatch: record whether a commit holds a merge", "repo", repoFull, "commit", commit, "merge", merge, "holds", holds, "error", err)
	}
}

// holdAnswerOf is GitHub's yes or no as a HoldAnswer.
func holdAnswerOf(holds bool) HoldAnswer {
	if holds {
		return Holds
	}
	return DoesNotHold
}
