package delivery

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// The attribution of a merged pull request to the deploy that shipped it: the first deploy of the
// pull request's repository, in order of deployed_at then id, whose commit holds the pull
// request's merge commit. A deploy of a repository is a row of deploys under its name in lower
// case, a route's or a delivery run's. The answer is stored once in pull_request_deploys and never
// changed, so a rollback, whose commit no longer holds a merge an earlier deploy held, ships
// nothing again; and it holds for a pull request of any repository that has deploys. The
// candidates are the deploys recorded and deployed at or after the merge: an earlier deploy cannot
// hold the merge commit, so that bound changes no attribution. Every reader of a pull request's
// deploy reads the stored row (pullRequestShipJoin), and none decides by time.

// PullRequestDeploy is the deploy that shipped a merged pull request, as pull_request_deploys
// attributes it.
type PullRequestDeploy struct {
	DeployID int64
	// RunID is the production run of a deploy the delivery timeline recorded, nil for a deploy a
	// route recorded.
	RunID      *int64
	DeployedAt time.Time
	// LeadTimed is whether the pull request merged at or after the deployed_at of its repository's
	// first deploy (any source). One merged before it is attributed to the first deploy whose
	// commit holds its merge and reads deployed all the same, but Dispatch has no record of the
	// deploy that shipped it first, so the measures count no lead time to production for it
	// (measures.PR.LeadTimed).
	LeadTimed bool
}

// attributionPassPullRequests is how many pull requests one pass of the attribution step reads:
// its database work stays short whatever the backlog.
const attributionPassPullRequests = 200

// attributionPassCalls is how many GitHub calls one pass of the attribution step spends: at one pass
// each ReconcileInterval, at most 1,200 an hour, 24% of an installation's 5,000, which leaves the
// rest of the pass, attributionBackfillCalls among it, theirs.
const attributionPassCalls = 100

// attributionTurnCalls is how many GitHub calls one turn of a pull request spends in a pass,
// compare asks and commit reads together: a pull request merged into the default branch is held by
// its first or second candidate, so 10 leaves room for rollbacks and several programs, and a pull
// request no deploy holds takes no more of a pass than that.
const attributionTurnCalls = 10

// A deploy is a candidate for a pull request only where it was recorded and deployed at or after
// the merge. A deploy that happened before the merge cannot hold the merge commit, so the bound
// removes only pairs that answer "does not hold" and changes no attribution. Each bound covers a
// case the other misses: recorded_at a sender's deployed_at later than the truth, and deployed_at
// a row recorded late, such as the first RecordProductionDeploys pass, which records every
// historical deploy at once.

// unattributedPullRequestsQuery lists the merged pull requests the attribution step can still
// attribute: those with a merge commit and no row of pull_request_deploys, for which some
// candidate deploy of their repository has no stored answer, or a stored yes the step did not
// store a row for. A pull request every candidate is known not to hold waits, unlisted, for the
// next deploy, which lists it behind every pull request of its repository not tried since.
// commit_holds keys one answer by (repo, commit_sha, merge_sha) and holds is never null, so "no
// answer or a yes" is "no stored no". A new row of pull_request_deploys ends a pull request's
// listing.
//
// The listing ranks pull requests within each repository, in lower case, so that no repository
// fills it: a pass lists the first of every repository before the second of any. A pull request
// whose last turn ended with no holder (attribution_tried_at) goes behind every pull request of its
// repository not tried since, so the pull requests no turn has attributed take turns and hold back
// none a turn can attribute. No other read takes attribution_tried_at.
const unattributedPullRequestsQuery = `
	select repo, number, merge_commit_sha, merged_at
	from (
		select pr.repo, pr.number, pr.merge_commit_sha, pr.merged_at, pr.attribution_tried_at,
			row_number() over (
				partition by lower(pr.repo) order by pr.attribution_tried_at nulls first, pr.merged_at, pr.number
			) as turn
		from delivery_pull_requests pr
		where pr.merged_at is not null and pr.merge_commit_sha is not null and pr.merge_commit_sha <> ''
			and not exists (select 1 from pull_request_deploys a where a.repo = lower(pr.repo) and a.number = pr.number)
			and exists (
				select 1 from deploys d
				where lower(d.repo) = lower(pr.repo) and d.recorded_at >= pr.merged_at and d.deployed_at >= pr.merged_at
					and not exists (
						select 1 from commit_holds h
						where h.repo = lower(d.repo) and h.commit_sha = d.commit_sha and h.merge_sha = pr.merge_commit_sha and not h.holds
					)
			)
	) listed
	order by turn, attribution_tried_at nulls first, merged_at, repo, number
	limit $1`

// deployCandidatesQuery is, for one pull request, each candidate deploy of its repository, in order
// of deployed_at then id, with the answer commit_holds stores for the pair of the deploy's commit
// and the merge commit, null where none is stored: one statement for every pair of the pull
// request.
const deployCandidatesQuery = `
	select d.id, d.commit_sha, h.holds
	from deploys d
	left join commit_holds h on h.repo = lower(d.repo) and h.commit_sha = d.commit_sha and h.merge_sha = $3
	where lower(d.repo) = lower($1) and d.recorded_at >= $2 and d.deployed_at >= $2
	order by d.deployed_at, d.id`

type unattributedPullRequest struct {
	repo     string
	number   int
	merge    string
	mergedAt time.Time
}

type deployCandidate struct {
	id     int64
	commit string
	stored *bool
}

// reconcileDeployAttribution is the reconcile's attribution step: for each listed pull request,
// in the listing's order (unattributedPullRequestsQuery), it reads the deploys that can hold its
// merge and their stored answers, and asks GitHub (Branches.CommitHolds) for each pair the store
// lacks, oldest deploy first, until one deploy holds the merge, which it stores as the pull
// request's deploy: that pull request's turn. Each ask takes one call of the pass's allowance
// (attributionPassCalls) and of the turn's (attributionTurnCalls). The pass ends when its allowance
// is spent, and a turn when its own is: the pairs neither reached wait for a later pass.
//
// A pair GitHub cannot answer ends its pull request's turn, so a later deploy is never taken for an
// earlier one that was not read; the compare's failure, and for a failure of the pair the read of
// the deploy's commit, say how (deployCommitAnswer). A repository GitHub cannot answer for is left
// for the rest of the pass, so it costs at most two calls a pass and holds back no other
// repository. Each turn's ending (passAnswer) says what the step does with the pull request: only
// a turn that ends passTried records when it ended (markAttributionTried).
func (r *Reconcile) reconcileDeployAttribution(ctx context.Context) error {
	pending, err := listUnattributedPullRequests(ctx, r.pool, attributionPassPullRequests)
	if err != nil {
		return fmt.Errorf("list the pull requests no deploy is attributed: %w", err)
	}
	budget := newCallBudget(attributionPassCalls)
	attributed := 0
	defer func() {
		if len(pending) > 0 {
			slog.Info("dispatch delivery: attributed pull requests to deploys", "listed", len(pending), "pull_requests", attributed, "calls", budget.spent)
		}
	}()
	unanswered := map[string]bool{}
	reads := map[deployCommit]deployCommitAnswer{}
	for _, pr := range pending {
		repo := strings.ToLower(pr.repo)
		if unanswered[repo] {
			continue
		}
		holder, ended, err := r.firstHoldingDeploy(ctx, pr, budget, reads)
		if err != nil {
			return err
		}
		switch ended {
		case passAttributed:
			if err := attributePullRequest(ctx, r.pool, pr, holder); err != nil {
				return fmt.Errorf("attribute %s#%d to deploy %d: %w", pr.repo, pr.number, holder, err)
			}
			attributed++
		case passTried:
			if err := markAttributionTried(ctx, r.pool, pr); err != nil {
				return fmt.Errorf("record that the turn of %s#%d ended with no holder: %w", pr.repo, pr.number, err)
			}
		case passUnanswered:
			unanswered[repo] = true
		case passSpent:
			return nil
		}
	}
	return nil
}

// passAnswer is how a pull request's turn of the attribution step ended, each ending named for what
// the step then does with the pull request (reconcileDeployAttribution).
type passAnswer int

const (
	// passAttributed is a turn that found the first deploy whose commit holds the merge: the step
	// stores it as the pull request's deploy (attributePullRequest) and records no end of the turn.
	passAttributed passAnswer = iota
	// passTried is a turn that ended with no holder for a reason of the pull request's own, and the
	// one ending at which the step records when the turn ended (markAttributionTried), so the pull
	// request goes behind every pull request of its repository not tried since and holds back none
	// of them. It has three reasons: every candidate answered that its commit does not hold the
	// merge; the turn spent attributionTurnCalls before the candidates ran out, so a pull request no
	// deploy holds takes no more of a pass than that; or the compare failed for a reason of the pair
	// in a repository that holds the deploy's commit (deployCommitHeld), which says nothing of the
	// other pull requests of the repository.
	passTried
	// passUnanswered is a turn that ended at a failure of the repository's (deployCommitAnswer):
	// every other pull request of the repository would fail the same way in this pass, so the step
	// asks nothing more about the repository in the pass and records no end of the turn.
	passUnanswered
	// passSpent is a turn the pass's allowance ran out in, before the candidates did: the step ends
	// the pass and records no end of the turn.
	passSpent
)

// deployCommit names a deploy's commit in a repository, in lower case: the key of a read of the
// commit within a pass.
type deployCommit struct {
	repo, commit string
}

// deployCommitAnswer is what the read of a deploy's commit (readDeployCommit) answers for a pair
// the compare could not answer for a reason of the pair (pairFailure), and so how the candidate
// ends (firstHoldingDeploy). A compare that fails for any other reason is the repository's,
// whatever a read of the pass holds: the turn ends passUnanswered at once, with no read. The read's
// answer is the commit's whatever the merge, so a pass reads each commit of a repository once and
// takes that answer for every pair of the commit.
type deployCommitAnswer int

const (
	// deployCommitAbsent is GitHub's proof that the repository does not hold the commit (422 No
	// commit found for SHA), so the commit's history holds no merge: the pair is stored DoesNotHold
	// in commit_holds, as the compare's answer would be, so no later pass asks about it again, and
	// the turn goes on to the next candidate.
	deployCommitAbsent deployCommitAnswer = iota
	// deployCommitHeld is a repository that holds the commit, so it is readable and the compare's
	// failure is the pair's: nothing is stored and the turn ends passTried.
	deployCommitHeld
	// deployCommitUnread is a read that failed (an App that cannot read the repository, a rate
	// limit, a 5xx, a transport failure): the failure is the repository's, and the turn ends
	// passUnanswered.
	deployCommitUnread
)

// firstHoldingDeploy is the first deploy of pr's candidates whose commit holds its merge, 0 where
// none does yet or the pass cannot tell, and how the turn ended. Two candidates of one commit (a
// config-only roll, two programs of one build) are asked about once: the second takes the first's
// answer and no call of the allowance.
//
// A pair the compare cannot answer for a reason of the pair takes one more call, the read of the
// deploy's commit (readDeployCommit), unless reads holds one from earlier in the pass; its answer
// ends the candidate (deployCommitAnswer). The read is needed because a route can record a deploy
// at a commit the repository does not hold, since it refuses only a proof of absence (api's
// recordDeploy), and the compare of such a commit answers 404 on every pass.
func (r *Reconcile) firstHoldingDeploy(
	ctx context.Context, pr unattributedPullRequest, budget *callBudget, reads map[deployCommit]deployCommitAnswer,
) (holder int64, ended passAnswer, err error) {
	candidates, err := listDeployCandidates(ctx, r.pool, pr)
	if err != nil {
		return 0, passSpent, fmt.Errorf("read the deploys that can hold %s#%d: %w", pr.repo, pr.number, err)
	}
	calls := 0
	// mayCall is whether the turn may make one more GitHub call, and counts the call where it may:
	// the turn's bound first, then the pass's allowance, of which it reserves the call. Where the
	// turn may not, it answers how the turn ends.
	mayCall := func() (passAnswer, bool) {
		if calls == attributionTurnCalls {
			return passTried, false
		}
		if !budget.reserve(1) {
			return passSpent, false
		}
		calls++
		return 0, true
	}
	asked := map[string]HoldAnswer{}
	for _, candidate := range candidates {
		answer, known := asked[candidate.commit]
		var failure error
		switch {
		case known:
		case candidate.stored != nil:
			answer = holdAnswerOf(*candidate.stored)
		default:
			if end, ok := mayCall(); !ok {
				return 0, end, nil
			}
			answer, failure = r.branches.commitHolds(ctx, r.pool, r.github, pr.repo, candidate.commit, pr.merge, time.Now(), false)
			budget.settle(1, 1)
		}
		if answer == HoldUnknown {
			if !pairFailure(failure) {
				return 0, passUnanswered, nil
			}
			key := deployCommit{repo: strings.ToLower(pr.repo), commit: candidate.commit}
			read, cached := reads[key]
			if !cached {
				if end, ok := mayCall(); !ok {
					return 0, end, nil
				}
				read = r.readDeployCommit(ctx, pr.repo, candidate.commit)
				budget.settle(1, 1)
				reads[key] = read
			}
			switch read {
			case deployCommitHeld:
				return 0, passTried, nil
			case deployCommitUnread:
				return 0, passUnanswered, nil
			}
			storeCommitHolds(ctx, r.pool, pr.repo, candidate.commit, pr.merge, false, time.Now())
			answer = DoesNotHold
		}
		asked[candidate.commit] = answer
		if answer == Holds {
			return candidate.id, passAttributed, nil
		}
	}
	return 0, passTried, nil
}

// readDeployCommit is the read of a deploy's commit for a pair the compare could not answer for a
// reason of the pair: whether repoFull holds commit (RepositoryHoldsCommit), as a
// deployCommitAnswer. It stores nothing.
func (r *Reconcile) readDeployCommit(ctx context.Context, repoFull, commit string) deployCommitAnswer {
	held, err := RepositoryHoldsCommit(ctx, r.github, repoFull, commit)
	switch {
	case err != nil:
		if !cannotSeeRepository(err) {
			slog.Warn("dispatch: ask whether a repository holds a deploy's commit", "repo", repoFull, "commit", commit, "error", err)
		}
		return deployCommitUnread
	case held:
		return deployCommitHeld
	default:
		return deployCommitAbsent
	}
}

// markAttributionTried sets pr's attribution_tried_at to the database's now(), the time the
// attribution step ended a turn of pr with no holder for a reason of pr's own (passTried, which
// names the reasons). Only the listing reads the column (unattributedPullRequestsQuery), which puts
// pr behind every pull request of its repository not tried since; the row's change trigger ignores
// it, so the write logs no change of the row for the views (delivery_pull_requests_changed).
func markAttributionTried(ctx context.Context, pool *store.Pool, pr unattributedPullRequest) error {
	_, err := pool.Exec(ctx, `update delivery_pull_requests set attribution_tried_at = now() where repo = $1 and number = $2`, pr.repo, pr.number)
	return err
}

func listUnattributedPullRequests(ctx context.Context, pool *store.Pool, limit int) ([]unattributedPullRequest, error) {
	rows, err := pool.Query(ctx, unattributedPullRequestsQuery, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (unattributedPullRequest, error) {
		var pr unattributedPullRequest
		err := row.Scan(&pr.repo, &pr.number, &pr.merge, &pr.mergedAt)
		return pr, err
	})
}

func listDeployCandidates(ctx context.Context, pool *store.Pool, pr unattributedPullRequest) ([]deployCandidate, error) {
	rows, err := pool.Query(ctx, deployCandidatesQuery, pr.repo, pr.mergedAt, pr.merge)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (deployCandidate, error) {
		var candidate deployCandidate
		err := row.Scan(&candidate.id, &candidate.commit, &candidate.stored)
		return candidate, err
	})
}

// attributePullRequest stores deploy as the deploy that shipped pr, once, and logs the change of
// the pull request's delivery row (delivery_change_log), as a write of the row would, so each view
// that reads the pull request's deploy reads it again.
func attributePullRequest(ctx context.Context, pool *store.Pool, pr unattributedPullRequest, deploy int64) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	tag, err := tx.Exec(ctx, `insert into pull_request_deploys (repo, number, merge_sha, deploy_id)
		values (lower($1), $2, $3, $4) on conflict (repo, number) do nothing`, pr.repo, pr.number, pr.merge, deploy)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		if _, err := tx.Exec(ctx, `select delivery_change_log('pull_request', null::text, $1::text, $2::integer::text, $3::timestamptz, $3::timestamptz)`,
			pr.repo, pr.number, pr.mergedAt); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// pullRequestShipJoin attaches to the pull request of delivery_pull_requests aliased alias the
// deploy that shipped it, as the columns of pullRequestShipColumns, null where none is attributed.
func pullRequestShipJoin(alias string) string {
	return `left join lateral (
			select d.id as ship_deploy, d.run_id as ship_run, d.deployed_at as ship_at
			from pull_request_deploys a join deploys d on d.id = a.deploy_id
			where a.repo = lower(` + alias + `.repo) and a.number = ` + alias + `.number
		) ship on true`
}

// pullRequestShipColumns are the columns pullRequestShipJoin attaches, in the order
// scanShippedPullRequest reads them, then ship_lead_timed, PullRequestDeploy.LeadTimed: whether
// the pull request merged (merged_at, a column of PullRequestColumns) at or after the deployed_at
// of the first deploy of its repository in lower case, null where none is attributed. That
// repository is the attributed deploy's, since the attribution step's candidates are deploys of
// the pull request's repository, so the column reads the pull request through ship.ship_deploy
// alone, and a statement whose ship is a from item of its own (earlierPullRequests) reads it as
// well: one read of deploys by its key and one of deploys_repository_deployed, whose first entry
// for the repository is the minimum.
const pullRequestShipColumns = `ship.ship_deploy, ship.ship_run, ship.ship_at,
	merged_at >= (
		select min(earliest.deployed_at) from deploys earliest
		where lower(earliest.repo) = (select lower(shipping.repo) from deploys shipping where shipping.id = ship.ship_deploy)
	) as ship_lead_timed`

// scanShippedPullRequest decodes one row of PullRequestColumns, then pullRequestShipColumns, then
// extra, into a DeliveryPullRequest with its Deploy.
func scanShippedPullRequest(row pgx.Row, extra ...any) (DeliveryPullRequest, error) {
	var deployID *int64
	var deploy PullRequestDeploy
	var deployedAt *time.Time
	var leadTimed *bool
	pr, err := scanPullRequest(row, append([]any{&deployID, &deploy.RunID, &deployedAt, &leadTimed}, extra...)...)
	if err != nil {
		return DeliveryPullRequest{}, err
	}
	if deployID != nil && deployedAt != nil {
		deploy.DeployID, deploy.DeployedAt = *deployID, deployedAt.UTC()
		deploy.LeadTimed = leadTimed != nil && *leadTimed
		pr.Deploy = &deploy
	}
	return pr, nil
}

// ReadDeployedRepositories is every repository that has a deploy, in lower case: a pull request of
// one of them is tracked whether or not it is the deploy repository's (ComputeDeployedStatus).
func ReadDeployedRepositories(ctx context.Context, q Querier) (map[string]bool, error) {
	rows, err := q.Query(ctx, `select distinct repo from deploys`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	repos := map[string]bool{}
	for rows.Next() {
		var repo string
		if err := rows.Scan(&repo); err != nil {
			return nil, err
		}
		repos[strings.ToLower(repo)] = true
	}
	return repos, rows.Err()
}
