// Package delivery is LEGION-567 slice 1: the delivery timeline's stored facts (population pull
// requests, deploy-workflow and PR-checks workflow runs with their jobs, and the one
// delivery_settings record), their intake from the GitHub events Envoy relays over NATS, and the
// five-minute GitHub-App reconcile that backfills and catches a missed event. Population, the
// production applies and failure-attribution are pure functions in population.go, containment.go
// and failures.go, unit-tested without Postgres; the deploy that shipped a pull request is the
// stored attribution of deploy_attribution.go.
package delivery

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// SettingsColumns is the delivery_settings select list ScanSettings reads, in scan order; every
// query that returns the settings row selects exactly this.
const SettingsColumns = `deploy_repo, deploy_workflow_path, production_job_names, production_apply_step_name, pr_checks_workflow_path, population_authors, excluded_repos, staging_e2e_job_name, staging_apply_job_name, pr_checks_rollup_job_name, last_event_at, last_reconcile_at, last_error, updated_by, updated_at`

func ScanSettings(row pgx.Row) (DeliverySettings, error) {
	var settings DeliverySettings
	var updatedBy []byte
	if err := row.Scan(
		&settings.DeployRepo, &settings.DeployWorkflowPath, &settings.ProductionJobNames, &settings.ProductionApplyStepName,
		&settings.PRChecksWorkflowPath, &settings.PopulationAuthors, &settings.ExcludedRepos,
		&settings.StagingE2EJobName, &settings.StagingApplyJobName, &settings.PRChecksRollupJobName,
		&settings.LastEventAt, &settings.LastReconcileAt, &settings.LastError, &updatedBy, &settings.UpdatedAt,
	); err != nil {
		return DeliverySettings{}, err
	}
	if err := json.Unmarshal(updatedBy, &settings.UpdatedBy); err != nil {
		return DeliverySettings{}, fmt.Errorf("decode delivery settings author: %w", err)
	}
	return settings, nil
}

// ErrNoSettings is "delivery_settings has no row yet": intake and reconcile stay idle, and the
// API answers that delivery is not configured, rather than guessing a repository.
var ErrNoSettings = errors.New("delivery settings are not configured")

// GetSettings reads the one delivery_settings row in q (the pool, or a transaction a read of
// several statements holds), or ErrNoSettings when none has been written yet.
func GetSettings(ctx context.Context, q Querier) (DeliverySettings, error) {
	settings, err := ScanSettings(q.QueryRow(ctx, `select `+SettingsColumns+` from delivery_settings where singleton`))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return DeliverySettings{}, ErrNoSettings
		}
		return DeliverySettings{}, err
	}
	return settings, nil
}

// PutSettings upserts the one delivery_settings row, clearing the freshness columns and every
// delivery_reconcile_progress row: a settings change (a different repository, a different
// population) makes the previous freshness and every step's recorded progress meaningless, and
// the next reconcile sets both again from scratch. The delete rides the same statement as the
// upsert (a data-modifying CTE, which Postgres runs exactly once whether or not the outer query
// reads its output) so no pass can ever see the new settings beside the old settings' progress.
// Takes the pool directly, not a
// transaction: putDeliverySettings (api/settings_delivery.go) deliberately does not wrap this in
// a transaction+event+publish the way sibling settings routes do, since delivery_settings is a
// true singleton with no project/issue/artifact to own an event against (see that handler's own
// doc comment and events/broker.go's eventOwnerKey).
func PutSettings(ctx context.Context, pool *store.Pool, settings DeliverySettings, actor model.Actor) (DeliverySettings, error) {
	actorJSON, err := json.Marshal(actor)
	if err != nil {
		return DeliverySettings{}, fmt.Errorf("encode delivery settings author: %w", err)
	}
	// pgx sends a nil slice as SQL NULL, not the column default: an explicit insert value always
	// wins over the default, so a nil slice here would violate the not-null constraint instead
	// of quietly becoming '{}'.
	populationAuthors, excludedRepos := settings.PopulationAuthors, settings.ExcludedRepos
	if populationAuthors == nil {
		populationAuthors = []string{}
	}
	if excludedRepos == nil {
		excludedRepos = []string{}
	}
	return ScanSettings(pool.QueryRow(ctx, `
		with cleared as (delete from delivery_reconcile_progress)
		insert into delivery_settings (
			singleton, deploy_repo, deploy_workflow_path, production_job_names, production_apply_step_name,
			pr_checks_workflow_path, population_authors, excluded_repos,
			staging_e2e_job_name, staging_apply_job_name, pr_checks_rollup_job_name, updated_by
		)
		values (true, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		on conflict (singleton) do update set
			deploy_repo = excluded.deploy_repo,
			deploy_workflow_path = excluded.deploy_workflow_path,
			production_job_names = excluded.production_job_names,
			production_apply_step_name = excluded.production_apply_step_name,
			pr_checks_workflow_path = excluded.pr_checks_workflow_path,
			population_authors = excluded.population_authors,
			excluded_repos = excluded.excluded_repos,
			staging_e2e_job_name = excluded.staging_e2e_job_name,
			staging_apply_job_name = excluded.staging_apply_job_name,
			pr_checks_rollup_job_name = excluded.pr_checks_rollup_job_name,
			last_event_at = null,
			last_reconcile_at = null,
			last_error = null,
			updated_by = excluded.updated_by,
			updated_at = now()
		returning `+SettingsColumns,
		settings.DeployRepo, settings.DeployWorkflowPath, settings.ProductionJobNames, settings.ProductionApplyStepName,
		settings.PRChecksWorkflowPath, populationAuthors, excludedRepos,
		settings.StagingE2EJobName, settings.StagingApplyJobName, settings.PRChecksRollupJobName, actorJSON,
	))
}

// RecordEventAt advances delivery_settings.last_event_at to the database's now(): called after
// intake processes a GitHub envelope. The database's clock, not the calling process's, so server
// processes whose clocks disagree still stamp one clock. Never moves it backward: now() is the
// statement's transaction start, so an update that started earlier and commits later cannot make
// the freshness row look staler than it is.
func RecordEventAt(ctx context.Context, pool *store.Pool) error {
	_, err := pool.Exec(ctx, `
		update delivery_settings set last_event_at = greatest(last_event_at, now())
		where singleton
	`)
	return err
}

// RecordReconcileSuccess sets delivery_settings.last_reconcile_at to t and clears last_error:
// called only once a reconcile pass's every GitHub-touching step has actually succeeded.
// last_reconcile_at deliberately does NOT advance on a failed pass (see RecordReconcileError) --
// unlike architecture_sources' last_sync_at, which advances on every attempt and tracks failure
// separately, this freshness row's whole purpose is "when did this last actually refresh data",
// so a pass that touched nothing successfully must not look like one that did.
func RecordReconcileSuccess(ctx context.Context, pool *store.Pool, t time.Time) error {
	_, err := pool.Exec(ctx, `update delivery_settings set last_reconcile_at = $1, last_error = null where singleton`, t)
	return err
}

// RecordReconcileError records a failed reconcile pass's reason in delivery_settings.last_error,
// without advancing last_reconcile_at: a missing GitHub App permission, a rate limit, or any
// other failure is named here so the freshness row (and the API) can show it, rather than the
// pass silently reporting itself healthy by advancing the timestamp anyway.
func RecordReconcileError(ctx context.Context, pool *store.Pool, message string) error {
	_, err := pool.Exec(ctx, `update delivery_settings set last_error = $1 where singleton`, message)
	return err
}

// ReconcileProgressThrough reads one step's recorded progress under scope, or a zero time when
// the step has none (no row, or a row recorded against another scope).
func ReconcileProgressThrough(ctx context.Context, pool *store.Pool, step, scope string) (time.Time, error) {
	var through time.Time
	err := pool.QueryRow(ctx, `select through from delivery_reconcile_progress where step = $1 and scope = $2`, step, scope).Scan(&through)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	return through, nil
}

// RecordReconcileProgress records that step has imported everything up to through, under scope.
// Within one scope progress only ever moves forward (greatest): a resumed pass re-reads its
// overlap, so its first window can end before the progress already recorded, and that must not
// move the step backward. A row recorded under another scope is replaced outright, since that
// scope's window says nothing about this one's.
func RecordReconcileProgress(ctx context.Context, pool *store.Pool, step, scope string, through time.Time) error {
	_, err := pool.Exec(ctx, `
		insert into delivery_reconcile_progress (step, scope, through)
		values ($1, $2, $3)
		on conflict (step) do update set
			scope = excluded.scope,
			through = case
				when delivery_reconcile_progress.scope = excluded.scope
					then greatest(delivery_reconcile_progress.through, excluded.through)
				else excluded.through
			end,
			updated_at = now()
	`, step, scope, through)
	return err
}

type backfillProgress struct {
	through, beganAt time.Time
	found            bool
}

func readBackfillProgress(ctx context.Context, pool *store.Pool, step, scope string) (backfillProgress, error) {
	var row backfillProgress
	err := pool.QueryRow(ctx, `
		select through, began_at from delivery_reconcile_progress
		where step = $1 and scope = $2 and began_at is not null
	`, step, scope).Scan(&row.through, &row.beganAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return backfillProgress{}, nil
	}
	if err != nil {
		return backfillProgress{}, err
	}
	row.found = true
	return row, nil
}

// StartBackfillProgress begins a backfill step over [through, beganAt] under scope. A row already
// recorded under the same scope with a began_at stands, since two reconciles beginning the same
// backfill at once must agree on one; any other row of the step (another scope's) is replaced.
func StartBackfillProgress(ctx context.Context, pool *store.Pool, step, scope string, through, beganAt time.Time) error {
	_, err := pool.Exec(ctx, `
		insert into delivery_reconcile_progress (step, scope, through, began_at)
		values ($1, $2, $3, $4)
		on conflict (step) do update set
			scope = excluded.scope, through = excluded.through, began_at = excluded.began_at, updated_at = now()
		where delivery_reconcile_progress.scope <> excluded.scope or delivery_reconcile_progress.began_at is null
	`, step, scope, through, beganAt)
	return err
}

// AdvanceBackfillProgress records that a backfill step has stored every run up to through. It
// updates only the step's own row under scope and never inserts one: a settings change deletes
// every progress row (PutSettings) while a pass may still be walking, and an insert would
// recreate the old scope's row with no began_at, which the next pass's start could not tell
// apart. Progress only moves forward (greatest), so a second reconcile overlapping in a rolling
// deploy cannot move it back.
func AdvanceBackfillProgress(ctx context.Context, pool *store.Pool, step, scope string, through time.Time) error {
	_, err := pool.Exec(ctx, `
		update delivery_reconcile_progress
		set through = greatest(through, $3), updated_at = now()
		where step = $1 and scope = $2 and began_at is not null
	`, step, scope, through)
	return err
}

// PruneMergedPullRequestProgress deletes the merged-PR search progress of every installation
// outside keep -- an App installation that was removed, or one whose repositories moved to
// another. Its row would otherwise sit in delivery_reconcile_progress for good: nothing else
// deletes a step's row, and the step name carries an installation id no listing answers any
// more. keep empty deletes every installation's row, which is what an App with no installations
// means.
func PruneMergedPullRequestProgress(ctx context.Context, pool *store.Pool, keep []int64) error {
	steps := make([]string, 0, len(keep))
	for _, installationID := range keep {
		steps = append(steps, mergedPullRequestsStep(installationID))
	}
	_, err := pool.Exec(ctx, `
		delete from delivery_reconcile_progress
		where starts_with(step, $1) and not (step = any($2))
	`, mergedPullRequestsStepPrefix, steps)
	return err
}

// PullRequestColumns is the delivery_pull_requests select list ScanPullRequest reads, in scan
// order.
const PullRequestColumns = `repo, number, title, url, author, created_at, merged_at, first_commit_at, merge_commit_sha, additions, deletions, rework, issue_key, sessions, partial, unfetchable_at, unfetchable_reason, updated_at, attribution_title_keys, attribution_cited_issues, attribution_branch_keys, attribution_commit_keys, attribution_body_trailer_keys, attribution_commit_trailer_keys`

// ScanPullRequest decodes one PullRequestColumns row into a DeliveryPullRequest.
func ScanPullRequest(row pgx.Row) (DeliveryPullRequest, error) {
	return scanPullRequest(row)
}

// scanPullRequest is ScanPullRequest for a row that selects more columns after
// PullRequestColumns, scanned into extra in order.
func scanPullRequest(row pgx.Row, extra ...any) (DeliveryPullRequest, error) {
	var pr DeliveryPullRequest
	var inputs AttributionInputs
	dest := []any{
		&pr.Repo, &pr.Number, &pr.Title, &pr.URL, &pr.Author, &pr.CreatedAt, &pr.MergedAt,
		&pr.FirstCommitAt, &pr.MergeCommitSHA, &pr.Additions, &pr.Deletions, &pr.Rework,
		&pr.IssueKey, &pr.Sessions, &pr.Partial, &pr.UnfetchableAt, &pr.UnfetchableReason, &pr.UpdatedAt,
		&inputs.TitleKeys, &inputs.CitedIssues, &inputs.BranchKeys, &inputs.CommitKeys,
		&inputs.BodyTrailerKeys, &inputs.CommitTrailerKeys,
	}
	if err := row.Scan(append(dest, extra...)...); err != nil {
		return DeliveryPullRequest{}, err
	}
	if inputs.TitleKeys != nil {
		pr.Attribution = &inputs
	}
	return pr, nil
}

// UpsertPullRequest writes pr, keyed on (repo, number). Every field pr carries overwrites the
// stored row's EXCEPT when doing so would regress a complete row (Partial: false, real attribution
// already resolved) to a partial one: the WHERE clause on the UPDATE refuses that specific case,
// leaving the existing complete row untouched instead. This matters because reconcile's merged-PR
// search re-finds every PR merged in roughly the last hour on every five-minute pass (its own
// overlap window), including ones intake's live NATS path already completed moments earlier with
// real session/issue attribution the search result can't carry -- without this guard, reconcile
// would silently wipe that attribution back to empty within one pass of every merge, deterministic
// and immediate, not a race. A live intake write that knows only the envelope's fields passes nil
// for the rest and Partial true the first time a PR is seen; a later completing fetch or reconcile
// pass overwrites that same row with the complete fields and Partial false, which the WHERE clause
// always allows (excluded.partial = false never regresses anything). The one shared upsert both
// paths call, so "the reconcile catches a missed event" and "the completing fetch completes a
// partial row" are the same code path, never two implementations that can drift. Every call also
// clears unfetchable_at/unfetchable_reason to null: a successful write is itself the "it is
// fetchable after all" signal, whichever path (a webhook retry, a later reconcile pass) made it.
func UpsertPullRequest(ctx context.Context, pool *store.Pool, pr DeliveryPullRequest) error {
	sessions := pr.Sessions
	if sessions == nil {
		// pgx sends a nil slice as SQL NULL, not the column default: an explicit insert value
		// always wins over the default, so a nil Sessions here would violate the not-null
		// constraint instead of quietly becoming '{}'.
		sessions = []string{}
	}
	// A write that carries no attribution inputs (a search result, a partial envelope row) keeps
	// the ones stored, which only a read of the pull request's text replaces. A write that carries
	// them stores all six, never a nil slice (SQL NULL). No write here ends an edit's stale mark
	// (ForgetAttributionInputs): this write does not say when its read began, so only the
	// backfill's store, which does, ends it (StoreAttributionInputs).
	var inputs [6][]string
	if a := pr.Attribution; a != nil {
		inputs = [6][]string{nonNil(a.TitleKeys), nonNil(a.CitedIssues), nonNil(a.BranchKeys), nonNil(a.CommitKeys),
			nonNil(a.BodyTrailerKeys), nonNil(a.CommitTrailerKeys)}
	}
	return appliedOnce(ctx, pool, effectPullRequest, func(q dbWriter) error {
		_, err := q.Exec(ctx, `
		insert into delivery_pull_requests (
			repo, number, title, url, author, created_at, merged_at, first_commit_at,
			merge_commit_sha, additions, deletions, rework, issue_key, sessions, partial,
			attribution_title_keys, attribution_cited_issues, attribution_branch_keys, attribution_commit_keys,
			attribution_body_trailer_keys, attribution_commit_trailer_keys
		)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
		on conflict (repo, number) do update set
			title = excluded.title,
			url = excluded.url,
			author = excluded.author,
			created_at = excluded.created_at,
			merged_at = excluded.merged_at,
			first_commit_at = excluded.first_commit_at,
			merge_commit_sha = excluded.merge_commit_sha,
			additions = excluded.additions,
			deletions = excluded.deletions,
			rework = excluded.rework,
			issue_key = excluded.issue_key,
			sessions = excluded.sessions,
			partial = excluded.partial,
			attribution_title_keys = coalesce(excluded.attribution_title_keys, delivery_pull_requests.attribution_title_keys),
			attribution_cited_issues = coalesce(excluded.attribution_cited_issues, delivery_pull_requests.attribution_cited_issues),
			attribution_branch_keys = coalesce(excluded.attribution_branch_keys, delivery_pull_requests.attribution_branch_keys),
			attribution_commit_keys = coalesce(excluded.attribution_commit_keys, delivery_pull_requests.attribution_commit_keys),
			attribution_body_trailer_keys = coalesce(excluded.attribution_body_trailer_keys, delivery_pull_requests.attribution_body_trailer_keys),
			attribution_commit_trailer_keys = coalesce(excluded.attribution_commit_trailer_keys, delivery_pull_requests.attribution_commit_trailer_keys),
			unfetchable_at = null,
			unfetchable_reason = null,
			updated_at = now()
		where delivery_pull_requests.partial or not excluded.partial
	`,
			pr.Repo, pr.Number, pr.Title, pr.URL, pr.Author, pr.CreatedAt, pr.MergedAt, pr.FirstCommitAt,
			pr.MergeCommitSHA, pr.Additions, pr.Deletions, pr.Rework, pr.IssueKey, sessions, pr.Partial,
			inputs[0], inputs[1], inputs[2], inputs[3], inputs[4], inputs[5],
		)
		return err
	})
}

func nonNil(list []string) []string {
	if list == nil {
		return []string{}
	}
	return list
}

// StoreAttributionInputs writes the attribution inputs the backfill read for a complete row, the
// session trailers its commits name and the issue resolved from them, leaving every other fact
// the row holds alone, and ends the row's stale mark (ForgetAttributionInputs). It is the one
// write that ends that mark.
//
// listed is the row's updated_at as the backfill listed it, before its read of GitHub began, and
// the write applies only while the row still holds it. The writes this guard orders a store
// against all move updated_at: the forget, strictly past the value the row holds, and the two
// writes of inputs read from the pull request's text, this function and UpsertPullRequest, to
// now(). So a forget or a completion that ran after the listing, which the read may not have
// seen, voids this store, and the row stays listed for a later pass, whose read begins after it.
// A new writer of the stale mark, or of inputs read from the text, must move updated_at the same
// way. No other write of the row writes either, and updated_at is no version of the whole row:
// MarkPullRequestUnfetchable, RecordDeployedEvents and the rename pass leave it as it is (the
// rename pass rewrites the stored cited issues to a repository's new name, which is no read of
// the text), and AttributePullRequests moves it only where it moves the issue.
//
// The backfill also stores a row's own inputs back where GitHub answers its pull request or
// repository gone (readAttributionInputs): the row keeps the inputs, sessions and issue it has, a
// null trailer column becomes empty, which the batch reads exactly as it read the null, and the
// stale mark ends. So the backfill does not ask again every pass, and the row is not marked
// unfetchable (MarkPullRequestUnfetchable): it is complete, the timeline's metrics read it, and
// nothing would clear that mark.
func StoreAttributionInputs(ctx context.Context, pool *store.Pool, repo string, number int, listed time.Time, inputs AttributionInputs, sessions []string, issueKey *string) error {
	_, err := pool.Exec(ctx, `
		update delivery_pull_requests
		set attribution_title_keys = $3, attribution_cited_issues = $4, attribution_branch_keys = $5,
			attribution_commit_keys = $6, sessions = $7, issue_key = $8, attribution_checked_at = now(),
			attribution_body_trailer_keys = $9, attribution_commit_trailer_keys = $10,
			attribution_inputs_stale = false, updated_at = now()
		where repo = $1 and number = $2 and updated_at = $11
	`, repo, number, nonNil(inputs.TitleKeys), nonNil(inputs.CitedIssues), nonNil(inputs.BranchKeys),
		nonNil(inputs.CommitKeys), nonNil(sessions), issueKey, nonNil(inputs.BodyTrailerKeys), nonNil(inputs.CommitTrailerKeys), listed)
	return err
}

// ForgetAttributionInputs marks repo#number's delivery row's attribution inputs stale, so the
// backfill reads them from GitHub again (ListUnreadAttributionPullRequests). GitHub lets a merged
// pull request's title and body be edited, which changes what the inputs were read from, and
// nothing else reads a merged row's inputs again: the batch resolves the stored ones
// (AttributePullRequests), so without this the delivery row stays credited by the text as it was
// at the merge while the edit moves the head row. The stored inputs stay until the read replaces
// them, so the batch keeps crediting the row by them meanwhile, and a read GitHub answers gone
// stores them back as they are (StoreAttributionInputs) rather than leaving a row with no inputs,
// which the batch would skip for good.
//
// The mark is safe to end only where a read that began after this forget has been stored, so the
// forget also moves updated_at past the value the row holds, and the backfill's store applies
// only while the row holds the updated_at it listed (StoreAttributionInputs): a read already in
// flight when the edit arrived stores nothing, and the next pass reads the edited text. It marks
// the row whatever its state. A partial row's completion may have read the text before the edit
// and write after this, and no write but the backfill's ends the mark (UpsertPullRequest), so the
// completed row is read once more; an unfetchable row is read again once a write makes it
// fetchable.
func ForgetAttributionInputs(ctx context.Context, pool *store.Pool, repo string, number int) error {
	_, err := pool.Exec(ctx, `
		update delivery_pull_requests
		set attribution_inputs_stale = true, updated_at = greatest(clock_timestamp(), updated_at + interval '1 microsecond')
		where repo = $1 and number = $2
	`, repo, number)
	if err != nil {
		return fmt.Errorf("forget the attribution inputs of %s#%d: %w", repo, number, err)
	}
	return nil
}

// ListPullRequestsWaitingAt lists the deploy repository's pull requests merged before at that had
// not shipped by then, oldest merge first and those merged in one instant by id (as
// ListPullRequestsInWindow orders them), up to maxPullRequestsPerWindow, each with the deploy that
// shipped it afterwards (DeliveryPullRequest.Deploy, nil while it still waits): what the
// timeline's waiting line starts its window from. A pull request had shipped by at where its
// stored deploy (pull_request_deploys, the first deploy whose commit holds its merge) was deployed
// before at, and waits where it has none.
func ListPullRequestsWaitingAt(ctx context.Context, pool *store.Pool, deployRepo string, at time.Time) ([]DeliveryPullRequest, error) {
	rows, err := pool.Query(ctx, pullRequestsWaitingAtQuery, deployRepo, at, maxPullRequestsPerWindow)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	waiting := []DeliveryPullRequest{}
	for rows.Next() {
		pr, err := scanShippedPullRequest(rows)
		if err != nil {
			return nil, err
		}
		waiting = append(waiting, pr)
	}
	return waiting, rows.Err()
}

// pullRequestsWaitingAtQuery is ListPullRequestsWaitingAt's read, built once, at start.
var pullRequestsWaitingAtQuery = `
		select ` + PullRequestColumns + `, ` + pullRequestShipColumns + `
		from delivery_pull_requests pr
		` + pullRequestShipJoin("pr") + `
		where pr.repo = $1 and pr.merged_at < $2 and (ship.ship_at is null or ship.ship_at >= $2)
		order by pr.merged_at, (pr.repo || '#' || pr.number) collate "C"
		limit $3`

// shippingJobs is the from and where clauses of the successful production jobs (jobNames), alias j,
// of the deploy runs on main of repo, alias r, as Production.Conclusion reads a job, applyStep being
// its step. A run on another branch, or one stored before head_branch was (null until the
// reconcile's backfill fills it), counts for nothing. Each statement that embeds it adds its own
// bounds on j.completed_at and on the run's creation (runCreatedAt). repo, jobNames and applyStep
// are the placeholders of the query that embeds it, bound to the deploy repository,
// Production.JobNames and Production.ApplyStep.
func shippingJobs(repo, jobNames, applyStep string) string {
	return `from delivery_runs r
			join delivery_run_jobs j on j.repo = r.repo and j.run_id = r.run_id and j.name = any(` + jobNames + `)
			where r.repo = ` + repo + ` and r.kind = 'deploy' and r.head_branch = 'main' and j.conclusion = 'success'
				and (` + applyStep + `::text is null or j.apply_step is distinct from ` + applyStep + ` or j.apply_step_conclusion = 'success')`
}

// firstShipCompletion is the SQL of the completion of a successful production job (shippingJobs)
// of the deploy run on main GitHub created first among those created after a moment, created
// being the condition on the run's creation that says after what (`>= $3`), or null when no such
// run holds one. It bounds the apply runs a window reads (applyRunsCreated): a run's job completes
// after the run is created, so a run created after this completion completes after it too. It
// decides no deploy. The read of delivery_runs_kind_created oldest first ends at the first run
// holding such a job, rather than probing the jobs of every run created since.
func firstShipCompletion(repo, jobNames, applyStep, created string) string {
	return `select j.completed_at
			` + shippingJobs(repo, jobNames, applyStep) + `
				and j.completed_at is not null and ` + runCreatedAt + ` ` + created + `
			order by ` + runCreatedAt + `
			limit 1`
}

// DeletePullRequest removes a stored row: a provisional row written from an envelope alone
// (population author and repository already passed, but the task-label check needs the
// completing fetch's labels) turns out, once completed, to be a task PR after all. Deleting
// rather than updating it is correct here because a task PR is never in the population at
// all -- storing it with some "excluded" flag would be a second representation of "not
// population" alongside "the row does not exist", which is the one this schema already has.
func DeletePullRequest(ctx context.Context, pool *store.Pool, repo string, number int) error {
	_, err := pool.Exec(ctx, `delete from delivery_pull_requests where repo = $1 and number = $2`, repo, number)
	return err
}

// MarkPullRequestUnfetchable records that repo#number's completing fetch answered a permanent
// 404 or 410 (FetchPullRequest's ErrPullRequestNotFound) or a 404 resolving which installation
// covers the repository (githubapp.ErrNoInstallation): the pull request or its repository no
// longer exists, or no longer reaches this token. ListPartialPullRequests and
// ListUnreadAttributionPullRequests stop returning the row until a later successful
// UpsertPullRequest clears it (a webhook retry, or a reconcile pass once the repository or PR
// becomes reachable again). Conditioned on the row still needing that fetch (partial, or its
// attribution inputs never read): a concurrent write (a live webhook, or another goroutine of
// this same reconcile pass racing a retried fetch) can complete the row between this caller's own
// failed fetch and this UPDATE running, and marking it unfetchable after that would silently
// throw the completion away. A complete row with stored inputs is never marked: where GitHub
// answers it gone, the backfill stores those inputs back instead (readAttributionInputs,
// StoreAttributionInputs).
func MarkPullRequestUnfetchable(ctx context.Context, pool *store.Pool, repo string, number int, reason string) error {
	_, err := pool.Exec(ctx, `
		update delivery_pull_requests
		set unfetchable_at = now(), unfetchable_reason = $3
		where repo = $1 and number = $2 and (partial or attribution_title_keys is null)
	`, repo, number, reason)
	return err
}

// CountUnfetchablePullRequests counts every row MarkPullRequestUnfetchable has marked, for the
// freshness row's "N pull requests can no longer be fetched from GitHub".
func CountUnfetchablePullRequests(ctx context.Context, pool *store.Pool) (int, error) {
	var count int
	err := pool.QueryRow(ctx, `select count(*) from delivery_pull_requests where unfetchable_at is not null`).Scan(&count)
	return count, err
}

// ListPartialPullRequests lists every partial=true row, oldest merge first: the reconcile's cheap
// way to find rows a completing fetch never finished, using delivery_pull_requests_partial
// instead of a full table scan. Not scoped to one repository: a population pull request (and so a
// partial row) can be in any repository the population authors merge into, not just the
// configured deploy repository.
func ListPartialPullRequests(ctx context.Context, pool *store.Pool) ([]DeliveryPullRequest, error) {
	return listPullRequests(ctx, pool, `
		select `+PullRequestColumns+`
		from delivery_pull_requests
		where partial and unfetchable_at is null
		order by repo, number
	`)
}

// attributionInputsUnread is the condition on a delivery_pull_requests row whose attribution
// inputs the backfill reads from GitHub, the one statement of that rule: the inputs were never
// read (a row stored before they were), the trailer keys were not (a row stored before
// 20261128154633, or by the release before it, which names neither column), or an edit after the
// merge marked them stale (ForgetAttributionInputs), which only a backfill read that began after
// the edit's forget ends (StoreAttributionInputs). The batch reads a null trailer column as no
// trailer, so such a row read no further would be judged by its mentions alone for good, while
// its head row is judged by its trailer. Every write of this build stores all six inputs or none,
// so the body's trailer keys stand for both. delivery_pull_requests_attribution_unread is partial
// on it. Only the first term may lead to MarkPullRequestUnfetchable: a row with stored inputs
// keeps them (readAttributionInputs).
const attributionInputsUnread = `(attribution_title_keys is null or attribution_body_trailer_keys is null or attribution_inputs_stale)`

// ListUnreadAttributionPullRequests lists up to limit complete rows whose attribution inputs
// the backfill reads (attributionInputsUnread), newest merge first: the reconcile's backfill of
// them, through delivery_pull_requests_attribution_unread.
func ListUnreadAttributionPullRequests(ctx context.Context, pool *store.Pool, limit int) ([]DeliveryPullRequest, error) {
	return listPullRequests(ctx, pool, `
		select `+PullRequestColumns+`
		from delivery_pull_requests
		where `+attributionInputsUnread+` and not partial and unfetchable_at is null
		order by merged_at desc nulls last, repo, number
		limit $1
	`, limit)
}

func listPullRequests(ctx context.Context, pool *store.Pool, query string, args ...any) ([]DeliveryPullRequest, error) {
	rows, err := pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	prs := []DeliveryPullRequest{}
	for rows.Next() {
		pr, err := ScanPullRequest(rows)
		if err != nil {
			return nil, err
		}
		prs = append(prs, pr)
	}
	return prs, rows.Err()
}

// RunColumns is the delivery_runs select list ScanRun reads, in scan order.
const RunColumns = `repo, run_id, kind, pr_number, head_sha, head_commit_at, started_at, created_at, completed_at, conclusion, url, head_branch, event, run_attempt`

// runCreatedAt is when GitHub created the delivery_runs row r: DeliveryRun.Created in SQL, whose
// comment says why a row without created_at reads started_at. delivery_runs_kind_created
// (migration 0108) indexes (repo, kind, this expression), so every query that filters or orders
// on it writes it exactly so, over the alias r.
const runCreatedAt = `coalesce(r.created_at, r.started_at)`

func ScanRun(row pgx.Row) (DeliveryRun, error) {
	return scanRun(row)
}

func scanRun(row pgx.Row, extra ...any) (DeliveryRun, error) {
	var run DeliveryRun
	var kind string
	var conclusion *string
	dest := make([]any, 0, 14+len(extra))
	dest = append(dest,
		&run.Repo, &run.RunID, &kind, &run.PRNumber, &run.HeadSHA, &run.HeadCommitAt,
		&run.StartedAt, &run.CreatedAt, &run.CompletedAt, &conclusion, &run.URL, &run.HeadBranch, &run.Event, &run.RunAttempt,
	)
	if err := row.Scan(append(dest, extra...)...); err != nil {
		return DeliveryRun{}, err
	}
	run.Kind = DeliveryRunKind(kind)
	if conclusion != nil {
		c := DeliveryRunConclusion(*conclusion)
		run.Conclusion = &c
	}
	return run, nil
}

// UpsertRun writes run, keyed on (repo, run_id). Like UpsertPullRequest, intake and reconcile
// share this one upsert: a run intake saw only in progress (nil CompletedAt/Conclusion) and a
// reconcile pass that reads it already concluded both write through here, and the later,
// more-complete write simply wins — there is no ordering to get wrong because every write states
// the run's whole current fields, not a delta.
func UpsertRun(ctx context.Context, pool *store.Pool, run DeliveryRun) error {
	var conclusion *string
	if run.Conclusion != nil {
		c := string(*run.Conclusion)
		conclusion = &c
	}
	return appliedOnce(ctx, pool, effectRun, func(q dbWriter) error {
		_, err := q.Exec(ctx, `
		insert into delivery_runs (repo, run_id, kind, pr_number, head_sha, head_commit_at, started_at, created_at, completed_at, conclusion, url, head_branch, event, run_attempt)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		on conflict (repo, run_id) do update set
			kind = excluded.kind,
			pr_number = excluded.pr_number,
			head_sha = excluded.head_sha,
			head_commit_at = excluded.head_commit_at,
			started_at = excluded.started_at,
			created_at = excluded.created_at,
			completed_at = excluded.completed_at,
			conclusion = excluded.conclusion,
			url = excluded.url,
			head_branch = excluded.head_branch,
			event = excluded.event,
			run_attempt = excluded.run_attempt
	`, run.Repo, run.RunID, string(run.Kind), run.PRNumber, run.HeadSHA, run.HeadCommitAt, run.StartedAt, run.CreatedAt, run.CompletedAt, conclusion, run.URL, run.HeadBranch, run.Event, run.RunAttempt)
		return err
	})
}

// JobColumns is the delivery_run_jobs select list ScanJob reads, in scan order.
const JobColumns = `repo, run_id, name, started_at, completed_at, conclusion, apply_step, apply_step_conclusion`

func ScanJob(row pgx.Row) (DeliveryRunJob, error) {
	var job DeliveryRunJob
	var conclusion, stepConclusion *string
	if err := row.Scan(
		&job.Repo, &job.RunID, &job.Name, &job.StartedAt, &job.CompletedAt, &conclusion,
		&job.ApplyStep, &stepConclusion,
	); err != nil {
		return DeliveryRunJob{}, err
	}
	if conclusion != nil {
		c := DeliveryJobConclusion(*conclusion)
		job.Conclusion = &c
	}
	if stepConclusion != nil {
		c := DeliveryJobConclusion(*stepConclusion)
		job.ApplyStepConclusion = &c
	}
	return job, nil
}

// ErrRunGone is UpsertRunJobs' answer when no delivery_runs row has the run's repository and id,
// as when the repository rename pass moves the run to the new name and commits while the write
// waits on the run's row. The write then stores nothing, so its caller reports the listing as
// lost rather than stored.
var ErrRunGone = errors.New("the run is not stored")

// UpsertRunJobs writes every job of one run, keyed on (repo, run_id, name): a job's own identity
// is its name, since GitHub does not number jobs and a run never repeats one within the attempt
// intake and reconcile keep. The run's row must already be stored: where no delivery_runs row has
// repo and runID, it writes nothing and answers ErrRunGone.
// complete is whether this listing came from GitHub after every listed job finished: until a
// complete listing lands, the backfill keeps listing the run's jobs (ListRunIDsSkippingJobs). A
// complete listing with a running job is a caller bug and is refused before anything is written.
// A read never undoes a later one: a finished job is never replaced by an unfinished one, and
// jobs_complete never goes back to false, so a read taken while the run ran that lands after the
// run's end changes nothing. Reaching here means ListWorkflowRunJobs just succeeded for this run,
// so this also clears jobs_unfetchable_at/jobs_unfetchable_reason to null: a successful listing is
// itself the "it is fetchable after all" signal, the same way a successful UpsertPullRequest
// clears unfetchable_at/unfetchable_reason.
//
// One statement locks the run for no key update, then upserts its jobs in name order, then takes
// the change log's advisory lock in its triggers (lockChangesStatement). Its primary query, which
// answers whether it found the run, reads the locked run, and Postgres runs it before the writes
// of its WITH list. The insert reads the locked run too, so it cannot reach a job row first.
// Taking the run first keeps the order of the previous release and of the repository rename pass.
// Sorting by name also keeps this write from cycling with a transaction that locks job rows alone.
func UpsertRunJobs(ctx context.Context, pool *store.Pool, repo string, runID int64, jobs []DeliveryRunJob, complete bool) error {
	if complete {
		for _, job := range jobs {
			if jobUnfinished(job) {
				return fmt.Errorf("complete jobs write for run %d includes running job %q", runID, job.Name)
			}
		}
	}
	// One statement writes each name once, so a listing that repeats a name is folded here by the
	// statement's own rule (a finished job is never replaced by an unfinished one), leaving the
	// stored row as writing each job in turn would.
	type foldedJob struct {
		name                                       string
		startedAt, completedAt                     *time.Time
		conclusion, applyStep, applyStepConclusion *string
	}
	index := make(map[string]int, len(jobs))
	folded := make([]foldedJob, 0, len(jobs))
	for _, job := range jobs {
		row := foldedJob{name: job.Name, startedAt: job.StartedAt, completedAt: job.CompletedAt, applyStep: job.ApplyStep}
		if job.Conclusion != nil {
			c := string(*job.Conclusion)
			row.conclusion = &c
		}
		if job.ApplyStepConclusion != nil {
			c := string(*job.ApplyStepConclusion)
			row.applyStepConclusion = &c
		}
		i, seen := index[job.Name]
		if !seen {
			index[job.Name] = len(folded)
			folded = append(folded, row)
			continue
		}
		if folded[i].completedAt == nil || row.completedAt != nil {
			folded[i] = row
		}
	}
	slices.SortFunc(folded, func(a, b foldedJob) int { return strings.Compare(a.name, b.name) })
	names := make([]string, len(folded))
	started := make([]*time.Time, len(folded))
	completed := make([]*time.Time, len(folded))
	conclusions := make([]*string, len(folded))
	steps := make([]*string, len(folded))
	stepConclusions := make([]*string, len(folded))
	for i, row := range folded {
		names[i], started[i], completed[i], conclusions[i], steps[i], stepConclusions[i] =
			row.name, row.startedAt, row.completedAt, row.conclusion, row.applyStep, row.applyStepConclusion
	}
	// An empty listing (GitHub has not created a running run's jobs yet) writes the run row alone:
	// its arrays are empty, and the jobs' upsert inserts nothing.
	var found bool
	return appliedOnce(ctx, pool, effectRunJobs, func(q dbWriter) error {
		if err := q.QueryRow(ctx, `
		with locked as materialized (
			select repo, run_id from delivery_runs where repo = $1 and run_id = $2 for no key update
		), run as (
			update delivery_runs r
			set jobs_unfetchable_at = null, jobs_unfetchable_reason = null, jobs_complete = r.jobs_complete or $9
			from locked
			where r.repo = locked.repo and r.run_id = locked.run_id
		), job_rows as (
			insert into delivery_run_jobs (repo, run_id, name, started_at, completed_at, conclusion, apply_step, apply_step_conclusion)
			select locked.repo, locked.run_id, job.name, job.started_at, job.completed_at, job.conclusion, job.apply_step, job.apply_step_conclusion
			from locked cross join unnest($3::text[], $4::timestamptz[], $5::timestamptz[], $6::text[], $7::text[], $8::text[])
				as job (name, started_at, completed_at, conclusion, apply_step, apply_step_conclusion)
			order by job.name collate "C"
			on conflict (repo, run_id, name) do update set
				started_at = excluded.started_at,
				completed_at = excluded.completed_at,
				conclusion = excluded.conclusion,
				apply_step = excluded.apply_step,
				apply_step_conclusion = excluded.apply_step_conclusion
			where delivery_run_jobs.completed_at is null or excluded.completed_at is not null
		)
		select exists (select 1 from locked)
	`, repo, runID, names, started, completed, conclusions, steps, stepConclusions, complete).Scan(&found); err != nil {
			return fmt.Errorf("write the jobs of run %d: %w", runID, err)
		}
		if !found {
			return fmt.Errorf("write the jobs of run %d of %s: %w", runID, repo, ErrRunGone)
		}
		return nil
	})
}

// JobsComplete reports whether one GitHub jobs listing proves that every listed job has finished.
// An empty listing proves nothing: GitHub may not have created a running run's jobs yet.
func JobsComplete(jobs []DeliveryRunJob) bool {
	if len(jobs) == 0 {
		return false
	}
	for _, job := range jobs {
		if jobUnfinished(job) {
			return false
		}
	}
	return true
}

// jobUnfinished reports whether GitHub has given job neither a completion time nor a conclusion; a
// skipped job may have a conclusion and no completion time.
func jobUnfinished(job DeliveryRunJob) bool {
	return job.CompletedAt == nil && job.Conclusion == nil
}

// RunTracked reports whether repo's run runID is stored: the job consumer reads GitHub only for a
// run Dispatch already tracks, so a job event of any other run costs this one indexed read.
func RunTracked(ctx context.Context, q Querier, repo string, runID int64) (bool, error) {
	var tracked bool
	err := q.QueryRow(ctx, `select exists(select 1 from delivery_runs where repo = $1 and run_id = $2)`, repo, runID).Scan(&tracked)
	return tracked, err
}

// MarkRunJobsUnfetchable records that repo's run_id's job listing answered a permanent 404
// (github_runs.go's ErrRunNotFound) or a 404 resolving which installation covers the repository
// (githubapp.ErrNoInstallation): the run's repository no longer exists, or no longer reaches this
// token. reconcileRun skips re-listing this run's jobs on every further pass until a later
// successful UpsertRunJobs clears it. Conditioned on no job row already existing for this run: a
// concurrent write (a live webhook's own fetch finishing between this caller's own failed fetch
// and this UPDATE running) must not be overwritten back to unfetchable.
func MarkRunJobsUnfetchable(ctx context.Context, pool *store.Pool, repo string, runID int64, reason string) error {
	_, err := pool.Exec(ctx, `
		update delivery_runs
		set jobs_unfetchable_at = now(), jobs_unfetchable_reason = $3
		where repo = $1 and run_id = $2
			and not exists (select 1 from delivery_run_jobs where repo = $1 and run_id = $2)
	`, repo, runID, reason)
	return err
}

// RunJobsUnfetchable reports whether repo's run_id already carries a MarkRunJobsUnfetchable mark
// from an earlier pass, so reconcileRun can skip re-listing jobs GitHub has already told this
// installation are permanently gone, rather than repeating the same failing call on every further
// pass within the reconcile overlap window.
func RunJobsUnfetchable(ctx context.Context, pool *store.Pool, repo string, runID int64) (bool, error) {
	var unfetchableAt *time.Time
	err := pool.QueryRow(ctx, `
		select jobs_unfetchable_at from delivery_runs where repo = $1 and run_id = $2
	`, repo, runID).Scan(&unfetchableAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	return unfetchableAt != nil, nil
}

// ListUnfetchableRunIDs reads, among runIDs, which ones already carry a MarkRunJobsUnfetchable
// mark, in one query -- reconcileWorkflow calls this once per pass for every completed run its
// window found, instead of reconcileRun's own RunJobsUnfetchable point query running once per
// completed run on every pass: the overwhelming majority of runs are never marked unfetchable,
// the same bulk-then-loop shape ListPartialPullRequests already gives reconcilePartialPullRequests
// and ListRunJobsForRuns and listEveryRunJobForRuns give the delivery reads of a window's runs.
func ListUnfetchableRunIDs(ctx context.Context, pool *store.Pool, repo string, runIDs []int64) (map[int64]bool, error) {
	unfetchable := make(map[int64]bool, len(runIDs))
	if len(runIDs) == 0 {
		return unfetchable, nil
	}
	rows, err := pool.Query(ctx, `
		select run_id from delivery_runs
		where repo = $1 and run_id = any($2) and jobs_unfetchable_at is not null
	`, repo, runIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		unfetchable[id] = true
	}
	return unfetchable, rows.Err()
}

// ListRunIDsSkippingJobs reads, among runIDs, the runs whose jobs the backfill does not list, in
// one query: a run carrying a MarkRunJobsUnfetchable mark, or one that already has a stored job
// row read after it ended (jobs_complete). The regular step lists every concluded run's jobs; the
// backfill exists for the run's own head_branch and event, so it lists jobs only for a run whose
// stored jobs may still be missing some: none stored, or only those read while it ran.
func ListRunIDsSkippingJobs(ctx context.Context, pool *store.Pool, repo string, runIDs []int64) (map[int64]bool, error) {
	skip := make(map[int64]bool, len(runIDs))
	if len(runIDs) == 0 {
		return skip, nil
	}
	rows, err := pool.Query(ctx, `
		select r.run_id from delivery_runs r
		where r.repo = $1 and r.run_id = any($2)
			and (r.jobs_unfetchable_at is not null
				or (r.jobs_complete and exists (select 1 from delivery_run_jobs j where j.repo = r.repo and j.run_id = r.run_id)))
	`, repo, runIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		skip[id] = true
	}
	return skip, rows.Err()
}

// ListRunJobs lists every job of one run in compareRunJobs' order: by when each started, a job
// that never started last, then by name. Every reader of a run's jobs reads them in that one
// order, whatever order GitHub listed them in or the table's scan answers them in, so a run the
// live Delivery hub already sent is not sent again only because its jobs came back reordered.
func ListRunJobs(ctx context.Context, pool *store.Pool, repo string, runID int64) ([]DeliveryRunJob, error) {
	rows, err := pool.Query(ctx, `select `+JobColumns+` from delivery_run_jobs where repo = $1 and run_id = $2`, repo, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := []DeliveryRunJob{}
	for rows.Next() {
		job, err := ScanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(jobs, compareRunJobs)
	return jobs, nil
}

// runJobsNamedForRunsQuery is ListRunJobsForRuns' read: an Index Only Scan of
// delivery_run_jobs_named (repo, name, run_id; migration 20261117100023), whose index condition
// holds all three of its conditions and which includes every other column of JobColumns. The index
// holds a repository's jobs of one name together, so the read of a few names over many runs reads a
// few leaf pages for each name and never a run's other jobs, and it reads no heap page the
// visibility map marks all-visible. Through the primary key (repo, run_id, name) the read fetched
// each run's named jobs from a heap page of their own: on the farm at ten times the stated run
// rate, a cold settings change's 80 such reads read 54,677 blocks from disk in 1,123 ms
// (dispatch://INFRA-2916, R14).
const runJobsNamedForRunsQuery = `select ` + JobColumns + ` from delivery_run_jobs where repo = $1 and run_id = any($2) and name = any($3)`

// runJobsFailedForRunsQuery is listRunJobsFailedForRuns' read: each run's failed jobs not named
// $3, through delivery_run_jobs_failed (migration 20261126203311), the partial index of the failed
// jobs alone, keyed by the run. `name <> all($3)` leaves a named job that failed to the read by
// name (runJobsNamedForRunsQuery), so the two answer no job in common. The failure is written
// into the statement, not bound, so the planner proves the index's predicate from the statement
// under a generic plan too; and since the index's predicate states it, Postgres plans no condition
// for it either, so the plan's index condition is the repository and the run alone. It is a
// statement of its own rather than a `union all` with the read by name: Postgres planned that union
// as a Parallel Append under a Gather, whose worker read the named part in 12 ms where the read by
// name alone read the same rows in 3.3 ms, and the union cost 21 to 24 ms of the 84-day timeline's
// first paint at INFRA's size (dispatch://INFRA-2916, R8).
const runJobsFailedForRunsQuery = `select ` + JobColumns + ` from delivery_run_jobs where repo = $1 and run_id = any($2) and conclusion = 'failure' and name <> all($3)`

// everyRunJobForRunsQuery is listEveryRunJobForRuns' read: every job of each run.
const everyRunJobForRunsQuery = `select ` + JobColumns + ` from delivery_run_jobs where repo = $1 and run_id = any($2)`

// ListRunJobsForRuns lists the jobs named names of every run in runIDs on repo in one query (not
// one query per run): a window's apply runs can number hundreds, and this package's other many-id
// reads pass their whole list as one array parameter for the same reason, as IssueAncestors
// (below) seeds its walk with `key = any($1)`. A caller that judges a
// run by some of its jobs reads those alone: the production jobs containment and the measures
// judge a deploy by (Production.JudgedJobNames) and the Pipeline's deploy cards' jobs. A run of
// the deploy workflow holds a handful of jobs and a pull-request run dozens, and the read with no
// name in it cost 660 ms a call at ten times the stated run rate (dispatch://INFRA-2916, R13),
// where `name = any($3)` keys each run's read to the jobs asked for (runJobsNamedForRunsQuery).
// No name is no read. listRunJobsFailedForRuns is the read for a caller that needs a run's failed
// jobs beside the named ones (namedAndFailedJobs), and listEveryRunJobForRuns for one that needs
// every job a run ran.
//
// Returns a map keyed by run id for a caller to index directly, each run's jobs in ListRunJobs'
// order; a run holding none of the names has no entry.
func ListRunJobsForRuns(ctx context.Context, q Querier, repo string, runIDs []int64, names []string) (map[int64][]DeliveryRunJob, error) {
	if len(names) == 0 {
		return make(map[int64][]DeliveryRunJob), nil
	}
	return runJobsByRun(ctx, q, runIDs, runJobsNamedForRunsQuery, repo, runIDs, names)
}

// listRunJobsFailedForRuns lists, of every run in runIDs on repo, every job that failed and is not
// named names, in one query (runJobsFailedForRunsQuery), each run's in ListRunJobs' order: with
// the jobs ListRunJobsForRuns reads by names (namedAndFailedJobs), the timeline's read of the
// deploy runs it lists. It judges each run by its production jobs (Production.JudgedJobNames), as
// every other reader does, and lists each with its failed jobs and the job that failed first
// (FailedJobs, RootFailingJob), which keep the jobs whose conclusion is failure alone and so
// answer from these jobs what they answer from every job. It reads each run's failed jobs through
// an index that holds no other, so it reads in proportion to the runs' failures, where a read of
// every job read all of a run's jobs to judge its one production job. names empty reads every
// failed job.
func listRunJobsFailedForRuns(ctx context.Context, pool *store.Pool, repo string, runIDs []int64, names []string) (map[int64][]DeliveryRunJob, error) {
	// A nil list binds as NULL, under which `name <> all($3)` holds for no job; an empty one holds
	// for every job.
	return runJobsByRun(ctx, pool, runIDs, runJobsFailedForRunsQuery, repo, runIDs, nonNil(names))
}

// namedAndFailedJobs is, of each of runs, its jobs named holds (ListRunJobsForRuns) and those
// failed holds (listRunJobsFailedForRuns, nil for none), in ListRunJobs' order, with no entry for a
// run neither holds a job of: what one read of both answers. The two reads answer no job in
// common. A run with no failed job keeps named's own list.
func namedAndFailedJobs(runs []DeliveryRun, named, failed map[int64][]DeliveryRunJob) map[int64][]DeliveryRunJob {
	jobs := make(map[int64][]DeliveryRunJob, len(runs))
	for _, run := range runs {
		id := run.RunID
		own, failedOwn := named[id], failed[id]
		switch {
		case len(failedOwn) == 0 && len(own) == 0:
			continue
		case len(failedOwn) == 0:
			jobs[id] = own
		case len(own) == 0:
			jobs[id] = failedOwn
		default:
			both := slices.Concat(own, failedOwn)
			slices.SortFunc(both, compareRunJobs)
			jobs[id] = both
		}
	}
	return jobs
}

// listEveryRunJobForRuns lists every job of every run in runIDs on repo, as ListRunJobsForRuns
// lists the named ones, for the callers that read every job a run ran: the Pipeline's PR checks
// time every job of every run and tally every job that failed (measures.PRChecks), and the jobs
// they report are whichever the runs hold, so no list of names can stand in for them.
func listEveryRunJobForRuns(ctx context.Context, q Querier, repo string, runIDs []int64) (map[int64][]DeliveryRunJob, error) {
	return runJobsByRun(ctx, q, runIDs, everyRunJobForRunsQuery, repo, runIDs)
}

// runJobsByRun runs query, a read of delivery_run_jobs over the runs runIDs, and answers its jobs
// keyed by run id, each run's in ListRunJobs' order (collectJobsByRun); no run is no read. Each
// run's jobs are sorted in Go rather than by an order by: Postgres cannot read delivery_run_jobs'
// primary key in (run_id, ...) order for `run_id = any($2)`, so an order by sorts the whole 28-day
// read (about 50,000 rows), on disk past work_mem, where sorting each run's few jobs costs a few
// milliseconds.
func runJobsByRun(ctx context.Context, q Querier, runIDs []int64, query string, arguments ...any) (map[int64][]DeliveryRunJob, error) {
	if len(runIDs) == 0 {
		return make(map[int64][]DeliveryRunJob), nil
	}
	return collectJobsByRun(ctx, q, len(runIDs), query, arguments...)
}

func collectJobsByRun(ctx context.Context, q Querier, runs int, query string, arguments ...any) (map[int64][]DeliveryRunJob, error) {
	byRun := make(map[int64][]DeliveryRunJob, runs)
	rows, err := q.Query(ctx, query, arguments...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		job, err := ScanJob(rows)
		if err != nil {
			return nil, err
		}
		byRun[job.RunID] = append(byRun[job.RunID], job)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, jobs := range byRun {
		slices.SortFunc(jobs, compareRunJobs)
	}
	return byRun, nil
}

// maxRunsPerWindow bounds listRuns' read for the same reason ListPullRequestsInWindow is bounded:
// an unbounded caller should fail loudly rather than exhaust memory.
const maxRunsPerWindow = 50_000

// listRuns lists every run of kind on repo that GitHub created at since or later (runCreatedAt),
// oldest creation first, narrowed to one head branch when branch is non-empty (a null head_branch
// never matches it): the production applies' input (ProductionApplies), which ReadApplyRows reads
// with "main", since the delivery timeline records a deploy of a production job on main alone.
// It reads by creation rather than by head commit time because creation bounds which merges a
// run's commit can hold: a run whose commit holds a merge made in the window was created after
// that merge's commit reached main, while its head commit, which a merge queue writes before the
// merge is recorded, can be timed before the window's start. delivery_runs_kind_created indexes
// (repo, kind, runCreatedAt) to match this exact filter/order.
func listRuns(ctx context.Context, q Querier, repo string, kind DeliveryRunKind, branch string, since time.Time) ([]DeliveryRun, error) {
	rows, err := q.Query(ctx, `
		select `+RunColumns+`
		from delivery_runs r
		where r.repo = $1 and r.kind = $2 and `+runCreatedAt+` >= $3 and ($4 = '' or r.head_branch = $4)
		order by `+runCreatedAt+`, r.run_id
		limit $5
	`, repo, string(kind), since, branch, maxRunsPerWindow)
	if err != nil {
		return nil, err
	}
	return collectRuns(rows)
}

// windowApplyRunsCreated is the creation of a window's apply runs (listWindowRuns) over the alias
// r: at $2, the window's start, or later, and no later than firstShipCompletion's bound of the
// deploy runs created at or after $3, the window's end. The timeline lists the runs started in the
// window, and a run created after the window's end started after it too, so a run past the bound
// shows on no route; and the measures of a window in the past read every run from its start to the
// present without it, twice the window's own for the 84-day compare range, which cost 37 to 49 ms
// of its first paint at INFRA's size (dispatch://INFRA-2916, R8). A window ending at the present
// holds no run created after it, so nothing bounds it. $4 and $5 are Production.JobNames and
// Production.ApplyStep.
var windowApplyRunsCreated = applyRunsCreated("$2", "$3")

// applyRunsCreated is windowApplyRunsCreated of the window from start to end, two SQL expressions:
// the window's own placeholders, or the columns of a list of windows the statement reads each of
// (daysRunsQuery). $1, $4 and $5 are windowApplyRunsCreated's.
func applyRunsCreated(start, end string) string {
	return runCreatedAt + ` >= ` + start + ` and ` + runCreatedAt + ` <= coalesce((
			` + firstShipCompletion("$1", "$4", "$5", ">= "+end) + `
		), 'infinity')`
}

var windowApplyRunsWhere = `r.repo = $1 and r.kind = 'deploy' and r.head_branch = 'main' and ` + windowApplyRunsCreated

var windowApplyRunsQuery = `
		select ` + RunColumns + `, true, false
		from delivery_runs r
		where ` + windowApplyRunsWhere + `
		order by ` + runCreatedAt + `, r.run_id
		limit $6`

// windowRunsQuery is listWindowRuns' read of a window's apply runs and of its deploys, the deploy
// runs on main started in [$2, $3), as one list oldest creation first, each run flagged by which of
// the two it is: the apply runs, then each run started in the window that is not one of them.
// Nearly every deploy of a window is one of its apply runs, so the second part reads the window's
// runs through delivery_runs_kind_started_at and answers the few GitHub created before its start.
var windowRunsQuery = `
		select ` + RunColumns + `, applies, started from (
			select ` + RunColumns + `, true as applies, r.started_at >= $2 and r.started_at < $3 as started
			from delivery_runs r
			where ` + windowApplyRunsWhere + `
			union all
			select ` + RunColumns + `, ` + runCreatedAt + ` >= $2, true
			from delivery_runs r
			where r.repo = $1 and r.kind = 'deploy' and r.head_branch = 'main' and r.started_at >= $2 and r.started_at < $3
				and not (` + windowApplyRunsCreated + `)
		) r
		order by ` + runCreatedAt + `, r.run_id
		limit $6`

// listWindowRuns lists the apply runs of [from, to) of the deploy repository repo, oldest creation
// first (windowApplyRunsCreated): the runs listRuns lists from from, but for those created after
// the bound. With started it lists the window's deploys too, the runs listRunsStartedIn lists of
// it on main, oldest start first and those started in one instant by run id: one read of both,
// whose runs are nearly all one list's and the other's, rather than two. production is the rule
// the bound judges a deploy by. Bounded by maxRunsPerWindow, as listRuns is.
func listWindowRuns(ctx context.Context, pool *store.Pool, repo string, production Production, from, to time.Time, started bool) (windowRuns, error) {
	query := windowApplyRunsQuery
	if started {
		query = windowRunsQuery
	}
	rows, err := pool.Query(ctx, query, repo, from, to, production.JobNames, production.ApplyStep, maxRunsPerWindow)
	if err != nil {
		return windowRuns{}, err
	}
	defer rows.Close()
	listed := windowRuns{apply: []DeliveryRun{}, started: []DeliveryRun{}}
	for rows.Next() {
		var applies, inWindow bool
		run, err := scanRun(rows, &applies, &inWindow)
		if err != nil {
			return windowRuns{}, err
		}
		listed.ids = append(listed.ids, run.RunID)
		if applies {
			listed.apply = append(listed.apply, run)
		}
		if inWindow {
			listed.started = append(listed.started, run)
		}
	}
	if err := rows.Err(); err != nil {
		return windowRuns{}, err
	}
	slices.SortFunc(listed.started, func(a, b DeliveryRun) int {
		return cmp.Or(a.StartedAt.Compare(b.StartedAt), cmp.Compare(a.RunID, b.RunID))
	})
	return listed, nil
}

type windowRuns struct {
	apply, started []DeliveryRun
	ids            []int64
}

// listRunsStartedIn lists every run of kind on repo with started_at in [from, to), oldest start
// first and runs started in one instant by run id, narrowed to one head branch when branch is
// non-empty and to one GitHub event when event is non-empty (a null head_branch or event never
// matches a non-empty filter: it is a row the backfill has not rewritten yet). The measures'
// deploy population is ("main", ""), the Pipeline's deploy cards ("main", "push"), PR checks ("",
// "pull_request"): the prototype's `withinWindow(run.started_at)`, `branch=main` and
// `event=pull_request` listings. Bounded by maxRunsPerWindow, as listRuns is;
// delivery_runs_kind_started_at serves the filter and order.
func listRunsStartedIn(ctx context.Context, q Querier, repo string, kind DeliveryRunKind, branch, event string, from, to time.Time) ([]DeliveryRun, error) {
	rows, err := q.Query(ctx, `
		select `+RunColumns+`
		from delivery_runs
		where repo = $1 and kind = $2 and started_at >= $3 and started_at < $4
			and ($5 = '' or head_branch = $5) and ($6 = '' or event = $6)
		order by started_at, run_id
		limit $7
	`, repo, string(kind), from, to, branch, event, maxRunsPerWindow)
	if err != nil {
		return nil, err
	}
	return collectRuns(rows)
}

// deployRunsOnMain is the deploy runs on main of a repository ($1), whatever their event: the
// measures' deploy population (listRunsStartedIn's ("main", "")) over the whole history, which
// HistoryRows reads.
const deployRunsOnMain = `from delivery_runs where repo = $1 and kind = 'deploy' and head_branch = 'main'`

// listDeployRunsOnMain lists every deploy run on main of repo, in listRunsStartedIn's order and
// with no limit: HistoryRows' runs.
func listDeployRunsOnMain(ctx context.Context, pool *store.Pool, repo string) ([]DeliveryRun, error) {
	rows, err := pool.Query(ctx, `select `+RunColumns+` `+deployRunsOnMain+` order by started_at, run_id`, repo)
	if err != nil {
		return nil, err
	}
	return collectRuns(rows)
}

// listDeployRunJobsOnMain lists the jobs named names of every deploy run on main of repo, keyed by
// run id, each run's in ListRunJobs' order: HistoryRows' jobs. It names the runs by the read that
// lists them rather than by their ids, so it waits on no read of them.
func listDeployRunJobsOnMain(ctx context.Context, pool *store.Pool, repo string, names []string) (map[int64][]DeliveryRunJob, error) {
	if len(names) == 0 {
		return make(map[int64][]DeliveryRunJob), nil
	}
	return collectJobsByRun(ctx, pool, 0, `select `+JobColumns+` from delivery_run_jobs
		where repo = $1 and name = any($2) and run_id in (select run_id `+deployRunsOnMain+`)`, repo, names)
}

// collectRuns reads rows of RunColumns, in their order, and closes them.
func collectRuns(rows pgx.Rows) ([]DeliveryRun, error) {
	defer rows.Close()
	runs := []DeliveryRun{}
	for rows.Next() {
		run, err := ScanRun(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	return runs, rows.Err()
}

func runIDsOf(runs []DeliveryRun) []int64 {
	ids := make([]int64, len(runs))
	for i, run := range runs {
		ids[i] = run.RunID
	}
	return ids
}

type RunsWithJobs struct {
	Runs []DeliveryRun
	Jobs map[int64][]DeliveryRunJob
}

// listRunsWithJobsStartedIn is listRunsStartedIn's runs with ListRunJobsForRuns' jobs named names
// of them: the Pipeline page's deploy runs of its shown days, read for the jobs its deploy cards
// follow (measures.DeployJobs reads no other), and the measures' deploys of a window, read for the
// jobs a deploy is judged by (ReadDeploys).
func listRunsWithJobsStartedIn(ctx context.Context, q Querier, repo string, kind DeliveryRunKind, branch, event string, from, to time.Time, names []string) (RunsWithJobs, error) {
	return runsWithJobsStartedIn(ctx, q, repo, kind, branch, event, from, to, func(runIDs []int64) (map[int64][]DeliveryRunJob, error) {
		return ListRunJobsForRuns(ctx, q, repo, runIDs, names)
	})
}

// listRunsWithEveryJobStartedIn is listRunsStartedIn's runs with listEveryRunJobForRuns' jobs of
// them: the Pipeline page's PR-checks runs of its shown days, whose job timings and failing jobs
// read every job a run ran.
func listRunsWithEveryJobStartedIn(ctx context.Context, q Querier, repo string, kind DeliveryRunKind, branch, event string, from, to time.Time) (RunsWithJobs, error) {
	return runsWithJobsStartedIn(ctx, q, repo, kind, branch, event, from, to, func(runIDs []int64) (map[int64][]DeliveryRunJob, error) {
		return listEveryRunJobForRuns(ctx, q, repo, runIDs)
	})
}

func runsWithJobsStartedIn(ctx context.Context, q Querier, repo string, kind DeliveryRunKind, branch, event string, from, to time.Time, jobs func(runIDs []int64) (map[int64][]DeliveryRunJob, error)) (RunsWithJobs, error) {
	runs, err := listRunsStartedIn(ctx, q, repo, kind, branch, event, from, to)
	if err != nil {
		return RunsWithJobs{}, err
	}
	byRun, err := jobs(runIDsOf(runs))
	if err != nil {
		return RunsWithJobs{}, err
	}
	return RunsWithJobs{Runs: runs, Jobs: byRun}, nil
}

// maxPullRequestsPerWindow bounds ListPullRequestsInWindow: a window a caller (the API, a future
// script) opens too wide should fail loudly against this limit rather than return an unbounded
// result set that could exhaust memory -- 28 days of this population is on the order of a few
// thousand rows (CONTRACT.md: "28 days is roughly 3,500 PRs"), so this is generous headroom, not
// a tight production ceiling.
const maxPullRequestsPerWindow = 50_000

// ListPullRequestsInWindow lists every population pull request merged in [from, to), oldest
// merge first and those merged in one instant by id ("owner/repo#N" in byte order, the order the
// page's live merge keeps: applyDelta.ts's ORDERS.prs), up to maxPullRequestsPerWindow: the API's
// timeline window and the facet computations that run over it, each with the deploy that shipped
// it (DeliveryPullRequest.Deploy). A partial row (merged_at still null) is never in range and so
// never appears here — exactly right, since its lead time and shipped status are not yet knowable.
func ListPullRequestsInWindow(ctx context.Context, q Querier, from, to time.Time) ([]DeliveryPullRequest, error) {
	rows, err := q.Query(ctx, `
		select `+PullRequestColumns+`, `+pullRequestShipColumns+`
		from delivery_pull_requests `+pullRequestShipJoin("delivery_pull_requests")+`
		where merged_at >= $1 and merged_at < $2
		order by merged_at, (repo || '#' || number) collate "C"
		limit $3
	`, from, to, maxPullRequestsPerWindow)
	return scanPullRequests(rows, err)
}

func scanPullRequests(rows pgx.Rows, err error) ([]DeliveryPullRequest, error) {
	if err != nil {
		return nil, err
	}
	return collectPullRequests(rows)
}

// listPullRequestsMergedBefore lists every population pull request merged before to, in
// ListPullRequestsInWindow's order, with its deploy and with no limit: HistoryRows' pull requests.
func listPullRequestsMergedBefore(ctx context.Context, pool *store.Pool, to time.Time) ([]DeliveryPullRequest, error) {
	rows, err := pool.Query(ctx, `
		select `+PullRequestColumns+`, `+pullRequestShipColumns+`
		from delivery_pull_requests `+pullRequestShipJoin("delivery_pull_requests")+`
		where merged_at < $1
		order by merged_at, (repo || '#' || number) collate "C"
	`, to)
	if err != nil {
		return nil, err
	}
	return collectPullRequests(rows)
}

func collectPullRequests(rows pgx.Rows) ([]DeliveryPullRequest, error) {
	defer rows.Close()
	prs := []DeliveryPullRequest{}
	for rows.Next() {
		pr, err := scanShippedPullRequest(rows)
		if err != nil {
			return nil, err
		}
		prs = append(prs, pr)
	}
	return prs, rows.Err()
}

// openP0KeysQuery is OpenP0Keys' read: the descent of every read of the open P0 issues
// (openP0Descent in unowned.go), which reads its seeds through issues_open_p0 and issues_done_p0
// and the issues under them through issues_parent_key, rather than scanning every issue of every
// project, and keeps what it reaches that is not done.
var openP0KeysQuery = openP0Descent + `select key from p0 where ` + openP0Rule

// OpenP0Keys is every open P0 issue's key, across every project: each issue not done whose
// resolved priority is 0, its own or the one it takes from the nearest issue above it that has
// one, claimed, routed or neither, the issues whose change can move the measures' unowned_p0
// list. The delivery live hub (api/delivery_live_hub.go) loads it as it takes its event feed, at
// start and after a feed closes, and in each recompute of a view that shows that list, and keeps
// it current from issue event payloads in between.
func OpenP0Keys(ctx context.Context, pool *store.Pool) (map[string]struct{}, error) {
	rows, err := pool.Query(ctx, openP0KeysQuery)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	keys := map[string]struct{}{}
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys[key] = struct{}{}
	}
	return keys, rows.Err()
}

// IssueAncestors is every ancestor of keys up their parent_key chains, at most maxDepth links up:
// the issues whose component choice a key can inherit. A key inherits only from ancestors of its
// own project, so each walk carries its key's project and climbs only to a parent of that
// project, ending at the first ancestor of another project as at a root. The walk is a `union`
// recursion bounded by maxDepth, so it terminates even if a raced reparent ever commits a cycle;
// the caller passes the cap the API's other parent walks use (api.parentDepthCap), since this
// package cannot import api.
func IssueAncestors(ctx context.Context, q Querier, keys []string, maxDepth int) (map[string]struct{}, error) {
	ancestors := map[string]struct{}{}
	if len(keys) == 0 {
		return ancestors, nil
	}
	rows, err := q.Query(ctx, `
		with recursive chain(key, parent_key, project_key, depth) as (
			select key, parent_key, project_key, 0 from issues where key = any($1)
			union
			select p.key, p.parent_key, c.project_key, c.depth + 1
			from chain c join issues p on p.key = c.parent_key and p.project_key = c.project_key
			where c.depth < $2
		)
		select distinct key from chain where depth > 0
	`, keys, maxDepth)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		ancestors[key] = struct{}{}
	}
	return ancestors, rows.Err()
}
