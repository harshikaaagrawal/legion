package delivery

import (
	"slices"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// DeliverySettings is LEGION-567's one configuration record: which repository deploys, its
// workflow paths, production job names and optional apply step, the population rule's authors and
// excluded repositories (LEGION-294), and the three optional job names the Pipeline page follows
// besides the production jobs (the deploy workflow's staging end-to-end gate and staging deploy,
// and the PR-checks workflow's roll-up job, which the failing-jobs table leaves out); each is nil
// when the pipeline has no such step. At most one row ever exists. LastEventAt and LastReconcileAt
// are the Delivery page's freshness: the last GitHub event the intake consumer processed, and the
// last time the five-minute reconcile *completed successfully*. LastError is the most recent
// reconcile pass's failure (a missing permission, a rate limit, any other GitHub or store error),
// cleared the next time a pass succeeds -- LastReconcileAt does not advance on a failed pass, so
// the two together answer both "when did this last actually work" and "what's wrong right now."
type DeliverySettings struct {
	DeployRepo              string      `json:"deploy_repo"`
	DeployWorkflowPath      string      `json:"deploy_workflow_path"`
	ProductionJobNames      []string    `json:"production_job_names"`
	ProductionApplyStepName *string     `json:"production_apply_step_name"`
	PRChecksWorkflowPath    string      `json:"pr_checks_workflow_path"`
	PopulationAuthors       []string    `json:"population_authors"`
	ExcludedRepos           []string    `json:"excluded_repos"`
	StagingE2EJobName       *string     `json:"staging_e2e_job_name"`
	StagingApplyJobName     *string     `json:"staging_apply_job_name"`
	PRChecksRollupJobName   *string     `json:"pr_checks_rollup_job_name"`
	LastEventAt             *time.Time  `json:"last_event_at"`
	LastReconcileAt         *time.Time  `json:"last_reconcile_at"`
	LastError               *string     `json:"last_error"`
	UpdatedBy               model.Actor `json:"updated_by"`
	UpdatedAt               time.Time   `json:"updated_at"`
}

// Production is the rule that names a run's production job and says whether it applied: the job
// names the settings list (a deploy repository that renamed its job lists both, so history and new
// runs count), and the step whose success means a successful job applied, nil when the settings name
// none. Every reader of a run's production job (ProductionApplies, RecordProductionDeploys, the
// production cell, the Pipeline card) goes through it.
type Production struct {
	JobNames  []string
	ApplyStep *string
}

// Production is the settings' production rule.
func (s DeliverySettings) Production() Production {
	return Production{JobNames: s.ProductionJobNames, ApplyStep: s.ProductionApplyStepName}
}

// Job is the run's production job: among listed jobs, the earliest-completing one whose conclusion
// as a production deploy is success, the first by name among those completing together. When no
// listed job qualifies, it falls back to the first listed job in compareRunJobs' order, so callers
// still read a failed, skipped, or incomplete production job. Neither depends on the order jobs
// holds them in.
func (p Production) Job(jobs []DeliveryRunJob) *DeliveryRunJob {
	var first, selected *DeliveryRunJob
	for i := range jobs {
		job := &jobs[i]
		if !slices.Contains(p.JobNames, job.Name) {
			continue
		}
		if first == nil || compareRunJobs(*job, *first) < 0 {
			first = job
		}
		conclusion := p.Conclusion(*job)
		if conclusion == nil || *conclusion != DeliveryJobConclusionSuccess || job.CompletedAt == nil {
			continue
		}
		if selected == nil || finishesBefore(*job, *selected) {
			selected = job
		}
	}
	if selected != nil {
		return selected
	}
	return first
}

// Conclusion is job's conclusion as a production deploy reads it: skipped for a job that succeeded
// having applied nothing (read for the rule's apply step, whose own conclusion is not success,
// absent included), and the job's own conclusion otherwise, which is every job when the rule names no
// step, and a job read for another step or stored before steps were (ApplyStep nil).
func (p Production) Conclusion(job DeliveryRunJob) *DeliveryJobConclusion {
	if p.ApplyStep == nil || job.Conclusion == nil || *job.Conclusion != DeliveryJobConclusionSuccess ||
		job.ApplyStep == nil || *job.ApplyStep != *p.ApplyStep {
		return job.Conclusion
	}
	if job.ApplyStepConclusion != nil && *job.ApplyStepConclusion == DeliveryJobConclusionSuccess {
		return job.Conclusion
	}
	skipped := DeliveryJobConclusionSkipped
	return &skipped
}

// DeliveryPullRequest is one population pull request (LEGION-294's rule): authored by one of
// DeliverySettings.PopulationAuthors, merged, not in an excluded repository, not a task PR.
// CreatedAt, MergedAt, Additions and Deletions are nil until the completing GitHub fetch (or a
// reconcile pass) fills them in — GitHub's webhook payload alone never carries them — and
// Partial is true for exactly as long as that is so. IssueKey is resolved from five sources
// (attribution.go), Attribution holding what GitHub said for them (nil until it has been read);
// Sessions are the raw `Omp-Session` commit trailer values.
// UnfetchableAt/UnfetchableReason are set when a completing fetch answers a permanent 404/410
// (the pull request or its repository no longer exists, or no longer reaches this token) rather
// than retrying forever; both nil for every normal row, and cleared by any later successful
// fetch of the same pull request.
type DeliveryPullRequest struct {
	Repo              string             `json:"repo"`
	Number            int                `json:"number"`
	Title             string             `json:"title"`
	URL               string             `json:"url"`
	Author            string             `json:"author"`
	CreatedAt         *time.Time         `json:"created_at"`
	MergedAt          *time.Time         `json:"merged_at"`
	FirstCommitAt     *time.Time         `json:"first_commit_at"`
	MergeCommitSHA    *string            `json:"merge_commit_sha"`
	Additions         *int               `json:"additions"`
	Deletions         *int               `json:"deletions"`
	Rework            bool               `json:"rework"`
	IssueKey          *string            `json:"issue"`
	Sessions          []string           `json:"sessions"`
	Partial           bool               `json:"partial"`
	UnfetchableAt     *time.Time         `json:"unfetchable_at"`
	UnfetchableReason *string            `json:"unfetchable_reason"`
	UpdatedAt         time.Time          `json:"updated_at"`
	Attribution       *AttributionInputs `json:"-"`
	// Deploy is the deploy that shipped it (pull_request_deploys), nil while none is attributed:
	// filled by the reads of pull requests a reader of a deploy reads (pullRequestShipJoin).
	Deploy *PullRequestDeploy `json:"-"`
}

// DeliveryRunKind distinguishes a deploy-workflow run (on pushes to the configured repository's
// main) from a PR-checks run (on a pull request); PRNumber is set only for the latter.
type DeliveryRunKind string

const (
	DeliveryRunKindDeploy   DeliveryRunKind = "deploy"
	DeliveryRunKindPRChecks DeliveryRunKind = "pr_checks"
)

// DeliveryRunConclusion is a concluded run's result as delivery_runs stores it: the column's check
// constraint accepts these three, and a run stores no other conclusion (mapRunConclusion). A job's
// result is the wider DeliveryJobConclusion, a type of its own so that the compiler, and not only
// the database, refuses a job-only value (e.g. "skipped") on a run field.
type DeliveryRunConclusion string

const (
	DeliveryRunConclusionSuccess   = DeliveryRunConclusion(githubapp.ConclusionSuccess)
	DeliveryRunConclusionFailure   = DeliveryRunConclusion(githubapp.ConclusionFailure)
	DeliveryRunConclusionCancelled = DeliveryRunConclusion(githubapp.ConclusionCancelled)
)

// DeliveryJobConclusion is a concluded job's result as delivery_run_jobs stores it: the column's
// check constraint accepts these five, and a job stores no other conclusion (mapJobConclusion).
type DeliveryJobConclusion string

const (
	DeliveryJobConclusionSuccess   = DeliveryJobConclusion(githubapp.ConclusionSuccess)
	DeliveryJobConclusionFailure   = DeliveryJobConclusion(githubapp.ConclusionFailure)
	DeliveryJobConclusionCancelled = DeliveryJobConclusion(githubapp.ConclusionCancelled)
	DeliveryJobConclusionSkipped   = DeliveryJobConclusion(githubapp.ConclusionSkipped)
	DeliveryJobConclusionTimedOut  = DeliveryJobConclusion(githubapp.ConclusionTimedOut)
)

// storedRunConclusions and storedJobConclusions are what the check constraints of delivery_runs and
// delivery_run_jobs accept.
var (
	storedRunConclusions = []DeliveryRunConclusion{DeliveryRunConclusionSuccess, DeliveryRunConclusionFailure, DeliveryRunConclusionCancelled}
	storedJobConclusions = []DeliveryJobConclusion{
		DeliveryJobConclusionSuccess, DeliveryJobConclusionFailure, DeliveryJobConclusionCancelled,
		DeliveryJobConclusionSkipped, DeliveryJobConclusionTimedOut,
	}
)

// CICaseNotCompleted is the case of a check whose CI run has not concluded (ProofOfCheckRun).
const CICaseNotCompleted = "not_completed"

// CheckRunProof is what the results read (api's ciAnswerOf) takes one check run's conclusion to
// prove of the check CI decides by it. A pass or a fail is a Verdict, model.CIStatePass or
// model.CIStateFail, with no Case. Every other class proves nothing, and Case names why: the
// conclusion itself for no result and cancelled, CICaseNotCompleted for a run not concluded.
type CheckRunProof struct {
	Verdict string
	Case    string
}

// ProofOfCheckRun is the CheckRunProof of a check run that concluded conclusion, by its class.
func ProofOfCheckRun(conclusion string) CheckRunProof {
	switch githubapp.Conclusion(conclusion).Class() {
	case githubapp.ClassPass:
		return CheckRunProof{Verdict: model.CIStatePass}
	case githubapp.ClassFail:
		return CheckRunProof{Verdict: model.CIStateFail}
	case githubapp.ClassNotCompleted:
		return CheckRunProof{Case: CICaseNotCompleted}
	default:
		return CheckRunProof{Case: conclusion}
	}
}

// DeliveryRun is one run of the deploy workflow or the PR-checks workflow on the configured
// deploy repository, identified by (Repo, RunID). CompletedAt and Conclusion are nil while the
// run is still in progress. HeadBranch and Event are GitHub's head_branch and event; both are nil
// on a row stored before they were (the reconcile's backfill step fills them), and a nil counts in
// no measure that filters on it. StartedAt is GitHub's run_started_at, which moves to a re-run's
// start; CreatedAt is GitHub's created_at, which a re-run keeps, nil on a row stored before it was
// (Created says what stands in for it).
type DeliveryRun struct {
	Repo  string `json:"repo"`
	RunID int64  `json:"run_id"`
	// RunAttempt is nil for an old row or a GitHub answer that supplies no attempt.
	RunAttempt   *int                   `json:"run_attempt"`
	Kind         DeliveryRunKind        `json:"kind"`
	PRNumber     *int                   `json:"pr_number"`
	HeadSHA      string                 `json:"head_sha"`
	HeadCommitAt time.Time              `json:"head_commit_at"`
	StartedAt    time.Time              `json:"started_at"`
	CreatedAt    *time.Time             `json:"created_at"`
	CompletedAt  *time.Time             `json:"completed_at"`
	Conclusion   *DeliveryRunConclusion `json:"conclusion"`
	URL          string                 `json:"url"`
	HeadBranch   *string                `json:"head_branch"`
	Event        *string                `json:"event"`
}

// Created is when GitHub created the run, which bounds the runs a window reads (windowApplyRunsCreated,
// firstShipCompletion). A row the reconcile's created_at backfill has not reached (CreatedAt nil:
// stored before the column, and older than the backfill's 28 days or not filled yet) reads
// StartedAt instead, which equals the creation time except on a re-run, whose start is the
// re-run's. runCreatedAt (store.go) is the same rule in SQL.
func (run DeliveryRun) Created() time.Time {
	if run.CreatedAt != nil {
		return *run.CreatedAt
	}
	return run.StartedAt
}

// DeliveryRunJob is one job of a DeliveryRun, identified within it by Name (GitHub does not
// number jobs, and a run never repeats a job name within the attempt intake and reconcile keep).
// RunJobs records ApplyStep and ApplyStepConclusion only when the job is listed in a production
// rule whose apply step is configured.
type DeliveryRunJob struct {
	Repo                string                 `json:"repo"`
	RunID               int64                  `json:"run_id"`
	Name                string                 `json:"name"`
	StartedAt           *time.Time             `json:"started_at"`
	CompletedAt         *time.Time             `json:"completed_at"`
	Conclusion          *DeliveryJobConclusion `json:"conclusion"`
	ApplyStep           *string                `json:"apply_step"`
	ApplyStepConclusion *DeliveryJobConclusion `json:"apply_step_conclusion"`
}

// DeployedStatus is a population pull request's deploy state (ComputeDeployedStatus):
// "not_tracked" for a PR of a repository that is neither the configured deploy repository nor one
// that has a deploy (nothing is watching it -- never "waiting", which would inflate a count that
// should only ever shrink to zero as deploys catch up); "deployed" for a PR with an attributed
// deploy (pull_request_deploys); "waiting" otherwise. A branded type (not a bare string), matching
// the contract's own closed union (`packages/contracts/src/dispatch-api.ts`'s `DeployedStatus`
// literal type).
type DeployedStatus string

const (
	DeployedStatusDeployed   DeployedStatus = "deployed"
	DeployedStatusWaiting    DeployedStatus = "waiting"
	DeployedStatusNotTracked DeployedStatus = "not_tracked"
)

// DeliveryRunJobView is one job of a DeliveryRunView, the shape `GET /api/v1/delivery/timeline`
// and `GET /api/v2/delivery/timeline`, one row in both versions, answer in a run's failed_jobs and
// root_failing_job -- mirrors packages/contracts/src/dispatch-api.ts's DeliveryRunJob exactly.
type DeliveryRunJobView struct {
	Name        string     `json:"name"`
	CompletedAt *time.Time `json:"completed_at"`
}

// DeliveryPRView is one population pull request on `GET /api/v1/delivery/timeline` and
// `GET /api/v2/delivery/timeline` -- LEGION-294's facts plus what the server derives at read time
// from the stored facts: DeployedStatus, the linked issue's title, the priority it resolves to and
// its effective components (the nearest ancestor's attachment in its own project), each as the
// issue read resolves it, and (on DeliveryRunView) RootFailingJob. Mirrors
// packages/contracts/src/dispatch-api.ts's DeliveryPR exactly. ParentAgent is the Parent agent of
// the first of Sessions: its session group's `group:<id>`, else that session's title or id
// (ParentAgents, parent_agent.go).
type DeliveryPRView struct {
	ID            string     `json:"id"`
	Repo          string     `json:"repo"`
	Number        int        `json:"number"`
	Title         string     `json:"title"`
	URL           string     `json:"url"`
	Author        string     `json:"author"`
	CreatedAt     *time.Time `json:"created_at"`
	MergedAt      *time.Time `json:"merged_at"`
	FirstCommitAt *time.Time `json:"first_commit_at"`
	Additions     *int       `json:"additions"`
	Deletions     *int       `json:"deletions"`
	Partial       bool       `json:"partial"`
	Rework        bool       `json:"rework"`
	Issue         *string    `json:"issue"`
	IssueTitle    *string    `json:"issue_title"`
	// Priority is the label ("P0" to "P3") of the priority the linked issue resolves to: its own,
	// else that of the nearest issue above it that has one (model.Issue's ResolvedPriority), which
	// is what the priority facet selects and counts by. PriorityFrom is the key of the issue it
	// comes from (model.Issue's PriorityFrom), null where it is the issue's own, or there is no
	// issue or no priority.
	Priority          *string        `json:"priority"`
	PriorityFrom      *string        `json:"priority_from"`
	Components        []string       `json:"components"`
	Sessions          []string       `json:"sessions"`
	ParentAgent       *string        `json:"parent_agent"`
	DeployRun         *int64         `json:"deploy_run"`
	DeployedAt        *time.Time     `json:"deployed_at"`
	DeployedStatus    DeployedStatus `json:"deployed_status"`
	UnfetchableReason *string        `json:"unfetchable_reason"`
	// LeadTimed is whether the measures count the pull request's lead times to production
	// (PullRequestDeploy.LeadTimed): false for one merged before its repository's first recorded
	// deploy, which reads deployed all the same, and for one with no deploy. The server always
	// sends it; the documents mark it optional (`,omitempty` on a pointer, so false is still
	// sent) because a Dispatch of the release before sends none, and a reader takes an absent
	// member as lead-timed.
	LeadTimed *bool `json:"lead_timed,omitempty"`
}

// DeliveryRunProductionView is a run's production job (DeliverySettings.Production().Job): its
// conclusion as Production.Conclusion reads it and when it finished, both null while it runs. A
// successful one is a production deploy, drawn at CompletedAt; a failed one is a pipeline failure
// even when no other job failed.
type DeliveryRunProductionView struct {
	Conclusion  *DeliveryJobConclusion `json:"conclusion"`
	CompletedAt *time.Time             `json:"completed_at"`
}

// DeliveryShippedPRView is one population pull request attributed to a deploy run's deploy.
type DeliveryShippedPRView struct {
	ID    string `json:"id"`
	Title string `json:"title"`
}

// DeliveryRunView is one deploy run on `GET /api/v1/delivery/timeline` and
// `GET /api/v2/delivery/timeline`: a production deploy (Production succeeded; sized by PRs) and/or
// a pipeline failure (FailedJobs, RootFailingJob, or a failed Production). Mirrors
// packages/contracts/src/dispatch-api.ts's DeliveryRun exactly.
// FailedJobs is in compareRunJobs' order (by start, a job that never started last, then by name in
// byte order), and RootFailingJob is the earliest-finishing failed job that isn't a summary/guard
// job, falling back to the earliest failed job overall, ties by name. PRs
// is every population pull request in the window attributed to the run's deploy, the first deploy
// whose commit holds its merge (pull_request_deploys), whatever facets the request names, by merge
// time then id in byte order, and is always a slice, never nil, so it serializes as `[]` for a run
// that shipped none.
type DeliveryRunView struct {
	ID             int64                      `json:"id"`
	URL            string                     `json:"url"`
	HeadSHA        string                     `json:"head_sha"`
	HeadAt         time.Time                  `json:"head_at"`
	StartedAt      time.Time                  `json:"started_at"`
	CompletedAt    *time.Time                 `json:"completed_at"`
	Conclusion     *DeliveryRunConclusion     `json:"conclusion"`
	Production     *DeliveryRunProductionView `json:"production"`
	FailedJobs     []DeliveryRunJobView       `json:"failed_jobs"`
	RootFailingJob *DeliveryRunJobView        `json:"root_failing_job"`
	PRs            []DeliveryShippedPRView    `json:"prs"`
}

// DeliveryFreshnessView is the freshness object of `GET /api/v1/delivery/timeline` and
// `GET /api/v2/delivery/timeline`: when intake last
// processed a GitHub event, when the five-minute reconcile last *completed successfully*, (when
// the most recent pass failed) why, and how many population pull requests can no longer be
// fetched from GitHub at all (a permanent 404/410 -- store.go's unfetchable_at/unfetchable_reason).
type DeliveryFreshnessView struct {
	LastEventAt      *time.Time `json:"last_event_at"`
	LastReconcileAt  *time.Time `json:"last_reconcile_at"`
	LastError        *string    `json:"last_error"`
	UnfetchableCount int        `json:"unfetchable_count"`
}

// DeliveryWindowView is the [from, to) window a DeliveryTimelineResponse answers for.
type DeliveryWindowView struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// DeliveryComponentView names one architecture component a pull request's issue can carry: the
// facet panel, the swimlanes and the drill-down show its title, and the component facet's
// selection of a parent includes its children through Parent.
type DeliveryComponentView struct {
	Title  string  `json:"title"`
	Parent *string `json:"parent"`
}

// DeliveryWaitingPRView is one pull request of the deploy repository that merged before the
// window and had not shipped by its start, matching the request's facets and search: the
// waiting-to-deploy line starts the window counting it, and stops when it ships.
type DeliveryWaitingPRView struct {
	MergedAt   time.Time  `json:"merged_at"`
	DeployedAt *time.Time `json:"deployed_at"`
}

// DeliveryTimelineResponse is `GET /api/v1/delivery/timeline?from&to&q&<facets>`, and
// `GET /api/v2/delivery/timeline`'s, one row in both versions: merges, deploys,
// pipeline failures and waiting-to-deploy PRs within [from, to) and the given facets. Runs holds
// deploy runs only. Waiting holds the pull requests that merged before the window and had not
// shipped by its start, under the same facets and search. FacetCounts counts, per facet, the
// window's pull requests by that facet's values with every other facet and the search applied and
// its own selection ignored, so picking a value never zeroes its own count. ColorCounts counts
// the window's pull requests by each colour-by facet's value with no facet applied, so a value
// keeps its colour while facets change. Components names every component of the projects the
// window's issues belong to, and IssueTitles every issue the window's pull requests name, so a
// facet value a selection filtered out of PRs still has its label. SessionGroups is every session
// group; SessionTitles and SessionPRCounts are, for each session first on a window pull request,
// its title (its id when it has none) and how many window pull requests it is first on, before
// the facets: what the page's session-groups editor lists.
type DeliveryTimelineResponse struct {
	Window          DeliveryWindowView               `json:"window"`
	PRs             []DeliveryPRView                 `json:"prs"`
	Waiting         []DeliveryWaitingPRView          `json:"waiting"`
	Runs            []DeliveryRunView                `json:"runs"`
	FacetCounts     map[string]map[string]int        `json:"facet_counts"`
	ColorCounts     map[string]map[string]int        `json:"color_counts"`
	Components      map[string]DeliveryComponentView `json:"components"`
	IssueTitles     map[string]string                `json:"issue_titles"`
	Freshness       DeliveryFreshnessView            `json:"freshness"`
	SessionGroups   []SessionGroup                   `json:"session_groups"`
	SessionTitles   map[string]string                `json:"session_titles"`
	SessionPRCounts map[string]int                   `json:"session_pr_counts"`
}

// DeliveryRunJobDetailView is one job of `GET /api/v1/delivery/runs/{id}` and
// `GET /api/v2/deploy-runs/{id}`: the drill-down's job list, with each job's result and timings.
type DeliveryRunJobDetailView struct {
	Name        string                 `json:"name"`
	StartedAt   *time.Time             `json:"started_at"`
	CompletedAt *time.Time             `json:"completed_at"`
	Conclusion  *DeliveryJobConclusion `json:"conclusion"`
}

// DeliveryRunDetailView is `GET /api/v1/delivery/runs/{id}` and `GET /api/v2/deploy-runs/{id}`:
// one run of the deploy repository with every job it ran, ordered by when each started (a job that
// never started last, then by name).
type DeliveryRunDetailView struct {
	ID   int64                      `json:"id"`
	URL  string                     `json:"url"`
	Jobs []DeliveryRunJobDetailView `json:"jobs"`
}
