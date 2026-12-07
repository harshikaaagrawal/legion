package delivery

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"

	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// The rows the delivery and CI measures count, read by one function for every reader that counts
// them: the delivery routes (api's readDeliveryRows and readPipelinePopulation) read their
// window's rows (ReadWindowRows). A caller that reads several UTC days at once uses
// ListPullRequestsOnDays, and ReadDaysDeploys and ReadCIDays for each deploy repository.
// An answered day matches its own ListPullRequestsInWindow, ReadDeploys or ReadCIRows read.
// Each day has its own pull request and run bounds; a day past a bound is refused alone and by
// name. Both callers count a deploy's shipped pull requests by the same rule (Deploys.ShippedBy),
// which reads each pull request's stored deploy (pull_request_deploys), and the pull requests merged
// before a window that its deploys shipped are read from those deploys (Deploys.Earlier), so no
// read decides by time which pull requests a deploy shipped.
//
// Reads that take q can use either the pool or a read-only transaction with a fixed snapshot.
// readAll runs statements side by side on the pool and sequentially in a transaction.

// readAll runs reads, the reads of one answer in q: on the pool side by side, each on a connection
// of its own (store.ReadSideBySide), and in a transaction one after the other, since its one
// connection runs one statement at a time and every read then reads its one snapshot.
func readAll(ctx context.Context, q Querier, reads ...func(ctx context.Context) error) error {
	if _, pooled := q.(*store.Pool); pooled {
		return store.ReadSideBySide(ctx, reads...)
	}
	for _, read := range reads {
		if err := read(ctx); err != nil {
			return err
		}
	}
	return nil
}

type MergedRows struct {
	// PullRequests is every population pull request merged in [from, to), as
	// ListPullRequestsInWindow lists them, each with the deploy attributed to it
	// (DeliveryPullRequest.Deploy).
	PullRequests []DeliveryPullRequest
	// ApplyRuns is the deploy runs on main of the deploy repository that GitHub created at or
	// after from, oldest creation first, not cut at to. ReadMergedRows reads every such run
	// (listRuns); ReadWindowRows every one created up to the first completion of a successful
	// production job among the runs created at or after to, with no bound for a window ending at
	// the present (windowApplyRunsCreated). ApplyJobs is their jobs: the jobs a deploy is judged by
	// (Production.JudgedJobNames), which judge each run as its every job would, and with them,
	// for the timeline, each of the run's jobs that failed. No pull request's deploy is read from
	// them: it is the stored attribution.
	ApplyRuns []DeliveryRun
	ApplyJobs map[int64][]DeliveryRunJob
}

// ReadMergedRows reads MergedRows for [from, to) in q: the pull requests, and every apply run
// followed by their production jobs, side by side on the pool (readAll).
func ReadMergedRows(ctx context.Context, q Querier, settings DeliverySettings, from, to time.Time) (MergedRows, error) {
	var rows MergedRows
	err := readAll(ctx, q,
		func(ctx context.Context) (err error) {
			rows.PullRequests, err = ListPullRequestsInWindow(ctx, q, from, to)
			return err
		},
		func(ctx context.Context) error {
			applies, err := ReadApplyRows(ctx, q, settings, from)
			rows.ApplyRuns, rows.ApplyJobs = applies.Runs, applies.Jobs
			return err
		})
	if err != nil {
		return MergedRows{}, err
	}
	return rows, nil
}

// ApplyRows is MergedRows' apply runs and their jobs read once from a moment on (ReadApplyRows),
// for a reader of many windows that start at or after it, each of which takes its own part
// (Since). This avoids rereading the deploy runs from each day onward. ReadDaysDeploys instead
// uses the same upper bound for each day that the routes use for a window (windowApplyRunsCreated).
// It reads the apply runs in one statement. Only answered days can take their part (windows).
type ApplyRows struct {
	from time.Time
	// windows is each answered day of a read of several days (DaysDeploys.Applies), whose part
	// Since answers, by its Unix time; nil for rows that hold every run created from from on.
	windows map[int64]bool
	Runs    []DeliveryRun
	Jobs    map[int64][]DeliveryRunJob
}

// ReachedBound is whether the read of r's runs stopped at listRuns' bound (maxRunsPerWindow), so
// runs created after its last one may be missing: a reader that must see every run refuses such
// rows rather than answer for part of them.
func (r ApplyRows) ReachedBound() bool { return len(r.Runs) >= maxRunsPerWindow }

// ReadApplyRows reads the apply runs and their production jobs (the jobs a deploy is judged by)
// of every window starting at or after from: MergedRows.ApplyRuns and ApplyJobs as ReadMergedRows
// reads them for a window from from.
func ReadApplyRows(ctx context.Context, q Querier, settings DeliverySettings, from time.Time) (ApplyRows, error) {
	runs, err := listRuns(ctx, q, settings.DeployRepo, DeliveryRunKindDeploy, "main", from)
	if err != nil {
		return ApplyRows{}, err
	}
	runIDs := make([]int64, len(runs))
	for i, run := range runs {
		runIDs[i] = run.RunID
	}
	jobs, err := ListRunJobsForRuns(ctx, q, settings.DeployRepo, runIDs, settings.Production().JudgedJobNames())
	if err != nil {
		return ApplyRows{}, err
	}
	return ApplyRows{from: from, Runs: runs, Jobs: jobs}, nil
}

// ReadWindowRows is a delivery route's read of [from, to): MergedRows, with failedJobs each apply
// run's failed jobs beside its production jobs, which the timeline lists each deploy run with (its
// failed jobs and the job that failed first, FailedJobs and RootFailingJob, can be any job, and
// keep the failed ones alone), and with deploys the window's Deploys, as ReadDeploys reads them.
// The two lists of runs are nearly one, the runs of the window, so they are read in one statement
// (listWindowRuns) and the production jobs of both in one more, where reading each list and its
// jobs apart read the window's production jobs twice, three times the window's for the measures
// of a compare range, whose apply runs reached to the present (dispatch://INFRA-2916, R8). The apply
// runs stop at windowApplyRunsCreated's bound, and no pull request's deploy is read from them
// (DeliveryPullRequest.Deploy is the stored attribution). The pull requests are read side by side
// with the runs and their jobs.
func ReadWindowRows(ctx context.Context, pool *store.Pool, settings DeliverySettings, from, to time.Time, failedJobs, deploys bool) (MergedRows, Deploys, error) {
	var rows MergedRows
	var window Deploys
	err := store.ReadSideBySide(ctx,
		func(ctx context.Context) (err error) {
			rows.PullRequests, err = ListPullRequestsInWindow(ctx, pool, from, to)
			return err
		},
		func(ctx context.Context) error {
			applies, started, err := readWindowRuns(ctx, pool, settings, from, to, failedJobs, deploys)
			rows.ApplyRuns, rows.ApplyJobs = applies.Runs, applies.Jobs
			if err != nil || !deploys {
				return err
			}
			window, err = deploysOf(ctx, pool, settings, from, started)
			return err
		})
	if err != nil {
		return MergedRows{}, Deploys{}, err
	}
	return rows, window, nil
}

// readWindowRuns reads ReadWindowRows' runs with their jobs: the apply runs, and with deploys the
// deploys of the window, each with its production jobs, read for both lists in one statement, and
// with failedJobs the apply runs' failed jobs too, in another beside it.
func readWindowRuns(ctx context.Context, pool *store.Pool, settings DeliverySettings, from, to time.Time, failedJobs, deploys bool) (applies, started RunsWithJobs, err error) {
	production := settings.Production()
	listed, err := listWindowRuns(ctx, pool, settings.DeployRepo, production, from, to, deploys)
	if err != nil {
		return RunsWithJobs{}, RunsWithJobs{}, err
	}
	names := production.JudgedJobNames()
	var named, failed map[int64][]DeliveryRunJob
	reads := []func(ctx context.Context) error{func(ctx context.Context) (err error) {
		named, err = ListRunJobsForRuns(ctx, pool, settings.DeployRepo, listed.ids, names)
		return err
	}}
	if failedJobs {
		applyIDs := runIDsOf(listed.apply)
		reads = append(reads, func(ctx context.Context) (err error) {
			failed, err = listRunJobsFailedForRuns(ctx, pool, settings.DeployRepo, applyIDs, names)
			return err
		})
	}
	if err := store.ReadSideBySide(ctx, reads...); err != nil {
		return RunsWithJobs{}, RunsWithJobs{}, err
	}
	return RunsWithJobs{Runs: listed.apply, Jobs: namedAndFailedJobs(listed.apply, named, failed)},
		RunsWithJobs{Runs: listed.started, Jobs: namedAndFailedJobs(listed.started, named, nil)}, nil
}

// Since is the apply rows of a window from from, taken from a, read from from or earlier: the runs
// GitHub created at or after from, oldest creation first, and their jobs, the rows ReadApplyRows
// reads itself from from. Rows a read of several days holds (DaysDeploys.Applies) answer only a
// window from an answered day: the runs of that day's window, which are every run its rows'
// answers read, and those of the later answered days' windows created after it.
// The part keeps only the answered days at or after from, so a later Since still requires an
// answered day. A part of ReadApplyRows has nil windows and answers any window at or after from.
func (a ApplyRows) Since(from time.Time) (ApplyRows, error) {
	if from.Before(a.from) {
		return ApplyRows{}, fmt.Errorf("apply rows read from %s hold no run of a window from %s", a.from.Format(time.RFC3339), from.Format(time.RFC3339))
	}
	var windows map[int64]bool
	if a.windows != nil {
		fromUnix := from.Unix()
		if !a.windows[fromUnix] {
			return ApplyRows{}, fmt.Errorf("apply rows read of %d days' windows hold no window from %s", len(a.windows), from.Format(time.RFC3339))
		}
		windows = make(map[int64]bool)
		for day, answered := range a.windows {
			if day >= fromUnix {
				windows[day] = answered
			}
		}
	}
	rows := ApplyRows{from: from, windows: windows, Runs: []DeliveryRun{}, Jobs: map[int64][]DeliveryRunJob{}}
	for _, run := range a.Runs {
		if run.Created().Before(from) {
			continue
		}
		rows.Runs = append(rows.Runs, run)
		if jobs, held := a.Jobs[run.RunID]; held {
			rows.Jobs[run.RunID] = jobs
		}
	}
	return rows, nil
}

// HistoryRows holds every population pull request merged before a moment, in
// ListPullRequestsInWindow's order. For each requested deploy repository it holds every deploy
// run on main, regardless of event, oldest start first and ties by run ID (listRunsStartedIn).
// It includes each run's jobs of the requested names in ListRunJobs' order.
// A caller can take each day's deploys, apply runs and push runs from this one read, without
// rereading the deploy runs from each day onward. It does not include PR-checks runs.
// Unlike a window read (maxPullRequestsPerWindow, maxRunsPerWindow), this read has no limit:
// a limit would silently omit part of the history.
type HistoryRows struct {
	PullRequests []DeliveryPullRequest
	// Deploys is each repository's deploy runs and their jobs, by the repository.
	Deploys map[string]RunsWithJobs
}

func ReadHistoryRows(ctx context.Context, pool *store.Pool, deployRepos []string, names []string, to time.Time) (HistoryRows, error) {
	rows := HistoryRows{Deploys: make(map[string]RunsWithJobs, len(deployRepos))}
	deploys := make([]RunsWithJobs, len(deployRepos))
	reads := []func(context.Context) error{func(ctx context.Context) (err error) {
		rows.PullRequests, err = listPullRequestsMergedBefore(ctx, pool, to)
		return err
	}}
	for i, repo := range deployRepos {
		reads = append(reads,
			func(ctx context.Context) (err error) {
				deploys[i].Runs, err = listDeployRunsOnMain(ctx, pool, repo)
				return err
			},
			func(ctx context.Context) (err error) {
				deploys[i].Jobs, err = listDeployRunJobsOnMain(ctx, pool, repo, names)
				return err
			})
	}
	if err := store.ReadSideBySide(ctx, reads...); err != nil {
		return HistoryRows{}, err
	}
	for i, repo := range deployRepos {
		rows.Deploys[repo] = deploys[i]
	}
	return rows, nil
}

func ReadPullRequestsMergedBefore(ctx context.Context, pool *store.Pool, to time.Time) ([]DeliveryPullRequest, error) {
	return listPullRequestsMergedBefore(ctx, pool, to)
}

// ReadDeployHistory reads HistoryRows' Deploys alone, the same answer ReadHistoryRows gives of
// deployRepos and names (each repository's deploy runs on main, and the jobs named names of each
// run), read another way: each repository's runs listed on a connection of its own, and the jobs of
// those runs read by their ids (ListRunJobsForRuns), runsPerRead runs a statement, by readers
// readers side by side, each taking the next runsPerRead runs as the lists read them, so the jobs
// of a list's first runs are read while it reads on. A read of the jobs of every deploy run on main
// by a subselect (what ReadHistoryRows does) passed, through delivery_run_jobs' primary key (repo,
// run_id, name), over every run of the repository, PR-checks runs among them, whose 24,000 jobs a
// day at ten times the stated run rate it read for the few it kept: 190 to 500 ms of the 2.2 s of
// a settings rewrite there (dispatch://INFRA-2916). Read by the ids, the jobs are an index-only
// scan of delivery_run_jobs_named (runJobsNamedForRunsQuery), a few leaf pages for each name. It
// answers too how long the lists of the runs took, the jobs of their last runs being read after
// them.
func ReadDeployHistory(ctx context.Context, pool *store.Pool, deployRepos, names []string, readers, runsPerRead int) (map[string]RunsWithJobs, time.Duration, error) {
	began := time.Now()
	type read struct {
		repo int
		ids  []int64
		jobs map[int64][]DeliveryRunJob
	}
	deploys := make([]RunsWithJobs, len(deployRepos))
	listsTook := make([]time.Duration, len(deployRepos))
	// queue is the runs the lists have read whose jobs no reader has taken yet, runsPerRead runs a
	// read, and lists how many lists have not ended. A list hands its runs on and never waits for a
	// reader, so it holds its connection only while it reads, and a reader waits for a list holding
	// none: no read waits on a connection another read holds while it waits.
	var queued sync.Mutex
	ready := sync.NewCond(&queued)
	var queue []read
	lists := len(deployRepos)
	reads := make([]func(context.Context) error, 0, len(deployRepos)+max(readers, 1))
	for i, repo := range deployRepos {
		deploys[i] = RunsWithJobs{Runs: []DeliveryRun{}, Jobs: make(map[int64][]DeliveryRunJob)}
		reads = append(reads, func(ctx context.Context) error {
			defer func() {
				queued.Lock()
				lists--
				queued.Unlock()
				ready.Broadcast()
			}()
			var ids []int64
			hand := func() {
				queued.Lock()
				queue = append(queue, read{repo: i, ids: ids})
				queued.Unlock()
				ready.Signal()
				ids = nil
			}
			rows, err := pool.Query(ctx, `select `+RunColumns+` `+deployRunsOnMain+` order by started_at, run_id`, repo)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				run, err := ScanRun(rows)
				if err != nil {
					return err
				}
				deploys[i].Runs = append(deploys[i].Runs, run)
				if ids = append(ids, run.RunID); len(ids) == max(runsPerRead, 1) {
					hand()
				}
			}
			if err := rows.Err(); err != nil {
				return err
			}
			listsTook[i] = time.Since(began)
			if len(ids) > 0 {
				hand()
			}
			return nil
		})
	}
	done := make([][]read, max(readers, 1))
	for d := range done {
		reads = append(reads, func(ctx context.Context) error {
			for {
				queued.Lock()
				for len(queue) == 0 && lists > 0 {
					ready.Wait()
				}
				if len(queue) == 0 {
					queued.Unlock()
					return nil
				}
				one := queue[0]
				queue = queue[1:]
				queued.Unlock()
				jobs, err := ListRunJobsForRuns(ctx, pool, deployRepos[one.repo], one.ids, names)
				if err != nil {
					return err
				}
				one.jobs = jobs
				done[d] = append(done[d], one)
			}
		})
	}
	if err := store.ReadSideBySide(ctx, reads...); err != nil {
		return nil, 0, err
	}
	for _, reader := range done {
		for _, one := range reader {
			maps.Copy(deploys[one.repo].Jobs, one.jobs)
		}
	}
	byRepo := make(map[string]RunsWithJobs, len(deployRepos))
	for i, repo := range deployRepos {
		byRepo[repo] = deploys[i]
	}
	var runsRead time.Duration
	if len(listsTook) > 0 {
		runsRead = slices.Max(listsTook)
	}
	return byRepo, runsRead, nil
}

// Deploys is the measures' deploys of a window: every deploy run on main of the deploy repository
// started in it, whatever its event, with the jobs it is judged by (Production.JudgedJobNames), the
// deploys among them, and Earlier, the deploy repository's pull requests merged before the window
// whose stored deploy is the deploy of one of them, whenever they merged (ReadDeploys). Whether a
// run reached production is decided on these runs and their jobs, so every run a window counts is
// judged.
type Deploys struct {
	Started RunsWithJobs
	Applies []Apply
	Earlier []DeliveryPullRequest
}

// ReadDeploys reads Deploys for [from, to) in q. Earlier is every population pull request of the
// deploy repository merged before from whose stored deploy (pull_request_deploys) is the deploy the
// timeline recorded of one of Applies (deploys, source delivery_run, by run id), each with that
// deploy, in ListPullRequestsInWindow's order, up to maxPullRequestsPerWindow, the oldest first
// (earlierPullRequests). It is read from those deploys, so no time decides which pull requests it
// holds: a pull request merged long before the window, ahead of deploys that succeeded before every
// one of Applies and do not hold it, is among them when one of Applies is its deploy. Nothing
// earlier is read where the window holds no deploy.
func ReadDeploys(ctx context.Context, q Querier, settings DeliverySettings, from, to time.Time) (Deploys, error) {
	started, err := listRunsWithJobsStartedIn(ctx, q, settings.DeployRepo, DeliveryRunKindDeploy, "main", "", from, to, settings.Production().JudgedJobNames())
	if err != nil {
		return Deploys{}, err
	}
	return deploysOf(ctx, q, settings, from, started)
}

// deploysOf is the Deploys of a window from from whose deploy runs, with the jobs each is judged by,
// are started: the deploys among them, and the earlier pull requests ReadDeploys reads, in q, in
// one statement.
func deploysOf(ctx context.Context, q Querier, settings DeliverySettings, from time.Time, started RunsWithJobs) (Deploys, error) {
	deploys := Deploys{Started: started, Applies: ProductionApplies(started.Runs, started.Jobs, settings.Production()).Applies}
	if len(deploys.Applies) == 0 {
		return deploys, nil
	}
	runIDs := make([]int64, len(deploys.Applies))
	for i, apply := range deploys.Applies {
		runIDs[i] = apply.RunID
	}
	rows, err := q.Query(ctx, `
		select `+PullRequestColumns+`, `+pullRequestShipColumns+`
		`+earlierPullRequests("$1", "$2", "$3")+`
		order by merged_at, (repo || '#' || number) collate "C"
		limit $4
	`, settings.DeployRepo, runIDs, from, maxPullRequestsPerWindow)
	if deploys.Earlier, err = scanPullRequests(rows, err); err != nil {
		return Deploys{}, err
	}
	return deploys, nil
}

// earlierPullRequests is the from and where clauses of Deploys.Earlier: every population pull
// request of the deploy repository repo merged before before whose stored deploy
// (pull_request_deploys) is the deploy the timeline recorded of a run whose id runIDs holds
// (deploys, source delivery_run), each with that deploy as pullRequestShipColumns names it. runIDs
// is a bigint[] of run ids, which the fragment unnests itself. The read starts at the runs: each
// run's deploy through deploys_run, the pull requests that deploy shipped through
// pull_request_deploys_deploy (pull_request_deploys.repo is the repository in lower case), and each
// of them through delivery_pull_requests' primary key, so it reads no pull request another deploy
// shipped and no time bounds it. A pull request has one stored deploy, so its ship columns are
// those pullRequestShipJoin attaches to it. repo, runIDs and before are placeholders or
// expressions of the statement that embeds it.
func earlierPullRequests(repo, runIDs, before string) string {
	return `from (
			select a.number as shipped, deploy.id as ship_deploy, deploy.run_id as ship_run, deploy.deployed_at as ship_at
			from unnest(` + runIDs + `::bigint[]) as window_run(run_id)
			join deploys deploy on deploy.source = 'delivery_run' and deploy.run_id = window_run.run_id
			join pull_request_deploys a on a.deploy_id = deploy.id and a.repo = lower(` + repo + `)
		) ship
		join delivery_pull_requests on repo = ` + repo + ` and number = ship.shipped
		where merged_at < ` + before
}

// collectBoundedPullRequests reads rows of PullRequestColumns, pullRequestShipColumns and the
// ordinal, from 1, of the window of windows each row is of, ordered by window, into each window's
// list. A statement that embeds it reads at most maxPullRequestsPerWindow+1 rows of each window,
// so the row past the bound is its window's last: it refuses that window alone (refusal), whose
// list is then empty, and the second answer, aligned with the windows, holds its refusal and nil
// for every window answered.
func collectBoundedPullRequests(rows pgx.Rows, windows int, refusal func(window int) *RefusedWindow) ([][]DeliveryPullRequest, []*RefusedWindow, error) {
	defer rows.Close()
	listed, refused := make([][]DeliveryPullRequest, windows), make([]*RefusedWindow, windows)
	for i := range listed {
		listed[i] = []DeliveryPullRequest{}
	}
	for rows.Next() {
		var window int
		pr, err := scanShippedPullRequest(rows, &window)
		if err != nil {
			return nil, nil, err
		}
		if w := window - 1; len(listed[w]) == maxPullRequestsPerWindow {
			refused[w], listed[w] = refusal(w), []DeliveryPullRequest{}
		} else {
			listed[w] = append(listed[w], pr)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return listed, refused, nil
}

// ShippedBy is, for each of d.Applies that ships a pull request, the pull requests attributed to
// its deploy (DeliveryPullRequest.Deploy, the first deploy whose commit holds the merge), whenever
// they merged: those of window (the pull requests ReadWindowRows or ListPullRequestsInWindow reads
// of d's window) and those merged before it, of d.Earlier, each list in that order. A deploy is one
// with pull requests when it ships one, whenever the pull request merged: the deploy-frequency
// measure's with_prs (measures.Run.ShippedPRs) uses this rule on the delivery routes. The pointers
// are into window and d.Earlier.
func (d Deploys) ShippedBy(window []DeliveryPullRequest) map[int64][]*DeliveryPullRequest {
	deploys := make(map[int64]bool, len(d.Applies))
	for _, apply := range d.Applies {
		deploys[apply.RunID] = true
	}
	shipped := map[int64][]*DeliveryPullRequest{}
	for _, prs := range [][]DeliveryPullRequest{window, d.Earlier} {
		for i := range prs {
			if deploy := prs[i].Deploy; deploy != nil && deploy.RunID != nil && deploys[*deploy.RunID] {
				shipped[*deploy.RunID] = append(shipped[*deploy.RunID], &prs[i])
			}
		}
	}
	return shipped
}

// CIRows is the CI measures' runs of a window, each read by start over the window: the PR-checks
// workflow's pull_request runs with every job, which their job timings and failing jobs read
// whatever the names, and the deploy workflow's push runs on main with the jobs the deploy cards
// follow and no other.
type CIRows struct {
	Checks, Deploys RunsWithJobs
}

// ReadCIRows reads CIRows for [from, to) of the deploy repository in q, the two reads side by side
// on the pool (readAll); deployJobNames is every job name the deploy cards follow.
func ReadCIRows(ctx context.Context, q Querier, deployRepo string, from, to time.Time, deployJobNames []string) (CIRows, error) {
	var rows CIRows
	err := readAll(ctx, q,
		func(ctx context.Context) (err error) {
			rows.Checks, err = listRunsWithEveryJobStartedIn(ctx, q, deployRepo, DeliveryRunKindPRChecks, "", "pull_request", from, to)
			return err
		},
		func(ctx context.Context) (err error) {
			rows.Deploys, err = listRunsWithJobsStartedIn(ctx, q, deployRepo, DeliveryRunKindDeploy, "main", "push", from, to, deployJobNames)
			return err
		})
	if err != nil {
		return CIRows{}, err
	}
	return rows, nil
}

// These functions batch reads across UTC days. They run each batched statement once for the whole
// request instead of once per day. ReadCIDays reads PR-checks jobs separately for each day.
// ListPullRequestsOnDays answers what ListPullRequestsInWindow answers for each day.
// ReadDaysDeploys answers what ReadDeploys answers, with optional apply runs (DaysDeploys.Applies).
// ReadCIDays answers what ReadCIRows answers. Each day's window [day, day+1) must start at or
// after the end of the previous day's window. Each answer is index-aligned with the days.
// Each day is bounded on its own by maxPullRequestsPerWindow for merged pull requests and
// maxRunsPerWindow for each list of its own runs. A day past either bound is refused alone and
// by name (RefusedWindow), with none of the rows the refused window decides. Every other day is
// answered whole. A day whose deploys shipped more than maxPullRequestsPerWindow pull requests
// merged before it (Deploys.Earlier) is refused too (RefusedEarlierPullRequests).

// RefusedRows identifies the rows that exceeded a window's bound. Its zero value denotes pull
// requests merged in the window.
type RefusedRows string

const (
	RefusedPRChecksRuns RefusedRows = "PR-checks runs"
	RefusedDeployRuns   RefusedRows = "deploy runs on main"
	RefusedApplyRuns    RefusedRows = "apply runs"
	// RefusedEarlierPullRequests is a day's Deploys.Earlier: the pull requests merged in the
	// window, which runs from the zero time to the day's start, that the deploys started on the
	// day shipped.
	RefusedEarlierPullRequests RefusedRows = "pull requests the day's deploys shipped"
)

// RefusedWindow holds more than Bound rows of the kind named by Rows for [From, To).
// Repo is the deploy repository, or empty for pull requests across repositories
// (ListPullRequestsOnDays). The read answers no rows for the refused window.
type RefusedWindow struct {
	From, To time.Time
	Repo     string
	Bound    int
	Rows     RefusedRows
}

func (w RefusedWindow) Window() string {
	return fmt.Sprintf("[%s, %s)", w.From.Format(time.RFC3339Nano), w.To.Format(time.RFC3339Nano))
}

func (w RefusedWindow) String() string {
	what := "pull requests"
	when := "merged in " + w.Window()
	switch w.Rows {
	case RefusedPRChecksRuns, RefusedDeployRuns:
		what, when = string(w.Rows), "started in "+w.Window()
	case RefusedApplyRuns:
		what, when = string(w.Rows), "for "+w.Window()
	case RefusedEarlierPullRequests:
		when += " that the deploys started on the day from " + w.To.Format(time.RFC3339Nano) + " shipped"
	}
	if w.Repo != "" {
		what += " of " + w.Repo
	}
	return fmt.Sprintf("more than %d %s %s, the bound of a window's read", w.Bound, what, when)
}

// daysSideBySide is how many days' reads of their own the reads of several days run at once, each
// on a connection of its own: ReadCIDays' read of every job of each day's PR-checks runs, the one
// read that returns rows in proportion to the runs on each day (24,000 jobs a day at ten times
// the stated run rate). One statement for every day would read all those jobs on one connection.
const daysSideBySide = 4

// dayWindows returns the starts and ends a statement unnests for the windows [day, day+1).
// It refuses a day whose window starts before the end of the previous day's window.
func dayWindows(days []time.Time) (from, to []time.Time, err error) {
	from, to = make([]time.Time, len(days)), make([]time.Time, len(days))
	for i, day := range days {
		if i > 0 && day.Before(to[i-1]) {
			return nil, nil, fmt.Errorf("day %s follows day %s: each day's window [day, day+1) must start at or after the end of the previous day's window",
				day.Format(time.RFC3339), days[i-1].Format(time.RFC3339))
		}
		from[i], to[i] = day, day.AddDate(0, 0, 1)
	}
	return from, to, nil
}

func dayOf(from, to []time.Time, at time.Time) (int, bool) {
	i, _ := slices.BinarySearchFunc(from, at, func(start, at time.Time) int { return start.Compare(at) })
	if i < len(from) && from[i].Equal(at) {
		return i, true
	}
	if i > 0 && at.Before(to[i-1]) {
		return i - 1, true
	}
	return 0, false
}

func readEachDay(ctx context.Context, days int, read func(ctx context.Context, day int) error) error {
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(daysSideBySide)
	for day := range days {
		readCtx, err := store.ForConcurrentRead(groupCtx)
		if err != nil {
			_ = group.Wait()
			return err
		}
		group.Go(func() error { return read(readCtx, day) })
	}
	return group.Wait()
}

// ListPullRequestsOnDays lists, for each of days, what ListPullRequestsInWindow lists of its
// window, in one statement, and answers, index-aligned with days too, the refusal of each day whose
// window holds more than maxPullRequestsPerWindow pull requests, whose list is empty, and nil for
// every other day (listPullRequestsInWindows).
func ListPullRequestsOnDays(ctx context.Context, q Querier, days []time.Time) ([][]DeliveryPullRequest, []*RefusedWindow, error) {
	from, to, err := dayWindows(days)
	if err != nil {
		return nil, nil, err
	}
	return listPullRequestsInWindows(ctx, q, from, to)
}

// listPullRequestsInWindows lists, for each window [from[i], to[i]), what ListPullRequestsInWindow
// lists of it, in its order, in one statement, a pull request of two windows in each. Each window
// is bounded on its own: the statement reads at most maxPullRequestsPerWindow+1 pull requests of
// each window, whatever the others hold, and a window that holds more than maxPullRequestsPerWindow
// is refused alone, where ListPullRequestsInWindow answers the oldest maxPullRequestsPerWindow: its
// list is empty, and the second answer, aligned with the windows, holds its refusal, naming the
// window and the bound, and nil for every window answered. No window answers part of its rows, so
// which of a window's rows the statement takes does not matter: it answers them only where they
// are every one of the window's. A refusal affects only its window, so every other day is answered
// whatever one day holds; a refusal of the whole read would fail every day, those under the bound
// included, on every attempt. A limit the windows shared (maxPullRequestsPerWindow times their
// number) let a window take the share another left unused, and past it kept the oldest of every
// window's together without a word, leaving out a window's newest, which its deploys ship.
func listPullRequestsInWindows(ctx context.Context, q Querier, from, to []time.Time) ([][]DeliveryPullRequest, []*RefusedWindow, error) {
	if len(from) == 0 {
		return [][]DeliveryPullRequest{}, []*RefusedWindow{}, nil
	}
	rows, err := q.Query(ctx, `
		select p.*, d.i
		from unnest($1::timestamptz[], $2::timestamptz[]) with ordinality as d(from_at, to_at, i)
		cross join lateral (
			select `+PullRequestColumns+`, `+pullRequestShipColumns+`
			from delivery_pull_requests `+pullRequestShipJoin("delivery_pull_requests")+`
			where merged_at >= d.from_at and merged_at < d.to_at
			limit $3
		) p
		order by d.i, p.merged_at, (p.repo || '#' || p.number) collate "C"
	`, from, to, maxPullRequestsPerWindow+1)
	if err != nil {
		return nil, nil, err
	}
	return collectBoundedPullRequests(rows, len(from), func(w int) *RefusedWindow {
		return &RefusedWindow{From: from[w], To: to[w], Bound: maxPullRequestsPerWindow}
	})
}

// listRunsStartedOnDays lists what listRunsStartedIn lists for each day window, in its order,
// in one statement. Each window reads at most maxRunsPerWindow+1 runs on its own; a window past
// the bound has an empty list and an aligned refusal, and every other window is answered whole.
func listRunsStartedOnDays(ctx context.Context, q Querier, repo string, kind DeliveryRunKind, branch, event string, from, to []time.Time) ([][]DeliveryRun, []*RefusedWindow, error) {
	listed, refused := make([][]DeliveryRun, len(from)), make([]*RefusedWindow, len(from))
	for i := range listed {
		listed[i] = []DeliveryRun{}
	}
	if len(from) == 0 {
		return listed, refused, nil
	}
	rows, err := q.Query(ctx, `
		select `+RunColumns+`, d.i
		from unnest($3::timestamptz[], $4::timestamptz[]) with ordinality as d(from_at, to_at, i)
		cross join lateral (
			select `+RunColumns+`
			from delivery_runs
			where repo = $1 and kind = $2 and started_at >= d.from_at and started_at < d.to_at
				and ($5 = '' or head_branch = $5) and ($6 = '' or event = $6)
			limit $7
		) r
		order by d.i, r.started_at, r.run_id
	`, repo, string(kind), from, to, branch, event, maxRunsPerWindow+1)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	what := RefusedDeployRuns
	if kind == DeliveryRunKindPRChecks {
		what = RefusedPRChecksRuns
	}
	for rows.Next() {
		var window int
		run, err := scanRun(rows, &window)
		if err != nil {
			return nil, nil, err
		}
		// The statement reads at most one row past the bound of each window.
		if w := window - 1; len(listed[w]) == maxRunsPerWindow {
			listed[w] = []DeliveryRun{}
			refused[w] = &RefusedWindow{From: from[w], To: to[w], Repo: repo, Bound: maxRunsPerWindow, Rows: what}
		} else {
			listed[w] = append(listed[w], run)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return listed, refused, nil
}

// daysRunsQuery reads deploy runs on main of $1 that are apply runs of a day's window
// (applyRunsCreated) or started on a day. It answers each run once, oldest creation first,
// with the day ordinals that listed it in each part. $2 and $3 are the days' starts and ends,
// $4 and $5 are Production.JobNames and Production.ApplyStep, and $6 is maxRunsPerWindow+1
// for each part of each day. The parts use ranges of delivery_runs_kind_created and
// delivery_runs_kind_started_at. collectDaysRuns refuses days past either bound.
//
// The days' lists (daysRunsListed) are a materialized CTE, built once whatever join the planner
// takes for the runs they name. Inside the IN of the read of the runs, a planner that estimated one
// deploy run, as it does over a fresh database's tables no ANALYZE has read, took a nested loop
// semi join of each deploy run to the lists and built every day's lists, and each day's bound, again
// for each run. A bound that finds no production job succeeded after its day walks every later run
// and probes its jobs, so with the jobs not yet committed in the read's snapshot and their probe
// planned while delivery_run_jobs was nearly empty (the repository's jobs read for each probe) the
// read of 278 runs over 17 days probed the jobs 77,284 times and took 29 s
// (dispatch://INFRA-2916).
var daysRunsQuery = `
		with listed_runs as materialized (` + daysRunsListed + `
		)
		select ` + RunColumns + `, l.apply_days, l.started_days
		from delivery_runs r
		join (
			select run_id as listed_id,
				array_agg(day) filter (where applies) as apply_days,
				array_agg(day) filter (where not applies) as started_days
			from listed_runs
			group by run_id
		) l on l.listed_id = r.run_id
		where r.repo = $1 and r.kind = 'deploy' and r.head_branch = 'main'
		order by ` + runCreatedAt + `, r.run_id`

// daysRunsListed lists each day's run IDs and their part (apply or started) separately.
// Each part reads up to $6 rows on its own, in any order: a part past the bound is never returned
// as a partial list.
var daysRunsListed = `
			select listed.run_id, d.i::integer as day, listed.applies
			from unnest($2::timestamptz[], $3::timestamptz[]) with ordinality as d(from_at, to_at, i)
			cross join lateral (
				(select r.run_id, true as applies from delivery_runs r
				where r.repo = $1 and r.kind = 'deploy' and r.head_branch = 'main' and ` + applyRunsCreated("d.from_at", "d.to_at") + `
				limit $6)
				union all
				(select r.run_id, false as applies from delivery_runs r
				where r.repo = $1 and r.kind = 'deploy' and r.head_branch = 'main' and r.started_at >= d.from_at and r.started_at < d.to_at
				limit $6)
			) as listed`

func collectDaysRuns(rows pgx.Rows, repo string, from, to []time.Time) ([]DeliveryRun, []*RefusedWindow, error) {
	defer rows.Close()
	type membership struct{ apply, started []int32 }
	var listedOn []membership
	runs := []DeliveryRun{}
	applyCounts, startedCounts := make([]int, len(from)), make([]int, len(from))
	for rows.Next() {
		var days membership
		run, err := scanRun(rows, &days.apply, &days.started)
		if err != nil {
			return nil, nil, err
		}
		runs, listedOn = append(runs, run), append(listedOn, days)
		for _, day := range days.apply {
			applyCounts[day-1]++
		}
		for _, day := range days.started {
			startedCounts[day-1]++
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}

	refused := make([]*RefusedWindow, len(from))
	anyRefused := false
	for i := range from {
		var what RefusedRows
		switch {
		case startedCounts[i] > maxRunsPerWindow:
			what = RefusedDeployRuns
		case applyCounts[i] > maxRunsPerWindow:
			what = RefusedApplyRuns
		default:
			continue
		}
		refused[i] = &RefusedWindow{From: from[i], To: to[i], Repo: repo, Bound: maxRunsPerWindow, Rows: what}
		anyRefused = true
	}
	if !anyRefused {
		return runs, refused, nil
	}
	answered := func(day int32) bool { return refused[day-1] == nil }
	kept := runs[:0]
	for i, days := range listedOn {
		if slices.ContainsFunc(days.apply, answered) || slices.ContainsFunc(days.started, answered) {
			kept = append(kept, runs[i])
		}
	}
	clear(runs[len(kept):])
	return kept, refused, nil
}

type DaysDeploys struct {
	Deploys []Deploys
	Refused []*RefusedWindow
	// Applies holds the apply and started runs of days within their own run bounds, with their
	// production jobs (the jobs a deploy is judged by). Only an answered day can take its part
	// (ApplyRows.Since). Its part holds every run created in the day's window up to the day's
	// apply bound (applyRunsCreated). It may also hold runs created after that bound from other days.
	Applies ApplyRows
}

// ReadDaysDeploys reads what ReadDeploys reads for each day of settings.DeployRepo, and with
// applies also the answered days' apply runs (DaysDeploys.Applies). It bounds each day's own
// started and apply runs separately. If either exceeds maxRunsPerWindow, the day alone is refused
// by name, started runs taking precedence: it gets no Deploys, no earlier read for it, and no
// job read for runs listed only for refused days.
//
// For the days that hold a deploy it reads, in one statement, the pull requests merged before
// each day whose stored deploy is one of the day's (Deploys.Earlier, listEarlierPullRequests). A
// day whose deploys shipped more than maxPullRequestsPerWindow of them is refused as well, with no
// Deploys and a refusal naming them (RefusedEarlierPullRequests). All other days are answered whole.
func ReadDaysDeploys(ctx context.Context, pool *store.Pool, settings DeliverySettings, days []time.Time, applies bool) (DaysDeploys, error) {
	from, to, err := dayWindows(days)
	if err != nil {
		return DaysDeploys{}, err
	}
	read := DaysDeploys{Deploys: make([]Deploys, len(days))}
	if len(days) == 0 {
		read.Refused = []*RefusedWindow{}
		return read, nil
	}
	repo, production := settings.DeployRepo, settings.Production()
	names := production.JudgedJobNames()
	var runs []DeliveryRun
	if applies {
		rows, err := pool.Query(ctx, daysRunsQuery, repo, from, to, production.JobNames, production.ApplyStep, maxRunsPerWindow+1)
		if err != nil {
			return DaysDeploys{}, fmt.Errorf("read the deploy runs of %d days: %w", len(days), err)
		}
		if runs, read.Refused, err = collectDaysRuns(rows, repo, from, to); err != nil {
			return DaysDeploys{}, fmt.Errorf("read the deploy runs of %d days: %w", len(days), err)
		}
	} else {
		started, refused, err := listRunsStartedOnDays(ctx, pool, repo, DeliveryRunKindDeploy, "main", "", from, to)
		if err != nil {
			return DaysDeploys{}, fmt.Errorf("read the deploy runs of %d days: %w", len(days), err)
		}
		read.Refused = refused
		runs = slices.Concat(started...)
	}
	ids := runIDsOf(runs)
	jobs, err := ListRunJobsForRuns(ctx, pool, repo, ids, names)
	if err != nil {
		return DaysDeploys{}, fmt.Errorf("read the production jobs of %d deploy runs: %w", len(ids), err)
	}
	if applies {
		read.Applies = ApplyRows{from: days[0], windows: make(map[int64]bool, len(days)), Runs: runs, Jobs: jobs}
		for i, day := range days {
			if read.Refused[i] == nil {
				read.Applies.windows[day.Unix()] = true
			}
		}
	}
	started := make([]RunsWithJobs, len(days))
	for i := range started {
		if read.Refused[i] == nil {
			started[i] = RunsWithJobs{Runs: []DeliveryRun{}, Jobs: map[int64][]DeliveryRunJob{}}
		}
	}
	for _, run := range runs {
		if i, held := dayOf(from, to, run.StartedAt); held && read.Refused[i] == nil {
			started[i].Runs = append(started[i].Runs, run)
			if own, named := jobs[run.RunID]; named {
				started[i].Jobs[run.RunID] = own
			}
		}
	}
	var shipping []int
	var before []time.Time
	var shipped [][]Apply
	for i := range days {
		if read.Refused[i] != nil {
			continue
		}
		slices.SortFunc(started[i].Runs, func(a, b DeliveryRun) int {
			return cmp.Or(a.StartedAt.Compare(b.StartedAt), cmp.Compare(a.RunID, b.RunID))
		})
		read.Deploys[i] = Deploys{Started: started[i], Applies: ProductionApplies(started[i].Runs, started[i].Jobs, production).Applies}
		if len(read.Deploys[i].Applies) > 0 {
			shipping, before, shipped = append(shipping, i), append(before, from[i]), append(shipped, read.Deploys[i].Applies)
		}
	}
	if len(shipping) == 0 {
		return read, nil
	}
	prs, refused, err := listEarlierPullRequests(ctx, pool, repo, before, shipped)
	if err != nil {
		return DaysDeploys{}, fmt.Errorf("read the pull requests merged before %d days that their deploys shipped: %w", len(shipping), err)
	}
	for k, i := range shipping {
		if refused[k] != nil {
			read.Deploys[i], read.Refused[i] = Deploys{}, refused[k]
			delete(read.Applies.windows, days[i].Unix())
			continue
		}
		read.Deploys[i].Earlier = prs[k]
	}
	return read, nil
}

// listEarlierPullRequests lists, for each day k, what deploysOf reads as the Earlier of a window
// from before[k] whose deploys are applies[k], in one statement (earlierPullRequests over each
// day's run ids, the array of those of $4 whose day in $3 is the day). Each day is bounded on its
// own, as listPullRequestsInWindows bounds each window (collectBoundedPullRequests): the statement
// reads at most maxPullRequestsPerWindow+1 of each day's, whatever the other days hold, and a day
// whose deploys shipped more is refused alone, where deploysOf answers the oldest
// maxPullRequestsPerWindow: its list is empty, and the second answer, aligned with the days, holds
// its refusal (RefusedEarlierPullRequests), naming the window those pull requests merged in, from
// the zero time to before[k], and the bound, and nil for every day answered.
func listEarlierPullRequests(ctx context.Context, q Querier, repo string, before []time.Time, applies [][]Apply) ([][]DeliveryPullRequest, []*RefusedWindow, error) {
	var days, runIDs []int64
	for k := range before {
		for _, apply := range applies[k] {
			days, runIDs = append(days, int64(k+1)), append(runIDs, apply.RunID)
		}
	}
	rows, err := q.Query(ctx, `
		select p.*, d.i
		from unnest($2::timestamptz[]) with ordinality as d(before_at, i)
		cross join lateral (
			select `+PullRequestColumns+`, `+pullRequestShipColumns+`
			`+earlierPullRequests("$1", "array(select r.run_id from unnest($3::bigint[], $4::bigint[]) as r(i, run_id) where r.i = d.i)", "d.before_at")+`
			limit $5
		) p
		order by d.i, p.merged_at, (p.repo || '#' || p.number) collate "C"
	`, repo, before, days, runIDs, maxPullRequestsPerWindow+1)
	if err != nil {
		return nil, nil, err
	}
	return collectBoundedPullRequests(rows, len(before), func(k int) *RefusedWindow {
		return &RefusedWindow{To: before[k], Repo: repo, Bound: maxPullRequestsPerWindow, Rows: RefusedEarlierPullRequests}
	})
}

type CIDay struct {
	CIRows
	Refused *RefusedWindow
}

// ReadCIDays answers what ReadCIRows answers for each day of deployRepo. It lists PR-checks runs
// and deploy pushes separately, each bounded on its own for each day. A day past either bound is
// refused alone by name, with no runs or jobs; the PR-checks refusal wins if both exceed the
// bound. For every other day it reads all PR-checks jobs (daysSideBySide days at once) and the
// named deploy jobs (one statement for the answered days).
func ReadCIDays(ctx context.Context, pool *store.Pool, deployRepo string, days []time.Time, deployJobNames []string) ([]CIDay, error) {
	from, to, err := dayWindows(days)
	if err != nil {
		return nil, err
	}
	read := make([]CIDay, len(days))
	if len(days) == 0 {
		return read, nil
	}
	var checks, pushes [][]DeliveryRun
	var checksRefused, pushesRefused []*RefusedWindow
	err = store.ReadSideBySide(ctx,
		func(ctx context.Context) (err error) {
			checks, checksRefused, err = listRunsStartedOnDays(ctx, pool, deployRepo, DeliveryRunKindPRChecks, "", "pull_request", from, to)
			return err
		},
		func(ctx context.Context) (err error) {
			pushes, pushesRefused, err = listRunsStartedOnDays(ctx, pool, deployRepo, DeliveryRunKindDeploy, "main", "push", from, to)
			return err
		})
	if err != nil {
		return nil, err
	}
	for day := range days {
		read[day].Refused = checksRefused[day]
		if read[day].Refused == nil {
			read[day].Refused = pushesRefused[day]
		}
	}
	err = store.ReadSideBySide(ctx,
		func(ctx context.Context) error {
			return readEachDay(ctx, len(days), func(ctx context.Context, day int) error {
				if read[day].Refused != nil {
					return nil
				}
				ids := runIDsOf(checks[day])
				jobs, err := listEveryRunJobForRuns(ctx, pool, deployRepo, ids)
				if err != nil {
					return err
				}
				read[day].Checks = RunsWithJobs{Runs: checks[day], Jobs: jobs}
				return nil
			})
		},
		func(ctx context.Context) error {
			var ids []int64
			for day, runs := range pushes {
				if read[day].Refused != nil {
					continue
				}
				for _, run := range runs {
					ids = append(ids, run.RunID)
				}
			}
			jobs, err := ListRunJobsForRuns(ctx, pool, deployRepo, ids, deployJobNames)
			if err != nil {
				return err
			}
			for day, runs := range pushes {
				if read[day].Refused != nil {
					continue
				}
				own := make(map[int64][]DeliveryRunJob, len(runs))
				for _, run := range runs {
					if held, named := jobs[run.RunID]; named {
						own[run.RunID] = held
					}
				}
				read[day].Deploys = RunsWithJobs{Runs: runs, Jobs: own}
			}
			return nil
		})
	if err != nil {
		return nil, err
	}
	return read, nil
}
