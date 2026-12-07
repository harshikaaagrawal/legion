package delivery

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/explaintest"
)

// TestAWindowsReadAnswersWhatItsTwoReadsAnswer: a delivery route's one read of a window
// (ReadWindowRows) answers what the two reads it stands for answer (ReadMergedRows and
// ReadDeploys, which read every apply run to the present and the window's deploys apart), over
// generated histories of deploy runs on main and off it, re-runs, rows stored before created_at,
// production jobs that succeeded, failed, were cancelled or stood down, failed guards beside them,
// and pull requests merged anywhere among them, for windows that end inside the history and one
// that ends past it: the same pull requests and the same Deploys, earlier rows included; apply
// runs that are the first of every apply run, the rest created after the window ends; each apply
// run's production jobs, with failedJobs its failed jobs too, as every job it holds says; and each
// deploy shipping the same pull requests of the window and of the earlier rows as the two reads'
// deploys ship, by the stored attribution (Deploys.ShippedBy over pull_request_deploys).
//
// The two reads share code with the read they are compared to, so each window is also held to the
// seeded history read whole and judged apart from every window read (windowTruth.check): the
// deploys are the deploy runs on main started in the window, in start order, judged from every
// job they hold; the pull requests are those stored as merged in the window; and every pull request
// that a deploy of the window ships first, whenever it merged, is among the window's or the
// earlier rows and is shipped by that deploy alone. The read with deploys false (the Pipeline's
// lead times) answers the same rows and no Deploys.
//
// The comparison fails where no window's apply runs stopped short of every apply run, and where no
// pull request of any window or of its earlier rows is first shipped by a run created after the
// window's end: the bound that keeps those runs, which a cut at the window's end would get wrong,
// was then never tested. Each round's seed is in its failure.
func TestAWindowsReadAnswersWhatItsTwoReadsAnswer(t *testing.T) {
	pool, ctx := deliveryTestPool(t)
	base := time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC)
	settings := DeliverySettings{DeployRepo: waitingRepo, ProductionJobNames: []string{waitingJob}, ProductionApplyStepName: new(waitingStep)}
	production := settings.Production()
	judged := production.JudgedJobNames()
	bounded, windows, shippedAfterEnd := 0, 0, 0
	for seed := range uint64(24) {
		random := rand.New(rand.NewPCG(seed, 2916))
		seedWindowHistory(t, ctx, pool, random, base)
		attributeLinearHistory(t, ctx, pool, waitingRepo, production)
		truth := readWindowTruth(t, ctx, pool, production)
		ends := []time.Time{base.Add(15 * 24 * time.Hour)}
		for range 3 {
			ends = append(ends, base.Add(time.Duration(2*24*60+random.IntN(10*24*60))*time.Minute))
		}
		for _, to := range ends {
			from := to.Add(-time.Duration(24*60+random.IntN(3*24*60)) * time.Minute)
			label := fmt.Sprintf("seed %d, [%s, %s)", seed, from.Format(time.RFC3339), to.Format(time.RFC3339))
			wantMerged, err := ReadMergedRows(ctx, pool, settings, from, to)
			if err != nil {
				t.Fatalf("%s: ReadMergedRows: %v", label, err)
			}
			wantDeploys, err := ReadDeploys(ctx, pool, settings, from, to)
			if err != nil {
				t.Fatalf("%s: ReadDeploys: %v", label, err)
			}
			for _, failedJobs := range []bool{false, true} {
				label := label + ", failed jobs " + strconv.FormatBool(failedJobs)
				merged, deploys, err := ReadWindowRows(ctx, pool, settings, from, to, failedJobs, true)
				if err != nil {
					t.Fatalf("%s: ReadWindowRows: %v", label, err)
				}
				windows++
				if !reflect.DeepEqual(merged.PullRequests, wantMerged.PullRequests) {
					t.Fatalf("%s: the pull requests differ from ReadMergedRows'", label)
				}
				if !reflect.DeepEqual(deploys, wantDeploys) {
					t.Fatalf("%s: the deploys differ from ReadDeploys':\n got:  %+v\n want: %+v", label, deploys, wantDeploys)
				}
				cut := len(merged.ApplyRuns)
				if cut > len(wantMerged.ApplyRuns) || !reflect.DeepEqual(merged.ApplyRuns, wantMerged.ApplyRuns[:cut]) {
					t.Fatalf("%s: the apply runs %v are not the first of every apply run %v", label, runIDsOf(merged.ApplyRuns), runIDsOf(wantMerged.ApplyRuns))
				}
				for _, run := range wantMerged.ApplyRuns[cut:] {
					if !run.Created().After(to) {
						t.Fatalf("%s: apply run %d, created %s, is left out though created by the window's end", label, run.RunID, run.Created().Format(time.RFC3339))
					}
				}
				if cut < len(wantMerged.ApplyRuns) {
					bounded++
				}
				for _, run := range merged.ApplyRuns {
					want := slices.DeleteFunc(slices.Clone(truth.jobs[run.RunID]), func(job DeliveryRunJob) bool {
						failed := job.Conclusion != nil && *job.Conclusion == DeliveryJobConclusionFailure
						return !slices.Contains(judged, job.Name) && !(failedJobs && failed)
					})
					if got, held := merged.ApplyJobs[run.RunID]; len(want) == 0 && held || len(want) > 0 && !reflect.DeepEqual(got, want) {
						t.Fatalf("%s: apply run %d's jobs = %v, want %v", label, run.RunID, jobNames(got), jobNames(want))
					}
				}
				if got, want := shippedIDs(deploys.ShippedBy(merged.PullRequests)), shippedIDs(wantDeploys.ShippedBy(wantMerged.PullRequests)); !reflect.DeepEqual(got, want) {
					t.Fatalf("%s: by the stored attribution (Deploys.ShippedBy) the deploys ship %v, and the two reads' deploys ship %v", label, got, want)
				}
				shippedAfterEnd += truth.check(t, label, settings, from, to, merged, deploys)

				bare, none, err := ReadWindowRows(ctx, pool, settings, from, to, failedJobs, false)
				if err != nil {
					t.Fatalf("%s: ReadWindowRows without deploys: %v", label, err)
				}
				if !reflect.DeepEqual(none, Deploys{}) {
					t.Fatalf("%s: the read without deploys answers the deploys %+v, want none", label, none)
				}
				if !reflect.DeepEqual(bare, merged) {
					t.Fatalf("%s: the read without deploys answers %d pull requests and the apply runs %v, want the read with them's %d and %v",
						label, len(bare.PullRequests), runIDsOf(bare.ApplyRuns), len(merged.PullRequests), runIDsOf(merged.ApplyRuns))
				}
			}
		}
	}
	if bounded == 0 {
		t.Fatalf("none of %d windows read fewer apply runs than every apply run, so the bound was never tested", windows)
	}
	if shippedAfterEnd == 0 {
		t.Fatalf("no pull request of any of %d windows, nor of their earlier rows, is first shipped by a run created after the window's end, so the bound that keeps those runs was never tested", windows)
	}
	t.Logf("%d windows, %d of them reading fewer apply runs than every apply run, %d pull requests first shipped by a run created after their window's end", windows, bounded, shippedAfterEnd)
}

// windowTruth is the seeded history read whole, apart from every window read: each deploy run on
// main with every job it holds, the deploys among them judged from those jobs, and every stored
// pull request.
type windowTruth struct {
	runs    []DeliveryRun
	jobs    map[int64][]DeliveryRunJob
	applies []Apply
	prs     []DeliveryPullRequest
}

// readWindowTruth reads the stored history whole: every deploy run on main, every one of their
// jobs, and every pull request merged from the epoch to the year 2100.
func readWindowTruth(t *testing.T, ctx context.Context, pool *store.Pool, production Production) windowTruth {
	t.Helper()
	epoch, end := time.Unix(0, 0), time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	runs, err := listRuns(ctx, pool, waitingRepo, DeliveryRunKindDeploy, "main", epoch)
	if err != nil {
		t.Fatalf("read every deploy run on main: %v", err)
	}
	jobs, err := listEveryRunJobForRuns(ctx, pool, waitingRepo, runIDsOf(runs))
	if err != nil {
		t.Fatalf("read every job of every deploy run: %v", err)
	}
	prs, err := ListPullRequestsInWindow(ctx, pool, epoch, end)
	if err != nil {
		t.Fatalf("read every pull request: %v", err)
	}
	return windowTruth{runs: runs, jobs: jobs, applies: ProductionApplies(runs, jobs, production).Applies, prs: prs}
}

// check holds one window's ReadWindowRows answer with deploys (merged and deploys) to the history
// read whole, and answers how many pull requests of the window or of its earlier rows are first
// shipped by a run created after to, each of which it also holds to be among the apply runs read.
func (h windowTruth) check(t *testing.T, label string, settings DeliverySettings, from, to time.Time, merged MergedRows, deploys Deploys) int {
	t.Helper()
	id := func(pr DeliveryPullRequest) string { return pr.Repo + "#" + strconv.Itoa(pr.Number) }
	var started []DeliveryRun
	for _, run := range h.runs {
		if !run.StartedAt.Before(from) && run.StartedAt.Before(to) {
			started = append(started, run)
		}
	}
	slices.SortFunc(started, func(a, b DeliveryRun) int {
		return cmp.Or(a.StartedAt.Compare(b.StartedAt), cmp.Compare(a.RunID, b.RunID))
	})
	if got, want := runIDsOf(deploys.Started.Runs), runIDsOf(started); !slices.Equal(got, want) {
		t.Fatalf("%s: the window's runs = %v, want the deploy runs on main started in it, %v", label, got, want)
	}
	wantApplies := ProductionApplies(started, h.jobs, settings.Production()).Applies
	if !slices.Equal(deploys.Applies, wantApplies) {
		t.Fatalf("%s: the window's deploys = %+v, want those judged from every job, %+v", label, deploys.Applies, wantApplies)
	}
	var wantWindow, gotWindow []string
	for _, pr := range h.prs {
		if !pr.MergedAt.Before(from) && pr.MergedAt.Before(to) {
			wantWindow = append(wantWindow, id(pr))
		}
	}
	read := map[string]bool{}
	for _, pr := range merged.PullRequests {
		gotWindow = append(gotWindow, id(pr))
		read[id(pr)] = true
	}
	if !slices.Equal(gotWindow, wantWindow) {
		t.Fatalf("%s: the window's pull requests = %v, want those stored as merged in it, %v", label, gotWindow, wantWindow)
	}
	for _, pr := range deploys.Earlier {
		read[id(pr)] = true
	}
	deployIDs := map[int64]bool{}
	for _, apply := range wantApplies {
		deployIDs[apply.RunID] = true
	}
	applyRunIDs := map[int64]bool{}
	for _, run := range merged.ApplyRuns {
		applyRunIDs[run.RunID] = true
	}
	appliesByRun := map[int64]Apply{}
	for _, apply := range h.applies {
		appliesByRun[apply.RunID] = apply
	}
	wantShipped, afterEnd := map[int64][]string{}, 0
	for _, pr := range h.prs {
		if pr.Deploy == nil || pr.Deploy.RunID == nil {
			continue
		}
		apply := appliesByRun[*pr.Deploy.RunID]
		if deployIDs[apply.RunID] {
			if !read[id(pr)] {
				t.Fatalf("%s: %s is first shipped by deploy run %d of the window and is in neither the window's pull requests nor the earlier rows", label, id(pr), apply.RunID)
			}
			wantShipped[apply.RunID] = append(wantShipped[apply.RunID], id(pr))
		}
		if read[id(pr)] && apply.CreatedAt.After(to) {
			afterEnd++
			if !applyRunIDs[apply.RunID] {
				t.Fatalf("%s: run %d, created %s after the window's end, first ships %s and is not among the apply runs read", label, apply.RunID, apply.CreatedAt.Format(time.RFC3339), id(pr))
			}
		}
	}
	gotShipped := shippedIDs(deploys.ShippedBy(merged.PullRequests))
	for _, ids := range gotShipped {
		slices.Sort(ids)
	}
	for _, ids := range wantShipped {
		slices.Sort(ids)
	}
	if !reflect.DeepEqual(gotShipped, wantShipped) {
		t.Fatalf("%s: the deploys ship %v, want what each ships first among every stored pull request, %v", label, gotShipped, wantShipped)
	}
	return afterEnd
}

// TestTheWindowsRunsReadIsBoundedThroughItsIndexes is an eligibility test, and proves no more than
// that. Each read's statement (and the read of several days' runs, daysRunsQuery) is planned under
// the generic plan pgx's cached statement settles on, with sequential and bitmap scans switched
// off (set local enable_seqscan = off, enable_bitmapscan = off), over a year of deploy runs, each
// with its production job, analyzed. With those off the plan can only read delivery_runs through an
// index, so the test shows what it can: the statement gives delivery_runs_kind_created a condition
// from the window's start to the bound of the first deploy created at or after its end, and
// delivery_runs_kind_started_at one over the window (each day's the same way, from the day's start),
// and no node of the plan reads delivery_runs without such a condition. It does not show that the
// planner takes those indexes when it may take a scan: it takes a scan of a table this small when
// that costs less, with no fault in the statement. That the answers are what a read of every run
// answers is TestAWindowsReadAnswersWhatItsTwoReadsAnswer's; that the planner reads a table the
// size of production's by an index, with nothing switched off, is
// TestTheRunJobsReadsUseTheirIndexesOnEveryPlanAtScale's for the run-jobs reads.
func TestTheWindowsRunsReadIsBoundedThroughItsIndexes(t *testing.T) {
	pool, ctx := deliveryTestPool(t)
	seedAYearOfDeployRuns(t, ctx, pool)
	connection, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire a connection for the plan: %v", err)
	}
	defer connection.Release()
	window := struct{ parameters, literals []string }{
		[]string{"text", "timestamptz", "timestamptz", "text[]", "text", "integer"},
		[]string{"'acme/deploy'", "now() - interval '84 days'", "now()", "array['production']", "null", "50000"},
	}
	days := struct{ parameters, literals []string }{
		[]string{"text", "timestamptz[]", "timestamptz[]", "text[]", "text", "integer"},
		[]string{"'acme/deploy'", "array[now() - interval '84 days', now() - interval '40 days']",
			"array[now() - interval '83 days', now() - interval '39 days']", "array['production']", "null", "50000"},
	}
	for _, read := range []struct {
		name, statement      string
		parameters, literals []string
		// start is how an index condition names the start of the window it reads.
		start   string
		indexes map[string][]string
	}{
		{"window_apply_runs", windowApplyRunsQuery, window.parameters, window.literals, "$2",
			map[string][]string{"delivery_runs_kind_created": {">=", "<="}}},
		{"window_runs", windowRunsQuery, window.parameters, window.literals, "$2",
			map[string][]string{"delivery_runs_kind_created": {">=", "<="}, "delivery_runs_kind_started_at": {">=", "<"}}},
		{"days_runs", daysRunsQuery, days.parameters, days.literals, "from_at",
			map[string][]string{"delivery_runs_kind_created": {">=", "<="}, "delivery_runs_kind_started_at": {">=", "<"}}},
	} {
		plan := explaintest.GenericPlan(t, ctx, connection, read.name, read.statement, read.parameters, read.literals,
			"set local enable_seqscan = off", "set local enable_bitmapscan = off")
		if explaintest.SeqScansRelation(t, plan, "delivery_runs") {
			t.Fatalf("%s scans delivery_runs whole:\n%s", read.name, plan)
		}
		scans := explaintest.IndexScans(t, plan)
		for _, scan := range scans {
			if scan.Relation == "delivery_runs" && scan.Cond == "" {
				t.Fatalf("%s reads delivery_runs through %s with no index condition:\n%s", read.name, scan, plan)
			}
		}
		for _, bitmap := range explaintest.BitmapHeapScans(t, plan, "delivery_runs") {
			for _, index := range bitmap.BitmapIndexScans {
				if index.IndexCond == "" {
					t.Fatalf("%s reads delivery_runs through a bitmap of %s with no index condition:\n%s", read.name, index, plan)
				}
			}
		}
		for index, bounds := range read.indexes {
			found := slices.ContainsFunc(scans, func(scan explaintest.IndexScan) bool {
				if scan.Relation != "delivery_runs" || scan.Index != index || !strings.Contains(scan.Cond, read.start) {
					return false
				}
				for _, bound := range bounds {
					if !strings.Contains(scan.Cond, bound) {
						return false
					}
				}
				return true
			})
			if !found {
				t.Fatalf("%s reads %v, want delivery_runs through %s from the window's start bounded by %q:\n%s", read.name, scans, index, bounds, plan)
			}
		}
		t.Logf("%s reads %v", read.name, scans)
	}
}

// TestTheDaysRunsReadBuildsEachDaysListOnce: the read of several days' runs (daysRunsQuery) reads
// the days once, so it builds each day's list of runs, and the bound of the day's apply runs, once
// a day, under either plan-cache mode, with every join a nested loop (ExplainAfter), the join the
// planner took over a fresh database's tables no ANALYZE had read. The deploy runs here all failed
// their production job, so no day's bound finds a deploy that shipped after the day, and each walks
// every later run and probes its jobs, as the bounds did while a fixture's jobs were not yet
// committed in the read's snapshot (dispatch://INFRA-2916). The read answers the
// runs its control answers: the statement as it stood, the days' lists inside the IN of the read of
// the runs, which must break the rule under the custom plan, since it built every day's lists again
// for each deploy run.
func TestTheDaysRunsReadBuildsEachDaysListOnce(t *testing.T) {
	pool, ctx := deliveryTestPool(t)
	const runs = 60
	if _, err := pool.Exec(ctx, `
		insert into delivery_runs (repo, run_id, kind, head_sha, head_commit_at, started_at, created_at, url, head_branch, event)
		select 'acme/deploy', n, 'deploy', lpad(n::text, 40, '0'), at - interval '5 minutes', at, at,
			'https://github.com/acme/deploy/actions/runs/' || n, 'main', 'push'
		from generate_series(1, $1::int) n, lateral (select timestamptz '2026-11-01 00:00:00+00' + n * interval '6 hours' as at) moment
	`, runs); err != nil {
		t.Fatalf("seed the deploy runs: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		insert into delivery_run_jobs (repo, run_id, name, started_at, completed_at, conclusion)
		select repo, run_id, 'production', started_at, started_at + interval '20 minutes', 'failure'
		from delivery_runs where repo = 'acme/deploy'
	`); err != nil {
		t.Fatalf("seed the runs' failed production jobs: %v", err)
	}
	var days []time.Time
	for day := range 15 {
		days = append(days, time.Date(2026, 11, 1+day, 0, 0, 0, 0, time.UTC))
	}
	from, to, err := dayWindows(days)
	if err != nil {
		t.Fatal(err)
	}
	args := []any{"acme/deploy", from, to, []string{"production"}, (*string)(nil), maxRunsPerWindow + 1}
	control := `
		select ` + RunColumns + `, null::integer[], null::integer[]
		from delivery_runs r
		where r.repo = $1 and r.kind = 'deploy' and r.head_branch = 'main' and r.run_id in (
			select run_id from (` + daysRunsListed + `) listed
		)
		order by ` + runCreatedAt + `, r.run_id`
	// readsAgain is each read of statement's plan under mode that ran more often than once a day:
	// the scan of the days more than once, or the jobs probed more than once a day for each run.
	readsAgain := func(statement, mode string) (again []string, outline string) {
		plan := explaintest.ExplainAfter(t, ctx, pool, nil, explaintest.Statement{SQL: statement, Args: args}, mode, "json")
		for _, node := range explaintest.Nodes(t, plan) {
			switch {
			case node.Type == "Function Scan" && node.Loops > 1:
				again = append(again, fmt.Sprintf("%s ran %.0f times", node, node.Loops))
			case node.Relation == "delivery_run_jobs" && node.Loops > float64(runs*len(days)):
				again = append(again, fmt.Sprintf("%s ran %.0f times, more than %d runs a day for %d days", node, node.Loops, runs, len(days)))
			}
		}
		return again, explaintest.Outline(t, plan)
	}
	for _, mode := range explaintest.PlanCacheModes {
		if again, outline := readsAgain(daysRunsQuery, mode); len(again) > 0 {
			t.Errorf("under %s the read of the days' runs builds the days' lists again for each run: %v\n%s", mode, again, outline)
		}
	}
	again, outline := readsAgain(control, "force_custom_plan")
	if len(again) == 0 {
		t.Fatalf("the control, the days' lists inside the IN, reads nothing again under the custom plan, so the check cannot fail:\n%s", outline)
	}
	t.Logf("the control reads again: %v", again)
	answered := func(statement string) []int64 {
		rows, err := pool.Query(ctx, statement, args...)
		if err != nil {
			t.Fatalf("read the days' runs: %v", err)
		}
		defer rows.Close()
		var ids []int64
		for rows.Next() {
			var applyDays, startedDays []int32
			run, err := scanRun(rows, &applyDays, &startedDays)
			if err != nil {
				t.Fatalf("read the days' runs: %v", err)
			}
			ids = append(ids, run.RunID)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("read the days' runs: %v", err)
		}
		return ids
	}
	if got, want := answered(daysRunsQuery), answered(control); len(got) != runs || !slices.Equal(got, want) {
		t.Errorf("the read answers runs %v; its control answers %v, of %d runs", got, want, runs)
	}
}

// seedAYearOfDeployRuns writes 4,000 deploy runs on main of acme/deploy, one every two hours over
// the year that ends about a month before now, each with a production job and a build job, and
// analyzes the tables: over an empty table every index costs one row, and which of two indexes
// leading with (repo, kind) the planner takes is a tie the plan would settle by chance.
func seedAYearOfDeployRuns(t *testing.T, ctx context.Context, pool *store.Pool) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		insert into delivery_runs (repo, run_id, kind, head_sha, head_commit_at, started_at, created_at, url, head_branch, event)
		select 'acme/deploy', n, 'deploy', lpad(n::text, 40, '0'), at - interval '5 minutes', at, at,
			'https://github.com/acme/deploy/actions/runs/' || n, 'main', 'push'
		from generate_series(1, 4000) n, lateral (select now() - interval '365 days' + n * interval '2 hours' as at) moment
	`); err != nil {
		t.Fatalf("seed the deploy runs: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		insert into delivery_run_jobs (repo, run_id, name, started_at, completed_at, conclusion)
		select repo, run_id, job.name, started_at, started_at + interval '20 minutes', 'success'
		from delivery_runs, (values ('production'), ('build')) job(name)
		where repo = 'acme/deploy'
	`); err != nil {
		t.Fatalf("seed the runs' jobs: %v", err)
	}
	if _, err := pool.Exec(ctx, `analyze delivery_runs, delivery_run_jobs`); err != nil {
		t.Fatalf("analyze the seeded runs: %v", err)
	}
}

// TestTheEarlierPullRequestsAreTheDeployRepositorysThatTheWindowsDeploysShipped: the pull requests
// merged before a window that its deploys shipped (Deploys.Earlier) are the deploy repository's
// whose stored deploy (pull_request_deploys) is the deploy of one of the window's runs, and no
// other. The window holds one deploy, run 2; run 1 succeeded two days before it. Of the deploy
// repository's pull requests merged before the window, #1, merged after run 1 was created, is
// stored as run 2's; #2 as run 1's; #3 has no stored deploy, so it still waits. A pull request of
// another repository merged before the window is stored as run 2's too, which the attribution step
// never stores (a deploy ships its own repository's pull requests alone, deployCandidatesQuery):
// the read is the deploy repository's alone. #4 merged in the window and is stored as run 2's.
// Earlier is #1 alone, with run 2's deploy, and run 2 ships #4 and #1; a read of the deploy
// repository's pull requests merged since run 1 was created, the rule Earlier was read by before,
// held #3 as well. The window's read (ReadWindowRows), its own read (ReadDeploys) and the read of
// its day (ReadDaysDeploys) answer the same.
func TestTheEarlierPullRequestsAreTheDeployRepositorysThatTheWindowsDeploysShipped(t *testing.T) {
	pool, ctx := deliveryTestPool(t)
	from := time.Date(2024, 5, 10, 0, 0, 0, 0, time.UTC)
	to := from.Add(24 * time.Hour)
	settings := DeliverySettings{DeployRepo: waitingRepo, ProductionJobNames: []string{waitingJob}, ProductionApplyStepName: new(waitingStep)}
	runs := []waitingRun{
		{id: 1, branch: "main", head: from.Add(-49 * time.Hour), created: new(from.Add(-48 * time.Hour)),
			started: from.Add(-48 * time.Hour), done: from.Add(-47 * time.Hour), result: DeliveryJobConclusionSuccess},
		{id: 2, branch: "main", head: from.Add(30 * time.Minute), created: new(from.Add(time.Hour)),
			started: from.Add(time.Hour), done: from.Add(2 * time.Hour), result: DeliveryJobConclusionSuccess},
	}
	seedWaitingHistory(t, ctx, pool, runs, []waitingPR{
		{waitingRepo, 1, from.Add(-30 * time.Hour)},
		{waitingRepo, 2, from.Add(-72 * time.Hour)},
		{waitingRepo, 3, from.Add(-20 * time.Hour)},
		{waitingRepo, 4, from.Add(30 * time.Minute)},
		{"acme/other", 1, from.Add(-10 * time.Hour)},
	})
	attributeLinearHistory(t, ctx, pool, waitingRepo, settings.Production())
	if _, err := pool.Exec(ctx, `delete from pull_request_deploys where repo = lower($1) and number = 3`, waitingRepo); err != nil {
		t.Fatalf("leave %s#3 waiting: %v", waitingRepo, err)
	}
	attributeToRun(t, ctx, pool, "acme/other", 1, 2)

	merged, deploys, err := ReadWindowRows(ctx, pool, settings, from, to, false, true)
	if err != nil {
		t.Fatalf("ReadWindowRows: %v", err)
	}
	if len(deploys.Applies) != 1 || deploys.Applies[0].RunID != 2 {
		t.Fatalf("the window's deploys = %+v, want run 2 alone", deploys.Applies)
	}
	if earlier := deploys.Earlier; len(earlier) != 1 || earlier[0].Repo != waitingRepo || earlier[0].Number != 1 ||
		earlier[0].Deploy == nil || earlier[0].Deploy.RunID == nil || *earlier[0].Deploy.RunID != 2 {
		t.Fatalf("the earlier pull requests are %v, want %s#1 alone, with run 2's deploy: none another deploy shipped, none still waiting and none of another repository",
			pullRequestIDs(earlier), waitingRepo)
	}
	if got, want := shippedIDs(deploys.ShippedBy(merged.PullRequests)), map[int64][]string{2: {waitingRepo + "#4", waitingRepo + "#1"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the deploys ship %v, want %v", got, want)
	}
	own, err := ReadDeploys(ctx, pool, settings, from, to)
	if err != nil {
		t.Fatalf("ReadDeploys: %v", err)
	}
	if !reflect.DeepEqual(own, deploys) {
		t.Fatalf("ReadDeploys answers %+v, want the window's read's %+v", own, deploys)
	}
	day, err := ReadDaysDeploys(ctx, pool, settings, []time.Time{from}, true)
	if err != nil {
		t.Fatalf("ReadDaysDeploys: %v", err)
	}
	if day.Refused[0] != nil || !reflect.DeepEqual(day.Deploys[0], deploys) {
		t.Fatalf("ReadDaysDeploys answers %+v, refused %v, want the window's read's %+v", day.Deploys[0], day.Refused[0], deploys)
	}
}

// TestAPullRequestMergedLongBeforeAWindowIsInItsEarlierWhenItsDeployIsThere: a pull request whose
// stored deploy is a deploy of the window is among the window's earlier pull requests
// (Deploys.Earlier), and among those the deploy ships (ShippedBy), however long before the window
// it merged. Run 1 succeeded a day before the window and does not hold #1, merged two days before
// run 1 was created; run 2, started in the window, is its deploy, as the attribution step stores it
// where the commit of run 1 does not hold the merge and the commit of run 2 does (a main whose
// history is not linear, or whose deploy runs were not created in push order). Earlier was read
// before from the latest creation among the deploy runs that succeeded before the window's first
// deploy completed, run 1's, so it left #1 out, and run 2 counted as a deploy that shipped no pull
// request (the deploy-frequency measure's with_prs). The window's read (ReadWindowRows), its own
// read (ReadDeploys) and the read of its day (ReadDaysDeploys) each answer #1 with run 2.
func TestAPullRequestMergedLongBeforeAWindowIsInItsEarlierWhenItsDeployIsThere(t *testing.T) {
	pool, ctx := deliveryTestPool(t)
	from := time.Date(2024, 5, 10, 0, 0, 0, 0, time.UTC)
	to := from.Add(24 * time.Hour)
	settings := DeliverySettings{DeployRepo: waitingRepo, ProductionJobNames: []string{waitingJob}, ProductionApplyStepName: new(waitingStep)}
	runs := []waitingRun{
		{id: 1, branch: "main", head: from.Add(-25 * time.Hour), created: new(from.Add(-24 * time.Hour)),
			started: from.Add(-24 * time.Hour), done: from.Add(-23 * time.Hour), result: DeliveryJobConclusionSuccess},
		{id: 2, branch: "main", head: from.Add(30 * time.Minute), created: new(from.Add(time.Hour)),
			started: from.Add(time.Hour), done: from.Add(2 * time.Hour), result: DeliveryJobConclusionSuccess},
	}
	seedWaitingHistory(t, ctx, pool, runs, []waitingPR{{waitingRepo, 1, from.Add(-72 * time.Hour)}})
	attributeLinearHistory(t, ctx, pool, waitingRepo, settings.Production())
	attributeToRun(t, ctx, pool, waitingRepo, 1, 2)

	shipsOne := func(t *testing.T, read string, deploys Deploys, window []DeliveryPullRequest) {
		t.Helper()
		if len(deploys.Applies) != 1 || deploys.Applies[0].RunID != 2 {
			t.Fatalf("%s: the window's deploys = %+v, want run 2 alone", read, deploys.Applies)
		}
		if earlier := deploys.Earlier; len(earlier) != 1 || earlier[0].Number != 1 || earlier[0].Deploy == nil ||
			earlier[0].Deploy.RunID == nil || *earlier[0].Deploy.RunID != 2 {
			t.Fatalf("%s: the earlier pull requests are %v, want %s#1, merged before run 1 was created, with run 2's deploy",
				read, pullRequestIDs(earlier), waitingRepo)
		}
		if got, want := shippedIDs(deploys.ShippedBy(window)), map[int64][]string{2: {waitingRepo + "#1"}}; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: the deploys ship %v, want %v", read, got, want)
		}
	}
	merged, window, err := ReadWindowRows(ctx, pool, settings, from, to, false, true)
	if err != nil {
		t.Fatalf("ReadWindowRows: %v", err)
	}
	if len(merged.PullRequests) != 0 {
		t.Fatalf("the window's pull requests are %v, want none", pullRequestIDs(merged.PullRequests))
	}
	shipsOne(t, "ReadWindowRows", window, merged.PullRequests)
	own, err := ReadDeploys(ctx, pool, settings, from, to)
	if err != nil {
		t.Fatalf("ReadDeploys: %v", err)
	}
	shipsOne(t, "ReadDeploys", own, nil)
	day, err := ReadDaysDeploys(ctx, pool, settings, []time.Time{from}, false)
	if err != nil {
		t.Fatalf("ReadDaysDeploys: %v", err)
	}
	if day.Refused[0] != nil {
		t.Fatalf("ReadDaysDeploys refused the day: %s", day.Refused[0])
	}
	shipsOne(t, "ReadDaysDeploys", day.Deploys[0], nil)
}

// TestEachDaysEarlierPullRequestsAreBoundedByTheirOwnWindow: the read of several days' deploys
// (ReadDaysDeploys) reads, for each day, the deploy repository's pull requests merged before it
// whose stored deploy is one of the day's deploys (Deploys.Earlier), whenever they merged, every
// day's in one statement, and bounds each day's at maxPullRequestsPerWindow, the bound of one
// window's read, whatever the other days hold. Each of two days holds a deploy, runs 1 and 2. Run 1
// is the repository's first to succeed and is stored as the deploy of the bound's count of pull
// requests merged before the first day. Run 2 is stored as the deploy of #1, merged on the first
// day after run 1 was created, and of #2, merged before every one of run 1's, which run 1 does not
// hold. A pull request of another repository merged before the first day is in neither. At the
// bound, the first day's earlier rows are every one of run 1's, oldest merge first, and its deploy
// ships them all, the newest included; the second day's are #2 and #1, which its deploy ships, and
// none of run 1's, though they merged before it too. One pull request more stored as run 1's is
// past the bound, and the first day alone is refused: no row of its deploys answered, its apply
// runs not taken, and its refusal naming the pull requests its deploys shipped, merged before it,
// and the bound, while the second day is answered as before, although it leaves all but two of its
// share unused. A limit the days shared, twice the bound here, answered the first day one pull
// request more than a window's read holds, and with more still kept the oldest of both days'
// together, leaving out the newest, which the deploys ship; and a refusal of the whole read failed
// the second day with the first.
func TestEachDaysEarlierPullRequestsAreBoundedByTheirOwnWindow(t *testing.T) {
	pool, ctx := deliveryTestPool(t)
	days := []time.Time{time.Date(2024, 5, 10, 0, 0, 0, 0, time.UTC), time.Date(2024, 5, 11, 0, 0, 0, 0, time.UTC)}
	settings := DeliverySettings{DeployRepo: waitingRepo, ProductionJobNames: []string{waitingJob}, ProductionApplyStepName: new(waitingStep)}
	var runs []waitingRun
	for i, day := range days {
		runs = append(runs, waitingRun{
			id: int64(i + 1), branch: "main", head: day.Add(30 * time.Minute), created: new(day.Add(time.Hour)),
			started: day.Add(time.Hour), done: day.Add(2 * time.Hour), result: DeliveryJobConclusionSuccess,
		})
	}
	seedWaitingHistory(t, ctx, pool, runs, []waitingPR{
		{waitingRepo, 1, days[0].Add(3 * time.Hour)},
		{waitingRepo, 2, days[0].Add(-50 * time.Hour)},
		{"acme/other", 1, days[0].Add(-time.Hour)},
	})
	seedPullRequestsASecondApart(t, ctx, pool, waitingRepo, 1000, maxPullRequestsPerWindow, days[0].Add(-40*time.Hour))
	attributeLinearHistory(t, ctx, pool, waitingRepo, settings.Production())
	attributeToRun(t, ctx, pool, waitingRepo, 2, 2)
	firstWindow := fmt.Sprintf("[%s, %s)", time.Time{}.Format(time.RFC3339Nano), days[0].Format(time.RFC3339Nano))

	read, err := ReadDaysDeploys(ctx, pool, settings, days, true)
	if err != nil {
		t.Fatalf("ReadDaysDeploys with %d pull requests, the bound, shipped by the first day's deploy: %v", maxPullRequestsPerWindow, err)
	}
	first, second := read.Deploys[0].Earlier, read.Deploys[1].Earlier
	if len(first) != maxPullRequestsPerWindow || first[0].Number != 1001 || first[len(first)-1].Number != 1000+maxPullRequestsPerWindow {
		t.Fatalf("the first day's earlier pull requests number %d, want %s#1001 to #%d, every one its deploy shipped, oldest merge first", len(first), waitingRepo, 1000+maxPullRequestsPerWindow)
	}
	wantSecond := []string{waitingRepo + "#2", waitingRepo + "#1"}
	if got := pullRequestIDs(second); !slices.Equal(got, wantSecond) {
		t.Fatalf("the second day's earlier pull requests are %v, want %v: those its deploy shipped, whenever they merged, and none the first day's shipped", got, wantSecond)
	}
	shipped := func(day int) map[int64][]string {
		if _, err := read.Applies.Since(days[day]); err != nil {
			t.Fatalf("the apply runs of %s: %v", days[day].Format(time.DateOnly), err)
		}
		return shippedIDs(read.Deploys[day].ShippedBy(nil))
	}
	newest := fmt.Sprintf("%s#%d", waitingRepo, 1000+maxPullRequestsPerWindow)
	if got := shipped(0); len(got) != 1 || len(got[1]) != maxPullRequestsPerWindow || got[1][len(got[1])-1] != newest {
		t.Fatalf("the first day's deploy ships %d of its earlier pull requests, want run 1 to ship all %d, %s the last", len(got[1]), maxPullRequestsPerWindow, newest)
	}
	if got, want := shipped(1), map[int64][]string{2: wantSecond}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the second day's deploys ship %v, want %v", got, want)
	}

	seedPullRequestsASecondApart(t, ctx, pool, waitingRepo, 1000+maxPullRequestsPerWindow, 1, days[0].Add(-2*time.Second))
	attributeToRun(t, ctx, pool, waitingRepo, 1000+maxPullRequestsPerWindow+1, 1)
	read, err = ReadDaysDeploys(ctx, pool, settings, days, true)
	if err != nil {
		t.Fatalf("ReadDaysDeploys with %d pull requests shipped by the first day's deploy, past the bound of %d: %v, want the first day refused and the second answered",
			maxPullRequestsPerWindow+1, maxPullRequestsPerWindow, err)
	}
	refused := read.Refused[0]
	if refused == nil {
		t.Fatalf("ReadDaysDeploys answered %d earlier pull requests of the first day and refused none: its deploy shipped %d merged before it, past the bound of %d, and the share the second day leaves unused is not the first's",
			len(read.Deploys[0].Earlier), maxPullRequestsPerWindow+1, maxPullRequestsPerWindow)
	}
	if !refused.From.Equal(time.Time{}) || !refused.To.Equal(days[0]) || refused.Repo != waitingRepo || refused.Bound != maxPullRequestsPerWindow ||
		refused.Rows != RefusedEarlierPullRequests || !strings.Contains(refused.String(), firstWindow) ||
		!strings.Contains(refused.String(), strconv.Itoa(maxPullRequestsPerWindow)) || !strings.Contains(refused.String(), "shipped") {
		t.Fatalf("ReadDaysDeploys refused the first day as %q, want the pull requests of %s its deploys shipped, merged in %s, and the bound %d", refused, waitingRepo, firstWindow, maxPullRequestsPerWindow)
	}
	if !reflect.DeepEqual(read.Deploys[0], Deploys{}) {
		t.Fatalf("ReadDaysDeploys answered %d deploy runs and %d earlier pull requests of the refused first day, want none", len(read.Deploys[0].Started.Runs), len(read.Deploys[0].Earlier))
	}
	if _, err := read.Applies.Since(days[0]); err == nil {
		t.Fatal("the refused first day's apply runs can be taken, want them refused with the day")
	}
	if read.Refused[1] != nil {
		t.Fatalf("ReadDaysDeploys refused the second day too (%s), want it answered as before", read.Refused[1])
	}
	if got := pullRequestIDs(read.Deploys[1].Earlier); !slices.Equal(got, wantSecond) {
		t.Fatalf("beside the first day's refusal, the second day's earlier pull requests are %v, want %v", got, wantSecond)
	}
	if got, want := shipped(1), map[int64][]string{2: wantSecond}; !reflect.DeepEqual(got, want) {
		t.Fatalf("beside the first day's refusal, the second day's deploys ship %v, want %v", got, want)
	}
	t.Logf("past the bound: %s", refused)
}

// attributeToRun stores the deploy the timeline recorded of run (attributeLinearHistory records it)
// as the deploy of repo#number in pull_request_deploys, in place of any stored before: the answer
// the attribution step stores where that deploy's commit is the first to hold the merge, which a
// history with no commits to compare cannot show.
func attributeToRun(t *testing.T, ctx context.Context, pool *store.Pool, repo string, number int, run int64) {
	t.Helper()
	tag, err := pool.Exec(ctx, `insert into pull_request_deploys (repo, number, merge_sha, deploy_id)
		select lower($1), $2, $3, id from deploys where source = 'delivery_run' and run_id = $4
		on conflict (repo, number) do update set deploy_id = excluded.deploy_id`, repo, number, fmt.Sprintf("%040x", number), run)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("attribute %s#%d to the deploy of run %d: %d rows, %v", repo, number, run, tag.RowsAffected(), err)
	}
}

// pullRequestIDs is the id of each of prs, in order.
func pullRequestIDs(prs []DeliveryPullRequest) []string {
	ids := make([]string, len(prs))
	for i, pr := range prs {
		ids[i] = pr.Repo + "#" + strconv.Itoa(pr.Number)
	}
	return ids
}

// seedPullRequestsASecondApart writes count merged pull requests of repo in one statement, numbered
// from first+1 and merged a second apart from a second after after, each opened an hour before
// its merge. It first stops the trigger that logs each change, which takes a lock and writes a row
// for each of a row cap's fifty thousand rows: a test's database, its own, needs none logged.
func seedPullRequestsASecondApart(t *testing.T, ctx context.Context, pool *store.Pool, repo string, first, count int, after time.Time) {
	t.Helper()
	if _, err := pool.Exec(ctx, `alter table delivery_pull_requests disable trigger delivery_pull_requests_changed`); err != nil {
		t.Fatalf("stop logging the pull requests' changes: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		insert into delivery_pull_requests (repo, number, title, url, author, created_at, merged_at)
		select $1::text, $2::int + n, 'feat: a widget', 'https://github.com/' || $1::text || '/pull/' || ($2::int + n), 'octocat',
			merged - interval '1 hour', merged
		from generate_series(1, $3::int) n, lateral (select $4::timestamptz + n * interval '1 second' as merged) moment
	`, repo, first, count, after); err != nil {
		t.Fatalf("seed %d pull requests of %s: %v", count, repo, err)
	}
}

// seedWindowHistory replaces the stored runs, their jobs and the pull requests with a generated
// history of two weeks from base (TestAWindowsReadAnswersWhatItsTwoReadsAnswer says what it holds).
// Each job completes after its run was created, as GitHub's do (firstShipCompletion), and each
// production job at its own instant, since the SQL and the Go rule may break a tie apart only by
// a run id that no answer shows.
func seedWindowHistory(t *testing.T, ctx context.Context, pool *store.Pool, random *rand.Rand, base time.Time) {
	t.Helper()
	minutes := func(lo, hi int) time.Duration { return time.Duration(lo+random.IntN(hi-lo+1)) * time.Minute }
	success, failure := DeliveryJobConclusionSuccess, DeliveryJobConclusionFailure
	var runs []DeliveryRun
	var runJobs [][]DeliveryRunJob
	for i := range 30 + random.IntN(30) {
		id := int64(900 + i)
		created := base.Add(minutes(0, 14*24*60))
		started := created.Add(time.Duration(random.IntN(30)) * time.Second)
		run := DeliveryRun{
			Repo: waitingRepo, RunID: id, Kind: DeliveryRunKindDeploy, HeadSHA: fmt.Sprintf("%040d", id),
			HeadCommitAt: created.Add(-minutes(0, 60)), StartedAt: started, CreatedAt: &created,
			URL: fmt.Sprintf("https://github.com/acme/widgets/actions/runs/%d", id), HeadBranch: new("main"), Event: new("push"),
		}
		switch random.IntN(10) {
		case 0:
			run.HeadBranch = new("feature/x")
		case 1:
			run.StartedAt = created.Add(minutes(14, 54)) // a re-run
		case 2:
			run.CreatedAt = nil // stored before created_at, so read by its start
		}
		done := run.StartedAt.Add(minutes(5, 6*60) + time.Duration(i)*time.Millisecond)
		buildDone := run.StartedAt.Add(3 * time.Minute)
		jobs := []DeliveryRunJob{{Name: "build", StartedAt: &run.StartedAt, CompletedAt: &buildDone, Conclusion: &success}}
		production := DeliveryRunJob{Name: waitingJob, StartedAt: &run.StartedAt, CompletedAt: &done, ApplyStep: new(waitingStep)}
		switch draw := random.IntN(20); {
		case draw < 14:
			production.Conclusion, production.ApplyStepConclusion = &success, &success
		case draw < 17:
			production.Conclusion, production.ApplyStepConclusion = &failure, &failure
		case draw < 18:
			production.Conclusion, production.ApplyStepConclusion = new(DeliveryJobConclusionCancelled), new(DeliveryJobConclusionCancelled)
		default:
			production.Conclusion, production.ApplyStepConclusion = &success, new(DeliveryJobConclusionSkipped) // stood down
		}
		jobs = append(jobs, production)
		failed := *production.Conclusion == failure
		if random.IntN(10) < 3 {
			guardDone := done.Add(time.Minute)
			jobs = append(jobs, DeliveryRunJob{Name: []string{"test / unit", "deploy-verdict"}[random.IntN(2)], StartedAt: &run.StartedAt, CompletedAt: &guardDone, Conclusion: &failure})
			failed = true
		}
		conclusion := DeliveryRunConclusionSuccess
		if failed {
			conclusion = DeliveryRunConclusionFailure
		}
		run.Conclusion, run.CompletedAt = &conclusion, new(done.Add(2*time.Minute))
		for j := range jobs {
			jobs[j].Repo, jobs[j].RunID = waitingRepo, id
		}
		runs, runJobs = append(runs, run), append(runJobs, jobs)
	}
	var prs []waitingPR
	for i := range 30 + random.IntN(20) {
		repo := waitingRepo
		if random.IntN(8) == 0 {
			repo = "acme/other"
		}
		prs = append(prs, waitingPR{repo: repo, number: 600 + i, merged: base.Add(minutes(0, 14*24*60)).Truncate(time.Second)})
	}
	// seedWaitingHistory clears the tables and writes the pull requests. The runs are written
	// here, since a waitingRun gives each of its jobs the run's one conclusion and so cannot hold a
	// failed guard beside a successful production job.
	seedWaitingHistory(t, ctx, pool, nil, prs)
	for i, run := range runs {
		if err := UpsertRun(ctx, pool, run); err != nil {
			t.Fatalf("seed run %d: %v", run.RunID, err)
		}
		if err := UpsertRunJobs(ctx, pool, waitingRepo, run.RunID, runJobs[i], true); err != nil {
			t.Fatalf("seed run %d's jobs: %v", run.RunID, err)
		}
	}
}

// shippedIDs is ShippedBy's answer by pull request id, each deploy's in order.
func shippedIDs(shipped map[int64][]*DeliveryPullRequest) map[int64][]string {
	ids := make(map[int64][]string, len(shipped))
	for runID, prs := range shipped {
		for _, pr := range prs {
			ids[runID] = append(ids[runID], pr.Repo+"#"+strconv.Itoa(pr.Number))
		}
	}
	return ids
}
