package api

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// attributedHistory is a delivery history of two repositories whose stored attribution
// (pull_request_deploys) no time rule gives:
//
//   - acme/widgets, the deploy repository, has two production deploys, runs 501 (done at merged+2h)
//     and 502 (done at merged+4h). #1 is attributed to 502, although 501 is the first deploy
//     created after its merge. #3, merged ten minutes later, is attributed to no deploy.
//   - acme/legion has a deploy from the route at merged+5h, with no run. #2 is attributed to it,
//     and #4 to none.
//   - acme/other has no deploy: its #5 is not tracked.
//
// Each of acme/widgets and acme/legion also has a deploy from the route at merged-1h that ships
// nothing (recordDeployBefore), so #1 and #2 merged after their repository's first deploy and
// count their lead times.
type attributedHistory struct {
	merged time.Time
	legion model.Deploy
}

func seedAttributedHistory(t *testing.T, ctx context.Context, pool *store.Pool) attributedHistory {
	t.Helper()
	settings := delivery.DeliverySettings{
		DeployRepo: "acme/widgets", DeployWorkflowPath: ".github/workflows/deploy.yml",
		ProductionJobNames: []string{"release / release"}, PRChecksWorkflowPath: ".github/workflows/pr-checks.yml",
		PopulationAuthors: []string{"octocat"},
	}
	if _, err := delivery.PutSettings(ctx, pool, settings, model.Actor{Kind: "system", ID: "test"}); err != nil {
		t.Fatalf("seed settings: %v", err)
	}
	merged := time.Date(2024, 5, 1, 10, 0, 0, 0, time.UTC)
	success, jobSuccess := delivery.DeliveryRunConclusionSuccess, delivery.DeliveryJobConclusionSuccess
	for _, run := range []struct {
		id            int64
		created, done time.Time
	}{{501, merged.Add(time.Hour), merged.Add(2 * time.Hour)}, {502, merged.Add(3 * time.Hour), merged.Add(4 * time.Hour)}} {
		if err := delivery.UpsertRun(ctx, pool, delivery.DeliveryRun{
			Repo: "acme/widgets", RunID: run.id, Kind: delivery.DeliveryRunKindDeploy, HeadSHA: fmt.Sprintf("%040x", run.id),
			HeadCommitAt: run.created, CreatedAt: new(run.created), StartedAt: run.created, CompletedAt: new(run.done), Conclusion: &success,
			URL: "https://github.com/acme/widgets/actions/runs/" + strconv.FormatInt(run.id, 10), HeadBranch: new("main"), Event: new("push"),
		}); err != nil {
			t.Fatalf("seed run %d: %v", run.id, err)
		}
		if err := delivery.UpsertRunJobs(ctx, pool, "acme/widgets", run.id, []delivery.DeliveryRunJob{{
			Repo: "acme/widgets", RunID: run.id, Name: "release / release", StartedAt: new(run.created), CompletedAt: new(run.done), Conclusion: &jobSuccess,
		}}, true); err != nil {
			t.Fatalf("seed the jobs of run %d: %v", run.id, err)
		}
	}
	if recorded, err := delivery.RecordProductionDeploys(ctx, pool, settings); err != nil || recorded != 2 {
		t.Fatalf("record the production deploys: %d, %v, want 2", recorded, err)
	}
	legion, created, err := delivery.RecordDeploy(ctx, pool, model.Deploy{
		Repo: "acme/legion", Program: "legion", Commit: fmt.Sprintf("%040x", 0x1e), DeployedAt: merged.Add(5 * time.Hour),
		Source: "route", RecordedBy: model.Actor{Kind: "user", ID: "alice"},
	})
	if err != nil || !created {
		t.Fatalf("record the deploy of acme/legion: %v, created %t", err, created)
	}
	for _, pr := range []struct {
		repo   string
		number int
		merged time.Time
	}{
		{"acme/widgets", 1, merged}, {"acme/legion", 2, merged},
		{"acme/widgets", 3, merged.Add(10 * time.Minute)}, {"acme/legion", 4, merged}, {"acme/other", 5, merged},
	} {
		created := pr.merged.Add(-time.Hour)
		if err := delivery.UpsertPullRequest(ctx, pool, delivery.DeliveryPullRequest{
			Repo: pr.repo, Number: pr.number, Title: "feat: change " + strconv.Itoa(pr.number), Author: "octocat",
			URL: "https://github.com/" + pr.repo + "/pull/" + strconv.Itoa(pr.number), CreatedAt: &created, MergedAt: new(pr.merged),
			MergeCommitSHA: new(fmt.Sprintf("%040x", 1000+pr.number)),
		}); err != nil {
			t.Fatalf("seed %s#%d: %v", pr.repo, pr.number, err)
		}
	}
	for _, attributed := range []struct {
		repo   string
		number int
		deploy string
	}{
		{"acme/widgets", 1, `select id from deploys where run_id = 502`},
		{"acme/legion", 2, `select id from deploys where repo = 'acme/legion'`},
	} {
		if _, err := pool.Exec(ctx, `insert into pull_request_deploys (repo, number, merge_sha, deploy_id) values ($1, $2, $3, (`+attributed.deploy+`))`,
			attributed.repo, attributed.number, fmt.Sprintf("%040x", 1000+attributed.number)); err != nil {
			t.Fatalf("attribute %s#%d: %v", attributed.repo, attributed.number, err)
		}
	}
	recordDeployBefore(t, pool, "acme/widgets", merged.Add(-time.Hour))
	recordDeployBefore(t, pool, "acme/legion", merged.Add(-time.Hour))
	return attributedHistory{merged: merged, legion: legion}
}

// recordDeployBefore records a deploy of repo from the route at deployedAt, before the merge of a
// test's pull request, which ships nothing: a pull request merged before its repository's first
// recorded deploy is shipped all the same but counts no lead time, since Dispatch has no record of
// the deploy that shipped it first, so a test that reads a pull request's lead time gives its
// repository a deploy before the merge.
func recordDeployBefore(t *testing.T, pool *store.Pool, repo string, deployedAt time.Time) {
	t.Helper()
	if _, created, err := delivery.RecordDeploy(t.Context(), pool, model.Deploy{
		Repo: repo, Program: "earlier", Commit: fmt.Sprintf("%040x", 0xea), DeployedAt: deployedAt,
		Source: "route", RecordedBy: model.Actor{Kind: "user", ID: "alice"},
	}); err != nil || !created {
		t.Fatalf("record a deploy of %s at %s: %v, created %t", repo, deployedAt.Format(time.RFC3339), err, created)
	}
}

// window is the query of [from, to) with the facets given.
func (h attributedHistory) window(from, to time.Duration, facets ...string) string {
	query := url.Values{"from": {h.merged.Add(from).Format(time.RFC3339)}, "to": {h.merged.Add(to).Format(time.RFC3339)}}
	for i := 0; i+1 < len(facets); i += 2 {
		query.Set(facets[i], facets[i+1])
	}
	return query.Encode()
}

// TestTheDeliveryViewMarksAPullRequestOfEitherRepositoryDeployed: the delivery view marks a pull
// request deployed by the deploy its stored attribution names, in the deploy repository and in a
// repository whose deploys come from the route alike, with that deploy's run (none for a deploy
// with no run) and time. A pull request attributed to no deploy of a repository that has deploys
// waits, and one of a repository with no deploy is not tracked.
func TestTheDeliveryViewMarksAPullRequestOfEitherRepositoryDeployed(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	history := seedAttributedHistory(t, t.Context(), database.Pool)
	body := getDeliveryTimeline(t, handler, history.window(-time.Hour, 6*time.Hour))
	byID := map[string]delivery.DeliveryPRView{}
	for _, pr := range body.PRs {
		byID[pr.ID] = pr
	}
	for _, want := range []struct {
		id         string
		status     delivery.DeployedStatus
		run        *int64
		deployedAt *time.Time
	}{
		{"acme/widgets#1", delivery.DeployedStatusDeployed, new(int64(502)), new(history.merged.Add(4 * time.Hour))},
		{"acme/legion#2", delivery.DeployedStatusDeployed, nil, new(history.legion.DeployedAt)},
		{"acme/widgets#3", delivery.DeployedStatusWaiting, nil, nil},
		{"acme/legion#4", delivery.DeployedStatusWaiting, nil, nil},
		{"acme/other#5", delivery.DeployedStatusNotTracked, nil, nil},
	} {
		got, ok := byID[want.id]
		if !ok {
			t.Errorf("%s is not in the view: %v", want.id, deliveryPRIDs(body.PRs))
			continue
		}
		if got.DeployedStatus != want.status || !sameInt64(got.DeployRun, want.run) || !sameTime(got.DeployedAt, want.deployedAt) {
			t.Errorf("%s: status %s, run %v, deployed at %v; want %s, run %v, deployed at %v", want.id,
				got.DeployedStatus, showInt64(got.DeployRun), showTime(got.DeployedAt), want.status, showInt64(want.run), showTime(want.deployedAt))
		}
	}
}

// TestEachReaderOfADeployReadsTheStoredAttribution: each reader of a pull request's deploy reads
// the stored attribution, where a time rule would answer run 501 for acme/widgets#1 and nothing
// for acme/legion#2: the deploy runs' shipped pull requests, the deploys with pull requests, the
// merge-to-production lead time of each repository, and the waiting line at a moment between the
// two deploys of acme/widgets.
func TestEachReaderOfADeployReadsTheStoredAttribution(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	history := seedAttributedHistory(t, t.Context(), database.Pool)

	body := getDeliveryTimeline(t, handler, history.window(-time.Hour, 6*time.Hour))
	shipped := map[int64][]string{}
	for _, run := range body.Runs {
		for _, pr := range run.PRs {
			shipped[run.ID] = append(shipped[run.ID], pr.ID)
		}
	}
	if len(shipped) != 1 || !slices.Equal(shipped[502], []string{"acme/widgets#1"}) {
		t.Errorf("the deploy runs ship %v, want run 502 to ship acme/widgets#1 alone", shipped)
	}

	widgets := getDeliveryMeasures(t, handler, history.window(-time.Hour, 6*time.Hour, "repo", "acme/widgets")).Measures
	if got := widgets.DeployFrequency.DeploysWithPRs; got != 1 {
		t.Errorf("acme/widgets has %d deploys with pull requests, want 1 (run 502)", got)
	}
	if got := widgets.LeadTime.MergeToProduction.MaxMinutes; got == nil || *got != 240 {
		t.Errorf("acme/widgets's longest merge to production is %v minutes, want 240 (run 502's deploy)", showFloat(got))
	}
	legion := getDeliveryMeasures(t, handler, history.window(-time.Hour, 6*time.Hour, "repo", "acme/legion")).Measures
	if got := legion.LeadTime.MergeToProduction.MaxMinutes; got == nil || *got != 300 {
		t.Errorf("acme/legion's longest merge to production is %v minutes, want 300 (its route deploy)", showFloat(got))
	}

	waiting := getDeliveryTimeline(t, handler, history.window(150*time.Minute, 6*time.Hour)).Waiting
	want := []delivery.DeliveryWaitingPRView{
		{MergedAt: history.merged, DeployedAt: new(history.merged.Add(4 * time.Hour))},
		{MergedAt: history.merged.Add(10 * time.Minute)},
	}
	if len(waiting) != len(want) {
		t.Fatalf("the waiting line at merged+150m holds %+v, want %+v", waiting, want)
	}
	for i := range want {
		if !waiting[i].MergedAt.Equal(want[i].MergedAt) || !sameTime(waiting[i].DeployedAt, want[i].DeployedAt) {
			t.Errorf("the waiting line at merged+150m holds %+v, want %+v", waiting, want)
		}
	}
}

// TestTheDeliveryViewSendsLeadTimedFalseForAPullRequestMergedBeforeTheFirstDeploy: through GET
// /api/v1/delivery/timeline and GET /api/v2/delivery/timeline alike, each pull request carries
// lead_timed, its stored deploy's PullRequestDeploy.LeadTimed. acme/widgets#6, merged an hour
// before its repository's first recorded deploy and attributed to that deploy, reads deployed
// and lead_timed false; acme/widgets#1, merged after it, lead_timed true; and acme/widgets#3,
// which has no deploy, lead_timed false. Each is read off the answer's JSON, so a member the
// server left out fails rather than reading as false.
func TestTheDeliveryViewSendsLeadTimedFalseForAPullRequestMergedBeforeTheFirstDeploy(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	history := seedAttributedHistory(t, t.Context(), database.Pool)
	early, sha := history.merged.Add(-2*time.Hour), fmt.Sprintf("%040x", 1006)
	if err := delivery.UpsertPullRequest(t.Context(), database.Pool, delivery.DeliveryPullRequest{
		Repo: "acme/widgets", Number: 6, Title: "feat: change 6", Author: "octocat",
		URL: "https://github.com/acme/widgets/pull/6", CreatedAt: new(early.Add(-time.Hour)), MergedAt: &early,
		MergeCommitSHA: &sha,
	}); err != nil {
		t.Fatalf("seed acme/widgets#6: %v", err)
	}
	// The first deploy of acme/widgets is recordDeployBefore's, at merged-1h.
	if _, err := database.Pool.Exec(t.Context(), `insert into pull_request_deploys (repo, number, merge_sha, deploy_id)
		values ('acme/widgets', 6, $1, (select id from deploys where repo = 'acme/widgets' and program = 'earlier'))`, sha); err != nil {
		t.Fatalf("attribute acme/widgets#6: %v", err)
	}

	query := history.window(-3*time.Hour, 6*time.Hour)
	for _, version := range []string{"v1", "v2"} {
		target := "/api/" + version + "/delivery/timeline?" + query
		response := dispatchRequest(t, handler, http.MethodGet, target, nil, "alice")
		if response.Code != http.StatusOK {
			t.Fatalf("GET %s: status = %d, body = %s", target, response.Code, response.Body.String())
		}
		var body struct {
			PRs []map[string]any `json:"prs"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode GET %s: %v, body = %s", target, err, response.Body.String())
		}
		byID := map[string]map[string]any{}
		for _, pr := range body.PRs {
			id, _ := pr["id"].(string)
			byID[id] = pr
		}
		for _, want := range []struct {
			id        string
			status    delivery.DeployedStatus
			leadTimed bool
		}{
			{"acme/widgets#6", delivery.DeployedStatusDeployed, false},
			{"acme/widgets#1", delivery.DeployedStatusDeployed, true},
			{"acme/widgets#3", delivery.DeployedStatusWaiting, false},
		} {
			pr, listed := byID[want.id]
			if !listed {
				t.Errorf("GET %s lists no %s: %v", target, want.id, slices.Sorted(maps.Keys(byID)))
				continue
			}
			if pr["deployed_status"] != string(want.status) || pr["lead_timed"] != want.leadTimed {
				t.Errorf("GET %s: %s has deployed_status %v and lead_timed %#v, want %s and %t",
					target, want.id, pr["deployed_status"], pr["lead_timed"], want.status, want.leadTimed)
			}
		}
	}
}

func sameInt64(a, b *int64) bool { return (a == nil) == (b == nil) && (a == nil || *a == *b) }

func sameTime(a, b *time.Time) bool { return (a == nil) == (b == nil) && (a == nil || a.Equal(*b)) }

func showInt64(v *int64) string {
	if v == nil {
		return "none"
	}
	return strconv.FormatInt(*v, 10)
}

func showTime(v *time.Time) string {
	if v == nil {
		return "none"
	}
	return v.Format(time.RFC3339)
}

func showFloat(v *float64) string {
	if v == nil {
		return "none"
	}
	return strconv.FormatFloat(*v, 'f', -1, 64)
}
