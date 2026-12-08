package delivery

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// publishDelivery publishes one envelope of GitHub's delivery on topic, a new message each time:
// the same delivery seen again, as NATS's redelivery or Dispatch's redelivery sweep hands it back.
func publishDelivery(t *testing.T, natsClient *bus.Client, topic, delivery string, fields map[string]string) {
	t.Helper()
	payload, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	if err := natsClient.Publish(contracts.Envelope{
		EventID: id, Source: "github", SourceEventID: delivery, Topic: topic, Payload: string(payload),
		TraceID: id, IssuedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("publish %s: %v", topic, err)
	}
}

// appliedEffects is each effect stored for delivery, with its count.
func appliedEffects(t *testing.T, ctx context.Context, pool *store.Pool, delivery string) map[string]int {
	t.Helper()
	rows, err := pool.Query(ctx, `select effect, count(*) from applied_deliveries where delivery_id = $1 group by effect`, delivery)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	effects := map[string]int{}
	for rows.Next() {
		var effect string
		var n int
		if err := rows.Scan(&effect, &n); err != nil {
			t.Fatal(err)
		}
		effects[effect] = n
	}
	return effects
}

// count answers the one count statement reads.
func count(t *testing.T, ctx context.Context, pool *store.Pool, statement string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, statement, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
	return n
}

// deliveryGitHub is the GitHub of a merged pull request acme/widgets#42 whose title names issue,
// and of a deploy run 78 on main whose production job succeeded.
func deliveryGitHub(t *testing.T, issue string, run time.Time) *fakeGitHub {
	fake := newFakeGitHub(t)
	fake.handle("GET /repos/acme/widgets/pulls/42", func(w http.ResponseWriter, _ *http.Request) {
		mustEncode(t, w, map[string]any{
			"number": 42, "title": issue + ": a widget", "html_url": "https://github.com/acme/widgets/pull/42",
			"user": map[string]any{"login": "octocat"}, "labels": []any{map[string]any{"name": "non-task"}},
			"created_at": "2024-01-01T00:00:00Z", "merged_at": "2024-01-01T02:00:00Z",
			"merge_commit_sha": fmt.Sprintf("%040x", 4242), "additions": 10, "deletions": 2, "body": "",
			"head": map[string]any{"ref": "topic/widget"},
		})
	})
	fake.handle("GET /repos/acme/widgets/pulls/42/commits", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "2" {
			mustEncode(t, w, []any{})
			return
		}
		mustEncode(t, w, []any{map[string]any{"commit": map[string]any{"message": "feat: a widget", "author": map[string]any{"date": "2024-01-01T00:00:00Z"}}}})
	})
	stamp := run.UTC().Format(time.RFC3339)
	fake.handle("GET /repos/acme/widgets/actions/runs/{run_id}", func(w http.ResponseWriter, r *http.Request) {
		id, _ := strconv.ParseInt(r.PathValue("run_id"), 10, 64)
		mustEncode(t, w, map[string]any{
			"id": id, "head_sha": fmt.Sprintf("%040x", id), "status": "completed", "conclusion": "success",
			"html_url": fmt.Sprintf("https://github.com/acme/widgets/actions/runs/%d", id), "head_branch": "main", "event": "push",
			"created_at": stamp, "run_started_at": stamp, "updated_at": stamp,
			"head_commit": map[string]any{"id": fmt.Sprintf("%040x", id), "message": "chore: a commit", "timestamp": stamp},
		})
	})
	fake.handle("GET /repos/acme/widgets/actions/runs/{run_id}/jobs", func(w http.ResponseWriter, _ *http.Request) {
		mustEncode(t, w, map[string]any{"total_count": 1, "jobs": []any{map[string]any{
			"name": "widgets-release / widgets-release", "status": "completed", "conclusion": "success",
			"started_at": stamp, "completed_at": run.Add(time.Hour).UTC().Format(time.RFC3339),
		}}})
	})
	return fake
}

// TestADeliverySeenAgainWritesNoSecondEffect: a merged pull request's delivery and a deploy run's
// delivery, each handed to the intake twice, write each effect once: the pull request's head row
// and its attribution event, its delivery row, its issue.deployed, the deploys recorded after it,
// the run and its jobs. The second hand-over of a delivery writes nothing: the pull request's row
// keeps the time of its first write.
func TestADeliverySeenAgainWritesNoSecondEffect(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	settings := seedDeliverySettings(t, ctx, pool)
	issue := seedHeadIssue(t, ctx, pool, 950)
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	// A deploy the delivery timeline recorded before, which a stored attribution names as the one
	// that shipped #42, and a production run it has not recorded yet.
	seedDeployRun(t, ctx, pool, 76, base.Add(3*time.Hour), base.Add(4*time.Hour), DeliveryJobConclusionSuccess)
	if _, err := RecordProductionDeploys(ctx, pool, settings); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `insert into pull_request_deploys (repo, number, merge_sha, deploy_id)
		select 'acme/widgets', 42, $1, id from deploys where run_id = 76`, fmt.Sprintf("%040x", 4242)); err != nil {
		t.Fatal(err)
	}
	seedDeployRun(t, ctx, pool, 77, base.Add(5*time.Hour), base.Add(6*time.Hour), DeliveryJobConclusionSuccess)

	fake := deliveryGitHub(t, issue, base.Add(7*time.Hour))
	natsClient := intakeTestClient(t)
	intake := newIntake(tuningFor(t), natsClient, pool, deliveryTestLeases(t, pool), fake.newTestClient(), events.NewBroker(), loadedSettingsCache(t, ctx, pool), unrenamed())
	startIntake(t, intake)
	awaitBoundDurable(t, natsClient)

	merge := map[string]string{
		"kind": "pr", "action": "closed", "merged": "true", "repo": "acme/widgets", "number": "42",
		"title": issue + ": a widget", "author": "octocat", "url": "https://github.com/acme/widgets/pull/42",
		"head_repo": "acme/widgets", "head_ref": "topic/widget", "base_ref": "main",
		"head_sha": fmt.Sprintf("%040x", 4241), "merge_commit_sha": fmt.Sprintf("%040x", 4242),
		"updated_at": "2024-01-01T02:00:00Z", "merged_at": "2024-01-01T02:00:00Z",
	}
	run := map[string]string{
		"kind": "workflow", "action": "completed", "repo": "acme/widgets", "path": settings.DeployWorkflowPath, "run_id": "78",
	}
	prTopic := contracts.GithubResourceSubject("acme", "widgets", "pr", "42")
	runTopic := contracts.GithubWorkflowSubject("acme", "widgets", pathBaseForTest(settings.DeployWorkflowPath), "completed")

	// The run's delivery follows the pull request's, so each records a deploy of its own: the
	// pull request's records run 77, and the run's records run 78. A record that finds no deploy
	// to write writes nothing and leaves no marker.
	publishDelivery(t, natsClient, prTopic, "delivery-pr", merge)
	awaitAcknowledged(t, natsClient)
	publishDelivery(t, natsClient, runTopic, "delivery-run", run)
	awaitAcknowledged(t, natsClient)
	var written time.Time
	if err := pool.QueryRow(ctx, `select updated_at from delivery_pull_requests where repo = 'acme/widgets' and number = 42`).Scan(&written); err != nil {
		t.Fatalf("the merged pull request's row was not written: %v", err)
	}
	firstPR, firstRun := appliedEffects(t, ctx, pool, "delivery-pr"), appliedEffects(t, ctx, pool, "delivery-run")

	publishDelivery(t, natsClient, prTopic, "delivery-pr", merge)
	awaitAcknowledged(t, natsClient)
	publishDelivery(t, natsClient, runTopic, "delivery-run", run)
	awaitAcknowledged(t, natsClient)

	wantPR := map[string]int{
		effectPullRequestHead: 1, effectAttribution: 1, effectPullRequest: 1,
		effectDeployedEvent + " acme/widgets#42": 1, effectDeployRecorded: 1,
	}
	wantRun := map[string]int{effectRun: 1, effectRunJobs: 1, effectDeployRecorded: 1}
	for _, check := range []struct {
		delivery    string
		first, want map[string]int
	}{{"delivery-pr", firstPR, wantPR}, {"delivery-run", firstRun, wantRun}} {
		got := appliedEffects(t, ctx, pool, check.delivery)
		if fmt.Sprint(got) != fmt.Sprint(check.want) || fmt.Sprint(check.first) != fmt.Sprint(check.want) {
			t.Errorf("%s applied %v the first time and holds %v after the second, want %v once", check.delivery, check.first, got, check.want)
		}
	}
	var again time.Time
	if err := pool.QueryRow(ctx, `select updated_at from delivery_pull_requests where repo = 'acme/widgets' and number = 42`).Scan(&again); err != nil || !again.Equal(written) {
		t.Errorf("the pull request's row was written at %s and again at %s, %v: want the second hand-over to write nothing", written, again, err)
	}
	for _, effect := range []struct {
		what      string
		statement string
		args      []any
	}{
		{"pull request rows", `select count(*) from delivery_pull_requests where repo = 'acme/widgets' and number = 42`, nil},
		{"head rows", `select count(*) from pull_request_heads where repo = 'acme/widgets' and number = 42`, nil},
		{"run rows", `select count(*) from delivery_runs where repo = 'acme/widgets' and run_id = 78`, nil},
		{"attribution events", `select count(*) from events where issue_key = $1 and type = $2`, []any{issue, AttributionEventType}},
		{"issue.deployed events", `select count(*) from events where issue_key = $1 and type = $2`, []any{issue, DeployedEventType}},
		{"deploys of run 77", `select count(*) from deploys where run_id = 77`, nil},
		{"deploys of run 78", `select count(*) from deploys where run_id = 78`, nil},
	} {
		if got := count(t, ctx, pool, effect.statement, effect.args...); got != 1 {
			t.Errorf("%d %s, want 1", got, effect.what)
		}
	}
}

// TestAFailedApplyLeavesNoMarkerAndIsAppliedAgain: a delivery whose head write fails, its merge's
// branch seed among it, records no effect, and the same delivery handed back once the store can
// take the write writes the head row and records the effect.
func TestAFailedApplyLeavesNoMarkerAndIsAppliedAgain(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	seedDeliverySettings(t, ctx, pool)
	issue := seedHeadIssue(t, ctx, pool, 951)
	fake := deliveryGitHub(t, issue, time.Date(2024, 1, 1, 7, 0, 0, 0, time.UTC))
	intake := newIntake(tuningFor(t), intakeTestClient(t), pool, deliveryTestLeases(t, pool), fake.newTestClient(), events.NewBroker(), loadedSettingsCache(t, ctx, pool), unrenamed())
	payload, err := json.Marshal(map[string]string{
		"kind": "pr", "action": "closed", "merged": "true", "repo": "acme/widgets", "number": "42",
		"title": issue + ": a widget", "author": "octocat", "url": "https://github.com/acme/widgets/pull/42",
		"head_repo": "acme/widgets", "head_ref": "topic/widget", "base_ref": "main",
		"head_sha": fmt.Sprintf("%040x", 4241), "merge_commit_sha": fmt.Sprintf("%040x", 4242),
		"updated_at": "2024-01-01T02:00:00Z", "merged_at": "2024-01-01T02:00:00Z",
	})
	if err != nil {
		t.Fatal(err)
	}

	restore := withoutBranchCommits(t, ctx, pool)
	if _, err := intake.route(ctx, nil, &contracts.Envelope{SourceEventID: "delivery-failed", Payload: string(payload)}); err == nil {
		t.Fatal("the head write succeeded with no branch_commits table to seed")
	}
	if effects := appliedEffects(t, ctx, pool, "delivery-failed"); len(effects) != 0 {
		t.Fatalf("a failed apply recorded the effects %v", effects)
	}
	if heads := count(t, ctx, pool, `select count(*) from pull_request_heads where number = 42`); heads != 0 {
		t.Fatalf("a failed apply stored %d head rows", heads)
	}
	restore()

	if _, err := intake.route(ctx, nil, &contracts.Envelope{SourceEventID: "delivery-failed", Payload: string(payload)}); err != nil {
		t.Fatalf("the delivery handed back: %v", err)
	}
	if effects := appliedEffects(t, ctx, pool, "delivery-failed"); effects[effectPullRequestHead] != 1 {
		t.Fatalf("the delivery handed back recorded %v, want its head written once", effects)
	}
	if heads := count(t, ctx, pool, `select count(*) from pull_request_heads where number = 42`); heads != 1 {
		t.Fatalf("the delivery handed back stored %d head rows, want 1", heads)
	}
}

// TestTheAppliedDeliveriesOlderThanSevenDaysArePruned: the reconcile's prune deletes the records of
// effects applied more than AppliedDeliveriesKept ago and keeps the rest.
func TestTheAppliedDeliveriesOlderThanSevenDaysArePruned(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	now := time.Now()
	for _, applied := range []struct {
		delivery string
		at       time.Time
	}{{"old", now.Add(-AppliedDeliveriesKept - time.Hour)}, {"recent", now.Add(-AppliedDeliveriesKept + time.Hour)}} {
		if _, err := pool.Exec(ctx, `insert into applied_deliveries (delivery_id, effect, applied_at) values ($1, $2, $3)`,
			applied.delivery, effectRun, applied.at); err != nil {
			t.Fatal(err)
		}
	}
	pruned, err := PruneAppliedDeliveries(ctx, pool, now.Add(-AppliedDeliveriesKept))
	if err != nil || pruned != 1 {
		t.Fatalf("the prune deleted %d records, %v: want the one older than %s", pruned, err, AppliedDeliveriesKept)
	}
	if left := appliedEffects(t, ctx, pool, "recent"); left[effectRun] != 1 {
		t.Fatalf("the recent record is gone: %v", left)
	}
}
