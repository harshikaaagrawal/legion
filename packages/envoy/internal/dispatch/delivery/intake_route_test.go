package delivery

// What the intake does with each envelope it is handed: which kinds it records, writes and
// fetches for, which it acknowledges and nothing else, and which it logs as malformed.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/cistore"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/testwait"
)

func TestIntakeDedupesAMergedPullRequestEnvelope(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	settings := seedDeliverySettings(t, ctx, pool)

	fake := newFakeGitHub(t)
	fake.handle("GET /repos/acme/widgets/pulls/42", func(w http.ResponseWriter, r *http.Request) {
		mustEncode(t, w, map[string]any{
			"number": 42, "title": "feat: a widget", "html_url": "https://github.com/acme/widgets/pull/42",
			"user": map[string]any{"login": "octocat"}, "labels": []any{map[string]any{"name": "non-task"}},
			"created_at": "2024-01-01T00:00:00Z", "merged_at": "2024-01-01T02:00:00Z",
			"merge_commit_sha": "abc123", "additions": 10, "deletions": 2, "body": "",
		})
	})
	fake.handle("GET /repos/acme/widgets/pulls/42/commits", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "2" {
			mustEncode(t, w, []any{})
			return
		}
		mustEncode(t, w, []any{
			map[string]any{"commit": map[string]any{"message": "feat: a widget\n\nOmp-Session: 01a1-test-session", "author": map[string]any{"date": "2024-01-01T00:00:00Z"}}},
		})
	})
	client := fake.newTestClient()

	natsClient := intakeTestClient(t)

	intake := newIntake(tuningFor(t), natsClient, pool, deliveryTestLeases(t, pool), client, events.NewBroker(), loadedSettingsCache(t, ctx, pool), unrenamed())
	startIntake(t, intake)
	// The durable's first bind starts at the stream's next message, so the envelopes go out once
	// it is bound.
	awaitBoundDurable(t, natsClient)

	envelopeFields := map[string]string{
		"kind": "pr", "action": "closed", "repo": "acme/widgets", "number": "42",
		"title": "feat: a widget", "author": "octocat", "url": "https://github.com/acme/widgets/pull/42",
		"merged": "true", "merge_commit_sha": "abc123", "updated_at": "2024-01-01T02:00:00Z",
	}
	// Publish the same merged-PR envelope twice: the second publish simulates a NATS redelivery
	// or an overlapping reconcile pass re-observing the same merge. Both must land through the
	// same upsert, so the result is one row, not two or an error.
	publishPullRequestEnvelope(t, natsClient, "acme", "widgets", 42, envelopeFields)
	publishPullRequestEnvelope(t, natsClient, "acme", "widgets", 42, envelopeFields)

	// deliver writes, and records the event's time, before it acknowledges a message, so once both
	// envelopes are acknowledged what each caused is in place: the count read then holds the
	// second envelope's upsert as well as the first's.
	awaitAcknowledged(t, natsClient)
	var count int
	if err := pool.QueryRow(ctx, "select count(*) from delivery_pull_requests where repo = $1 and number = $2", "acme/widgets", 42).Scan(&count); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if count != 1 {
		t.Fatalf("delivery_pull_requests row count for acme/widgets#42 = %d, want exactly 1 (two envelopes for the same merge must dedupe through the shared upsert)", count)
	}

	pr, err := ScanPullRequest(pool.QueryRow(ctx, `select `+PullRequestColumns+` from delivery_pull_requests where repo = $1 and number = $2`, "acme/widgets", 42))
	if err != nil {
		t.Fatalf("scan pull request: %v", err)
	}
	if pr.Partial {
		t.Error("pr.Partial = true, want false (the completing fetch succeeded)")
	}
	if pr.Additions == nil || *pr.Additions != 10 {
		t.Errorf("pr.Additions = %v, want 10", pr.Additions)
	}
	if len(pr.Sessions) != 1 || pr.Sessions[0] != "01a1-test-session" {
		t.Errorf("pr.Sessions = %v, want [01a1-test-session]", pr.Sessions)
	}

	// deliver records the event's time once the handler that stored the row has returned
	// (intake.go deliver), and before it acknowledges, so the acknowledgement waited for above has
	// it in place.
	got, err := GetSettings(ctx, pool)
	if err != nil || got.LastEventAt == nil {
		t.Errorf("settings.LastEventAt not recorded after intake processed an event: %+v, %v", got, err)
	}
	_ = settings
}

// TestIntakeAcksAKindItDoesNotRecordWithoutLoggingOrWriting: the durable is handed every GitHub
// notification on the bus (githubIntakeSubject), CI settlements and comments among them. A CI
// settlement's payload carries arrays (cistore.Summary), which no handler here reads. It and a
// comment are acknowledged with no ERROR line, no GitHub call and no database write, the freshness
// row's last_event_at included.
func TestIntakeAcksAKindItDoesNotRecordWithoutLoggingOrWriting(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	seedDeliverySettings(t, ctx, pool)
	logs := captureIntakeLogs(t)
	fake := newFakeGitHub(t)
	natsClient := intakeTestClient(t)
	startIntake(t, newIntake(tuningFor(t), natsClient, pool, deliveryTestLeases(t, pool), fake.newTestClient(), events.NewBroker(), loadedSettingsCache(t, ctx, pool), unrenamed()))
	awaitBoundDurable(t, natsClient)

	checks, err := json.Marshal(cistore.Summary{
		Kind: "checks", Repo: "acme/widgets", Number: "7", SHA: "abc123",
		CheckRuns:  []cistore.CheckRunRef{{Name: "test", ID: 11}},
		Generation: 3, Snapshot: "snapshot",
		Passed: cistore.StatusGroup{Count: 1, Checks: []string{"test"}},
		Failed: cistore.StatusGroup{Checks: []string{}}, Running: cistore.StatusGroup{Checks: []string{}},
		Queued: cistore.StatusGroup{Checks: []string{}}, Cancelled: cistore.StatusGroup{Checks: []string{}},
		Skipped: cistore.StatusGroup{Checks: []string{}}, FailingChecks: []cistore.FailingCheck{},
	})
	if err != nil {
		t.Fatalf("encode the checks settlement: %v", err)
	}
	publishGitHubEnvelope(t, natsClient, contracts.GithubSubject("acme", "widgets", "pr.7.checks"), string(checks))
	publishGitHubEnvelope(t, natsClient, contracts.GithubSubject("acme", "widgets", "pr.7.comment"),
		`{"kind":"comment","action":"created","repo":"acme/widgets","number":"7","author":"octocat"}`)
	awaitAcknowledged(t, natsClient)

	for _, record := range logs() {
		if record["level"] == "ERROR" && strings.HasPrefix(fmt.Sprint(record["msg"]), "dispatch delivery:") {
			t.Errorf("intake logged an ERROR for a kind it does not record: %v", record)
		}
	}
	settings, err := GetSettings(ctx, pool)
	if err != nil {
		t.Fatalf("read settings: %v", err)
	}
	if settings.LastEventAt != nil {
		t.Errorf("last_event_at = %v, want null: a kind intake does not record writes nothing", *settings.LastEventAt)
	}
	var prs int
	if err := pool.QueryRow(ctx, "select count(*) from delivery_pull_requests").Scan(&prs); err != nil {
		t.Fatalf("count pull requests: %v", err)
	}
	if runs := countRuns(t, ctx, pool); prs != 0 || runs != 0 {
		t.Errorf("stored %d pull requests and %d runs, want none", prs, runs)
	}
	if mints := fake.tokenMints.Load(); mints != 0 {
		t.Errorf("minted %d installation tokens, want none: a kind intake does not record calls no GitHub", mints)
	}
}

// TestIntakeAcksAnEnvelopeWithNoPayloadSilently: a GitHub-subject envelope with no payload, which
// the listener no longer publishes for any webhook (GithubEnvelopes publishes nothing for an event it
// does not normalize) but a caller of its publish route still can, on
// notifications.github.unknown.unknown.comment here. It carries no kind, so it is no kind intake
// records: acknowledged with no ERROR line, no GitHub call and no write.
func TestIntakeAcksAnEnvelopeWithNoPayloadSilently(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	seedDeliverySettings(t, ctx, pool)
	logs := captureIntakeLogs(t)
	fake := newFakeGitHub(t)
	natsClient := intakeTestClient(t)
	startIntake(t, newIntake(tuningFor(t), natsClient, pool, deliveryTestLeases(t, pool), fake.newTestClient(), events.NewBroker(), loadedSettingsCache(t, ctx, pool), unrenamed()))
	awaitBoundDurable(t, natsClient)

	publishGitHubEnvelope(t, natsClient, contracts.GithubSubject("unknown", "unknown", "comment"), "")
	awaitAcknowledged(t, natsClient)

	for _, record := range logs() {
		if record["level"] == "ERROR" && strings.HasPrefix(fmt.Sprint(record["msg"]), "dispatch delivery:") {
			t.Errorf("intake logged an ERROR for an envelope with no payload: %v", record)
		}
	}
	settings, err := GetSettings(ctx, pool)
	if err != nil {
		t.Fatalf("read settings: %v", err)
	}
	if settings.LastEventAt != nil || fake.tokenMints.Load() != 0 {
		t.Errorf("an envelope with no payload wrote or fetched: last_event_at %v, %d token mints", settings.LastEventAt, fake.tokenMints.Load())
	}
}

// TestIntakeHandlesAMergedPullRequestEnvelopeWithAMemberItDoesNotRead: payload members are
// additive, so a newer publisher may add a member that is not a string. No handler reads such a
// member: the intake skips it and handles the rest of the payload. The merged pull request is
// fetched and stored, with no ERROR line, and the event's time is recorded. Every line of the
// package the intake's path writes, the Attributor's head attribution included, goes to the
// intake's logger, which the row reads.
func TestIntakeHandlesAMergedPullRequestEnvelopeWithAMemberItDoesNotRead(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	seedDeliverySettings(t, ctx, pool)
	logs := captureIntakeLogs(t)
	fake := newFakeGitHub(t)
	fake.handle("GET /repos/acme/widgets/pulls/7", func(w http.ResponseWriter, r *http.Request) {
		mustEncode(t, w, map[string]any{
			"number": 7, "title": "feat: a widget", "html_url": "https://github.com/acme/widgets/pull/7",
			"user": map[string]any{"login": "octocat"}, "labels": []any{map[string]any{"name": "non-task"}},
			"created_at": "2024-01-01T00:00:00Z", "merged_at": "2024-01-01T02:00:00Z",
			"merge_commit_sha": "abc123", "additions": 10, "deletions": 2, "body": "",
		})
	})
	fake.handle("GET /repos/acme/widgets/pulls/7/commits", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "2" {
			mustEncode(t, w, []any{})
			return
		}
		mustEncode(t, w, []any{
			map[string]any{"commit": map[string]any{"message": "feat: a widget", "author": map[string]any{"date": "2024-01-01T00:00:00Z"}}},
		})
	})
	natsClient := intakeTestClient(t)
	startIntake(t, newIntake(tuningFor(t), natsClient, pool, deliveryTestLeases(t, pool), fake.newTestClient(), events.NewBroker(), loadedSettingsCache(t, ctx, pool), unrenamed()))
	awaitBoundDurable(t, natsClient)

	topic := contracts.GithubResourceSubject("acme", "widgets", "pr", "7")
	publishGitHubEnvelope(t, natsClient, topic,
		`{"kind":"pr","action":"closed","repo":"acme/widgets","number":"7","author":"octocat",`+
			`"merged":"true","merge_commit_sha":"abc123","labels":["non-task"],"draft":false,"review":{"state":"approved"}}`)
	awaitAcknowledged(t, natsClient)

	for _, record := range logs() {
		if record["level"] == "ERROR" && strings.HasPrefix(fmt.Sprint(record["msg"]), "dispatch delivery:") {
			t.Errorf("intake logged an ERROR for a pull request with a member it does not read: %v", record)
		}
	}
	pr, err := ScanPullRequest(pool.QueryRow(ctx, `select `+PullRequestColumns+` from delivery_pull_requests where repo = $1 and number = $2`, "acme/widgets", 7))
	if err != nil {
		t.Fatalf("read the stored pull request acme/widgets#7: %v", err)
	}
	if pr.Partial || pr.Additions == nil || *pr.Additions != 10 {
		t.Errorf("stored pull request = %+v, want the completed fetch (not partial, 10 additions)", pr)
	}
	settings, err := GetSettings(ctx, pool)
	if err != nil {
		t.Fatalf("read settings: %v", err)
	}
	if settings.LastEventAt == nil {
		t.Error("last_event_at = null, want the handled envelope's time recorded")
	}
}

// TestIntakeWarnsOfAWorkflowRunWhoseRunIDIsNotAString: the intake skips a payload member that is
// not a string, so a workflow run whose run_id is not a string carries no run_id. The run handler
// logs the malformed run_id at WARN, as it does for every run it cannot process. The envelope is
// acknowledged, and nothing is written or fetched.
func TestIntakeWarnsOfAWorkflowRunWhoseRunIDIsNotAString(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	seedDeliverySettings(t, ctx, pool)
	logs := captureIntakeLogs(t)
	fake := newFakeGitHub(t)
	natsClient := intakeTestClient(t)
	startIntake(t, newIntake(tuningFor(t), natsClient, pool, deliveryTestLeases(t, pool), fake.newTestClient(), events.NewBroker(), loadedSettingsCache(t, ctx, pool), unrenamed()))
	awaitBoundDurable(t, natsClient)

	topic := contracts.GithubWorkflowSubject("acme", "widgets", "deploy_yml", "completed")
	publishGitHubEnvelope(t, natsClient, topic,
		`{"kind":"workflow","action":"completed","repo":"acme/widgets","path":".github/workflows/deploy.yml","run_id":["1"]}`)
	awaitAcknowledged(t, natsClient)

	warned := false
	for _, record := range logs() {
		if record["level"] == "WARN" && record["msg"] == "dispatch delivery: process event" && record["subject"] == topic &&
			strings.HasPrefix(fmt.Sprint(record["error"]), `workflow envelope: malformed run_id ""`) {
			warned = true
		}
		if record["level"] == "ERROR" && strings.HasPrefix(fmt.Sprint(record["msg"]), "dispatch delivery:") {
			t.Errorf("intake logged an ERROR for a workflow run whose run_id is not a string: %v", record)
		}
	}
	if !warned {
		t.Errorf("no WARN \"dispatch delivery: process event\" naming the malformed run_id for %s; logged %v", topic, logs())
	}
	settings, err := GetSettings(ctx, pool)
	if err != nil {
		t.Fatalf("read settings: %v", err)
	}
	if settings.LastEventAt != nil || countRuns(t, ctx, pool) != 0 || fake.tokenMints.Load() != 0 {
		t.Errorf("a run with no run_id wrote or fetched: last_event_at %v, %d runs, %d token mints",
			settings.LastEventAt, countRuns(t, ctx, pool), fake.tokenMints.Load())
	}
}

// TestIntakeLogsAMalformedEnvelopePayload: a payload that is not a JSON object, or a kind that is
// not a string, cannot be routed. It is malformed: logged at ERROR, acknowledged, and nothing is
// written or fetched.
func TestIntakeLogsAMalformedEnvelopePayload(t *testing.T) {
	t.Parallel()
	topic := contracts.GithubResourceSubject("acme", "widgets", "pr", "7")
	for _, envelope := range []struct{ name, payload string }{
		{"not an object", `["pr","closed"]`},
		{"kind not a string", `{"kind":["pr"],"action":"closed","repo":"acme/widgets","number":"7","merged":"true"}`},
	} {
		t.Run(envelope.name, func(t *testing.T) {
			pool, ctx := deliveryTestPool(t)
			seedDeliverySettings(t, ctx, pool)
			logs := captureIntakeLogs(t)
			fake := newFakeGitHub(t)
			natsClient := intakeTestClient(t)
			startIntake(t, newIntake(tuningFor(t), natsClient, pool, deliveryTestLeases(t, pool), fake.newTestClient(), events.NewBroker(), loadedSettingsCache(t, ctx, pool), unrenamed()))
			awaitBoundDurable(t, natsClient)

			publishGitHubEnvelope(t, natsClient, topic, envelope.payload)
			awaitAcknowledged(t, natsClient)

			logged := false
			for _, record := range logs() {
				if record["level"] == "ERROR" && record["msg"] == "dispatch delivery: decode envelope payload" && record["subject"] == topic {
					logged = true
				}
			}
			if !logged {
				t.Errorf("no ERROR \"dispatch delivery: decode envelope payload\" for %s; logged %v", topic, logs())
			}
			settings, err := GetSettings(ctx, pool)
			if err != nil {
				t.Fatalf("read settings: %v", err)
			}
			if settings.LastEventAt != nil || countRuns(t, ctx, pool) != 0 || fake.tokenMints.Load() != 0 {
				t.Errorf("a malformed envelope wrote or fetched: last_event_at %v, %d runs, %d token mints",
					settings.LastEventAt, countRuns(t, ctx, pool), fake.tokenMints.Load())
			}
		})
	}
}

// TestIntakeDiscardsAnEnvelopeItDoesNotWantWithoutCallingGitHub holds the cost of the one filter
// subject this release carries: the durable is handed every GitHub notification on the bus, and
// the ones this slice does not want -- another repository's workflow, a workflow file neither
// setting names -- must cost a decode and an acknowledgement, with no GitHub call and no run
// stored. Otherwise a wide filter would put the handler's serial GitHub work behind traffic it
// has no interest in.
func TestIntakeDiscardsAnEnvelopeItDoesNotWantWithoutCallingGitHub(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	seedDeliverySettings(t, ctx, pool)

	fake := newFakeGitHub(t)
	fake.handle("GET /repos/{owner}/{repo}/actions/runs/{run_id}", func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("GitHub was called for an envelope the intake does not want: %s", r.URL.Path)
	})

	natsClient := intakeTestClient(t)
	intake := newIntake(tuningFor(t), natsClient, pool, deliveryTestLeases(t, pool), fake.newTestClient(), events.NewBroker(), loadedSettingsCache(t, ctx, pool), unrenamed())
	startIntake(t, intake)
	awaitBoundDurable(t, natsClient)

	// A workflow file neither setting names, and another repository's run of the deploy file.
	const unwanted = 8
	for i := range unwanted {
		workflowPath, owner, repo := ".github/workflows/unrelated.yml", "acme", "widgets"
		if i%2 == 1 {
			workflowPath, owner, repo = ".github/workflows/deploy.yml", "other-org", "other-repo"
		}
		publishWorkflowEnvelope(t, natsClient, owner, repo, workflowPath, int64(7000+i))
	}

	// Every one acknowledged: the ack floor reaches the last message the stream holds.
	var info *natsgo.ConsumerInfo
	var lastSeq uint64
	waitFor(t, func() bool {
		stream, err := natsClient.JS().StreamInfo(bus.Stream)
		if err != nil {
			t.Fatalf("read stream info: %v", err)
		}
		info, err = natsClient.JS().ConsumerInfo(bus.Stream, bus.DispatchDeliveryDurable)
		if err != nil {
			t.Fatalf("read consumer info: %v", err)
		}
		lastSeq = stream.State.LastSeq
		return info.AckFloor.Stream >= lastSeq && info.NumPending == 0
	}, func() string {
		return fmt.Sprintf("the intake did not acknowledge every envelope it discarded\n%s", intakeStateReport(t, natsClient))
	})
	t.Logf("discarded %d envelopes: ack_floor=%d last_seq=%d redelivered=%d",
		unwanted, info.AckFloor.Stream, lastSeq, info.NumRedelivered)
	if stored := countRuns(t, ctx, pool); stored != 0 {
		t.Fatalf("delivery_runs rows = %d, want 0 (a discarded envelope stores no run)", stored)
	}
}

// TestIntakeRoutesByTheSettingsInForceWhenAnEnvelopeArrives holds that a settings change reaches
// the running intake with no rebind and no poll: the durable's filter subject never changes, so a
// new deploy workflow path takes effect through the settings cache, which a real pglisten.Hub
// wakes on the write's notification. The cache holds the new path after the write, and the read
// that took it followed a wake: every wait of the cache before it had no retry armed. After the
// change, an envelope for the new path is handled and one for the old path is discarded with no
// GitHub call. The run it stores carries GitHub's created_at beside run_started_at, which the
// served run, a re-run, moves past it.
func TestIntakeRoutesByTheSettingsInForceWhenAnEnvelopeArrives(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	settings := seedDeliverySettings(t, ctx, pool)
	oldPath, newPath := settings.DeployWorkflowPath, ".github/workflows/release.yml"

	var mu sync.Mutex
	fetched := map[int64]bool{}
	created := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	rerun := created.Add(30 * time.Minute)
	fake := newFakeGitHub(t)
	fake.handle("GET /repos/acme/widgets/actions/runs/{run_id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("run_id"), 10, 64)
		if err != nil {
			t.Errorf("parse run id %q: %v", r.PathValue("run_id"), err)
		}
		mu.Lock()
		fetched[id] = true
		mu.Unlock()
		served := smallRun(id, created)
		served["run_started_at"] = rerun.Format(time.RFC3339)
		mustEncode(t, w, served)
	})

	natsClient := intakeTestClient(t)
	wake := settingsWake(t, pool)
	// Each block of the settings cache in its wait, with whether the cache held the new path by then.
	var settingsCache *SettingsCache
	waits := recordSettingsWaits(t, wake, func() bool {
		held := settingsCache.Load()
		return held != nil && held.DeployWorkflowPath == newPath
	})
	settingsCache = newSettingsCache(pool, wake, tuningFor(t))
	runSettingsCache(t, settingsCache)
	intake := newIntake(tuningFor(t), natsClient, pool, deliveryTestLeases(t, pool), fake.newTestClient(), events.NewBroker(), settingsCache, unrenamed())
	startIntake(t, intake)
	awaitBoundDurable(t, natsClient)
	// Before the write the cache has made its start's read and the read on the hub's signal after
	// its LISTEN, and waits with no retry armed and no signal pending: the next wake it takes is
	// the write's notification.
	testwait.Until(t, "the settings cache to wait after its first two reads with no retry armed and no wake pending", func() ([]settingsWait[bool], bool) {
		seen := waits.all()
		if len(seen) < 2 {
			return seen, false
		}
		last := seen[len(seen)-1]
		return seen, !last.retrying && last.pending == 0
	})

	settings.DeployWorkflowPath = newPath
	if _, err := PutSettings(ctx, pool, settings, model.Actor{Kind: "system", ID: "delivery-test"}); err != nil {
		t.Fatalf("change the deploy workflow path: %v", err)
	}
	waitFor(t, func() bool {
		held := settingsCache.Load()
		return held != nil && held.DeployWorkflowPath == newPath
	}, func() string {
		return fmt.Sprintf("the running intake's settings = %+v after the write, want deploy workflow path %s", settingsCache.Load(), newPath)
	})
	// The cause: no wait of the cache before the read that took the new path had a retry armed,
	// so the wait that read ended could end only on its wake, which the write's notification
	// signals; a cache that took a change by its retry timer, or by a poll, fails here.
	seen := waits.all()
	for i, wait := range seen {
		if wait.seen {
			break
		}
		if wait.retrying {
			t.Fatalf("the settings cache's wait %d of %+v had its retry armed before it took the new path: the change did not come by the write's wake alone", i+1, seen)
		}
	}

	const onNewPath, onOldPath = int64(8001), int64(8002)
	publishWorkflowEnvelope(t, natsClient, "acme", "widgets", newPath, onNewPath)
	awaitRuns(t, ctx, pool, natsClient, 1)
	publishWorkflowEnvelope(t, natsClient, "acme", "widgets", oldPath, onOldPath)

	// The old-path envelope is acknowledged without being fetched. A publish's ack says the stream
	// stored it, and the server counts it toward a consumer only once the stream has signalled the
	// consumer, after that ack, so pending counts of 0 can be read before the consumer has it at
	// all. So the wait is for the consumer's ack floor to reach the stream's last sequence, which is
	// that envelope's: the stream is the test's own account's, and nothing is published after it.
	awaitAcknowledged(t, natsClient)
	mu.Lock()
	defer mu.Unlock()
	if !fetched[onNewPath] {
		t.Fatalf("the run on the new deploy workflow path %s was never fetched", newPath)
	}
	if fetched[onOldPath] {
		t.Fatalf("the run on the old deploy workflow path %s was fetched after the settings moved off it", oldPath)
	}
	if stored := countRuns(t, ctx, pool); stored != 1 {
		t.Fatalf("delivery_runs rows = %d, want 1 (only the new path's run)", stored)
	}
	run, err := ScanRun(pool.QueryRow(ctx, `select `+RunColumns+` from delivery_runs where repo = 'acme/widgets' and run_id = $1`, onNewPath))
	if err != nil || run.CreatedAt == nil || !run.CreatedAt.Equal(created) || !run.StartedAt.Equal(rerun) {
		t.Fatalf("stored run = %+v, %v: want created_at %v beside started_at %v", run, err, created, rerun)
	}
}

// The merge window's facts as the intake records them (RecordWindowEnvelope), one envelope after
// another, the rows exactly after each: a review approved at h1, which counts for nothing until a
// writers-only read answers it, so its row is no writer's; a settlement at h1 that failed ci-ok,
// cancelled a run and failed a status; the queue's enqueue and dequeue, each of which takes the
// next queue request and asserts no membership; a push to h2 that read the pull request's stack,
// a queue move too, since a queue read is still due; that head's settlement; a merge group asked
// checks of and then destroyed, whose row stays, marked destroyed. A late settlement of h1 does
// not replace h2's checks, and an envelope of a repository outside the setting writes nothing.
// Negative control: a queue move that takes no request leaves request=<nil> after the enqueue,
// and one that takes no new request after a dequeue leaves request=1.
func TestTheIntakeRecordsWindowFacts(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	if err := UpsertPullRequestHead(ctx, pool, nil, PullRequestHead{Repo: "acme/widgets", Number: 7, HeadSHA: "h1", HeadRef: "feature", BaseRef: "main", State: "open"}); err != nil {
		t.Fatalf("seed the head row of #7: %v", err)
	}
	steps := []struct {
		name    string
		payload map[string]any
		want    string
	}{
		{"a review approved at h1",
			map[string]any{"kind": "review", "action": "submitted", "author": "alice", "review_id": "12", "state": "approved", "commit_id": "h1", "head_sha": "h1", "submitted_at": "2026-01-01T00:00:00Z"},
			"facts head=h1 draft=<nil> queued=false request=<nil> failed=[] checks= stack=/:<nil>/<nil> unread=[state]\nreview alice 12 APPROVED h1"},
		{"a settlement at h1",
			map[string]any{"kind": "checks", "sha": "h1", "failed": map[string]any{"checks": []string{"ci-ok"}}, "cancelled": map[string]any{"checks": []string{"lint"}}, "statuses": []any{map[string]any{"context": "legacy", "state": "error"}, map[string]any{"context": "fine", "state": "success"}}},
			"facts head=h1 draft=<nil> queued=false request=<nil> failed=[ci-ok legacy lint] checks=h1 stack=/:<nil>/<nil> unread=[state]\nreview alice 12 APPROVED h1"},
		{"an enqueue",
			map[string]any{"kind": "pr", "action": "enqueued", "head_sha": "h1", "base_ref": "main", "draft": "false"},
			"facts head=h1 draft=false queued=false request=1 failed=[ci-ok legacy lint] checks=h1 stack=/:<nil>/<nil> unread=[]\nreview alice 12 APPROVED h1"},
		{"a dequeue",
			map[string]any{"kind": "pr", "action": "dequeued", "head_sha": "h1", "base_ref": "main", "draft": "false"},
			"facts head=h1 draft=false queued=false request=2 failed=[ci-ok legacy lint] checks=h1 stack=/:<nil>/<nil> unread=[]\nreview alice 12 APPROVED h1"},
		{"a push to h2 that read the stack",
			map[string]any{"kind": "pr", "action": "synchronize", "head_sha": "h2", "base_ref": "feature-base", "draft": "false", "stack_read": "true", "stack_number": "3", "stack_base_ref": "main"},
			"facts head=h2 draft=false queued=false request=3 failed=[] checks= stack=h2/feature-base:3/main unread=[]\nreview alice 12 APPROVED h1"},
		{"the settlement of h2",
			map[string]any{"kind": "checks", "sha": "h2"},
			"facts head=h2 draft=false queued=false request=3 failed=[] checks=h2 stack=h2/feature-base:3/main unread=[]\nreview alice 12 APPROVED h1"},
		{"a late settlement of h1",
			map[string]any{"kind": "checks", "sha": "h1", "generation": 2, "failed": map[string]any{"checks": []string{"older-head-check"}}},
			"facts head=h2 draft=false queued=false request=3 failed=[] checks=h2 stack=h2/feature-base:3/main unread=[]\nreview alice 12 APPROVED h1"},
		{"a merge group asked checks of",
			map[string]any{"kind": "merge_group", "action": "checks_requested", "head_sha": "group", "head_ref": "gh-readonly-queue/main/pr-7", "base_sha": "base"},
			"facts head=h2 draft=false queued=false request=3 failed=[] checks=h2 stack=h2/feature-base:3/main unread=[]\ngroup group gh-readonly-queue/main/pr-7 base\nreview alice 12 APPROVED h1"},
		{"the merge group destroyed",
			map[string]any{"kind": "merge_group", "action": "destroyed", "head_sha": "group"},
			"facts head=h2 draft=false queued=false request=3 failed=[] checks=h2 stack=h2/feature-base:3/main unread=[]\ngroup group gh-readonly-queue/main/pr-7 base destroyed\nreview alice 12 APPROVED h1"},
	}
	for _, step := range steps {
		step.payload["repo"], step.payload["number"] = "acme/widgets", "7"
		payload, err := json.Marshal(step.payload)
		if err != nil {
			t.Fatal(err)
		}
		if wrote, err := RecordWindowEnvelope(ctx, pool, []string{"acme/widgets"}, string(payload)); err != nil || !wrote {
			t.Fatalf("%s: wrote %t, %v; want a write", step.name, wrote, err)
		}
		if got := windowRows(t, ctx, pool); got != step.want {
			t.Fatalf("the window's rows after %s:\n%s\nwant\n%s", step.name, got, step.want)
		}
	}
	before := windowRows(t, ctx, pool)
	if wrote, err := RecordWindowEnvelope(ctx, pool, []string{"other/repo"}, `{"kind":"pr","action":"enqueued","repo":"acme/widgets","number":"7","head_sha":"h3"}`); err != nil || wrote {
		t.Fatalf("an envelope of a repository outside the setting: wrote %t, %v; want nothing written", wrote, err)
	}
	if after := windowRows(t, ctx, pool); after != before {
		t.Fatalf("an envelope of a repository outside the setting changed the rows:\n%s\nwant\n%s", after, before)
	}
}

// The intake hands the merge window a review, a settlement and a merge group of its repositories,
// and answers each not handled: none is a delivery fact, so none moves the event freshness. With
// no window repositories it records none of them.
func TestTheRouteRecordsWindowFacts(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	for _, repos := range [][]string{nil, {"acme/widgets"}} {
		in := &Intake{pool: pool, attributor: unrenamed(), windowRepos: repos}
		for _, payload := range []string{
			`{"kind":"review","action":"submitted","repo":"acme/widgets","number":"7","head_sha":"h1","author":"alice","review_id":"12","state":"approved","commit_id":"h1","submitted_at":"2026-01-01T00:00:00Z"}`,
			`{"kind":"checks","repo":"acme/widgets","number":"7","sha":"h1","failed":{"checks":["ci-ok"]}}`,
			`{"kind":"merge_group","action":"checks_requested","repo":"acme/widgets","head_sha":"group","head_ref":"queue","base_sha":"base"}`,
		} {
			if handled, err := in.route(ctx, nil, &contracts.Envelope{Payload: payload}); err != nil || handled {
				t.Fatalf("route(%s) with window repositories %v = %t, %v; want not handled and no error", payload, repos, handled, err)
			}
		}
		want := ""
		if repos != nil {
			want = "facts head=h1 draft=<nil> queued=false request=<nil> failed=[ci-ok] checks=h1 stack=/:<nil>/<nil> unread=[state]\ngroup group queue base\nreview alice 12 APPROVED h1"
		}
		if got := windowRows(t, ctx, pool); got != want {
			t.Fatalf("the window's rows with window repositories %v:\n%s\nwant\n%s", repos, got, want)
		}
	}
}

// A window write that fails changes neither of route's answers: it is logged, so a delivery
// handler's own write, and the event freshness deliver records for it, stand, and the window's
// reconcile repairs the facts. A review whose payload names no review id is answered not handled
// with no error, and the intake's log names the window's failed write, the review and the error.
// Negative control: a route that returned the error, or dropped it, fails one of the two checks.
func TestAFailedWindowWriteIsLoggedNotReturned(t *testing.T) {
	t.Parallel()
	pool, ctx := deliveryTestPool(t)
	logs := captureIntakeLogs(t)
	in := &Intake{pool: pool, attributor: unrenamed(), windowRepos: []string{"acme/widgets"}, heldDurable: heldDurable{tuning: tuningFor(t)}}
	if handled, err := in.route(ctx, nil, &contracts.Envelope{Payload: `{"kind":"review","action":"submitted","repo":"acme/widgets","number":"7","state":"approved","author":"alice"}`}); err != nil || handled {
		t.Fatalf("route of a review the window cannot record = %t, %v; want not handled and no error", handled, err)
	}
	var logged []map[string]any
	for _, record := range logs() {
		if record["msg"] == "dispatch delivery: record the merge window's facts; the window's reconcile repairs them" {
			logged = append(logged, record)
		}
	}
	if len(logged) != 1 || logged[0]["level"] != "ERROR" || logged[0]["kind"] != "review" || !strings.Contains(fmt.Sprint(logged[0]["error"]), "review id") {
		t.Fatalf("the intake logged %v of the window's failed write, want one error naming the review and its missing review id", logged)
	}
}
