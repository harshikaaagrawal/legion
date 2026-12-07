package delivery

// The delivery package's test harness: its NATS server, its Postgres pool, and the helpers the
// intake's tests (intake_route_test.go, intake_consumer_test.go) and the reconcile's share.

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// deliveryTestParallelism is how many of this package's tests run at once when the command line
// names no -parallel. Every test calls t.Parallel except those that change or read back something
// the whole process shares, which stay serial and run before the rest: a package variable a test
// shortens (githubPageRetryWait, decodeEnvelope), t.Setenv, the process's goroutines, a select on
// a short time.After or a quiet window close to what it waits for, a measurement of the machine's
// speed, or a read of Postgres's whole-server views. No test reads the default logger: an
// intake's own timers, hooks and logger are its tuning (tuningFor, captureIntakeLogs), which no
// other test's intake reads, the duty leases and holds an intake takes write to that logger too,
// and a NATS client's logger is the one the test gives it (bus.WithLogger, captureTestLogs).
// Each parallel test has a database of its own (storetest.Open's clone) and a JetStream account of
// its own (testnats.URL), and waits on NATS and Postgres far more than on a core. go test's default
// of GOMAXPROCS is four on CI's arm runner, but hundreds on a dev box, where every test's database
// and pools at once would open more connections than the test server allows.
//
// go test parses its flags inside m.Run, so a -parallel on the command line still wins.
const deliveryTestParallelism = 8

// tunings holds each running test's intake tuning, by the test's name (tuningFor).
var tunings = struct {
	sync.Mutex
	byTest map[string]*intakeTuning
}{byTest: map[string]*intakeTuning{}}

// tuningFor is the tuning (intakeTuning) of every intake test t builds, and the one t changes to
// shorten a timer, hook a step or read the lines of those intakes: made for t on its first use and
// dropped when t ends, as a copy of its nearest ancestor test's when one has a tuning and
// production's (newIntakeTuning) otherwise. Each test has its own, so a test that changes it runs
// beside tests that do not, and every intake one test builds shares it, as they shared the package
// variables it replaces. Set its durations, createDurable and log before the intakes start; its
// atomics at any time.
func tuningFor(t testing.TB) *intakeTuning {
	tunings.Lock()
	defer tunings.Unlock()
	name := t.Name()
	if tuning, ok := tunings.byTest[name]; ok {
		return tuning
	}
	tuning := newIntakeTuning()
	for ancestor := name; strings.Contains(ancestor, "/"); {
		ancestor = ancestor[:strings.LastIndex(ancestor, "/")]
		if parent, ok := tunings.byTest[ancestor]; ok {
			tuning = copyTuning(parent)
			break
		}
	}
	tunings.byTest[name] = tuning
	t.Cleanup(func() {
		tunings.Lock()
		defer tunings.Unlock()
		delete(tunings.byTest, name)
	})
	return tuning
}

// copyTuning is a tuning holding what from holds now: its fields copied one by one, since its
// atomics cannot be copied with it.
func copyTuning(from *intakeTuning) *intakeTuning {
	to := &intakeTuning{
		messageTimeout:         from.messageTimeout,
		maxAckPending:          from.maxAckPending,
		stopBudget:             from.stopBudget,
		headWriteMaxDeliveries: from.headWriteMaxDeliveries,
		createDurable:          from.createDurable,
		log:                    from.log,
	}
	to.callWait.Store(from.callWait.Load())
	to.drainWait.Store(from.drainWait.Load())
	to.stopArmed.Store(from.stopArmed.Load())
	to.beforeRelease.Store(from.beforeRelease.Load())
	to.attempted.Store(from.attempted.Load())
	return to
}

// TestMain sets the package's default -parallel, and removes the NATS server the package's tests
// share (testnats.Main) and the databases their pools are cloned on (storetest.Run).
func TestMain(m *testing.M) {
	if err := flag.Set("test.parallel", strconv.Itoa(deliveryTestParallelism)); err != nil {
		panic("set this package's default -parallel: " + err.Error())
	}
	os.Exit(storetest.Run(func() int { return testnats.Main(m) }))
}

// deliveryTestPool returns the pool of a database of the test's own, with the test's context:
// storetest.Open's clone of the template migrated once on the server, dropped after the test,
// which skips the test (not fails it) when DISPATCH_TEST_DATABASE_URL is unset. A clone holds no
// row another test or an earlier run wrote, so nothing is truncated or repaired first.
//
// The database is never the one DISPATCH_TEST_DATABASE_URL names. Migrating that one runs each
// CREATE INDEX CONCURRENTLY there, and a concurrent build waits for every session of its own
// database holding a snapshot older than the build's (PostgreSQL's WaitForOlderSnapshots). In CI
// and on a shared machine that database is the server's postgres, where every other package's
// harness creates and drops its databases, so another package's create database could hold the
// build past its lock bound and fail whichever test migrated first (dispatch://INFRA-3904).
func deliveryTestPool(t *testing.T) (*store.Pool, context.Context) {
	t.Helper()
	return storetest.Open(t).Pool, t.Context()
}

// branchCommitsMigration is the migration that creates branch_commits, the one table a test of
// this package drops to make a write of it fail the way a write fails (withoutBranchCommits).
// Putting the table back replays it, rather than keeping a second copy of its `create table`
// here and in step with it by hand: Migrate skips every version schema_migrations already
// records, so forgetting the version makes the table exactly as the migration does.
const branchCommitsMigration = 20261107234701

// deliveryTestLeases is the lease pool an intake takes its durable's hold and consumer lease on
// (intakeHoldName, consumerLease), taken from the test's own pool. Each lease is held on a
// connection of its own, so a test can hold the lease from one caller while an intake tries for it
// from another.
func deliveryTestLeases(t *testing.T, pool *store.Pool) DurableLeases {
	t.Helper()
	return storetest.RawLeases(t, pool)
}

// deliveryTestIntakeLeases is the reservation StartIntakes takes in the server, made here on the
// test's own pool (ReserveIntakeLeases).
func deliveryTestIntakeLeases(t *testing.T, pool *store.Pool) IntakeLeases {
	t.Helper()
	callers, err := pool.Leases()
	if err != nil {
		t.Fatalf("open the leases pool: %v", err)
	}
	leases, err := ReserveIntakeLeases(callers)
	if err != nil {
		t.Fatalf("reserve the intakes' callers of the lease pool: %v", err)
	}
	return leases
}

// seedDeliverySettings writes a delivery_settings row with acme/widgets-shaped placeholders.
func seedDeliverySettings(t *testing.T, ctx context.Context, pool *store.Pool) DeliverySettings {
	t.Helper()
	settings, err := PutSettings(ctx, pool, DeliverySettings{
		DeployRepo:           "acme/widgets",
		DeployWorkflowPath:   ".github/workflows/deploy.yml",
		ProductionJobNames:   []string{"widgets-release / widgets-release"},
		PRChecksWorkflowPath: ".github/workflows/pr-checks.yml",
		PopulationAuthors:    []string{"octocat"},
		ExcludedRepos:        []string{"acme/playground"},
	}, model.Actor{Kind: "system", ID: "delivery-test"})
	if err != nil {
		t.Fatalf("seed delivery_settings: %v", err)
	}
	return settings
}

// deliveryProject is the project this package's issue fixtures write their issues in, and
// deliveryRepo its default repository. The attribution holds a pull request's issue to the
// repository the pull request is in (delivery's attributionHeld): an issue of a project with no
// default resolves to no repository and would attribute nobody. The key is a neutral one, since
// the head, the attribution and the deployed fixtures all seed into it.
const (
	deliveryProject = "DLVY"
	deliveryRepo    = "acme/widgets"
)

// Each fixture numbers its issues in a band of its own: they share deliveryProject and an issue
// is unique on (project_key, number) (migration 0001_init), while the keys a failure names —
// HEAD-<n>, ATTR-<n>, DEPL-<n> — stay each fixture's own.
const (
	headIssueBand        = 0
	attributionIssueBand = 1000
	deployedIssueBand    = 2000
)

// seedProjectRepository writes project key, named name, with repo as its default repository,
// which is what makes an issue of the project resolve to repo (refs.IssueRepoTerms).
// Idempotent: the fixtures that call it run per test, and one test can call it more than once.
func seedProjectRepository(t *testing.T, ctx context.Context, pool *store.Pool, key, name, repo string) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		insert into projects (key, name, default_assignee, default_repo) values ($1, $2, 'alice', $3)
		on conflict (key) do update set default_repo = excluded.default_repo
	`, key, name, repo); err != nil {
		t.Fatalf("seed the project with its default repository: %v", err)
	}
}

// seedDeliveryProject writes deliveryProject with deliveryRepo as its default, so every issue
// the fixtures seed resolves to the repository their pull requests are in.
// Idempotent: each fixture calls it, and one test can use several fixtures.
func seedDeliveryProject(t *testing.T, ctx context.Context, pool *store.Pool) {
	t.Helper()
	seedProjectRepository(t, ctx, pool, deliveryProject, "Delivery", deliveryRepo)
}

// publishPullRequestEnvelope publishes one notifications.github.<owner>.<repo>.pr.<number>
// envelope (the shape intake.go's handlePullRequestEnvelope reads), waits for the publish to be
// acknowledged by JetStream, and answers the stream sequence the stream stored it at. The publish
// has the 5 s bound Client.Publish gives one.
func publishPullRequestEnvelope(t *testing.T, natsClient *bus.Client, owner, repo string, number int, fields map[string]string) uint64 {
	t.Helper()
	payload, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("encode payload: %v", err)
	}
	envelope := contracts.Envelope{
		EventID:       fmt.Sprintf("test-%s-%s-%d-%d", owner, repo, number, time.Now().UnixNano()),
		Source:        "github",
		SourceEventID: fmt.Sprintf("%d", time.Now().UnixNano()),
		Topic:         contracts.GithubResourceSubject(owner, repo, "pr", fmt.Sprintf("%d", number)),
		Payload:       string(payload),
		TraceID:       "test-trace",
		IssuedAt:      time.Now().Unix(),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stored, err := natsClient.PublishAckWithin(ctx, envelope)
	if err != nil {
		t.Fatalf("publish envelope: %v", err)
	}
	return stored.Sequence
}

// publishGitHubEnvelope publishes one envelope on topic carrying payload as it stands, for a payload
// no string map can hold (publishPullRequestEnvelope encodes one).
func publishGitHubEnvelope(t *testing.T, natsClient *bus.Client, topic, payload string) {
	t.Helper()
	id := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	if err := natsClient.Publish(contracts.Envelope{
		EventID: id, Source: "github", SourceEventID: id, Topic: topic, Payload: payload,
		TraceID: "test-trace", IssuedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("publish %s: %v", topic, err)
	}
}

// awaitAcknowledged waits for the intake to have acknowledged every message the test's stream
// holds: the durable's ack floor at the stream's last sequence and nothing outstanding. deliver
// logs and writes before it acknowledges, so what a message caused is in place by then.
func awaitAcknowledged(t *testing.T, natsClient *bus.Client) {
	t.Helper()
	stream, err := natsClient.JS().StreamInfo(bus.Stream)
	if err != nil {
		t.Fatalf("read the stream: %v", err)
	}
	last := stream.State.LastSeq
	var info *natsgo.ConsumerInfo
	waitFor(t, 20*time.Second, func() bool {
		info, err = natsClient.JS().ConsumerInfo(bus.Stream, bus.DispatchDeliveryDurable)
		return err == nil && info.AckFloor.Stream >= last && info.NumAckPending == 0
	}, func() string {
		return fmt.Sprintf("intake has not acknowledged through stream sequence %d: %+v, %v", last, info, err)
	})
}

// captureIntakeLogs points the logger of every intake the test builds after it (tuningFor), and
// of the settings caches it builds for them (loadedSettingsCache), at a buffer of the test's own,
// as JSON, and answers the records written so far. The duty leases and holds those intakes take
// write there too. The default logger is left alone, so the test reads its own intakes' lines,
// none of another test's, and may run beside other tests; what does not take the intake's logger
// -- a NATS client the test does not give it (captureTestLogs), the store, a duty.Exclusive the
// test calls itself with a nil logger -- still writes to the default. Call it before the test
// builds its intakes, which read their logger once they run.
func captureIntakeLogs(t *testing.T) func() []map[string]any {
	t.Helper()
	var buffer lockedBuffer
	tuningFor(t).log = slog.New(slog.NewJSONHandler(&buffer, nil))
	return func() []map[string]any { return loggedRecords(&buffer) }
}

// captureTestLogs is captureIntakeLogs for a test that reads the lines of its NATS clients as well
// as its intakes', or requires that none of them wrote some line: it answers the intakes' logger
// beside their records, for the test to give every NATS client it and its helpers build
// (bus.WithLogger: intakeTestClient, startIntakeProcess, startIntakes' connect) and every lease it
// takes itself (duty.Exclusive). The default logger is left alone, so such a test may run beside
// other tests.
func captureTestLogs(t *testing.T) (logs func() []map[string]any, logger *slog.Logger) {
	t.Helper()
	logs = captureIntakeLogs(t)
	return logs, tuningFor(t).log
}

// loggedRecords is every JSON record buffer holds, in the order written, skipping a line that does
// not decode.
func loggedRecords(buffer *lockedBuffer) []map[string]any {
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buffer.String()), "\n") {
		var record map[string]any
		if line != "" && json.Unmarshal([]byte(line), &record) == nil {
			records = append(records, record)
		}
	}
	return records
}

// lockedBuffer is a buffer safe to write from one goroutine while another reads it.
type lockedBuffer = logtest.Buffer

// pathBaseForTest is the workflow file name a workflow subject carries, as intake derives it from
// the configured workflow path.
func pathBaseForTest(workflowPath string) string {
	if i := strings.LastIndex(workflowPath, "/"); i >= 0 {
		return workflowPath[i+1:]
	}
	return workflowPath
}

// shrinkIntakeFlowControl shrinks the messageTimeout of the intakes this test builds after it
// (tuningFor), so a test exercises their real flow control in test time. maxAckPending is
// deliberately left alone: it is the bound under test.
func shrinkIntakeFlowControl(t *testing.T) {
	t.Helper()
	tuningFor(t).messageTimeout = 5 * time.Second
}

// capHeadWriteDeliveriesAt lowers the headWriteMaxDeliveries of the intakes this test builds after
// it to deliveries, the way shrinkIntakeFlowControl shrinks their message timeout: the shipped cap
// of thirty, at headWriteRedeliverAfter apiece, is nearly five minutes of wall clock, and what a
// test of the cap measures is that there is one at all, which two deliveries show as well as
// thirty.
func capHeadWriteDeliveriesAt(t *testing.T, deliveries uint64) {
	t.Helper()
	tuningFor(t).headWriteMaxDeliveries = deliveries
}

// loadedSettingsCache is a settings cache holding what delivery_settings holds now, read once and
// never again: what an intake under test routes by when nothing changes its settings meanwhile.
// With no row it holds nothing, as a server's cache does before the settings are first written.
// It logs to the test's intake logger (tuningFor), as the cache startIntakes builds does.
func loadedSettingsCache(t *testing.T, ctx context.Context, pool *store.Pool) *SettingsCache {
	t.Helper()
	settings := newSettingsCache(pool, nil, tuningFor(t).log)
	if !settings.reload(ctx) {
		t.Fatal("read delivery_settings into the cache")
	}
	return settings
}

// publishWorkflowEnvelope publishes one workflow-run envelope built as Envoy's own GitHub
// normalizer builds it -- source "github", the delivery GUID as SourceEventID, and the dedupe
// key that pairs with it ("github.<guid>"), which is what earns the publish a JetStream MsgId
// (contracts.DedupeKeyNamesTheUpstreamEvent). Publishing through production's own path rather
// than an ad-hoc envelope is what makes a burst test say anything about production: an envelope
// carrying another dedupe key is stored under different rules. Reports JetStream's own duplicate
// verdict, so a caller can tell a message the stream already held from a new one.
func publishWorkflowEnvelope(t *testing.T, natsClient *bus.Client, owner, repo, workflowPath string, runID int64) bool {
	t.Helper()
	payload, err := json.Marshal(map[string]string{
		"kind": "workflow", "action": "in_progress", "repo": owner + "/" + repo,
		"path": workflowPath, "run_id": strconv.FormatInt(runID, 10),
	})
	if err != nil {
		t.Fatalf("encode workflow payload: %v", err)
	}
	deliveryID := fmt.Sprintf("%s-%d", t.Name(), runID)
	envelope := contracts.Envelope{
		EventID:       deliveryID,
		Source:        "github",
		SourceEventID: deliveryID,
		DedupeKey:     "github." + deliveryID,
		Topic:         contracts.GithubWorkflowSubject(owner, repo, pathBaseForTest(workflowPath), "in_progress"),
		Payload:       string(payload),
		TraceID:       deliveryID,
		IssuedAt:      time.Now().Unix(),
	}
	if !contracts.DedupeKeyNamesTheUpstreamEvent(envelope) {
		t.Fatalf("the test envelope's dedupe key does not name its event, so it is not published the way production publishes")
	}
	duplicate, err := natsClient.PublishReportingDuplicate(envelope)
	if err != nil {
		t.Fatalf("publish workflow envelope: %v", err)
	}
	return duplicate
}

// startIntake runs intake until the test ends, and waits for Run to return before the test's own
// cleanups go on, so no Run outlives the test that started it.
func startIntake(t *testing.T, intake *Intake) {
	t.Helper()
	runCtx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		intake.Run(runCtx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// intakeTestClient connects one NATS client for an intake test, under options, and closes it with
// the test.
func intakeTestClient(t *testing.T, options ...bus.ConnectOption) *bus.Client {
	t.Helper()
	natsClient, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, options...)
	if err != nil {
		t.Fatalf("connect NATS: %v", err)
	}
	t.Cleanup(natsClient.Close)
	return natsClient
}

// awaitBoundDurable waits for the intake to have created its durable and subscribed to it, so a
// test that means to publish into a bound consumer does not race the bind. Its one bound is what
// the test binary's deadline leaves less rowDeadlineMargin (untilTheBinaryDeadline): a bind that is
// merely slow on a loaded machine still passes, and one that never comes fails the row with time
// left for its cleanups.
func awaitBoundDurable(t *testing.T, natsClient *bus.Client) {
	t.Helper()
	var state string
	waitFor(t, untilTheBinaryDeadline(t), func() bool {
		info, err := natsClient.JS().ConsumerInfo(bus.Stream, bus.DispatchDeliveryDurable)
		if err != nil {
			state = err.Error()
			return false
		}
		state = fmt.Sprintf("push_bound=%t max_ack_pending=%d", info.PushBound, info.Config.MaxAckPending)
		return info.PushBound && info.Config.MaxAckPending == tuningFor(t).maxAckPending
	}, func() string {
		return fmt.Sprintf("intake never bound its durable with max_ack_pending=%d: %s", tuningFor(t).maxAckPending, state)
	})
}

// awaitRuns waits for the intake to have stored want delivery_runs rows, and fails with the
// stream's message count and the consumer's whole state when it does not -- the numbers that say
// whether a shortfall is a consumer that stopped being given messages or messages that never
// reached the stream.
func awaitRuns(t *testing.T, ctx context.Context, pool *store.Pool, natsClient *bus.Client, want int, within time.Duration) {
	t.Helper()
	stored := 0
	waitFor(t, within, func() bool {
		stored = countRuns(t, ctx, pool)
		return stored >= want
	}, func() string {
		return fmt.Sprintf("delivery_runs rows = %d, want %d after %s\n%s", stored, want, within, intakeStateReport(t, natsClient))
	})
}

// waitFor polls done until it reports true, and fails the test once within has passed with the
// message failure builds at that moment -- so the message carries the state the wait gave up on,
// not the state it started from.
func waitFor(t *testing.T, within time.Duration, done func() bool, failure func() string) {
	t.Helper()
	if !testwait.Holds(within, 50*time.Millisecond, done) {
		t.Fatal(failure())
	}
}

// intakeStateReport is the stream's message count per subject and the consumer's delivery state,
// one line each.
func intakeStateReport(t *testing.T, natsClient *bus.Client) string {
	t.Helper()
	report := ""
	if stream, err := natsClient.JS().StreamInfo(bus.Stream, &natsgo.StreamInfoRequest{SubjectsFilter: ">"}); err != nil {
		report += fmt.Sprintf("stream: %v\n", err)
	} else {
		report += fmt.Sprintf("stream: %d messages, by subject %v\n", stream.State.Msgs, stream.State.Subjects)
	}
	if info, err := natsClient.JS().ConsumerInfo(bus.Stream, bus.DispatchDeliveryDurable); err != nil {
		report += fmt.Sprintf("consumer: %v", err)
	} else {
		report += fmt.Sprintf("consumer: delivered=%d ack_floor=%d ack_pending=%d pending=%d redelivered=%d filter_subjects=%q",
			info.Delivered.Consumer, info.AckFloor.Consumer, info.NumAckPending, info.NumPending, info.NumRedelivered, info.Config.FilterSubjects)
	}
	report += "\n" + singleFilterProbe(t, natsClient)
	return report
}

// singleFilterProbe reports what a consumer carrying one filter subject sees of the same stream.
// Read beside the intake consumer's own numbers it separates the two explanations of a shortfall:
// a stream that does not hold the messages, or a consumer that holds them pending and does not
// hand them over.
func singleFilterProbe(t *testing.T, natsClient *bus.Client) string {
	t.Helper()
	subject := contracts.GithubWorkflowSubject("acme", "widgets", "deploy.yml", "in_progress")
	probe, err := natsClient.JS().AddConsumer(bus.Stream, &natsgo.ConsumerConfig{
		FilterSubject: subject,
		AckPolicy:     natsgo.AckExplicitPolicy,
	})
	if err != nil {
		return fmt.Sprintf("single-filter probe on %q: %v", subject, err)
	}
	defer deleteProbeConsumer(t, natsClient, probe.Name)
	return fmt.Sprintf("single-filter probe on %q: pending=%d", subject, probe.NumPending)
}

// deleteProbeConsumer removes a consumer a test created only to probe the stream, and logs a
// delete that fails rather than failing the test over its own cleanup.
func deleteProbeConsumer(t *testing.T, natsClient *bus.Client, name string) {
	t.Helper()
	if err := natsClient.JS().DeleteConsumer(bus.Stream, name); err != nil {
		t.Logf("delete probe consumer %s: %v", name, err)
	}
}
