package cireconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/githubrate"
	"github.com/sjawhar/envoy/internal/cistore"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubreads"
)

// webhookBody is one GitHub webhook body carrying payload as its event, with the repository and
// the pull request GitHub names for it: the delivery the listener would have had.
func webhookBody(event string, payload object) string {
	return webhookFor(event, payload, 7)
}

// webhookFor is webhookBody for a run of pull request number.
func webhookFor(event string, payload object, number int64) string {
	// The webhook attributes the object to its pull request as GitHub's own delivery does; a
	// listing carries no such field, which is why a read takes the number from the pull request
	// whose head it reads. It is no part of the observation either body maps to.
	attributed := object{"pull_requests": []any{object{"number": number}}}
	for key, value := range payload {
		attributed[key] = value
	}
	body, err := json.Marshal(object{
		"action": "completed",
		event:    attributed,
		"sender": object{"login": "ci", "type": "Bot"},
		"repository": object{
			"name":           gitHubName,
			"owner":          object{"login": gitHubOwner},
			"full_name":      gitHubRepository,
			"default_branch": "main",
		},
	})
	if err != nil {
		panic(err)
	}
	return string(body)
}

// unfinished is a run GitHub has not finished, as its listing answers it: completed_at stays null
// until a run ends, so the run is timed by its start.
func unfinished(run object) object {
	delete(run, "completed_at")
	return run
}

// failingWriter is a CI record writer with its first writes of check runs made to fail, so a
// test can see what a read does with a head whose observations did not land: NATS refusing a
// write, or a connection gone while the pass ran. Every other call goes to the writer it wraps,
// which is the listener's own bucket.
type failingWriter struct {
	Writer

	mu sync.Mutex
	// records is how many more calls of RecordRuns fail before the writes land again.
	records int
}

func (w *failingWriter) RecordRuns(ctx context.Context, observations []contracts.CIObservation) (bool, error) {
	w.mu.Lock()
	failing := w.records > 0
	if failing {
		w.records--
	}
	w.mu.Unlock()
	if failing {
		return false, errors.New("the CI record store refused the write")
	}
	return w.Writer.RecordRuns(ctx, observations)
}

// failWrites makes the pass and the verify loop bind a writer whose first records writes of check
// runs fail. Every pass binds its writer through Open, so the wrapping goes around Open.
func (h *harness) failWrites(records int) *failingWriter {
	h.t.Helper()
	failing := &failingWriter{records: records}
	bind := h.reconciler.Open
	h.reconciler.Open = func() (Writer, error) {
		bound, err := bind()
		if err != nil {
			return nil, err
		}
		failing.Writer = bound
		return failing, nil
	}
	return failing
}

// readRecorder is a githubreads.Recorder that keeps each attempt it is handed, in the order the
// passes recorded them, so a test reads what a pass gave GET /healthz to answer.
type readRecorder struct {
	mu       sync.Mutex
	recorded []recordedRead
}

// recordedRead is one attempt a readRecorder was handed.
type recordedRead struct {
	read      githubreads.Read
	succeeded bool
	cause     string
}

func (r *readRecorder) record(_ context.Context, read githubreads.Read, succeeded bool, cause string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recorded = append(r.recorded, recordedRead{read: read, succeeded: succeeded, cause: cause})
	return nil
}

// take answers the attempts recorded since the last take, and forgets them.
func (r *readRecorder) take() []recordedRead {
	r.mu.Lock()
	defer r.mu.Unlock()
	taken := r.recorded
	r.recorded = nil
	return taken
}

// Beside a listener that marks records (besideAListenerThatMarksRecords), an open head an event
// moved, which no webhook reached, is read once its grace has run out and settles: the pass finds
// no record in the CI bucket, reads GitHub's own listings of the head, and records the completed
// runs and the completed Actions suite, but not another App's suite. No webhook writes that record,
// so the head is left unread for a read after a wait, and the pass after it, inside the wait, holds
// it and reads nothing. The control is a pass that forgets the wait, which reads the head again at once.
func TestAPassReadsAnUnreadHeadNoWebhookReachedAndItSettles(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	h.besideAListenerThatMarksRecords()
	h.listHead()
	h.github.setCheckRuns(gitHubRepository, headSHA,
		checkRun(1, "ci-ok", "completed", "failure", otherApp, "2026-11-05T03:01:00Z"),
		checkRun(2, "pr-title", "completed", "success", otherApp, "2026-11-05T03:01:10Z"),
	)
	h.github.setCheckSuites(gitHubRepository, headSHA,
		checkSuite(900, "completed", "failure", githubActionsApp, "2026-11-05T03:01:20Z"),
		checkSuite(901, "completed", "success", otherApp, "2026-11-05T03:01:30Z"),
	)
	settlements := h.subscribe()

	h.pass()

	settled := h.settlement(settlements, "after the pass")
	if settled.Number != pullNumber || settled.SHA != headSHA {
		t.Fatalf("the settlement is of %s at %s, want %s at %s", settled.Number, settled.SHA, pullNumber, headSHA)
	}
	if settled.Failed.Count != 1 || len(settled.FailingChecks) != 1 || settled.FailingChecks[0].Name != "ci-ok" {
		t.Fatalf("settlement = %+v, want ci-ok among its failing checks", settled)
	}
	requireActionsSuiteOnly(t, h, "900", "901")
	if read := h.ciReadSHA(gitHubRepository, 7); read != "" {
		t.Fatalf("a head whose record no webhook writes is stamped read at %q", read)
	}
	line := h.passLine()
	if number(t, line, "heads_unread") != 1 || number(t, line, "heads") != 1 || number(t, line, "records") != 1 || number(t, line, "requests") != 2 {
		t.Fatalf("the pass line is %v, want one unread head taken up, read in two requests and its record changed", line)
	}

	sent := h.github.count()
	h.pass()
	if more := h.github.count() - sent; more != 0 {
		t.Fatalf("the pass after the head was taken up sent GitHub %d requests, want none: %+v", more, h.github.received()[sent:])
	}
	if line := h.passLine(); number(t, line, "heads_unread") != 0 || number(t, line, "heads_held") != 1 {
		t.Fatalf("the pass inside the wait took up %v heads and held %v, want none taken up and one held", line["heads_unread"], line["heads_held"])
	}
}

// A head whose webhooks made its record is stamped read with no GitHub call at all: the record is
// the webhooks' answer, and a read of it is the listener's to ask for if it holds the head on a
// run whose end may be lost (cistore's read requests). The control is a head with no record beside
// it, which the same pass does read.
func TestAPassStampsAHeadItsWebhooksRecordedWithNoGitHubRead(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	recorded, unrecorded := head(51), head(52)
	h.listHeads(recorded, unrecorded)
	run := atHead(gitHubRepository, recorded.sha, checkRun(1, "ci-ok", "completed", "success", otherApp, "2026-11-05T03:01:00Z"))
	h.post("check_run", webhookFor("check_run", run, recorded.number), "d1")
	h.github.setCheckRuns(gitHubRepository, unrecorded.sha, atHead(gitHubRepository, unrecorded.sha, checkRun(2, "ci-ok", "completed", "success", otherApp, "2026-11-05T03:01:00Z")))
	if state := h.stateAt(gitHubRepository, recorded.number, recorded.sha); state == nil {
		t.Fatal("the webhook left the head no record")
	}

	h.pass()

	if asked := h.github.sincePath(0, runsOf(recorded)); len(asked) != 0 {
		t.Fatalf("the pass read the check runs of the head its webhooks recorded: %+v", asked)
	}
	if asked := h.github.sincePath(0, runsOf(unrecorded)); len(asked) != 1 {
		t.Fatalf("the pass read the check runs of the head with no record %d times, want once", len(asked))
	}
	if read := h.ciReadSHA(gitHubRepository, recorded.number); read != recorded.sha {
		t.Fatalf("the head its webhooks recorded is stamped read at %q, want %q", read, recorded.sha)
	}
	if read := h.ciReadSHA(gitHubRepository, unrecorded.number); read != "" {
		t.Fatalf("the head whose record only the pass's read wrote is stamped read at %q, want it read again on the wait", read)
	}
	if line := h.passLine(); number(t, line, "heads_unread") != 2 || number(t, line, "heads_recorded") != 1 || number(t, line, "heads") != 1 {
		t.Fatalf("the pass line is %v, want two heads taken up, one recorded already and one read", line)
	}
}

// A head is taken up only once its event is UnreadGrace old, so its own webhooks have reached the
// listener first: a head whose event is moments old is neither taken up nor stamped. A new head
// commit of a pull request a pass took up is unread again, with no writer saying so: the row's head
// moved and its CI read did not. A closed and a merged pull request are taken up by no pass.
func TestAPassTakesUpAnOpenHeadOnlyOnceItsGraceHasRunOutAndOnlyAtANewCommit(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	fresh, closed, merged := head(61), head(62), head(63)
	pushed := head(64)
	for _, pull := range []fakePull{fresh, pushed} {
		run := atHead(gitHubRepository, pull.sha, checkRun(pull.number, "ci-ok", "completed", "success", otherApp, "2026-11-05T03:01:00Z"))
		h.post("check_run", webhookFor("check_run", run, fresh.number), fmt.Sprintf("d%d", pull.number))
	}
	// Both sides of the ten-minute grace are the database's clock: the pass judges an event's age
	// by its now() (headsQueryOrder), and each event below is read from that same now(), the fresh
	// one at it and each one past the grace an hour more than UnreadGrace before it. So the test
	// judges no moment of its own clock against another clock.
	justNow := h.databaseTime(0)
	pastGrace := h.databaseTime(UnreadGrace + time.Hour)
	h.seedHead(gitHubRepository, fresh.number, fresh.sha, "open", justNow)
	h.seedHead(gitHubRepository, closed.number, closed.sha, "closed", pastGrace)
	h.seedHead(gitHubRepository, merged.number, merged.sha, "merged", pastGrace)

	h.pass()

	if sent := h.github.count(); sent != 0 {
		t.Fatalf("the pass sent GitHub %d requests for a head inside its grace, a closed and a merged one: %+v", sent, h.github.received())
	}
	if read := h.ciReadSHA(gitHubRepository, fresh.number); read != "" {
		t.Fatalf("a head inside its grace is stamped read at %s", read)
	}

	// The grace runs out. An older event's write is refused as stale (UpsertPullRequestHead keeps
	// the newest event), so the row's event is moved back as time passing would.
	if _, err := h.pool.Exec(h.ctx, `update pull_request_heads set event_at = $3 where repo = $1 and number = $2`,
		gitHubRepository, fresh.number, pastGrace); err != nil {
		t.Fatalf("move the head's event back past its grace: %v", err)
	}
	h.pass()
	if read := h.ciReadSHA(gitHubRepository, fresh.number); read != fresh.sha {
		t.Fatalf("the head past its grace is stamped read at %q, want %q", read, fresh.sha)
	}
	if line := h.passLine(); number(t, line, "heads_unread") != 1 {
		t.Fatalf("the pass past the grace took up %v heads, want one", line["heads_unread"])
	}

	// The pull request is pushed to: a new head commit is unread again. Its event is a minute after
	// the row's, so the write is the newer and applies, and it is still past the grace.
	h.seedHead(gitHubRepository, fresh.number, pushed.sha, "open", pastGrace.Add(time.Minute))
	if read := h.ciReadSHA(gitHubRepository, fresh.number); read != fresh.sha {
		t.Fatalf("the head write touched the CI read: %q, want it left at %q", read, fresh.sha)
	}
	h.pass()
	if line := h.passLine(); number(t, line, "heads_unread") != 1 || number(t, line, "heads_recorded") != 1 {
		t.Fatalf("the pass after the push is %v, want the new head commit taken up and found recorded", line)
	}
	if read := h.ciReadSHA(gitHubRepository, fresh.number); read != pushed.sha {
		t.Fatalf("the new head is stamped read at %q, want %q", read, pushed.sha)
	}
}

// A read of an unread head records by the record's own rules, which every read shares (record):
// a run GitHub has not finished holds the head. The read records completed Actions suites,
// not queued suites or suites of another App. It drops untrusted verdict checks and records
// commit statuses if the token can read them. No webhook writes the record, so the head
// stays unread for the next pass and the pass counts it as waiting.
func TestAReadOfAnUnreadHeadKeepsTheRecordsRules(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	h.github.setGrant(map[string]string{"checks": "read", "contents": "read", "metadata": "read", "pull_requests": "read", "statuses": "read"})
	h.listHead()
	h.github.setCheckRuns(gitHubRepository, headSHA,
		checkRun(1, "build", "completed", "success", otherApp, "2026-11-05T03:01:00Z"),
		unfinished(checkRun(2, "deploy", "in_progress", "", otherApp, "2026-11-05T03:02:00Z")),
		checkRun(3, "tester", "completed", "success", otherApp, "2026-11-05T03:03:00Z"),
	)
	h.github.setCheckSuites(gitHubRepository, headSHA,
		checkSuite(900, "queued", "", githubActionsApp, "2026-11-05T03:00:00Z"),
		checkSuite(901, "completed", "success", githubActionsApp, "2026-11-05T03:01:05Z"),
		checkSuite(902, "completed", "success", otherApp, "2026-11-05T03:01:10Z"),
	)
	h.github.setStatuses(gitHubRepository, headSHA,
		object{"context": "ci", "state": "failure", "created_at": "2026-11-05T03:01:30Z", "target_url": "https://example.invalid/ci", "description": "red"},
		object{"context": "local/lint", "state": "pending", "created_at": "2026-11-05T03:01:40Z"},
	)
	settlements := h.subscribe()

	h.pass()

	state, _, ok := h.record()
	if !ok {
		t.Fatal("the head has no record after the pass")
	}
	if got := state.Checks["deploy"]; got.Status != "in_progress" {
		t.Fatalf("the record holds deploy as %+v, want in_progress", got)
	}
	if _, held := state.Checks["tester"]; held {
		t.Fatalf("the record holds the tester verdict another App created: %+v", state.Checks)
	}
	if _, held := state.Suites["900"]; held {
		t.Fatalf("the record holds the suite that has not completed: %+v", state.Suites)
	}
	if _, held := state.Suites["901"]; !held {
		t.Fatalf("the record lacks the completed Actions suite: %+v", state.Suites)
	}
	if _, held := state.Suites["902"]; held {
		t.Fatalf("the record holds a completed suite of another App: %+v", state.Suites)
	}
	if got := state.Statuses["ci"]; got.State != "failure" {
		t.Fatalf("the record holds the ci status as %+v, want failure", got)
	}
	if _, held := state.Statuses["local/lint"]; held {
		t.Fatalf("the record holds a pending status: %+v", state.Statuses)
	}
	h.noSettlement(settlements, "while the record holds a running deploy")
	if read := h.ciReadSHA(gitHubRepository, 7); read != "" {
		t.Fatalf("a head whose record no webhook writes is stamped read at %q", read)
	}
	if line := h.passLine(); number(t, line, "heads_waiting") != 1 {
		t.Fatalf("the pass line is %v, want the head waiting", line)
	}
}

// A read whose write of the runs did not land leaves the head unread and writes nothing more of
// it, no suite: a suite written alone would re-arm a record that lacks the runs GitHub holds. A
// pass before the verify loop's wait passes reads nothing of it; the pass after it, whose write
// lands, records the head whole and it settles. The control is a pass that ignored the failed
// write, which would count the head waiting on the unrecorded wait rather than failed.
func TestARunWriteThatDidNotLandLeavesTheHeadUnread(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.listHead()
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "ci-ok", "completed", "success", otherApp, "2026-11-05T03:01:00Z"))
	h.github.setCheckSuites(gitHubRepository, headSHA,
		checkSuite(900, "completed", "success", githubActionsApp, "2026-11-05T03:01:05Z"),
		checkSuite(901, "completed", "success", otherApp, "2026-11-05T03:01:10Z"),
	)
	h.failWrites(1)

	h.pass()

	if _, _, ok := h.record(); ok {
		t.Fatal("a pass whose run write failed left the head a record: a suite was written without the runs")
	}
	if read := h.ciReadSHA(gitHubRepository, 7); read != "" {
		t.Fatalf("a head whose write failed is stamped read at %s", read)
	}
	if line := h.passLine(); number(t, line, "heads_failed") != 1 {
		t.Fatalf("the pass line is %v, want the head counted failed", line)
	}

	sent := h.github.count()
	h.pass()
	if more := h.github.count() - sent; more != 0 {
		t.Fatalf("a pass inside the wait sent GitHub %d requests for the head whose write failed", more)
	}
	settlements := h.subscribe()
	advance(verifyRetryAfter(1))
	h.pass()
	h.settlement(settlements, "after the pass whose write landed")
	requireActionsSuiteOnly(t, h, "900", "901")
	if line := h.passLine(); number(t, line, "heads_failed") != 0 || number(t, line, "records") != 1 {
		t.Fatalf("the pass whose write landed is %v, want the head's record written and nothing failed", line)
	}
}

func requireActionsSuiteOnly(t *testing.T, h *harness, actions, other string) {
	t.Helper()
	state, _, ok := h.record()
	if !ok {
		t.Fatal("the pass left no record")
	}
	if _, held := state.Suites[actions]; !held {
		t.Fatalf("the record lacks the completed Actions suite %s: %+v", actions, state.Suites)
	}
	if _, held := state.Suites[other]; held {
		t.Fatalf("the record holds completed suite %s of another App: %+v", other, state.Suites)
	}
}

// A read GitHub gave up on (a 502) leaves the head unread, and one no later read mends (a 404 of
// the commit) gives the head up: it is stamped, named at WARN and counted, so it does not hold the
// front of every pass. Both are failures of the pass's attempt (githubreads). The head GitHub
// answered 502 for is read once, then by no pass until the verify loop's wait after one failure
// has passed, and then read again and recorded. The passes run beside a listener that marks
// records (besideAListenerThatMarksRecords).
func TestAReadGitHubFailedIsLeftUnreadAndOneItRefusesIsGivenUp(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.besideAListenerThatMarksRecords()
	reads := &readRecorder{}
	h.reconciler.GitHubReads = reads.record
	gaveUp, refused := head(71), head(72)
	h.listHeads(gaveUp, refused)
	h.github.setCheckRuns(gitHubRepository, gaveUp.sha, atHead(gitHubRepository, gaveUp.sha, checkRun(1, "ci-ok", "completed", "success", otherApp, "2026-11-05T03:01:00Z")))
	h.github.failNext(runsOf(gaveUp))
	h.github.answerStatus(runsOf(refused), http.StatusNotFound)

	h.pass()

	if read := h.ciReadSHA(gitHubRepository, gaveUp.number); read != "" {
		t.Fatalf("the head GitHub answered 502 for is stamped read at %s, want it unread for the next pass", read)
	}
	if read := h.ciReadSHA(gitHubRepository, refused.number); read != refused.sha {
		t.Fatalf("the head GitHub answered 404 for is stamped read at %q, want %q: no later read mends it", read, refused.sha)
	}
	line := h.passLine()
	if number(t, line, "heads_failed") != 1 || number(t, line, "heads_given_up") != 1 {
		t.Fatalf("the pass line is %v, want one head failed and one given up", line)
	}
	if !h.logged("ci reconcile gave up a head") {
		t.Fatalf("the head given up is named at no line:\n%s", h.logs.String())
	}
	got := reads.take()
	if len(got) != 1 || got[0].read != githubreads.CIReconcile || got[0].succeeded || !strings.Contains(got[0].cause, "502") {
		t.Fatalf("the pass recorded %+v, want one failed attempt whose cause is the 502", got)
	}

	advance(verifyRetryAfter(1) - time.Second)
	h.pass()
	if asked := h.github.sincePath(0, runsOf(gaveUp)); len(asked) != 1 {
		t.Fatalf("the head GitHub answered 502 for was read %d times before its wait passed, want once", len(asked))
	}
	if line := h.passLine(); number(t, line, "heads_held") != 1 || number(t, line, "heads_unread") != 0 {
		t.Fatalf("the pass line inside the wait is %v, want the head held and none taken up", line)
	}
	reads.take()

	advance(time.Second)
	h.pass()
	if asked := h.github.sincePath(0, runsOf(gaveUp)); len(asked) != 2 {
		t.Fatalf("the head GitHub answered 502 for was read %d times once its wait passed, want twice", len(asked))
	}
	if state := h.stateAt(gitHubRepository, gaveUp.number, gaveUp.sha); state == nil || len(state.Checks) != 1 {
		t.Fatalf("the pass after the wait left the head GitHub answered the record %+v, want its one run", state)
	}
	if got := reads.take(); len(got) != 1 || !got[0].succeeded {
		t.Fatalf("the pass GitHub answered recorded %+v, want one succeeded attempt", got)
	}
}

// A limit already in force on the App ends a pass before it sends GitHub anything, and leaves the
// unread head unread.
func TestALimitInForceEndsThePassBeforeItReadsGitHub(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	h.listHead()
	if err := h.reconciler.Limits.Record(h.ctx, githubapp.AppScope, time.Hour); err != nil {
		t.Fatalf("record a limit on the App: %v", err)
	}

	h.pass()

	if sent := h.github.count(); sent != 0 {
		t.Fatalf("the pass sent GitHub %d requests under a limit in force: %+v", sent, h.github.received())
	}
	if line := h.passLine(); line["rate_limited"] != true || line["rate_limit_scope"] != githubapp.AppScope {
		t.Fatalf("the pass line is %v, want it rate-limited on app", line)
	}
	if read := h.ciReadSHA(gitHubRepository, 7); read != "" {
		t.Fatalf("a pass a limit ended stamped the head read at %s", read)
	}
}

// Beside a listener that marks records (besideAListenerThatMarksRecords), a fork's head whose CI
// starts late -- a workflow waiting for a person to approve the run -- has no record (its webhooks
// name no pull request) and its first read finds no check run. The pass leaves it unread rather
// than stamping it, holds it out of the passes inside UnrecordedRetry, and reads it again once the
// wait has passed; GitHub then holds a completed run, which that read records, and the head
// settles. It stays unread, read again on the doubled wait, since no webhook writes its record.
// The control is a stamp after any read that landed, under which no later pass reads the head and
// no record appears.
func TestAForkHeadWhoseFirstReadFindsNoRunIsReadAgainAfterAWait(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.besideAListenerThatMarksRecords()
	h.listHead()
	settlements := h.subscribe()

	h.pass()

	if _, _, ok := h.record(); ok {
		t.Fatal("a read that found no check run left the head a record")
	}
	if read := h.ciReadSHA(gitHubRepository, 7); read != "" {
		t.Fatalf("a head whose read recorded nothing is stamped read at %s", read)
	}
	if line := h.passLine(); number(t, line, "heads_waiting") != 1 {
		t.Fatalf("the pass line is %v, want the head counted waiting", line)
	}

	advance(UnrecordedRetry / 2)
	sent := h.github.count()
	h.pass()
	if more := h.github.count() - sent; more != 0 {
		t.Fatalf("a pass inside the wait sent GitHub %d requests for the waiting head", more)
	}
	if line := h.passLine(); number(t, line, "heads_held") != 1 {
		t.Fatalf("the pass line inside the wait is %v, want the head held", line)
	}

	// The person approves the run and it completes.
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "ci-ok", "completed", "success", otherApp, "2026-11-05T04:01:00Z"))
	advance(UnrecordedRetry / 2)
	h.pass()

	if settled := h.settlement(settlements, "after the pass that read the late run"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want ci-ok passed", settled)
	}
	if read := h.ciReadSHA(gitHubRepository, 7); read != "" {
		t.Fatalf("a fork head is stamped read at %q after its late run was recorded, want it read again on the wait", read)
	}
	advance(2*UnrecordedRetry - time.Second)
	sent = h.github.count()
	h.pass()
	if more := h.github.count() - sent; more != 0 {
		t.Fatalf("a pass inside the doubled wait sent GitHub %d requests", more)
	}
}

// Beside a listener that marks records (besideAListenerThatMarksRecords), a head no webhook reached
// whose read finds a check run GitHub has not finished is recorded and left unread: no webhook has
// marked its record (cistore's State.Webhook), so no webhook will write the run's end, and the
// listener asks no read of it. A pass inside the wait sends GitHub nothing; the pass after it reads
// the head again, finds the run ended, and the head settles. It is still not stamped, since no
// webhook has marked its record yet. The control is a pass that stamps a head once its record holds
// a check run, under which the run's end never reaches the record.
func TestAHeadWhoseRecordNoWebhookWritesIsReadAgainOnThePassesWait(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.besideAListenerThatMarksRecords()
	h.listHead()
	settlements := h.subscribe()
	h.github.setCheckRuns(gitHubRepository, headSHA, unfinished(checkRun(1, "ci-ok", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))

	h.pass()

	h.noSettlement(settlements, "while the run is unfinished")
	if state, _, ok := h.record(); !ok || state.Webhook {
		t.Fatalf("the record the read made is %+v (held %t), want it without the webhook mark", state, ok)
	}
	if read := h.ciReadSHA(gitHubRepository, 7); read != "" {
		t.Fatalf("a head whose record no webhook writes is stamped read at %q", read)
	}
	advance(UnrecordedRetry - time.Second)
	sent := h.github.count()
	h.pass()
	if more := h.github.count() - sent; more != 0 {
		t.Fatalf("a pass inside the wait sent GitHub %d requests", more)
	}

	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "ci-ok", "completed", "success", otherApp, "2026-11-05T05:01:00Z"))
	advance(time.Second)
	h.pass()
	if settled := h.settlement(settlements, "after the pass that found the run ended"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want ci-ok passed", settled)
	}
	if read := h.ciReadSHA(gitHubRepository, 7); read != "" {
		t.Fatalf("a settled head whose record no webhook writes is stamped read at %q, want it read again on the wait", read)
	}
}

// A fork head's first read records a red run; a person reruns the job and GitHub then holds it
// green. Nothing tells the listener: the rerun's webhooks name no pull request. The pass reads the
// head again on its own wait, records the green rerun, and the head settles again, green. The
// control is a pass that stamps a head once its record holds a check run, under which no later
// pass reads it and the head stays red.
func TestAForkHeadsRerunReachesTheRecordAtThePassesNextRead(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.listHead()
	settlements := h.subscribe()
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "test", "completed", "failure", otherApp, "2026-11-05T03:01:00Z"))

	h.pass()

	if settled := h.settlement(settlements, "after the first read"); settled.Failed.Count != 1 {
		t.Fatalf("settlement = %+v, want test failing", settled)
	}
	// The rerun: a new run of the same name, green.
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(2, "test", "completed", "success", otherApp, "2026-11-05T04:01:00Z"))
	advance(UnrecordedRetry)
	h.pass()

	settled := h.settlement(settlements, "after the read that followed the rerun")
	if settled.Passed.Count != 1 || settled.Failed.Count != 0 {
		t.Fatalf("settlement = %+v, want the rerun's test passing", settled)
	}
}

// A head open at deploy whose record was written without the webhook mark, holding a red check
// run, is read rather than stamped: no webhook of this release has said that webhooks keep it, so
// it may be a fork head's that only Dispatch's reads change. The read brings the green rerun GitHub
// holds now, and the head stays unread for a read after the wait. Once a webhook of the head marks
// the record, the pass after the wait stamps it with no GitHub call. The control is the rule that a
// record carries its head unless a read made it, under which the first pass stamps the head with no
// read and the rerun never reaches the record.
func TestAHeadWhoseRecordNoWebhookMarkedIsReadRatherThanStamped(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.listHead()
	h.putOlderListenerRecord(cistore.State{
		Checks: map[string]cistore.Check{
			"test": {Name: "test", CheckRunID: 1, Status: "completed", Conclusion: "failure", ObservedAt: "2026-11-05T03:01:00Z"},
		},
		Suites:      map[string]cistore.Suite{},
		LastEventAt: h.ciClock.Now().UnixMilli(),
	})
	rerun := checkRun(2, "test", "completed", "success", otherApp, "2026-11-05T04:01:00Z")
	h.github.setCheckRuns(gitHubRepository, headSHA, rerun)

	h.pass()

	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 1 {
		t.Fatalf("the pass read the check runs of the head with an unmarked record %d times, want once", len(asked))
	}
	if state, _, ok := h.record(); !ok || state.Checks["test"].Conclusion != "success" || state.Webhook {
		t.Fatalf("the record after the read is %+v (held %t), want the green rerun and no webhook mark", state, ok)
	}
	if read := h.ciReadSHA(gitHubRepository, 7); read != "" {
		t.Fatalf("a head whose record no webhook marked is stamped read at %q", read)
	}

	h.post("check_run", webhookBody("check_run", atHead(gitHubRepository, headSHA, checkRun(2, "test", "completed", "success", otherApp, "2026-11-05T04:01:00Z"))), "d1")
	if state, _, ok := h.record(); !ok || !state.Webhook {
		t.Fatalf("the record after the head's webhook is %+v (held %t), want it marked", state, ok)
	}
	advance(UnrecordedRetry)
	sent := h.github.count()
	h.pass()
	if more := h.github.count() - sent; more != 0 {
		t.Fatalf("the pass after the webhook marked the record sent GitHub %d requests, want none: %+v", more, h.github.received()[sent:])
	}
	if read := h.ciReadSHA(gitHubRepository, 7); read != headSHA {
		t.Fatalf("the head whose record a webhook marked is stamped read at %q, want %q", read, headSHA)
	}
}

// githubActionsApp is GitHub Actions' own App id, which its check suites carry.
const githubActionsApp = 15368

// GitHub's answer for a fork's pull request whose workflow waits for a person to approve it:
// GitHub Actions' suite completed with the conclusion action_required, no run
// (latest_check_runs_count 0) and no pull request listed, beside a workflow that needed no approval
// and passed. The pass records both, and the record holds the head (cistore's suiteHolds), so no
// settlement is published, green or otherwise. No webhook writes a fork head's record, so the pass
// reads the head again on its own wait; once the person approves and GitHub holds the approved
// suite's failed run, that read writes it, and the head settles red, naming the failure. The
// control is a hold rule that holds no completed suite, under which the first pass publishes a
// green settlement.
func TestAWorkflowRunWaitingForApprovalHoldsTheHeadUntilItsRunIsRead(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.listHead()
	settlements := h.subscribe()
	waiting := checkSuite(900, "completed", "action_required", githubActionsApp, "2026-11-30T05:32:05Z")
	waiting["latest_check_runs_count"] = 0
	waiting["pull_requests"] = []any{}
	ran := checkSuite(901, "completed", "success", githubActionsApp, "2026-11-30T05:33:00Z")
	ran["latest_check_runs_count"] = 1
	ran["pull_requests"] = []any{}
	lint := checkRun(1, "lint", "completed", "success", otherApp, "2026-11-30T05:33:00Z")
	h.github.setCheckRuns(gitHubRepository, headSHA, lint)
	h.github.setCheckSuites(gitHubRepository, headSHA, waiting, ran)

	h.pass()

	h.noSettlement(settlements, "while a workflow run waits for approval")
	state, _, ok := h.record()
	if !ok || state.Suites["900"].Conclusion != "action_required" {
		t.Fatalf("the record holds the suites %+v, want suite 900 waiting for approval", state.Suites)
	}

	// The person approves the run; GitHub runs the suite, and its job fails.
	approved := checkSuite(900, "completed", "failure", githubActionsApp, "2026-11-30T06:10:00Z")
	approved["latest_check_runs_count"] = 1
	approved["pull_requests"] = []any{}
	h.github.setCheckRuns(gitHubRepository, headSHA, lint, checkRun(2, "test", "completed", "failure", otherApp, "2026-11-30T06:09:00Z"))
	h.github.setCheckSuites(gitHubRepository, headSHA, approved, ran)
	advance(UnrecordedRetry)
	h.pass()

	settled := h.settlement(settlements, "after the read that followed the approval")
	if settled.Failed.Count != 1 || len(settled.FailingChecks) != 1 || settled.FailingChecks[0].Name != "test" {
		t.Fatalf("settlement = %+v, want the approved suite's test run failing", settled)
	}
}

// GitHub's answer for a head in the pull request's own repository where a bot's review started a
// workflow that waits for approval nobody gives: GitHub Actions' suite completed with the
// conclusion action_required and no run, listing its pull request, beside a workflow that ran and
// passed.
// With ENVOY_CI_VERIFY on, as in production, the verify read before the announcement records that
// suite, and the head settles green on the run that passed: the suite lists its pull request, so it
// holds nothing. The control is a hold that ignores the pull request GitHub listed, under which
// the head never settles.
func TestASameRepositoryHeadsBotReviewWaitDoesNotHoldItsSettlement(t *testing.T) {
	t.Parallel()
	h := newVerifyHarness(t, verdictAppID)
	h.listHead()
	settlements := h.subscribe()
	waiting := checkSuite(900, "completed", "action_required", githubActionsApp, "2026-11-30T05:32:05Z")
	waiting["latest_check_runs_count"] = 0
	waiting["pull_requests"] = []any{object{"number": float64(7)}}
	ran := checkSuite(901, "completed", "success", githubActionsApp, "2026-11-30T05:33:00Z")
	ran["latest_check_runs_count"] = 1
	ran["pull_requests"] = []any{object{"number": float64(7)}}
	lint := checkRun(1, "lint", "completed", "success", otherApp, "2026-11-30T05:33:00Z")
	h.github.setCheckRuns(gitHubRepository, headSHA, lint)
	h.github.setCheckSuites(gitHubRepository, headSHA, waiting, ran)
	h.post("check_run", webhookBody("check_run", lint), "d1")

	settled := h.settleThroughVerify(settlements)

	if settled.Passed.Count != 1 || settled.Failed.Count != 0 {
		t.Fatalf("settlement = %+v, want lint passed", settled)
	}
	if state, _, ok := h.record(); !ok || state.Suites["900"].Conclusion != "action_required" {
		t.Fatalf("the record holds the suites %+v, want the verify read to have recorded suite 900", state.Suites)
	}
}

// A head no webhook recorded whose read has more check runs than the record's bound is written as
// an empty record marked overflowed (cistore's write), which carries its head (CarriesHead): no
// later read mends an overflow, so the pass stamps the head and reads it no more. The control is a
// CarriesHead that leaves out the overflow, under which the pass leaves the head unread and reads
// it again at each wait, each read refused as the first was.
func TestAHeadWhoseReadPassesTheRecordBoundIsStampedAndNotReadAgain(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.listHead()
	// Job names at the envelope text cap, in a character that costs six bytes in the record: 60 of
	// them pass the record's 384 KiB bound.
	runs := make([]object, 0, 60)
	for i := range 60 {
		runs = append(runs, checkRun(int64(1000+i), fmt.Sprintf("%s%04d", strings.Repeat("<", 2044), i), "completed", "success", otherApp, "2026-11-30T05:33:00Z"))
	}
	h.github.setCheckRuns(gitHubRepository, headSHA, runs...)

	h.pass()

	if state, _, ok := h.record(); !ok || !state.Overflowed {
		t.Fatalf("the record after a read past its bound is %+v (held %t), want it marked overflowed", state, ok)
	}
	if read := h.ciReadSHA(gitHubRepository, 7); read != headSHA {
		t.Fatalf("a head whose record overflowed is stamped read at %q, want %q", read, headSHA)
	}
	advance(UnrecordedRetryMax)
	sent := h.github.count()
	h.pass()
	if more := h.github.count() - sent; more != 0 {
		t.Fatalf("a pass after the overflowed head was stamped sent GitHub %d requests", more)
	}
}

// The verify loop's reads of the listener's read requests count under the CI reconcile's caller
// kind, as the pass's own reads do, so the rate reading's ci_reconcile count is what the CI
// reconcile costs. The control is the same read untagged, whose calls count as other.
func TestReadRequestCallsCountUnderTheCIReconcileCallerKind(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	// The counter judges each window by the reset the stand-in names, stamped from the stand-in's
	// clock: on the wall clock that reset is long past, and the counter would count no call.
	counter := githubrate.NewCounterWithClock(h.github.clock.Now)
	h.github.countable = true
	h.reconciler.GitHub = h.github.client(h.reconciler.Limits, githubapp.WithRateCounter(counter))
	h.listHead()
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "ci-ok", "completed", "success", otherApp, "2026-11-05T03:01:00Z"))
	h.writeReadRequest(fakePull{number: 7, sha: headSHA})

	h.verifyPass()

	if listed := h.readRequests(); len(listed) != 0 {
		t.Fatalf("the read request was not answered: %+v", listed)
	}
	core, _ := counter.Own(strconv.FormatInt(h.github.installationID(), 10))
	if core[string(githubreads.CIReconcile)] != 2 || core[githubrate.Other] != 0 {
		t.Fatalf("the read request's calls counted %v, want its two reads (check runs, check suites) under %s and none under %s",
			core, githubreads.CIReconcile, githubrate.Other)
	}
}

// A row a rename pair maps is stored lower-cased, while the listener keys a webhook's record by
// GitHub's own case. The pass keys by the name the head's read answers -- each check suite carries
// its repository's full_name -- so the head's webhook record is the one it finds and writes, and
// it stamps the head; it remembers the name, so the row's next head is found with no GitHub read.
// The control is a pass keyed by the row's name, which writes a second record under the
// lower-case key and finds no webhook record.
func TestAPassKeysRecordsByTheNameGitHubGivesTheRepository(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	const row = "acme/widgets"
	h.github.setRepository(row, gitHubRepository, repositoryID)
	first, second := head(81), head(82)
	for _, pull := range []fakePull{first, second} {
		run := atHead(gitHubRepository, pull.sha, checkRun(pull.number, "ci-ok", "completed", "success", otherApp, "2026-11-05T03:01:00Z"))
		h.post("check_run", webhookFor("check_run", run, pull.number), fmt.Sprintf("d%d", pull.number))
		h.github.setCheckRuns(row, pull.sha, run)
		suite := checkSuite(900+pull.number, "completed", "success", otherApp, "2026-11-05T03:01:05Z")
		suite["repository"] = object{"full_name": gitHubRepository}
		h.github.setCheckSuites(row, pull.sha, suite)
	}
	h.seedHead(row, first.number, first.sha, "open", longAgo)

	h.pass()

	if state := h.stateAt(row, first.number, first.sha); state != nil {
		t.Fatalf("the pass wrote a record under the row's lower-case name: %+v", state)
	}
	if read := h.ciReadSHA(row, first.number); read != first.sha {
		t.Fatalf("the head whose webhook record the pass found is stamped read at %q, want %q", read, first.sha)
	}
	h.seedHead(row, second.number, second.sha, "open", longAgo)
	sent := h.github.count()
	h.pass()
	if more := h.github.count() - sent; more != 0 {
		t.Fatalf("the row's next head was read from GitHub (%d requests), want it found under the name the pass learned", more)
	}
	if read := h.ciReadSHA(row, second.number); read != second.sha {
		t.Fatalf("the row's next head is stamped read at %q, want %q", read, second.sha)
	}
}

// projectDefault makes repository the default repository of a project of its own.
func (h *harness) projectDefault(repository string) {
	h.t.Helper()
	if _, err := h.pool.Exec(h.ctx, `
		insert into projects (key, name, default_assignee, default_repo) values ($1, 'CI reconcile', 'alice', $2)
	`, fmt.Sprintf("CIR%d", h.projects()+1), repository); err != nil {
		h.t.Fatalf("make %s a project's default repository: %v", repository, err)
	}
}

// projects is how many projects the harness's database holds.
func (h *harness) projects() int {
	h.t.Helper()
	var count int
	if err := h.pool.QueryRow(h.ctx, `select count(*) from projects`).Scan(&count); err != nil {
		h.t.Fatalf("count the projects: %v", err)
	}
	return count
}

// A project's default repository the App is installed on nowhere is named at WARN, with the other
// such repositories in one line, and at most once an hour: a pass inside the hour checks nothing,
// and the pass an hour on names it again. A repository the App is on, spelled in another case, is
// not named. The control is a check at every pass, which names it at the second pass too.
func TestAPassNamesAProjectDefaultTheAppIsMissingFromOnceAnHour(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	h.projectDefault("acme/widgets")
	h.projectDefault("acme/gone")
	const warning = "ci reconcile skipped a repository it holds no token for"

	h.pass()

	lines := h.lines(warning)
	if len(lines) != 1 || lines[0]["repositories_without_app"] != "acme/gone" || number(t, lines[0], "count") != 1 {
		t.Fatalf("the first pass logged %v, want one line naming acme/gone alone", lines)
	}
	advance(AppCheckInterval - time.Second)
	h.pass()
	if lines := h.lines(warning); len(lines) != 1 {
		t.Fatalf("a pass inside the hour logged the warning again: %v", lines)
	}
	advance(time.Second)
	h.pass()
	if lines := h.lines(warning); len(lines) != 2 {
		t.Fatalf("the pass an hour on logged %d warnings in all, want two", len(lines))
	}
}

// An installation of the App whose repositories cannot be read -- GitHub mints no token for a
// suspended one -- is named at WARN, with its account and the repositories projects default to on
// that account, which the check could not see, and the check goes on with the other
// installations: a default the App is on nowhere is still named, and a pass inside the hour checks
// nothing again. The control is a check that ends at the first installation it cannot read, under
// which no default is named and every pass warns again.
func TestAnInstallationWhoseRepositoriesCannotBeReadLeavesTheOthersChecked(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	h.github.suspendInstallation(2, "Frozen")
	h.projectDefault("acme/widgets")
	h.projectDefault("acme/gone")
	h.projectDefault("frozen/tools")
	const (
		missing    = "ci reconcile skipped a repository it holds no token for"
		unreadable = "ci reconcile did not read the repositories of an App installation"
	)

	h.pass()

	if lines := h.lines(missing); len(lines) != 1 || lines[0]["repositories_without_app"] != "acme/gone" || number(t, lines[0], "count") != 1 {
		t.Fatalf("the pass logged %v, want one line naming acme/gone alone", lines)
	}
	lines := h.lines(unreadable)
	if len(lines) != 1 || number(t, lines[0], "installation") != 2 || lines[0]["account"] != "Frozen" || lines[0]["defaults_unchecked"] != "frozen/tools" {
		t.Fatalf("the pass logged %v, want one line naming installation 2 on Frozen and frozen/tools", lines)
	}
	advance(AppCheckInterval - time.Second)
	h.pass()
	if lines, unread := h.lines(missing), h.lines(unreadable); len(lines) != 1 || len(unread) != 1 {
		t.Fatalf("a pass inside the hour logged %d missing and %d unreadable lines in all, want one each", len(lines), len(unread))
	}
}

// A read request for a head whose `synchronize` delivery was lost: Dispatch's row still holds the
// pull request's old head, learned before the listener asked, and the request names the new one.
// The verify loop reads the requested head rather than deleting the request. The control is a
// rule that deletes every request whose head the row does not hold, under which the new head is
// never read.
func TestAReadRequestForAHeadTheRowHasNotLearnedIsRead(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	old, fresh := head(83), head(84)
	h.seedHead(gitHubRepository, old.number, old.sha, "open", longAgo)
	h.github.setCheckRuns(gitHubRepository, fresh.sha, atHead(gitHubRepository, fresh.sha, checkRun(1, "ci-ok", "completed", "success", otherApp, "2026-11-05T03:01:00Z")))
	h.writeReadRequest(fakePull{number: old.number, sha: fresh.sha})

	h.verifyPass()

	if asked := h.github.sincePath(0, runsOf(fresh)); len(asked) != 1 {
		t.Fatalf("the verify loop read the head the row has not learned %d times, want once", len(asked))
	}
	if listed := h.readRequests(); len(listed) != 0 {
		t.Fatalf("the answered read request is left in the bucket: %+v", listed)
	}
}
