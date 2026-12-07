package cireconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/cistore"
	"github.com/sjawhar/envoy/internal/testwait"
)

// putOlderListenerRecord writes st as the head's record, keyed and named as the head is, at
// generation 1 and schema 1, in the form a listener that writes no mark writes it: st's Webhook and
// every suite's NoPullRequest are left false, and both fields are omitempty, so the record holds
// neither a `webhook` field nor a `no_pull_request` one. That listener's State and Suite have
// neither.
func (h *harness) putOlderListenerRecord(st cistore.State) {
	h.t.Helper()
	st.Owner, st.Repo, st.Number, st.SHA = gitHubOwner, gitHubName, pullNumber, headSHA
	st.Schema, st.Generation = 1, 1
	raw, err := json.Marshal(st)
	if err != nil {
		h.t.Fatalf("encode the record a listener of the release before writes: %v", err)
	}
	kv, err := h.bus.JS().KeyValue(bus.CIStateBucket)
	if err != nil {
		h.t.Fatalf("open the CI bucket: %v", err)
	}
	if _, err := kv.Put(cistore.Key(gitHubOwner, gitHubName, pullNumber, headSHA), raw); err != nil {
		h.t.Fatalf("store the record a listener of the release before writes: %v", err)
	}
}

// rewriteAsTheOlderListener writes the head's record again as a listener that writes no mark
// leaves it at its next write: with no `webhook` field and no `webhook_at`, and no
// `no_pull_request` on any suite. That listener decodes a record into a State that has none of
// them, so it judges the record as if none were there, and its own next write drops them. This
// listener's own rule on a record with none of them is the older one's -- suiteHolds and
// settlementReady read only a suite's status, conclusion and App where it carries no
// no_pull_request -- so the test shows the record to this listener as the older listener reads it.
// The write is a compare-and-swap at the revision it read, as that listener's writes are, and one
// another write overtook is made again from a new read; any other failure fails the test.
func (h *harness) rewriteAsTheOlderListener() {
	h.t.Helper()
	kv, err := h.bus.JS().KeyValue(bus.CIStateBucket)
	if err != nil {
		h.t.Fatalf("open the CI bucket: %v", err)
	}
	key := cistore.Key(gitHubOwner, gitHubName, pullNumber, headSHA)
	testwait.Eventually(h.t, "the older listener's write of the head's record to land", func() bool {
		entry, err := kv.Get(key)
		if err != nil {
			h.t.Fatalf("read the head's record: %v", err)
		}
		decoder := json.NewDecoder(bytes.NewReader(entry.Value()))
		decoder.UseNumber()
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			h.t.Fatalf("the head's record is not a JSON object: %v", err)
		}
		delete(record, "webhook")
		delete(record, "webhook_at")
		suites, _ := record["suites"].(map[string]any)
		for _, suite := range suites {
			if fields, ok := suite.(map[string]any); ok {
				delete(fields, "no_pull_request")
			}
		}
		value, err := json.Marshal(record)
		if err != nil {
			h.t.Fatalf("encode the head's record: %v", err)
		}
		_, err = kv.Update(key, value, entry.Revision())
		if err != nil && !bus.IsCASConflict(err) {
			h.t.Fatalf("write the head's record as the older listener writes it: %v", err)
		}
		return err == nil
	})
}

// A head whose record a listener that writes no mark wrote -- with no webhook mark, which that
// listener neither writes nor keeps, and no no_pull_request on any suite -- is held on a check run
// GitHub has not finished, and the run's completion webhook is lost. That listener asks Dispatch
// for no read of the head, so only the pass's own read brings the run's end to the record, and the
// pass that listed every open pull request read every open head at each pass of its 5-minute
// Interval. The test asserts that the pass one Interval after the first reads the head's check runs
// again, and that the head then settles green. The control is a pass that keeps the doubling wait
// beside every listener, which reads such a held head again only after UnrecordedRetry, so the pass
// one Interval on reads nothing and the head stays held on a run GitHub has finished.
func TestBesideAnOlderListenerAHeadHeldOnARunIsReadAtEachPass(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.listHead()
	settlements := h.subscribe()
	h.putOlderListenerRecord(cistore.State{
		Checks: map[string]cistore.Check{
			"deploy": {Name: "deploy", CheckRunID: 1, Status: "in_progress", ObservedAt: "2026-11-05T03:01:00Z"},
		},
		Suites:      map[string]cistore.Suite{},
		LastEventAt: h.ciClock.Now().UnixMilli(),
	})
	h.github.setCheckRuns(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))

	h.pass()

	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 1 {
		t.Fatalf("the first pass read the check runs of the head the older listener holds %d times, want once", len(asked))
	}
	h.noSettlement(settlements, "beside an older listener, while the run is unfinished")

	// GitHub finishes the run, and its completion webhook is lost.
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:06:00Z"))
	advance(Interval)
	h.pass()

	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 2 {
		t.Fatalf("beside an older listener the check runs of the head it holds were read %d times in all by the pass one Interval on, want twice: "+
			"the release before, legion-envoy-v35.68.1, read every open head at each pass of its 5-minute Interval", len(asked))
	}
	if settled := h.settlement(settlements, "after the pass that found the run ended"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want deploy passed", settled)
	}
}

// A fork head whose record a listener that writes no mark writes -- with no webhook mark, and no
// no_pull_request on GitHub Actions' suite, a field that listener's Suite does not have -- waits
// for a person to approve its workflow run. GitHub answers the suite completed with the conclusion
// action_required, no run and no pull request listed, beside a workflow that needed no approval and
// passed; the pass records both, and the older listener then writes the record again and drops
// no_pull_request. The test asserts that no settlement is published, green or otherwise: a green
// settlement here is CI GitHub has not run, the hazard of a listener that writes no mark. It
// asserts too that the pass one Interval on reads the head again, as the pass that listed every
// open pull request read every open head at each pass of its 5-minute Interval, and that once the
// person approves and GitHub holds the approved suite's failed run, a pass's read writes it and the
// head, rewritten by the older listener, settles red, naming the failure. The control is a pass
// that writes the hold only as no_pull_request, which the older listener drops, so the head settles
// green.
func TestBesideAnOlderListenerAForkHeadWaitingForApprovalNeitherSettlesNorWaits(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.listHead()
	settlements := h.subscribe()
	h.putOlderListenerRecord(cistore.State{
		Checks: map[string]cistore.Check{
			"lint": {Name: "lint", CheckRunID: 1, Status: "in_progress", ObservedAt: "2026-11-30T05:32:30Z"},
		},
		// The suite has no NoPullRequest: the pass that listed every open pull request
		// wrote it so.
		Suites: map[string]cistore.Suite{
			"900": {ID: "900", AppID: strconv.Itoa(githubActionsApp), Status: "completed", Conclusion: "action_required", ObservedAt: "2026-11-30T05:32:05Z"},
		},
		LastEventAt: h.ciClock.Now().UnixMilli(),
	})
	waiting := checkSuite(900, "completed", "action_required", githubActionsApp, "2026-11-30T05:32:05Z")
	waiting["latest_check_runs_count"] = 0
	waiting["pull_requests"] = []any{}
	ran := checkSuite(901, "completed", "success", githubActionsApp, "2026-11-30T05:33:00Z")
	ran["latest_check_runs_count"] = 1
	ran["pull_requests"] = []any{}
	// The workflow that needed no approval finished.
	lint := checkRun(1, "lint", "completed", "success", otherApp, "2026-11-30T05:33:00Z")
	h.github.setCheckRuns(gitHubRepository, headSHA, lint)
	h.github.setCheckSuites(gitHubRepository, headSHA, waiting, ran)

	h.pass()
	h.rewriteAsTheOlderListener()

	h.noSettlement(settlements, "beside an older listener, while a workflow run waits for a person to approve it")
	if state, _, ok := h.record(); !ok || state.Suites["900"].Conclusion != "action_required" {
		t.Fatalf("the record holds the suites %+v (held %t), want suite 900 waiting for approval", state.Suites, ok)
	}

	advance(Interval)
	h.pass()

	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 2 {
		t.Fatalf("beside an older listener the check runs of the fork head waiting for approval were read %d times in all by the pass one Interval on, want twice: "+
			"the release before, legion-envoy-v35.68.1, read every open head at each pass of its 5-minute Interval", len(asked))
	}

	// The person approves the run; GitHub runs the suite, and its job fails.
	approved := checkSuite(900, "completed", "failure", githubActionsApp, "2026-11-30T06:10:00Z")
	approved["latest_check_runs_count"] = 1
	approved["pull_requests"] = []any{}
	h.github.setCheckRuns(gitHubRepository, headSHA, lint, checkRun(2, "test", "completed", "failure", otherApp, "2026-11-30T06:09:00Z"))
	h.github.setCheckSuites(gitHubRepository, headSHA, approved, ran)
	advance(Interval)
	h.pass()
	h.rewriteAsTheOlderListener()

	settled := h.settlement(settlements, "beside an older listener, after the read that followed the approval")
	if settled.Failed.Count != 1 || len(settled.FailingChecks) != 1 || settled.FailingChecks[0].Name != "test" {
		t.Fatalf("settlement = %+v, want the approved suite's test run failing", settled)
	}
}

// besideAListenerThatMarksRecords makes this harness's passes run beside a listener that marks
// records, as a test of that listener's waits needs. The pass tells the listener it runs beside by
// the newest webhook mark the bucket's records hold (readMarks, besideMarks), and a bucket whose
// records hold no mark is what a listener that writes no mark leaves, so a test that wants the
// waits of a listener that marks records has that listener write a marked record first. It posts a
// check run webhook for a head of its own, whose record the listener's webhook
// route marks, seeds that head's open row with its event long ago, and runs one pass, which finds
// the mark in the bucket, finds the record carrying its head and stamps the head with no GitHub
// read; it fails the test otherwise. A test calls it before it seeds its own heads, so that pass
// takes up this head alone.
func (h *harness) besideAListenerThatMarksRecords() {
	h.t.Helper()
	marking := head(990)
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	run := atHead(gitHubRepository, marking.sha, checkRun(990, "ci-ok", "completed", "success", otherApp, "2026-11-05T03:01:00Z"))
	h.post("check_run", webhookFor("check_run", run, marking.number), "marking-listener")
	h.seedHead(gitHubRepository, marking.number, marking.sha, "open", longAgo)

	h.pass()

	if read := h.ciReadSHA(gitHubRepository, marking.number); read != marking.sha {
		h.t.Fatalf("the head whose record the listener's webhook marked is stamped read at %q, want %q", read, marking.sha)
	}
	if asked := h.github.sincePath(0, runsOf(marking)); len(asked) != 0 {
		h.t.Fatalf("the pass read the check runs of the head whose record the listener's webhook marked %d times, want none", len(asked))
	}
}

// Beside a listener that marks records, whose webhook writes mark the records, a head whose record
// no webhook marked -- here one a listener that writes no mark wrote, held on a run GitHub has not
// finished -- keeps the marking listener's waits: the pass reads it once, the pass one Interval on
// reads it not at all and counts it held, and the pass UnrecordedRetry after the read reads it
// again. The pass reads GitHub for no head whose record the bucket carries on by itself (the marked
// head), its line says it runs beside a listener that marks records, and no pass asks GitHub for a
// listing of open pull requests. The control is a pass that reads every unmarked head at each pass
// whatever the bucket holds, under which the pass one Interval on reads the head.
func TestBesideAListenerThatMarksRecordsAnUnmarkedHeadWaitsAndNoOpenPullRequestIsListed(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.besideAListenerThatMarksRecords()
	h.listHead()
	h.putOlderListenerRecord(cistore.State{
		Checks: map[string]cistore.Check{
			"deploy": {Name: "deploy", CheckRunID: 1, Status: "in_progress", ObservedAt: "2026-11-05T03:01:00Z"},
		},
		Suites:      map[string]cistore.Suite{},
		LastEventAt: h.ciClock.Now().UnixMilli(),
	})
	h.github.setCheckRuns(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))

	h.pass()

	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 1 {
		t.Fatalf("the first pass read the check runs of the unmarked head %d times, want once", len(asked))
	}

	advance(Interval)
	h.pass()

	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 1 {
		t.Fatalf("beside a listener that marks records the pass one Interval on read the unmarked head: %d reads in all, want the first alone, "+
			"since #6376 reads such a head again only after UnrecordedRetry", len(asked))
	}
	line := h.passLine()
	if line["listener_marks"] != true || number(t, line, "heads_held") != 1 || number(t, line, "heads_unread") != 0 {
		t.Fatalf("the pass line inside the wait is %v, want it beside a listener that marks records, the head held and none taken up", line)
	}

	advance(UnrecordedRetry - Interval)
	h.pass()

	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 2 {
		t.Fatalf("the pass UnrecordedRetry after the read read the unmarked head %d times in all, want twice", len(asked))
	}
	if asked := h.github.sincePath(0, runsOf(head(990))); len(asked) != 0 {
		t.Fatalf("a pass read the check runs of the head whose record the bucket carries on by itself %d times, want none", len(asked))
	}
	for _, request := range h.github.received() {
		if strings.Contains(request.url, "/pulls") {
			t.Fatalf("a pass asked GitHub for %s %s, want no listing of open pull requests", request.method, request.url)
		}
	}
}

// The pass line says whether the pass runs beside a listener that marks records (listener_marks),
// as it stood once the pass's read of the marks ended: false for a pass whose bucket holds no
// record with the webhook mark, as beside a listener that writes no mark; true for the pass that
// begins after a webhook marked a record, and for the pass after it; and false again once
// MarkWindow has passed since the webhook wrote that mark. The controls are a mode kept for good
// from the first mark, under which the last pass reads true, and one that never leaves the older
// listener, under which the second reads false.
func TestThePassLineSaysWhetherThePassRunsBesideAListenerThatMarksRecords(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.listHead()
	h.putOlderListenerRecord(cistore.State{
		Checks: map[string]cistore.Check{
			"deploy": {Name: "deploy", CheckRunID: 1, Status: "in_progress", ObservedAt: "2026-11-05T03:01:00Z"},
		},
		Suites:      map[string]cistore.Suite{},
		LastEventAt: h.ciClock.Now().UnixMilli(),
	})
	h.github.setCheckRuns(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))
	marksOf := func(why string) any {
		t.Helper()
		line := h.passLine()
		marks, ok := line["listener_marks"]
		if !ok {
			t.Fatalf("%s: the pass line has no listener_marks: %v", why, line)
		}
		return marks
	}

	h.pass()
	if marks := marksOf("the first pass"); marks != false {
		t.Fatalf("the first pass, whose bucket holds no mark, ran beside a listener that marks records (%v), want false", marks)
	}

	// A listener that marks records writes the run's end, and its webhook marks the record.
	h.post("check_run", webhookBody("check_run", atHead(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:06:00Z"))), "d1")
	advance(Interval)
	h.pass()
	if marks := marksOf("the pass after the webhook marked the record"); marks != true {
		t.Fatalf("the pass that began after a webhook marked a record says %v, want true: the bucket holds the mark", marks)
	}

	advance(Interval)
	h.pass()
	if marks := marksOf("the pass after it"); marks != true {
		t.Fatalf("the pass after the one that found the mark says %v, want true", marks)
	}

	advance(MarkWindow)
	h.pass()
	if marks := marksOf("the pass MarkWindow on"); marks != false {
		t.Fatalf("the pass MarkWindow after the webhook wrote the mark says %v, want false", marks)
	}
}

// A process of Dispatch that starts after the listener was rolled back to one that writes no mark
// remembers nothing of the listener before it, while the heads an earlier process stamped beside the
// listener that marked records stay stamped in Postgres. The rolled-back listener's write dropped
// the only mark the bucket held, so its first pass runs beside the older listener and reads every
// open head, stamped or not (openHeadsQuery): it reads the held head whose record the rolled-back
// listener wrote again without the mark, and whose completion webhook was lost, and the head
// settles green. The control is a pass beside the older listener that reads no stamped head, under
// which no pass of it takes the head up again and the head stays held on a run GitHub has finished.
func TestAProcessStartedAfterARollbackReadsAgainTheHeadsAnotherProcessStamped(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	h.listHead()
	settlements := h.subscribe()
	h.post("check_run", webhookBody("check_run", atHead(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))), "restart-1")
	h.pass()
	if read := h.ciReadSHA(gitHubRepository, 7); read != headSHA {
		t.Fatalf("beside a listener that marks records the held head is stamped read at %q, want %q", read, headSHA)
	}

	// The listener is rolled back to one that writes no mark and drops the mark at its next write; GitHub finishes
	// the run, and the completion webhook is lost. A new process of Dispatch takes the pass over.
	h.rewriteAsTheOlderListener()
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:06:00Z"))
	successor := h.replica()
	successor.Pass(h.ctx)

	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 1 {
		t.Fatalf("the first pass of the process started after the rollback read the held head %d times, want once", len(asked))
	}
	if settled := h.settlement(settlements, "after the new process's first pass"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want deploy passed", settled)
	}
}

// successorAt is a new process of Dispatch over this harness's database, bucket and GitHub (replica),
// whose clock stands at at until the test moves it with the function it answers, and which logs
// where the harness's own Reconciler does, so passLine reads its pass lines.
func (h *harness) successorAt(at time.Time) (*Reconciler, func(time.Duration)) {
	h.t.Helper()
	successor := h.replica()
	successor.now = func() time.Time { return at }
	successor.Logger = h.reconciler.Logger
	return successor, func(by time.Duration) { at = at.Add(by) }
}

// A new process of Dispatch beside a listener that marks records decides the listener it runs
// beside from the newest webhook mark the bucket holds, not from what it has read itself. A process
// of Dispatch has run a pass; then the listener's webhook marks the record of a head held on a run
// GitHub has not finished, and the process's next pass stamps the head with no GitHub read. Half
// an hour later, with no webhook since, a new process takes the pass over. Its first pass runs
// beside a listener that marks records (listener_marks true) and reads no head an event left
// read: GitHub is asked for none of the held head's check runs, and the head stamped before the
// restart is still stamped after it. The control is a process that decides from what it has read
// itself, taking no mark from its first read of the bucket: the new one begins beside the older
// listener and reads the held head that an event left read.
func TestANewProcessBesideAListenerThatMarkedARecordInTheLastHourClearsNoStamp(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	h.pass()
	h.post("check_run", webhookBody("check_run", atHead(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))), "restart-marks-1")
	h.listHead()
	h.pass()
	if read := h.ciReadSHA(gitHubRepository, 7); read != headSHA {
		t.Fatalf("beside a listener that marks records the held head is stamped read at %q, want %q", read, headSHA)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 0 {
		t.Fatalf("the pass read the check runs of the head whose marked record carries it %d times, want none", len(asked))
	}

	successor, _ := h.successorAt(h.ciClock.Now().Add(30 * time.Minute))
	successor.Pass(h.ctx)

	if read := h.ciReadSHA(gitHubRepository, 7); read != headSHA {
		t.Fatalf("the new process's first pass, half an hour after a webhook marked a record, left the held head at %q, want it stamped at %q", read, headSHA)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 0 {
		t.Fatalf("the new process's first pass read the check runs of the head an event left read %d times, want none", len(asked))
	}
	if line := h.passLine(); line["listener_marks"] != true || number(t, line, "heads_unread") != 0 {
		t.Fatalf("the new process's first pass line is %v, want it beside a listener that marks records and no head taken up", line)
	}
}

// A new process of Dispatch whose bucket's newest webhook mark is more than an hour old runs beside
// a listener that writes no mark from its first pass. A listener that marks records marked the
// record of one head held on a run GitHub has not finished, and a pass stamped that head; beside
// it a listener that writes no mark holds another head on an unfinished run, whose record has no
// mark. The listener is then rolled back to one that writes no mark, and no webhook writes a mark
// after that. An hour and an Interval after that mark, a new process takes the pass over. Its
// first pass runs beside the older listener (listener_marks false) and reads both held heads'
// check runs, and its pass one Interval on reads each again, as the pass that listed every open
// pull request read every open head at each pass of its 5-minute Interval; no settlement is
// published, since neither run has finished. The controls are a pass that keeps the stamp and
// reads the unmarked head only on the doubling wait, and a window of six hours after the last
// mark, under which the new process runs beside a listener that marks records and reads the marked
// head at neither pass.
func TestANewProcessBesideABucketWhoseNewestMarkIsOlderThanAnHourReadsEachHeldHeadAtEachPass(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	marked := head(990)
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	running := atHead(gitHubRepository, marked.sha, unfinished(checkRun(990, "build", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))
	h.post("check_run", webhookFor("check_run", running, marked.number), "restart-old-1")
	h.github.setCheckRuns(gitHubRepository, marked.sha, running)
	h.seedHead(gitHubRepository, marked.number, marked.sha, "open", longAgo)
	marking := h.ciClock.Now()
	h.listHead()
	settlements := h.subscribe()
	h.putOlderListenerRecord(cistore.State{
		Checks: map[string]cistore.Check{
			"deploy": {Name: "deploy", CheckRunID: 1, Status: "in_progress", ObservedAt: "2026-11-05T03:01:00Z"},
		},
		Suites:      map[string]cistore.Suite{},
		LastEventAt: h.ciClock.Now().UnixMilli(),
	})
	h.github.setCheckRuns(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))

	h.pass()
	if read := h.ciReadSHA(gitHubRepository, marked.number); read != marked.sha {
		t.Fatalf("beside a listener that marks records the head whose marked record holds it is stamped read at %q, want %q", read, marked.sha)
	}

	// From here on no listener writes a mark: the listener is rolled back to one that writes no mark. A new
	// process takes the pass over an hour and an Interval after the mark.
	successor, advance := h.successorAt(marking.Add(time.Hour + Interval))
	reads := func() (int, int) {
		return len(h.github.sincePath(0, runsOf(marked))), len(h.github.sincePath(0, checkRunsPath))
	}
	markedBefore, heldBefore := reads()
	successor.Pass(h.ctx)
	markedFirst, heldFirst := reads()
	if markedFirst == markedBefore || heldFirst == heldBefore {
		t.Fatalf("the new process's first pass, an hour and an Interval after the last mark, read the marked head %d and the unmarked one %d times, want each once: "+
			"the release before, legion-envoy-v35.68.1, read every open head at each pass of its 5-minute Interval", markedFirst-markedBefore, heldFirst-heldBefore)
	}
	if line := h.passLine(); line["listener_marks"] != false {
		t.Fatalf("the new process's first pass says listener_marks %v, want false: the bucket's newest mark is more than an hour old", line["listener_marks"])
	}

	advance(Interval)
	successor.Pass(h.ctx)
	if markedNext, heldNext := reads(); markedNext == markedFirst || heldNext == heldFirst {
		t.Fatalf("the new process's pass one Interval on read the marked head %d and the unmarked one %d times, want each again: "+
			"the release before, legion-envoy-v35.68.1, read every open head at each pass of its 5-minute Interval", markedNext-markedFirst, heldNext-heldFirst)
	}
	h.noSettlement(settlements, "while neither held head's run has finished")
}

// marksUnread is a CI record writer whose read of the bucket's webhook marks fails, as a read past
// cistore.MarksWait or one the bucket does not answer does; every other call is the writer's own.
type marksUnread struct{ Writer }

func (marksUnread) ReadMarks(context.Context, time.Time, time.Time, cistore.MarksCursor) (cistore.Marks, error) {
	return cistore.Marks{}, errors.New("the read of the webhook marks passed its bound")
}

// A process of Dispatch whose read of the CI bucket's webhook marks fails cannot tell which
// listener runs, and goes on with what its reads found before; one none of whose reads has
// succeeded takes up the unread heads by the older listener's rule and reads no stamped head.
// Another process, beside a listener that marks records, stamped the head whose marked record
// carries it. A new process whose every read of the marks fails then runs the pass beside a head a
// listener that writes no mark holds on a run whose completion webhook is lost. Its first pass
// reads that head's check runs, and so does its pass one Interval on, as the pass that listed every
// open pull request read every open head at each pass of its 5-minute Interval; the stamped head
// stays stamped and no pass reads it, each pass names the failed read at WARN and its line reads
// listener_marks false and marks_read false; and once the run has ended the next pass's read
// settles the head green. The controls are a failed read that ends the pass, under which the first
// pass reads nothing, and a process that reads the stamped heads with no read of the marks behind
// it, under which the stamped head is read.
func TestAProcessWhoseReadOfTheMarksFailsReadsEachHeldHeadAtEachPassAndClearsNoStamp(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	stamped := head(990)
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	h.post("check_run", webhookFor("check_run", atHead(gitHubRepository, stamped.sha, unfinished(checkRun(990, "build", "in_progress", "", otherApp, "2026-11-05T03:01:00Z"))), stamped.number), "unread-marks-1")
	h.seedHead(gitHubRepository, stamped.number, stamped.sha, "open", longAgo)
	earlier, _ := h.successorAt(h.ciClock.Now())
	earlier.Pass(h.ctx)
	if read := h.ciReadSHA(gitHubRepository, stamped.number); read != stamped.sha {
		t.Fatalf("beside a listener that marks records the head whose marked record carries it is stamped read at %q, want %q", read, stamped.sha)
	}

	h.listHead()
	settlements := h.subscribe()
	h.putOlderListenerRecord(cistore.State{
		Checks: map[string]cistore.Check{
			"deploy": {Name: "deploy", CheckRunID: 1, Status: "in_progress", ObservedAt: "2026-11-05T03:01:00Z"},
		},
		Suites:      map[string]cistore.Suite{},
		LastEventAt: h.ciClock.Now().UnixMilli(),
	})
	h.github.setCheckRuns(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))
	failingMarks(h.reconciler)
	wantPass := func(why string, passes int) {
		t.Helper()
		if asked := h.github.sincePath(0, checkRunsPath); len(asked) != passes {
			t.Fatalf("%s: the check runs of the held head were read %d times in all, want %d: "+
				"the pass that listed every open pull request read every open head at each pass of its 5-minute Interval", why, len(asked), passes)
		}
		if read := h.ciReadSHA(gitHubRepository, stamped.number); read != stamped.sha {
			t.Fatalf("%s: the head another process stamped is at %q, want it stamped at %q", why, read, stamped.sha)
		}
		if asked := h.github.sincePath(0, runsOf(stamped)); len(asked) != 0 {
			t.Fatalf("%s: the check runs of the stamped head were read %d times, want none: a pass with no read of the marks read a stamped head", why, len(asked))
		}
		if line := h.passLine(); line["listener_marks"] != false || line["marks_read"] != false {
			t.Fatalf("%s: the pass line is %v, want listener_marks false and marks_read false", why, line)
		}
		if warned := len(h.lines("ci reconcile did not read the webhook marks of the CI bucket")); warned != passes {
			t.Fatalf("%s: %d lines named the failed read of the marks, want one for each of the %d passes", why, warned, passes)
		}
	}

	h.pass()
	wantPass("the first pass", 1)
	advance(Interval)
	h.pass()
	wantPass("the pass one Interval on", 2)
	h.noSettlement(settlements, "while the held head's run has not finished")

	// GitHub finishes the run, and its completion webhook is lost.
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:06:00Z"))
	advance(Interval)
	h.pass()
	wantPass("the pass after the run ended", 3)
	if settled := h.settlement(settlements, "after the pass that found the run ended"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want deploy passed", settled)
	}
}

// The stamps are in the database every process shares, so beside the older listener a pass reads
// the heads another process stamped too. Process B runs a pass beside a listener that writes no
// mark. The lease then moves to process A, a listener that marks records writes the record of a
// head held on a run GitHub has not finished, and A's pass stamps that head with no GitHub read.
// The listener is rolled back: its next write drops the mark, GitHub finishes the run, and the
// completion webhook is lost. More than an hour after that mark, before A runs a pass beside the
// older listener, the lease comes back to B. B's last read of the marks began more than an hour
// before, so its read reads the bucket whole since an hour ago: its pass runs beside the older
// listener (listener_marks false), reads the held head's check runs and the head settles green.
// The control is a pass beside the older listener that reads no stamped head, under which no pass
// reads the held head again.
func TestAfterALeaseMoveThePassReadsTheHeadsAnotherProcessStampedBesideAMarkingListener(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	start := h.ciClock.Now()
	advance := h.clockAt(start)
	h.pass()
	if line := h.passLine(); line["listener_marks"] != false || line["marks_read"] != true {
		t.Fatalf("process B's first pass line is %v, want it beside a listener that writes no mark, with its read of the marks", line)
	}

	// The lease moves to A, beside a listener that marks records.
	h.listHead()
	settlements := h.subscribe()
	h.post("check_run", webhookBody("check_run", atHead(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))), "lease-1")
	marked := h.ciClock.Now()
	a, _ := h.successorAt(start.Add(Interval))
	a.Pass(h.ctx)
	if read := h.ciReadSHA(gitHubRepository, 7); read != headSHA {
		t.Fatalf("beside a listener that marks records process A left the held head at %q, want it stamped at %q", read, headSHA)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 0 {
		t.Fatalf("process A read the check runs of the head whose marked record carries it %d times, want none", len(asked))
	}

	// The listener is rolled back to one that writes no mark; GitHub finishes the run,
	// and the completion webhook is lost.
	h.rewriteAsTheOlderListener()
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:06:00Z"))
	h.noSettlement(settlements, "beside the rolled-back listener, while the run's end is not in the record")

	// More than an hour after the mark, the lease comes back to B.
	advance(marked.Sub(start) + time.Hour + Interval)
	h.pass()
	if line := h.passLine(); line["listener_marks"] != false || line["marks_read"] != true {
		t.Fatalf("process B's pass an hour and an Interval after the mark says %v, want it beside the older listener, with its read of the marks", line)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) == 0 {
		t.Fatal("process B's pass an hour and an Interval after the mark read no check run of the head process A stamped: " +
			"the server reads again each head stamped beside the listener that marked records")
	}
	if settled := h.settlement(settlements, "after process B's pass that found the run ended"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want deploy passed", settled)
	}
}

// A mark older than MarkWindow that comes back on Dispatch's own write keeps the older listener's
// round. A listener that marks records wrote the record of a head held on a run GitHub has not
// finished, and was then rolled back; the run ends and its completion webhook is lost. More than an
// hour later a new process takes the pass over. Its first read reads the bucket whole since an hour
// ago, which misses the stale marked record, so its first pass runs beside the older listener,
// reads the held head and writes the run's end into the record, which keeps the record's old mark.
// The next read, past the cursor, finds that old mark, which is newer than any the process knew but
// more than an hour old: the passes after the first run beside the older listener and each reads
// the held head once, as the round of a single open head does. The control is a mark dated by when
// the pass read it, under which the second pass runs beside a listener that marks records and reads
// the head no more.
func TestAStaleMarkThatComesBackOnDispatchsOwnWriteKeepsTheOlderListenersRound(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	h.listHead()
	h.post("check_run", webhookBody("check_run", atHead(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))), "stale-clear-1")
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:06:00Z"))

	process, advance := h.successorAt(h.ciClock.Now().Add(2 * time.Hour))
	process.Pass(h.ctx)
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 1 {
		t.Fatalf("the first pass, which reads the bucket whole, read the held head's check runs %d times, want once", len(asked))
	}
	if record := h.stateAt(gitHubRepository, 7, headSHA); record == nil || !record.Webhook || record.Checks["deploy"].Status != "completed" {
		t.Fatalf("after the first pass the held head's record is %+v, want it still marked and holding the run's end", record)
	}
	for i := range 2 {
		advance(Interval)
		process.Pass(h.ctx)
		if line := h.passLine(); line["listener_marks"] != false || line["marks_read"] != true {
			t.Fatalf("pass %d after the first says %v, want it beside a listener that writes no mark, with its read of the marks", i+1, line)
		}
		if asked := h.github.sincePath(0, checkRunsPath); len(asked) != i+2 {
			t.Fatalf("pass %d after the first left the held head's check runs read %d times in all, want %d: a mark more than an hour old that Dispatch's own write brought back stopped the older listener's round",
				i+1, len(asked), i+2)
		}
	}
}

// failingMarks makes reconciler's passes bind a CI record writer whose read of the bucket's webhook
// marks fails (marksUnread), from its next pass on.
func failingMarks(reconciler *Reconciler) {
	open := reconciler.Open
	reconciler.Open = func() (Writer, error) {
		writer, err := open()
		if err != nil {
			return nil, err
		}
		return marksUnread{writer}, nil
	}
}

// A process that served no period of the hour before a read of the marks that fails cannot tell
// which listener ran in that hour, so it reads no stamped head, as a process none of whose reads
// has succeeded reads none. Process P runs a pass beside a listener that marks records and stamps
// the head whose marked record carries it; then another process serves every period for more than
// an hour, and P's next read of the marks, which reads the bucket whole, fails. Beside it a
// listener that writes no mark holds another head on a run GitHub has not finished. P's pass and
// its pass one Interval on read that head's check runs each time, as the pass that listed every
// open pull request read every open head at each pass of its 5-minute Interval; the stamped head
// stays stamped and no pass reads it; each line reads listener_marks false and marks_read false.
// The control is a process whose failed read decides from its own last read that succeeded
// whatever the gap, under which P reads the stamped head.
func TestAProcessBackFromALeaseGapWhoseReadOfTheMarksFailsClearsNoStamp(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	stamped := head(990)
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	h.post("check_run", webhookFor("check_run", atHead(gitHubRepository, stamped.sha, unfinished(checkRun(990, "build", "in_progress", "", otherApp, "2026-11-05T03:01:00Z"))), stamped.number), "gap-failed-1")
	h.seedHead(gitHubRepository, stamped.number, stamped.sha, "open", longAgo)
	p, advance := h.successorAt(h.ciClock.Now())
	p.Pass(h.ctx)
	if read := h.ciReadSHA(gitHubRepository, stamped.number); read != stamped.sha {
		t.Fatalf("beside a listener that marks records P left the head whose marked record carries it at %q, want it stamped at %q", read, stamped.sha)
	}

	h.listHead()
	h.putOlderListenerRecord(cistore.State{
		Checks: map[string]cistore.Check{
			"deploy": {Name: "deploy", CheckRunID: 1, Status: "in_progress", ObservedAt: "2026-11-05T03:01:00Z"},
		},
		Suites:      map[string]cistore.Suite{},
		LastEventAt: h.ciClock.Now().UnixMilli(),
	})
	h.github.setCheckRuns(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))
	failingMarks(p)

	// Another process serves every period for more than an hour; then P takes a period again.
	advance(time.Hour + 2*Interval)
	for pass := 1; pass <= 2; pass++ {
		p.Pass(h.ctx)
		if asked := h.github.sincePath(0, checkRunsPath); len(asked) != pass {
			t.Fatalf("P's pass %d after the gap read the held head's check runs %d times in all, want %d: "+
				"the pass that listed every open pull request read every open head at each pass of its 5-minute Interval", pass, len(asked), pass)
		}
		if read := h.ciReadSHA(gitHubRepository, stamped.number); read != stamped.sha {
			t.Fatalf("P's pass %d after the gap left the stamped head at %q, want it stamped at %q", pass, read, stamped.sha)
		}
		if asked := h.github.sincePath(0, runsOf(stamped)); len(asked) != 0 {
			t.Fatalf("P's pass %d after the gap read the stamped head's check runs %d times, want none: a process that served no period of the last hour read a stamped head", pass, len(asked))
		}
		if line := h.passLine(); line["listener_marks"] != false || line["marks_read"] != false {
			t.Fatalf("P's pass %d after the gap says %v, want listener_marks false and marks_read false", pass, line)
		}
		advance(Interval)
	}
}

// A process that keeps serving while every read of the marks fails for an hour leaves the mode of a
// listener that marks records an hour after the newest mark it read, and runs the older listener's
// round then, stamped heads included. Process P runs a pass beside a listener that marks records,
// which marks the record of a head held on a run GitHub has not finished, and P stamps that head.
// From then on every read of the marks fails, and P runs a pass every Interval. GitHub finishes the
// run, and its completion webhook is lost. The passes in the hour after the mark run beside a
// listener that marks records (listener_marks true) and read no stamped head; the first pass past
// the hour runs beside the older listener and reads the stamped head's check runs. The control is
// a failed read that knows the last hour only through a read that succeeded in it, under which no
// pass of P reads the stamped head again.
func TestAProcessWhoseReadsOfTheMarksFailForAnHourLeavesTheMarkingMode(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	p, advance := h.stampedThenEveryReadOfTheMarksFails("hour-failed-1")

	for elapsed := Interval; elapsed < time.Hour; elapsed += Interval {
		advance(Interval)
		p.Pass(h.ctx)
		if line := h.passLine(); line["listener_marks"] != true {
			t.Fatalf("P's pass %s after the mark says listener_marks %v, want true: it read a mark less than an hour old", elapsed, line["listener_marks"])
		}
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 0 {
		t.Fatalf("in the hour after the mark P read the stamped head's check runs %d times, want none", len(asked))
	}

	advance(Interval)
	p.Pass(h.ctx)
	if line := h.passLine(); line["listener_marks"] != false || line["marks_read"] != false {
		t.Fatalf("P's pass past the hour says %v, want listener_marks false and marks_read false", line)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 1 {
		t.Fatalf("P's pass past the hour read the stamped head's check runs %d times, want once: an hour of failed reads is an hour with no mark", len(asked))
	}
}

// A period that this process served with no read of the marks, because its CI record writer did
// not bind, counts as served: an hour of failed reads with such a period in it still leaves the mode
// of a listener that marks records an hour after the newest mark read, and runs the older
// listener's round, stamped heads included. Process P runs a pass beside a listener that marks
// records, which marks the record of a head held on a run GitHub has not finished, and P stamps
// that head. From then on every read of the marks fails, P runs a pass every Interval, and the
// writer of the pass half an hour on does not bind, so that pass ends before its read. GitHub
// finishes the run, and its completion webhook is lost. No pass in the hour reads the stamped
// head; the first pass past the hour runs beside the older listener and reads its check runs. The
// control is a period counted as served only by a pass that reached its read of the marks, under
// which the pass after the unbound one begins a new run of served periods and the pass past the
// hour reads no stamped head.
func TestAnHourOfFailedReadsWithAPassThatBoundNoWriterLeavesTheMarkingMode(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	p, advance := h.stampedThenEveryReadOfTheMarksFails("unbound-1")

	for elapsed := Interval; elapsed < time.Hour; elapsed += Interval {
		advance(Interval)
		if elapsed == 30*time.Minute {
			open := p.Open
			p.Open = func() (Writer, error) { return nil, errors.New("NATS is not connected") }
			p.Pass(h.ctx)
			p.Open = open
			continue
		}
		p.Pass(h.ctx)
		if line := h.passLine(); line["listener_marks"] != true {
			t.Fatalf("P's pass %s after the mark says listener_marks %v, want true: it read a mark less than an hour old", elapsed, line["listener_marks"])
		}
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 0 {
		t.Fatalf("in the hour after the mark P read the stamped head's check runs %d times, want none", len(asked))
	}

	advance(Interval)
	p.Pass(h.ctx)
	if line := h.passLine(); line["listener_marks"] != false || line["marks_read"] != false {
		t.Fatalf("P's pass past the hour says %v, want listener_marks false and marks_read false", line)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 1 {
		t.Fatalf("P's pass past the hour read the stamped head's check runs %d times, want once: the pass that bound no writer served its period", len(asked))
	}
}

// stampedThenEveryReadOfTheMarksFails runs a pass of a new process P beside a listener that marks
// records, which marks the record of a head held on a run GitHub has not finished, so that P
// stamps the head with no GitHub read; from then on every read of the marks by P fails, and GitHub
// finishes the run, whose completion webhook is lost. It answers P and P's clock, at that pass.
func (h *harness) stampedThenEveryReadOfTheMarksFails(delivery string) (*Reconciler, func(time.Duration)) {
	h.t.Helper()
	h.listHead()
	h.post("check_run", webhookBody("check_run", atHead(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))), delivery)
	p, advance := h.successorAt(h.ciClock.Now())
	p.Pass(h.ctx)
	if read := h.ciReadSHA(gitHubRepository, 7); read != headSHA {
		h.t.Fatalf("beside a listener that marks records P left the held head at %q, want it stamped at %q", read, headSHA)
	}
	failingMarks(p)
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:06:00Z"))
	return p, advance
}

// stampedByAnotherProcessThenRolledBack runs a pass of the harness's process, A, beside a listener
// that writes no mark. One Interval on, the lease moves to process B for one period: a listener
// that marks records writes the record of a head held on a run GitHub has not finished, and B's
// pass stamps that head with no GitHub read. The listener is then rolled back and writes that
// record again without the mark; GitHub finishes the run, and its completion webhook is lost. It
// answers A's clock, at A's first pass, and the head's settlements.
func (h *harness) stampedByAnotherProcessThenRolledBack(delivery string) (advance func(time.Duration), settlements *nats.Subscription) {
	h.t.Helper()
	start := h.ciClock.Now()
	advance = h.clockAt(start)
	h.pass()

	h.listHead()
	settlements = h.subscribe()
	h.post("check_run", webhookBody("check_run", atHead(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))), delivery)
	b, _ := h.successorAt(start.Add(Interval))
	b.Pass(h.ctx)
	if read := h.ciReadSHA(gitHubRepository, 7); read != headSHA {
		h.t.Fatalf("beside a listener that marks records process B left the held head at %q, want it stamped at %q", read, headSHA)
	}

	h.rewriteAsTheOlderListener()
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:06:00Z"))
	h.noSettlement(settlements, "beside the rolled-back listener, while the run's end is not in the record")
	return advance, settlements
}

// After a move of the lease of less than an hour, the older listener may have written again, without
// their marks, the records beside whose marks another process stamped heads, since the bucket keeps
// one revision of each key; the pass reads those heads again all the same. Process A runs a pass
// beside a listener that writes no mark. The lease moves to process B for one period: a listener
// that marks records writes the record of a head held on a run GitHub has not finished, and B's
// pass stamps that head with no GitHub read. The listener is rolled back and writes that record
// again without the mark; GitHub finishes the run, and its completion webhook is lost. A's next
// pass, two Intervals after its last, reads past its cursor, which is less than an hour old, and
// finds no mark: it runs beside the older listener, reads the held head's check runs, stamped as
// it is, and the head settles green. The control is a pass beside the older listener that reads no
// stamped head, under which no pass reads the held head again.
func TestAfterALeaseMoveUnderAnHourThePassReadsAgainAHeadStampedBesideMarksTheOlderListenerOverwrote(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance, settlements := h.stampedByAnotherProcessThenRolledBack("short-move-1")

	advance(2 * Interval)
	h.pass()
	if line := h.passLine(); line["listener_marks"] != false || line["marks_read"] != true {
		t.Fatalf("process A's pass after the move says %v, want it beside the older listener, with its read of the marks", line)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) == 0 {
		t.Fatal("process A's pass after a move of the lease under an hour read no check run of the head process B stamped beside a listener that marks records, " +
			"whose record the older listener wrote again without the mark: the server reads again each head stamped beside the listener that marked records")
	}
	if settled := h.settlement(settlements, "after process A's pass that found the run ended"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want deploy passed", settled)
	}
}

// A read of the marks that fails after a move of the lease keeps the older listener's round, stamped
// heads included, where this process knows the last hour. Process A runs a pass beside a listener
// that writes no mark. The lease moves to process B for one period: a listener that marks records
// writes the record of a head held on a run GitHub has not finished, and B's pass stamps that head
// with no GitHub read. The listener is rolled back and writes that record again without the mark;
// GitHub finishes the run, and its completion webhook is lost. A's next pass, two Intervals after
// its last, fails its read of the marks; its read two Intervals before is less than an hour old,
// so it runs beside the older listener and reads the held head's check runs, and the head settles
// green; the pass one Interval on, whose read succeeds, runs beside the older listener too. The
// control is a pass beside the older listener that reads no stamped head, under which no pass reads
// the held head again.
func TestAfterALeaseMoveAndAFailedReadOfTheMarksThePassReadsAgainAHeadStampedBesideMarks(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance, settlements := h.stampedByAnotherProcessThenRolledBack("move-failed-1")

	open := h.reconciler.Open
	failingMarks(h.reconciler)
	advance(2 * Interval)
	h.pass()
	if line := h.passLine(); line["listener_marks"] != false || line["marks_read"] != false {
		t.Fatalf("process A's pass after the move says %v, want it beside the older listener, with a failed read of the marks", line)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) == 0 {
		t.Fatal("process A's pass after a move of the lease, whose read of the marks failed, read no check run of the head process B stamped beside a listener " +
			"that marks records: a failed read of a process that knows the last hour keeps the older listener's round")
	}
	h.reconciler.Open = open

	advance(Interval)
	h.pass()
	if line := h.passLine(); line["listener_marks"] != false || line["marks_read"] != true {
		t.Fatalf("process A's pass after its failed read says %v, want it beside the older listener, with its read of the marks", line)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) == 0 {
		t.Fatal("process A's pass after a move of the lease and a failed read of the marks read no check run of the head process B stamped beside a listener " +
			"that marks records, whose record the older listener wrote again without the mark: the server reads again each head stamped beside the listener that marked records")
	}
	if settled := h.settlement(settlements, "after process A's pass that found the run ended"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want deploy passed", settled)
	}
}

// Beside the older listener a head given up is read again once in each round, after the heads read
// before it and not first, as the pass that listed every open pull request read every open head once
// a round: the pass remembers when it stamped the head (headStamped). Two heads are open beside a
// listener that writes no mark: one GitHub answers 404 for, whose event is the older, and one whose
// record carries nothing after its read. The first pass reads the newer one first, gives the other
// up and stamps it. The pass one Interval on reads both again, the one whose record carries nothing
// first, and gives the head up again. The control is a stamp that forgets the head's read time
// beside the older listener, under which the given-up head is read first, as a head the pass has
// not read.
func TestBesideAnOlderListenerAGivenUpHeadIsReadAgainInTheRoundAfterTheHeadsReadBeforeIt(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	gaveUp, waiting := head(71), head(72)
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	h.seedHead(gitHubRepository, gaveUp.number, gaveUp.sha, "open", longAgo)
	h.seedHead(gitHubRepository, waiting.number, waiting.sha, "open", longAgo.Add(time.Hour))
	h.github.answerStatus(runsOf(gaveUp), http.StatusNotFound)
	h.github.setCheckRuns(gitHubRepository, waiting.sha, atHead(gitHubRepository, waiting.sha, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:01:00Z")))
	firstRead := func(from int) string {
		t.Helper()
		for _, request := range h.github.received()[from:] {
			switch path, _, _ := strings.Cut(request.url, "?"); path {
			case runsOf(gaveUp):
				return "the given-up head"
			case runsOf(waiting):
				return "the head whose record carries nothing"
			}
		}
		return "no head"
	}

	from := h.github.count()
	h.pass()
	if first := firstRead(from); first != "the head whose record carries nothing" {
		t.Fatalf("the first pass read %s first, want the head whose event is the newer", first)
	}
	if line := h.passLine(); line["listener_marks"] != false || number(t, line, "heads_given_up") != 1 {
		t.Fatalf("the first pass line is %v, want it beside the older listener and one head given up", line)
	}
	if read := h.ciReadSHA(gitHubRepository, gaveUp.number); read != gaveUp.sha {
		t.Fatalf("the head GitHub answered 404 for is at %q, want it stamped at %q", read, gaveUp.sha)
	}

	advance(Interval)
	from = h.github.count()
	h.pass()
	if first := firstRead(from); first != "the head whose record carries nothing" {
		t.Fatalf("the pass one Interval on read %s first, want the given-up head after the heads read before it", first)
	}
	if asked := h.github.sincePath(from, runsOf(gaveUp)); len(asked) != 1 {
		t.Fatalf("the pass one Interval on read the given-up head %d times, want once: the round reads every open head", len(asked))
	}
	if line := h.passLine(); number(t, line, "heads_given_up") != 1 {
		t.Fatalf("the pass one Interval on is %v, want the head given up again", line)
	}
}
