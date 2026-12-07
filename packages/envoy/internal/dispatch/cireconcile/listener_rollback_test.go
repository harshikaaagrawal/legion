package cireconcile

import (
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/cistore"
)

// A head whose record a listener that marks records marked, held on a check run GitHub has not
// finished, is stamped read by a pass with no GitHub read, as the pass stamps every head its record
// carries on by itself. The listener is then rolled back to one that writes no mark: its next write
// of the record drops the mark, and it asks Dispatch for no read of a head it holds. The run's
// completion webhook is lost. The pass that listed every open pull request read every open head at
// each pass of its 5-minute Interval, so it brought the run's end to the record within one round of
// the open heads. The server keeps the marking listener's wait for the first hour after a rollback
// and no longer. The test asserts that the passes one hour and one hour and one Interval after the
// last mark a listener's webhook wrote run beside the older listener again (the line says
// listener_marks false), read the head's check runs from GitHub, and the head settles green. The
// control is a pass that takes up only the heads it has not stamped: the stamp stays, no pass
// takes the head up again, and the head stays held on a run GitHub has finished for as long as its
// pull request stays at that commit.
func TestAfterTheListenerIsRolledBackBelow6376AHeadStampedBesideAMarkingListenerIsReadAgain(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.listHead()
	settlements := h.subscribe()

	// A listener that marks records records the run as it starts, and its webhook write marks the
	// record.
	h.post("check_run", webhookBody("check_run", atHead(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))), "rollback-1")
	h.pass()
	if read := h.ciReadSHA(gitHubRepository, 7); read != headSHA {
		t.Fatalf("beside a listener that marks records the held head is stamped read at %q, want %q", read, headSHA)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 0 {
		t.Fatalf("the pass read the check runs of the head whose marked record carries it %d times, want none", len(asked))
	}

	// The listener is rolled back to one that writes no mark: its next write of the record drops the mark. GitHub
	// then finishes the run, and the completion webhook is lost.
	h.rewriteAsTheOlderListener()
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:06:00Z"))
	h.noSettlement(settlements, "beside the rolled-back listener, while the run's end is not in the record")

	advance(time.Hour)
	h.pass()
	marks := h.passLine()["listener_marks"]
	advance(Interval)
	h.pass()

	if asked := h.github.sincePath(0, checkRunsPath); len(asked) == 0 {
		t.Fatalf("beside the rolled-back listener no pass read the check runs of the held head that a pass stamped beside a listener that marks records: " +
			"the release before, legion-envoy-v35.68.1, read every open head at each pass of its 5-minute Interval, and the older listener asks for no read")
	}
	if marks != false {
		t.Fatalf("the pass an hour after the last mark a listener's webhook wrote says listener_marks %v, want false: it runs beside the older listener", marks)
	}
	if settled := h.settlement(settlements, "after the pass that found the run ended"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want deploy passed", settled)
	}
}

// A listener that marks records marked the record of a head that carries nothing on by itself -- a
// suite that finished with no check run -- and was then rolled back to one that writes no mark. No
// webhook of that head comes after the rollback, so the older listener never writes its record
// again, and the record keeps its mark for the bucket's TTL while the pass reads the head again on
// its doubling wait. Beside it the older listener holds another head on a check run whose
// completion webhook is lost. The server keeps the marking listener's wait for the first hour
// after a rollback and no longer, and the pass that listed every open pull request read every open
// head at each pass of its 5-minute Interval. The test runs a pass every Interval, as the loop
// does, and asserts that the passes one hour and one hour and one Interval after the last mark any
// listener wrote read the held head's check runs again, run beside the older listener
// (listener_marks false), and the head settles green. The control is a pass whose every read of
// the stale marked record moves the time it last read a mark: the pass keeps the marking
// listener's waits beside the older listener for as long as that record lives, and reads the held
// head next at its doubling wait, 70 minutes after its first read.
func TestAStaleMarkLeftByARolledBackListenerDoesNotKeepThePassBesideAMarkingListener(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	stale := head(990)
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	suite := atHead(gitHubRepository, stale.sha, checkSuite(990, "completed", "success", githubActionsApp, "2026-11-05T03:01:00Z"))
	h.post("check_suite", webhookFor("check_suite", suite, stale.number), "stale-mark-1")
	listed := checkSuite(990, "completed", "success", githubActionsApp, "2026-11-05T03:01:00Z")
	listed["head_sha"] = stale.sha
	listed["latest_check_runs_count"] = 0
	h.github.setCheckRuns(gitHubRepository, stale.sha)
	h.github.setCheckSuites(gitHubRepository, stale.sha, listed)
	h.seedHead(gitHubRepository, stale.number, stale.sha, "open", longAgo)
	if record := h.stateAt(gitHubRepository, stale.number, stale.sha); record == nil || !record.Webhook || len(record.Checks) != 0 {
		t.Fatalf("the record the listener of #6376's release wrote is %+v, want it marked and holding no check run", record)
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

	// From here on no listener writes a mark: the listener is rolled back to one that writes no mark.
	h.pass()
	for elapsed := Interval; elapsed < time.Hour; elapsed += Interval {
		advance(Interval)
		h.pass()
	}
	if asked := h.github.sincePath(0, runsOf(stale)); len(asked) < 2 {
		t.Fatalf("the pass read the head whose stale record carries nothing %d times in the hour, want it read again", len(asked))
	}

	// GitHub finishes the held head's run, and its completion webhook is lost.
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T09:01:00Z"))
	before := len(h.github.sincePath(0, checkRunsPath))
	advance(Interval)
	h.pass()
	advance(Interval)
	h.pass()

	if asked := h.github.sincePath(0, checkRunsPath); len(asked) == before {
		t.Fatalf("beside the rolled-back listener the pass did not read the held head after its run ended (%d reads in all): "+
			"the release before, legion-envoy-v35.68.1, read every open head at each pass of its 5-minute Interval", len(asked))
	}
	if line := h.passLine(); line["listener_marks"] != false {
		t.Fatalf("the pass an hour and one Interval after the last mark a listener wrote says listener_marks %v, want false: "+
			"a mark left in the bucket by a listener rolled back below #6376 keeps the pass beside a listener that marks records", line["listener_marks"])
	}
	if settled := h.settlement(settlements, "after the pass that found the run ended"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want deploy passed", settled)
	}
}

// A listener that marks records marked the record of a head held on a check run GitHub had not
// finished, and the pass stamped that head with no GitHub read. The listener is then rolled back to
// one that writes no mark. The run ends and its completion webhook is lost, so the older listener
// has no event of that head and never writes its record again, which keeps its mark. Beside it the
// older listener holds another head on a run whose completion webhook is lost too. Within an
// Interval past an hour after the last mark a listener wrote, the pass runs beside the older
// listener, takes the stale head up again and reads its run's end from GitHub. That read writes the
// record, as Dispatch's reads do, and the write moves the record's last event (State.LastEventAt)
// to now while the mark stays. The server keeps the marking listener's wait for the first hour
// after a rollback and no longer, and the pass that listed every open pull request read every open
// head at each pass of its 5-minute Interval. The test asserts that once the other head's run has
// ended, one of the next two passes reads that head's check runs again, that the pass runs beside
// the older listener (listener_marks false), and that the head's record holds the run's end. It
// reads the record rather than a settlement: the writer stamps on the pass's clock, hours ahead of
// ciClock, on which the harness's listener counts its quiet period. The control is a pass that
// takes the time of a marked record from its last event whoever wrote it: Dispatch's own read of
// the stale record looks like a listener that marks records, the pass keeps the marking listener's
// waits for another hour, and it reads the other head next at its doubling wait, more than an hour
// on.
func TestAfterARollbackDispatchsOwnReadOfAStaleMarkedRecordDoesNotKeepThePassBesideAMarkingListener(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	// Stamp records Dispatch changes (State.LastEventAt) on the reconciler's own clock, as
	// production's writer and pass both read the wall clock, rather than ciClock, which stays hours
	// behind while advance moves the pass's clock on.
	h.reconciler.Open = h.openWriter(h.reconciler.now)
	stale := head(990)
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	running := func() object {
		return atHead(gitHubRepository, stale.sha, unfinished(checkRun(990, "build", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))
	}
	h.post("check_run", webhookFor("check_run", running(), stale.number), "stale-held-1")
	h.github.setCheckRuns(gitHubRepository, stale.sha, running())
	h.seedHead(gitHubRepository, stale.number, stale.sha, "open", longAgo)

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
	if read := h.ciReadSHA(gitHubRepository, stale.number); read != stale.sha {
		t.Fatalf("beside a listener that marks records the held head whose record it marked is stamped read at %q, want %q", read, stale.sha)
	}

	// From here on no listener writes a mark: the listener is rolled back to one that writes no mark. GitHub
	// finishes the stale head's run, and its completion webhook is lost.
	h.github.setCheckRuns(gitHubRepository, stale.sha, atHead(gitHubRepository, stale.sha, checkRun(990, "build", "completed", "success", otherApp, "2026-11-05T03:30:00Z")))
	// The mark's own time is the listener's clock at the webhook, the pass's start or later, so
	// the pass one Interval past the hour is the first that is surely past it.
	for elapsed := Interval; elapsed <= time.Hour+Interval; elapsed += Interval {
		advance(Interval)
		h.pass()
	}
	if record := h.stateAt(gitHubRepository, stale.number, stale.sha); record == nil || !record.Webhook || record.Checks["build"].Status != "completed" {
		t.Fatalf("an hour and an Interval after the rollback the stale head's record is %+v, want it still marked and holding the run's end the pass read", record)
	}

	// GitHub finishes the other head's run, and its completion webhook is lost.
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T04:06:00Z"))
	before := len(h.github.sincePath(0, checkRunsPath))
	advance(Interval)
	h.pass()
	advance(Interval)
	h.pass()

	if asked := h.github.sincePath(0, checkRunsPath); len(asked) == before {
		t.Fatalf("an hour after the rollback no pass read the held head after its run ended (%d reads in all): Dispatch's own read of a stale marked record "+
			"kept the pass on #6376's wait; the release before, legion-envoy-v35.68.1, read every open head at each pass of its 5-minute Interval", len(asked))
	}
	if line := h.passLine(); line["listener_marks"] != false {
		t.Fatalf("the pass an hour and three Intervals after the last mark a listener wrote says listener_marks %v, want false", line["listener_marks"])
	}
	if record := h.stateAt(gitHubRepository, 7, headSHA); record == nil || record.Checks["deploy"].Status != "completed" {
		t.Fatalf("the held head's record is %+v, want it holding the run's end", record)
	}
}

// A process that served beside the older listener reads again, once that listener is back, the
// heads its own passes stamped beside a listener that marks records. Process P runs a pass beside a
// listener that writes no mark. The listener moves to one that marks records: it marks the record
// of a head held on a run GitHub has not finished, and P's next pass stamps that head with no
// GitHub read. The listener is then rolled back and writes that record again without the mark;
// GitHub finishes the run, and its completion webhook is lost. P runs a pass every Interval. The
// passes in the hour after the mark run beside a listener that marks records and read no stamped
// head; the first pass past that hour runs beside the older listener, reads the held head's check
// runs, and the head settles green. The control is a pass beside the older listener that reads no
// stamped head, under which no pass reads the held head again.
func TestAProcessThatServedBesideTheOlderListenerReadsAgainTheHeadsItsPassesStampedBesideAMarkingListener(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.pass()
	if line := h.passLine(); line["listener_marks"] != false || line["marks_read"] != true {
		t.Fatalf("P's first pass line is %v, want it beside a listener that writes no mark, with its read of the marks", line)
	}

	h.listHead()
	settlements := h.subscribe()
	h.post("check_run", webhookBody("check_run", atHead(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))), "cleared-marks-1")
	advance(Interval)
	h.pass()
	if read := h.ciReadSHA(gitHubRepository, 7); read != headSHA {
		t.Fatalf("beside a listener that marks records P left the held head at %q, want it stamped at %q", read, headSHA)
	}

	h.rewriteAsTheOlderListener()
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:06:00Z"))
	h.noSettlement(settlements, "beside the rolled-back listener, while the run's end is not in the record")

	for elapsed := 2 * Interval; ; elapsed += Interval {
		if elapsed > time.Hour+2*Interval {
			t.Fatalf("no pass of P ran beside the older listener in the %s after the mark", elapsed)
		}
		advance(Interval)
		h.pass()
		if h.passLine()["listener_marks"] == false {
			break
		}
		if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 0 {
			t.Fatalf("P's pass %s after its first, beside a listener that marks records, read the held head's check runs %d times, want none", elapsed, len(asked))
		}
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) == 0 {
		t.Fatal("P's first pass beside the rolled-back listener read no check run of the head it stamped beside the listener that marked records: " +
			"the server reads again each head stamped beside the listener that marked records")
	}
	if settled := h.settlement(settlements, "after P's pass that found the run ended"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want deploy passed", settled)
	}
}

// A stamped head that the older listener's round reads, and whose record then carries nothing, ends
// unread, so once the listener moves forward to a release that marks records again a pass reads it
// on the marking listener's wait. Process P runs beside a listener that marks records, which marks
// the record of a head held on a run GitHub has not finished, and P stamps that head with no GitHub
// read. The listener is rolled back and writes that record again without the mark. An hour and an
// Interval after the mark P runs beside the older listener, reads the stamped head, which GitHub
// still runs, and leaves it unread. The listener moves forward again: its webhook marks the record
// of another head. GitHub finishes the held head's run, and its completion webhook is lost. A new
// process Q, beside that listener (listener_marks true), reads the held head's check runs and the
// head settles green. The control is a read that keeps the stamp of a head whose record carries
// nothing, under which the held head stays stamped and no pass of Q reads it.
func TestAStampedHeadTheOlderRoundReadsIsReadAgainOnceTheListenerMovesForward(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	advance := h.clockAt(h.ciClock.Now())
	h.listHead()
	settlements := h.subscribe()
	h.post("check_run", webhookBody("check_run", atHead(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))), "forward-1")
	h.pass()
	if read := h.ciReadSHA(gitHubRepository, 7); read != headSHA {
		t.Fatalf("beside a listener that marks records P left the held head at %q, want it stamped at %q", read, headSHA)
	}

	h.rewriteAsTheOlderListener()
	h.github.setCheckRuns(gitHubRepository, headSHA, unfinished(checkRun(1, "deploy", "in_progress", "", otherApp, "2026-11-05T03:01:00Z")))
	advance(time.Hour + Interval)
	h.pass()
	if line := h.passLine(); line["listener_marks"] != false {
		t.Fatalf("P's pass an hour and an Interval after the mark says %v, want it beside the older listener", line)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 1 {
		t.Fatalf("P's pass beside the older listener read the stamped head's check runs %d times, want once", len(asked))
	}
	if read := h.ciReadSHA(gitHubRepository, 7); read != "" {
		t.Fatalf("P's read of the stamped head, whose record then carries nothing, left it at %q, want it unread", read)
	}
	h.noSettlement(settlements, "while GitHub still runs the held head's run")

	// The listener moves forward again: its webhook marks another head's record. The held head's
	// run ends, and its completion webhook is lost.
	other := head(990)
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	h.seedHead(gitHubRepository, other.number, other.sha, "open", longAgo)
	h.post("check_run", webhookFor("check_run", atHead(gitHubRepository, other.sha, unfinished(checkRun(990, "build", "in_progress", "", otherApp, "2026-11-05T03:01:00Z"))), other.number), "forward-2")
	h.github.setCheckRuns(gitHubRepository, headSHA, checkRun(1, "deploy", "completed", "success", otherApp, "2026-11-05T03:06:00Z"))
	q, _ := h.successorAt(h.ciClock.Now())
	q.Pass(h.ctx)
	if line := h.passLine(); line["listener_marks"] != true {
		t.Fatalf("Q's first pass says %v, want it beside a listener that marks records", line)
	}
	if asked := h.github.sincePath(0, checkRunsPath); len(asked) != 2 {
		t.Fatalf("beside the listener that moved forward the held head's check runs were read %d times in all, want twice: "+
			"a head whose record carries nothing is read again on #6376's wait", len(asked))
	}
	if settled := h.settlement(settlements, "after Q's pass that found the run ended"); settled.Passed.Count != 1 {
		t.Fatalf("settlement = %+v, want deploy passed", settled)
	}
}
