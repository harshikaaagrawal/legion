//go:build multiprocess

// Each edit the server acknowledges is stored exactly once, whatever happens to the process that
// holds the document's room. Two processes serve one Postgres and one NATS: a browser on A, which
// holds the room, and an agent through B each write edits that carry a marker of their own, and
// the server acknowledges each one, the browser's with a SyncStatus of 1 and the agent's with a
// 2xx answer. A is then killed with SIGKILL, or stopped with SIGTERM as a release stops it, and a
// process of the same build takes its place. Before any socket reconnects, every acknowledged
// marker is in the stored text once; the browser then sends again each edit it holds with no 1, as
// the editor does, and each of those is stored once too. These kill and release tests are the ones
// each later change of the room code keeps green, and runAcknowledgedEdits is the scenario a later
// stop runs as well.
//
// Two more tests read the answer itself: a browser's edit is answered 1 only once a committed
// transaction holds what the room integrated of it, whichever writer's commit that is, and an edit
// the server drops is never answered 1. The bytes a frame parks are outside that answer: theirs
// stays with ygo's AnswerParkedNotApplied, which is off. The browser of every test here is a
// statusPeer, which reads the room's SyncStatus frames (Hocuspocus message type 8) that
// docstest.Peer drops, through the pure functions of status_frames_test.go.

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5"
	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/encoding"
	ygsync "github.com/reearth/ygo/sync"

	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/docs/docspeer"
	"github.com/sjawhar/envoy/internal/dispatch/docs/docstest"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/lockwaittest"
)

const (
	// acknowledgedEach is how many edits of each writer, the browser's and the agent's, the server
	// acknowledges before a run stops the room's process.
	acknowledgedEach = 50
	// browserWindow is how many of the browser's edits wait for their answer at once while it
	// sends, as a person types ahead of the server's answers.
	browserWindow = 4
	// burstEdits is how many edits the browser sends with no wait once the room's process holds
	// its appends of the document, just before the stop.
	burstEdits = 5
	// killHold is how long the process a kill stops holds the burst's appends: far past the
	// kill, so the process dies holding them.
	killHold = 30 * time.Second
	// releaseHold is how long the process a release stops holds the burst's appends: 3 s past the
	// drain budget document shutdown waits for a room's durable appends (docs.ShutdownDrainBudget,
	// 9 s), after which it closes the room's editors, and under the document service's whole
	// budget (documentShutdownTimeout, 14 s), within which the held appends store the burst.
	releaseHold = docs.ShutdownDrainBudget + 3*time.Second
	// droppedHold is how long a row of the dropped-edit test holds the room's appends of the
	// document, for the room to fail, or the issue's close to pass the margin, meanwhile.
	droppedHold = 6 * time.Second
	// closedLongAgo is how long before the browser's edit the run-whole row closes the issue: far
	// past docs' closeMargin (2 s), the span after a close within which the append gate still takes
	// a browser's update as made while the issue was open.
	closedLongAgo = 10 * time.Second
	// pastCloseMargin is how long after the issue's close, on the database's clock, the cut row
	// sends its second edit: a second past the append gate's closeMargin (2 s).
	pastCloseMargin = 3 * time.Second
)

// ───── the kill and release tests ───────────────────────────────────────────

// The process that holds a document's room is killed with SIGKILL, as a task replaced mid-deploy
// or killed for memory ends, and a process of the same build takes its place:
//   - while-the-browser-sends is the scenario (runAcknowledgedEdits) with a kill for its stop. A
//     holds the burst's appends past the kill, so no store of the burst commits before it, and the
//     burst is the run's edits with no 1;
//   - with-an-append-held-at-the-kill has one edit's append in flight at the kill, its insert
//     waiting on a lock of the test's own (killWithAnAppendHeld).
func TestNoAcknowledgedEditIsLostWhenTheRoomsProcessIsKilled(t *testing.T) {
	t.Parallel()
	t.Run("while-the-browser-sends", func(t *testing.T) {
		t.Parallel()
		runAcknowledgedEdits(t, roomStop{hold: killHold, stop: func(t *testing.T, run *acknowledgedEditsRun) *dispatchProcess {
			run.pair.a.kill(t)
			return startReplacement(t, run.pair)
		}})
	})
	t.Run("with-an-append-held-at-the-kill", func(t *testing.T) {
		t.Parallel()
		killWithAnAppendHeld(t)
	})
}

// The process that holds a document's room is stopped with SIGTERM, as a release stops it, and a
// process of the same build takes its place: the scenario (runAcknowledgedEdits) with a release
// for its stop. Document shutdown waits for the room's durable appends for at most its drain budget
// (docs.ShutdownDrainBudget) and then closes the room's editors. A holds the burst's appends past
// that budget, so the browser's socket closes with the burst unanswered, and ends inside the
// document service's own budget (documentShutdownTimeout), so the held appends store the burst
// before the process exits. The browser sends the burst again to the process that takes A's
// place, each edit of it reads 1, and each is stored once.
func TestNoAcknowledgedEditIsLostWhenTheRoomsProcessIsReleased(t *testing.T) {
	t.Parallel()
	if releaseHold <= docs.ShutdownDrainBudget || releaseHold >= documentShutdownTimeout {
		t.Fatalf("the release holds the burst's appends for %v, which has to fall past the drain budget, %v, and inside the document service's budget, %v",
			releaseHold, docs.ShutdownDrainBudget, documentShutdownTimeout)
	}
	runAcknowledgedEdits(t, roomStop{hold: releaseHold, stop: func(t *testing.T, run *acknowledgedEditsRun) *dispatchProcess {
		run.pair.a.Terminate(t)
		run.pair.a.WaitExit(t, "SIGTERM")
		return startReplacement(t, run.pair)
	}})
}

// acknowledgedEditsRun is one run of the acknowledged-edits scenario: the pair, A and B; the
// document, created on A; the browser, a statusPeer on A, which holds the document's room there;
// and the run's ledger, which issues each edit's marker and counts the acknowledged ones in the
// stored text.
type acknowledgedEditsRun struct {
	pair       *dispatchPair
	artifactID string
	browser    *statusPeer
	ledger     *markerLedger
}

// roomStop is how a run of the scenario stops the process that holds the document's room, A:
// hold is how long A holds its appends of the document from just before the burst
// (holdPersistence), and stop stops A and starts the process that takes its place, which it
// returns once healthy, for the browser to reconnect to.
type roomStop struct {
	hold time.Duration
	stop func(t *testing.T, run *acknowledgedEditsRun) *dispatchProcess
}

// runAcknowledgedEdits runs the acknowledged-edits scenario with stop, and returns the run. The
// browser sends edits while the agent writes through B, until at least acknowledgedEach of each
// writer's are acknowledged (sendWhileTheAgentWrites); the agent's writes end there, so no write
// of the API waits on A's held appends below. A then holds its appends of the document for
// stop.hold, the browser sends burstEdits edits with no wait, and its barrier reads every answer
// the room sent as it applied them. stop then stops A and starts the process that takes its
// place, and the run counts the acknowledged edits in the stored text before and after the
// browser reconnects (requireEveryAcknowledgedEditStoredOnce).
//
// Each kill and release row runs it with a stop of its own, and so can a later caller, such as a
// move of the room's owner: the stop is handed the run, so it reaches the pair, the document, the
// browser and the ledger, and it may open a statusPeer of its own on another process and count it
// with the run's (markerLedger.countBrowser), whose edits every count then reads beside the
// browser's. The run is returned for what the caller reads after it.
func runAcknowledgedEdits(t *testing.T, stop roomStop) *acknowledgedEditsRun {
	t.Helper()
	// Three Dispatch processes: A, B and the process the stop starts in A's place, which a stop
	// may start before A has exited.
	run := newAcknowledgedEditsRun(t, 3)
	run.sendWhileTheAgentWrites(t)
	run.pair.a.holdPersistence(t, run.artifactID, stop.hold)
	for range burstEdits {
		run.browser.send(t, run.ledger.marker(browserWriter))
	}
	run.browser.barrier(t)
	t.Logf("the browser's edits before the stop: %+v", run.browser.tally(t))
	run.requireEveryAcknowledgedEditStoredOnce(t, stop.stop(t, run))
	return run
}

// newAcknowledgedEditsRun reserves slots process slots, starts the pair, creates a document on A
// and opens the browser's statusPeer on it there, counted by the run's ledger.
func newAcknowledgedEditsRun(t *testing.T, slots int) *acknowledgedEditsRun {
	t.Helper()
	dispatchSlots.reserve(t, slots)
	pair := startPair(t, nil)
	project := uniqueProjectKey(t, "ACK")
	pair.a.createProject(t, project, "Acknowledged edits")
	_, artifactID := pair.a.createIssueIn(t, project, "Every acknowledged edit is stored once", "Acknowledged edits.")
	run := &acknowledgedEditsRun{
		pair: pair, artifactID: artifactID, ledger: newMarkerLedger(),
		browser: openStatusPeer(t, pair.a, dispatchTestLogin, artifactID),
	}
	run.ledger.countBrowser(run.browser)
	return run
}

// sendWhileTheAgentWrites has the browser send edits, at most browserWindow of them waiting for
// their answer at once, until at least acknowledgedEach of them are acknowledged, while the agent
// writes acknowledgedEach edits through B (startAgent), and returns once both are done and every
// edit the browser sent is answered. Nothing stops or fails the room meanwhile, so an edit the
// room answers 0, a socket that ends and an agent's write answered other than 2xx each fail the
// test at once.
func (run *acknowledgedEditsRun) sendWhileTheAgentWrites(t *testing.T) {
	t.Helper()
	agent := run.startAgent(t, run.pair.b, acknowledgedEach)
	agentEnded := false
	agentEnd := func(err error) {
		agentEnded = true
		if err != nil {
			t.Fatalf("the agent's writes through B: %v\nB:\n%s", err, run.pair.b.Output.String())
		}
	}
	requireNoDrop := func(tally browserTally) {
		if tally.ended || tally.notStored > 0 || tally.noAnswer > 0 {
			t.Fatalf("while nothing stopped A, the browser's socket ended or the room answered one of its edits 0: %+v\nA:\n%s",
				tally, run.pair.a.Output.String())
		}
	}
	for {
		select {
		case err := <-agent:
			agentEnd(err)
		default:
		}
		tally := run.browser.awaitTally(t, fmt.Sprintf("fewer than %d of the browser's edits to wait for their answer", browserWindow),
			func(tally browserTally) bool { return tally.pending < browserWindow || tally.notStored > 0 })
		requireNoDrop(tally)
		if tally.acknowledged >= acknowledgedEach {
			break
		}
		if tally.acknowledged+tally.pending < acknowledgedEach {
			run.browser.send(t, run.ledger.marker(browserWriter))
			continue
		}
		// Enough edits wait for their answer to reach the count: wait for the next answer.
		requireNoDrop(run.browser.awaitTally(t, "the room's next answer to the browser's edits",
			func(next browserTally) bool { return next.pending < tally.pending || next.notStored > 0 }))
	}
	if !agentEnded {
		agentEnd(testwait.Receive(t, "the agent's writes through B to end", agent))
	}
	requireNoDrop(run.browser.awaitTally(t, "the room's answer to every edit the browser sent",
		func(tally browserTally) bool { return tally.pending == 0 || tally.notStored > 0 }))
}

// startAgent has the agent write n markers through process, one at a time, on a goroutine of its
// own: each is acknowledged once process answers it 2xx (markerLedger.acknowledgeAgent). It
// reports nil on the returned channel once all n are, or the first write that went otherwise, an
// answer that is not 2xx or a request that got none, which it never sends again. The test's end
// stops it before its next write; a write under way then ends with its process, which that
// process's own cleanup kills.
func (run *acknowledgedEditsRun) startAgent(t *testing.T, process *dispatchProcess, n int) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		done <- func() error {
			for range n {
				select {
				case <-stop:
					return errors.New("the test ended before the agent's writes did")
				default:
				}
				marker := run.ledger.marker(agentWriter)
				answer, err := process.trySend(http.MethodPost, editPath(run.artifactID), agentEdit(marker), asAgent())
				if err != nil {
					return fmt.Errorf("the agent's write of %s got no answer: %w", marker, err)
				}
				if answer.status/100 != 2 {
					return fmt.Errorf("the agent's write of %s was answered %s, want a 2xx answer", marker, answer)
				}
				run.ledger.acknowledgeAgent(marker)
			}
			return nil
		}()
	}()
	return done
}

// requireEveryAcknowledgedEditStoredOnce reads a run once its stop has started replacement in place
// of A. The first count, of the stored text before any socket reconnects, finds every acknowledged
// marker of every writer stored once, so no acknowledged edit needs a replay; and the run must hold
// an edit with no 1, or the stop met nothing in flight and proved nothing. The browser then
// reconnects to replacement with the document it kept and sends again each edit it holds with no 1
// (resendUnacknowledged): each must read 1, and the second count finds each of them stored once and
// every acknowledged marker still once. Each count is logged as its line (editCounts.line).
func (run *acknowledgedEditsRun) requireEveryAcknowledgedEditStoredOnce(t *testing.T, replacement *dispatchProcess) {
	t.Helper()
	first := run.ledger.count(t, storedText(t, run.pair, run.artifactID))
	t.Log(first.line(t))
	if first.missing != 0 || first.twice != 0 {
		t.Errorf("before any socket reconnected, %d acknowledged edits are missing from the stored text and %d are stored more than once, want none of either: %s",
			first.missing, first.twice, first.line(t))
	}
	if first.unacknowledged == 0 {
		t.Fatalf("every edit the browser sent was acknowledged before the stop, so the stop met no edit in flight: %s", first.line(t))
	}
	run.browser.reconnect(t, replacement)
	resent := run.browser.resendUnacknowledged(t)
	if len(resent) == 0 {
		t.Fatalf("the browser held no edit with no 1 to send again after it reconnected: %s", first.line(t))
	}
	for _, edit := range resent {
		if state := run.browser.answer(t, edit); state != editAcknowledged {
			t.Errorf("the browser's edit %s, sent again to the process that took A's place, is %s, want acknowledged:\n%s",
				edit.marker, state, replacement.Output.String())
		}
	}
	second := run.ledger.count(t, storedText(t, run.pair, run.artifactID))
	t.Log(second.line(t))
	if second.missing != 0 || second.twice != 0 || second.unacknowledged != 0 || second.replayedOnce != len(resent) {
		t.Errorf("after the browser sent %d edits again, %d acknowledged edits are missing, %d stored more than once, %d unacknowledged and %d of the edits sent again stored once, want %d stored once and none of the others: %s",
			len(resent), second.missing, second.twice, second.unacknowledged, second.replayedOnce, len(resent), second.line(t))
	}
}

// killWithAnAppendHeld is the kill row with one append in flight at the kill: no agent writes, and
// no peer on B. The browser has one edit acknowledged; a test transaction then takes doc_updates
// in share mode, the browser sends one edit, H, and the room's append of H waits on that lock in
// exactly one room-appends backend of this test's database, whose pid the row keeps. The stored
// text holds no H, and once the browser's barrier has read every answer the room sent as it
// applied H, A is killed. The killed process's backend still waits on the lock, so the row ends it
// (pg_terminate_backend) and lets the lock go only once pg_stat_activity lists it no more: nothing
// of the killed process stores H. A process then takes A's place, and the run's counts read the
// stored text (requireEveryAcknowledgedEditStoredOnce): H, never answered, is sent again, reads 1
// and is stored once.
func killWithAnAppendHeld(t *testing.T) {
	t.Helper()
	// A and B: the process that takes A's place starts once A has exited, in A's slot.
	run := newAcknowledgedEditsRun(t, 2)
	first := run.browser.send(t, run.ledger.marker(browserWriter))
	if state := run.browser.answer(t, first); state != editAcknowledged {
		t.Fatalf("the browser's first edit %s is %s, want acknowledged:\n%s", first.marker, state, run.pair.a.Output.String())
	}
	awaitNoSettlementOwed(t, run.pair, run.artifactID)
	gate := holdDocUpdates(t, run.pair)
	held := run.browser.send(t, run.ledger.marker(browserWriter))
	waiting := roomAppendsWaitingOnTheLock(t, run.pair)
	if len(waiting) != 1 {
		t.Fatalf("room-appends backends %v wait on doc_updates' lock with an insert, want exactly one, the append of the browser's edit %s", waiting, held.marker)
	}
	requireHeldEditUnstored(t, run.pair, run.artifactID, held)
	run.browser.barrier(t)
	t.Logf("the browser's edit %s, whose append waits on the lock in backend %d, is %s at the kill", held.marker, waiting[0], run.browser.state(t, held))
	run.pair.a.kill(t)
	terminateBackend(t, run.pair, waiting[0])
	if err := gate.Rollback(context.Background()); err != nil {
		t.Fatalf("let the lock on doc_updates go: %v", err)
	}
	run.requireEveryAcknowledgedEditStoredOnce(t, startReplacement(t, run.pair))
}

// startReplacement starts a process of the pair's build on its database and NATS, in the place of
// the one a stop stopped, and returns it once healthy.
func startReplacement(t *testing.T, pair *dispatchPair) *dispatchProcess {
	t.Helper()
	replacement := pair.startProcess(t, nil)
	replacement.waitHealthy(t)
	return replacement
}

// ───── the answer after storage ───────────────────────────────────────────

// A browser's edit is answered 1 only once a committed transaction holds what the room integrated
// of it. A statusPeer P and another editor Q are on A, P's handshake answered first. A test
// transaction takes doc_updates in share mode, and P sends H: the room's append of H waits on the
// lock, Q receives H as the room applies it, the store holds no H, and once P's barrier has read
// every answer the room sent as it applied H, P holds no status for H. P's reader stamps each
// frame as it reads it, and from just before the lock's transaction commits, which is no later
// than the append's commit, P reads one status for H, a 1, within a second, and the store then
// holds H. With no lock, another writer's commit leaves the answers at 1: an agent's write through
// A, which A publishes into its room, and one through B, which A's catch-up lands in its room (Q
// receives each), each followed by an edit of P's that reads 1; and P's handshake once it
// reconnects, whose SyncStep2 carries nothing new, reads 1 too.
func TestABrowserEditIsAnsweredOnlyOnceItIsStored(t *testing.T) {
	t.Parallel()
	dispatchSlots.reserve(t, 2)
	pair := startPair(t, nil)
	project := uniqueProjectKey(t, "HELD")
	pair.a.createProject(t, project, "Held edits")
	_, artifactID := pair.a.createIssueIn(t, project, "A browser's edit is answered once stored", "Held edits.")
	ledger := newMarkerLedger()
	browser := openStatusPeer(t, pair.a, dispatchTestLogin, artifactID)
	other := pair.a.openEditorAs(t, "bob", artifactID, "Held edits.\n")
	awaitNoSettlementOwed(t, pair, artifactID)

	gate := holdDocUpdates(t, pair)
	held := browser.send(t, ledger.marker(browserWriter))
	roomAppendsWaitingOnTheLock(t, pair)
	awaitReceived(t, other, held.marker)
	requireHeldEditUnstored(t, pair, artifactID, held)
	browser.barrier(t)
	if state := browser.state(t, held); state != editPending {
		t.Fatalf("the browser's edit %s is %s while the lock holds its insert, want no status before a commit stores it", held.marker, state)
	}
	released := time.Now()
	if err := gate.Commit(context.Background()); err != nil {
		t.Fatalf("let the lock on doc_updates go: %v", err)
	}
	if state := browser.answer(t, held); state != editAcknowledged {
		t.Fatalf("the browser's edit %s is %s once the lock went, want acknowledged:\n%s", held.marker, state, pair.a.Output.String())
	}
	after := browser.answeredAt(t, held).Sub(released)
	t.Logf("the browser read the 1 for its edit %s %v after the lock's transaction began its commit", held.marker, after)
	if after < 0 || after > time.Second {
		t.Errorf("the browser read the 1 for its edit %s %v after the lock's transaction began its commit, want within a second of it and not before", held.marker, after)
	}
	// Read once more past a barrier, so a second status the room sent for H would have been read:
	// one with no frame left to pair it with fails the pairing.
	browser.barrier(t)
	if tally := browser.tally(t); tally.pending != 0 || tally.acknowledged != 1 {
		t.Errorf("the browser's edits are %+v once H was answered, want H alone, acknowledged", tally)
	}
	if stored := countMarkers(storedText(t, pair, artifactID))[held.marker]; stored != 1 {
		t.Errorf("the stored text holds the browser's edit %s %d times once it was answered 1, want once", held.marker, stored)
	}

	for _, write := range []struct {
		through *dispatchProcess
		what    string
	}{
		{pair.a, "a write through A, which A publishes into its room"},
		{pair.b, "a write through B, which A's catch-up lands in its room"},
	} {
		marker := ledger.marker(agentWriter)
		requireAgentWrite(t, write.through, artifactID, marker)
		awaitReceived(t, other, marker)
		edit := browser.send(t, ledger.marker(browserWriter))
		if state := browser.answer(t, edit); state != editAcknowledged {
			t.Errorf("after the agent's %s, the browser's edit %s is %s, want acknowledged", write.what, edit.marker, state)
		}
	}
	browser.reconnect(t, pair.a)
	if state := browser.awaitHandshake(t); state != editAcknowledged {
		t.Errorf("the handshake of the browser's new socket, whose SyncStep2 carries nothing new, is %s, want acknowledged", state)
	}
}

// ───── a dropped edit ──────────────────────────────────────────────────────

// An edit the server drops is never answered 1. Each row has a document of its own, a statusPeer P
// and another editor Q on A, and drops P's edit D one way of the adapter's rule: its append fails,
// its room fails, its issue's close refuses its run whole, or the close cuts it from the run that
// stores the edit before it. Each drop closes the room, which ends P's socket, and the reader reads
// it to the end: D read no 1 before then, each status P read for it is 0, P still holds it as an
// edit with no 1, the store holds no D, and A's room counters show the drop - a room failure in the
// two failure rows, and in the two closed-issue rows a room close with no notification of the
// issue's close applied, since the row closes the issue with that notification off. In the two
// failure rows P then reconnects to the room loaded again and sends D again: D reads 1 and is
// stored once.
func TestADroppedBrowserEditIsNeverAnsweredAsStored(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name string
		// failed is whether the drop fails the room, which is then loaded again; otherwise it is
		// a closed issue's refusal, which closes the room for the issue.
		failed bool
		drop   func(t *testing.T, r *droppedEditRoom) droppedEdit
	}{
		{name: "append-failed", failed: true, drop: func(t *testing.T, r *droppedEditRoom) droppedEdit {
			// The commit of the room's append of D fails, which fails the room (failRoom).
			undo := failDocumentUpdateCommits(t, r.pair, r.artifactID, true)
			return droppedEdit{dropped: r.sendAndRelay(t), undo: undo}
		}},
		{name: "room-failed", failed: true, drop: func(t *testing.T, r *droppedEditRoom) droppedEdit {
			// D's append waits in the hold while another writer's commit fails the room: the
			// agent's write through A, which every writer but the room-appends pool fails at
			// commit (docs' Ledger.fail). D's append then meets the room failed before its batch,
			// and stores nothing.
			held := time.Now()
			r.pair.a.holdPersistence(t, r.artifactID, droppedHold)
			dropped := r.sendAndRelay(t)
			undo := failDocumentUpdateCommits(t, r.pair, r.artifactID, false)
			marker := r.ledger.marker(agentWriter)
			if answer := r.pair.a.send(t, http.MethodPost, editPath(r.artifactID), agentEdit(marker), asAgent()); answer.status/100 == 2 {
				t.Fatalf("the agent's write of %s through A was answered %s, want its commit failed by the row's trigger", marker, answer)
			}
			testwait.Until(t, "the agent's failed write to fail the room on A", func() (docs.RoomCounters, bool) {
				counters := r.pair.a.roomCounters(t, r.artifactID)
				return counters, counters.RoomFailures > r.before.RoomFailures
			})
			if since := time.Since(held); since >= droppedHold {
				t.Fatalf("the room failed %v after A began holding D's append, past the %v hold: D's append may have been stored before the failure", since, droppedHold)
			}
			return droppedEdit{dropped: dropped, undo: undo}
		}},
		{name: "issue-closed-refuses-the-run-whole", drop: func(t *testing.T, r *droppedEditRoom) droppedEdit {
			// P was admitted while the issue was open. The issue closed closedLongAgo before D, and
			// no room heard of it, so the append gate refuses D's run whole (ErrIssueClosed).
			closeIssueUnheard(t, r.pair, r.issue, closedLongAgo)
			return droppedEdit{dropped: r.sendAndRelay(t)}
		}},
		{name: "past-the-close-cut", drop: func(t *testing.T, r *droppedEditRoom) droppedEdit {
			// D1, taken while the issue is open, waits in the hold; the issue closes unheard, and
			// D2 is taken past the margin. Once the hold ends, D1's append stores its run's prefix,
			// D1, and cuts D2, whose own append the gate then refuses.
			r.pair.a.holdPersistence(t, r.artifactID, droppedHold)
			inTime := r.sendAndRelay(t)
			closeIssueUnheard(t, r.pair, r.issue, 0)
			waitPastTheClose(t, r.pair, r.issue, pastCloseMargin)
			return droppedEdit{dropped: r.sendAndRelay(t), stored: []*keptEdit{inTime}}
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			r := newDroppedEditRoom(t)
			r.before = r.pair.a.roomCounters(t, r.artifactID)
			drop := row.drop(t, r)
			dropped := drop.dropped
			r.browser.awaitEnd(t)
			// The room's close counts once it has returned, and it returns only once its
			// persistence is flushed, so every append of the room has ended by then.
			after := testwait.Until(t, "the close of the room on A to return", func() (docs.RoomCounters, bool) {
				counters := r.pair.a.roomCounters(t, r.artifactID)
				return counters, counters.RoomCloses > r.before.RoomCloses
			})
			states := r.browser.frameStates(t, dropped)
			t.Logf("the dropped edit %s's frames are %q at the end of P's socket; A's room counters went from %d failures and %d closes to %d and %d",
				dropped.marker, states, r.before.RoomFailures, r.before.RoomCloses, after.RoomFailures, after.RoomCloses)
			if slices.Contains(states, editAcknowledged) {
				t.Errorf("the dropped edit %s was answered 1 before P's socket ended: its frames are %q, want each not-stored or no-answer:\n%s",
					dropped.marker, states, r.pair.a.Output.String())
			}
			stored := countMarkers(storedText(t, r.pair, r.artifactID))
			if stored[dropped.marker] != 0 {
				t.Errorf("the stored text holds the dropped edit %s %d times, want none", dropped.marker, stored[dropped.marker])
			}
			for _, edit := range drop.stored {
				if stored[edit.marker] != 1 {
					t.Errorf("the stored text holds the edit %s %d times, want once: it was taken before the issue's close", edit.marker, stored[edit.marker])
				}
			}
			if row.failed {
				if after.RoomFailures != r.before.RoomFailures+1 {
					t.Errorf("rooms of the document failed %d times on A during the row, want once", after.RoomFailures-r.before.RoomFailures)
				}
			} else if after.RoomCloses != r.before.RoomCloses+1 || after.NotifiedIssueCloses != r.before.NotifiedIssueCloses {
				t.Errorf("A closed rooms of the document %d times and applied %d notifications of its issue's close during the row, want one close and no notification",
					after.RoomCloses-r.before.RoomCloses, after.NotifiedIssueCloses-r.before.NotifiedIssueCloses)
			}
			if !row.failed {
				return
			}
			drop.undo()
			r.browser.reconnect(t, r.pair.a)
			resent := r.browser.resendUnacknowledged(t)
			if !slices.Contains(resent, dropped) {
				t.Fatalf("P did not send the dropped edit %s again after it reconnected", dropped.marker)
			}
			for _, edit := range resent {
				if state := r.browser.answer(t, edit); state != editAcknowledged {
					t.Errorf("P's edit %s, sent again to the room loaded again, is %s, want acknowledged:\n%s", edit.marker, state, r.pair.a.Output.String())
				}
			}
			if n := countMarkers(storedText(t, r.pair, r.artifactID))[dropped.marker]; n != 1 {
				t.Errorf("the stored text holds the edit %s %d times once P sent it again, want once", dropped.marker, n)
			}
		})
	}
}

// droppedEditRoom is one row's document of TestADroppedBrowserEditIsNeverAnsweredAsStored: the
// pair, the document's issue and the document, created on A, the row's ledger, P, a statusPeer on
// A, Q, another editor of the room on A, which receives each of P's edits as the room applies it,
// and A's room counters of the document as the row begins.
type droppedEditRoom struct {
	pair              *dispatchPair
	issue, artifactID string
	ledger            *markerLedger
	browser           *statusPeer
	other             *docstest.Peer
	// before is A's room counters of the document as the row begins, before its drop: the drop
	// and the row's checks count the drop's room failure and room close from it.
	before docs.RoomCounters
}

// droppedEdit is what a row's drop leaves: the edit it dropped, the edits of P's that must be
// stored once, and the call that takes its failing trigger away, nil for a row with none.
type droppedEdit struct {
	dropped *keptEdit
	stored  []*keptEdit
	undo    func()
}

// newDroppedEditRoom starts a pair on a database of the row's own, creates a document on A, and
// opens P on it there, its handshake answered 1, and then Q. It returns once the document owes no
// settlement, so no settlement writes the document while the row arranges its drop.
func newDroppedEditRoom(t *testing.T) *droppedEditRoom {
	t.Helper()
	dispatchSlots.reserve(t, 2)
	pair := startPair(t, nil)
	project := uniqueProjectKey(t, "DROP")
	pair.a.createProject(t, project, "Dropped edits")
	issue, artifactID := pair.a.createIssueIn(t, project, "A dropped edit is never answered as stored", "Dropped edits.")
	r := &droppedEditRoom{pair: pair, issue: issue, artifactID: artifactID, ledger: newMarkerLedger()}
	r.browser = openStatusPeer(t, pair.a, dispatchTestLogin, artifactID)
	r.other = pair.a.openEditorAs(t, "bob", artifactID, "Dropped edits.\n")
	awaitNoSettlementOwed(t, pair, artifactID)
	return r
}

// sendAndRelay has P send an edit, and returns it once Q has received it, so the room on A has
// applied it.
func (r *droppedEditRoom) sendAndRelay(t *testing.T) *keptEdit {
	t.Helper()
	edit := r.browser.send(t, r.ledger.marker(browserWriter))
	awaitReceived(t, r.other, edit.marker)
	return edit
}

// ───── the status peer ──────────────────────────────────────────────────────

// statusPeer is a browser's editor of a document that reads the room's answers to its edits. It
// dials the document's socket as openEditorAs does, speaks the Hocuspocus framing docstest.Peer
// speaks, keeps one crdt.Doc across its sockets as the editor keeps its document across reconnects,
// sends its SyncStep1 as each socket opens, applies every sync frame the room sends, answers the
// room's SyncStep1 with a SyncStep2, and reads each socket until it ends. It keeps each socket's
// frames, sent and read, in order, and pairs the room's SyncStatus frames with the frames they
// answer through pairStatuses, first in, first out, as the editor pairs them (frameReceived,
// packages/dispatch/web/src/features/doc/pending-sync.ts). It keeps every edit it sent, with the
// update the edit's transaction made, so it can send those very bytes again.
type statusPeer struct {
	login      string
	artifactID string
	doc        *crdt.Doc
	// mu guards socket, edits, each edit's carried and resent, and each socket's fields below its
	// writes.
	mu sync.Mutex
	// socket is the socket open now, or the last one once it has ended.
	socket *statusSocket
	// edits is every edit the peer sent, in the order sent.
	edits []*keptEdit
}

// keptEdit is one edit a statusPeer sent: its marker, the update its transaction made, and each
// frame that carried that update to a room, in the order sent.
type keptEdit struct {
	marker  string
	update  []byte
	carried []carriedFrame
	// resent is whether resendUnacknowledged sent the edit again.
	resent bool
}

// carriedFrame is one frame that carried an edit: the socket it went on, and its place among that
// socket's frames the room answers with a SyncStatus, which statusSocket.answered counts.
type carriedFrame struct {
	socket *statusSocket
	index  int
}

// statusSocket is one socket of a statusPeer and every frame it sent and read.
type statusSocket struct {
	conn *gws.Conn
	// writes holds one write at a time, and orders the frames in trace as they were written:
	// gorilla/websocket takes one writer at a time, and the reader answers the room's SyncStep1
	// while the test sends.
	writes sync.Mutex
	// trace is every frame the socket sent and read, in order, and readAt the moment the reader
	// read each frame it read, zero for a frame sent.
	trace  []traceFrame
	readAt []time.Time
	// answered counts the frames of trace the room answers with a SyncStatus
	// (roomFrame.answeredWithStatus), the SyncStep2 that answers the room's SyncStep1 among them.
	answered int
	// ended is whether the reader has stopped; readErr is the read that stopped it, and failure a
	// frame it could not read or apply, when that stopped it.
	ended   bool
	readErr error
	failure error
	// changed is closed, and replaced, at each frame the socket sends or reads, and at its end.
	changed chan struct{}
	// stopped is closed once the reader has returned.
	stopped chan struct{}
}

// openStatusPeer connects login's editor to the document on process with a document of its own, and
// returns once the room has sent it the document and answered its handshake's SyncStep2 with a 1.
func openStatusPeer(t *testing.T, process *dispatchProcess, login, artifactID string) *statusPeer {
	t.Helper()
	peer := &statusPeer{login: login, artifactID: artifactID, doc: crdt.New()}
	peer.connect(t, process)
	if state := peer.awaitHandshake(t); state != editAcknowledged {
		t.Fatalf("the room answered the handshake of %s's socket %s, want acknowledged:\n%s", login, state, process.Output.String())
	}
	return peer
}

// dialAttempt is one dial of the document's socket: the socket, or why the room refused it.
type dialAttempt struct {
	conn    *gws.Conn
	refusal string
}

func (a dialAttempt) String() string { return a.refusal }

// connect dials the document on process with the peer's document, starts the socket's reader,
// sends its SyncStep1, and returns once the room has sent the document in answer, its SyncStep2
// read. It dials again after a refusal, as the editor's provider does: a process refuses a dial
// between a closing room's hang-up and its removal.
func (p *statusPeer) connect(t *testing.T, process *dispatchProcess) {
	t.Helper()
	url := process.documentURL(p.artifactID)
	header := asUser(p.login)
	conn := testwait.Until(t, fmt.Sprintf("the room at %s to take %s's socket", url, p.login), func() (dialAttempt, bool) {
		conn, response, err := gws.DefaultDialer.Dial(url, header)
		if err == nil {
			return dialAttempt{conn: conn}, true
		}
		refusal := err.Error()
		if response != nil {
			body, _ := io.ReadAll(io.LimitReader(response.Body, 512))
			refusal = fmt.Sprintf("%s %q: %v", response.Status, strings.TrimSpace(string(body)), err)
		}
		return dialAttempt{refusal: refusal}, false
	}).conn
	socket := &statusSocket{conn: conn, changed: make(chan struct{}), stopped: make(chan struct{})}
	p.mu.Lock()
	p.socket = socket
	p.mu.Unlock()
	t.Cleanup(func() {
		_ = conn.Close()
		<-socket.stopped
	})
	go p.read(socket)
	if _, err := p.write(socket, p.frame(roomMessageSync, ygsync.EncodeSyncStep1(p.doc)), nil); err != nil {
		t.Fatalf("send the SyncStep1 of %s's socket: %v", p.login, err)
	}
	synced := false
	p.awaitSocket(t, socket, fmt.Sprintf("the room to send %s's socket the document", p.login), func() (string, bool) {
		for _, message := range socket.trace {
			if !message.sent && message.frame.kind == roomMessageSync && message.frame.syncKind == ygsync.MsgSyncStep2 {
				synced = true
			}
		}
		return fmt.Sprintf("%d frames sent and read", len(socket.trace)), synced || socket.ended
	})
	if !synced {
		t.Fatalf("%s's socket ended before the room sent the document: %v\n%s", p.login, p.ending(socket), process.Output.String())
	}
}

// current is the socket open now, or the last one.
func (p *statusPeer) current() *statusSocket {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.socket
}

// ending is the read that stopped s's reader, nil while it reads.
func (p *statusPeer) ending(s *statusSocket) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return s.readErr
}

// frame is one Hocuspocus message of the peer's document: the document's name, kind, and body.
func (p *statusPeer) frame(kind uint64, body []byte) []byte {
	return encoding.EncodeBytes(func(encoder *encoding.Encoder) {
		encoder.WriteVarString(p.artifactID)
		encoder.WriteVarUint(kind)
		encoder.WriteRaw(body)
	})
}

// write sends message, one frame, on s, which carries edit, or nil for a frame that carries no
// edit, and answers its place in s's trace. The frame is recorded before it is written, under s's
// writes, so the trace holds the socket's frames in the order they went, and a SyncStatus that
// answers the frame is never read before the frame is in the trace.
func (p *statusPeer) write(s *statusSocket, message []byte, edit *keptEdit) (int, error) {
	frame, err := readRoomFrame(message)
	if err != nil {
		return 0, fmt.Errorf("read the frame the browser sends: %w", err)
	}
	s.writes.Lock()
	defer s.writes.Unlock()
	p.mu.Lock()
	at := len(s.trace)
	s.trace = append(s.trace, traceFrame{sent: true, frame: frame})
	s.readAt = append(s.readAt, time.Time{})
	if frame.answeredWithStatus() {
		if edit != nil {
			edit.carried = append(edit.carried, carriedFrame{socket: s, index: s.answered})
		}
		s.answered++
	}
	s.changedLocked()
	p.mu.Unlock()
	return at, s.conn.WriteMessage(gws.BinaryMessage, message)
}

// read reads s until it ends: it stamps each frame with the moment it read it, applies each sync
// frame to the peer's document, records the frame, and answers the room's SyncStep1 with the
// SyncStep2 of what the document holds that the room lacks. A frame it cannot read or apply stops
// it, and it closes the socket.
func (p *statusPeer) read(s *statusSocket) {
	defer close(s.stopped)
	for {
		_, message, err := s.conn.ReadMessage()
		at := time.Now()
		if err != nil {
			p.end(s, err, nil)
			return
		}
		frame, err := readRoomFrame(message)
		if err != nil {
			p.end(s, nil, fmt.Errorf("read a frame the room sent: %w", err))
			return
		}
		var reply []byte
		if frame.kind == roomMessageSync {
			if reply, err = p.apply(message); err != nil {
				p.end(s, nil, fmt.Errorf("apply a sync frame the room sent: %w", err))
				return
			}
		}
		p.mu.Lock()
		s.trace = append(s.trace, traceFrame{frame: frame})
		s.readAt = append(s.readAt, at)
		s.changedLocked()
		p.mu.Unlock()
		if frame.kind == roomMessageSync && frame.syncKind == ygsync.MsgSyncStep1 && reply != nil {
			// A write that fails finds the socket ended, which the next read reports.
			_, _ = p.write(s, p.frame(roomMessageSync, reply), nil)
		}
	}
}

// apply applies message, a sync frame the room sent, to the peer's document, and answers the
// reply a SyncStep1 asks for.
func (p *statusPeer) apply(message []byte) ([]byte, error) {
	decoder := encoding.NewDecoder(message)
	if _, err := decoder.ReadVarString(); err != nil {
		return nil, err
	}
	if _, err := decoder.ReadVarUint(); err != nil {
		return nil, err
	}
	return ygsync.ApplySyncMessage(p.doc, decoder.RemainingBytes(), nil)
}

// end records that s's reader stopped, on readErr, the read that stopped it, or on failure, a
// frame it could not read or apply, and closes the socket for the latter.
func (p *statusPeer) end(s *statusSocket, readErr, failure error) {
	if failure != nil {
		_ = s.conn.Close()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	s.ended, s.readErr, s.failure = true, readErr, failure
	s.changedLocked()
}

// changedLocked wakes each wait on s. The caller holds the peer's mu.
func (s *statusSocket) changedLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// awaitSocket waits through the shared wait until holds, which reads s under the peer's lock and
// is read again at each change of s, reports true. A reader that stopped on a frame it could not
// read or apply fails the test.
func (p *statusPeer) awaitSocket(t *testing.T, s *statusSocket, what string, holds func() (string, bool)) {
	t.Helper()
	var failure error
	testwait.UntilChanged(t, what, func() (string, bool, <-chan struct{}) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if s.failure != nil {
			failure = s.failure
			return failure.Error(), true, s.changed
		}
		reading, held := holds()
		return reading, held, s.changed
	})
	if failure != nil {
		t.Fatalf("%s's socket: %v", p.login, failure)
	}
}

// send appends a paragraph that holds marker at the end of the peer's document, in one transaction
// of the tree pmdoc reads and writes back as rewriteDocument makes it, and sends the room the
// update it made, as a keystroke's. It returns the edit, which the peer keeps.
func (p *statusPeer) send(t *testing.T, marker string) *keptEdit {
	t.Helper()
	fragment := p.doc.GetXmlFragment("prosemirror")
	var changeErr error
	update := docspeer.Transact(p.doc, func(txn *crdt.Transaction) {
		tree, err := pmdoc.ReadInTransaction(txn, fragment)
		if err != nil {
			changeErr = err
			return
		}
		tree.Children = append(tree.Children, &pmdoc.Node{Type: "paragraph", Children: []*pmdoc.Node{{Type: "text", Text: marker}}})
		changeErr = pmdoc.Update(txn, fragment, tree)
	})
	if changeErr != nil || update == nil {
		t.Fatalf("append %s to the browser's document: %v (an update of %d bytes)", marker, changeErr, len(update))
	}
	edit := &keptEdit{marker: marker, update: update}
	p.mu.Lock()
	p.edits = append(p.edits, edit)
	socket := p.socket
	p.mu.Unlock()
	if _, err := p.write(socket, p.frame(roomMessageSync, ygsync.EncodeUpdate(update)), edit); err != nil {
		t.Fatalf("send the browser's edit %s: %v", marker, err)
	}
	return edit
}

// barrier sends the room a QueryAwareness (message type 3) and waits for the room's answer, its
// awareness, which ygo writes on the socket's write queue as it reads the query (sendAwareness):
// once that answer has been read, so has every SyncStatus the room put on that queue as it applied
// a frame sent before the query. A SyncStatus the room holds for a store is on no queue yet, and
// the barrier does not wait for it.
func (p *statusPeer) barrier(t *testing.T) {
	t.Helper()
	s := p.current()
	query, err := p.write(s, p.frame(roomMessageQueryAwareness, nil), nil)
	if err != nil {
		t.Fatalf("send the room a QueryAwareness: %v", err)
	}
	answered := false
	p.awaitSocket(t, s, "the room's awareness in answer to the browser's QueryAwareness", func() (string, bool) {
		for _, message := range s.trace[query+1:] {
			if !message.sent && message.frame.kind == roomMessageAwareness {
				answered = true
			}
		}
		return fmt.Sprintf("%d frames after the query", len(s.trace)-query-1), answered || s.ended
	})
	if !answered {
		t.Fatalf("the browser's socket ended before the room answered its QueryAwareness: %v", p.ending(s))
	}
}

// awaitEnd waits until the socket open now has ended.
func (p *statusPeer) awaitEnd(t *testing.T) {
	t.Helper()
	s := p.current()
	p.awaitSocket(t, s, "the browser's socket to end", func() (string, bool) {
		return fmt.Sprintf("%d frames sent and read", len(s.trace)), s.ended
	})
}

// reconnect closes the socket open now, if it is still open, and connects again to the document
// on process with the document the peer kept, as the editor does once its socket closed: the
// SyncStep2 it answers the room's SyncStep1 with carries what the room lacks. The new socket starts
// with no frame left to answer, as the editor empties its list as it opens.
func (p *statusPeer) reconnect(t *testing.T, process *dispatchProcess) {
	t.Helper()
	last := p.current()
	_ = last.conn.Close()
	testwait.Receive(t, "the reader of the browser's last socket to stop", last.stopped)
	p.connect(t, process)
}

// resendUnacknowledged writes on the socket open now each edit the peer sent that no frame got a 1
// for, in the order sent, as an Update frame of that edit's own update, as the editor sends its
// pending edits again once it reconnects, and returns those edits. The SyncStep2 of the reconnect
// may already carry an edit: its frame then changes nothing in the room and takes the answer of the
// room's newest store.
func (p *statusPeer) resendUnacknowledged(t *testing.T) []*keptEdit {
	t.Helper()
	p.mu.Lock()
	states := socketStates{}
	var unacknowledged []*keptEdit
	var err error
	for _, edit := range p.edits {
		var state editState
		if state, err = states.edit(edit); err != nil {
			break
		}
		if state != editAcknowledged {
			edit.resent = true
			unacknowledged = append(unacknowledged, edit)
		}
	}
	socket := p.socket
	p.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for _, edit := range unacknowledged {
		if _, err := p.write(socket, p.frame(roomMessageSync, ygsync.EncodeUpdate(edit.update)), edit); err != nil {
			t.Fatalf("send the browser's edit %s again: %v", edit.marker, err)
		}
	}
	return unacknowledged
}

// socketStates is the state of each frame a socket sent that the room answers with a SyncStatus,
// by socket, as pairStatuses pairs its trace, each read once it is first asked for. It is read
// under the peer's lock.
type socketStates map[*statusSocket][]editState

// of is s's states.
func (states socketStates) of(s *statusSocket) ([]editState, error) {
	if read, ok := states[s]; ok {
		return read, nil
	}
	read, err := pairStatuses(s.trace, s.ended)
	if err != nil {
		return nil, fmt.Errorf("pair the SyncStatus frames of the browser's socket: %w", err)
	}
	states[s] = read
	return read, nil
}

// frames is the state of each frame that carried edit, in the order sent.
func (states socketStates) frames(edit *keptEdit) ([]editState, error) {
	read := make([]editState, 0, len(edit.carried))
	for _, frame := range edit.carried {
		socket, err := states.of(frame.socket)
		if err != nil {
			return nil, err
		}
		read = append(read, socket[frame.index])
	}
	return read, nil
}

// edit is edit's state: acknowledged once the room answered a frame that carried it with a 1, on
// any socket, and otherwise the state of the last frame that carried it.
func (states socketStates) edit(edit *keptEdit) (editState, error) {
	frames, err := states.frames(edit)
	if err != nil {
		return "", err
	}
	if slices.Contains(frames, editAcknowledged) {
		return editAcknowledged, nil
	}
	if len(frames) == 0 {
		return editPending, nil
	}
	return frames[len(frames)-1], nil
}

// state is edit's state now (socketStates.edit).
func (p *statusPeer) state(t *testing.T, edit *keptEdit) editState {
	t.Helper()
	p.mu.Lock()
	state, err := socketStates{}.edit(edit)
	p.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// frameStates is the state of each frame that carried edit now, in the order sent.
func (p *statusPeer) frameStates(t *testing.T, edit *keptEdit) []editState {
	t.Helper()
	p.mu.Lock()
	states, err := socketStates{}.frames(edit)
	p.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	return states
}

// answer waits until the last frame that carried edit is answered, or its socket has ended, and
// returns edit's state then.
func (p *statusPeer) answer(t *testing.T, edit *keptEdit) editState {
	t.Helper()
	p.mu.Lock()
	last := edit.carried[len(edit.carried)-1].socket
	p.mu.Unlock()
	var state editState
	var err error
	p.awaitSocket(t, last, fmt.Sprintf("the room's answer to the browser's edit %s", edit.marker), func() (string, bool) {
		if state, err = (socketStates{}).edit(edit); err != nil {
			return err.Error(), true
		}
		return string(state), state != editPending
	})
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// awaitHandshake waits until the room has answered the first frame of the socket open now that the
// room answers with a SyncStatus, the SyncStep2 that answers the room's SyncStep1 (connect sends it
// before it returns), and returns its state.
func (p *statusPeer) awaitHandshake(t *testing.T) editState {
	t.Helper()
	s := p.current()
	var state editState
	var err error
	p.awaitSocket(t, s, "the room's answer to the SyncStep2 of the browser's handshake", func() (string, bool) {
		var states []editState
		if states, err = (socketStates{}).of(s); err != nil {
			return err.Error(), true
		}
		if len(states) == 0 {
			return "no SyncStep2 sent", s.ended
		}
		state = states[0]
		return string(state), state != editPending
	})
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// answeredAt is the moment the reader read the SyncStatus paired with the last frame that carried
// edit. pairStatuses pairs a socket's SyncStatus frames with its answered frames first in, first
// out, so it is the socket's SyncStatus read in that frame's place among them.
func (p *statusPeer) answeredAt(t *testing.T, edit *keptEdit) time.Time {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	last := edit.carried[len(edit.carried)-1]
	statuses := 0
	for at, message := range last.socket.trace {
		if message.sent || message.frame.kind != roomMessageSyncStatus {
			continue
		}
		if statuses == last.index {
			return last.socket.readAt[at]
		}
		statuses++
	}
	t.Fatalf("the browser's socket read %d SyncStatus frames, and none in the place of its edit %s's frame, number %d", statuses, edit.marker, last.index+1)
	return time.Time{}
}

// browserTally is how many of a statusPeer's edits stand in each state (socketStates.edit), and
// whether its socket open now has ended.
type browserTally struct {
	acknowledged, notStored, noAnswer, pending int
	ended                                      bool
}

// tallyLocked is the peer's tally now. The caller holds p.mu.
func (p *statusPeer) tallyLocked() (browserTally, error) {
	states := socketStates{}
	tally := browserTally{ended: p.socket.ended}
	for _, edit := range p.edits {
		state, err := states.edit(edit)
		if err != nil {
			return tally, err
		}
		switch state {
		case editAcknowledged:
			tally.acknowledged++
		case editNotStored:
			tally.notStored++
		case editNoAnswer:
			tally.noAnswer++
		case editPending:
			tally.pending++
		}
	}
	return tally, nil
}

// tally is the peer's tally now.
func (p *statusPeer) tally(t *testing.T) browserTally {
	t.Helper()
	p.mu.Lock()
	tally, err := p.tallyLocked()
	p.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	return tally
}

// awaitTally waits until holds reports true of the peer's tally, or the socket open now has ended,
// and returns the tally then.
func (p *statusPeer) awaitTally(t *testing.T, what string, holds func(browserTally) bool) browserTally {
	t.Helper()
	var tally browserTally
	var err error
	p.awaitSocket(t, p.current(), what, func() (string, bool) {
		if tally, err = p.tallyLocked(); err != nil {
			return err.Error(), true
		}
		return fmt.Sprintf("%+v", tally), holds(tally) || tally.ended
	})
	if err != nil {
		t.Fatal(err)
	}
	return tally
}

// editReading is one kept edit as a count reads it: its marker, its state, and whether the peer
// sent it again.
type editReading struct {
	marker string
	state  editState
	resent bool
}

// readings reads each edit the peer sent, in the order sent.
func (p *statusPeer) readings(t *testing.T) []editReading {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	states := socketStates{}
	readings := make([]editReading, 0, len(p.edits))
	for _, edit := range p.edits {
		state, err := states.edit(edit)
		if err != nil {
			t.Fatal(err)
		}
		readings = append(readings, editReading{marker: edit.marker, state: state, resent: edit.resent})
	}
	return readings
}

// ───── the marker ledger ────────────────────────────────────────────────────

// The writers a marker names (markerLedger.marker): a browser's edit and an agent's write.
const (
	browserWriter = 'b'
	agentWriter   = 'a'
)

// markerPattern is every marker markerLedger.marker issues.
var markerPattern = regexp.MustCompile(`ack[ab][0-9]{4}x`)

// countMarkers is how many times text holds each marker.
func countMarkers(text string) map[string]int {
	counts := make(map[string]int)
	for _, marker := range markerPattern.FindAllString(text, -1) {
		counts[marker]++
	}
	return counts
}

// markerLedger issues the markers of a run's edits, ack<writer><4 digits>x, each an identity of
// its own that its edit writes in a paragraph of its own, and keeps which edits the server
// acknowledged: each agent write answered 2xx (acknowledgeAgent), and each edit a statusPeer it
// counts (countBrowser) read a 1 for.
type markerLedger struct {
	mu       sync.Mutex
	issued   map[rune]int
	agent    []string
	browsers []*statusPeer
}

func newMarkerLedger() *markerLedger {
	return &markerLedger{issued: make(map[rune]int)}
}

// marker issues the next marker of writer, browserWriter or agentWriter.
func (l *markerLedger) marker(writer rune) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.issued[writer]++
	return fmt.Sprintf("ack%c%04dx", writer, l.issued[writer])
}

// acknowledgeAgent records that the server answered the agent's write of marker 2xx.
func (l *markerLedger) acknowledgeAgent(marker string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.agent = append(l.agent, marker)
}

// countBrowser has every count read browser's edits.
func (l *markerLedger) countBrowser(browser *statusPeer) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.browsers = append(l.browsers, browser)
}

// editCounts is one count of a run's edits against a stored text: the acknowledged edits of the
// browsers and of the agent, of those the ones the text misses and the ones it holds more than
// once, the browsers' edits no frame got a 1 for, and of the edits a browser sent again the ones
// the text holds once.
type editCounts struct {
	browser, agent, missing, twice, unacknowledged, replayedOnce int
}

// count counts the run's edits in text, a stored document.
func (l *markerLedger) count(t *testing.T, text string) editCounts {
	t.Helper()
	stored := countMarkers(text)
	l.mu.Lock()
	agent := slices.Clone(l.agent)
	browsers := slices.Clone(l.browsers)
	l.mu.Unlock()
	var counts editCounts
	acknowledged := func(marker string) {
		switch n := stored[marker]; {
		case n == 0:
			counts.missing++
		case n > 1:
			counts.twice++
		}
	}
	for _, marker := range agent {
		counts.agent++
		acknowledged(marker)
	}
	for _, browser := range browsers {
		for _, edit := range browser.readings(t) {
			if edit.state == editAcknowledged {
				counts.browser++
				acknowledged(edit.marker)
			} else {
				counts.unacknowledged++
			}
			if edit.resent && stored[edit.marker] == 1 {
				counts.replayedOnce++
			}
		}
	}
	return counts
}

// line is the count's one line, naming t's top-level test and its row, or "-" for a test with no
// rows.
func (c editCounts) line(t *testing.T) string {
	test, row, _ := strings.Cut(t.Name(), "/")
	if row == "" {
		row = "-"
	}
	return fmt.Sprintf("acknowledged edits: test=%s row=%s browser=%d agent=%d missing=%d twice=%d unacknowledged=%d replayed-once=%d",
		test, row, c.browser, c.agent, c.missing, c.twice, c.unacknowledged, c.replayedOnce)
}

// ───── the agent, the other editor and the database ──────────────────────────

// agentEdit is the body of the agent's write that appends marker at the end of the document as a
// paragraph of its own, its actor the agent's session, as editBody names it.
func agentEdit(marker string) string {
	return fmt.Sprintf(`{"ops":[{"op":"insert","after":"end","markdown":%q}],"actor":{"kind":"session","id":%q}}`,
		marker+"\n", multiprocessAgentSession)
}

// requireAgentWrite has the agent write marker through process, and fails the test unless process
// answers it 2xx.
func requireAgentWrite(t *testing.T, process *dispatchProcess, artifactID, marker string) {
	t.Helper()
	if answer := process.send(t, http.MethodPost, editPath(artifactID), agentEdit(marker), asAgent()); answer.status/100 != 2 {
		t.Fatalf("the agent's write of %s: %s, want a 2xx answer:\n%s", marker, answer, process.Output.String())
	}
}

// awaitReceived waits until editor's copy of the document holds marker, and fails the test when its
// connection ends first.
func awaitReceived(t *testing.T, editor *docstest.Peer, marker string) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("the other editor's copy of the document to hold %s", marker), func() (string, bool) {
		text := markdown(editor)
		if strings.Contains(text, marker) {
			return text, true
		}
		if peerEnded(editor) {
			t.Fatalf("the other editor's connection ended (close code %d) before its copy held %s: it reads %q", editor.CloseCode(), marker, text)
		}
		return text, false
	})
}

// awaitNoSettlementOwed waits until the document owes no settlement (settlementOwed). A row that
// then holds doc_updates, or fails its commits, meets no settlement of the document: a settlement
// holds the document's lock while it writes (lockDocumentRoom), so one held on doc_updates would
// hold the room's append on that lock rather than on the table's, and one failed would fail the
// room on its own.
func awaitNoSettlementOwed(t *testing.T, pair *dispatchPair, artifactID string) {
	t.Helper()
	testwait.Until(t, "the document's owed settlement to commit", func() (string, bool) {
		return "owed", !settlementOwed(t, pair.database, artifactID)
	})
}

// roomAppendsWaitingOnTheLock waits until a backend of this test's database that the room-appends
// pool opened waits on a lock with its insert into doc_updates, and returns the pid of each that
// does. The pool's connections name themselves dispatch-room-appends in pg_stat_activity, as
// TestSyncedEditorWaitsForItsOwnAppend reads them, and every other insert into doc_updates runs on
// another pool.
func roomAppendsWaitingOnTheLock(t *testing.T, pair *dispatchPair) []int32 {
	t.Helper()
	return testwait.Until(t, "a room append to wait on doc_updates' lock", func() ([]int32, bool) {
		rows, err := pair.database.Pool.Query(context.Background(), `
			select pid from pg_stat_activity
			where datname = current_database() and application_name = 'dispatch-room-appends'
				and `+lockwaittest.Waiting+` and query like '%insert into doc_updates%'
			order by pid`)
		if err != nil {
			t.Fatalf("read the room appends waiting on doc_updates' lock: %v", err)
		}
		pids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
		if err != nil {
			t.Fatalf("read the room appends waiting on doc_updates' lock: %v", err)
		}
		return pids, len(pids) > 0
	})
}

// holdDocUpdates begins a transaction of this test's database that takes doc_updates in share
// mode, so every writer's insert into doc_updates waits on its lock until the caller commits the
// transaction or rolls it back; the test's cleanup rolls it back as well.
func holdDocUpdates(t *testing.T, pair *dispatchPair) pgx.Tx {
	t.Helper()
	ctx := context.Background()
	gate, err := pair.database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the transaction that holds doc_updates: %v", err)
	}
	t.Cleanup(func() { _ = gate.Rollback(ctx) })
	if _, err := gate.Exec(ctx, `lock table doc_updates in share mode`); err != nil {
		t.Fatalf("lock doc_updates: %v", err)
	}
	return gate
}

// requireHeldEditUnstored fails the test unless the stored text holds no copy of held, the
// browser's edit whose append waits on doc_updates' lock (holdDocUpdates).
func requireHeldEditUnstored(t *testing.T, pair *dispatchPair, artifactID string, held *keptEdit) {
	t.Helper()
	if stored := countMarkers(storedText(t, pair, artifactID))[held.marker]; stored != 0 {
		t.Fatalf("the stored text holds the browser's edit %s %d times while its append waits on the lock, want none", held.marker, stored)
	}
}

// terminateBackend ends the backend pid of this test's database (pg_terminate_backend), and waits
// until pg_stat_activity lists it no more.
func terminateBackend(t *testing.T, pair *dispatchPair, pid int32) {
	t.Helper()
	ctx := context.Background()
	var signalled bool
	if err := pair.database.Pool.QueryRow(ctx, `select pg_terminate_backend($1)`, pid).Scan(&signalled); err != nil {
		t.Fatalf("terminate backend %d: %v", pid, err)
	}
	t.Logf("pg_terminate_backend(%d) answered %t", pid, signalled)
	testwait.Until(t, fmt.Sprintf("backend %d to be gone", pid), func() (string, bool) {
		var listed bool
		if err := pair.database.Pool.QueryRow(ctx, `select exists (select from pg_stat_activity where pid = $1)`, pid).Scan(&listed); err != nil {
			t.Fatalf("read whether backend %d is gone: %v", pid, err)
		}
		return fmt.Sprintf("listed %t", listed), !listed
	})
}

// failDocumentUpdateCommits makes each commit that wrote a row of artifactID's doc_updates fail at
// that commit, in the form of docs' failDocumentCommits: a constraint trigger deferred to the
// commit, so every statement of the transaction succeeds and the commit is what errors. With
// roomAppends it fails only the commits of the room-appends pool, whose connections name
// themselves dispatch-room-appends (a browser's appends); without it, only every other writer's.
// It answers the call that drops the trigger.
func failDocumentUpdateCommits(t *testing.T, pair *dispatchPair, artifactID string, roomAppends bool) func() {
	t.Helper()
	ctx := context.Background()
	writers := "<>"
	if roomAppends {
		writers = "="
	}
	if _, err := pair.database.Pool.Exec(ctx, `
		create function fail_document_update_commit() returns trigger language plpgsql as $$
		begin
			raise exception 'the test fails this commit of a row of document %', new.artifact_id;
		end
		$$
	`); err != nil {
		t.Fatalf("create the commit-failing trigger function: %v", err)
	}
	if _, err := pair.database.Pool.Exec(ctx, fmt.Sprintf(`
		create constraint trigger fail_document_update_commit after insert on doc_updates
		deferrable initially deferred for each row
		when (new.artifact_id = '%s' and current_setting('application_name') %s 'dispatch-room-appends')
		execute function fail_document_update_commit()
	`, artifactID, writers)); err != nil {
		t.Fatalf("create the commit-failing trigger: %v", err)
	}
	return func() {
		t.Helper()
		if _, err := pair.database.Pool.Exec(ctx, `
			drop trigger fail_document_update_commit on doc_updates;
			drop function fail_document_update_commit();
		`); err != nil {
			t.Fatalf("drop the commit-failing trigger: %v", err)
		}
	}
}

// closeIssueUnheard closes the issue key, its closed_at ago before the database's clock, in one
// transaction that turns off for that one update the trigger that tells every process of a close
// (issues_open_notify), so no room hears of it: as a room on a process whose listener is redialing
// does not. Only the append gate's own read of the issue (append_gate.go) then sees the close.
func closeIssueUnheard(t *testing.T, pair *dispatchPair, key string, ago time.Duration) {
	t.Helper()
	ctx := context.Background()
	tx, err := pair.database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the issue's close: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `alter table issues disable trigger issues_open_notify`); err != nil {
		t.Fatalf("turn off the issue-open notification: %v", err)
	}
	closed, err := tx.Exec(ctx, `update issues set closed_at = clock_timestamp() - make_interval(secs => $2) where key = $1`, key, ago.Seconds())
	if err != nil || closed.RowsAffected() != 1 {
		t.Fatalf("close %s: %v (%d rows)", key, err, closed.RowsAffected())
	}
	// The close queues deferred projection triggers on issues. Run them before changing the
	// notification trigger's state, while that trigger remains off for this update.
	if _, err := tx.Exec(ctx, `set constraints all immediate`); err != nil {
		t.Fatalf("run the issue's deferred triggers before restoring its notification: %v", err)
	}
	if _, err := tx.Exec(ctx, `alter table issues enable trigger issues_open_notify`); err != nil {
		t.Fatalf("turn the issue-open notification on again: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the issue's close: %v", err)
	}
}

// waitPastTheClose waits until the database's clock, which the append gate reads the close's age
// on, reads at least past after the issue key's close, and fails the test unless it does. It
// waits in the database, in one statement, as docs' waitPastCloseMargin does. An issue with no
// close, its closed_at null, scans into no float64, so it fails the test too.
func waitPastTheClose(t *testing.T, pair *dispatchPair, key string, past time.Duration) {
	t.Helper()
	ctx := context.Background()
	if _, err := pair.database.Pool.Exec(ctx, `
		select pg_sleep(greatest(0::double precision,
			$2::double precision - extract(epoch from clock_timestamp() - closed_at)::double precision))
		from issues where key = $1
	`, key, past.Seconds()); err != nil {
		t.Fatalf("wait on the database's clock until %v past %s's close: %v", past, key, err)
	}
	var since float64
	if err := pair.database.Pool.QueryRow(ctx,
		`select extract(epoch from clock_timestamp() - closed_at)::float8 from issues where key = $1`, key).Scan(&since); err != nil {
		t.Fatalf("read how long ago %s closed: %v", key, err)
	}
	if since < past.Seconds() {
		t.Fatalf("the database's clock stands %.3fs past %s's close, want at least %v", since, key, past)
	}
}
