package docs

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"

	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testcleanup"
	"github.com/sjawhar/envoy/internal/testwait"
)

// A browser's update that the room's persistence reports not stored (StoreUpdateStored) gets no
// positive answer: ygo answers it with a SyncStatus of 0 while its socket is open
// (Server.AnswerOnceStored). Each drop of the rule closes the room: a failed room and a failed
// append through the failed room's eviction (failRoom, evictFailed), and a closed issue's refusal
// and cut through the close of the refused room instance (refuseClosedIssueAppend,
// closeRefusedAppendRoom). ygo's CloseRoom closes each socket of the room before it flushes the
// room's persistence, so on a real process the 0 races that close. Here each row holds the close
// where it starts (beforeFailedEviction, beforeRefusedAppendClose), and a page's socket reads the
// SyncStatus (Hocuspocus message type 8) of each drop: an update of a room that has failed, a
// run a closed issue refuses whole, an update past a closed issue's cut, and an update whose
// append failed. The room answers the page's probe 1 first, so the socket is writable and a 0 is
// the drop's. Each row then checks that no stored update carries the dropped edit, that the drop
// started the close the row expects, and lets that close go on, which ends the page's socket.
func TestADroppedUpdateIsAnsweredZeroWhileItsSocketIsOpen(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name string
		// failed is whether the drop fails the room, so the close it starts is the failed room's
		// eviction; otherwise it is the close for the room's closed issue.
		failed bool
		drop   func(t *testing.T, r *droppedAnswerRoom)
	}{
		{name: "room-failed", failed: true, drop: func(t *testing.T, r *droppedAnswerRoom) {
			// The room fails before the edit, and its eviction waits, so the room still takes the
			// edit, and its call finds the room failed and drops it (dropUpdate).
			r.service.failRoom(r.artifactID, errors.New("test: fail the room before the page's edit"))
			r.requireDropped(t, "An edit of a room that has failed.")
		}},
		{name: "issue-closed-refuses-the-run-whole", drop: func(t *testing.T, r *droppedAnswerRoom) {
			// The issue closed longer ago than closeMargin before the edit, and no room sync runs
			// here, so nothing tells the room: the gate refuses the run of the edit whole
			// (ErrIssueClosed).
			writeIssueClosedAgo(t, r.database, "DOC-1", closeMargin+30*time.Second)
			r.requireDropped(t, "An edit made after the close.")
		}},
		{name: "past-the-close-cut", drop: func(t *testing.T, r *droppedAnswerRoom) {
			// One keystroke the room takes while the close is within closeMargin and one it takes
			// after the margin is out, both queued behind the room's held appends, as
			// queueAKeystrokeEachSideOfTheClose arranges them for a browser's peer: the first
			// one's batch runs through the second, stores the first and cuts the second
			// (RoomFlush.cut), whose own call then has it refused.
			const inTime, afterTheClose = "typed in time", "typed after the close"
			if err := r.service.HoldRoomPersistence(r.artifactID, 3*closeMargin); err != nil {
				t.Fatalf("hold the room's appends: %v", err)
			}
			writeIssueClosed(t, r.database, "DOC-1", true)
			sendUpdate(t, r.page, r.artifactID, typedParagraph(t, inTime))
			waitPastCloseMargin(t, r.database, "DOC-1")
			// Half a margin past the margin: the gate judges the second keystroke's age on this
			// process's clock against the close on the database's, so the two need only run at
			// about the same rate.
			time.Sleep(closeMargin / 2)
			sendUpdate(t, r.page, r.artifactID, typedParagraph(t, afterTheClose))
			var queued []*queuedClass
			waitFor(t, roomWait(t), "both keystrokes to be queued on the room", func() bool {
				state := r.service.lockExistingState(r.artifactID)
				if state == nil {
					return false
				}
				defer r.service.unlockState(r.artifactID, state)
				queued = slices.Clone(state.updateClasses)
				return len(queued) == 2
			})
			if through, _, _ := r.service.roomBatchThrough(r.artifactID, queued[0], false); through != queued[1].seq {
				t.Fatalf("the batch of the first keystroke runs through position %d, not the second keystroke's %d: the two are not one run the close cuts", through, queued[1].seq)
			}
			// The room answers the two in the order they arrived, and the second's 0 comes once its
			// own call has returned, after the first's batch has committed.
			if flag := r.answer(t); flag != 1 {
				t.Fatalf("the room answered the keystroke it took in time with SyncStatus %d, want 1: its batch stores it", flag)
			}
			if flag := r.answer(t); flag != 0 {
				t.Fatalf("the room answered the keystroke past the close's cut with SyncStatus %d, want 0: the gate cut it and refused it", flag)
			}
			if !historyCarries(storedHistory(t, r.service.store, r.artifactID), inTime) {
				t.Fatal("no stored update carries the keystroke the room took in time, which the room answered 1")
			}
			r.requireUnstored(t, afterTheClose)
		}},
		{name: "append-failed", failed: true, drop: func(t *testing.T, r *droppedAnswerRoom) {
			// The edit's own batch fails at its commit, which fails the room (appendFailed).
			failDocumentCommits(t, r.database, r.artifactID)
			r.requireDropped(t, "An edit whose append fails.")
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			r := newDroppedAnswerRoom(t)
			row.drop(t, r)
			r.requireTheClose(t, row.failed)
		})
	}
}

// droppedAnswerRoom is one row's room: a document on an open issue with its seeded text stored,
// served over HTTP by a service of its own on a database of its own whose room appends a test can
// hold (newHeldAppendsService), and a writable page's socket to its room, which has answered the
// page's probe. The room's close waits where each drop starts it - the failed room's eviction
// (beforeFailedEviction), the close for the room's closed issue (beforeRefusedAppendClose) -
// until the row lets it go.
type droppedAnswerRoom struct {
	service    *Service
	database   *store.Store
	artifactID string
	page       *gws.Conn
	// evicting and refusing are closed once the failed room's eviction, or the close for the
	// room's closed issue, has started and waits.
	evicting, refusing chan struct{}
	// release lets each held close go on. It runs at the latest as the row's cleanups begin, before
	// the server's close and the service's shutdown, which waits for the closes it holds.
	release func()
}

// newDroppedAnswerRoom builds a row's room, holds its closes, and has its page's probe answered
// 1 and stored, so every update of the room before the row's own has landed.
func newDroppedAnswerRoom(t *testing.T) *droppedAnswerRoom {
	t.Helper()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newHeldAppendsService(t, database)
	r := &droppedAnswerRoom{
		service:    service,
		database:   database,
		artifactID: artifactID,
		evicting:   make(chan struct{}),
		refusing:   make(chan struct{}),
	}
	let := make(chan struct{})
	var released, evicted, refused sync.Once
	r.release = func() { released.Do(func() { close(let) }) }
	testcleanup.Add(t, r.release)
	service.beforeFailedEviction = func(room string) {
		if room == artifactID {
			evicted.Do(func() { close(r.evicting) })
			<-let
		}
	}
	service.beforeRefusedAppendClose = func(room string) {
		if room == artifactID {
			refused.Do(func() { close(r.refusing) })
			<-let
		}
	}
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	r.page = mustDialPage(t, server.URL, artifactID, page(pmdoc.SchemaVersion(), pmdoc.SchemaCreatable()))
	if !probeWritable(t, r.page, artifactID) {
		t.Fatal("the room answered the page's probe 0: the page's socket is read-only, so a 0 for its edit would not be the drop's")
	}
	waitForLandedAppends(t, service, artifactID)
	return r
}

// answer reads the room's messages until its next SyncStatus and returns that status's flag. The
// read fails the test when the socket ends first.
func (r *droppedAnswerRoom) answer(t *testing.T) uint64 {
	t.Helper()
	flag, err := readUntil(t, r.page, 8).ReadVarUint() // Hocuspocus SyncStatus.
	if err != nil {
		t.Fatalf("read the SyncStatus: %v", err)
	}
	return flag
}

// requireDropped sends the page's edit typing text and fails the test unless the room answers it 0
// and no stored update carries it.
func (r *droppedAnswerRoom) requireDropped(t *testing.T, text string) {
	t.Helper()
	sendUpdate(t, r.page, r.artifactID, typedParagraph(t, text))
	if flag := r.answer(t); flag != 0 {
		t.Fatalf("the room answered the dropped edit %q with SyncStatus %d, want 0", text, flag)
	}
	r.requireUnstored(t, text)
}

// requireUnstored fails the test when a stored update of the room's document carries text.
func (r *droppedAnswerRoom) requireUnstored(t *testing.T, text string) {
	t.Helper()
	if historyCarries(storedHistory(t, r.service.store, r.artifactID), text) {
		t.Fatalf("a stored update carries the edit %q, which the room answered 0", text)
	}
}

// requireTheClose waits for the close the row expects to start - the failed room's eviction
// where failed is set, the close for the room's closed issue otherwise - and fails the test where
// the other started too. It then lets the close go on and reads the page's socket until the server
// ends it (awaitServerClose).
func (r *droppedAnswerRoom) requireTheClose(t *testing.T, failed bool) {
	t.Helper()
	started, other, what := r.refusing, r.evicting, "the close for the room's closed issue"
	if failed {
		started, other, what = r.evicting, r.refusing, "the failed room's eviction"
	}
	testwait.Receive(t, what+" to start", started)
	select {
	case <-other:
		t.Errorf("both the failed room's eviction and the close for the room's closed issue started, want only %s", what)
	default:
	}
	r.release()
	_ = awaitServerClose(t, r.page, what+" ending the page's socket")
}
