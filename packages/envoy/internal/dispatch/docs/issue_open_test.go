package docs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/persistence"

	"github.com/sjawhar/envoy/internal/dispatch/docs/docspeer"
	"github.com/sjawhar/envoy/internal/dispatch/docs/docstest"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testcleanup"
	"github.com/sjawhar/envoy/internal/testwait"
)

// Closing or reopening an issue changes every process's rooms of its documents (plan
// D5). The trigger migration 20261101181500 puts on issues.closed_at notifies
// dispatch_issue_open_changed from the transaction that wrote it, whichever process wrote it; each
// process's room sync reads the issue and closes its rooms of the issue's documents
// (issueOpenChanged), so their browsers reconnect with the scope the issue now allows, which ygo
// fixes when a browser connects. A browser's append on a closed issue is refused by the append
// gate, which reads the issue itself, whether the notification reached the room's process or not,
// unless the room took the update no later than closeMargin after the close committed.

// writeIssueClosed sets issueKey's closed_at in database as PATCH /api/v1/issues/{key} does when it
// closes or reopens the issue: a commit whose notification reaches every process listening.
func writeIssueClosed(t *testing.T, database *store.Store, issueKey string, closed bool) {
	t.Helper()
	statement := `update issues set closed_at = null where key = $1`
	if closed {
		statement = `update issues set closed_at = now() where key = $1`
	}
	if _, err := database.Pool.Exec(context.Background(), statement, issueKey); err != nil {
		t.Fatalf("set issue %s closed=%t: %v", issueKey, closed, err)
	}
}

// writeIssueClosedAgo sets issueKey's closed_at in database to closedAgo before now, the row a
// close that far back leaves: the append gate weighs a browser's update against the close's age
// (closeMargin), and back-dating the row puts the close that far behind without the test waiting
// there in real time (waitPastCloseMargin waits instead, where the close must be a real one).
func writeIssueClosedAgo(t *testing.T, database *store.Store, issueKey string, closedAgo time.Duration) {
	t.Helper()
	if _, err := database.Pool.Exec(context.Background(),
		`update issues set closed_at = now() - make_interval(secs => $2) where key = $1`, issueKey, closedAgo.Seconds()); err != nil {
		t.Fatalf("close issue %s %v ago: %v", issueKey, closedAgo, err)
	}
}

// waitPastCloseMargin waits on the database's clock until it stands more than closeMargin past
// the moment issueKey closed (issues.closed_at), and fails the test unless it does. Inside the
// margin the gate admits a browser's update whatever its age (observedBeforeClose), so a test of
// the age term must put the close that far behind first. It waits in the database, in one
// statement, rather than sleeping on this process's clock: the two terms the gate compares are
// read on the database's clock and this one, and only the database's says when the margin is out.
func waitPastCloseMargin(t *testing.T, database *store.Store, issueKey string) {
	t.Helper()
	ctx := context.Background()
	if _, err := database.Pool.Exec(ctx, `
		select pg_sleep(greatest(0::double precision,
			$2::double precision - extract(epoch from clock_timestamp() - closed_at)::double precision))
		from issues where key = $1
	`, issueKey, (closeMargin + 50*time.Millisecond).Seconds()); err != nil {
		t.Fatalf("wait out issue %s's close margin: %v", issueKey, err)
	}
	var micros *int64
	if err := database.Pool.QueryRow(ctx, `
		select (extract(epoch from clock_timestamp() - closed_at) * 1000000)::bigint from issues where key = $1
	`, issueKey).Scan(&micros); err != nil {
		t.Fatalf("read how long ago issue %s closed: %v", issueKey, err)
	}
	if micros == nil {
		t.Fatalf("issue %s is open, so no close margin applies and nothing waits it out", issueKey)
	}
	if closedFor := time.Duration(*micros) * time.Microsecond; closedFor <= closeMargin {
		t.Fatalf("the database's clock stands %s past issue %s's close, want more than the gate's close margin of %s",
			closedFor.Round(time.Millisecond), issueKey, closeMargin)
	}
}

// setIssueClosedHere writes issueKey's closed_at (writeIssueClosed) and hands service the
// notification that commit sends, at once and on the test's goroutine, for a test that runs no
// room sync.
func setIssueClosedHere(t *testing.T, service *Service, issueKey string, closed bool) {
	t.Helper()
	writeIssueClosed(t, service.store, issueKey, closed)
	service.issueOpenChanged(store.WithTransactionTracking(context.Background()), issueKey)
}

// connectWithScope connects login's browser to artifactID's room through the document server at
// serverURL, authenticates it as the dashboard's editor does, and fails unless the room granted
// scope ("read-write" or "readonly") and the browser holds the stored document text.
func connectWithScope(t *testing.T, serverURL, artifactID, login, scope, text string) *docstest.Peer {
	t.Helper()
	return requireScopeAndText(t, connectPeer(t, serverURL, artifactID, login), login, scope, text)
}

// requireScopeAndText authenticates login's connected browser as the dashboard's editor does and
// fails unless the room granted scope ("read-write" or "readonly") and the browser holds the
// stored document text. It is what connectWithScope does after the dial, for a test whose
// browser dialled on a goroutine of its own because its admission was parked
// (connectBrowserAsync).
func requireScopeAndText(t *testing.T, peer *docstest.Peer, login, scope, text string) *docstest.Peer {
	t.Helper()
	granted, err := peer.AwaitAuthentication(t, strconv.Itoa(pmdoc.SchemaVersion()))
	if err != nil {
		t.Fatalf("authenticate %s's browser: %v", login, err)
	}
	if granted != scope {
		t.Fatalf("%s's browser was granted %q, want %q", login, granted, scope)
	}
	if err := peer.AwaitText(t, peerMarkdown, text); err != nil {
		t.Fatalf("%s's browser: %v", login, err)
	}
	return peer
}

// requireEnds fails unless the room closes peer's socket, waiting for that through the shared
// wait (testwait.Receive).
func requireEnds(t *testing.T, peer *docstest.Peer, what string) {
	t.Helper()
	testwait.Receive(t, fmt.Sprintf("the room to close the browser's socket (%s)", what), peer.Ended)
}

// residentRoomMarkdown is what service's resident room of artifactID renders, "" with none resident.
func residentRoomMarkdown(t *testing.T, service *Service, artifactID string) string {
	t.Helper()
	live := service.srv.GetDoc(artifactID)
	if live == nil {
		return ""
	}
	tree, err := treeOf(live)
	if err != nil {
		t.Fatalf("read the room's document: %v", err)
	}
	markdown, err := renderTree(tree)
	if err != nil {
		t.Fatalf("render the room's document: %v", err)
	}
	return markdown
}

// requireKeystrokeDropped types over the first paragraph in peer's read-only browser and fails if
// service's room took it or the store moved past head. The room answers peer's messages in order,
// so once it has answered the request for its document that follows the keystroke, it has dealt
// with the keystroke; the answers already received are drained first, so the one waited for is
// that request's.
func requireKeystrokeDropped(t *testing.T, service *Service, peer *docstest.Peer, artifactID string, head int64) {
	t.Helper()
	for drained := false; !drained; {
		select {
		case <-peer.Answers:
		default:
			drained = true
		}
	}
	typeOver(t, peer, "before", "typed on a closed issue")
	if err := peer.AskForDocument(); err != nil {
		t.Fatalf("ask the room for its document: %v", err)
	}
	select {
	case <-peer.Answers:
	case <-time.After(roomWait(t)):
		t.Fatal("the room never answered the request for its document")
	}
	if markdown := residentRoomMarkdown(t, service, artifactID); strings.Contains(markdown, "typed on a closed issue") {
		t.Fatalf("the room took a read-only browser's keystroke on the closed issue: it holds %q", markdown)
	}
	if moved := storedHead(t, service.store, artifactID); moved != head {
		t.Fatalf("the document moved from update %d to %d after the close: an update on a closed issue was stored", head, moved)
	}
}

// Two processes on one database each hold a room of the document with a browser in it. The issue
// closes through task B's pool, as a PATCH on task B commits it: both rooms close, task B's
// included, since the process that writes the change hears it like every other; each browser
// reconnects read-only, and a keystroke there is neither taken nor stored. The issue reopens through
// task A: both rooms close again, each browser reconnects read-write, and its edit is stored. A
// browser reconnects only once the room it was in is gone from both processes (waitForRoomGone),
// not as soon as its socket ended: the close ends the sockets before it takes the room away, and a
// browser that dials in between lands in that room and has its socket ended again, which the
// dashboard's editor answers by dialing once more and this test's browser does not.
func TestClosingAnIssueOnOneProcessClosesEveryProcessesRoomsAndReopeningMakesThemWritable(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	taskA, serverA := newTestServiceInstance(t, database)
	taskB, serverB := newTestServiceInstance(t, storetest.SecondProcess(t, database))
	seedServiceText(t, taskA, artifactID, "before")
	waitForLandedAppends(t, taskA, artifactID)
	runRoomSync(t, newRoomSync(taskA))
	runRoomSync(t, newRoomSync(taskB))

	alice := connectWithScope(t, serverA.URL, artifactID, "alice", "read-write", "before\n")
	bob := connectWithScope(t, serverB.URL, artifactID, "bob", "read-write", "before\n")

	roomA, roomB := taskA.srv.GetDoc(artifactID), taskB.srv.GetDoc(artifactID)
	writeIssueClosed(t, taskB.store, "DOC-1", true)
	requireEnds(t, alice, "closing the issue through task B left alice's browser on task A connected")
	requireEnds(t, bob, "closing the issue through task B left bob's browser on task B connected")
	waitForRoomGone(t, taskA, artifactID, "DOC-1", roomA)
	waitForRoomGone(t, taskB, artifactID, "DOC-1", roomB)
	alice = connectWithScope(t, serverA.URL, artifactID, "alice", "readonly", "before\n")
	bob = connectWithScope(t, serverB.URL, artifactID, "bob", "readonly", "before\n")
	closedHead := storedHead(t, database, artifactID)
	requireKeystrokeDropped(t, taskA, alice, artifactID, closedHead)
	requireKeystrokeDropped(t, taskB, bob, artifactID, closedHead)

	roomA, roomB = taskA.srv.GetDoc(artifactID), taskB.srv.GetDoc(artifactID)
	writeIssueClosed(t, taskA.store, "DOC-1", false)
	requireEnds(t, alice, "reopening the issue through task A left alice's read-only browser on task A connected")
	requireEnds(t, bob, "reopening the issue through task A left bob's read-only browser on task B connected")
	waitForRoomGone(t, taskA, artifactID, "DOC-1", roomA)
	waitForRoomGone(t, taskB, artifactID, "DOC-1", roomB)
	alice = connectWithScope(t, serverA.URL, artifactID, "alice", "read-write", "before\n")
	typeOver(t, alice, "before", "reopened by alice")
	waitFor(t, roomWait(t), "alice's edit on the reopened issue to be stored", func() bool {
		return strings.Contains(storedMarkdown(t, database, artifactID), "reopened by alice")
	})
	bob = connectWithScope(t, serverB.URL, artifactID, "bob", "read-write", "reopened by alice\n")
	typeOver(t, bob, "reopened by alice", "reopened by bob")
	waitFor(t, roomWait(t), "bob's edit on the reopened issue to be stored", func() bool {
		return strings.Contains(storedMarkdown(t, database, artifactID), "reopened by bob")
	})
}

// A keystroke the room took while the issue was open is stored, even when its append reaches the
// gate only after the close committed: the room's persistence is still storing an earlier update,
// or waits on the document's lock behind a settlement or a compaction, and the close's notification
// closes the room meanwhile, which hands the room's queued updates to the gate (CloseRoom flushes
// it). The room's observer took the update before the close, which the gate tells by comparing the
// update's age with how long ago the issue closed (gateAppend). Here task A's appends wait at a
// gate the test holds (gatedAppends) while the issue closes through task B; alice's socket closes,
// the test opens the gate, her keystroke is stored, and her browser comes back read-only holding
// it. The gate is an event, not a wait: the append stays unstored for exactly as long as the test
// needs, whatever the race detector costs the run, and the test reads back that the keystroke is
// unstored rather than that the head stands still, since a browser's connect makes a durable
// append of its own that changes no content and lands whenever it lands. The gate opens only once
// the close is further behind than closeMargin on the database's clock (waitPastCloseMargin): the
// margin alone admits an update of any age, so until it is out the gate's age term, the one this
// guards, decides nothing.
func TestAKeystrokeTakenBeforeTheIssueClosedIsStoredWhenItsAppendReachesTheGateAfter(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	taskA, appends := newGatedServiceInstance(t, database)
	serverA := newTestServer(t, taskA)
	taskB, _ := newTestServiceInstance(t, storetest.SecondProcess(t, database))
	seedServiceText(t, taskA, artifactID, "before")
	waitForLandedAppends(t, taskA, artifactID)
	runRoomSync(t, newRoomSync(taskA))
	runRoomSync(t, newRoomSync(taskB))
	alice := connectWithScope(t, serverA.URL, artifactID, "alice", "read-write", "before\n")
	waitForLandedAppends(t, taskA, artifactID)

	appends.hold()
	// Registered here, so it runs before every cleanup registered above it: a test that fails
	// with the gate held leaves neither the room's close nor the service's shutdown waiting on an
	// append that never comes.
	testcleanup.Add(t, appends.release)
	typeOver(t, alice, "before", "typed before the close")
	waitFor(t, roomWait(t), "task A's room to take alice's keystroke and its append to reach the held gate", func() bool {
		return appends.waiting.Load() > 0 &&
			strings.Contains(residentRoomMarkdown(t, taskA, artifactID), "typed before the close")
	})
	alicesRoom := taskA.srv.GetDoc(artifactID)
	if alicesRoom == nil {
		t.Fatalf("task A holds no room of %s after alice's keystroke reached it", artifactID)
	}
	writeIssueClosed(t, taskB.store, "DOC-1", true)
	requireEnds(t, alice, "closing the issue through task B left alice's browser on task A connected")
	if stored := storedMarkdown(t, database, artifactID); strings.Contains(stored, "typed before the close") {
		t.Fatalf("the close was meant to take effect while task A held alice's keystroke at the gate, but the store already holds %q", stored)
	}
	// The gate's margin covers the latency of the close's notification, so it admits any update
	// while the close is that recent: the wait puts the close behind it, and the keystroke is
	// then stored for its age alone, the term this test guards.
	waitPastCloseMargin(t, database, "DOC-1")
	// The room's close waits for its persistence to store what it holds (CloseRoom's flush), so
	// once the gate is open and alice's room is gone the keystroke's append has been decided. The
	// wait is for that room alone, not for task A to hold none (waitForRoomGone).
	appends.release()
	waitForRoomGone(t, taskA, artifactID, "DOC-1", alicesRoom)
	if stored := storedMarkdown(t, database, artifactID); !strings.Contains(stored, "typed before the close") {
		t.Fatalf("the keystroke alice typed while the issue was open was dropped by its close: the store holds %q", stored)
	}
	connectWithScope(t, serverA.URL, artifactID, "alice", "readonly", "typed before the close\n")
}

// A browser's update whose append waits for the document's lock - behind a settlement, a
// compaction or another process's write - can find, once it has the lock, a stored history its
// room no longer holds a prefix of: another process wrote the document past the room's cursor, and
// a compaction folded every row into that write's (another process's room retiring on the issue's
// close compacts as it exits). A room closing for its issue takes in no catch-up meanwhile (its
// close holds the room's gate, holdOpen), and the catch-up of any other room reports the history
// replaced. The fold keeps every item the update builds on, so the update is stored
// (storedHistoryHolds). Refused as a replaced history, it failed the room and was dropped, and its
// browser's resend reached a room that is read-only once the issue closed: the keystroke was lost.
// Here a transaction holds the document's lock while alice types, so her append waits on it; the
// issue closes, and the close queues on the lock behind the append (it records the room's latest
// edit source first, setRoomIssueOpen); the transaction writes the document and folds its history
// before it lets go.
func TestAKeystrokeTakenBeforeTheIssueClosedIsStoredWhenACompactionFoldedTheHistoryItsRoomHeld(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	taskA, serverA := newTestServiceInstance(t, database)
	taskB, _ := newTestServiceInstance(t, storetest.SecondProcess(t, database))
	seedServiceText(t, taskA, artifactID, "before")
	waitForLandedAppends(t, taskA, artifactID)
	runRoomSync(t, newRoomSync(taskA))
	var failed atomic.Bool
	taskA.beforeFailedEviction = func(string) { failed.Store(true) }
	alice := connectWithScope(t, serverA.URL, artifactID, "alice", "read-write", "before\n")
	// The connect stores nothing: alice's copy holds nothing the room lacks, and a transaction
	// that changes nothing commits no update (ygo calls no update observer for one,
	// reearth/ygo#350), so the head read below is the head her keystroke is appended on.
	head := storedHead(t, database, artifactID)

	holder, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the transaction that holds the document's lock: %v", err)
	}
	defer holder.Rollback(ctx)
	if err := lockDocumentRoom(ctx, holder, artifactID); err != nil {
		t.Fatalf("hold the document's lock: %v", err)
	}
	typeOver(t, alice, "before", "typed before the close")
	storetest.WaitForLockWaiters(t, holder, 1)
	writeIssueClosed(t, taskB.store, "DOC-1", true)
	storetest.WaitForLockWaiters(t, holder, 2)

	foldHistoryPastRoom(t, holder, artifactID, head)
	alicesRoom := taskA.srv.GetDoc(artifactID)
	if alicesRoom == nil {
		t.Fatal("task A's room closed before its append reached the store, so nothing here is tested")
	}
	if err := holder.Commit(ctx); err != nil {
		t.Fatalf("release the document's lock: %v", err)
	}

	requireEnds(t, alice, "closing the issue left alice's browser on task A connected")
	waitForRoomGone(t, taskA, artifactID, "DOC-1", alicesRoom)
	if stored := storedMarkdown(t, database, artifactID); !strings.Contains(stored, "typed before the close") {
		t.Fatalf("the keystroke alice typed while the issue was open was dropped: the store holds %q", stored)
	}
	if failed.Load() {
		t.Fatal("the keystroke's append failed task A's room")
	}
}

// foldHistoryPastRoom writes artifactID as another process would, in holder, which holds the
// document's lock, past head, the cursor of the room a test holds, and then folds the history as
// Compact does with a keep of one: one row, the head, holding the state of every row through it. No
// row at or below head remains, and the fold keeps every item of the history, so the room's
// browser updates still build on it (storedHistoryHolds).
func foldHistoryPastRoom(t *testing.T, holder pgx.Tx, artifactID string, head int64) {
	t.Helper()
	ctx := context.Background()
	through := persistence.Version(head)
	stored, err := documentThrough(nil, artifactID, through, storedUpdates(ctx, holder, artifactID, through), maxUpdateItems)
	if err != nil {
		t.Fatalf("read the stored document: %v", err)
	}
	before := stored.StateVector()
	written := stored.GetMap("written-by-task-b")
	stored.Transact(func(txn *crdt.Transaction) {
		written.Set(txn, "key", "value")
	})
	writtenAt := head + 1
	if _, err := holder.Exec(ctx, `insert into doc_updates (artifact_id, version, update, content_changed) values ($1, $2, $3, false)`,
		artifactID, writtenAt, crdt.EncodeStateAsUpdateV1(stored, before)); err != nil {
		t.Fatalf("write the document as task B: %v", err)
	}
	folding := persistence.Version(writtenAt)
	state, _, misread, err := fold(storedUpdates(ctx, holder, artifactID, folding), maxUpdateItems)
	if err != nil {
		t.Fatalf("fold the document's history: %v", err)
	}
	if misread != nil {
		t.Fatalf("the folded history does not read back as the rows it folds, so a compaction would leave them: %v", misread)
	}
	if _, err := holder.Exec(ctx, `update doc_updates set update = $3 where artifact_id = $1 and version = $2`, artifactID, writtenAt, state); err != nil {
		t.Fatalf("fold the document's history into task B's write: %v", err)
	}
	if _, err := holder.Exec(ctx, `delete from doc_updates where artifact_id = $1 and version < $2`, artifactID, writtenAt); err != nil {
		t.Fatalf("delete the folded rows: %v", err)
	}
}

// The notification may not reach a process in time: one wait between its listener's redials can
// last up to 45 seconds (pglisten.RedialBackoff). Here no room sync runs at all, so nothing tells
// the room the issue closed, and the issue closed longer ago than closeMargin before alice types:
// the gate refuses her browser's append (ErrIssueClosed), which is not stored, and the room is
// closed for its issue rather than failed, so the browser reconnects read-only. (A keystroke the
// room takes within closeMargin of the close is stored instead: the close's notification may not
// have reached the room yet.)
func TestABrowserAppendOnAClosedIssueIsRefusedWithoutItsNotification(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newTestServiceInstance(t, database)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	var failed atomic.Bool
	service.beforeFailedEviction = func(string) { failed.Store(true) }
	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")

	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)
	// The connect stored nothing: alice's copy held nothing her room lacked, and a transaction
	// that changes nothing commits no update, so this head stands still unless the gate stores
	// her keystroke.
	head := storedHead(t, database, artifactID)
	typeOver(t, alice, "before", "typed after the close")
	requireEnds(t, alice, "the gate refused alice's keystroke on the closed issue and left her browser connected")
	if moved := storedHead(t, database, artifactID); moved != head {
		t.Fatalf("the document moved from update %d to %d: the gate stored a browser's update on a closed issue", head, moved)
	}
	if failed.Load() {
		t.Fatal("the refusal failed the room rather than closing it for its issue")
	}
	connectWithScope(t, server.URL, artifactID, "alice", "readonly", "before\n")
}

// newHeldAppendsService is newTestServiceInstance with the test hooks on, so a test can hold the
// room's browser appends back (HoldRoomPersistence) and have the keystrokes it makes meanwhile
// queue into one batch.
func newHeldAppendsService(t *testing.T, database *store.Store) (*Service, *httptest.Server) {
	t.Helper()
	service := New(Deps{
		Store:     database,
		Events:    events.NewBroker(),
		Identity:  headerIdentity(database),
		Origins:   testOrigins,
		Settle:    time.Hour,
		TestHooks: true,
	})
	testcleanup.Add(t, func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown document service: %v", err)
		}
	})
	return service, newTestServer(t, service)
}

// One batch carries the keystrokes a room queued (roomBatchThrough), and an issue can close in
// the middle of such a run. The gate cuts the run at the first update the room took later than
// closeMargin after the close (observedBeforeClose, gateAppend): the prefix the room took in
// time is stored, exactly as those updates would have been stored one transaction each, and the
// rest stays queued and is refused ErrIssueClosed on its own call, which closes the room for its
// issue. Refusing the whole batch would lose the edits made while the issue was open; storing it
// whole would store the edits made after the close.
func TestABatchStraddlingTheIssuesCloseStoresWhatTheRoomTookInTime(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newHeldAppendsService(t, database)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	var failed atomic.Bool
	service.beforeFailedEviction = func(string) { failed.Store(true) }
	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")
	head := storedHead(t, database, artifactID)

	// The room's appends are held until well after both keystrokes, so the first one's call
	// reads the queue with the second in it and runs one batch of the two.
	queued := queueAKeystrokeEachSideOfTheClose(t, database, service, alice, artifactID, "before", 3*closeMargin)
	// The batch of the first keystroke runs through the second: without that this would be two
	// appends of one update each, not one run the close cuts.
	if through, _, _ := service.roomBatchThrough(artifactID, queued[0], false); through != queued[1].seq {
		t.Fatalf("the batch of the first keystroke runs through position %d, not the second keystroke's %d: the two are not one run", through, queued[1].seq)
	}

	requireEnds(t, alice, "the gate refused the keystroke alice made after the close and left her browser connected")
	waitFor(t, roomWait(t), "the batch's admitted prefix to be stored", func() bool {
		return storedHead(t, database, artifactID) > head
	})
	if moved := storedHead(t, database, artifactID); moved != head+1 {
		t.Fatalf("the document moved from update %d to %d, want one stored update: the batch's admitted prefix", head, moved)
	}
	stored := storedMarkdown(t, database, artifactID)
	if !strings.Contains(stored, "typed in time") {
		t.Fatalf("the store reads %q, without the keystroke the room took while the issue was open: the batch was refused whole", stored)
	}
	if strings.Contains(stored, "typed after the close") {
		t.Fatalf("the store reads %q, holding the keystroke the room took after the close margin was out", stored)
	}
	if failed.Load() {
		t.Fatal("the refusal of the batch's rest failed the room rather than closing it for its issue")
	}
	connectWithScope(t, server.URL, artifactID, "alice", "readonly", stored)
}

// queueAKeystrokeEachSideOfTheClose closes issue DOC-1 and has alice type two keystrokes over
// from: one the room takes while the close is still within closeMargin, which the gate admits,
// and one it takes after the margin is out, which it refuses. The room's own appends are held for
// hold, so both are still queued when it returns, one run of the two for a batch or a joined
// flush to take, and it answers their classes in the room's commit order. No room sync runs in
// these tests, so nothing tells the room its issue closed in between: the gate is what notices.
func queueAKeystrokeEachSideOfTheClose(t *testing.T, database *store.Store, service *Service, alice *docstest.Peer, artifactID, from string, hold time.Duration) []*queuedClass {
	t.Helper()
	if err := service.HoldRoomPersistence(artifactID, hold); err != nil {
		t.Fatalf("hold the room's appends: %v", err)
	}
	writeIssueClosed(t, database, "DOC-1", true)
	typeOver(t, alice, from, "typed in time")
	waitPastCloseMargin(t, database, "DOC-1")
	// Half a margin past the margin: the gate judges the second keystroke's age on this process's
	// clock against the close on the database's, so the two need only run at about the same rate.
	time.Sleep(closeMargin / 2)
	typeOver(t, alice, "typed in time", "typed after the close")
	waitFor(t, roomWait(t), "both keystrokes to be queued on the room", func() bool {
		state := service.lockExistingState(artifactID)
		if state == nil {
			return false
		}
		defer service.unlockState(artifactID, state)
		return len(state.updateClasses) == 2
	})
	state := service.lockExistingState(artifactID)
	queued := slices.Clone(state.updateClasses)
	service.unlockState(artifactID, state)
	return queued
}

// requireStillQueuedAndUnstored fails unless artifactID's room still holds queued, the classes a
// flush read, in order, with none of them marked stored: a transaction whose flush failed and
// rolled back has acknowledged no keystroke to its browser as saved and has dropped none from the
// room's pending state, so each is still the room's own call's to store or refuse.
func requireStillQueuedAndUnstored(t *testing.T, service *Service, artifactID string, queued []*queuedClass) {
	t.Helper()
	for index, class := range queued {
		if class.stored.Load() {
			t.Fatalf("keystroke %d is marked stored by a transaction that stored nothing of the run: the room drops it from its queue though no row holds it", index+1)
		}
	}
	state := service.lockExistingState(artifactID)
	if state == nil {
		t.Fatal("the room keeps no state after the failed flush, so the keystrokes it queued are gone")
	}
	still := slices.Clone(state.updateClasses)
	service.unlockState(artifactID, state)
	if !slices.Equal(still, queued) {
		t.Fatalf("the room's queue holds %d classes after the failed flush, want the %d it read: none of them is dropped", len(still), len(queued))
	}
}

// A transaction that flushes the room's queue before its own write (Ledger.flushThrough: a
// snapshot's or a named version's capture, a repair, the block-id backfill) meets the same gate
// the room's own batch does, and the close can cut its run the same way. The flush then fails with
// ErrIssueClosed and records nothing: its transaction rolls back and stores neither the prefix the
// gate admitted nor the writer's own update, which the writer derives from a room state holding
// the keystroke the gate refused. The run is left exactly as the flush found it - neither
// keystroke marked stored, neither dropped from the room's queue - and the room's own batch
// decides them under the prefix rule (appendRoomTx): the one taken in time is stored, the one
// taken after the margin refused, which closes the room for its issue.
func TestAJoinedFlushTheCloseCutsFailsAndMarksNothing(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newHeldAppendsService(t, database)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")
	head := storedHead(t, database, artifactID)

	// The room's own appends are held, so both keystrokes are still queued when the joined
	// transaction below flushes them, about two margins in; the hold ends two margins later.
	queued := queueAKeystrokeEachSideOfTheClose(t, database, service, alice, artifactID, "before", 4*closeMargin)

	ctx := context.Background()
	tx, err := database.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin the flushing transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	joined, ledger := service.Join(ctx, tx)
	defer ledger.Discard()
	if err := lockDocumentRoom(joined, tx, artifactID); err != nil {
		t.Fatalf("lock the document: %v", err)
	}
	if err := ledger.flushThrough(joined, tx, artifactID, roomPoint{cursor: queued[1].cursor, seq: queued[1].seq}); !errors.Is(err, ErrIssueClosed) {
		t.Fatalf("the flush of a run the close cuts = %v, want ErrIssueClosed", err)
	}
	if flush := ledger.flushFor(artifactID); flush != nil && len(flush.classes) != 0 {
		t.Fatalf("the failed flush records %d classes at versions %v, want none: its transaction stores nothing of the run",
			len(flush.classes), flush.versions)
	}
	// The caller's transaction rolls back, as the request that met the error does, and the prefix
	// the gate admitted goes with it.
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("roll the flushing transaction back: %v", err)
	}
	ledger.Discard()
	if moved := storedHead(t, database, artifactID); moved != head {
		t.Fatalf("the document moved from update %d to %d, want neither keystroke stored: the failed flush left a row behind", head, moved)
	}
	requireStillQueuedAndUnstored(t, service, artifactID, queued)

	// The room's own call stores what it took in time and refuses the rest, which closes the room
	// for its issue and stores nothing more.
	requireEnds(t, alice, "the room's own call refused the keystroke alice made after the close and left her browser connected")
	if moved := storedHead(t, database, artifactID); moved != head+1 {
		t.Fatalf("the document stands at update %d after the room's own call, want %d: the keystroke it took in time", moved, head+1)
	}
	stored := storedMarkdown(t, database, artifactID)
	if !strings.Contains(stored, "typed in time") {
		t.Fatalf("the store reads %q, without the keystroke the room took while the issue was open", stored)
	}
	if strings.Contains(stored, "typed after the close") {
		t.Fatalf("the store reads %q, holding the keystroke the room took after the close margin was out", stored)
	}
}

// A writer of a closed issue's documents flushes the room before its own write, and the close can
// cut that run: while another build serves (serveTwoBuilds), WriteIssueAskStates writes each
// withdrawn ask's state into the document, on the issue's row and owner-verified, through a live
// write whose Ledger.flushThrough stores the room's queued keystrokes first. The gate admits the
// keystroke the room took in time and refuses the one it took after the margin, and the write
// must fail there rather than carry on: its own update is derived from a room that holds the
// refused keystroke, so stored on top of the admitted prefix it would store a document the store
// refused the makings of. Nothing of the run is stored, no ask state with it, and both keystrokes
// are left to the room's own call.
func TestWritingIssueAskStatesOnARunTheCloseCutsStoresNothing(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	serveTwoBuilds(t, database)
	artifactID := createDocument(t, database, "before")
	service, server := newHeldAppendsService(t, database)
	seedServiceText(t, service, artifactID, "Context\n\n"+regionBlock)
	// Settlement indexes the ask the write withdraws below and writes its state into the block,
	// so what the store holds from here on is what alice's browser connects on.
	settleCurrentGeneration(t, service, artifactID)
	region := blockAskOn(t, service, artifactID, "region")
	waitForLandedAppends(t, service, artifactID)
	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", storedMarkdown(t, database, artifactID))
	head := storedHead(t, database, artifactID)

	queued := queueAKeystrokeEachSideOfTheClose(t, database, service, alice, artifactID, "Context", 4*closeMargin)

	closer := model.Actor{Kind: "user", ID: "carol"}
	err := joinedWrite(service, func(ctx context.Context) error {
		tx, _ := txFromContext(ctx)
		// The issue route holds the issue's owner lock before it writes any document.
		if err := store.LockOwner(ctx, tx, store.IssueOwner("DOC-1")); err != nil {
			return fmt.Errorf("lock the issue: %w", err)
		}
		_, err := service.WriteIssueAskStates(ctx, "DOC-1", []model.Ask{withdrawnAsk(region, closer)}, closer, false)
		return err
	})
	if !errors.Is(err, ErrIssueClosed) {
		t.Fatalf("the ask-state write over a run the close cuts = %v, want ErrIssueClosed", err)
	}
	if moved := storedHead(t, database, artifactID); moved != head {
		t.Fatalf("the document moved from update %d to %d, want nothing stored: the failed write stored the run's admitted prefix, its own update, or both", head, moved)
	}
	if stored := storedMarkdown(t, database, artifactID); strings.Contains(stored, `state="resolved"`) || strings.Contains(stored, "typed in time") {
		t.Fatalf("the store reads %q, want the document as the write found it: a write over a run the close cuts stores nothing", stored)
	}
	requireStillQueuedAndUnstored(t, service, artifactID, queued)

	// The room's own call decides the two under the batch path's prefix rule, as it would had no
	// writer joined them at all.
	requireEnds(t, alice, "the room's own call refused the keystroke alice made after the close and left her browser connected")
	if moved := storedHead(t, database, artifactID); moved != head+1 {
		t.Fatalf("the document stands at update %d after the room's own call, want %d: the keystroke it took in time", moved, head+1)
	}
}

// A close notified while the listener has no connection reaches nobody and is never sent again:
// the issue-open lane reads the issue of every resident room once each LISTEN stands
// (recheckResidentIssues), so the room closes on the reconnect, with no keystroke to make the
// gate notice. The browser reconnects once that room is gone (waitForRoomGone).
func TestAnIssueClosedWhileTheListenerWasDownClosesItsRoomsOnTheReconnect(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newTestServiceInstance(t, database)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	hub := newListenerHub(service)
	up := make(chan struct{})
	var dials atomic.Int32
	dial := hub.Dial
	hub.Dial = func(ctx context.Context) (*pgx.Conn, error) {
		if dials.Add(1) == 1 {
			return nil, errors.New("the listener hub has no connection")
		}
		select {
		case <-up:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return dial(ctx)
	}
	startRoomSync(t, hub, newRoomSync(service))
	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")
	room := service.srv.GetDoc(artifactID)

	writeIssueClosed(t, database, "DOC-1", true)
	close(up)
	requireEnds(t, alice, "the issue closed while the listener was down, and the reconnect left alice's browser connected")
	waitForRoomGone(t, service, artifactID, "DOC-1", room)
	connectWithScope(t, server.URL, artifactID, "alice", "readonly", "before\n")
}

// roomResident is whether service holds a room of artifactID now (ResidentRooms).
func roomResident(service *Service, artifactID string) bool {
	return slices.Contains(service.ResidentRooms(), artifactID)
}

// waitForRoomGone waits for service to stop holding room, the room of artifactID the test's
// browsers were in, which a close or a reopen of its issue issueKey takes from it
// (closeRoomForIssue). The close may run on a goroutine of its own - the append gate's refusal
// starts one (refuseClosedIssueAppend) - and ygo waits inside it for a caller in the room to
// leave, so the room can go after the call that closed it returns. The room also goes after its
// browsers' sockets end: ygo ends them first, then flushes the room's persistence, and only then
// takes the room out of its map, admitting a browser into the room until then (CloseRoom's doc
// comment, provider/websocket/inject.go:480-484 in the ygo go.mod pins), so a browser that dials
// as soon as its socket ended can land in the room being closed and have its socket ended again
// by the same close. The dashboard's editor dials again after such a close
// (packages/proof-editor/src/transport.ts, createDocumentConnection); a test's browser does not,
// so a test reconnects a browser only after this wait. It waits for that room alone, not for the
// service to hold none: the room's last browser leaving runs the settlement the document owes at
// once (settleLastPeer), on the closed issue as on an open one, and its warm-up can load the document into a new room before
// the poll reads the old one gone. That room stays resident until the departing browser's socket
// ends and retires it, or until it idles out (roomIdleTimeout) when something took it up
// (retireSettlementRoom), which says nothing about the close.
func waitForRoomGone(t *testing.T, service *Service, artifactID, issueKey string, room *crdt.Doc) {
	t.Helper()
	if room == nil {
		t.Fatalf("no room of %s was resident to wait on", artifactID)
	}
	waitFor(t, roomWait(t), "the room of "+artifactID+", whose issue "+issueKey+" closed or reopened, to stop being resident", func() bool {
		return service.srv.GetDoc(artifactID) != room
	})
}

// requireRecordClosed fails unless service's record of artifactID's room reads its issue closed,
// read through the pair the service reads it with (lockExistingState, unlockState). A record
// reads closed where a socket's admission or a room's load read the issue closed, or a close of
// it reached this process (holdForAdmission, onLoadDocument, setRoomIssueOpen); one that reads
// open had none of those, so a test that wants the close or the refusal below to meet a record
// already reading closed is testing nothing.
func requireRecordClosed(t *testing.T, service *Service, artifactID string) {
	t.Helper()
	state := service.lockExistingState(artifactID)
	if state == nil {
		t.Fatalf("the service holds no record of %s's room, so no load of it read the issue", artifactID)
	}
	closed := state.closed
	service.unlockState(artifactID, state)
	if !closed {
		t.Fatalf("the record of %s's room reads its issue open: its load did not mark it closed, and the close below meets the record it would have met anyway", artifactID)
	}
}

// requireRecordOpen fails unless service's record of artifactID's room reads its issue open,
// read through the pair requireRecordClosed reads it with (lockExistingState, unlockState). A
// room whose record reads closed refuses every write this service makes into it (allowInject,
// roomClosed), so a close that marked the record of a room it left standing leaves that room
// serving nothing.
func requireRecordOpen(t *testing.T, service *Service, artifactID string) {
	t.Helper()
	state := service.lockExistingState(artifactID)
	if state == nil {
		t.Fatalf("the service holds no record of %s's room, so nothing here holds the issue's state", artifactID)
	}
	closed := state.closed
	service.unlockState(artifactID, state)
	if closed {
		t.Fatalf("the record of %s's room reads its issue closed, and the issue is open: the room takes no write of this service", artifactID)
	}
}

// A room that loads after its issue closed writes the record's closed flag itself, and the close
// this process hears afterwards must close that room all the same. Here no room of the document
// is resident - the seed's room is evicted, leaving the process as one that never opened the
// document - the issue closes in the database with nothing notified, as a listener's redial
// leaves it (this test runs no room sync), and alice's browser then loads the room: her socket's
// admission reads the issue and records state.closed on the record, and the load takes that read
// (holdForAdmission, admittedIssueRead, onLoadDocument),
// with no close behind it, so the room keeps every browser in it on the admission it connected
// with. The close notified next (issueOpenChanged, the issue-open lane's own handler, called here
// on the test's goroutine as setIssueClosedHere calls it) found the record's flag already
// matching the issue and returned, so nothing closed the room and its browsers held that
// admission until ygo retired the room as idle, 60 to 90 seconds later. A notified close now
// reaches closeRoomForIssue whatever the record holds (setRoomIssueOpen). The record is read back
// before that close (requireRecordClosed): a test that reads only the room resident would pass
// without that read having marked anything, and the flag it writes is the whole case.
func TestAnIssuesCloseClosesARoomWhoseRecordAlreadyReadsItsIssueClosed(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newTestServiceInstance(t, database)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	if err := service.Evict(context.Background(), artifactID); err != nil {
		t.Fatalf("evict the room the seed loaded: %v", err)
	}
	if roomResident(service, artifactID) {
		t.Fatalf("the process still holds a room of %s before the issue closed, so the load below is not the first one after the close", artifactID)
	}

	writeIssueClosed(t, database, "DOC-1", true)
	// The admission is the issue's state as this connect reads it (authorize), so a browser
	// arriving after the close is read-only; what the close below takes from it is its socket,
	// which is what a browser admitted writable before the close loses too.
	alice := connectWithScope(t, server.URL, artifactID, "alice", "readonly", "before\n")
	if !roomResident(service, artifactID) {
		t.Fatalf("alice's browser loaded no room of %s, so no load of it read the closed issue", artifactID)
	}
	alicesRoom := service.srv.GetDoc(artifactID)
	requireRecordClosed(t, service, artifactID)

	service.issueOpenChanged(store.WithTransactionTracking(context.Background()), "DOC-1")
	waitForRoomGone(t, service, artifactID, "DOC-1", alicesRoom)
	requireEnds(t, alice, "the close of issue DOC-1 left alice's browser on the room of "+artifactID+" connected")
}

// The append gate closes such a room too: one whose record reads its issue closed before the
// keystroke, which a document socket's admission marks as surely as a load does
// (holdForAdmission, onLoadDocument). Alice opens the document while the issue is open, so her
// connect loads the room and is admitted writable - her socket's admission and her
// authentication both read the issue open (authorize, authorizeSchemaVersion) - and ygo fixes
// that scope until she reconnects. The issue then closes with nothing notified, as a listener's
// redial leaves it (this test runs no room sync), and bob opens the document: his admission
// reads the issue closed and records that read on the room's record, which is why the record
// reads closed while alice is still writing into the room. Nothing rewrites it before her
// keystroke: only a read begun later, or a close or a reopen this process hears, does
// (recordIssueLocked, setRoomIssueOpen). Were the record left reading open, the refusal below
// would be what marked it, and the case this test holds - a refusal meeting a record that
// already reads closed - would not be staged at all (requireRecordClosed).
//
// The issue is then set closed further back than closeMargin, so the update's age decides it,
// and the gate refuses alice's keystroke's append (ErrIssueClosed); the room's persistence hands
// that refusal to refuseClosedIssueAppend (StoreUpdateStored). The gate returned on a record
// already reading closed, which left alice writing into a room nothing closed; its close now
// runs whatever the record holds (refuseClosedIssueAppend, closeRefusedAppendRoom), so both
// browsers' sockets end and they reconnect read-only. The room is closed for its issue rather
// than failed (beforeFailedEviction).
func TestTheAppendGateClosesARoomWhoseRecordAlreadyReadsItsIssueClosed(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newTestServiceInstance(t, database)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	var failed atomic.Bool
	service.beforeFailedEviction = func(string) { failed.Store(true) }
	if err := service.Evict(context.Background(), artifactID); err != nil {
		t.Fatalf("evict the room the seed loaded: %v", err)
	}
	if roomResident(service, artifactID) {
		t.Fatalf("the process still holds a room of %s before alice connects, so her connect loads none", artifactID)
	}

	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")
	if !roomResident(service, artifactID) {
		t.Fatalf("alice's browser loaded no room of %s, so her keystroke below is typed into none", artifactID)
	}
	alicesRoom := service.srv.GetDoc(artifactID)
	requireRecordOpen(t, service, artifactID)

	writeIssueClosed(t, database, "DOC-1", true)
	// Bob's admission reads the issue closed and records that read on the room's record
	// (holdForAdmission), while alice's socket, writable since her own admission, stays open:
	// his connect loads nothing, the room being resident, and takes nothing from her.
	bob := connectWithScope(t, server.URL, artifactID, "bob", "readonly", "before\n")
	requireRecordClosed(t, service, artifactID)

	// Neither connect stored anything that changed the document, and the gate stores nothing
	// from here on, so this head stands still unless it takes alice's keystroke.
	waitForLandedAppends(t, service, artifactID)
	head := storedHead(t, database, artifactID)
	// Closed far enough back that the gate judges alice's keystroke by its age alone: inside the
	// margin it stores a browser's update whatever its age (observedBeforeClose).
	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)

	typeOver(t, alice, "before", "typed after the close")
	requireEnds(t, alice, "the gate refused alice's keystroke on the room whose record reads its issue closed and left her browser connected")
	requireEnds(t, bob, "the gate's close of the room whose record reads its issue closed left bob's read-only browser connected")
	waitForRoomGone(t, service, artifactID, "DOC-1", alicesRoom)
	if moved := storedHead(t, database, artifactID); moved != head {
		t.Fatalf("the document moved from update %d to %d: the gate stored a browser's update on a closed issue", head, moved)
	}
	if failed.Load() {
		t.Fatal("the refusal failed the room rather than closing it for its issue")
	}
	connectWithScope(t, server.URL, artifactID, "alice", "readonly", "before\n")
}

// A socket admitted while the gate's close ran must not roll that close back. The close records
// its own read of the issue on the room's record, stamped with the moment it records it,
// and a read that began before that stamp never replaces it (closeRefusedAppendRoom,
// recordIssueLocked). The order below is the one that needs the stamp, and it was a live defect
// until the stamp went in.
//
// Alice opens the document on an open issue, so her connect loads the room and is admitted
// writable, a scope ygo fixes at her admission. Bob's socket then starts admitting: it reads the
// issue, open as she read it, records that read on the room's record and is held there, with its
// document still to load (holdForAdmission, afterSocketIssueRead,
// parkSocketAfterItsIssueRead). His dial runs on a goroutine of its own, since it returns only
// once that hold is let go (connectBrowserAsync). The issue then closes in the database with
// nothing notified, as a listener's redial leaves it (this test runs no room sync), far enough
// back for the update's age to decide it, and the gate refuses alice's keystroke
// (ErrIssueClosed). The close that refusal starts marks the record closed and closes the room,
// and the test waits for both before it lets bob go: a close still to reach the record would
// leave his admission nothing to stand over, and the record would read closed after it whatever
// his read did (waitForRefusedAppendClose, requireRecordClosed).
//
// Bob's admission then finishes. His load takes what the record reads rather than reading the
// issue again (admittedIssueRead), and his authorize records the read he took before the close
// all over again (authorize). Without the close's stamp that read is not older than the record's
// - the close wrote the closed flag and left the stamp bob's own read had put there - so
// recordIssueLocked takes his read as the fresher one and sets the flag back to open, and
// `connection.issue.open && !state.closed` admits him writable on a closed issue: the room he
// loaded takes his keystrokes. With the stamp his read is the older one and is dropped, which the
// two readings here are of: the record still reads closed, and his browser is read-only - granted
// readonly, and its keystroke neither taken by the room nor stored (requireRecordClosed,
// requireScopeAndText, requireKeystrokeDropped).
func TestTheAppendGatesCloseStandsOverASocketAdmittedWhileItRan(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newTestServiceInstance(t, database)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)

	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")
	if !roomResident(service, artifactID) {
		t.Fatalf("alice's browser loaded no room of %s, so her keystroke below is typed into none", artifactID)
	}
	alicesRoom := service.srv.GetDoc(artifactID)
	requireRecordOpen(t, service, artifactID)

	parked, release := parkSocketAfterItsIssueRead(service, artifactID)
	dialed := connectBrowserAsync(server.URL, artifactID, "bob")
	awaitSocketParked(t, parked)
	// Bob read the issue open and recorded that read, so the record stands at his stamp when the
	// close below reaches it: a record already reading closed here would be a record his read
	// could not roll back, whatever the close wrote.
	requireRecordOpen(t, service, artifactID)

	// Closed far enough back that the gate judges alice's keystroke by its age alone: inside the
	// margin it stores a browser's update whatever its age (observedBeforeClose).
	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)
	typeOver(t, alice, "before", "typed after the close")
	requireEnds(t, alice, "the gate refused alice's keystroke on the closed issue and left her browser connected")
	waitForRoomGone(t, service, artifactID, "DOC-1", alicesRoom)
	waitForRefusedAppendClose(t, service)
	requireRecordClosed(t, service, artifactID)

	close(release)
	bob := awaitConnectedBrowser(t, dialed, "bob")
	requireScopeAndText(t, bob, "bob", "readonly", "before\n")
	requireRecordClosed(t, service, artifactID)
	// Bob's connect makes a durable append of its own that changes no content; it lands before
	// the head is read, so the head stands still unless his keystroke moves it.
	waitForLandedAppends(t, service, artifactID)
	requireKeystrokeDropped(t, service, bob, artifactID, storedHead(t, database, artifactID))
}

// parkSocketAfterItsIssueRead makes service park the first document socket admitted to
// artifactID where it has read the issue and recorded that read on the room's record, with its
// document still to load (afterSocketIssueRead, holdForAdmission). It answers the channel the
// hook closes once that socket is parked (awaitSocketParked) and the one the test closes to let
// it go. The socket holds no lock and no transaction there, so a close of the room runs through
// as it would have had nothing parked it. A socket after the first runs unparked, as does every
// socket to another room: the staging holds one socket, and a second waiting on a channel the
// test never closes would be a browser that never connects.
func parkSocketAfterItsIssueRead(service *Service, artifactID string) (parked chan struct{}, release chan struct{}) {
	parked, release = make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	service.afterSocketIssueRead = func(room string) {
		if room != artifactID || !first.CompareAndSwap(false, true) {
			return
		}
		close(parked)
		<-release
	}
	return parked, release
}

// awaitSocketParked waits for the socket a test parked after its read of the issue to be parked
// there (parkSocketAfterItsIssueRead), and fails the test unless it parks within roomWait: until
// it is, the read the work the test stages next must stand over has not been made.
func awaitSocketParked(t *testing.T, parked <-chan struct{}) {
	t.Helper()
	select {
	case <-parked:
	case <-time.After(roomWait(t)):
		t.Fatalf("the socket's admission had not parked after its read of the issue within %v", roomWait(t))
	}
}

// dialedBrowser is what connectBrowserAsync's goroutine answers with: the browser it connected,
// or the failure its dial returned.
type dialedBrowser struct {
	peer *docspeer.Peer
	err  error
}

// connectBrowserAsync starts login's browser connecting to artifactID's room through the
// document server at serverURL on a goroutine of its own, at the schema version the dashboard
// presents (socketURL), for a test that parks that socket's admission
// (parkSocketAfterItsIssueRead): the dial returns only once the admission is let go, and the
// goroutine is what keeps the test from waiting there with it. It dials through
// docspeer.DialContext rather than connectPeer, which fails the test from whatever goroutine it
// runs on; a failure comes back on the channel instead, for the test's own goroutine to read
// (awaitConnectedBrowser).
func connectBrowserAsync(serverURL, artifactID, login string) chan dialedBrowser {
	dialed := make(chan dialedBrowser, 1)
	go func() {
		peer, err := docspeer.DialContext(context.Background(), socketURL(serverURL, artifactID),
			http.Header{"X-Dispatch-User": []string{login}}, artifactID, crdt.New())
		dialed <- dialedBrowser{peer: peer, err: err}
	}()
	return dialed
}

// awaitConnectedBrowser takes login's browser from the goroutine connectBrowserAsync dialled it
// on, fails the test unless it connected within roomWait, and closes it with the test, as
// docstest.Dial closes the browsers it connects.
func awaitConnectedBrowser(t *testing.T, dialed <-chan dialedBrowser, login string) *docstest.Peer {
	t.Helper()
	select {
	case connected := <-dialed:
		if connected.err != nil {
			t.Fatalf("connect %s's browser: %v", login, connected.err)
		}
		testcleanup.Add(t, connected.peer.Close)
		return &docstest.Peer{Peer: connected.peer}
	case <-time.After(roomWait(t)):
		t.Fatalf("%s's browser had not connected after %v", login, roomWait(t))
		return nil
	}
}

// A room stores one update per keystroke (PersistCoalesceWindow = -1), so a browser typing into
// a room whose issue closed unheard has each keystroke refused on its own (ErrIssueClosed), and
// the room must close once for the burst, however many keystrokes it holds. Here alice's
// appends wait at a gate the test holds (gatedAppends) while she types four times, so all four
// keystrokes are in the room and queued for its persistence before any of them reaches the
// store; opening that gate sends the four to the append gate, which refuses them one after
// another. The first refusal takes the mark of the instance whose append it was and starts the
// close alone (roomInstance.issueCloseStarted, refuseClosedIssueAppend); the three after it
// start nothing.
//
// The mark saves a goroutine and a close pass per refused keystroke, not a close of the wrong
// room: a close that carries an instance closes the room only while the room still holds that
// instance (roomServer.closeOwned), so each close after the first finds the room no longer its
// own, or gone, and closes nothing. What each of them costs instead is a goroutine of its own
// and a pass of the close, and one that reaches a room this instance still holds - the close in
// front of it waiting for a caller inside the room, say - takes the room's record under the
// close gate and writes the record's latest edit source to the document's pending-settlement
// row in a transaction of its own (closeRefusedAppendRoom, closeRecordLocked,
// persistClosedLastActor). The calls the service makes to beforeRefusedAppendClose are the
// closes the refusals started, which the count below takes, so that count reads four without
// the mark and one with it. RoomCloses counts the closes that took a room (roomServer's
// closeHeld), and it reads one either way: the three closes after the first find alice's room
// gone and close nothing. A room the settlement of the closed issue's document loads once hers
// has gone (settleLastPeer runs it as her socket leaves) is no room of theirs either, so the
// reading below is of alice's room, not of whether the service holds one. This test is the
// control, and the room a browser does load into that gap - which such a close must leave
// standing, and must write nothing of - is the room of the two tests below.
func TestABurstOfRefusedKeystrokesClosesItsRoomOnce(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, appends := newGatedServiceInstance(t, database)
	service.hooks = newTestHooks()
	server := newTestServer(t, service)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	var failed atomic.Bool
	service.beforeFailedEviction = func(string) { failed.Store(true) }
	var started atomic.Int64
	service.beforeRefusedAppendClose = func(string) { started.Add(1) }
	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")
	waitForLandedAppends(t, service, artifactID)
	alicesRoom := service.srv.GetDoc(artifactID)
	if alicesRoom == nil {
		t.Fatalf("alice's browser loaded no room of %s, so her keystrokes below are typed into none", artifactID)
	}

	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)
	appends.hold()
	const keystrokes = 4
	typed := "before"
	for stroke := 1; stroke <= keystrokes; stroke++ {
		next := "keystroke " + strconv.Itoa(stroke)
		typeOver(t, alice, typed, next)
		typed = next
	}
	// The room applies each keystroke as it arrives and queues its append behind the gate, in
	// order, so the last of them in the room's own copy says all four are in the room with none
	// of them stored.
	waitFor(t, roomWait(t), "the room to take all four of alice's keystrokes, the last of them "+strconv.Quote(typed), func() bool {
		return strings.Contains(residentRoomMarkdown(t, service, artifactID), typed)
	})
	appends.release()

	requireEnds(t, alice, "the gate refused alice's burst of keystrokes on the closed issue and left her browser connected")
	// Waited for rather than read off the room being gone: ygo takes a room out of its map
	// before it waits for the room's persistence worker, so this close is counted after the
	// room has stopped being resident, and one started behind it later still
	// (waitForRefusedAppendClose).
	waitForRefusedAppendClose(t, service)
	if service.srv.GetDoc(artifactID) == alicesRoom {
		t.Fatalf("the close the refused keystrokes started left alice's room of %s resident", artifactID)
	}
	counters := requireRoomCounters(t, service, artifactID)
	if closes := counters.RoomCloses; closes != 1 {
		t.Fatalf("the service closed a room of %s %d times for a burst of %d refused keystrokes, want once", artifactID, closes, keystrokes)
	}
	if begun := started.Load(); begun != 1 {
		t.Fatalf("the refusals of a burst of %d keystrokes on %s started %d closes, want one", keystrokes, artifactID, begun)
	}
	if failed.Load() {
		t.Fatal("the refusals failed the room rather than closing it for its issue")
	}
}

// A close the append gate's refusal started, waiting behind a close already under way, leaves
// alone the room a browser loaded in between. ygo takes a room out of its map before it waits
// for the room's persistence worker (CloseRoom's flush), so a browser can load the room again
// while a close of it runs, and a close queued behind that one on the room's close gate closed
// the room that browser loaded. Here the gate refuses alice's keystroke and the close it starts
// parks before it runs (beforeRefusedAppendClose); the eviction that follows stands for the
// close in front of it, which took alice's room, and bob's connect for the browser that loads
// the room in the gap, a new instance under the same name (instanceOf, GetDoc). The parked close
// is then let go, and it must leave bob's room standing: it closes the room only while the room
// still holds the instance whose append was refused, checked under the close gate
// (closeRefusedAppendRoom, roomServer.closeOwned). Closing by name instead takes bob's room, and
// his socket with it.
//
// The close is waited for rather than slept past: the service counts that goroutine in evictWG,
// the group its Shutdown joins, so the group draining is the close having run
// (waitForRefusedAppendClose).
func TestACloseForARefusedAppendLeavesTheRoomThatLoadedInBetweenAlone(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newTestServiceInstance(t, database)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")
	refused := service.instanceOf(service.srv.GetDoc(artifactID))
	if refused == nil {
		t.Fatalf("the service lists no instance for the room of %s alice is in", artifactID)
	}
	parked, release := parkRefusedAppendClose(service)

	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)
	typeOver(t, alice, "before", "typed after the close")
	awaitRefusedAppendCloseParked(t, parked)

	if err := service.Evict(context.Background(), artifactID); err != nil {
		t.Fatalf("evict the room whose append was refused: %v", err)
	}
	requireEnds(t, alice, "evicting the room alice typed into left her browser connected")
	bob := connectWithScope(t, server.URL, artifactID, "bob", "readonly", "before\n")
	if !roomResident(service, artifactID) {
		t.Fatalf("bob's browser loaded no room of %s, so the parked close has none to leave alone", artifactID)
	}
	reloaded := service.instanceOf(service.srv.GetDoc(artifactID))
	if reloaded == nil || reloaded == refused {
		t.Fatalf("the room of %s bob loaded holds the instance whose append was refused, so nothing here is tested", artifactID)
	}

	close(release)
	waitForRefusedAppendClose(t, service)
	if !roomResident(service, artifactID) {
		t.Fatalf("the close of the instance whose append was refused took the room of %s that loaded while it waited", artifactID)
	}
	if held := service.instanceOf(service.srv.GetDoc(artifactID)); held != reloaded {
		t.Fatalf("the room of %s holds an instance other than the one bob loaded: that close took his room", artifactID)
	}
	requireRoomAnswers(t, bob, "the close of the refused append's instance left bob on the room that loaded while it waited")
}

// parkRefusedAppendClose makes service park the first close the append gate's refusal starts,
// with the refused instance's mark taken and the close not yet run, so a test can make the room
// load again while that close waits (beforeRefusedAppendClose). It answers the channel the hook
// closes once that close is parked (awaitRefusedAppendCloseParked) and the one the test closes
// to let it go. A close started after the first runs unparked: the staging holds one close, and
// a second waiting on a channel the test never closes would be a close that never returns.
func parkRefusedAppendClose(service *Service) (parked chan struct{}, release chan struct{}) {
	parked, release = make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	service.beforeRefusedAppendClose = func(string) {
		if !first.CompareAndSwap(false, true) {
			return
		}
		close(parked)
		<-release
	}
	return parked, release
}

// awaitRefusedAppendCloseParked waits for the close one of the parking hooks installed for it
// to be parked in that hook (parkRefusedAppendClose, parkCloseAfterRoomClosed), and fails the
// test unless it parks within roomWait: until it is, the close has not reached the window the
// test stages its work in, where the room it names is still the room the test is about to take
// away from it, or the row it has still to write is still unwritten by any other room.
func awaitRefusedAppendCloseParked(t *testing.T, parked <-chan struct{}) {
	t.Helper()
	select {
	case <-parked:
	case <-time.After(roomWait(t)):
		t.Fatalf("the close the gate's refusal started had not parked after %v", roomWait(t))
	}
}

// waitForRefusedAppendClose waits for the close the append gate's refusal started to have run.
// The service registers that goroutine with evictWG, the group its Shutdown joins
// (refuseClosedIssueAppend), so the group draining is the close having returned - the one it
// left alone as much as the one it closed.
func waitForRefusedAppendClose(t *testing.T, service *Service) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		service.evictWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(roomWait(t)):
		t.Fatalf("the close the gate's refusal started had not finished after %v", roomWait(t))
	}
}

// requireRoomAnswers drains the answers peer already holds, asks its room for the whole document
// and fails unless the room answers within roomWait: the socket is open and a room is there to
// answer on it. The room answers a connection's messages in order, so the answer waited for is
// this request's.
func requireRoomAnswers(t *testing.T, peer *docstest.Peer, what string) {
	t.Helper()
	for drained := false; !drained; {
		select {
		case <-peer.Answers:
		default:
			drained = true
		}
	}
	if err := peer.AskForDocument(); err != nil {
		t.Fatalf("%s: ask the room for its document: %v", what, err)
	}
	select {
	case <-peer.Answers:
	case <-peer.Ended:
		t.Fatalf("%s: the browser's socket was closed", what)
	case <-time.After(roomWait(t)):
		t.Fatalf("%s: the room never answered the request for its document", what)
	}
}

// Such a close writes nothing to the record of the room that loaded in between either. One try
// at the close holds the room's close gate for its check that the room still holds the refused
// instance, for the write to that room's record and for the close (closeRefusedAppendRoom,
// closeRecordLocked, roomServer.closeOwned), and the record is written on the first check that
// passes and on no later one. The gate goes between the tries a room a caller is inside costs
// (closeWhenFree), so a try after the one that wrote can find the name holding another instance
// and close nothing while that write stands; the check of the close here passes on no try at
// all, so it leaves the record as it found it.
// Writing the record first and checking after marked closed the record of whatever room held
// the name by then and then left that room standing - a room serving a browser with a record
// that says its issue is closed. Here the gate refuses alice's keystroke and the close it
// starts parks before it runs (beforeRefusedAppendClose); her room is evicted, which stands for
// the close in front of it; the issue reopens in the database, unheard here (this test runs no
// room sync); and bob's connect loads the room again, a new instance under the same name
// (instanceOf, GetDoc) with a writable browser in it, since his connect reads the issue open.
// That room is one that must go on taking writes.
//
// The parked close is then let go and waited for (evictWG, waitForRefusedAppendClose), and
// three readings say it left bob's room alone. The room is still resident and still holds bob's
// instance: a close that took the room instead fails these, and the ownership check under the
// gate is what keeps it from taking it. Its record reads the issue open (requireRecordOpen):
// this is the reading the record write above that check breaks, since the write it makes is on
// bob's record. And bob's browser still writes, his keystroke moving the stored document
// (storedHead): a record reading closed refuses every write this service makes into the room
// (allowInject, roomClosed), while the gate judges a browser's own append by the issue its
// appending transaction reads, so the keystroke is stored under the record write as well and
// this reading is the one the control leaves standing.
func TestACloseForARefusedAppendLeavesTheRecordOfTheRoomThatLoadedInBetweenAlone(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newTestServiceInstance(t, database)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")
	refused := service.instanceOf(service.srv.GetDoc(artifactID))
	if refused == nil {
		t.Fatalf("the service lists no instance for the room of %s alice is in", artifactID)
	}
	parked, release := parkRefusedAppendClose(service)

	// Closed far enough back that the gate judges alice's keystroke by its age alone: inside the
	// margin it stores a browser's update whatever its age (observedBeforeClose).
	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)
	typeOver(t, alice, "before", "typed after the close")
	awaitRefusedAppendCloseParked(t, parked)

	if err := service.Evict(context.Background(), artifactID); err != nil {
		t.Fatalf("evict the room whose append was refused: %v", err)
	}
	requireEnds(t, alice, "evicting the room alice typed into left her browser connected")
	writeIssueClosed(t, database, "DOC-1", false)
	bob := connectWithScope(t, server.URL, artifactID, "bob", "read-write", "before\n")
	if !roomResident(service, artifactID) {
		t.Fatalf("bob's browser loaded no room of %s, so the parked close has none to leave alone", artifactID)
	}
	reloaded := service.instanceOf(service.srv.GetDoc(artifactID))
	if reloaded == nil || reloaded == refused {
		t.Fatalf("the room of %s bob loaded holds the instance whose append was refused, so nothing here is tested", artifactID)
	}

	close(release)
	waitForRefusedAppendClose(t, service)
	if !roomResident(service, artifactID) {
		t.Fatalf("the close of the instance whose append was refused took the room of %s that loaded while it waited", artifactID)
	}
	if held := service.instanceOf(service.srv.GetDoc(artifactID)); held != reloaded {
		t.Fatalf("the room of %s holds an instance other than the one bob loaded: that close took his room", artifactID)
	}
	requireRecordOpen(t, service, artifactID)
	// Bob's connect makes a durable append of its own that changes no content; it lands before
	// the head is read, so the head stands still unless his keystroke moves it.
	waitForLandedAppends(t, service, artifactID)
	head := storedHead(t, database, artifactID)
	typeOver(t, bob, "before", "typed into the room the close left alone")
	waitFor(t, roomWait(t), "bob's keystroke into the room the close left alone to be stored", func() bool {
		return storedHead(t, database, artifactID) > head
	})
}

// requireRecordLastActor fails unless the record of artifactID's room holds actor as the latest
// edit source no settlement has taken (state.lastActor). A record holding none has nothing for
// the close below to move to the document's pending-settlement row, so the test would prove
// nothing.
func requireRecordLastActor(t *testing.T, service *Service, artifactID string, actor model.Actor) {
	t.Helper()
	state := service.lockExistingState(artifactID)
	if state == nil {
		t.Fatalf("the service holds no record of %s's room, so it holds no latest edit source", artifactID)
	}
	lastActor := state.lastActor
	service.unlockState(artifactID, state)
	if lastActor == nil || *lastActor != actor {
		t.Fatalf("the record of %s's room holds %+v as its latest edit source, want %+v", artifactID, lastActor, actor)
	}
}

// A record that reads its issue closed can hold a latest edit source no settlement took, and the
// close the append gate's refusal makes moves it to the document's pending-settlement row: what
// marked the record closed wrote that flag alone, with no close behind it to move the source
// (holdForAdmission, closeRefusedAppendRoom, persistLastActor, lastActorPersisted). Here alice
// opens the document on an open issue, so her connect loads the room and is admitted writable, a
// scope ygo fixes at her admission; her edit is then recorded as a landed browser edit records
// it - a durable pending author and the record's latest edit source, with no settlement to take
// it, this service's Settle being an hour (recordActor). The issue closes with nothing notified,
// as a listener's redial leaves it (this test runs no room sync), and bob's connect is what
// records that close on the record: his admission reads the issue closed and records that read
// there, while his connect loads nothing, the room being resident, so the source the record
// holds stands (holdForAdmission, authorize). That is why the record reads closed under alice's
// writable socket; were it left reading open, the refusal below would be what marked it, and the
// move this test reads - a close meeting a record that already reads closed - would not be
// staged at all (requireRecordClosed).
//
// Bob then closes his tab, the issue is set back far enough for the update's age to decide it,
// and the gate refuses alice's keystroke (ErrIssueClosed), whose close finds the record already
// reading closed. Alice is the one browser left in the room, so her refused keystroke credits
// her and nobody else (connectedCreditLocked), which is the actor her recorded edit already
// left on the record; with bob still in the room the keystroke would credit nobody and leave
// the record holding none.
//
// Without the move the row keeps the latest edit source of the last append that landed, the
// seed's own user:seed, and the last assertion below fails reading that actor instead of
// alice. The close writes that row after it has closed the room and outside the room's close
// gate, since the write takes the document's advisory lock (closeRefusedAppendRoom,
// persistClosedLastActor), so the read below waits for the close's own goroutine to have
// finished rather than for the room to have gone (evictWG, waitForRefusedAppendClose). The
// service's settlements are held from the close on (holdSettlementsOnceArmed): alice's socket
// leaving the closed room runs one at once (settleLastPeer), which settles the closed issue's
// document, as it should, and can take the row before the read below gets to it.
func TestTheAppendGatesCloseMovesTheRecordsLatestEditSourceToThePendingSettlementRow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newTestServiceInstance(t, database)
	holdSettlements := holdSettlementsOnceArmed(t, service)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	if err := service.Evict(ctx, artifactID); err != nil {
		t.Fatalf("evict the room the seed loaded: %v", err)
	}

	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")
	// Her connect's own append changes no content; it lands before the edit below is recorded,
	// so the record and the row hold that edit's source alone.
	waitForLandedAppends(t, service, artifactID)
	alicesRoom := service.srv.GetDoc(artifactID)
	editor := model.Actor{Kind: "user", ID: "alice", Proven: true}
	service.recordActor(t, artifactID, editor)
	// A landed browser edit's staging writes the document's pending-settlement row as well as
	// the record (recordActor), and the move this test reads is the close's. So the row is put
	// back to the source the seed's append left on it, user:seed: the reading below then finds
	// somebody other than alice, and the close is what puts her there.
	recordRowEditSource(t, service, artifactID, model.Actor{Kind: "user", ID: "seed"})

	holdSettlements()
	writeIssueClosed(t, database, "DOC-1", true)
	bob := connectWithScope(t, server.URL, artifactID, "bob", "readonly", "before\n")
	requireRecordClosed(t, service, artifactID)
	requireRecordLastActor(t, service, artifactID, editor)
	owed, named, err := readOwedSettlement(ctx, service.store.Pool, artifactID)
	if err != nil {
		t.Fatalf("read the document's pending settlement before the close: %v", err)
	}
	if !owed {
		t.Fatalf("the document owes no settlement before the close, so its row is not the one a landed edit left behind")
	}
	if named != nil && *named == editor {
		t.Fatalf("the pending-settlement row already names %+v as the latest editor, so the close below is not what puts her there", editor)
	}

	// Bob closes his tab, so alice is the one browser in the room when she types and the
	// keystroke's credit names her (connectedCreditLocked). The record's source and the
	// keystroke's credit are then the same actor, and which of the two the record holds at the
	// close does not decide the row below.
	bob.Close()
	waitFor(t, roomWait(t), "the record of the room to hold alice's browser alone", func() bool {
		return connectedBrowsers(service, artifactID) == 1
	})

	// Closed far enough back that the gate judges alice's keystroke by its age alone: inside the
	// margin it stores a browser's update whatever its age (observedBeforeClose).
	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)
	typeOver(t, alice, "before", "typed after the close")
	requireEnds(t, alice, "the gate refused alice's keystroke on the room whose record reads its issue closed and left her browser connected")
	waitForRoomGone(t, service, artifactID, "DOC-1", alicesRoom)
	waitForRefusedAppendClose(t, service)
	owed, named, err = readOwedSettlement(ctx, service.store.Pool, artifactID)
	if err != nil {
		t.Fatalf("read the document's pending settlement after the close: %v", err)
	}
	if !owed || named == nil || *named != editor {
		t.Fatalf("the pending-settlement row of %s names %+v as its latest editor (owed=%t), want %+v: the gate's close left the record's source behind",
			artifactID, named, owed, editor)
	}
}

// A close the append gate's refusal started must put no older edit source back on the document's
// pending-settlement row. It reads the source off the room's record under the room's close gate
// and writes it to the row after the close and outside that gate, since that write takes the
// document's advisory lock (closeRefusedAppendRoom, closeRecordLocked, persistClosedLastActor).
// The issue can reopen inside that window and a newer room can load: ygo takes a room out of its
// map before CloseRoom waits for the room's persistence worker, and the gate goes between the
// tries a room a caller is inside costs (closeWhenFree). That room's browser edit writes its own
// source to the same row when its append lands, and the late write put the older source back
// over it, so the settlement the document owes named the person whose edit is not the latest.
//
// Here alice types into a writable room on an open issue: her keystroke lands and leaves her on
// the record as the latest edit source and on the row, with no settlement to take either, this
// service's Settle being an hour (connectedCreditLocked). The issue then closes unheard, as a
// listener's redial leaves it (this test runs no room sync), far enough back for the update's
// age to decide it, and the gate refuses her next keystroke (ErrIssueClosed); the close that
// refusal starts reads alice off the record and closes the room. It is held where it has closed
// the room and has the row still to write: the room server runs afterClose there, inside the
// close gate, once ygo's CloseRoom has returned (roomServer.closeHeld, parkCloseAfterRoomClosed).
//
// While it is held the issue reopens in the database, still unheard, and bob's connect loads the
// room again, a new instance under the same name (instanceOf, GetDoc) with a writable browser in
// it, since his connect reads the issue open. He is the one browser in that room, so his
// keystroke credits him and nobody else (connectedCreditLocked); it is stored, and its append
// writes him to the row. The test reads that row back before it lets the close go: until the row
// names bob there is no older source for the close to put back, and the readings after it would
// hold whether the close wrote or not.
//
// The issue then closes a second time, notified to this process and handed to it on a goroutine
// of its own: that close marks the record closed again, writes the source the record holds -
// bob's - to the row that already names him, takes it off the record, and only then queues on the
// room's close gate, which the parked close holds (setRoomIssueOpen, closeWhenFree,
// closeIssueBehindAParkedClose). What refuses the parked close's write is the row: bob's
// keystroke's append wrote his name over alice's and stamped the row an age no reading taken
// before it holds (updateOwedStatement), so the write's own reading of the row disagrees with the
// snapshot whatever the record says. The credit sequence that keystroke moved refuses the write
// beside the row, and a guard holding neither puts alice back over bob. The run where the
// sequence refuses a write the row's own facts cannot is its own test
// (TestACloseForARefusedAppendWritesNoPendingSettlementRowWhereTheRecordsSourceAloneMoved).
//
// Bob's edit is then recorded on the record again, as a landed browser edit of his records it
// (recordActor): the second close took that source to the row, and a record holding no source,
// whose room is closing, is forgotten rather than kept (unusedLocked) - the write would then be
// refused by the record's absence, and the readings below would hold whatever the guard compares.
//
// The close is then let go and waited for (evictWG, waitForRefusedAppendClose). The row must
// still name bob: the write reads the room's record under the document's advisory lock and
// commits nothing unless that record still reads closed at the credit sequence the source was
// read at, which bob's keystroke moved past, and unless the row still reads as it did, where it
// now names bob and named alice then (persistLastActor, recordClosedAt,
// settlementRowFacts.unchangedSince). Bob's record must still hold him as its latest edit source
// and still read the issue closed: a close whose row write is refused clears neither, since
// clearing is what a written row buys (persistClosedLastActor, lastActorPersisted).
//
// The service's settlements are held from the first close on (holdSettlementsOnceArmed): alice's
// socket leaving the closed room runs one at once (settleLastPeer), which settles the closed
// issue's document, as it should, and can load the document into a room of its own before bob's
// and take the row this test reads.
func TestACloseForARefusedAppendLeavesThePendingSettlementRowTheRoomThatLoadedInBetweenWrote(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newTestServiceInstance(t, database)
	holdSettlements := holdSettlementsOnceArmed(t, service)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")
	refused := service.instanceOf(service.srv.GetDoc(artifactID))
	if refused == nil {
		t.Fatalf("the service lists no instance for the room of %s alice is in", artifactID)
	}
	// Alice's connect makes a durable append of its own that changes no content; it lands before
	// the head is read, so the head stands still unless her keystroke moves it.
	waitForLandedAppends(t, service, artifactID)
	head := storedHead(t, database, artifactID)
	alicesEdit := model.Actor{Kind: "user", ID: "alice", Proven: true}
	typeOver(t, alice, "before", "alice typed")
	waitFor(t, roomWait(t), "alice's keystroke on the open issue to be stored", func() bool {
		return storedHead(t, database, artifactID) > head
	})
	waitForLandedAppends(t, service, artifactID)
	requireRecordLastActor(t, service, artifactID, alicesEdit)
	requirePendingSettlementActor(t, service, artifactID, alicesEdit,
		"alice's keystroke landed on the open issue, before the close reads her off the record")
	parked, release := parkCloseAfterRoomClosed(service, artifactID)

	holdSettlements()
	// Closed far enough back that the gate judges alice's next keystroke by its age alone: inside
	// the margin it stores a browser's update whatever its age (observedBeforeClose).
	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)
	typeOver(t, alice, "alice typed", "alice typed after the close")
	awaitRefusedAppendCloseParked(t, parked)
	requireEnds(t, alice, "the close the gate's refusal started closed the room and left alice's browser connected")
	if roomResident(service, artifactID) {
		t.Fatalf("a room of %s is resident while the close is parked after it closed the room, so bob loads no new instance", artifactID)
	}
	// The parked close holds a snapshot of the record to write, and that snapshot names alice:
	// the record reads closed, which here only this close can have made it read - the issue
	// closed unheard, the room loaded while it was open, and the gate's close records its own
	// read under the gate before it closes the room (closeRefusedAppendRoom, recordIssueLocked) -
	// and the source it read is the alice the record still holds, nothing having moved it since.
	// A close holding no snapshot, or one holding none of its own, writes no row whatever the
	// guard does, and the readings below would hold on their own.
	requireRecordClosed(t, service, artifactID)
	requireRecordLastActor(t, service, artifactID, alicesEdit)
	// The credit sequence that snapshot was read at, which bob's keystroke below must move: the
	// second close leaves the record reading closed again, so the sequence is the half of the
	// record's reading that stands against this write (recordClosedAt).
	creditSeq := recordCreditSeq(t, service, artifactID)

	writeIssueClosed(t, database, "DOC-1", false)
	bob := connectWithScope(t, server.URL, artifactID, "bob", "read-write", "alice typed\n")
	reloaded := service.instanceOf(service.srv.GetDoc(artifactID))
	if reloaded == nil || reloaded == refused {
		t.Fatalf("the room of %s bob loaded holds the instance whose append was refused, so nothing here is tested", artifactID)
	}
	// Bob's connect makes a durable append of its own that changes no content, and alice's socket
	// leaves the record behind her closed room: both are waited for, so the row his keystroke
	// writes is the last word on it and the keystroke's credit names him alone.
	waitForLandedAppends(t, service, artifactID)
	waitFor(t, roomWait(t), "the record of the room that loaded while the close waited to hold bob's browser alone", func() bool {
		return connectedBrowsers(service, artifactID) == 1
	})
	bobsEdit := model.Actor{Kind: "user", ID: "bob", Proven: true}
	typeOver(t, bob, "alice typed", "bob typed while the close waited")
	waitFor(t, roomWait(t), "bob's keystroke to write him to the pending-settlement row of "+artifactID, func() bool {
		named := pendingSettlementActor(t, service, artifactID)
		return named != nil && *named == bobsEdit
	})
	requireRecordLastActor(t, service, artifactID, bobsEdit)
	requireRecordOpen(t, service, artifactID)

	handled := closeIssueBehindAParkedClose(t, service, "DOC-1", artifactID)
	waitFor(t, roomWait(t), "the second close to take bob off the record, which is its write of him to the row", func() bool {
		return recordLastActor(service, artifactID) == nil
	})
	requirePendingSettlementActor(t, service, artifactID, bobsEdit,
		"the second close wrote the source its record held, bob's, to the row")
	service.recordActor(t, artifactID, bobsEdit)
	if moved := recordCreditSeq(t, service, artifactID); moved == creditSeq {
		t.Fatalf("the record of %s still stands at credit sequence %d, the one the parked close read its source at: bob's keystroke and his recorded edit must move it, or the write below is refused by the record's flag alone",
			artifactID, moved)
	}

	close(release)
	waitForRefusedAppendClose(t, service)
	awaitNotifiedClose(t, handled)
	requirePendingSettlementActor(t, service, artifactID, bobsEdit,
		"the close let go once the room that loaded while it waited had written the row and the second close had marked the record closed again")
	requireRecordLastActor(t, service, artifactID, bobsEdit)
	requireRecordClosed(t, service, artifactID)
}

// A close the append gate's refusal started must write back no row a settlement took while it
// waited. Its record cannot tell it that one did: a settlement deletes the document's
// pending-settlement row and clears the latest edit source the record of the room it settled
// held, and a settlement on another task moves neither the closed flag nor the credit sequence of
// this record, so the close finds the record reading exactly as it left it (recordClosedAt). The
// row's own facts are what moved, and the write reads them again under the document's advisory
// lock before it commits (settlementRowFacts.unchangedSince, persistLastActor).
//
// Here alice types into a writable room on task A: her keystroke lands and leaves her on the
// record as the latest edit source and on the row, with no settlement to take either, this
// service's Settle being an hour (connectedCreditLocked). The issue then closes unheard, as a
// listener's redial leaves it (neither task here runs a room sync), far enough back for the
// update's age to decide it, and the gate refuses her next keystroke (ErrIssueClosed); the close
// that refusal starts reads alice off the record and closes the room, and is held where it has
// closed the room and has the row still to write (parkCloseAfterRoomClosed).
//
// While it is held the issue reopens in the database and task B, a second Dispatch process on the
// same database, loads the document and settles it: that settlement credits alice's edit with a
// version and takes the row (clearSettlementPending). Task A hears none of it - no room sync, and
// no room of the document loads there - so its record still reads the issue closed at the credit
// sequence alice's refused keystroke left it at, and still holds her as its latest edit source.
// That is the record the one-process run of this reaches through a second close: a room loads
// after the reopen, its settlement empties the record as well as the row, and the close that
// follows snapshots no source, writes nothing, and leaves the record reading closed at the
// sequence the first close read it at (setRoomIssueOpen, INFRA-1470).
//
// The close is then let go and waited for (evictWG, waitForRefusedAppendClose). The document must
// owe no settlement at all: a row put back here owes one for an edit task B's version has already
// credited alice with, and names as the document's latest editor a person who has not edited it
// since. The record keeps her and keeps reading closed, as a refused write leaves both, since
// clearing is what a written row buys (persistClosedLastActor, lastActorPersisted).
//
// Task A's settlements are held from the close on (holdSettlementsOnceArmed): alice's socket
// leaving the closed room runs one at once (settleLastPeer), which settles the closed issue's
// document, as it should, and would load a room of it on task A and clear the record this test
// reads, or take a row the close wrote back before the read below sees it.
func TestACloseForARefusedAppendWritesNoPendingSettlementRowASettlementTookWhileItWaited(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	taskA, serverA := newTestServiceInstance(t, database)
	holdSettlements := holdSettlementsOnceArmed(t, taskA)
	seedServiceText(t, taskA, artifactID, "before")
	waitForLandedAppends(t, taskA, artifactID)
	alice := connectWithScope(t, serverA.URL, artifactID, "alice", "read-write", "before\n")
	// Alice's connect makes a durable append of its own that changes no content; it lands before
	// the head is read, so the head stands still unless her keystroke moves it.
	waitForLandedAppends(t, taskA, artifactID)
	head := storedHead(t, database, artifactID)
	alicesEdit := model.Actor{Kind: "user", ID: "alice", Proven: true}
	typeOver(t, alice, "before", "alice typed")
	waitFor(t, roomWait(t), "alice's keystroke on the open issue to be stored", func() bool {
		return storedHead(t, database, artifactID) > head
	})
	waitForLandedAppends(t, taskA, artifactID)
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
	requirePendingSettlementActor(t, taskA, artifactID, alicesEdit,
		"alice's keystroke landed on the open issue, before the close reads her off the record")
	parked, release := parkCloseAfterRoomClosed(taskA, artifactID)

	holdSettlements()
	// Closed far enough back that the gate judges alice's next keystroke by its age alone: inside
	// the margin it stores a browser's update whatever its age (observedBeforeClose).
	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)
	typeOver(t, alice, "alice typed", "alice typed after the close")
	awaitRefusedAppendCloseParked(t, parked)
	requireEnds(t, alice, "the close the gate's refusal started closed the room and left alice's browser connected")
	// What the parked close holds: alice on a record reading closed, and a row naming her. A close
	// holding no source writes no row whatever the guard does, and the readings below would hold
	// on their own.
	requireRecordClosed(t, taskA, artifactID)
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
	// The credit sequence that snapshot was read at. Nothing here moves it again, so the record
	// half of the guard passes at the write and the row's facts are what refuse it
	// (recordClosedAt).
	creditSeq := recordCreditSeq(t, taskA, artifactID)
	requirePendingSettlementActor(t, taskA, artifactID, alicesEdit,
		"the close parked with that row still to write")

	writeIssueClosed(t, database, "DOC-1", false)
	taskB, _ := newTestServiceInstance(t, database)
	settleTheDocumentNow(t, taskB, artifactID)
	// The settlement on the other task left task A's record where it was: a close that reads it
	// now reads what the parked close read, which is the whole case.
	requireRecordClosed(t, taskA, artifactID)
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
	if moved := recordCreditSeq(t, taskA, artifactID); moved != creditSeq {
		t.Fatalf("the record of %s stands at credit sequence %d, want %d, the one the close read its source at: the write below would be refused by the record rather than by the row",
			artifactID, moved, creditSeq)
	}

	close(release)
	waitForRefusedAppendClose(t, taskA)
	requireNoPendingSettlement(t, taskA, artifactID,
		"the close let go once the settlement on the other task had taken the row it read")
	requireRecordClosed(t, taskA, artifactID)
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
}

// A close for a closed issue whose snapshot read no row writes none. A document that owes no
// settlement has no settlement for a source to name, and the row such a write puts back owes a
// version for an edit a settlement has already covered, naming an editor who has not touched
// the document since (persistLastActor, persistClosedLastActor). The row's own facts cannot
// refuse that write: they read the same at both ends of the close's window while the document
// is not the one it read - no row at the snapshot, an append writes one, the settlement that
// covers it takes it away, and at the write there is no row again - since whether a row is
// there, the age it carries and the source it names are a reading of a row, and there is no row
// to read. Nor can the record, which neither a settlement nor another process's append moves
// (settlementRowFacts.unchangedSince, recordClosedAt).
//
// Here the document is settled before anything else, so it owes nothing and holds no row; alice's
// edit is then recorded on task A's record as a landed browser edit records it - a durable
// pending author and the record's latest edit source, with no settlement to take it, this
// service's Settle being an hour (recordActor) - and the row that edit writes is deleted again,
// as the settlement before it left the document (clearPendingSettlementRow), which leaves the
// close a source to write and the document still without a row. The issue closes unheard, as a
// listener's redial leaves it (neither task here runs a room sync), far enough back for the
// update's age to decide it, and the gate refuses alice's keystroke (ErrIssueClosed), whose
// append stores nothing and leaves the document where it was (gateAppend). The close that
// refusal starts reads no row and alice off the record, closes the room, and is held where it
// has closed the room and has still to write (parkCloseAfterRoomClosed).
//
// While it is held the issue reopens in the database and task B, a second Dispatch process on the
// same database, writes carol's edit and settles the document: the write puts a row naming carol
// there and moves the stored document, and the settlement credits that edit with a version and
// takes the row away again. Task A hears none of it, so its record still reads the issue closed
// at the credit sequence alice's refused keystroke left it at, and the write meets a document
// with no row, as its snapshot did, with carol's edit landed and versioned in between.
//
// The close is then let go and waited for (evictWG, waitForRefusedAppendClose). The document must
// owe no settlement: a row put back here names alice on a document carol edited last and task B's
// settlement has already versioned.
//
// Task A's settlements are held from the close on (holdSettlementsOnceArmed): alice's socket
// leaving the closed room runs one at once (settleLastPeer), which settles the closed issue's
// document, as it should, and would clear the record this test reads, or take a row the close
// wrote back before the read below sees it.
func TestACloseForARefusedAppendWritesNoPendingSettlementRowWhereItsSnapshotReadNone(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	taskA, serverA := newTestServiceInstance(t, database)
	holdSettlements := holdSettlementsOnceArmed(t, taskA)
	seedServiceText(t, taskA, artifactID, "before")
	waitForLandedAppends(t, taskA, artifactID)
	alice := connectWithScope(t, serverA.URL, artifactID, "alice", "read-write", "before\n")
	// The seed's row and the one alice's connect left behind it are settled away before the close
	// reads anything: her connect makes a durable append of its own that changes no content, and
	// every append marks the document owed (updateOwedStatement).
	waitForLandedAppends(t, taskA, artifactID)
	settleTheDocumentNow(t, taskA, artifactID)
	requireNoPendingSettlement(t, taskA, artifactID, "the settlement before the close")
	alicesEdit := model.Actor{Kind: "user", ID: "alice", Proven: true}
	taskA.recordActor(t, artifactID, alicesEdit)
	// A landed browser edit's staging writes the row that edit leaves (recordActor), and a
	// document owing no settlement is the state this test stages: the row goes again, so the
	// close reads none, as the settlement above left the document.
	clearPendingSettlementRow(t, taskA, artifactID)
	requireNoPendingSettlement(t, taskA, artifactID, "the row alice's recorded edit wrote, deleted as the settlement before it left the document")
	head := storedHead(t, database, artifactID)
	parked, release := parkCloseAfterRoomClosed(taskA, artifactID)

	holdSettlements()
	// Closed far enough back that the gate judges alice's keystroke by its age alone: inside the
	// margin it stores a browser's update whatever its age (observedBeforeClose).
	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)
	typeOver(t, alice, "before", "alice typed after the close")
	awaitRefusedAppendCloseParked(t, parked)
	requireEnds(t, alice, "the close the gate's refusal started closed the room and left alice's browser connected")
	// What the parked close holds: alice on a record reading closed, and no row at all, the
	// reading that refuses its write below.
	requireRecordClosed(t, taskA, artifactID)
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
	// The credit sequence that snapshot was read at. Nothing here moves it again, so the record
	// half of the guard passes at the write, and the write is refused for the one reading left:
	// its snapshot read no row (recordClosedAt, persistLastActor).
	creditSeq := recordCreditSeq(t, taskA, artifactID)
	requireNoPendingSettlement(t, taskA, artifactID, "the close parked with the record's source still to write")
	if stored := storedHead(t, database, artifactID); stored != head {
		t.Fatalf("the stored head of %s is %d, want %d: the refused keystroke stored nothing, so the document stands where it stood when the close read no row",
			artifactID, stored, head)
	}

	writeIssueClosed(t, database, "DOC-1", false)
	taskB, _ := newTestServiceInstance(t, database)
	carolsEdit := model.Actor{Kind: "user", ID: "carol"}
	writeThroughLedger(t, taskB, artifactID, carolsEdit, "Carol typed on the other task.\n", withoutVersion)
	requirePendingSettlementActor(t, taskB, artifactID, carolsEdit,
		"carol's write on the other task, whose row the settlement below takes")
	settleTheDocumentNow(t, taskB, artifactID)
	requireNoPendingSettlement(t, taskB, artifactID, "the settlement of carol's write on the other task")
	if stored := storedHead(t, database, artifactID); stored <= head {
		t.Fatalf("the stored head of %s is %d, want more than %d: carol's write on the other task is what moves the document between the close's reading of the row and its write, and no reading of the row shows it",
			artifactID, stored, head)
	}
	// The write and the settlement on the other task left task A's record where it was, so the
	// row's facts and the record both read as the parked close read them.
	requireRecordClosed(t, taskA, artifactID)
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
	if moved := recordCreditSeq(t, taskA, artifactID); moved != creditSeq {
		t.Fatalf("the record of %s stands at credit sequence %d, want %d, the one the close read its source at: the write below would be refused by the record rather than by its snapshot having read no row",
			artifactID, moved, creditSeq)
	}

	close(release)
	waitForRefusedAppendClose(t, taskA)
	requireNoPendingSettlement(t, taskA, artifactID,
		"the close let go once the other task had written and settled, leaving the row reading at the write exactly as the close read it: none")
	requireRecordClosed(t, taskA, artifactID)
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
}

// A close the append gate's refusal started must write back no source the record has moved past,
// even where the row it read has not moved at all. The two part company whenever the room
// observes an edit whose append has not landed: the credit names the editor on the record and
// moves its credit sequence there and then, while the document's pending-settlement row is
// written where that edit is stored, later or never (creditContentChange, updateOwedStatement). The
// row then reads at the write exactly as the close read it while the record names somebody
// else, so the credit sequence the source was read at is the one reading that refuses the
// write, and the row's own facts cannot make it (recordClosedAt,
// settlementRowFacts.unchangedSince, persistLastActor).
//
// Here alice types into a writable room on an open issue, alone in it, so her keystroke credits
// her and nobody else and its append writes her to the row (connectedCreditLocked). Bob's name
// then goes on that row as a committed write puts it there, without moving the row's age and
// without touching the record (recordRowEditSource), so the row names bob while the record
// names alice. The issue closes unheard, as a listener's redial leaves it (this test runs no
// room sync), far enough back for the update's age to decide it, and the gate refuses alice's
// next keystroke (ErrIssueClosed): the room credits her for it, which is the record's source
// and its sequence moving once more, and the append stores nothing and leaves the row where it
// was (gateAppend). The close that refusal starts reads bob's row and alice off the record,
// closes the room, and is held where it has that row still to write (parkCloseAfterRoomClosed).
//
// While it is held carol's edit is credited on the record as the room credits an edit it has
// observed whose append has not landed - the record's latest edit source and its credit
// sequence, with no settlement to take that source, this service's Settle being an hour
// (recordRoomEditSource): the record names carol and stands at a credit sequence past the one
// alice was read at, and the row, which no append has written since the close read it, still
// names bob.
//
// The close is then let go and waited for (evictWG, waitForRefusedAppendClose). The row must
// still name bob. Nothing about the row refuses this write - it carries the age and the name the
// close read, which the stored head standing still says - so the record is what refuses it, and
// at the credit sequence alone, since the flag reads closed as the close left it. A guard asking
// only for that flag puts alice on the row, naming as the document's latest editor a source the
// record itself has moved past.
//
// The service's settlements are held from the close on (holdSettlementsOnceArmed): alice's socket
// leaving the closed room runs one at once (settleLastPeer), which settles the closed issue's
// document, as it should, and can take the row and clear the record this test reads.
func TestACloseForARefusedAppendWritesNoPendingSettlementRowWhereTheRecordsSourceAloneMoved(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	service, server := newTestServiceInstance(t, database)
	holdSettlements := holdSettlementsOnceArmed(t, service)
	seedServiceText(t, service, artifactID, "before")
	waitForLandedAppends(t, service, artifactID)
	alice := connectWithScope(t, server.URL, artifactID, "alice", "read-write", "before\n")
	// Alice's connect makes a durable append of its own that changes no content; it lands before
	// the head is read, so the head stands still unless her keystroke moves it.
	waitForLandedAppends(t, service, artifactID)
	head := storedHead(t, database, artifactID)
	alicesEdit := model.Actor{Kind: "user", ID: "alice", Proven: true}
	typeOver(t, alice, "before", "alice typed")
	waitFor(t, roomWait(t), "alice's keystroke on the open issue to be stored", func() bool {
		return storedHead(t, database, artifactID) > head
	})
	waitForLandedAppends(t, service, artifactID)
	requireRecordLastActor(t, service, artifactID, alicesEdit)
	requirePendingSettlementActor(t, service, artifactID, alicesEdit,
		"alice's keystroke landed on the open issue, the last append to write the row")

	bobsEdit := model.Actor{Kind: "user", ID: "bob"}
	recordRowEditSource(t, service, artifactID, bobsEdit)
	requirePendingSettlementActor(t, service, artifactID, bobsEdit,
		"bob's committed write, which names him on the row and leaves the record alone")
	requireRecordLastActor(t, service, artifactID, alicesEdit)
	landed := storedHead(t, database, artifactID)
	parked, release := parkCloseAfterRoomClosed(service, artifactID)

	holdSettlements()
	// Closed far enough back that the gate judges alice's keystroke by its age alone: inside the
	// margin it stores a browser's update whatever its age (observedBeforeClose).
	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)
	typeOver(t, alice, "alice typed", "alice typed after the close")
	awaitRefusedAppendCloseParked(t, parked)
	requireEnds(t, alice, "the close the gate's refusal started closed the room and left alice's browser connected")
	// What the parked close holds: alice on a record reading closed, and a row naming bob. A
	// close holding no source writes no row whatever the guard does, and the readings below would
	// hold on their own.
	requireRecordClosed(t, service, artifactID)
	requireRecordLastActor(t, service, artifactID, alicesEdit)
	requirePendingSettlementActor(t, service, artifactID, bobsEdit, "the close parked with that row still to write")
	// The row is the reading that cannot refuse the write below, and the head standing where it
	// stood before alice's refused keystroke is what says so: an append is what stamps the row a
	// new age, and none has landed since the close read it.
	if moved := storedHead(t, database, artifactID); moved != landed {
		t.Fatalf("the document moved from update %d to %d while the close waited: an append has written the row, and the write below would be refused by the row's own facts rather than by the credit sequence",
			landed, moved)
	}
	creditSeq := recordCreditSeq(t, service, artifactID)

	carolsEdit := model.Actor{Kind: "user", ID: "carol"}
	recordRoomEditSource(service, artifactID, carolsEdit)
	if moved := recordCreditSeq(t, service, artifactID); moved == creditSeq {
		t.Fatalf("the record of %s still stands at credit sequence %d, the one the parked close read its source at: carol's recorded edit must move it, or there is nothing here for the sequence to refuse",
			artifactID, moved)
	}

	close(release)
	waitForRefusedAppendClose(t, service)
	requirePendingSettlementActor(t, service, artifactID, bobsEdit,
		"the close let go once an edit the record took had moved it past the source that close read")
	requireRecordLastActor(t, service, artifactID, carolsEdit)
	requireRecordClosed(t, service, artifactID)
}

// recordRowEditSource names actor the latest edit source on artifactID's pending-settlement row,
// under the document's advisory lock and without moving the row's age, as the transaction of a
// committed write names who made the document's latest change (recordLatestEditSource). The
// room's record is left as it is, so a test can hold a row and a record naming different people.
func recordRowEditSource(t *testing.T, service *Service, artifactID string, actor model.Actor) {
	t.Helper()
	ctx := context.Background()
	tx, err := service.store.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin naming %s on the row: %v", actor.ID, err)
	}
	defer tx.Rollback(ctx)
	if err := lockDocumentRoom(ctx, tx, artifactID); err != nil {
		t.Fatalf("lock the document to name %s on the row: %v", actor.ID, err)
	}
	if err := recordLatestEditSource(ctx, tx, artifactID, &actor); err != nil {
		t.Fatalf("name %s on the row: %v", actor.ID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit %s as the row's latest edit source: %v", actor.ID, err)
	}
}

// recordRoomEditSource names actor the latest edit source on artifactID's record and moves the
// record's credit sequence, as the credit of an edit the room has observed whose append has not
// landed does, leaving the document's pending-settlement row to that append, which writes it
// later or never (creditContentChange, updateOwedStatement). recordActor stages the edit that landed,
// which writes the row too.
func recordRoomEditSource(service *Service, artifactID string, actor model.Actor) {
	state := service.lockState(artifactID)
	state.creditSeq.Add(1)
	state.lastActor = new(actor)
	state.unsettled = true
	service.unlockState(artifactID, state)
}

// clearPendingSettlementRow deletes artifactID's pending-settlement row under the document's
// advisory lock, as the transaction of the settlement that covers the document's edits deletes it
// (clearSettlementPending), here one that keeps no editor and so forgets any closed edit source. A
// test stages a document owing no settlement with it, after a staged edit of its own has written
// the row a landed edit leaves (recordActor).
func clearPendingSettlementRow(t *testing.T, service *Service, artifactID string) {
	t.Helper()
	ctx := context.Background()
	tx, err := service.store.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin clearing the pending settlement of %s: %v", artifactID, err)
	}
	defer tx.Rollback(ctx)
	if err := lockDocumentRoom(ctx, tx, artifactID); err != nil {
		t.Fatalf("lock the document to clear the pending settlement of %s: %v", artifactID, err)
	}
	if err := clearSettlementPending(ctx, tx, artifactID, nil); err != nil {
		t.Fatalf("clear the pending settlement of %s: %v", artifactID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit the cleared pending settlement of %s: %v", artifactID, err)
	}
}

// A close for a closed issue reads the document's pending-settlement row before it reads the
// room's record, and a settlement committing between the two readings is what that order is for.
// Read the record first and such a settlement lands inside the snapshot's reading of the row
// while the record's reading is from before it: the row the close then holds is as new as the
// one its write re-reads under the document's advisory lock, so the row's facts agree, and the
// record answers for nothing a settlement does - a settlement on another task moves neither this
// record's closed flag nor its credit sequence - so the write commits a source the document has
// moved past. Read the row first, as the close does, and that settlement is in neither reading
// the snapshot holds: it shows in the write's own reading of the row, and the write is refused
// (closeSnapshot, settlementRowFacts.unchangedSince, persistLastActor).
//
// A settlement alone cannot tell the two orders apart, since a close whose snapshot read no row
// writes nothing whatever its record says (persistLastActor). What the record-first order lets
// through is a row written again after that settlement: both of that order's readings hold it
// and neither of this one's does. So the gap staged here holds the settlement and then the edit
// it did not cover.
//
// Here the seed's append leaves a row naming user:seed, the room it loaded is evicted, and
// alice's edit is recorded on task A's record as a landed browser edit records it - a durable
// pending author and the record's latest edit source, with no settlement to take it, this
// service's Settle being an hour (recordActor) - so the close has a source to write and a row to
// read. The issue then closes, notified to task A and handed to it on a goroutine of its own,
// and that close is parked between its two readings (closeIssueOnItsOwnGoroutine,
// parkCloseBetweenItsSnapshotReads).
//
// While it is parked the issue reopens in the database, unheard here (this test runs no room
// sync), and task B, a second Dispatch process on the same database, settles the document -
// crediting the edits the row stood for with a version and taking the row
// (clearSettlementPending) - and carol then writes through task B, the edit that settlement did
// not cover, whose commit leaves the document owing again on a row naming her. Task A hears none
// of it and loads no room of the document, so the record its close goes on to read reads exactly
// as it did before the settlement.
//
// The close is then let go and waited for (awaitNotifiedClose). The row must still name carol:
// the close read a row naming user:seed and the write re-reads carol's. A write made the other
// way puts alice there, owing a settlement for an edit task B's version has already credited her
// with, on a document carol edited last. The record keeps alice and reads closed, as a refused
// write leaves both, since clearing is what a written row buys (persistClosedLastActor,
// lastActorPersisted).
func TestAnIssuesCloseWritesNoPendingSettlementRowASettlementTookInsideItsSnapshot(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	taskA, _ := newTestServiceInstance(t, database)
	seedServiceText(t, taskA, artifactID, "before")
	waitForLandedAppends(t, taskA, artifactID)
	if err := taskA.Evict(context.Background(), artifactID); err != nil {
		t.Fatalf("evict the room the seed loaded: %v", err)
	}
	alicesEdit := model.Actor{Kind: "user", ID: "alice"}
	taskA.recordActor(t, artifactID, alicesEdit)
	// A landed browser edit's staging writes the document's pending-settlement row as well as
	// the record (recordActor), and the row the close reads at its snapshot is the one the seed's
	// append left: the seed's name goes back on it, so alice's edit is the record's alone and the
	// close has an older row to read.
	recordRowEditSource(t, taskA, artifactID, model.Actor{Kind: "user", ID: "seed"})
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
	requirePendingSettlementActor(t, taskA, artifactID, model.Actor{Kind: "user", ID: "seed"},
		"the seed's append, which leaves the row the close reads at its snapshot")

	taskB, _ := newTestServiceInstance(t, database)
	carolsEdit := model.Actor{Kind: "user", ID: "carol"}
	parked, release := parkCloseBetweenItsSnapshotReads(taskA, artifactID)
	handled := closeIssueOnItsOwnGoroutine(t, taskA, "DOC-1")
	awaitCloseParked(t, parked)

	// The issue reopens first, for carol's write below: a closed issue refuses a person's write
	// (ErrIssueClosed), and settleTheDocumentNow's load too, which carries no owner-verified mark
	// (warmLiveDocument, allowInject). Task A hears neither that nor anything below it.
	writeIssueClosed(t, database, "DOC-1", false)
	settleTheDocumentNow(t, taskB, artifactID)
	requireNoPendingSettlement(t, taskB, artifactID, "the settlement on the other task, which took the row the close had read")
	writeThroughLedger(t, taskB, artifactID, carolsEdit, "Carol typed on the other task.\n", withoutVersion)
	requirePendingSettlementActor(t, taskB, artifactID, carolsEdit,
		"carol's write on the other task, the edit its settlement did not cover")
	// The settlement and the write on the other task left task A's record where it was, so the
	// record the close reads below is the one it would have read before either of them.
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)

	close(release)
	awaitNotifiedClose(t, handled)
	requirePendingSettlementActor(t, taskA, artifactID, carolsEdit,
		"the close let go once a settlement on the other task had taken the row it read and the edit after it had written another")
	requireRecordClosed(t, taskA, artifactID)
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
}

// The close the append gate's refusal starts reads the same two readings in the same order as
// the issue-open lane does, and a settlement committing between them is what that order is for
// there as well: the document's pending-settlement row first, under the room's close gate, and
// the room's record after it (closeRefusedAppendRoom, closeSnapshot). Read the record first and
// such a settlement lands inside the snapshot's reading of the row while the record's reading
// is from before it: the row the close then holds is as new as the one its write re-reads under
// the document's advisory lock, so the row's facts agree, and the record answers for nothing a
// settlement on another task does - it moves neither this record's closed flag nor its credit
// sequence - so the write commits a source the document has moved past
// (settlementRowFacts.unchangedSince, recordClosedAt, persistLastActor).
//
// A settlement alone cannot tell the two orders apart, since a close whose snapshot read no row
// writes nothing whatever its record says (persistLastActor). What the record-first order lets
// through is a row written again after that settlement: both of that order's readings hold it
// and neither of this one's does. So the gap staged here holds the settlement and then the edit
// it did not cover.
//
// Here alice types into a writable room on task A, alone in it, so her keystroke credits her and
// nobody else and its append writes her to the row (connectedCreditLocked), with no settlement
// to take either, this service's Settle being an hour. The issue then closes unheard, as a
// listener's redial leaves it (neither task here runs a room sync), far enough back for the
// update's age to decide it, and the gate refuses her next keystroke (ErrIssueClosed): the room
// credits her for it too, and the append stores nothing (gateAppend). The close that refusal
// starts is parked between its two readings (parkCloseBetweenItsSnapshotReads), where it holds
// the room's close gate, no lock of the record and no transaction, so the work below commits as
// it would have had nothing parked it.
//
// While it is parked the issue reopens in the database, unheard here, and task B, a second
// Dispatch process on the same database, settles the document - crediting the edits the row
// stood for with a version and taking the row (clearSettlementPending) - and carol then writes
// through task B, the edit that settlement did not cover, whose commit leaves the document owing
// again on a row naming her. Task A hears none of it, so the record its close goes on to read
// reads exactly as it did before the settlement, at the credit sequence alice's refused keystroke
// left it at: the record half of the write's guard passes, and the row's facts are what refuse
// it.
//
// The close is then let go and waited for (evictWG, waitForRefusedAppendClose). The row must
// still name carol: the close read a row naming alice and the write re-reads carol's, which
// carries an age no reading before it holds (updateOwedStatement). A write made the other way
// puts alice there, owing a settlement for an edit task B's version has already credited her
// with, on a document carol edited last. The record keeps alice and reads closed, as a refused
// write leaves both, since clearing is what a written row buys (persistClosedLastActor,
// lastActorPersisted).
//
// Task A's settlements are held from the close on (holdSettlementsOnceArmed): alice's socket
// leaving the closed room runs one at once (settleLastPeer), which settles the closed issue's
// document, as it should, and can take carol's row and clear the record this test reads.
func TestTheAppendGatesCloseWritesNoPendingSettlementRowASettlementTookInsideItsSnapshot(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	artifactID := createDocument(t, database, "before")
	taskA, serverA := newTestServiceInstance(t, database)
	holdSettlements := holdSettlementsOnceArmed(t, taskA)
	seedServiceText(t, taskA, artifactID, "before")
	waitForLandedAppends(t, taskA, artifactID)
	alice := connectWithScope(t, serverA.URL, artifactID, "alice", "read-write", "before\n")
	// Alice's connect makes a durable append of its own that changes no content; it lands before
	// the head is read, so the head stands still unless her keystroke moves it.
	waitForLandedAppends(t, taskA, artifactID)
	head := storedHead(t, database, artifactID)
	alicesEdit := model.Actor{Kind: "user", ID: "alice", Proven: true}
	typeOver(t, alice, "before", "alice typed")
	waitFor(t, roomWait(t), "alice's keystroke on the open issue to be stored", func() bool {
		return storedHead(t, database, artifactID) > head
	})
	waitForLandedAppends(t, taskA, artifactID)
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
	requirePendingSettlementActor(t, taskA, artifactID, alicesEdit,
		"alice's keystroke landed on the open issue, the row the close reads at its snapshot")

	taskB, _ := newTestServiceInstance(t, database)
	carolsEdit := model.Actor{Kind: "user", ID: "carol"}
	parked, release := parkCloseBetweenItsSnapshotReads(taskA, artifactID)

	holdSettlements()
	// Closed far enough back that the gate judges alice's next keystroke by its age alone: inside
	// the margin it stores a browser's update whatever its age (observedBeforeClose).
	writeIssueClosedAgo(t, database, "DOC-1", closeMargin+30*time.Second)
	typeOver(t, alice, "alice typed", "alice typed after the close")
	awaitCloseParked(t, parked)
	// The credit sequence the close reads its source at, once it is past the gap. Nothing below
	// moves it, so the record half of the guard passes at the write and the row's facts are what
	// refuse it (recordClosedAt).
	creditSeq := recordCreditSeq(t, taskA, artifactID)

	// The issue reopens first, for carol's write below: a closed issue refuses a person's write
	// (ErrIssueClosed), and settleTheDocumentNow's load too, which carries no owner-verified mark
	// (warmLiveDocument, allowInject). Task A hears neither that nor anything below it.
	writeIssueClosed(t, database, "DOC-1", false)
	settleTheDocumentNow(t, taskB, artifactID)
	requireNoPendingSettlement(t, taskB, artifactID, "the settlement on the other task, which took the row the close had read")
	writeThroughLedger(t, taskB, artifactID, carolsEdit, "Carol typed on the other task.\n", withoutVersion)
	requirePendingSettlementActor(t, taskB, artifactID, carolsEdit,
		"carol's write on the other task, the edit its settlement did not cover")
	// The settlement and the write on the other task left task A's record where it was, so the
	// record the close reads below is the one it would have read before either of them.
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
	if moved := recordCreditSeq(t, taskA, artifactID); moved != creditSeq {
		t.Fatalf("the record of %s stands at credit sequence %d, want %d, the one the close reads its source at: the write below would be refused by the record rather than by the row",
			artifactID, moved, creditSeq)
	}

	close(release)
	requireEnds(t, alice, "the close the gate's refusal started left alice's browser connected")
	waitForRefusedAppendClose(t, taskA)
	requirePendingSettlementActor(t, taskA, artifactID, carolsEdit,
		"the close let go once a settlement on the other task had taken the row it read and the edit after it had written another")
	requireRecordClosed(t, taskA, artifactID)
	requireRecordLastActor(t, taskA, artifactID, alicesEdit)
}

// parkCloseAfterRoomClosed makes service park the first close of artifactID's room that closed
// it, where ygo's CloseRoom has returned and the close has the record's latest edit source still
// to write to the document's pending-settlement row (closeRefusedAppendRoom,
// persistClosedLastActor): the room server runs afterClose there, holding the room's close gate
// (roomServer.closeHeld). It answers the channel the hook closes once that close is parked
// (awaitRefusedAppendCloseParked) and the one the test closes to let it go. The hook the service
// installed, the test hooks' close count, runs on every close as it did (New).
//
// afterClose is documented as a hook that must not block, and this one blocks: nothing waits
// behind the gate it holds here, since a repair that finds the gate held writes nothing and
// returns rather than waiting (roomServer.holdOpen), neither a browser's load nor its keystroke
// takes that gate, and no other close of the room is made. A close after the first runs
// unparked, as does every close of another room: the staging holds one close, and a second
// waiting on a channel the test never closes would be a close that never returns.
func parkCloseAfterRoomClosed(service *Service, artifactID string) (parked chan struct{}, release chan struct{}) {
	parked, release = make(chan struct{}), make(chan struct{})
	counted := service.srv.afterClose
	var first atomic.Bool
	service.srv.afterClose = func(room string) {
		if counted != nil {
			counted(room)
		}
		if room != artifactID || !first.CompareAndSwap(false, true) {
			return
		}
		close(parked)
		<-release
	}
	return parked, release
}

// parkCloseBetweenItsSnapshotReads makes service park the first close of artifactID that reaches
// the gap between the two readings its snapshot is made of: the document's pending-settlement
// row, read first, and the room's record, read after it (betweenCloseSnapshotReads,
// setRoomIssueOpen, closeRefusedAppendRoom, closeSnapshot). It answers the channel the hook
// closes once that close is parked (awaitCloseParked) and the one the test closes to let it go.
// The close holds no record lock and no transaction there - the gate's close holds the room's
// close gate, on which a settlement waits for nothing, its repair only trying it (holdOpen) - so
// a settlement of the document commits inside that gap as it would have had nothing parked it. A
// close after the first runs unparked, as does every close of another room: the staging holds
// one close, and a second waiting on a channel the test never closes would be a close that never
// returns.
func parkCloseBetweenItsSnapshotReads(service *Service, artifactID string) (parked chan struct{}, release chan struct{}) {
	parked, release = make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	service.betweenCloseSnapshotReads = func(room string) {
		if room != artifactID || !first.CompareAndSwap(false, true) {
			return
		}
		close(parked)
		<-release
	}
	return parked, release
}

// awaitCloseParked waits for the close a test parked between the two readings of its snapshot to
// be parked there (parkCloseBetweenItsSnapshotReads), and fails the test unless it parks within
// roomWait: until it is, the close has taken neither reading, and work the test stages now would
// be in both rather than between them.
func awaitCloseParked(t *testing.T, parked <-chan struct{}) {
	t.Helper()
	select {
	case <-parked:
	case <-time.After(roomWait(t)):
		t.Fatalf("the close had not parked between the two readings of its snapshot after %v", roomWait(t))
	}
}

// closeIssueOnItsOwnGoroutine closes issueKey in the database and hands service the notification
// that commit sends, on a goroutine of its own, for a test that parks that close where it has a
// reading still to take (parkCloseBetweenItsSnapshotReads): the goroutine is what keeps the test
// from waiting there with it. It answers the channel the goroutine closes once the notification
// has been dealt with (awaitNotifiedClose).
func closeIssueOnItsOwnGoroutine(t *testing.T, service *Service, issueKey string) chan struct{} {
	t.Helper()
	writeIssueClosed(t, service.store, issueKey, true)
	handled := make(chan struct{})
	go func() {
		defer close(handled)
		service.issueOpenChanged(store.WithTransactionTracking(context.Background()), issueKey)
	}()
	return handled
}

// pendingSettlementActor is the latest editor the document's pending-settlement row names, nil
// where it names none or the document owes no settlement (readOwedSettlement).
func pendingSettlementActor(t *testing.T, service *Service, artifactID string) *model.Actor {
	t.Helper()
	owed, named, err := readOwedSettlement(context.Background(), service.store.Pool, artifactID)
	if err != nil {
		t.Fatalf("read the pending settlement of %s: %v", artifactID, err)
	}
	if !owed {
		return nil
	}
	return named
}

// requirePendingSettlementActor fails unless the document's pending-settlement row names actor as
// its latest editor; where says what the row was read after.
func requirePendingSettlementActor(t *testing.T, service *Service, artifactID string, actor model.Actor, where string) {
	t.Helper()
	if named := pendingSettlementActor(t, service, artifactID); named == nil || *named != actor {
		t.Fatalf("%s: the pending-settlement row of %s names %+v as its latest editor, want %+v", where, artifactID, named, actor)
	}
}

// requireNoPendingSettlement fails unless the document owes no settlement: no pending-settlement
// row at all, one of the two readings pendingSettlementActor answers nil for (readOwedSettlement).
// It names the latest editor a row that is there holds, since a row a late close wrote names the
// source that close snapshotted; where says what the row was read after.
func requireNoPendingSettlement(t *testing.T, service *Service, artifactID, where string) {
	t.Helper()
	owed, named, err := readOwedSettlement(context.Background(), service.store.Pool, artifactID)
	if err != nil {
		t.Fatalf("%s: read the pending settlement of %s: %v", where, artifactID, err)
	}
	if owed {
		t.Fatalf("%s: the document %s owes a settlement, on a row naming %+v as its latest editor, and it owes none",
			where, artifactID, named)
	}
}

// holdSettlementsOnceArmed makes service hold every settlement that starts after the returned arm
// is called, as it starts (beforeSettleStart), until the test ends. A test that reads what a close
// left - the document's pending-settlement row, the record's latest edit source - arms it before
// the close: a closed issue's document settles as an open issue's does, and a room's last browser
// leaving runs the settlement at once (settleLastPeer), so one could take the row and clear the
// record before the test reads them. The hook is set as service is made, before it settles
// anything, since a settlement reads it unlocked, and the hold lets go before the cleanups
// registered ahead of it shut service down.
func holdSettlementsOnceArmed(t *testing.T, service *Service) (arm func()) {
	t.Helper()
	var armed atomic.Bool
	release := make(chan struct{})
	testcleanup.Add(t, func() { close(release) })
	service.beforeSettleStart = func(string) {
		if armed.Load() {
			<-release
		}
	}
	return func() { armed.Store(true) }
}

// recordReadsClosed is whether service's record of artifactID's room reads its issue closed,
// false where the service holds no record of it. It is that reading for a wait, where
// requireRecordClosed is the same reading as an assertion, through the pair the service reads it
// with (lockExistingState, unlockState).
func recordReadsClosed(service *Service, artifactID string) bool {
	state := service.lockExistingState(artifactID)
	if state == nil {
		return false
	}
	closed := state.closed
	service.unlockState(artifactID, state)
	return closed
}

// recordLastActor is the latest edit source service's record of artifactID's room holds, nil
// where it holds none or the service holds no record of the room. It is that reading for a wait,
// where requireRecordLastActor is the same reading as an assertion.
func recordLastActor(service *Service, artifactID string) *model.Actor {
	state := service.lockExistingState(artifactID)
	if state == nil {
		return nil
	}
	lastActor := state.lastActor
	service.unlockState(artifactID, state)
	return lastActor
}

// recordCreditSeq is the credit sequence service's record of artifactID's room stands at, the
// sequence a close reads its latest edit source at and the one its write of that source to the
// document's pending-settlement row is refused at where an edit has moved it since
// (closeRecordLocked, recordClosedAt).
func recordCreditSeq(t *testing.T, service *Service, artifactID string) uint64 {
	t.Helper()
	state := service.lockExistingState(artifactID)
	if state == nil {
		t.Fatalf("the service holds no record of %s's room, so it stands at no credit sequence", artifactID)
	}
	creditSeq := state.creditSeq.Load()
	service.unlockState(artifactID, state)
	return creditSeq
}

// closeIssueBehindAParkedClose closes issueKey in the database and hands service the notification
// that commit sends, on a goroutine of its own, for a test holding a close parked where it has
// closed artifactID's room (parkCloseAfterRoomClosed). The close the notification makes writes the
// record and the document's pending-settlement row first and closes the room last, and that close
// waits for the room's close gate, which the parked close holds until the test lets it go
// (setRoomIssueOpen, closeWhenFree): the goroutine is what keeps the test from waiting there with
// it. It waits for the record to read closed, the first of that close's writes, and answers the
// channel the goroutine closes once the notification has been dealt with (awaitNotifiedClose).
func closeIssueBehindAParkedClose(t *testing.T, service *Service, issueKey, artifactID string) chan struct{} {
	t.Helper()
	writeIssueClosed(t, service.store, issueKey, true)
	handled := make(chan struct{})
	go func() {
		defer close(handled)
		service.issueOpenChanged(store.WithTransactionTracking(context.Background()), issueKey)
	}()
	waitFor(t, roomWait(t), "the notified close of "+issueKey+" to mark the record of "+artifactID+" closed", func() bool {
		return recordReadsClosed(service, artifactID)
	})
	return handled
}

// awaitNotifiedClose waits for the close a test handed the issue-open lane to have returned, which
// it does once the parked close has let the room's close gate go (closeIssueBehindAParkedClose),
// and fails the test unless it returns within roomWait.
func awaitNotifiedClose(t *testing.T, handled <-chan struct{}) {
	t.Helper()
	select {
	case <-handled:
	case <-time.After(roomWait(t)):
		t.Fatalf("the close handed to the issue-open lane had not returned after %v", roomWait(t))
	}
}

// settleTheDocumentNow loads artifactID's document on service and runs its settlement at once,
// rather than at the end of service's settle window, and waits for the pending-settlement row the
// settlement takes to be gone: a settlement deletes that row whether or not it writes a version
// (SettleNow, clearSettlementPending). The window is 20 ms while it runs, as it is in every test
// that drives a settlement to completion on a service whose window is an hour, so a try that
// stops short is retried at once rather than an hour from now (retrySettleLocked); the service's
// own window is back on return, so an edit a test makes after it leaves its settlement unrun.
func settleTheDocumentNow(t *testing.T, service *Service, artifactID string) {
	t.Helper()
	window := service.settle
	service.settle = 20 * time.Millisecond
	defer func() { service.settle = window }()
	if err := service.warmLiveDocument(context.Background(), artifactID); err != nil {
		t.Fatalf("load %s for its settlement: %v", artifactID, err)
	}
	service.SettleNow(artifactID)
	waitFor(t, roomWait(t), "the settlement of "+artifactID+" to take its pending-settlement row", func() bool {
		owed, _, err := readOwedSettlement(context.Background(), service.store.Pool, artifactID)
		if err != nil {
			t.Fatalf("read the pending settlement of %s: %v", artifactID, err)
		}
		return !owed
	})
}
