package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/sessionanswers"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/dispatch/textversions"
	"github.com/sjawhar/envoy/internal/dispatch/textversions/textversionstest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// TestTheKeywordTableHoldsEachVersionOfEachItem writes, through the API, every kind of item the
// keyword table holds and every change that starts a version of one: an issue with a primary
// document, a second version of the document and a title change; a comment, a reply through the
// delivery callback and the comment's edit; an issue message and a reply to it; an ask, its edit,
// its answer and its answer restored after its block left the document; a comment and an ask on a
// project document; a comment longer than an event carries whole, then edited, and a message that
// long; the issue message's edit, and the deletes of the first comment and of the issue message;
// and a second message that long, then edited. Three changes start none: an issue.updated that
// changes only the status, the comment's resolve and a message with no issue, which the table
// leaves out. Between each two changes the test keeps a database time at which nothing else is
// written, and every item's search column and text as they stand then (keywordHistory.keep).
//
// One more comment carries the reversed pair: transaction A begins, B edits the comment through
// the API and commits, then A writes the comment's body and an event of its own and commits, so
// A's event has the later seq and the earlier created_at. One kept time falls inside A's window,
// after B's commit, and one after A's commit.
//
// Then the fill writes the table (textversions.FillToHorizon), and at every kept time the relation
// store.TextVersionsAt hands out gives each item that existed one version: its vector is the kept
// column, its body the kept text and none of the text written after it, an issue's names the title
// and the primary document version of that time, its issue, project, event and seq are its
// event's, and its deleted_at is its post's own, as the post stands at the end, at every time.
// Inside A's window the reversed pair's comment has A's version, and after A's commit too. No
// version is the message with no issue's; the long comment's first version and the long
// messages' hold their whole bodies, read from the comment's body history, from the first
// message's row and from the second's body history; a delete's version holds the empty body; and
// at the end every item's version is its last, equal to its present column.
func TestTheKeywordTableHoldsEachVersionOfEachItem(t *testing.T) {
	t.Parallel()
	live := true
	sent := []map[string]any{}
	listener := sessionListener(t, &live, &sent)
	defer listener.Close()
	// The server's document service runs on a fake clock, which the test moves to each settlement
	// a step needs before it goes on (keywordSettleUntilIndexed).
	documents := clocktest.New(time.Now())
	handler, database, deps := newTestServer(t, testServerOptions{envoyURL: listener.URL, documentClock: documents})
	ctx := t.Context()
	history := &keywordHistory{t: t, database: database}

	// An issue with its primary document, then the changes of the issue's text: a second version
	// of the document and a title, and an issue.updated that changes only the status.
	issue := createInteractionIssue(t, handler, "TEST", "Rotate the signing keys",
		"# Rotation\n\nThe verifiers read the old key until Monday.\n")
	history.keep("the issue is created with its primary document")
	agentEdit(t, handler, issue.PrimaryArtifactID, 2, replaceOp("until Monday.", "until Tuesday, when the auditors sign."))
	history.keep("a second version of the issue's primary document")
	wantStatus(t, "retitle the issue", dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key,
		map[string]any{"title": "Rotate the signing keys before the audit"}, "alice"), http.StatusOK)
	history.keep("the issue's title changes")
	wantStatus(t, "move the issue's status", dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key,
		map[string]any{"status": "in_progress"}, "alice"), http.StatusOK)
	unchanging := []int64{keywordLatestEvent(t, database, "issue.updated", issue.Key)}
	history.keep("an issue.updated changes only the issue's status")

	// A comment; a comment that mentions a session, and the session's reply through the delivery
	// callback (comment.answered); the first comment's edit; and its resolve, which changes no text,
	// between two kept times.
	comment := createThreadComment(t, handler, issue.Key, map[string]any{"body": "The verifiers read the old key until Monday."}, "alice")
	history.keep("a comment")
	mentioned := decodeMentionedComment(t, postMentionedComment(t, handler, issue.Key, map[string]any{
		"body": "Can the rotation ship tonight?", "mentions": []map[string]any{{"target": "session:s1"}},
	}))
	settledCommentDeliveries(t, database, mentioned.ID)
	history.keep("a comment that mentions a session")
	callbackReply := decodeBody[model.Comment](t, wantStatus(t, "reply through the delivery callback",
		bearerRequest(t, handler, http.MethodPost, "/api/v1/comments/"+mentioned.ID+"/reply", map[string]any{
			"actor": map[string]any{"kind": "session", "id": "s1"}, "attempt": 1, "body": "It ships at nine, the canary first.",
		}), http.StatusCreated))
	history.keep("the session's reply through the delivery callback")
	requireEdit(t, "edit the comment", editCommentAs(t, handler, comment.ID, "The verifiers read the old key until Wednesday.", nil, nil))
	history.keep("the comment's edit")
	wantStatus(t, "resolve the comment", dispatchRequest(t, handler, http.MethodPost, "/api/v1/comments/"+comment.ID+"/resolve",
		map[string]any{}, "alice"), http.StatusOK)
	unchanging = append(unchanging, keywordLatestEvent(t, database, "comment.resolved", issue.Key))
	history.keep("the comment is resolved")

	// An issue message and a reply to it (message.answered).
	message := createIssueMessage(t, handler, issue.Key, map[string]any{"body": "Can the rotation wait for the freeze to end?"}, "alice")
	history.keep("an issue message")
	messageReply := createIssueMessage(t, handler, issue.Key, map[string]any{
		"body": "It can; the freeze ends Friday.", "in_reply_to": message.ID,
	}, "bob")
	history.keep("a reply to the issue message")

	// An ask, a decision block of the primary document; its edit; its answer; and its answer
	// restored: the answered block leaves the document, the ask's row holds settlement's retraction
	// as a build before the present one wrote it (TestListMyAnswersCollapsesRestoredAnswerEvents),
	// and the block comes back, which writes the answer back with an ask.answered marked restored.
	wantStatus(t, "write an ask block into the primary document", sessionRequest(t, handler, http.MethodPost,
		"/api/v1/artifacts/"+issue.PrimaryArtifactID+"/edits", map[string]any{
			"actor": sessionActor(), "ops": []map[string]string{{"op": "insert", "after": "end", "markdown": transportAsk}},
		}), http.StatusOK)
	keywordSettleUntilIndexed(t, handler, documents, issue.PrimaryArtifactID, "decision")
	awaitIndexedAskBlock(t, handler, issue.PrimaryArtifactID, "decision", "Which transport?")
	askID := blockAskID(t, handler, issue.Key, "decision")
	history.keep("an ask")
	wantStatus(t, "edit the ask", sessionRequest(t, handler, http.MethodPatch, "/api/v1/asks/"+askID, map[string]any{
		"question": "Which transport ships first?", "actor": sessionActor(),
	}), http.StatusOK)
	history.keep("the ask's edit")
	wantStatus(t, "answer the ask", dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+askID+"/answer", map[string]any{
		"selected": []string{"REST"}, "text": "REST first; gRPC after the audit.", "expected_edited_at": readBlockAsk(t, handler, askID).EditedAt,
	}, "alice"), http.StatusOK)
	history.keep("the ask's answer")
	wantStatus(t, "delete the answered ask's block", dispatchRequest(t, handler, http.MethodPost,
		"/api/v1/artifacts/"+issue.PrimaryArtifactID+"/edits", map[string]any{
			"ops": []map[string]string{{"op": "delete", "block": "decision"}},
		}, "bob"), http.StatusOK)
	keywordSettleDocument(t, handler, documents, issue.PrimaryArtifactID, "after-delete")
	history.keep("the answered ask's block leaves the document")
	// The retraction and the restore are one step: the retraction an older build wrote changed
	// the row's answer with an event this test does not write, so no time is kept between them.
	if _, err := database.Pool.Exec(ctx, `
		update asks
		   set state = 'resolved', answer = null,
		       resolution = jsonb_build_object(
		         'kind', 'retracted',
		         'reason', 'removed from the document in version 9',
		         'actor', jsonb_build_object('kind', 'system', 'id', 'document-settlement'),
		         'at', now())
		 where id = $1`, askID); err != nil {
		t.Fatalf("write the retraction an older build's settlement wrote: %v", err)
	}
	wantStatus(t, "write the answered ask's block back", dispatchRequest(t, handler, http.MethodPost,
		"/api/v1/artifacts/"+issue.PrimaryArtifactID+"/edits", map[string]any{
			"ops": []map[string]string{{"op": "insert", "after": "end", "markdown": strings.Replace(transportAsk,
				"Which transport?", "Which transport ships first?", 1)}},
		}, "bob"), http.StatusOK)
	keywordSettleDocument(t, handler, documents, issue.PrimaryArtifactID, "after-restore")
	var restored int
	if err := database.Pool.QueryRow(ctx, `
		select count(*) from events
		 where type = 'ask.answered' and payload->>'id' = $1 and payload->>'restored' = 'true'`, askID).Scan(&restored); err != nil {
		t.Fatalf("count the ask's restored answers: %v", err)
	}
	if restored != 1 {
		t.Fatalf("the ask's block came back with %d restored ask.answered events, want one", restored)
	}
	history.keep("the ask's answer is restored")

	// A comment and an ask on a project document, which belong to no issue.
	document := createProjectDocument(t, handler, "TEST", "Runbook", "# Runbook\n\nPage the on-call engineer first.\n")
	documentComment := decodeBody[model.Comment](t, wantStatus(t, "comment on the project document",
		dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+document.ID+"/comments",
			map[string]any{"body": "Name the pager rotation here."}, "alice"), http.StatusCreated))
	history.keep("a comment on a project document")
	documentAsk := decodeBody[model.Ask](t, wantStatus(t, "ask on the project document",
		sessionRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+document.ID+"/asks",
			map[string]any{"question": "Who owns the pager rotation?", "actor": sessionActor()}), http.StatusCreated))
	history.keep("an ask on a project document")
	if documentComment.IssueKey != nil || documentAsk.IssueKey != nil {
		t.Fatalf("the project document's comment and ask name issues %v and %v, want none", documentComment.IssueKey, documentAsk.IssueKey)
	}

	// A message with no issue, a session's direct message, which the table leaves out.
	direct := decodeBody[model.Message](t, wantStatus(t, "message the session with no issue",
		dispatchRequest(t, handler, http.MethodPost, "/api/v1/agents/s1/messages",
			map[string]any{"body": "The pager rotation moves to Thursday.", "delivery": "btw"}, "alice"), http.StatusCreated))
	if direct.IssueKey != nil {
		t.Fatalf("the direct message names issue %s, want none", *direct.IssueKey)
	}
	history.keep("a message with no issue")

	// A comment longer than an event carries whole, then edited, and an issue message that long.
	longBody := keywordLongBody("verifiers")
	longComment := createThreadComment(t, handler, issue.Key, map[string]any{"body": longBody}, "alice")
	history.keep("a comment longer than an event carries whole")
	requireEdit(t, "edit the long comment", editCommentAs(t, handler, longComment.ID, longBody+" The kestrel signs it off.", nil, nil))
	history.keep("the long comment's edit")
	longMessage := createIssueMessage(t, handler, issue.Key, map[string]any{"body": keywordLongBody("auditors")}, "alice")
	history.keep("an issue message longer than an event carries whole")

	// The issue message's edit, then the deletes of the first comment and of the issue message,
	// each a version of the empty body; and a second issue message longer than an event carries
	// whole, then edited, so its row no longer holds the body its event cut.
	editIssueMessage(t, handler, message.ID, "Can the rotation wait until the freeze ends on Friday?", "alice")
	history.keep("the issue message's edit")
	deleteThreadComment(t, handler, comment.ID, "alice")
	history.keep("the comment's delete")
	deleteIssueMessage(t, handler, message.ID, "alice")
	history.keep("the issue message's delete")
	editedLongMessage := createIssueMessage(t, handler, issue.Key, map[string]any{"body": keywordLongBody("kestrels")}, "alice")
	history.keep("a second issue message longer than an event carries whole")
	editIssueMessage(t, handler, editedLongMessage.ID, "The kestrels moved to the spec.", "alice")
	history.keep("the second long message's edit")

	// The reversed pair.
	pair := createThreadComment(t, handler, issue.Key, map[string]any{"body": "The canary takes the first region."}, "alice")
	history.keep("the comment the reversed pair edits")
	a, aStarted := textversionstest.BeginTransaction(t, database)
	defer func() { _ = a.Rollback(context.Background()) }()
	var aBackend int32
	if err := a.QueryRow(ctx, `select pg_backend_pid()`).Scan(&aBackend); err != nil {
		t.Fatalf("read transaction A's backend: %v", err)
	}
	edited := decodeBody[model.Comment](t, wantStatus(t, "B edits the comment",
		editCommentAs(t, handler, pair.ID, "The canary takes the first two regions.", nil, nil), http.StatusOK))
	history.keepInside("inside A's window, after B's commit", aBackend)
	const aBody = "The canary takes every region at once."
	if _, err := a.Exec(ctx, `update comments set body = $2, edited_at = now() where id = $1::uuid`, pair.ID, aBody); err != nil {
		t.Fatalf("A writes the comment's body: %v", err)
	}
	payload := model.CommentEventPayload{Comment: edited}
	payload.Body = aBody
	editedAt := aStarted.UTC().Format(time.RFC3339Nano)
	payload.EditedAt = &editedAt
	issueKey := issue.Key
	aEvent, err := deps.Events.Append(ctx, a, model.Event{
		IssueKey: &issueKey, Type: "comment.edited", Actor: model.Actor{Kind: "user", ID: "alice"}, Payload: payload,
	})
	if err != nil {
		t.Fatalf("A appends its comment.edited: %v", err)
	}
	if err := a.Commit(ctx); err != nil {
		t.Fatalf("commit transaction A: %v", err)
	}
	history.keep("after A's commit")
	requireReversedPair(t, database, pair.ID, aEvent.ID)

	if err := textversions.FillToHorizon(ctx, database, events.NewHorizon(database.Pool)); err != nil {
		t.Fatalf("fill the keyword table: %v", err)
	}
	history.keep("the end, after the fill")
	history.reversed = keywordItem{"comment", pair.ID}
	history.reversedEvent = aEvent.ID
	history.verify()
	if t.Failed() {
		return
	}

	// The replies have versions of their own, started by their own events.
	history.requireVersion("the session's reply through the delivery callback", keywordItem{"comment", callbackReply.ID},
		func(v keywordVersion) bool { return v.eventType == "comment.answered" }, "started by its comment.answered")
	history.requireVersion("a reply to the issue message", keywordItem{"message", messageReply.ID},
		func(v keywordVersion) bool { return v.eventType == "message.answered" }, "started by its message.answered")
	// The long comment's first version and the long messages' hold their whole bodies, which
	// their events cut: the comment's read from its body history, the body its edit replaced,
	// since its row has been edited since; the first message's from its row; and the second
	// message's from its body history, as its edit kept it. The comment's edit reads the row.
	history.requireVersion("a comment longer than an event carries whole", keywordItem{"comment", longComment.ID},
		func(v keywordVersion) bool { return v.truncated && v.bodyFrom == "history" }, "whole from its body history, its event's body cut")
	history.requireVersion("the long comment's edit", keywordItem{"comment", longComment.ID},
		func(v keywordVersion) bool { return v.truncated && v.bodyFrom == "row" }, "whole from its row, its event's body cut")
	history.requireVersion("an issue message longer than an event carries whole", keywordItem{"message", longMessage.ID},
		func(v keywordVersion) bool { return v.truncated && v.bodyFrom == "row" }, "whole from its row, its event's body cut")
	history.requireVersion("a second issue message longer than an event carries whole", keywordItem{"message", editedLongMessage.ID},
		func(v keywordVersion) bool { return v.truncated && v.bodyFrom == "history" }, "whole from its body history, its event's body cut")
	// The edit of the issue message and the deletes start versions of their own: the deletes'
	// of the empty body, from their events.
	history.requireVersion("the issue message's edit", keywordItem{"message", message.ID},
		func(v keywordVersion) bool { return v.eventType == "message.edited" }, "started by its message.edited")
	history.requireVersion("the comment's delete", keywordItem{"comment", comment.ID},
		func(v keywordVersion) bool {
			return v.eventType == "comment.deleted" && v.body == "" && v.bodyFrom == "event"
		},
		"of the empty body, started by its comment.deleted")
	history.requireVersion("the issue message's delete", keywordItem{"message", message.ID},
		func(v keywordVersion) bool {
			return v.eventType == "message.deleted" && v.body == "" && v.bodyFrom == "event"
		},
		"of the empty body, started by its message.deleted")
	// The changes that change no text start no version.
	if rows := textversionstest.RowsOf(t, database, unchanging...); rows != 0 {
		t.Errorf("the status-only issue.updated and the comment.resolved (events %v) have %d rows, want none", unchanging, rows)
	}
}

// TestTheKeywordFillWritesWhileTheServerAnswers runs the fill as a serving process runs it
// (textversions.Run, its process serving) beside the handler of a server whose log holds 2,000
// earlier events, and once the fill has begun catching them up, runs rounds of requests that write
// issues, comments, asks and messages and read them, until the fill has caught up. Once a batch of
// the fill has committed, each later batch, of the fill or of its spec vector pass, waits at its
// first statement until a round runs (keywordBatchTurns). A second server, with the same log and no
// fill, answers the same rounds: each request answers alike, status and body, but for the ids and
// times each server draws. At the end every event has its rows: each earlier event the rows it
// starts, and the table, swept to its end (textversions.SweepToEnd) whatever the live pass had
// reached when the fill stopped, is the one a fill run on the quiet database from no row, swept to
// its end too, writes.
func TestTheKeywordFillWritesWhileTheServerAnswers(t *testing.T) {
	t.Parallel()
	filled, quiet := newKeywordServer(t, nil), newKeywordServer(t, nil)
	backlog := seedKeywordBacklog(t, filled.database, filled.deps.Events, 2000)
	seedKeywordBacklog(t, quiet.database, quiet.deps.Events, 2000)
	last := backlog[len(backlog)-1].ID

	turns := newKeywordBatchTurns()
	fill := runKeywordFill(t, filled, reserveKeywordFillLeases(t, storetest.Traced(t, filled.database.Pool, turns, nil)))
	keywordAwaitLineFrom(t, fill, 0, keywordBatchLine)
	if cursor := textversionstest.Cursor(t, filled.database); cursor >= last {
		t.Fatalf("the fill's first batch took the cursor to %d, the backlog's last event %d: nothing is left to catch up beside the requests", cursor, last)
	}
	// Once a batch has committed, each later batch waits at its first statement until a round runs,
	// so every later batch runs while the server answers, however long it or its rest takes, and
	// only the batches that ran while a round ran count. A round runs only while a batch waits, so a
	// fill that stops writing fails at the cursor's wait.
	var rounds [][]keywordAnswer
	testwait.Until(t, fmt.Sprintf("the keyword fill's cursor to reach the backlog's last event %d while rounds of requests run", last), func() (int64, bool) {
		cursor := textversionstest.Cursor(t, filled.database)
		if cursor >= last {
			return cursor, true
		}
		if !turns.waiting() {
			fill.Wake()
			return cursor, false
		}
		turns.during(func() { rounds = append(rounds, keywordRound(t, filled, len(rounds)+1, fill.Wake)) })
		cursor = textversionstest.Cursor(t, filled.database)
		return cursor, cursor >= last
	})
	turns.open()
	if batches := turns.overlapping(); batches < 2 {
		t.Fatalf("the fill wrote %d batches while %d rounds of requests ran, want at least two", batches, len(rounds))
	}

	for index, filledAnswers := range rounds {
		quietAnswers := keywordRound(t, quiet, index+1, func() {})
		for n := range max(len(filledAnswers), len(quietAnswers)) {
			if n >= len(filledAnswers) || n >= len(quietAnswers) {
				t.Errorf("round %d: the server with the fill answered %d requests, the one without %d", index+1, len(filledAnswers), len(quietAnswers))
				break
			}
			got, want := filledAnswers[n], quietAnswers[n]
			if got != want {
				at := keywordFirstDifference(got.body, want.body)
				t.Errorf("round %d, %s: with the fill it answered %d, from byte %d of its body %.300s\nwith no fill %s answered %d, from byte %d %.300s",
					index+1, got.request, got.status, at, got.body[at:], want.request, want.status, at, want.body[at:])
			}
		}
	}

	// Every event has its rows.
	newest := lastEventID(t, filled.database)
	keywordAwaitCursor(t, filled.database, newest, fill.Wake)
	fill.Stop(t)
	textversionstest.RequireRowsOf(t, filled.database, backlog)
	if _, err := textversions.SweepToEnd(t.Context(), filled.database); err != nil {
		t.Fatalf("sweep the keyword table the fill beside the requests wrote: %v", err)
	}
	written := keywordTableRows(t, filled.database, newest)
	for _, statement := range []string{
		`delete from search_text_versions_spec`,
		`delete from search_text_versions`,
		`delete from search_text_versions_fill`,
	} {
		if _, err := filled.database.Pool.Exec(t.Context(), statement); err != nil {
			t.Fatalf("empty the keyword table, its marks and its cursor (%s): %v", statement, err)
		}
	}
	if err := textversions.FillToHorizon(t.Context(), filled.database, events.NewHorizon(filled.database.Pool)); err != nil {
		t.Fatalf("fill the keyword table again on the quiet database: %v", err)
	}
	if _, err := textversions.SweepToEnd(t.Context(), filled.database); err != nil {
		t.Fatalf("sweep the keyword table filled again from no row: %v", err)
	}
	again := keywordTableRows(t, filled.database, newest)
	if len(written) != len(again) {
		t.Errorf("the fill beside the requests wrote %d rows for events up to %d; a fill from no row writes %d", len(written), newest, len(again))
	}
	for index := range min(len(written), len(again)) {
		if written[index] != again[index] {
			t.Fatalf("row %d: the fill beside the requests wrote\n%.600s\na fill from no row writes\n%.600s", index, written[index], again[index])
		}
	}
}

// TestTheKeywordFillPausesWhileTheAnswersReadIsSlow runs the fill as a serving process runs it,
// on the server's own sessionanswers.Latency, while it catches up a backlog of more than one
// batch, on one fake clock that the Latency times the answers reads on and the fill runs on
// (textversions.Config.Clock), as a serving process runs both on the wall clock. The fill's first
// batch is held at its first statement, after it asked its pause while no read had run
// (keywordBatchGate). Meanwhile a transaction locks message_deliveries, which the answers read
// reads, so an answers read through the handler waits, and the fake moves past 800 ms: the read in
// flight is slow. The batch then goes on and writes, and the fill's next line is its pause, with
// most of the backlog still to write. For the 20 asks of the pause the lock then holds, while
// events are written, the fill asks again at each and the cursor does not move. Once the lock is
// released the held read ends, a slow read, and reads go on, each fast; at each ask in the 10 s
// after the held read ended the fill still asks again and the cursor still stands; at its first
// ask 10 s after it the fill says it continues, the cursor moves, and every event, those written
// under the lock included, gets its rows. The test moves the fake to each moment the fill armed a
// timer for, and through each renewal of the fill's hold before its loss deadline
// (keywordFillClock).
func TestTheKeywordFillPausesWhileTheAnswersReadIsSlow(t *testing.T) {
	t.Parallel()
	fake := clocktest.New(time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC))
	server := newKeywordServer(t, fake)
	// More than one batch of the fill (textversions' batchEvents, 500), so the first batch is full
	// and the next batch of the same pass asks the pause.
	backlog := seedKeywordBacklog(t, server.database, server.deps.Events, 600)
	last := backlog[len(backlog)-1].ID
	issue := createInteractionIssue(t, server.handler, "TEST", "Rotate the signing keys", "# Rotation\n")
	keywordRecordCursorWrites(t, server.database)
	const answers = "/api/v1/agents/" + answersSession + "/answers"

	// The fill takes its hold at the fake's start, asks its pause, which no read makes slow, and
	// begins its first batch, which the gate holds at its first statement.
	gate := newKeywordBatchGate(t)
	fill := runKeywordFill(t, server, reserveKeywordFillLeases(t, storetest.Traced(t, server.database.Pool, gate, nil)))
	t.Cleanup(gate.release)
	testwait.Receive(t, "the keyword fill's first batch to send its first statement", gate.reached)
	pause := newKeywordFillClock(t, fake)
	wrote := len(fill.Lines(t, ""))

	holder, _ := textversionstest.BeginTransaction(t, server.database)
	defer func() { _ = holder.Rollback(context.Background()) }()
	if _, err := holder.Exec(t.Context(), `lock table message_deliveries in access exclusive mode`); err != nil {
		t.Fatalf("lock message_deliveries: %v", err)
	}
	held := make(chan *httptest.ResponseRecorder, 1)
	go func() { held <- dispatchRequest(t, server.handler, http.MethodGet, answers, nil, "alice") }()
	testwait.Until(t, "the answers read to wait on message_deliveries", func() (int, bool) {
		queued, err := storetest.LockWaiters(t.Context(), holder)
		if err != nil {
			t.Fatal(err)
		}
		return queued, queued >= 1
	})
	// The read began (sessionanswers.Latency.Begin) before it waits on the lock, so once the fake
	// is past SlowRead from its start it is a slow read in flight. No timer is due by then.
	pause.moveTo(t, fake.Now().Add(sessionanswers.SlowRead+time.Millisecond))
	if !server.latency.Slow(fake.Now()) {
		t.Fatalf("the answers read held by the lock is not slow at %s, %v after it began", fake.Now(), sessionanswers.SlowRead+time.Millisecond)
	}
	gate.release()

	// The batch held at the gate asked its pause while the reads were fast, so it writes. Its rest,
	// as long as it ran on the fake, holds the next batch, whose pause the fill asks at the rest's
	// end: the read is slow then, so the fill's next line is its pause.
	if first := keywordLineAt(t, fill, wrote); !strings.HasPrefix(first, keywordBatchLine) {
		t.Fatalf("the batch held at its first statement as the answers read turned slow logged %q, not its batch line:\n%s", first, fill.Log())
	}
	pause.moveTo(t, pause.next(t, "the keyword fill's rest after the batch in flight as the answers read turned slow"))
	switch next := keywordLineAt(t, fill, wrote+1); {
	case strings.HasPrefix(next, keywordBatchLine):
		t.Fatalf("after the answers read turned slow, the fill wrote the batch in flight and then another, %q, without pausing:\n%s", next, fill.Log())
	case !strings.HasPrefix(next, keywordPausedLine):
		t.Fatalf("after the batch in flight as the answers read turned slow, the fill logged %q, not its pause:\n%s", next, fill.Log())
	}
	pausedAt := wrote + 1
	batchesBeforePause := keywordCountLines(fill.Lines(t, "")[:pausedAt], keywordBatchLine)
	// The fill writes nothing while paused, so every write of the cursor recorded so far is
	// committed, the in-flight batch's last.
	var pauseMark int64
	if before := keywordCursorWritesAfter(t, server.database, 0); len(before) > 0 {
		pauseMark = before[len(before)-1].id
	}
	paused := textversionstest.Cursor(t, server.database)
	if paused >= last {
		t.Fatalf("the fill paused with its cursor at %d, the backlog's last event %d: it was not catching up", paused, last)
	}
	// requirePaused fails the test unless the fill has written nothing since it paused: its cursor
	// stands, no write of it is recorded (keywordRecordCursorWrites) and it logged no batch. It is
	// called once the fill has armed its next timer after an ask, and a batch run at that ask
	// commits before the fill arms another timer, so it sees what the ask let run.
	requirePaused := func(when string) {
		t.Helper()
		if cursor := textversionstest.Cursor(t, server.database); cursor != paused {
			t.Fatalf("the cursor moved from %d to %d %s:\n%s", paused, cursor, when, fill.Log())
		}
		if after := keywordCursorWritesAfter(t, server.database, pauseMark); len(after) > 0 {
			t.Fatalf("the fill wrote its cursor to event %d %s:\n%s", after[0].event, when, fill.Log())
		}
		if batches := len(fill.Lines(t, keywordBatchLine)); batches != batchesBeforePause {
			t.Fatalf("the fill logged %d batches %s, want none:\n%s", batches-batchesBeforePause, when, fill.Log())
		}
	}

	// The lock holds for 20 asks of the pause while events are written: a comment each two asks,
	// the fill woken after each. At each ask the held read is still slow, so the fill asks again,
	// and the cursor stands.
	writes := 0
	ask := pause.next(t, "the paused fill's first ask again")
	for step := 1; step <= 20; step++ {
		if step%2 == 1 {
			writes++
			keywordWriteUnderLock(t, server, issue.Key, writes)
			fill.Wake()
		}
		pause.moveTo(t, ask)
		ask = pause.next(t, fmt.Sprintf("the paused fill to ask again after its ask %d, while the answers read is held", step))
		requirePaused(fmt.Sprintf("at its ask %d while the answers read was held by the lock", step))
	}
	if err := holder.Rollback(t.Context()); err != nil {
		t.Fatalf("release message_deliveries: %v", err)
	}
	if response := testwait.Receive(t, "the held answers read to answer once the lock is released", held); response.Code != http.StatusOK {
		t.Fatalf("the held answers read answered %d: %s", response.Code, response.Body.String())
	}
	// The held read ended before its answer came, with the fake standing at the 20th ask: a slow
	// end, at that moment.
	ended := fake.Now()
	continuing := ended.Add(sessionanswers.SlowWithin)

	// At each ask inside the SlowWithin after the held read ended, the fill asks again and the
	// cursor stands, while reads go on, as agents' reads do: each is fast on the standing fake, so
	// no fast read ends the pause or lengthens it.
	for ask.Before(continuing) {
		if response := dispatchRequest(t, server.handler, http.MethodGet, answers, nil, "alice"); response.Code != http.StatusOK {
			t.Fatalf("an answers read after the release answered %d: %s", response.Code, response.Body.String())
		}
		pause.moveTo(t, ask)
		since := ask.Sub(ended)
		ask = pause.next(t, fmt.Sprintf("the paused fill to ask again after its ask %v after the held read ended", since))
		requirePaused(fmt.Sprintf("at its ask %v after the held read ended, inside the %v after it", since, sessionanswers.SlowWithin))
	}

	// At its first ask SlowWithin or more after the held read ended the fill continues: the cursor
	// moves, and every event gets its rows. Every write of the cursor after the pause is recorded
	// after that ask, since none was recorded at any ask before it.
	pause.moveTo(t, ask)
	keywordAwaitLineFrom(t, fill, pausedAt, keywordContinuesLine)
	testwait.Until(t, fmt.Sprintf("the cursor to move from %d once the fill says it continues", paused), func() (int64, bool) {
		cursor := textversionstest.Cursor(t, server.database)
		return cursor, cursor != paused
	})
	newest := lastEventID(t, server.database)
	keywordAwaitCursor(t, server.database, newest, fill.Wake)
	if after := keywordCursorWritesAfter(t, server.database, pauseMark); len(after) == 0 {
		t.Fatalf("no write of the keyword fill's cursor was recorded after its pause, though the cursor moved from %d to %d", paused, newest)
	}
	textversionstest.RequireRowsOf(t, server.database, backlog)
	var underLock int
	if err := server.database.Pool.QueryRow(t.Context(), `
		select count(distinct e.id) from events e join search_text_versions v on v.event_id = e.id
		 where e.type = 'comment.created' and e.issue_key = $1`, issue.Key).Scan(&underLock); err != nil {
		t.Fatalf("count the rows of the comments written under the lock: %v", err)
	}
	if underLock != writes {
		t.Fatalf("%d of the %d comments written under the lock have rows", underLock, writes)
	}
}

// requireReversedPair fails unless the comment's two edits are the reversed pair: transaction A's
// event, aEvent, has the later seq and the earlier created_at than B's.
func requireReversedPair(t *testing.T, database *store.Store, comment string, aEvent int64) {
	t.Helper()
	var bEvent int64
	var aSeq, bSeq int32
	var aAt, bAt time.Time
	if err := database.Pool.QueryRow(t.Context(), `
		select b.id, b.seq, b.created_at, a.seq, a.created_at
		  from events a, events b
		 where a.id = $2 and b.type = 'comment.edited' and b.payload->>'id' = $1 and b.id <> a.id`,
		comment, aEvent).Scan(&bEvent, &bSeq, &bAt, &aSeq, &aAt); err != nil {
		t.Fatalf("read the reversed pair's two edits: %v", err)
	}
	if aSeq <= bSeq || !aAt.Before(bAt) {
		t.Fatalf("A's event %d has seq %d and created_at %s, B's event %d seq %d and created_at %s: not a reversed pair",
			aEvent, aSeq, aAt.Format(time.RFC3339Nano), bEvent, bSeq, bAt.Format(time.RFC3339Nano))
	}
}

// keywordLongBody is a body of three paragraphs of about 11,000 UTF-16 units each, each naming
// word: longer than the 32,000 units an event carries whole (model.EventBody), each paragraph one
// block inside the block bound.
func keywordLongBody(word string) string {
	paragraphs := make([]string, 3)
	for index := range paragraphs {
		sentence := fmt.Sprintf("The %s read paragraph %d of the rotation plan before the audit. ", word, index+1)
		paragraphs[index] = strings.TrimSpace(strings.Repeat(sentence, 11000/len(sentence)+1))
	}
	return strings.Join(paragraphs, "\n\n")
}

// keywordLatestEvent is the id of issue's latest event of eventType.
func keywordLatestEvent(t *testing.T, database *store.Store, eventType, issue string) int64 {
	t.Helper()
	var id int64
	if err := database.Pool.QueryRow(t.Context(),
		`select id from events where type = $1 and issue_key = $2 order by id desc limit 1`, eventType, issue).Scan(&id); err != nil {
		t.Fatalf("read %s's latest %s: %v", issue, eventType, err)
	}
	return id
}

// keywordServer is the package's test server with its answers reads timed into latency
// (Deps.AnswersLatency), as a serving process's are, for a fill that pauses on them.
type keywordServer struct {
	handler  http.Handler
	database *store.Store
	deps     Deps
	served   *server
	latency  *sessionanswers.Latency
	// fillClock is the clock latency times the answers reads on, which a fill beside the server
	// runs on too (textversions.Config.Clock), so its pause reads them on the clock they were
	// timed on: a fake the test moves, or nil, the wall clock for both, as in a serving process.
	fillClock clock.Clock
}

// newKeywordServer stands up a keywordServer on a database of its own, its answers reads timed on
// fake and a fill beside it run on fake, or both on the wall clock when fake is nil. The server's
// own timers run on the wall clock either way (Deps.Clock unset).
func newKeywordServer(t *testing.T, fake *clocktest.Fake) keywordServer {
	t.Helper()
	_, database, deps := newTestServer(t, testServerOptions{})
	now, fillClock := time.Now, clock.Clock(nil)
	if fake != nil {
		now, fillClock = fake.Now, fake
	}
	latency := sessionanswers.NewLatency(now)
	deps.AnswersLatency = latency
	mux := http.NewServeMux()
	served := register(mux, t.Context(), deps)
	t.Cleanup(func() { waitBackgroundOf(t, served) })
	return keywordServer{handler: mux, database: database, deps: deps, served: served, latency: latency, fillClock: fillClock}
}

// reserveKeywordFillLeases reserves the keyword fill's connections of pool's lease pool, as the
// server reserves them (textversions.ReserveLeases), and answers the pool.
func reserveKeywordFillLeases(t *testing.T, pool *store.Pool) *pgxpool.Pool {
	t.Helper()
	callers, err := pool.Leases()
	if err != nil {
		t.Fatalf("open the lease pool: %v", err)
	}
	leases, err := textversions.ReserveLeases(callers)
	if err != nil {
		t.Fatalf("reserve the keyword fill's leases: %v", err)
	}
	return leases
}

// runKeywordFill runs the fill as a serving process runs it (textversions.Run, through
// textversionstest.StartFill) beside server, until the test stops it or ends: on leases, the pool
// reserveKeywordFillLeases reserved as the server reserves it, its process serving, its answers
// reads the server's and its clock the one they are timed on.
func runKeywordFill(t *testing.T, server keywordServer, leases *pgxpool.Pool) *textversionstest.Fill {
	t.Helper()
	serving := make(chan struct{})
	close(serving)
	config := textversions.Config{
		Leases:  leases,
		Horizon: events.NewHorizon(server.database.Pool),
		Latency: server.latency,
		Serving: serving,
		Clock:   server.fillClock,
	}
	return textversionstest.StartFill(t, func(ctx context.Context, wake <-chan struct{}, logger *slog.Logger) error {
		config.Events, config.Logger = wake, logger
		return textversions.Run(ctx, config)
	})
}

// The lines of the fill the tests read: a batch's (filler.record) and the pause's two
// (textversions' pausedMessage and continuesMessage), by the start each one's message has.
const (
	keywordBatchLine     = "dispatch: the keyword fill wrote a batch"
	keywordPausedLine    = "dispatch: the keyword fill paused:"
	keywordContinuesLine = "dispatch: the keyword fill continues:"
)

// keywordBatchFirstStatement is how the first statement each batch of the keyword fill sends after
// its BEGIN begins: textversions' batchBoundsQuery, which sets the batch's lock, idle and statement
// timeouts, and so does the bounds statement of each batch of the fill's spec vector pass
// (sweepBoundsQuery). keywordBatchGate matches this text of an unexported constant of
// textversions, so a change of that statement leaves the gate shut and fails the test at the wait
// for it, which names the batch's first statement.
const keywordBatchFirstStatement = "select set_config('lock_timeout'"

// keywordBatchGate is a tracer (storetest.Traced) that holds the first batch of the keyword fill
// on the pool it traces at that batch's first statement (keywordBatchFirstStatement): it closes
// reached, and waits until release opens it or the batch's context ends. The batch has asked its
// pause before it began, and holds no lock and has set no timeout yet. Every other statement
// passes.
type keywordBatchGate struct {
	held    atomic.Bool
	reached chan struct{}
	open    <-chan struct{}
	// release opens the gate (heldUntilReleased, whose release the test's cleanup runs too).
	// Calling it again does nothing.
	release func()
}

// newKeywordBatchGate is a keywordBatchGate that holds the first batch it sees.
func newKeywordBatchGate(t *testing.T) *keywordBatchGate {
	t.Helper()
	open, release := heldUntilReleased(t)
	return &keywordBatchGate{reached: make(chan struct{}), open: open, release: release}
}

func (g *keywordBatchGate) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.HasPrefix(data.SQL, keywordBatchFirstStatement) && g.held.CompareAndSwap(false, true) {
		close(g.reached)
		select {
		case <-g.open:
		case <-ctx.Done():
		}
	}
	return ctx
}

func (g *keywordBatchGate) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// keywordBatchTurns is a tracer (storetest.Traced) that lets the batches of the keyword fill on
// the pool it traces go at their first statement (keywordBatchFirstStatement) in turn: each at once
// until one has committed, so the fill's retry of a batch that rolls back before then goes as soon
// as the fill sends it, and each later one while a round runs (during) or once open has run. Until
// then it holds the batch, which has run only its BEGIN: it holds no lock and has set no timeout
// yet. A batch whose context ends stops waiting. It records each round's span and, for each batch
// it let go that committed, the span from the moment it let it go to the end of the COMMIT on its
// connection; a batch that rolled back or whose statement failed is dropped. Every other statement
// passes, the transactions of the fill's hold on the same pool among them.
type keywordBatchTurns struct {
	mu              sync.Mutex
	running, opened bool
	// held is how many batches wait at their first statement for turn to close, which during and
	// open do, each making the next turn.
	held int
	turn chan struct{}
	// inFlight is when each batch let go and not yet ended was let go, by its connection.
	inFlight        map[*pgx.Conn]time.Time
	batches, rounds []keywordSpan
}

// keywordSpan is when a batch or a round of keywordBatchTurns began and ended.
type keywordSpan struct{ from, to time.Time }

// newKeywordBatchTurns is a keywordBatchTurns that lets batches go at once until one has committed.
func newKeywordBatchTurns() *keywordBatchTurns {
	return &keywordBatchTurns{turn: make(chan struct{}), inFlight: map[*pgx.Conn]time.Time{}}
}

func (k *keywordBatchTurns) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if !strings.HasPrefix(data.SQL, keywordBatchFirstStatement) {
		return ctx
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	for len(k.batches) > 0 && !k.running && !k.opened {
		turn := k.turn
		k.held++
		k.mu.Unlock()
		select {
		case <-turn:
		case <-ctx.Done():
		}
		k.mu.Lock()
		k.held--
		if ctx.Err() != nil {
			return ctx
		}
	}
	k.inFlight[conn] = time.Now()
	return ctx
}

func (k *keywordBatchTurns) TraceQueryEnd(_ context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	k.mu.Lock()
	defer k.mu.Unlock()
	from, ok := k.inFlight[conn]
	if !ok {
		return
	}
	switch tag := data.CommandTag.String(); {
	case data.Err == nil && tag == "COMMIT":
		k.batches = append(k.batches, keywordSpan{from: from, to: time.Now()})
		delete(k.inFlight, conn)
	case data.Err != nil || tag == "ROLLBACK":
		delete(k.inFlight, conn)
	}
}

// waiting is whether a batch is held at its first statement now.
func (k *keywordBatchTurns) waiting() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.held > 0
}

// during runs round and lets go every batch that waits or reaches its first statement meanwhile.
func (k *keywordBatchTurns) during(round func()) {
	k.mu.Lock()
	k.running = true
	k.rounds = append(k.rounds, keywordSpan{from: time.Now()})
	close(k.turn)
	k.turn = make(chan struct{})
	k.mu.Unlock()
	defer func() {
		k.mu.Lock()
		defer k.mu.Unlock()
		k.running = false
		k.rounds[len(k.rounds)-1].to = time.Now()
	}()
	round()
}

// open lets every batch go at once from now on.
func (k *keywordBatchTurns) open() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.opened = true
	close(k.turn)
	k.turn = make(chan struct{})
}

// overlapping is how many of the recorded batches overlap a round's span.
func (k *keywordBatchTurns) overlapping() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	count := 0
	for _, b := range k.batches {
		if slices.ContainsFunc(k.rounds, func(r keywordSpan) bool { return !b.from.After(r.to) && !b.to.Before(r.from) }) {
			count++
		}
	}
	return count
}

// keywordFillClock moves the fake clock a keyword fill runs on (textversions.Config.Clock) to the
// moments the fill armed its timers for, as time passing does, and keeps the fill's hold live
// across each move, since the hold's renewals and its loss deadline run on that clock too
// (duty.HoldOptions.Clock). It never moves the fake to the hold's loss deadline, and a move that
// reaches the hold's next renewal waits until that renewal is confirmed, which moves the loss
// deadline on, before the test goes on. The hold's renewal interval and the span from a renewal to
// the loss deadline it sets are read from the two timers the hold arms as it is taken, so the test
// repeats none of textversions' hold options.
type keywordFillClock struct {
	fake *clocktest.Fake
	// renew is the hold's renewal interval and lossSpan the span from the moment a renewal took
	// its tick to the loss deadline it sets (duty.HoldOptions Renew, and TTL less Margin); renewal
	// is the hold's next renewal tick, and loss its loss deadline.
	renew, lossSpan time.Duration
	renewal, loss   time.Time
}

// newKeywordFillClock is the keywordFillClock of a fill on fake that took its hold at the fake's
// present, which has not moved since, and has armed no timer of its own: a fill whose first batch
// keywordBatchGate holds. It waits for the hold's two timers, its first renewal tick and its loss
// deadline, and fails the test when the fake holds any other.
func newKeywordFillClock(t *testing.T, fake *clocktest.Fake) *keywordFillClock {
	t.Helper()
	took := fake.Now()
	armed := fake.AwaitArmed(t, "the keyword fill's hold to arm its first renewal and its loss deadline", 2)
	if len(armed) != 2 {
		t.Fatalf("with its first batch held at its first statement, the keyword fill has armed %v on the fake clock, which stands at %s; want its hold's first renewal and loss deadline alone", armed, took)
	}
	return &keywordFillClock{fake: fake, renew: armed[0].Sub(took), lossSpan: armed[1].Sub(took), renewal: armed[0], loss: armed[1]}
}

// next waits until the fill has armed a timer of its own beside its hold's two, and answers its
// deadline. The fill's goroutine arms one timer at a time: its pause's next ask, its rest after a
// batch, or its wait for the next pass. what names the timer the test waits for; a fake that holds
// any timer but these three fails the test.
func (c *keywordFillClock) next(t *testing.T, what string) time.Time {
	t.Helper()
	armed := c.fake.AwaitArmed(t, what, 3)
	own := slices.Clone(armed)
	for _, hold := range []time.Time{c.renewal, c.loss} {
		if at := slices.IndexFunc(own, hold.Equal); at >= 0 {
			own = slices.Delete(own, at, at+1)
		}
	}
	if len(armed) != 3 || len(own) != 1 {
		t.Fatalf("%s: the fake clock holds %v; want the hold's renewal at %s, its loss deadline at %s and one timer of the fill's",
			what, armed, c.renewal.Format(time.RFC3339Nano), c.loss.Format(time.RFC3339Nano))
	}
	return own[0]
}

// moveTo moves the fake to at without reaching an unconfirmed loss deadline.
// Stop at each renewal tick and wait for confirmation before moving farther.
// The renewal reads the fake when it takes the tick, which fixes its loss deadline
// at lossSpan after that tick, regardless of how far the test intends to move.
func (c *keywordFillClock) moveTo(t *testing.T, at time.Time) {
	t.Helper()
	if !at.Before(c.loss) {
		t.Fatalf("moving the fake clock to %s would reach the keyword fill's hold's loss deadline %s, which no renewal moved",
			at.Format(time.RFC3339Nano), c.loss.Format(time.RFC3339Nano))
	}
	for !at.Before(c.renewal) {
		c.fake.Set(c.renewal)
		c.loss = c.renewal.Add(c.lossSpan)
		c.fake.AwaitArmedAt(t, "the keyword fill's hold to confirm its renewal and move its loss deadline", c.loss)
		c.renewal = c.renewal.Add(c.renew)
		c.fake.AwaitArmedAt(t, "the keyword fill's hold to arm its next renewal", c.renewal)
	}
	c.fake.Set(at)
}

// keywordLineAt waits for fill to have logged its line index, and answers that line's message.
// Its one bound is the test binary's deadline (testwait.Until).
func keywordLineAt(t *testing.T, fill *textversionstest.Fill, index int) string {
	t.Helper()
	return testwait.Until(t, fmt.Sprintf("the keyword fill to log its line %d", index+1), func() (string, bool) {
		lines := fill.Lines(t, "")
		if len(lines) > index {
			return lines[index], true
		}
		return fmt.Sprintf("%d lines:\n%s", len(lines), fill.Log()), false
	})
}

// keywordAwaitLineFrom waits for fill to log, at its line from or later, a line whose message
// starts with prefix, and answers that line's index among all its lines. Its one bound is the
// test binary's deadline (testwait.Until).
func keywordAwaitLineFrom(t *testing.T, fill *textversionstest.Fill, from int, prefix string) int {
	t.Helper()
	return testwait.Until(t, fmt.Sprintf("the keyword fill to log a %q line", prefix), func() (int, bool) {
		lines := fill.Lines(t, "")
		for index := from; index < len(lines); index++ {
			if strings.HasPrefix(lines[index], prefix) {
				return index, true
			}
		}
		return len(lines), false
	})
}

// keywordRecordCursorWrites gives database, the row's own, a table and a trigger of this test's
// alone, which no product code reads: each insert or update of the keyword fill's cursor row adds
// a row to keyword_pause_cursor_writes with the event the cursor names, in the transaction that
// wrote it, so the record holds every committed write of the cursor, in the order they were made,
// even one that leaves the cursor where it stood. A batch begins that transaction after it asked
// the pause (textversions' batchesTo and filler.batch), so a write the test finds recorded was let
// through by an ask made before it looked, whatever the fill logged.
func keywordRecordCursorWrites(t *testing.T, database *store.Store) {
	t.Helper()
	if _, err := database.Pool.Exec(t.Context(), `
		create table keyword_pause_cursor_writes (
			id bigint generated always as identity primary key,
			event_id bigint not null
		);
		create function keyword_pause_cursor_write() returns trigger language plpgsql as $$
		begin
			insert into keyword_pause_cursor_writes (event_id) values (new.event_id);
			return new;
		end
		$$;
		create trigger keyword_pause_cursor_write after insert or update on search_text_versions_fill
			for each row execute function keyword_pause_cursor_write();
	`); err != nil {
		t.Fatalf("record the writes of the keyword fill's cursor: %v", err)
	}
}

// keywordCursorWrite is one write of the keyword fill's cursor keywordRecordCursorWrites recorded:
// its id and the event the cursor named after it.
type keywordCursorWrite struct {
	id    int64
	event int64
}

// keywordCursorWritesAfter is every committed write of the keyword fill's cursor recorded with an
// id above after, in id order.
func keywordCursorWritesAfter(t *testing.T, database *store.Store, after int64) []keywordCursorWrite {
	t.Helper()
	rows, err := database.Pool.Query(t.Context(),
		`select id, event_id from keyword_pause_cursor_writes where id > $1 order by id`, after)
	if err != nil {
		t.Fatalf("read the writes of the keyword fill's cursor: %v", err)
	}
	writes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (keywordCursorWrite, error) {
		var write keywordCursorWrite
		err := row.Scan(&write.id, &write.event)
		return write, err
	})
	if err != nil {
		t.Fatalf("read the writes of the keyword fill's cursor: %v", err)
	}
	return writes
}

// keywordCountLines is how many of lines start with prefix.
func keywordCountLines(lines []string, prefix string) int {
	count := 0
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			count++
		}
	}
	return count
}

// keywordAwaitCursor waits, through the shared wait, until the fill's cursor reaches id, waking the
// fill at each ask that finds it behind.
func keywordAwaitCursor(t *testing.T, database *store.Store, id int64, wake func()) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("the fill's cursor to reach event %d", id), func() (int64, bool) {
		cursor := textversionstest.Cursor(t, database)
		if cursor >= id {
			return cursor, true
		}
		wake()
		return cursor, false
	})
}

// seedKeywordBacklog writes project ACME (textversionstest.SeedProject) and its issues ACME-1
// onwards (textversionstest.WriteIssue) until the log holds n events or more, and answers each
// event with the versions it starts.
func seedKeywordBacklog(t *testing.T, database *store.Store, broker *events.Broker, n int) []textversionstest.Written {
	t.Helper()
	textversionstest.SeedProject(t, database)
	var seeded []textversionstest.Written
	for number := 1; len(seeded) < n; number++ {
		seeded = append(seeded, textversionstest.WriteIssue(t, database, broker, number)...)
	}
	return seeded
}

// keywordTableRows is every row of the keyword table of an event at or below upTo, each as one
// line, in key order.
func keywordTableRows(t *testing.T, database *store.Store, upTo int64) []string {
	t.Helper()
	rows, err := database.Pool.Query(t.Context(), `
		select concat_ws(' | ', kind, id, issue_key, project_key, event_id, event_seq, started_at, body_from,
		                 spec_artifact_id, spec_version, md5(body), search::text)
		  from search_text_versions
		 where event_id <= $1
		 order by kind, id, event_seq`, upTo)
	if err != nil {
		t.Fatalf("read the keyword table: %v", err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("read the keyword table: %v", err)
	}
	return lines
}

// keywordAnswer is one request of a round and how it was answered: its status, and its body with
// the ids and times a server draws masked (keywordMasked).
type keywordAnswer struct {
	request string
	status  int
	body    string
}

// keywordRound is one round of requests a client makes, in a project of its own so the near-copy
// gate compares its issue with nothing: it writes the project, an issue, a comment and its edit, an
// ask and its answer and a message, reads each, reads an issue of the backlog, and searches for the
// word only the comment's edit wrote, whose one result ranks in no tie the servers' ids would break.
// After each write it wakes the fill and waits out the write's background work
// (awaitBackgroundWrites), so the next request reads what any server would.
func keywordRound(t *testing.T, server keywordServer, round int, wake func()) []keywordAnswer {
	t.Helper()
	var answers []keywordAnswer
	project := fmt.Sprintf("LOAD%d", round)
	answer := func(request string, response *httptest.ResponseRecorder, wrote bool) *httptest.ResponseRecorder {
		t.Helper()
		answers = append(answers, keywordAnswer{request: request, status: response.Code, body: keywordMasked(response.Body.String())})
		if wrote {
			wake()
			awaitBackgroundWrites(t, server.served)
		}
		return response
	}
	h := server.handler
	answer("POST /api/v1/projects", dispatchRequest(t, h, http.MethodPost, "/api/v1/projects",
		map[string]string{"key": project, "name": "Load " + project}, "alice"), true)
	created := wantStatus(t, "create the round's issue", answer("POST /api/v1/issues", dispatchRequest(t, h, http.MethodPost,
		"/api/v1/issues", map[string]string{
			"project": project, "title": fmt.Sprintf("Rotate the signing keys of round %d", round),
			"spec": fmt.Sprintf("# Round %d\n\nThe verifiers read the old key until the audit.\n", round),
		}, "alice"), true), http.StatusCreated)
	issue := decodeBody[struct {
		Key string `json:"key"`
	}](t, created).Key
	answer("GET /api/v1/issues/{key}", dispatchRequest(t, h, http.MethodGet, "/api/v1/issues/"+issue, nil, "alice"), false)

	comment := decodeBody[model.Comment](t, wantStatus(t, "comment on the round's issue", answer("POST /api/v1/issues/{key}/comments",
		dispatchRequest(t, h, http.MethodPost, "/api/v1/issues/"+issue+"/comments",
			map[string]any{"body": fmt.Sprintf("Round %d: the verifiers read the old key until Monday.", round)}, "alice"), true), http.StatusCreated))
	answer("PATCH /api/v1/comments/{id}", dispatchRequest(t, h, http.MethodPatch, "/api/v1/comments/"+comment.ID,
		map[string]any{"body": fmt.Sprintf("Round %d: the verifiers read the old key until Tuesday.", round)}, "alice"), true)
	answer("GET /api/v1/comments/{id}", dispatchRequest(t, h, http.MethodGet, "/api/v1/comments/"+comment.ID, nil, "alice"), false)

	ask := decodeBody[model.Ask](t, wantStatus(t, "ask on the round's issue", answer("POST /api/v1/issues/{key}/asks",
		sessionRequest(t, h, http.MethodPost, "/api/v1/issues/"+issue+"/asks", map[string]any{
			"question": fmt.Sprintf("Rotate round %d's keys now?", round),
			"options":  []map[string]string{{"label": "Rotate now"}, {"label": "Wait a week"}},
			"actor":    sessionActor(),
		}), true), http.StatusCreated))
	answer("POST /api/v1/asks/{id}/answer", dispatchRequest(t, h, http.MethodPost, "/api/v1/asks/"+ask.ID+"/answer",
		map[string]any{"selected": []string{"Rotate now"}, "text": "Before the audit."}, "alice"), true)
	answer("GET /api/v1/asks/{id}", dispatchRequest(t, h, http.MethodGet, "/api/v1/asks/"+ask.ID, nil, "alice"), false)

	answer("POST /api/v1/issues/{key}/messages", dispatchRequest(t, h, http.MethodPost, "/api/v1/issues/"+issue+"/messages",
		map[string]any{"body": fmt.Sprintf("Can round %d wait for the freeze to end?", round)}, "alice"), true)
	answer("GET /api/v1/issues/{key}/messages", dispatchRequest(t, h, http.MethodGet, "/api/v1/issues/"+issue+"/messages", nil, "alice"), false)

	answer("GET /api/v1/issues/{backlog key}", dispatchRequest(t, h, http.MethodGet, fmt.Sprintf("/api/v1/issues/ACME-%d", round), nil, "alice"), false)
	answer("GET /api/v1/search", dispatchRequest(t, h, http.MethodGet, "/api/v1/search?q=Tuesday&project="+project, nil, "alice"), false)
	return answers
}

// keywordUUID, keywordTime and keywordTook match the ids and the times a server draws, and the
// milliseconds a request took that it reports (a search's took_ms), which two servers answering the
// same requests draw differently.
var (
	keywordUUID = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
	keywordTime = regexp.MustCompile(`\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})`)
	keywordTook = regexp.MustCompile(`("[a-z_]+_ms"):\d+`)
)

// keywordMasked is body with its ids, times and timings masked.
func keywordMasked(body string) string {
	masked := keywordTime.ReplaceAllString(keywordUUID.ReplaceAllString(body, "<uuid>"), "<time>")
	return keywordTook.ReplaceAllString(masked, "$1:<ms>")
}

// keywordFirstDifference is where a failure message shows two differing bodies from: 100 bytes
// before the first byte at which they differ, so the message shows the difference in its place.
func keywordFirstDifference(a, b string) int {
	at := 0
	for at < min(len(a), len(b)) && a[at] == b[at] {
		at++
	}
	return max(0, at-100)
}

// keywordWriteUnderLock writes a comment on issue through the API while message_deliveries is
// locked, which a comment's write does not read, and fails when it does not answer 201. Its wait
// is bounded by the test binary's deadline alone (testwait.Receive): a write that read
// message_deliveries would wait for the lock the row holds until then.
func keywordWriteUnderLock(t *testing.T, server keywordServer, issue string, n int) {
	t.Helper()
	answered := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		answered <- dispatchRequest(t, server.handler, http.MethodPost, "/api/v1/issues/"+issue+"/comments",
			map[string]any{"body": fmt.Sprintf("Note %d, written while the answers read waits.", n)}, "alice")
	}()
	if response := testwait.Receive(t, fmt.Sprintf("comment %d, written under the lock on message_deliveries, to answer", n), answered); response.Code != http.StatusCreated {
		t.Fatalf("write comment %d under the lock: status=%d body=%s", n, response.Code, response.Body.String())
	}
}

// keywordSettleUntilIndexed moves documents, the fake clock the server's document service runs on,
// to each settlement it armed (awaitSettledOn) until the inbox lists the ask block blockID of
// artifactID, which settlement indexes. It reads the inbox as awaitIndexedAskBlock does, so that
// wait, which also checks the indexed ask, holds at once after it.
func keywordSettleUntilIndexed(t *testing.T, handler http.Handler, documents *clocktest.Fake, artifactID, blockID string) {
	t.Helper()
	awaitSettledOn(t, fmt.Sprintf("ask block %q on %s to be indexed (the inbox's ask blocks)", blockID, artifactID), func() ([]string, bool) {
		inbox := dispatchRequest(t, handler, http.MethodGet, "/api/v1/inbox", nil, "alice")
		if inbox.Code != http.StatusOK {
			t.Fatalf("read inbox: status=%d body=%s", inbox.Code, inbox.Body.String())
		}
		var listed []string
		for _, ask := range decodeBody[[]model.Ask](t, inbox) {
			if ask.BlockID == nil {
				continue
			}
			listed = append(listed, *ask.BlockID)
			if *ask.BlockID == blockID {
				return listed, true
			}
		}
		return listed, false
	}, documents)
}

// keywordSettleDocument is settleDocument on a document service whose settle timer runs on
// documents, a fake clock: it inserts the marker ask block marker into artifactID as a person, as
// settleDocument does, moves documents to each settlement owed until the marker is indexed
// (keywordSettleUntilIndexed), and then waits for the marker as settleDocument does
// (awaitIndexedAskBlock), which holds at once and checks the indexed ask. settleDocument itself
// would wait for a settlement on a clock no one moves.
func keywordSettleDocument(t *testing.T, handler http.Handler, documents *clocktest.Fake, artifactID, marker string) {
	t.Helper()
	edited := dispatchRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+artifactID+"/edits", map[string]any{
		"ops": []map[string]string{{
			"op":       "insert",
			"after":    "end",
			"markdown": ":::ask{#" + marker + " urgency=\"low\" multiple=\"false\"}\nMarker " + marker + "?\n:::\n",
		}},
	}, "alice")
	if edited.Code != http.StatusOK {
		t.Fatalf("edit the document to trigger settlement: status=%d body=%s", edited.Code, edited.Body.String())
	}
	keywordSettleUntilIndexed(t, handler, documents, artifactID, marker)
	awaitIndexedAskBlock(t, handler, artifactID, marker, "Marker "+marker+"?")
}
