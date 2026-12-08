package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

func TestTheWritersOwnAnswerOrReplyDismissesTheThreadForThem(t *testing.T) {
	t.Parallel()
	f := newOwnDismissFixture(t)
	t.Run("I1: every write into a thread is listed with the route that reaches it, and only a person's own answer or reply dismisses", func(t *testing.T) {
		rows := ownDismissInventory(f)
		requireEveryWriteIntoAThreadIsListed(t, rows)
		for _, row := range rows {
			t.Run(row.name, func(t *testing.T) {
				t.Logf("%s via %s (dismisses: %t)", row.site, row.route, row.dismisses)
				if row.drive == nil {
					if row.reason == "" || row.dismisses {
						t.Fatal("an undriven site must say why it cannot be exercised as an own write")
					}
					t.Log(row.reason)
					return
				}
				written := row.drive(t)
				if row.dismisses {
					requireOwnDismissal(t, f, written)
					written.person = "bob"
				}
				requireNoOwnDismissal(t, f, written)
			})
		}
	})
	t.Run("own reply after another raised the version", func(t *testing.T) {
		root := createThreadComment(t, f.handler, f.issue, map[string]any{"body": "When do we cut the branch?"}, "alice")
		createThreadComment(t, f.handler, f.issue, map[string]any{"body": "Thursday.", "reply_to": root.ID}, "bob")
		before := threadRowWrites(t, f.database, "alice", root.ID)
		if before.version != 1 {
			t.Fatalf("alice's version after bob's reply = %d, want 1", before.version)
		}
		reply := createThreadComment(t, f.handler, f.issue, map[string]any{"body": "Thursday it is.", "reply_to": root.ID}, "alice")
		requireOwnDismissal(t, f, ownWrite{person: "alice", rootID: root.ID, at: reply.CreatedAt})
		if after := threadRowWrites(t, f.database, "alice", root.ID); after.version != before.version {
			t.Errorf("alice's own reply moved her version from %d to %d", before.version, after.version)
		}
	})
	t.Run("own reply under an Agent thread reads its replies read, as a Dismiss press does", func(t *testing.T) {
		requireOwnAgentReplyReadMarks(t, f)
	})
	t.Run("the next write by somebody else brings each thread back, and touches that thread alone", func(t *testing.T) {
		requireOwnDismissalClears(t)
	})
	t.Run("the mark and the write commit in one transaction", requireOwnDismissalTransaction)
	t.Run("the census reads zero differences", func(t *testing.T) {
		requireStoreCensusZero(t, f.database, "after own answers and replies")
	})
}

func TestAnOwnWriteLeavesAReplyThatCommittedWhileItWaitedUnread(t *testing.T) {
	t.Parallel()
	handler, database, deps := newTestServer(t, testServerOptions{})
	issue := createInteractionIssue(t, handler, "OWNW", "A reply while the writer waits", "A spec")
	f := &ownDismissFixture{handler: handler, database: database, issue: issue.Key}

	run := func(t *testing.T, threadID string, request *http.Request, status int, insertReply string) {
		t.Helper()
		ctx := t.Context()
		callHandler, callPID := oneConnectionHandler(t, deps)
		hold := beginGateHold(t, database, "the issue's owner lock")
		if err := store.LockOwner(ctx, hold.tx, store.IssueOwner(issue.Key)); err != nil {
			t.Fatalf("hold the issue's owner lock: %v", err)
		}

		answered := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			response := httptest.NewRecorder()
			callHandler.ServeHTTP(response, request.WithContext(ctx))
			answered <- response
		}()
		if response, early := storetest.WaitForQueuedBehind(t, hold.tx, callPID, answered); early {
			t.Fatalf("the own write answered before it waited on the owner lock: status=%d body=%s",
				response.Code, response.Body.String())
		}

		// As in TestAReplyThatWaitedForTheOwnerRowIsTheNewest, write the other reply
		// directly: its API route would queue on the same owner lock. Its insert and
		// trigger commit before the caller gets the lock, but take a later timestamp.
		var replyID string
		var replyAt time.Time
		if err := database.Pool.QueryRow(ctx, insertReply, issue.Key, threadID).Scan(&replyID, &replyAt); err != nil {
			t.Fatalf("commit bob's reply while alice waits: %v", err)
		}
		hold.release()
		requireOwnWriteStatus(t, awaitResponse(t, answered), status)

		requireNoOwnDismissal(t, f, ownWrite{person: "alice", rootID: threadID})
		row := replyRow(t, getMyReplies(t, handler, "alice", "?kind=reply&state=inbox"), threadID)
		if !row.Unread || row.UnreadCount != 1 || row.Reply.ID != replyID ||
			row.ReadThrough == nil || !replyAt.After(*row.ReadThrough) {
			t.Errorf("Inbox thread %s: reply=%s unread=%t unread_count=%d read_through=%v; want one unread reply %s at %v",
				threadID, row.Reply.ID, row.Unread, row.UnreadCount, row.ReadThrough, replyID, replyAt)
		}
	}

	t.Run("answer", func(t *testing.T) {
		ask := f.createAsk(t, "bob", "v1")
		createThreadComment(t, handler, issue.Key, map[string]any{"body": "I am checking.", "ask_id": ask.ID}, "alice")
		request := newDispatchRequest(t, http.MethodPost, "/api/v1/asks/"+ask.ID+"/answer",
			map[string]any{"selected": []string{"Ship"}}, "alice")
		run(t, ask.ID, request, http.StatusOK, `
			insert into comments (issue_key, author, body, ask_id)
			values ($1, '{"kind":"user","id":"bob"}', 'The smoke test passed.', $2)
			returning id::text, created_at`)
	})
	t.Run("issue message reply", func(t *testing.T) {
		path := "/api/v1/issues/" + issue.Key + "/messages"
		root := ownDismissMessage(t, handler, path, map[string]any{"body": "Is the deploy window open?"}, "alice")
		request := newDispatchRequest(t, http.MethodPost, path,
			map[string]any{"body": "I am checking.", "in_reply_to": root.ID}, "alice")
		run(t, root.ID, request, http.StatusCreated, `
			insert into messages (issue_key, author, body, in_reply_to)
			values ($1, '{"kind":"user","id":"bob"}', 'It closes at six.', $2)
			returning id::text, created_at`)
	})
}

type ownDismissFixture struct {
	handler  http.Handler
	database *store.Store
	issue    string
	document string
	token    string
}

func newOwnDismissFixture(t *testing.T) *ownDismissFixture {
	t.Helper()
	live := true
	var sent []map[string]any
	listener := sessionListener(t, &live, &sent)
	t.Cleanup(listener.Close)
	handler, database, _ := newTestServer(t, testServerOptions{
		envoyURL: listener.URL, parentStatusRule: true,
	})
	issue := createInteractionIssue(t, handler, "OWND", "Own answers and replies", "A spec")
	assignIssue(t, handler, issue.Key, "bob")
	document := createProjectDocument(t, handler, "OWND", "Runbook", "# Runbook\n\nStep one.\n")
	return &ownDismissFixture{
		handler: handler, database: database, issue: issue.Key, document: document.ID,
		token: mintPersonalToken(t, handler, "alice", actingTokenName, nil).Token,
	}
}

// ownWrite identifies the writer's Inbox row, not the reply or its event. Agent marks are
// keyed by the writer and the root message; other marks are keyed by login and thread id.
type ownWrite struct {
	person string
	rootID string
	at     time.Time
	agent  bool
}

type ownDismissRow struct {
	name      string
	site      string
	route     string
	dismisses bool
	drive     func(t *testing.T) ownWrite
	reason    string
}

const (
	answerSite         = "api/ask_transitions.go#answerTransition asks.Answered"
	settleSite         = "asks/settle.go#Queue update asks.answer"
	closeSite          = "api/ask_transitions.go#closeAsk closeAskTx"
	reviewSite         = "api/reviews.go#recordReview closeAskTx"
	commentSite        = "api/comment_create.go#writeComment queueCommentRow"
	queueCommentSite   = "api/comment_create.go#queueCommentRow insert comments"
	systemCommentSite  = "api/comment_create.go#queueIssueComment queueCommentRow"
	sessionCommentSite = "api/comment_delivery.go#answerCommentDelivery insert comments"
	messageSite        = "api/messages.go#createStoredMessage insert messages"
	issueMessageSite   = "api/messages.go#postIssueMessage createStoredMessage"
	agentMessageSite   = "api/messages.go#sendAgentMessage createStoredMessage"
	systemMessageSite  = "api/system_message.go#postSystemMessage createStoredMessage"
	sessionMessageSite = "api/message_delivery.go#insertSessionReply insert messages"
	broadcastSite      = "api/broadcasts.go#writeBroadcast insert messages"
)

func ownDismissInventory(f *ownDismissFixture) []ownDismissRow {
	const (
		v1Answer = "POST /api/v1/asks/{id}/answer"
		v2Answer = "PUT /api/v2/asks/{id}/state (answered)"
		v1Review = "POST /api/v1/artifacts/{id}/reviews or /api/v1/artifacts/{id}/versions/{number}/reviews"
		v2Review = "POST /api/v2/artifacts/{id}/reviews"
	)
	rows := []ownDismissRow{
		{name: "answer", site: answerSite, route: v1Answer, dismisses: true, drive: f.answer("v1")},
		{name: "answer v2", site: closeSite, route: v2Answer, dismisses: true, drive: f.answer("v2")},
		{name: "approval review", site: reviewSite, route: v1Review, dismisses: true, drive: f.review("v1")},
		{name: "approval review v2", site: reviewSite, route: v2Review, dismisses: true, drive: f.review("v2")},
		{name: "ask answer row", site: settleSite, route: v1Answer + "; " + v2Answer + "; " + v1Review + "; " + v2Review, dismisses: true, drive: f.answer("v1")},
		{name: "answer through a personal token", site: answerSite, route: v1Answer,
			drive: func(t *testing.T) ownWrite {
				ask := f.createAsk(t, "bob", "v1")
				f.seedAskWithReaderThread(t, f.issue, ask.ID)
				response := answerAsToken(t, f.handler, ask.ID, f.token, actingSession, map[string]any{"selected": []string{"Ship"}})
				requireOwnWriteStatus(t, response, http.StatusOK)
				return ownWrite{person: "alice", rootID: ask.ID}
			}},
		{name: "carried approval", site: "docs/approval_carry.go#answerApprovalAsk asks.Answered", route: "POST /api/v1/artifacts/{id}/edits",
			drive: func(t *testing.T) ownWrite {
				issue := createInteractionIssue(t, f.handler, "OWNC", "A carried approval", "A spec")
				assignIssue(t, f.handler, issue.Key, "bob")
				reviewDocument(t, f.handler, issue.PrimaryArtifactID, "alice", "approved", "")
				reviseDocument(t, f.handler, issue.PrimaryArtifactID, "A spec", "A revised spec", 2)
				request := requestApproval(t, f.handler, issue.PrimaryArtifactID)
				f.seedAskWithReaderThread(t, issue.Key, request.ID)
				reviseDocument(t, f.handler, issue.PrimaryArtifactID, "A revised spec", "A spec", 3)
				carried := readBlockAsk(t, f.handler, request.ID)
				if carried.State != "answered" || carried.Answer == nil || carried.Answer.User != "alice" {
					t.Fatalf("carried approval = state %q answer %#v, want alice's earlier approval", carried.State, carried.Answer)
				}
				return ownWrite{person: "alice", rootID: request.ID}
			}},
		{name: "restored ask", site: "docs/ask_blocks.go#restoreRetractedAsk asks.Restored", route: "document settlement after a document edit",
			reason: "the restoration copies an earlier answer from the event log; it does not accept a new answer from the editor"},
		{name: "decline", site: "docs/ask_row.go#PlanAskResolution asks.Resolved", route: "POST /api/v1/asks/{id}/decline",
			drive: func(t *testing.T) ownWrite {
				ask := f.createAsk(t, "bob", "v1")
				f.seedAskWithReaderThread(t, f.issue, ask.ID)
				response := dispatchRequest(t, f.handler, http.MethodPost, "/api/v1/asks/"+ask.ID+"/decline", map[string]any{"note": "Not mine to answer."}, "alice")
				requireOwnWriteStatus(t, response, http.StatusOK)
				return ownWrite{person: "alice", rootID: ask.ID}
			}},
		{name: "withdrawal v2", site: "docs/ask_row.go#PlanAskResolution asks.Resolved", route: "PUT /api/v2/asks/{id}/state (retracted)",
			drive: func(t *testing.T) ownWrite {
				ask := f.createAsk(t, "alice", "v1")
				createThreadComment(t, f.handler, f.issue, map[string]any{"body": "I have an update.", "ask_id": ask.ID}, "bob")
				f.requireInboxThread(t, ask.ID)
				response := dispatchRequest(t, f.handler, http.MethodPut, "/api/v2/asks/"+ask.ID+"/state", map[string]any{"state": "retracted", "reason": "No longer needed."}, "alice")
				requireOwnWriteStatus(t, response, http.StatusOK)
				return ownWrite{person: "alice", rootID: ask.ID}
			}},
		{name: "reopened ask", site: "docs/ask_row.go#WriteRestoredAsks asks.Reopened", route: "issue reopen",
			reason: "reopen clears an ask's answer; it records no answer by the caller"},
		{name: "ask create", site: "api/asks.go#openAsk insert asks", route: "POST /api/v1/issues/{key}/asks or /api/v1/artifacts/{id}/asks",
			drive: func(t *testing.T) ownWrite {
				return ownWrite{person: "alice", rootID: f.createAsk(t, "alice", "v1").ID}
			}},
		{name: "ask create v2", site: "api/asks.go#openAsk insert asks", route: "POST /api/v2/issues/{key}/asks or /api/v2/artifacts/{id}/asks",
			drive: func(t *testing.T) ownWrite {
				return ownWrite{person: "alice", rootID: f.createAsk(t, "alice", "v2").ID}
			}},
		{name: "approval request", site: "api/reviews.go#openApprovalAsk insert asks", route: "POST /api/v1/artifacts/{id}/approval-requests or /api/v2/artifacts/{id}/approval-requests",
			drive: func(t *testing.T) ownWrite {
				issue := createInteractionIssue(t, f.handler, "OWNQ", "A requested spec", "A spec")
				return ownWrite{person: "alice", rootID: requestApproval(t, f.handler, issue.PrimaryArtifactID).ID}
			}},
		{name: "ask block", site: "docs/ask_blocks.go#createAskBlock insert asks", route: "POST /api/v1/artifacts/{id}/edits",
			drive: func(t *testing.T) ownWrite {
				issue := createInteractionIssue(t, f.handler, "OWNB", "A decision block", "Context\n")
				asks := insertDecisionBlocks(t, f.handler, issue.Key, issue.PrimaryArtifactID, waveAsk, 2,
					map[string]string{"wave": "How many regions take the first wave?"})
				return ownWrite{person: "alice", rootID: asks["wave"]}
			}},
		{name: "comment reply", site: commentSite, route: "POST /api/v1/issues/{key}/comments (reply_to)", dismisses: true, drive: f.commentReply("v1", "issues/"+f.issue)},
		{name: "comment reply v2", site: commentSite, route: "POST /api/v2/issues/{key}/comments (reply_to)", dismisses: true, drive: f.commentReply("v2", "issues/"+f.issue)},
		{name: "document comment reply", site: commentSite, route: "POST /api/v1/artifacts/{id}/comments (reply_to)", dismisses: true, drive: f.commentReply("v1", "artifacts/"+f.document)},
		{name: "document comment reply v2", site: commentSite, route: "POST /api/v2/artifacts/{id}/comments (reply_to)", dismisses: true, drive: f.commentReply("v2", "artifacts/"+f.document)},
		{name: "ask comment reply", site: queueCommentSite, route: "POST /api/v1/issues/{key}/comments (ask_id)", dismisses: true,
			drive: func(t *testing.T) ownWrite {
				ask := f.createAsk(t, "bob", "v1")
				f.seedAskWithReaderThread(t, f.issue, ask.ID)
				reply := createThreadComment(t, f.handler, f.issue, map[string]any{"body": "I agree.", "ask_id": ask.ID}, "alice")
				return ownWrite{person: "alice", rootID: ask.ID, at: reply.CreatedAt}
			}},
		{name: "root comment", site: queueCommentSite, route: "POST /api/v1/issues/{key}/comments",
			drive: func(t *testing.T) ownWrite {
				root := createThreadComment(t, f.handler, f.issue, map[string]any{"body": "Who owns the rollback?"}, "alice")
				return ownWrite{person: "alice", rootID: root.ID}
			}},
		{name: "another person's reply", site: commentSite, route: "POST /api/v1/issues/{key}/comments (reply_to), as bob",
			drive: func(t *testing.T) ownWrite {
				root := createThreadComment(t, f.handler, f.issue, map[string]any{"body": "Is the banner final?"}, "alice")
				createThreadComment(t, f.handler, f.issue, map[string]any{"body": "It is.", "reply_to": root.ID}, "bob")
				f.requireInboxThread(t, root.ID)
				return ownWrite{person: "alice", rootID: root.ID}
			}},
		{name: "comment through an agent's bearer", site: commentSite, route: "POST /api/v1/issues/{key}/comments (reply_to), as a session",
			drive: func(t *testing.T) ownWrite {
				root := createThreadComment(t, f.handler, f.issue, map[string]any{"body": "Can a session check the build?"}, "alice")
				sessionComment(t, f.handler, "/api/v1/issues/"+f.issue+"/comments", map[string]any{"body": "Checked.", "reply_to": root.ID})
				f.requireInboxThread(t, root.ID)
				return ownWrite{person: "alice", rootID: root.ID}
			}},
		{name: "session's comment reply", site: sessionCommentSite, route: "POST /api/v1/comments/{id}/reply", drive: f.sessionCommentReply("v1")},
		{name: "session's comment reply v2", site: sessionCommentSite, route: "POST /api/v2/comments/{id}/replies", drive: f.sessionCommentReply("v2")},
		{name: "issue message reply", site: issueMessageSite, route: "POST /api/v1/issues/{key}/messages (in_reply_to)", dismisses: true, drive: f.issueMessageReply("v1")},
		{name: "issue message reply v2", site: issueMessageSite, route: "POST /api/v2/issues/{key}/messages (in_reply_to)", dismisses: true, drive: f.issueMessageReply("v2")},
		{name: "root issue message", site: messageSite, route: "POST /api/v1/issues/{key}/messages",
			drive: func(t *testing.T) ownWrite {
				root := ownDismissMessage(t, f.handler, "/api/v1/issues/"+f.issue+"/messages", map[string]any{"body": "Who takes the pager tonight?"}, "alice")
				return ownWrite{person: "alice", rootID: root.ID}
			}},
		{name: "reply to a session's direct message", site: agentMessageSite, route: "POST /api/v1/agents/{session_id}/messages (in_reply_to)", dismisses: true, drive: f.agentReply("v1", "")},
		{name: "reply to a session's direct message v2", site: agentMessageSite, route: "POST /api/v2/agents/{session_id}/messages (in_reply_to)", dismisses: true, drive: f.agentReply("v2", "")},
		{name: "root direct message", site: agentMessageSite, route: "POST /api/v1/agents/{session_id}/messages",
			drive: func(t *testing.T) ownWrite {
				response := postAgentMessage(t, f.handler, "s1", map[string]any{"body": "Start the canary.", "delivery": "btw"}, "alice")
				requireOwnWriteStatus(t, response, http.StatusCreated)
				return ownWrite{person: "alice", rootID: decodeBody[model.Message](t, response).ID, agent: true}
			}},
		{name: "reply through a personal token", site: agentMessageSite, route: "POST /api/v1/agents/{session_id}/messages (in_reply_to), as an agent acting for alice", drive: f.agentReply("v1", f.token)},
		{name: "session's message reply", site: sessionMessageSite, route: "POST /api/v1/messages/{id}/reply",
			drive: func(t *testing.T) ownWrite {
				root, _ := agentThread(t, f.handler, "btw", "Did the migration run?", "It ran.")
				f.requireInboxThread(t, root.ID)
				return ownWrite{person: "alice", rootID: root.ID, agent: true}
			}},
		{name: "session's message reply v2", site: sessionMessageSite, route: "POST /api/v2/messages/{id}/replies",
			drive: func(t *testing.T) ownWrite {
				response := postAgentMessage(t, f.handler, "s1", map[string]any{"body": "Did the migration run?", "delivery": "btw"}, "alice")
				requireOwnWriteStatus(t, response, http.StatusCreated)
				root := decodeBody[model.Message](t, response)
				response = bearerRequest(t, f.handler, http.MethodPost, "/api/v2/messages/"+root.ID+"/replies", map[string]any{
					"actor": map[string]any{"kind": "session", "id": "s1"}, "attempt": 1, "body": "It ran.",
				})
				requireOwnWriteStatus(t, response, http.StatusCreated)
				f.requireInboxThread(t, root.ID)
				return ownWrite{person: "alice", rootID: root.ID, agent: true}
			}},
		{name: "broadcast message", site: broadcastSite, route: "POST /api/v1/broadcasts and POST /api/v2/broadcasts",
			drive: func(t *testing.T) ownWrite {
				response := postBroadcast(t, f.handler, map[string]any{"body": "Status?", "delivery": "btw", "session_ids": []string{"s1"}}, "alice")
				requireOwnWriteStatus(t, response, http.StatusCreated)
				broadcast := decodeBody[broadcastResponse](t, response)
				if len(broadcast.Recipients) != 1 {
					t.Fatalf("broadcast wrote %d recipients, want s1", len(broadcast.Recipients))
				}
				return ownWrite{person: "alice", rootID: broadcast.Recipients[0].Message.ID, agent: true}
			}},
		{name: "issue write's system comment", site: systemCommentSite, route: "POST /api/v1/issues/{key}/status-change",
			drive: func(t *testing.T) ownWrite {
				createTestProject(t, f.handler, ruleProject)
				rig := ruleRig{handler: f.handler, database: f.database}
				root := rig.file(t, "Root closed with its child", "in_progress", "")
				child := rig.file(t, "Child closed with it", "todo", root)
				write := statusChangeOf(root, map[string]any{"status": "done", "include_children": true})
				requireOwnWriteStatus(t, rig.send(t, write), http.StatusOK)
				var id string
				if err := f.database.Pool.QueryRow(t.Context(), `select id::text from comments where issue_key = $1 and author->>'kind' = 'system'`, child).Scan(&id); err != nil {
					t.Fatalf("read the system comment on %s: %v", child, err)
				}
				return ownWrite{person: "alice", rootID: id}
			}},
		{name: "system message", site: systemMessageSite, route: "no HTTP route",
			reason: "the internal system-message publisher starts a thread as a system actor"},
		{name: "rewrite's side question", site: "api/ask_rewrite.go#askRewriteSideQuestion createStoredMessage",
			route:  "POST /api/v1/asks/{id}/rewrites and POST /api/v2/asks/{id}/rewrites, in the background run the route starts",
			reason: "the rewrite's run starts a thread to the asking session as Dispatch's own reviewer actor; it is no write of the person who pressed Rewrite"},
		{name: "ask catch-up", site: "docs/decision_step_catch_up.go#applyCaughtUpEvent asks.Recorded", route: "no HTTP route",
			reason: "the boot step replays another build's settled ask rather than accepting an answer"},
		{name: "ask backfill", site: "graphcensus/backfill_asks.go#writeAskBatch asks.AnswerFacts", route: "no HTTP route",
			reason: "the backfill states the facts an older ask row already holds; it writes no answer to that row"},
		{name: "previous release's Send", site: "store/storetest/send_request_key_column.go#(package level) insert messages", route: "no HTTP route (storetest)",
			reason: "a test writes a message as the release before message_send_request_keys stored it, to migrate that row; it is no person's write"},
	}
	for _, seed := range []struct{ name, site string }{
		{"seed's ask", "cmd/dispatch-seed/write_items.go#writeAsks insert asks"},
		{"seed's answer", "cmd/dispatch-seed/write_deliveries.go#transitionAsk asks.Answered"},
		{"seed's decline", "cmd/dispatch-seed/write_deliveries.go#transitionAsk asks.Resolved"},
		{"seed's answer facts", "cmd/dispatch-seed/write_items.go#askStoreWrite asks.AnswerFacts"},
		{"seed's comment", "cmd/dispatch-seed/write_items.go#writeComments insert comments"},
		{"seed's message", "cmd/dispatch-seed/write_items.go#writeMessages insert messages"},
	} {
		rows = append(rows, ownDismissRow{name: seed.name, site: seed.site, route: "no HTTP route (dispatch-seed)",
			reason: "the seed inserts generated history, not a person's own write"})
	}
	return rows
}

func (f *ownDismissFixture) createAsk(t *testing.T, person, version string) model.Ask {
	t.Helper()
	response := dispatchRequest(t, f.handler, http.MethodPost, "/api/"+version+"/issues/"+f.issue+"/asks", map[string]any{
		"question": "Should we ship?", "options": []map[string]string{{"label": "Ship"}, {"label": "Hold"}},
	}, person)
	requireOwnWriteStatus(t, response, http.StatusCreated)
	return decodeBody[model.Ask](t, response)
}

// seedAskWithReaderThread puts an actual Reply row for alice in the Inbox before the write.
// Her own comment makes her a participant; bob's reply supplies replied_at. The issue must be
// assigned to bob, so the open ask isn't hidden from her Reply list as already waiting on her.
func (f *ownDismissFixture) seedAskWithReaderThread(t *testing.T, issue, id string) {
	t.Helper()
	createThreadComment(t, f.handler, issue, map[string]any{"body": "What is left to check?", "ask_id": id}, "alice")
	createThreadComment(t, f.handler, issue, map[string]any{"body": "The smoke test.", "ask_id": id}, "bob")
	f.requireInboxThread(t, id)
}

func (f *ownDismissFixture) answer(version string) func(*testing.T) ownWrite {
	return func(t *testing.T) ownWrite {
		ask := f.createAsk(t, "bob", "v1")
		f.seedAskWithReaderThread(t, f.issue, ask.ID)
		if version == "v1" {
			answerAskForChange(t, f.handler, ask.ID, "alice", "Ship", nil)
		} else {
			response := dispatchRequest(t, f.handler, http.MethodPut, "/api/v2/asks/"+ask.ID+"/state", map[string]any{
				"state": "answered", "selected": []string{"Ship"}, "expected_edited_at": ask.EditedAt,
			}, "alice")
			requireOwnWriteStatus(t, response, http.StatusOK)
		}
		return f.answeredWrite(t, ask.ID)
	}
}

func (f *ownDismissFixture) review(version string) func(*testing.T) ownWrite {
	return func(t *testing.T) ownWrite {
		project := "OWNR"
		if version == "v2" {
			project = "OWNV"
		}
		issue := createInteractionIssue(t, f.handler, project, "A reviewed spec", "A spec")
		assignIssue(t, f.handler, issue.Key, "bob")
		request := requestApproval(t, f.handler, issue.PrimaryArtifactID)
		f.seedAskWithReaderThread(t, issue.Key, request.ID)
		if version == "v1" {
			reviewDocument(t, f.handler, issue.PrimaryArtifactID, "alice", "approved", "")
		} else {
			response := dispatchRequest(t, f.handler, http.MethodPost, "/api/v2/artifacts/"+issue.PrimaryArtifactID+"/reviews", map[string]any{
				"state": "approved", "version": 1,
			}, "alice")
			requireOwnWriteStatus(t, response, http.StatusCreated)
		}
		return f.answeredWrite(t, request.ID)
	}
}

func (f *ownDismissFixture) answeredWrite(t *testing.T, id string) ownWrite {
	t.Helper()
	ask := readBlockAsk(t, f.handler, id)
	if ask.State != "answered" || ask.Answer == nil || ask.Answer.User != "alice" {
		t.Fatalf("ask %s = state %q answer %#v, want alice's answer", id, ask.State, ask.Answer)
	}
	return ownWrite{person: "alice", rootID: id, at: ask.Answer.At}
}

func (f *ownDismissFixture) commentReply(version, owner string) func(*testing.T) ownWrite {
	return func(t *testing.T) ownWrite {
		seed := "/api/v1/" + owner + "/comments"
		root := ownDismissComment(t, f.handler, seed, map[string]any{"body": "Ready to merge?"}, "bob")
		ownDismissComment(t, f.handler, seed, map[string]any{"body": "Running checks.", "reply_to": root.ID}, "alice")
		ownDismissComment(t, f.handler, seed, map[string]any{"body": "Checks passed.", "reply_to": root.ID}, "bob")
		f.requireInboxThread(t, root.ID)
		path := "/api/" + version + "/" + owner + "/comments"
		reply := ownDismissComment(t, f.handler, path, map[string]any{"body": "Merging now.", "reply_to": root.ID}, "alice")
		return ownWrite{person: "alice", rootID: root.ID, at: reply.CreatedAt}
	}
}

func (f *ownDismissFixture) issueMessageReply(version string) func(*testing.T) ownWrite {
	return func(t *testing.T) ownWrite {
		resource := "/issues/" + f.issue + "/messages"
		seed := "/api/v1" + resource
		root := ownDismissMessage(t, f.handler, seed, map[string]any{"body": "Is the deploy window open?"}, "bob")
		ownDismissMessage(t, f.handler, seed, map[string]any{"body": "Checking.", "in_reply_to": root.ID}, "alice")
		ownDismissMessage(t, f.handler, seed, map[string]any{"body": "Until six.", "in_reply_to": root.ID}, "bob")
		f.requireInboxThread(t, root.ID)
		reply := ownDismissMessage(t, f.handler, "/api/"+version+resource, map[string]any{"body": "Thanks.", "in_reply_to": root.ID}, "alice")
		return ownWrite{person: "alice", rootID: root.ID, at: reply.CreatedAt}
	}
}

func (f *ownDismissFixture) sessionCommentReply(version string) func(*testing.T) ownWrite {
	return func(t *testing.T) ownWrite {
		root := decodeMentionedComment(t, postMentionedComment(t, f.handler, f.issue, map[string]any{
			"body": "Can this ship, @s1?", "mentions": []map[string]any{{"target": "session:s1"}},
		}))
		path := "/api/v1/comments/" + root.ID + "/reply"
		if version == "v2" {
			path = "/api/v2/comments/" + root.ID + "/replies"
		}
		reply := bearerRequest(t, f.handler, http.MethodPost, path, map[string]any{
			"actor": map[string]any{"kind": "session", "id": "s1"}, "attempt": 1, "body": "Yes, it can ship.",
		})
		requireOwnWriteStatus(t, reply, http.StatusCreated)
		f.requireInboxThread(t, root.ID)
		return ownWrite{person: "alice", rootID: root.ID}
	}
}

func (f *ownDismissFixture) agentReply(version, token string) func(*testing.T) ownWrite {
	return func(t *testing.T) ownWrite {
		root, answer := agentThread(t, f.handler, "btw", "Can you look at the build?", "Looking now.")
		f.requireInboxThread(t, root.ID)
		reply := ownDismissAgentReplyAt(t, f.handler, "/api/"+version+"/agents/s1/messages", answer.ID, "Thanks, tell me when it is green.", token)
		return ownWrite{person: "alice", rootID: root.ID, at: reply.CreatedAt, agent: true}
	}
}

func requireOwnWriteStatus(t *testing.T, response *httptest.ResponseRecorder, status int) {
	t.Helper()
	if response.Code != status {
		t.Fatalf("write: status=%d body=%s, want %d", response.Code, response.Body.String(), status)
	}
}

func ownDismissComment(t *testing.T, handler http.Handler, path string, body map[string]any, login string) model.Comment {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodPost, path, body, login)
	requireOwnWriteStatus(t, response, http.StatusCreated)
	return decodeBody[model.Comment](t, response)
}

func ownDismissMessage(t *testing.T, handler http.Handler, path string, body map[string]any, login string) model.Message {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodPost, path, body, login)
	requireOwnWriteStatus(t, response, http.StatusCreated)
	return decodeBody[model.Message](t, response)
}

func ownDismissAgentReplyAt(t *testing.T, handler http.Handler, path, inReplyTo, body, token string) model.Message {
	t.Helper()
	input := map[string]any{"body": body, "delivery": "btw", "in_reply_to": inReplyTo}
	var response *httptest.ResponseRecorder
	if token == "" {
		response = keyedRequest(t, handler, http.MethodPost, path, input, "alice", uuid.NewString())
	} else {
		data, err := json.Marshal(input)
		if err != nil {
			t.Fatalf("encode the reply: %v", err)
		}
		request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(data))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set(contracts.IdempotencyKeyHeader, uuid.NewString())
		response = httptest.NewRecorder()
		handler.ServeHTTP(response, request)
	}
	requireOwnWriteStatus(t, response, http.StatusCreated)
	return decodeBody[model.Message](t, response)
}

func (f *ownDismissFixture) requireInboxThread(t *testing.T, id string) {
	t.Helper()
	if !slices.Contains(threadsInState(t, f.handler, "alice", "inbox"), id) {
		t.Fatalf("setup: alice's Inbox does not list thread %s before the write", id)
	}
}

func requireOwnDismissal(t *testing.T, f *ownDismissFixture, written ownWrite) {
	t.Helper()
	if mark := projectedDismissal(t, f.database, written); mark == nil || !mark.Equal(written.at) {
		t.Errorf("%s's dismissal of %s = %v, want the write's moment %s", written.person, written.rootID, mark, written.at)
	}
	if slices.Contains(threadsInState(t, f.handler, written.person, "inbox"), written.rootID) {
		t.Errorf("%s's Inbox still lists %s after their own write", written.person, written.rootID)
	}
	dismissed := getMyReplies(t, f.handler, written.person, "?kind=reply,agent&state=dismissed")
	for _, row := range dismissed.Rows {
		if row.ThreadID == written.rootID {
			if row.DismissedAt == nil || !row.DismissedAt.Equal(written.at) {
				t.Errorf("%s's Dismissed view dates %s at %v, want %s", written.person, written.rootID, row.DismissedAt, written.at)
			}
			return
		}
	}
	t.Errorf("%s's Dismissed view does not list %s after their own write", written.person, written.rootID)
}

func requireNoOwnDismissal(t *testing.T, f *ownDismissFixture, written ownWrite) {
	t.Helper()
	if mark := projectedDismissal(t, f.database, written); mark != nil {
		t.Errorf("%s's dismissal of %s = %s, want none", written.person, written.rootID, *mark)
	}
	if slices.Contains(threadsInState(t, f.handler, written.person, "dismissed"), written.rootID) {
		t.Errorf("%s's Dismissed view unexpectedly lists %s", written.person, written.rootID)
	}
}

func projectedDismissal(t *testing.T, database *store.Store, written ownWrite) *time.Time {
	t.Helper()
	if written.agent {
		return agentThreadDismissal(t, database, written.person, written.rootID)
	}
	// An excluded actor or a system-started thread need not have a row at all.
	var at *time.Time
	if err := database.Pool.QueryRow(t.Context(), `
		select max(dismissed_at) from user_threads where login = $1 and thread_id = $2::uuid
	`, written.person, written.rootID).Scan(&at); err != nil {
		t.Fatalf("read %s's dismissal of %s: %v", written.person, written.rootID, err)
	}
	return at
}

var (
	threadInsertSQL = regexp.MustCompile(`(?i)\binsert\s+into\s+(comments|messages|asks)\b`)
	askAnswerSQL    = regexp.MustCompile(`(?is)\bupdate\s+asks\s+set\b[^;]*?\banswer\s*=`)
)

// requireEveryWriteIntoAThreadIsListed is the source anchor: look for each comment or message
// insert and ask answer write, not only for calls to the code that will implement dismissal.
// Include the shared paths that otherwise hide a system writer behind the same SQL as a person.
func requireEveryWriteIntoAThreadIsListed(t *testing.T, rows []ownDismissRow) {
	t.Helper()
	found := map[string][]string{}
	for _, root := range []struct{ path, prefix string }{{"..", ""}, {"../../../cmd/dispatch-seed", "cmd/dispatch-seed/"}} {
		err := filepath.WalkDir(root.path, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			relative, err := filepath.Rel(root.path, path)
			if err != nil {
				return err
			}
			name := root.prefix + filepath.ToSlash(relative)
			files := token.NewFileSet()
			file, err := parser.ParseFile(files, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			for _, decl := range file.Decls {
				function := "(package level)"
				if fn, ok := decl.(*ast.FuncDecl); ok {
					function = fn.Name.Name
				}
				ast.Inspect(decl, func(node ast.Node) bool {
					for _, write := range threadWritesAt(node) {
						site := name + "#" + function + " " + write
						found[site] = append(found[site], fmt.Sprintf("%s:%d", name, files.Position(node.Pos()).Line))
					}
					return true
				})
			}
			return nil
		})
		if err != nil {
			t.Fatalf("read write sites under %s: %v", root.path, err)
		}
	}
	listed := map[string][]string{}
	for _, row := range rows {
		if row.route == "" {
			t.Errorf("%s: I1 row %s says nothing about its route", row.site, row.name)
		}
		listed[row.site] = append(listed[row.site], row.name)
	}
	for _, site := range slices.Sorted(maps.Keys(found)) {
		locations := found[site]
		if len(locations) != 1 {
			t.Errorf("%s groups multiple writes (%s); list each write separately", site, strings.Join(locations, ", "))
		}
		if len(listed[site]) == 0 {
			t.Errorf("%s (%s) has no I1 row naming its route and whether it dismisses", site, strings.Join(locations, ", "))
		}
	}
	for _, site := range slices.Sorted(maps.Keys(listed)) {
		if len(found[site]) == 0 {
			t.Errorf("I1 lists %s (%s) but the source has no write there", site, strings.Join(listed[site], "; "))
		}
	}
}

func threadWritesAt(node ast.Node) []string {
	switch value := node.(type) {
	case *ast.BasicLit:
		if value.Kind != token.STRING {
			return nil
		}
		sql, err := strconv.Unquote(value.Value)
		if err != nil {
			return nil
		}
		var writes []string
		for _, match := range threadInsertSQL.FindAllStringSubmatch(sql, -1) {
			writes = append(writes, "insert "+strings.ToLower(match[1]))
		}
		if askAnswerSQL.MatchString(sql) {
			writes = append(writes, "update asks.answer")
		}
		return writes
	case *ast.CallExpr:
		switch called := value.Fun.(type) {
		case *ast.Ident:
			if called.Name == "queueCommentRow" {
				return []string{called.Name}
			}
		case *ast.SelectorExpr:
			switch called.Sel.Name {
			case "closeAskTx", "createStoredMessage":
				return []string{called.Sel.Name}
			case "Answered", "Restored", "Recorded", "Resolved", "Reopened", "AnswerFacts":
				if pkg, ok := called.X.(*ast.Ident); ok && pkg.Name == "asks" {
					return []string{"asks." + called.Sel.Name}
				}
			}
		}
	}
	return nil
}

func requireOwnAgentReplyReadMarks(t *testing.T, f *ownDismissFixture) {
	t.Helper()
	root, first := agentThread(t, f.handler, "btw", "Can you check the release?", "Checking now.")
	followed := replyTo(t, f.handler, root.ID, "The release is green.")
	requireOwnWriteStatus(t, followed, http.StatusCreated)
	second := decodeBody[model.Message](t, followed)
	otherRoot, otherReply := agentThread(t, f.handler, "btw", "Can you check the canary too?", "Still checking.")
	state := func() userAgentState {
		response := dispatchRequest(t, f.handler, http.MethodGet, "/api/v1/me/agents/state", nil, "alice")
		requireOwnWriteStatus(t, response, http.StatusOK)
		return decodeBody[map[string]userAgentState](t, response)["s1"]
	}
	before := state()
	if before.ReadThrough != nil || before.UnreadReplies < 3 {
		t.Fatalf("before alice's reply s1 has state %#v, want both threads unread and no session read mark", before)
	}
	inbox := getMyReplies(t, f.handler, "alice", "?kind=agent&state=inbox")
	if row := replyRow(t, inbox, root.ID); row.UnreadCount != 2 || !row.Unread {
		t.Fatalf("before alice's reply her Agent row is %#v, want two unread replies", row)
	}

	reply := ownDismissAgentReplyAt(t, f.handler, "/api/v1/agents/s1/messages", first.ID, "Thanks for both updates.", "")
	requireOwnDismissal(t, f, ownWrite{person: "alice", rootID: root.ID, at: reply.CreatedAt, agent: true})
	var marked []string
	if err := f.database.Pool.QueryRow(t.Context(), `
		select array_agg(reply_id::text order by reply_id) from user_agent_reply_read
		where login = 'alice' and session_id = 's1' and reply_id = any($1::uuid[])
	`, []string{first.ID, second.ID, otherReply.ID, reply.ID}).Scan(&marked); err != nil {
		t.Fatalf("read the per-reply marks: %v", err)
	}
	want := []string{first.ID, second.ID}
	slices.Sort(want)
	if !slices.Equal(marked, want) {
		t.Errorf("per-reply marks = %v, want %v (both session replies under %s)", marked, want, root.ID)
	}
	if after := state(); after.ReadThrough != nil || after.UnreadReplies != before.UnreadReplies-2 {
		t.Errorf("s1's state after the reply is %#v, want %d unread and no session read mark", after, before.UnreadReplies-2)
	}
	for _, check := range []struct {
		root   string
		unread bool
	}{{root.ID, false}, {otherRoot.ID, true}} {
		if windowEntry(t, f.handler, "alice", "s1", check.root).Unread != check.unread {
			t.Errorf("Agents page does not show thread %s with unread=%t", check.root, check.unread)
		}
	}
}

func requireOwnDismissalClears(t *testing.T) {
	t.Helper()
	// The bulk seed writes marks without graph rows. Keep it out of the census fixture.
	f := newOwnDismissFixture(t)
	root := createThreadComment(t, f.handler, f.issue, map[string]any{"body": "Do we keep the flag?"}, "alice")
	createThreadComment(t, f.handler, f.issue, map[string]any{"body": "One release more.", "reply_to": root.ID}, "carol")
	reply := createThreadComment(t, f.handler, f.issue, map[string]any{"body": "Agreed.", "reply_to": root.ID}, "alice")
	requireOwnDismissal(t, f, ownWrite{person: "alice", rootID: root.ID, at: reply.CreatedAt})
	if changed := dismissRows(t, f.handler, f.database, "carol", inboxDismissReplyPrefix+root.ID); changed != 1 {
		t.Fatalf("carol's dismissal changed %d threads, want 1", changed)
	}
	agent := f.agentReply("v1", "")(t)
	requireOwnDismissal(t, f, agent)

	const otherThreads = 1000
	shape := &dismissedScaleShape{handler: f.handler, database: f.database, issue: f.issue}
	dismissedScaleCommentPairs(t, shape, dismissedScalePileLabel, otherThreads, dismissedScalePileAge)
	markDismissedScaleThreads(t, shape, otherThreads)
	readOtherDismissals := func() []string {
		return dismissedScaleStrings(t, shape, `
			select concat(login, ':', id, ':', dismissed_at, ':', written_by) from (
				select login, thread_id as id, dismissed_at, xmin::text as written_by from user_threads
				where dismissed_at is not null and thread_id <> $1
				union all
				select login, message_id, dismissed_at, xmin::text from user_agent_thread_dismissed
				where message_id <> $2
			) marks order by login, id
		`, root.ID, agent.rootID)
	}
	otherBefore := readOtherDismissals()
	if len(otherBefore) != otherThreads {
		t.Fatalf("the seed marked %d other threads, want %d", len(otherBefore), otherThreads)
	}
	aliceVersion := threadRowWrites(t, f.database, "alice", root.ID).version
	carolVersion := threadRowWrites(t, f.database, "carol", root.ID).version
	sessionComment(t, f.handler, "/api/v1/issues/"+f.issue+"/comments",
		map[string]any{"body": "The flag stays one release.", "reply_to": root.ID})
	for _, check := range []struct {
		login   string
		version int64
	}{{"alice", aliceVersion}, {"carol", carolVersion}} {
		requireOwnDismissalCleared(t, f, ownWrite{person: check.login, rootID: root.ID})
		if version := threadRowWrites(t, f.database, check.login, root.ID).version; version != check.version+1 {
			t.Errorf("%s's version after the session's reply = %d, want %d", check.login, version, check.version+1)
		}
	}
	if mark := projectedDismissal(t, f.database, agent); mark == nil || !mark.Equal(agent.at) {
		t.Errorf("the session's comment moved the unrelated Agent mark from %s to %v", agent.at, mark)
	}
	requireOwnWriteStatus(t, replyTo(t, f.handler, agent.rootID, "Still green."), http.StatusCreated)
	requireOwnDismissalCleared(t, f, agent)
	if after := readOtherDismissals(); !slices.Equal(after, otherBefore) {
		t.Errorf("the other dismissals changed after both returns (before %d, after %d)", len(otherBefore), len(after))
	}
}

func requireOwnDismissalCleared(t *testing.T, f *ownDismissFixture, written ownWrite) {
	t.Helper()
	requireNoOwnDismissal(t, f, written)
	inbox := getMyReplies(t, f.handler, written.person, "?kind=reply,agent&state=inbox")
	if row := replyRow(t, inbox, written.rootID); !row.Unread || row.UnreadCount != 1 {
		t.Errorf("%s's returned thread %s = unread %v, unread_count %d, want one unread reply",
			written.person, written.rootID, row.Unread, row.UnreadCount)
	}
	if !slices.Contains(unreadThreads(t, f.handler, written.person), written.rootID) {
		t.Errorf("%s's unread Inbox does not list %s after somebody else wrote", written.person, written.rootID)
	}
}

func requireOwnDismissalTransaction(t *testing.T) {
	t.Helper()
	handler, database, _, served := newRegisteredTestServer(t, testServerOptions{tracer: connectionWatch{}})
	issue := createInteractionIssue(t, handler, "OWNX", "Reply and mark together", "A spec")
	path := "/api/v1/issues/" + issue.Key + "/comments"
	for _, finish := range []string{"commit", "rollback"} {
		t.Run(finish, func(t *testing.T) {
			root := seedUnreadThread(t, handler, path, "Should the flag stay?")
			var refusedID string
			if finish == "rollback" {
				served.beforeCommentCommit = func(_ context.Context, events []model.Event) error {
					_, refusedID = heldCommentCreated(t, events)
					return errorf(apicode.DatabaseUnavailable, "refused after writing the comment and its mark")
				}
				t.Cleanup(func() { served.beforeCommentCommit = nil })
			}
			trace := &watchedWrite{}
			request := newDispatchRequest(t, http.MethodPost, path, map[string]any{"body": "It should stay.", "reply_to": root}, "alice")
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request.WithContext(context.WithValue(t.Context(), watchedWriteKey{}, trace)))
			if finish == "commit" {
				requireOwnWriteStatus(t, response, http.StatusCreated)
				reply := decodeBody[model.Comment](t, response)
				requireOwnDismissal(t, &ownDismissFixture{handler: handler, database: database},
					ownWrite{person: "alice", rootID: root, at: reply.CreatedAt})
			} else {
				requireOwnWriteStatus(t, response, http.StatusServiceUnavailable)
				if refusedID == "" {
					t.Fatal("the refusal did not reach the write phase")
				}
				var saved bool
				if err := database.Pool.QueryRow(t.Context(), `select exists (select 1 from comments where id = $1)`, refusedID).Scan(&saved); err != nil || saved {
					t.Fatalf("refused comment %s exists = %t (err %v), want rolled back", refusedID, saved, err)
				}
				if mark := projectedDismissal(t, database, ownWrite{person: "alice", rootID: root}); mark != nil {
					t.Errorf("a refused reply left alice's dismissal at %s", mark)
				}
				if !slices.Contains(threadsInState(t, handler, "alice", myRepliesStateInbox), root) {
					t.Errorf("the refused reply removed %s from alice's Inbox", root)
				}
			}
			requireOwnDismissalTrace(t, trace, finish)
		})
	}
}

func requireOwnDismissalTrace(t *testing.T, trace *watchedWrite, finish string) {
	t.Helper()
	statements := trace.all()
	insert, mark := trace.index("insert into comments (id,"), trace.index("update user_threads set dismissed_at")
	if insert < 0 || mark <= insert || statements[insert].pid != statements[mark].pid {
		t.Fatalf("the comment insert and dismissal did not run in that order on one connection: %v", statements)
	}
	pid := statements[insert].pid
	begin, end := -1, ""
	for index, statement := range statements {
		if statement.pid != pid {
			continue
		}
		sql := strings.ToLower(statement.sql)
		switch {
		case index < insert && strings.HasPrefix(sql, "begin"):
			begin = index
		case index < insert && (sql == "commit" || sql == "rollback"):
			begin = -1
		case index > insert && (strings.HasPrefix(sql, "begin") || sql == "commit" || sql == "rollback"):
			if index <= mark {
				t.Fatalf("transaction boundary at statement %d between the insert (%d) and mark (%d): %v", index, insert, mark, statements)
			}
			end = sql
		}
		if end != "" {
			break
		}
	}
	// Ledger.commitReading rolls back with a detached context, so the request's
	// recorder may not see that statement. The refused case reads both rows back.
	committed := end == "commit"
	if begin < 0 || committed != (finish == "commit") {
		t.Errorf("backend %d: begin at %d, insert at %d, mark at %d, then %q; want one transaction, committed=%t",
			pid, begin, insert, mark, end, finish == "commit")
	}
}

func TestAnOwnWriteOnAThreadTheInboxDoesNotListWritesNoDismissal(t *testing.T) {
	t.Parallel()
	f := newOwnDismissFixture(t)
	path := "/api/v1/issues/" + f.issue + "/comments"
	for _, test := range []struct {
		name string
		own  func(*testing.T) (rootID, commentsPath, replyField string)
	}{
		{"answer", func(t *testing.T) (string, string, string) {
			ask := f.createAsk(t, "bob", "v1")
			answerAskForChange(t, f.handler, ask.ID, "alice", "Ship", nil)
			return ask.ID, path, "ask_id"
		}},
		{"approval review", func(t *testing.T) (string, string, string) {
			issue := createInteractionIssue(t, f.handler, "OWNH", "An approval without replies", "A spec")
			assignIssue(t, f.handler, issue.Key, "bob")
			ask := requestApproval(t, f.handler, issue.PrimaryArtifactID)
			reviewDocument(t, f.handler, issue.PrimaryArtifactID, "alice", "approved", "")
			f.answeredWrite(t, ask.ID)
			return ask.ID, "/api/v1/issues/" + issue.Key + "/comments", "ask_id"
		}},
		{"first reply to someone else's comment", func(t *testing.T) (string, string, string) {
			root := ownDismissComment(t, f.handler, path, map[string]any{"body": "Can it ship?"}, "bob")
			ownDismissComment(t, f.handler, path, map[string]any{"body": "It can.", "reply_to": root.ID}, "alice")
			return root.ID, path, "reply_to"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			root, comments, replyField := test.own(t)
			written := ownWrite{person: "alice", rootID: root}
			requireNoOwnDismissal(t, f, written)
			if slices.Contains(threadsInState(t, f.handler, "alice", myRepliesStateInbox), root) {
				t.Errorf("alice's Inbox lists %s before someone else replied", root)
			}
			ownDismissComment(t, f.handler, comments, map[string]any{"body": "Thanks.", replyField: root}, "bob")
			requireOwnDismissalCleared(t, f, written)
		})
	}
}
