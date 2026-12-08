package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

func createThreadComment(t testing.TB, handler http.Handler, issueKey string, input map[string]any, login string) model.Comment {
	t.Helper()
	var response *httptest.ResponseRecorder
	if login == "" {
		response = sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issueKey+"/comments", input)
	} else {
		response = dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issueKey+"/comments", input, login)
	}
	if response.Code != http.StatusCreated {
		t.Fatalf("create comment: status=%d body=%s", response.Code, response.Body.String())
	}
	return decodeBody[model.Comment](t, response)
}
func TestMentionedCommentDeliversAndProjectsResolvedMention(t *testing.T) {
	t.Parallel()
	clock := clocktest.Held()
	sent := []map[string]any{}
	const planner = `"session_id":"s1","title":"planner","capabilities":["aside","btw","steer"]`
	const sessions = `[{` + planner + `}]`
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/registry/s1":
			// last_seen is read on the server's clock, which is held, where writeSessionRecord's
			// default reads the wall clock; the two agree until the test moves that clock.
			writeSessionRecord(t, w, fmt.Sprintf(`[{%s,"last_seen":%d}]`, planner, clock.Now().UnixMilli()), "s1")
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sessions":
			_, _ = w.Write([]byte(sessions))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/messages/send":
			var input map[string]any
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				t.Errorf("decode listener delivery: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			sent = append(sent, input)
			_, _ = w.Write([]byte(`{"event_id":"mention-envelope","recipient":"s1"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer listener.Close()
	handler, database := newTargetedMessageHandlerOn(t, listener.URL, clock)
	issue := createInteractionIssue(t, handler, "TEST", "Comment mentions", "before")

	response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"body": "Please inspect this.", "mentions": []map[string]any{{"target": "session:s1"}},
	}, "alice")
	if response.Code != http.StatusCreated {
		t.Fatalf("create mentioned comment: status=%d body=%s", response.Code, response.Body.String())
	}
	var created struct {
		ID       string `json:"id"`
		Mentions []struct {
			Target    string  `json:"target"`
			Delivery  string  `json:"delivery"`
			SessionID *string `json:"session_id"`
		} `json:"mentions"`
		Deliveries []struct {
			Target string `json:"target"`
			State  string `json:"state"`
		} `json:"deliveries"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode created comment: %v", err)
	}
	if len(created.Mentions) != 1 || created.Mentions[0].Target != "session:s1" ||
		created.Mentions[0].Delivery != "steer" || created.Mentions[0].SessionID == nil ||
		*created.Mentions[0].SessionID != "s1" {
		t.Fatalf("created mentions = %#v, want the resolved default-steer session mention", created.Mentions)
	}
	if len(created.Deliveries) != 1 || created.Deliveries[0].Target != "session:s1" ||
		created.Deliveries[0].State != "pending" {
		t.Fatalf("created deliveries = %#v, want one pending session:s1 attempt", created.Deliveries)
	}
	if settled := settledCommentDeliveries(t, database, created.ID); len(settled) != 1 ||
		settled[0].Target != "session:s1" || settled[0].State != "sent" {
		t.Fatalf("settled deliveries = %#v, want one sent session:s1 attempt", settled)
	}
	if len(sent) != 1 {
		t.Fatalf("listener sends = %#v, want exactly one mention delivery", sent)
	}
	frame, ok := sent[0]["payload"].(string)
	if !ok {
		t.Fatalf("listener payload = %#v, want JSON frame", sent[0])
	}
	var delivered struct {
		Event struct {
			Type    string `json:"type"`
			Payload struct {
				ID       string `json:"id"`
				Mentions []struct {
					Target    string  `json:"target"`
					Delivery  string  `json:"delivery"`
					SessionID *string `json:"session_id"`
				} `json:"mentions"`
			} `json:"payload"`
		} `json:"event"`
		Delivery struct {
			Attempt int    `json:"attempt"`
			Mode    string `json:"mode"`
			Comment string `json:"comment_id"`
			Target  string `json:"target"`
		} `json:"delivery"`
	}
	if err := json.Unmarshal([]byte(frame), &delivered); err != nil {
		t.Fatalf("decode mention delivery frame: %v", err)
	}
	if delivered.Event.Type != "comment.created" || delivered.Event.Payload.ID != created.ID ||
		len(delivered.Event.Payload.Mentions) != 1 || delivered.Event.Payload.Mentions[0].SessionID == nil ||
		*delivered.Event.Payload.Mentions[0].SessionID != "s1" || delivered.Delivery.Attempt != 1 ||
		delivered.Delivery.Mode != "steer" || delivered.Delivery.Comment != created.ID ||
		delivered.Delivery.Target != "session:s1" {
		t.Fatalf("mention delivery frame = %#v", delivered)
	}

	reloaded := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issue.Key+"/comments", nil, "alice")
	if reloaded.Code != http.StatusOK {
		t.Fatalf("reload comments: status=%d body=%s", reloaded.Code, reloaded.Body.String())
	}
	var comments []struct {
		ID       string `json:"id"`
		Mentions []struct {
			Target string `json:"target"`
		} `json:"mentions"`
		Deliveries []struct {
			State string `json:"state"`
		} `json:"deliveries"`
	}
	if err := json.Unmarshal(reloaded.Body.Bytes(), &comments); err != nil {
		t.Fatalf("decode reloaded comments: %v", err)
	}
	if len(comments) != 1 || comments[0].ID != created.ID || len(comments[0].Mentions) != 1 ||
		comments[0].Mentions[0].Target != "session:s1" || len(comments[0].Deliveries) != 1 ||
		comments[0].Deliveries[0].State != "sent" {
		t.Fatalf("reloaded comments = %#v, want projected mention and sent delivery", comments)
	}
	events := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issue.Key+"/events", nil, "alice")
	if events.Code != http.StatusOK || !strings.Contains(events.Body.String(), `"type":"comment.delivery"`) {
		t.Fatalf("mention delivery event: status=%d body=%s", events.Code, events.Body.String())
	}
}

func TestTheIssueCommentListKeepsMentionsAndAttemptsInOrder(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "SIDE", "Comment mentions and attempts", "A spec")
	comment := createThreadComment(t, handler, issue.Key, map[string]any{"body": "Check this."}, "alice")

	// The stored rows include one mention with no attempts, one with two attempts,
	// and an attempt with no mention. Insert them out of the order the list answers.
	if _, err := database.Pool.Exec(t.Context(), `
		with mentions as (
			insert into comment_mentions (comment_id, target, delivery, resolved_session_id)
			values ($1, 'session:s2', 'aside', 's2'), ($1, 'role:reviewer', 'steer', null)
		)
		insert into comment_deliveries (comment_id, target, attempt, delivery, session_id, state)
		values ($1, 'session:s2', 2, 'btw', 's3', 'sent'),
		       ($1, 'session:s2', 1, 'aside', 's2', 'failed'),
		       ($1, 'session:s1', 3, 'steer', null, 'failed')
	`, comment.ID); err != nil {
		t.Fatalf("seed the comment's mentions and attempts: %v", err)
	}

	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issue.Key+"/comments", nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("list comments: status=%d body=%s", response.Code, response.Body.String())
	}
	comments := decodeBody[[]model.Comment](t, response)
	if len(comments) != 1 || comments[0].ID != comment.ID {
		t.Fatalf("listed comments = %#v, want only %s", comments, comment.ID)
	}
	got := comments[0]
	if len(got.Mentions) != 2 || got.Mentions[0].Target != "role:reviewer" || got.Mentions[0].SessionID != nil ||
		got.Mentions[1].Target != "session:s2" || deref(got.Mentions[1].SessionID) != "s2" {
		t.Errorf("listed mentions = %#v, want role:reviewer then session:s2 (resolved to s2), once each", got.Mentions)
	}
	if len(got.Deliveries) != 3 {
		t.Fatalf("listed deliveries = %#v, want all three attempts", got.Deliveries)
	}
	for index, want := range []struct {
		target, session string
		attempt         int
	}{{"session:s1", "", 3}, {"session:s2", "s2", 1}, {"session:s2", "s3", 2}} {
		attempt := got.Deliveries[index]
		if attempt.CommentID != comment.ID || attempt.Target != want.target ||
			attempt.Attempt != want.attempt || deref(attempt.SessionID) != want.session {
			t.Errorf("delivery %d = %#v, want %s attempt %d with session %q", index, attempt, want.target, want.attempt, want.session)
		}
	}
}

func readThreadComment(t *testing.T, handler http.Handler, id string) model.Comment {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/comments/"+id, nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("read comment: status=%d body=%s", response.Code, response.Body.String())
	}
	return decodeBody[struct {
		Comment model.Comment `json:"comment"`
	}](t, response).Comment
}

func commentEventTypes(t *testing.T, handler http.Handler, issueKey string) []string {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issueKey+"/events", nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("list events: status=%d body=%s", response.Code, response.Body.String())
	}
	var events []struct {
		Type string `json:"type"`
	}
	if err := json.NewDecoder(response.Body).Decode(&events); err != nil {
		t.Fatalf("decode events: %v", err)
	}
	types := make([]string, 0, len(events))
	for _, event := range events {
		types = append(types, event.Type)
	}
	return types
}

func countCommentRows(t *testing.T, handler http.Handler, issueKey string) int {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+issueKey+"/comments", nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("list comments: status=%d body=%s", response.Code, response.Body.String())
	}
	var comments []model.Comment
	if err := json.NewDecoder(response.Body).Decode(&comments); err != nil {
		t.Fatalf("decode comments: %v", err)
	}
	return len(comments)
}

func TestReopenCommentClearsResolutionAndReprojects(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "TEST", "Reopen comment", "before")
	root := createThreadComment(t, handler, issue.Key, map[string]any{
		"body": "resolve this", "anchor": map[string]any{"artifact": "spec", "quote": "before"}, "actor": sessionActor(),
	}, "")

	resolved := dispatchRequest(t, handler, http.MethodPost, "/api/v1/comments/"+root.ID+"/resolve", nil, "alice")
	if resolved.Code != http.StatusOK {
		t.Fatalf("resolve comment: status=%d body=%s", resolved.Code, resolved.Body.String())
	}
	if projection := loadMarkProjection(t, database, issue.PrimaryArtifactID, root.ID); projection["resolved"] != true {
		t.Fatalf("resolved mark projection = %#v, want resolved", projection)
	}

	forbidden := sessionRequest(t, handler, http.MethodPost, "/api/v1/comments/"+root.ID+"/reopen", map[string]any{"actor": sessionActor()})
	if forbidden.Code != http.StatusForbidden || !strings.Contains(forbidden.Body.String(), `"code":"`+apicode.OAuthScopeRequired.V1Name()+`"`) {
		t.Fatalf("the shared token's reopen: status=%d body=%s, want 403 %s", forbidden.Code, forbidden.Body.String(), apicode.OAuthScopeRequired.V1Name())
	}
	reopened := dispatchRequest(t, handler, http.MethodPost, "/api/v1/comments/"+root.ID+"/reopen", nil, "bob")
	if reopened.Code != http.StatusOK {
		t.Fatalf("reopen comment: status=%d body=%s", reopened.Code, reopened.Body.String())
	}
	stored := readThreadComment(t, handler, root.ID)
	if stored.Resolved || stored.ResolvedBy != nil || stored.ResolvedAt != nil {
		t.Fatalf("reopened comment = %#v, want unresolved without resolution metadata", stored)
	}
	if projection := loadMarkProjection(t, database, issue.PrimaryArtifactID, root.ID); projection["resolved"] != false {
		t.Fatalf("reopened mark projection = %#v, want unresolved", projection)
	}
	if !strings.Contains(strings.Join(commentEventTypes(t, handler, issue.Key), ","), "comment.reopened") {
		t.Fatalf("event log is missing comment.reopened")
	}

	reply := createThreadComment(t, handler, issue.Key, map[string]any{"body": "reply", "reply_to": root.ID}, "alice")
	invalid := dispatchRequest(t, handler, http.MethodPost, "/api/v1/comments/"+reply.ID+"/reopen", nil, "bob")
	if invalid.Code != http.StatusBadRequest || !strings.Contains(invalid.Body.String(), `"code":"INVALID_COMMENT"`) || !strings.Contains(invalid.Body.String(), "reopen the thread root") {
		t.Fatalf("reopen reply: status=%d body=%s", invalid.Code, invalid.Body.String())
	}
}

func TestReplyToResolvedRootReopensIt(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Reply reopens root", "before")
	root := createThreadComment(t, handler, issue.Key, map[string]any{"body": "root"}, "alice")
	if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/comments/"+root.ID+"/resolve", nil, "alice"); response.Code != http.StatusOK {
		t.Fatalf("resolve root: status=%d body=%s", response.Code, response.Body.String())
	}

	reply := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"body": "new reply", "reply_to": root.ID,
	}, "bob")
	if reply.Code != http.StatusCreated {
		t.Fatalf("reply to resolved root: status=%d body=%s", reply.Code, reply.Body.String())
	}
	stored := readThreadComment(t, handler, root.ID)
	if stored.Resolved || stored.ResolvedBy != nil || stored.ResolvedAt != nil {
		t.Fatalf("root after reply = %#v, want unresolved without resolution metadata", stored)
	}
	types := strings.Join(commentEventTypes(t, handler, issue.Key), ",")
	if !strings.Contains(types, "comment.created") || !strings.Contains(types, "comment.reopened") {
		t.Fatalf("reply event log = %s, want comment.created and comment.reopened", types)
	}
}

// Accepting or rejecting a suggestion takes its mark out of the document. A reply still joins
// that thread, and it leaves the decision as it was: who decided it and when, with no reopen.
func TestReplyToADecidedSuggestionLandsAndKeepsTheDecision(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"accept", "reject"} {
		t.Run(action, func(t *testing.T) {
			t.Parallel()
			handler := newTestHandler(t)
			issue := createInteractionIssue(t, handler, "TEST", "Reply after "+action, "The quick brown fox")
			root := createThreadComment(t, handler, issue.Key, map[string]any{
				"body": "Use red.", "anchor": map[string]any{"artifact": "spec", "quote": "brown"},
				"suggestion": map[string]string{"replace_with": "red"}, "actor": sessionActor(),
			}, "")
			decided := dispatchRequest(t, handler, http.MethodPost, "/api/v1/comments/"+root.ID+"/"+action, map[string]any{}, "alice")
			if decided.Code != http.StatusOK {
				t.Fatalf("%s suggestion: status=%d body=%s", action, decided.Code, decided.Body.String())
			}

			reply := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
				"body": "After the decision", "reply_to": root.ID,
			}, "bob")
			if reply.Code != http.StatusCreated {
				t.Fatalf("reply after %s: status=%d body=%s", action, reply.Code, reply.Body.String())
			}
			stored := readThreadComment(t, handler, root.ID)
			if !stored.Resolved || stored.ResolvedBy == nil || stored.ResolvedBy.ID != "alice" || stored.ResolvedAt == nil {
				t.Fatalf("root after the reply = %#v, want still resolved by alice", stored)
			}
			if stored.Suggestion == nil || stored.Suggestion.Accepted == nil || *stored.Suggestion.Accepted != (action == "accept") {
				t.Fatalf("root's suggestion after the reply = %#v, want the %s kept", stored.Suggestion, action)
			}
			if types := strings.Join(commentEventTypes(t, handler, issue.Key), ","); strings.Contains(types, "comment.reopened") {
				t.Fatalf("event log after the reply = %s, want no comment.reopened", types)
			}
		})
	}
}

func TestReplyToNestedCommentUsesThreadRoot(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Thread root replies", "before")
	root := createThreadComment(t, handler, issue.Key, map[string]any{"body": "root"}, "alice")
	reply := createThreadComment(t, handler, issue.Key, map[string]any{"body": "first reply", "reply_to": root.ID}, "bob")

	nested := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"body": "nested reply", "reply_to": reply.ID,
	}, "alice")
	if nested.Code != http.StatusCreated {
		t.Fatalf("reply to nested comment: status=%d body=%s", nested.Code, nested.Body.String())
	}
	created := decodeBody[model.Comment](t, nested)
	if created.ReplyTo == nil || *created.ReplyTo != root.ID {
		t.Fatalf("nested reply reply_to = %#v, want root %q", created.ReplyTo, root.ID)
	}
	if created.AskID != nil {
		t.Fatalf("nested reply ask_id = %#v, want nil", created.AskID)
	}
	if rows := countCommentRows(t, handler, issue.Key); rows != 3 {
		t.Fatalf("comments after nested reply = %d, want 3", rows)
	}
}

func TestReplyToAskClarificationContinuesAskThread(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Ask clarification", "before")
	askResponse := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/asks", map[string]any{
		"question": "Which approach?", "actor": sessionActor(),
	})
	if askResponse.Code != http.StatusCreated {
		t.Fatalf("create ask: status=%d body=%s", askResponse.Code, askResponse.Body.String())
	}
	ask := decodeBody[model.Ask](t, askResponse)
	clarification := createThreadComment(t, handler, issue.Key, map[string]any{
		"body": "What does that change?", "ask_id": ask.ID,
	}, "alice")

	reply := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"body": "It changes the delivery contract.", "reply_to": clarification.ID, "actor": sessionActor(),
	})
	if reply.Code != http.StatusCreated {
		t.Fatalf("reply to clarification: status=%d body=%s", reply.Code, reply.Body.String())
	}
	created := decodeBody[model.Comment](t, reply)
	if created.AskID == nil || *created.AskID != ask.ID {
		t.Fatalf("clarification reply ask_id = %#v, want %q", created.AskID, ask.ID)
	}
	if created.ReplyTo != nil {
		t.Fatalf("clarification reply reply_to = %#v, want nil", created.ReplyTo)
	}

	read := dispatchRequest(t, handler, http.MethodGet, "/api/v1/asks/"+ask.ID, nil, "alice")
	if read.Code != http.StatusOK {
		t.Fatalf("read ask thread: status=%d body=%s", read.Code, read.Body.String())
	}
	thread := decodeBody[struct {
		Replies []model.Comment `json:"replies"`
	}](t, read)
	if len(thread.Replies) != 2 || thread.Replies[0].ID != clarification.ID || thread.Replies[1].ID != created.ID {
		t.Fatalf("ask replies = %#v, want clarification then reply", thread.Replies)
	}
}

// resolveAskAs closes an open ask through the resolve route as an agent does, with the kind given.
func resolveAskAs(kind string) func(t *testing.T, handler http.Handler, issueKey, askID string) {
	return func(t *testing.T, handler http.Handler, _, askID string) {
		t.Helper()
		if response := sessionRequest(t, handler, http.MethodPost, "/api/v1/asks/"+askID+"/resolve", map[string]any{
			"kind": kind, "reason": "Settled elsewhere.", "actor": sessionActor(),
		}); response.Code != http.StatusOK {
			t.Fatalf("resolve the ask as %s: status=%d body=%s", kind, response.Code, response.Body.String())
		}
	}
}

// The conversation under a question goes on however the question closed: answered, resolved,
// retracted, declined by a person, or withdrawn by its issue's close. A reply naming the ask joins
// its thread, a person's and an agent's alike, and records no turn even when the request asks for
// one, since only an open ask has a turn to hand over (commentThreadTarget.replyTurn): the reply
// carries none, its comment.created names the ask's state and no ask_waiting_on, and the ask's
// WaitingOn stays empty. The ask stays closed as it was.
func TestAReplyUnderAClosedAskJoinsItsThreadAndRecordsNoTurn(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name string
		// close takes the open ask askID on issueKey to the state and resolution kind below.
		close func(t *testing.T, handler http.Handler, issueKey, askID string)
		state string
		// kind is the resolution's kind, "" for an ask that closed with no resolution.
		kind string
	}{
		{
			name: "answered",
			close: func(t *testing.T, handler http.Handler, _, askID string) {
				t.Helper()
				if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+askID+"/answer", map[string]any{
					"text": "Yes.",
				}, "alice"); response.Code != http.StatusOK {
					t.Fatalf("answer the ask: status=%d body=%s", response.Code, response.Body.String())
				}
			},
			state: "answered",
		},
		{name: "resolved", close: resolveAskAs("resolved"), state: "resolved", kind: "resolved"},
		{name: "retracted", close: resolveAskAs("retracted"), state: "resolved", kind: "retracted"},
		{
			name: "declined",
			close: func(t *testing.T, handler http.Handler, _, askID string) {
				t.Helper()
				if response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+askID+"/decline", map[string]any{
					"note": "Not mine to say.",
				}, "alice"); response.Code != http.StatusOK {
					t.Fatalf("decline the ask: status=%d body=%s", response.Code, response.Body.String())
				}
			},
			state: "resolved",
			kind:  "declined",
		},
		{
			name: "withdrawn by the issue's close",
			close: func(t *testing.T, handler http.Handler, issueKey, _ string) {
				t.Helper()
				closeIssue(t, handler, issueKey)
			},
			state: "resolved",
			kind:  "withdrawn",
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			handler := newTestHandler(t)
			issue := createInteractionIssue(t, handler, "TEST", "Closed asks", "before")
			askID := openTurnAsk(t, handler, issue.Key, "Which transport?")
			row.close(t, handler, issue.Key, askID)

			comments := "/api/v1/issues/" + issue.Key + "/comments"
			replies := []struct {
				who  string
				send func() *httptest.ResponseRecorder
			}{
				{"a person's", func() *httptest.ResponseRecorder {
					return dispatchRequest(t, handler, http.MethodPost, comments, map[string]any{
						"body": "One more thing.", "ask_id": askID, "turn": "agent",
					}, "alice")
				}},
				{"an agent's", func() *httptest.ResponseRecorder {
					return sessionRequest(t, handler, http.MethodPost, comments, map[string]any{
						"body": "Noted, and the transport stays.", "ask_id": askID, "turn": "agent", "actor": sessionActor(),
					})
				}},
			}
			var replyIDs []string
			for _, reply := range replies {
				response := reply.send()
				if response.Code != http.StatusCreated {
					t.Fatalf("%s reply: status=%d body=%s", reply.who, response.Code, response.Body.String())
				}
				created := decodeBody[model.Comment](t, response)
				if created.AskID == nil || *created.AskID != askID {
					t.Fatalf("%s reply ask_id = %#v, want %q", reply.who, created.AskID, askID)
				}
				if created.Turn != nil {
					t.Fatalf("%s reply turn = %q, want none under a closed ask", reply.who, *created.Turn)
				}
				payload := latestCommentCreatedPayload(t, handler, issue.Key)
				if _, present := payload["ask_waiting_on"]; present || payload["ask_state"] != row.state || payload["turn"] != nil {
					t.Fatalf("%s reply's comment.created = %#v, want ask_state %s with no turn and no ask_waiting_on",
						reply.who, payload, row.state)
				}
				replyIDs = append(replyIDs, created.ID)
			}

			read := dispatchRequest(t, handler, http.MethodGet, "/api/v1/asks/"+askID, nil, "alice")
			if read.Code != http.StatusOK {
				t.Fatalf("read the ask: status=%d body=%s", read.Code, read.Body.String())
			}
			thread := decodeBody[struct {
				Ask     model.Ask       `json:"ask"`
				Replies []model.Comment `json:"replies"`
			}](t, read)
			kind := ""
			if thread.Ask.Resolution != nil {
				kind = thread.Ask.Resolution.Kind
			}
			if thread.Ask.State != row.state || kind != row.kind || thread.Ask.WaitingOn != "" {
				t.Fatalf("the ask after its replies = state %q resolution kind %q waiting_on %q, want state %q kind %q waiting_on empty",
					thread.Ask.State, kind, thread.Ask.WaitingOn, row.state, row.kind)
			}
			if len(thread.Replies) != len(replyIDs) {
				t.Fatalf("the ask's replies = %#v, want %v", thread.Replies, replyIDs)
			}
			for index, stored := range thread.Replies {
				if stored.ID != replyIDs[index] || stored.AskID == nil || *stored.AskID != askID || stored.Turn != nil {
					t.Fatalf("the ask's reply %d = %#v, want %s under ask %s with no turn", index, stored, replyIDs[index], askID)
				}
			}
		})
	}
}

func TestCreateCommentSeparatesMalformedAndWrongOwnerThreadIDs(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Thread IDs", "before")
	otherResponse := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]string{
		"project": "TEST", "title": "Other owner", "spec": "before",
	}, "alice")
	if otherResponse.Code != http.StatusCreated {
		t.Fatalf("create other issue: status=%d body=%s", otherResponse.Code, otherResponse.Body.String())
	}
	other := decodeBody[struct {
		Key string `json:"key"`
	}](t, otherResponse)
	foreignComment := createThreadComment(t, handler, other.Key, map[string]any{"body": "other"}, "alice")
	foreignAskResponse := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+other.Key+"/asks", map[string]any{
		"question": "Other ask?", "actor": sessionActor(),
	})
	if foreignAskResponse.Code != http.StatusCreated {
		t.Fatalf("create foreign ask: status=%d body=%s", foreignAskResponse.Code, foreignAskResponse.Body.String())
	}
	foreignAsk := decodeBody[model.Ask](t, foreignAskResponse)

	cases := []struct {
		name    string
		input   map[string]any
		code    string
		message string
	}{
		{
			name:    "short reply_to",
			input:   map[string]any{"body": "reply", "reply_to": "aabbccdd"},
			code:    "INVALID_COMMENT",
			message: "reply_to must be a full comment id",
		},
		{
			name:    "wrong-owner reply_to",
			input:   map[string]any{"body": "reply", "reply_to": foreignComment.ID},
			code:    "INVALID_COMMENT",
			message: "reply_to must identify a comment on this owner",
		},
		{
			name:    "short ask_id",
			input:   map[string]any{"body": "reply", "ask_id": "aabbccdd"},
			code:    "ASK_ID_INPUT",
			message: "ask IDs are UUIDs; use the full ask ID; this issue's open asks: none",
		},
		{
			name:    "wrong-owner ask_id",
			input:   map[string]any{"body": "reply", "ask_id": foreignAsk.ID},
			code:    "INVALID_COMMENT",
			message: "ask_id must identify an ask on this owner",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", testCase.input, "alice")
			if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), `"code":"`+testCase.code+`"`) || !strings.Contains(response.Body.String(), testCase.message) {
				t.Fatalf("invalid thread id: status=%d body=%s", response.Code, response.Body.String())
			}
		})
	}
	if rows := countCommentRows(t, handler, issue.Key); rows != 0 {
		t.Fatalf("comments after rejected thread ids = %d, want 0", rows)
	}
}

func TestCommentReplyToNumberedAskListsOpenAsks(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Reply target", "A spec")
	first := createEditableAsk(t, handler, issue.Key)
	second := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/asks", map[string]any{
		"question": "Which rollout?", "actor": sessionActor(),
	})
	if second.Code != http.StatusCreated {
		t.Fatalf("create second ask: status=%d body=%s", second.Code, second.Body.String())
	}
	secondAsk := decodeBody[model.Ask](t, second)

	response := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", map[string]any{
		"body": "I recommend the first option.", "ask_id": "12", "actor": sessionActor(),
	})
	want := "ask IDs are UUIDs; use the full ask ID; this issue's open asks: " + first.ID[:8] + "… Which implementation?, " + secondAsk.ID[:8] + "… Which rollout?"
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), `"code":"ASK_ID_INPUT"`) || !strings.Contains(response.Body.String(), want) {
		t.Fatalf("reply to numbered ask: status=%d body=%s, want 400 ASK_ID_INPUT %q", response.Code, response.Body.String(), want)
	}
}

func TestCreateCommentRejectsReplySuggestions(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	issue := createInteractionIssue(t, handler, "TEST", "Reply suggestions", "before")
	root := createThreadComment(t, handler, issue.Key, map[string]any{"body": "root"}, "alice")
	askResponse := sessionRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/asks", map[string]any{
		"question": "Which approach?", "actor": sessionActor(),
	})
	if askResponse.Code != http.StatusCreated {
		t.Fatalf("create ask: status=%d body=%s", askResponse.Code, askResponse.Body.String())
	}
	ask := decodeBody[model.Ask](t, askResponse)

	for _, testCase := range []struct {
		name  string
		input map[string]any
	}{
		{
			name: "comment reply",
			input: map[string]any{
				"body": "suggestion", "reply_to": root.ID, "suggestion": map[string]any{"replace_with": "replacement"},
			},
		},
		{
			name: "ask reply",
			input: map[string]any{
				"body": "suggestion", "ask_id": ask.ID, "suggestion": map[string]any{"replace_with": "replacement"},
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			response := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+issue.Key+"/comments", testCase.input, "alice")
			if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), `"code":"INVALID_COMMENT"`) || !strings.Contains(response.Body.String(), "replies cannot carry suggestions") {
				t.Fatalf("reply suggestion: status=%d body=%s", response.Code, response.Body.String())
			}
		})
	}
}

func TestEditCommentIsAuthorOnly(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "TEST", "Edit comment", "before")
	comment := createThreadComment(t, handler, issue.Key, map[string]any{
		"body": "before edit", "anchor": map[string]any{"artifact": "spec", "quote": "before"},
	}, "alice")

	edited := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/comments/"+comment.ID, map[string]string{"body": "after edit"}, "alice")
	if edited.Code != http.StatusOK {
		t.Fatalf("edit comment: status=%d body=%s", edited.Code, edited.Body.String())
	}
	updated := decodeBody[model.Comment](t, edited)
	if updated.Body != "after edit" || updated.EditedAt == nil {
		t.Fatalf("edited comment = %#v, want updated body and edited_at", updated)
	}
	if projection := loadMarkProjection(t, database, issue.PrimaryArtifactID, comment.ID); projection["text"] != "after edit" {
		t.Fatalf("edited mark projection = %#v, want updated text", projection)
	}
	if !strings.Contains(strings.Join(commentEventTypes(t, handler, issue.Key), ","), "comment.edited") {
		t.Fatalf("event log is missing comment.edited")
	}

	other := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/comments/"+comment.ID, map[string]string{"body": "bob edit"}, "bob")
	if other.Code != http.StatusForbidden || !strings.Contains(other.Body.String(), `"code":"NOT_AUTHOR"`) {
		t.Fatalf("edit by another user: status=%d body=%s", other.Code, other.Body.String())
	}
	// The route names no person scope since INFRA-1523, so a session reaches it: one that is
	// not the author is refused for that, and not for what its credential is.
	bearer := sessionRequest(t, handler, http.MethodPatch, "/api/v1/comments/"+comment.ID, map[string]any{
		"body": "agent edit", "actor": sessionActor(),
	})
	if bearer.Code != http.StatusForbidden || !strings.Contains(bearer.Body.String(), `"code":"`+apicode.NotAuthor.V1Name()+`"`) {
		t.Fatalf("a session edits a person's comment: status=%d body=%s, want 403 %s", bearer.Code, bearer.Body.String(), apicode.NotAuthor.V1Name())
	}
	stored := readThreadComment(t, handler, comment.ID)
	if stored.Body != "after edit" {
		t.Fatalf("comment after rejected edits = %q, want %q", stored.Body, "after edit")
	}

	// The session arms: the authoring session edits its own comment, and a second session of
	// the one shared credential is refused it.
	agents := createThreadComment(t, handler, issue.Key, map[string]any{
		"body": "the session's first body", "actor": sessionActor(),
	}, "")
	author := sessionRequest(t, handler, http.MethodPatch, "/api/v1/comments/"+agents.ID, map[string]any{
		"body": "the session's second body", "actor": sessionActor(),
	})
	if author.Code != http.StatusOK {
		t.Fatalf("the authoring session edits its own comment: status=%d body=%s", author.Code, author.Body.String())
	}
	if own := decodeBody[model.Comment](t, author); own.Body != "the session's second body" || own.EditedAt == nil {
		t.Fatalf("the session's edit = %#v, want the new body and edited_at", own)
	}
	second := sessionRequest(t, handler, http.MethodPatch, "/api/v1/comments/"+agents.ID, map[string]any{
		"body": "another session's edit", "actor": map[string]any{"kind": "session", "id": "session-fedcba9876543210"},
	})
	if second.Code != http.StatusForbidden || !strings.Contains(second.Body.String(), `"code":"NOT_AUTHOR"`) {
		t.Fatalf("a second session edits it: status=%d body=%s, want 403 NOT_AUTHOR", second.Code, second.Body.String())
	}
	if held := readThreadComment(t, handler, agents.ID); held.Body != "the session's second body" {
		t.Fatalf("the session's comment after the refused edit = %q, want its own second body", held.Body)
	}
}

// A comment an earlier build stored keeps its author's login in the case that build wrote it, and
// no backfill rewrites it. The edit compares the stored author with the caller through
// model.Actor.SameAs, which reads a person's id in its canonical form on both sides, so alice
// edits the comment stored under "Alice" as her own. The comment is written by the route and its
// author then restated under "Alice", in case only, as such a build stored it.
func TestACommentStoredUnderAnotherCaseIsEditableByItsAuthor(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "TEST", "Edit a comment stored in another case", "before")
	comment := createThreadComment(t, handler, issue.Key, map[string]any{"body": "before edit"}, "alice")
	if moved, err := database.Pool.Exec(context.Background(),
		`update comments set author = jsonb_set(author, '{id}', '"Alice"') where id = $1`, comment.ID); err != nil {
		t.Fatalf("store the comment under \"Alice\": %v", err)
	} else if moved.RowsAffected() != 1 {
		t.Fatalf("restated %d comment(s) with id %s, want the comment", moved.RowsAffected(), comment.ID)
	}

	edited := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/comments/"+comment.ID, map[string]string{"body": "after edit"}, "alice")
	if edited.Code != http.StatusOK {
		t.Fatalf("alice's edit of the comment stored under \"Alice\" answers %d, want 200: the author is compared in its canonical form", edited.Code)
	}
	if stored := readThreadComment(t, handler, comment.ID); stored.Body != "after edit" {
		t.Fatalf("the comment stored under \"Alice\" reads %q after alice's edit, want %q", stored.Body, "after edit")
	}
}

func TestResolveRecordsWhoAndWhen(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "TEST", "Resolution metadata", "before")
	// resolved_at is the resolving transaction's now() (ledger.Now), so it is bracketed by two
	// readings of the database's clock: one before the first resolve, one after each.
	started := databaseNow(t, database.Pool)

	assertResolution := func(name string, comment model.Comment, actor model.Actor) {
		t.Helper()
		if !comment.Resolved || comment.ResolvedBy == nil || *comment.ResolvedBy != actor || comment.ResolvedAt == nil {
			t.Fatalf("%s result = %#v, want resolved by %#v with a timestamp", name, comment, actor)
		}
		resolvedAt, err := time.Parse(time.RFC3339Nano, *comment.ResolvedAt)
		if after := databaseNow(t, database.Pool); err != nil || resolvedAt.Before(started) || resolvedAt.After(after) {
			t.Fatalf("%s resolved_at = %q (%v), want the resolve's moment on the database's clock, between %s and %s",
				name, *comment.ResolvedAt, err, started, after)
		}
	}

	comment := createThreadComment(t, handler, issue.Key, map[string]any{"body": "resolve", "actor": sessionActor()}, "")
	resolved := sessionRequest(t, handler, http.MethodPost, "/api/v1/comments/"+comment.ID+"/resolve", map[string]any{"actor": sessionActor()})
	if resolved.Code != http.StatusOK {
		t.Fatalf("resolve comment: status=%d body=%s", resolved.Code, resolved.Body.String())
	}
	assertResolution("resolve", decodeBody[model.Comment](t, resolved), model.Actor{Kind: "session", ID: "session-0123456789abcdef"})

	acceptedSuggestion := createThreadComment(t, handler, issue.Key, map[string]any{
		"body": "accept", "anchor": map[string]any{"artifact": "spec", "quote": "before"}, "suggestion": map[string]string{"replace_with": "after"}, "actor": sessionActor(),
	}, "")
	accepted := dispatchRequest(t, handler, http.MethodPost, "/api/v1/comments/"+acceptedSuggestion.ID+"/accept", nil, "alice")
	if accepted.Code != http.StatusOK {
		t.Fatalf("accept suggestion: status=%d body=%s", accepted.Code, accepted.Body.String())
	}
	assertResolution("accept", decodeBody[model.Comment](t, accepted), model.Actor{Kind: "user", ID: "alice", Proven: true})

	rejectedSuggestion := createThreadComment(t, handler, issue.Key, map[string]any{
		"body": "reject", "suggestion": map[string]string{"replace_with": "ignored"}, "actor": sessionActor(),
	}, "")
	rejected := dispatchRequest(t, handler, http.MethodPost, "/api/v1/comments/"+rejectedSuggestion.ID+"/reject", nil, "bob")
	if rejected.Code != http.StatusOK {
		t.Fatalf("reject suggestion: status=%d body=%s", rejected.Code, rejected.Body.String())
	}
	assertResolution("reject", decodeBody[model.Comment](t, rejected), model.Actor{Kind: "user", ID: "bob", Proven: true})
}

// What the API writes for a stored instant is the same text whatever zone the host runs in. The
// dashboard and the browser tests compare these as strings - two replies written in one second
// are ordered by their text, and opening an agent row marks read through a reply's own
// created_at - so a host in another zone answering "2026-10-01T17:00:01.12-07:00" where this one
// answers "2026-10-02T00:00:01.12Z" is a different server to every one of those readers.
func TestAPIWritesStoredTimestampsInUTC(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	issue := createInteractionIssue(t, handler, "TEST", "Timestamps", "The quick brown fox")
	comment := createThreadComment(t, handler, issue.Key, map[string]any{"body": "written first"}, "alice")
	const written = "2026-10-02T00:00:01.12Z"
	if _, err := database.Pool.Exec(context.Background(),
		`update comments set created_at = $2::timestamptz where id = $1`, comment.ID, written,
	); err != nil {
		t.Fatalf("stamp the comment: %v", err)
	}

	read := dispatchRequest(t, handler, http.MethodGet, "/api/v1/comments/"+comment.ID, nil, "alice")
	if read.Code != http.StatusOK {
		t.Fatalf("read the comment: status=%d body=%s", read.Code, read.Body.String())
	}
	if !strings.Contains(read.Body.String(), `"created_at":"`+written+`"`) {
		t.Fatalf("the comment reads back as %s, want created_at %q", read.Body.String(), written)
	}
	// The zone the value carries, which is what decides the text above on a host in any zone.
	if got := decodeBody[model.Comment](t, read).CreatedAt.Location(); got != time.UTC {
		t.Fatalf("created_at carries %s, want %s", got, time.UTC)
	}
}
