package api

// issue_status_write_test.go holds the marked status write, POST
// /api/v2/issues/{key}/status-writes and the same route at /api/v1: a status write that carries a
// UUID of its caller's (write_id) and stores it on the write's own issue event, so the caller can
// tell its own write's event from any other. It is PATCH's status write in every other way: it
// writes through writeIssue, and it is refused where PATCH is refused.

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/testwait"
)

// markedStatusWriteProject is the project the tests of this file file their issues in.
const markedStatusWriteProject = "MARK"

// markedStatusWritePath is the marked status write's path at version ("v1" or "v2") for the issue
// key.
func markedStatusWritePath(version, key string) string {
	return "/api/" + version + "/issues/" + key + "/status-writes"
}

// markedStatusWriteBody is the body the Legion daemon sends: the status, the sequence it read, the
// write's UUID and the session it acts as.
func markedStatusWriteBody(status string, sequence int, writeID string) map[string]any {
	return map[string]any{
		"status": status, "expected_sequence": sequence, "write_id": writeID,
		"actor": daemonSessionOf(markedStatusWriteProject),
	}
}

// markedStatusWriteKey is the Idempotency-Key the daemon sends the write under:
// legion:status-write:<write_id>:<read_seq>:<key_round>.
func markedStatusWriteKey(writeID string, sequence, round int) string {
	return "legion:status-write:" + writeID + ":" + strconv.Itoa(sequence) + ":" + strconv.Itoa(round)
}

// sendMarkedStatusWrite sends body to the marked status write of key at version under the shared
// agent token, as a bearer that names its session in actor, and under the Idempotency-Key
// requestKey where it is not empty.
func sendMarkedStatusWrite(t *testing.T, handler http.Handler, version, key string, body map[string]any, requestKey string) *httptest.ResponseRecorder {
	t.Helper()
	request := newDispatchRequest(t, http.MethodPost, markedStatusWritePath(version, key), body, "")
	request.Header.Set("Authorization", "Bearer agent-token")
	if requestKey != "" {
		request.Header.Set(contracts.IdempotencyKeyHeader, requestKey)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// sendIssuePatch sends body to PATCH /api/<version>/issues/{key} under the shared agent token, as
// sendMarkedStatusWrite sends the marked write.
func sendIssuePatch(t *testing.T, handler http.Handler, version, key string, body map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	request := newDispatchRequest(t, http.MethodPatch, "/api/"+version+"/issues/"+key, body, "")
	request.Header.Set("Authorization", "Bearer agent-token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// markedStatusWriteRoute is the marked status write as the table mounts it at /api/v2.
func markedStatusWriteRoute(t *testing.T) apiRoute {
	t.Helper()
	for _, route := range (&server{}).routes() {
		if route.Method == http.MethodPost && route.Pattern == "/api/v2/issues/{key}/status-writes" {
			return route
		}
	}
	t.Fatal("the route table mounts no POST /api/v2/issues/{key}/status-writes")
	return apiRoute{}
}

// markedStatusWriteCode is the code the marked status write's row declares for condition.
func markedStatusWriteCode(t *testing.T, condition apicode.Condition) apicode.Code {
	t.Helper()
	for _, refusal := range markedStatusWriteRoute(t).Refusals {
		if refusal.Condition == condition {
			return refusal.Code
		}
	}
	t.Fatalf("the marked status write's row declares no code for %v", condition)
	return apicode.Code{}
}

// markedIssue files an issue of markedStatusWriteProject with no spec, as a person, so no
// settlement of a document appends to its log after it answers.
func markedIssue(t *testing.T, handler http.Handler, title string) model.Issue {
	t.Helper()
	return createdIssue(t, "file "+title, dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": markedStatusWriteProject, "title": title, "force": true,
	}, "alice"))
}

// markedIssueState is an issue's status and the sequence of its last event, as the database holds
// them, and how many events its log holds.
type markedIssueState struct {
	status  string
	lastSeq int
	events  int
}

func readMarkedIssueState(t *testing.T, database *store.Store, key string) markedIssueState {
	t.Helper()
	var state markedIssueState
	if err := database.Pool.QueryRow(context.Background(), `
		select status, last_seq, (select count(*) from events where issue_key = $1) from issues where key = $1
	`, key).Scan(&state.status, &state.lastSeq, &state.events); err != nil {
		t.Fatalf("read issue %s: %v", key, err)
	}
	return state
}

// markedLogEvent is one event of an issue's log as GET /api/v1/issues/{key}/events answers it.
type markedLogEvent struct {
	ID      int64           `json:"id"`
	Seq     int             `json:"seq"`
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

// writeIDOf is the write_id payload carries, and whether it carries the member at all.
func writeIDOf(t *testing.T, payload []byte) (string, bool) {
	t.Helper()
	var members map[string]json.RawMessage
	if err := json.Unmarshal(payload, &members); err != nil {
		t.Fatalf("decode the payload %s: %v", payload, err)
	}
	raw, carried := members["write_id"]
	if !carried {
		return "", false
	}
	var writeID string
	if err := json.Unmarshal(raw, &writeID); err != nil {
		t.Fatalf("decode the payload's write_id %s: %v", raw, err)
	}
	return writeID, true
}

// readMarkedLog is the whole of key's event log, oldest first, as GET /api/v1/issues/{key}/events
// answers it.
func readMarkedLog(t *testing.T, handler http.Handler, key string) []markedLogEvent {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+key+"/events?limit=200", nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("read the events of %s: status=%d body=%s", key, response.Code, response.Body.String())
	}
	return decodeBody[[]markedLogEvent](t, response)
}

// carryingWriteID is each event of log whose payload carries a write_id member.
func carryingWriteID(t *testing.T, log []markedLogEvent) []markedLogEvent {
	t.Helper()
	var carrying []markedLogEvent
	for _, event := range log {
		if _, carried := writeIDOf(t, event.Payload); carried {
			carrying = append(carrying, event)
		}
	}
	return carrying
}

// requireOneMarkedEvent fails t unless key's log holds exactly one event that carries a write_id:
// an issue.updated above sequence, carrying writeID and the status written. It answers that event.
func requireOneMarkedEvent(t *testing.T, handler http.Handler, key string, sequence int, writeID, status string) markedLogEvent {
	t.Helper()
	carrying := carryingWriteID(t, readMarkedLog(t, handler, key))
	if len(carrying) != 1 {
		t.Fatalf("%s's log holds %d events carrying a write_id, want the marked write's own alone: %+v", key, len(carrying), carrying)
	}
	marked := carrying[0]
	var payload struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(marked.Payload, &payload); err != nil {
		t.Fatalf("decode the marked event's payload %s: %v", marked.Payload, err)
	}
	if got, _ := writeIDOf(t, marked.Payload); marked.Type != "issue.updated" || got != writeID || marked.Seq <= sequence || payload.Status != status {
		t.Fatalf("the event carrying a write_id is %s at seq %d with write_id %q and status %q, want issue.updated above %d with write_id %s and status %s",
			marked.Type, marked.Seq, got, payload.Status, sequence, writeID, status)
	}
	return marked
}

// requirePublishedMarkedEvent reads published until the event of id, fails t unless it carries
// writeID, and fails t if an event of key published before it carries a write_id.
func requirePublishedMarkedEvent(t *testing.T, published <-chan model.Event, key string, id int64, writeID string) {
	t.Helper()
	for {
		event := testwait.Receive(t, "the marked write's event on the bus", published)
		if event.Type == "" {
			t.Fatal("the bus closed its subscription before the marked write's event was published")
		}
		if event.IssueKey == nil || *event.IssueKey != key {
			continue
		}
		payload, err := json.Marshal(event.Payload)
		if err != nil {
			t.Fatalf("encode the published payload of %s: %v", event.Type, err)
		}
		got, carried := writeIDOf(t, payload)
		if event.ID != id {
			if carried {
				t.Fatalf("the bus carried %s (event %d) with write_id %q: only the marked write's own event carries one", event.Type, event.ID, got)
			}
			continue
		}
		if event.Type != "issue.updated" || got != writeID {
			t.Fatalf("the bus carried the marked event as %s with write_id %q (carried %v), want issue.updated with write_id %s", event.Type, got, carried, writeID)
		}
		return
	}
}

// The marked status write stores its caller's UUID on the write's own issue.updated, at a sequence
// above the one the caller read, and on no other event, and the bus carries that event with it. A
// reopen of a closed issue restores the asks the close withdrew, and their ask.opened events come
// before the status event, so the marked event is not always the one right above the sequence read:
// they carry no write_id. A repeat under the same Idempotency-Key is the first answer again, and
// writes no second event.
func TestAMarkedStatusWriteStoresItsUUIDOnItsEventAndPublishesIt(t *testing.T) {
	t.Parallel()
	handler, database, deps := newTestServer(t, testServerOptions{})
	createReferenceAPIProject(t, handler, markedStatusWriteProject)

	t.Run("a move", func(t *testing.T) {
		issue := markedIssue(t, handler, "A move the daemon marks")
		before := readMarkedIssueState(t, database, issue.Key)
		writeID := uuid.NewString()
		requestKey := markedStatusWriteKey(writeID, before.lastSeq, 0)
		published, unsubscribe := deps.Events.Subscribe()
		defer unsubscribe()

		response := sendMarkedStatusWrite(t, handler, "v2", issue.Key, markedStatusWriteBody("todo", before.lastSeq, writeID), requestKey)
		if response.Code != http.StatusOK {
			t.Fatalf("the marked write: status=%d body=%s, want 200", response.Code, response.Body.String())
		}
		if echoed := response.Header().Get(contracts.IdempotencyKeyHeader); echoed != requestKey {
			t.Fatalf("the marked write names the key %q back, want %q: the keyed layer judged it", echoed, requestKey)
		}
		answered := decodeBody[model.Issue](t, response)
		marked := requireOneMarkedEvent(t, handler, issue.Key, before.lastSeq, writeID, "todo")
		if answered.Status != "todo" || answered.LastSeq != marked.Seq {
			t.Fatalf("the marked write answered status %s at last_seq %d, want todo at the marked event's %d", answered.Status, answered.LastSeq, marked.Seq)
		}
		requirePublishedMarkedEvent(t, published, issue.Key, marked.ID, writeID)

		again := sendMarkedStatusWrite(t, handler, "v2", issue.Key, markedStatusWriteBody("todo", before.lastSeq, writeID), requestKey)
		if again.Code != http.StatusOK || !replayed(again) || again.Body.String() != response.Body.String() {
			t.Fatalf("the repeat under the key answered %d %s (replayed %v), want the first answer replayed", again.Code, again.Body.String(), replayed(again))
		}
		if after := readMarkedIssueState(t, database, issue.Key); after.lastSeq != marked.Seq {
			t.Fatalf("after the repeat %s is at last_seq %d, want %d: the repeat wrote nothing", issue.Key, after.lastSeq, marked.Seq)
		}
		requireOneMarkedEvent(t, handler, issue.Key, before.lastSeq, writeID, "todo")
	})

	t.Run("a reopen of a closed issue with an open ask", func(t *testing.T) {
		issue := markedIssue(t, handler, "A reopen the daemon marks")
		ask := createAnswerListAsk(t, handler, issue.Key, "Is this still needed?")
		if closed := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]any{"status": "done"}, "alice"); closed.Code != http.StatusOK {
			t.Fatalf("close %s: status=%d body=%s", issue.Key, closed.Code, closed.Body.String())
		}
		before := readMarkedIssueState(t, database, issue.Key)
		writeID := uuid.NewString()
		published, unsubscribe := deps.Events.Subscribe()
		defer unsubscribe()

		response := sendMarkedStatusWrite(t, handler, "v1", issue.Key, markedStatusWriteBody("todo", before.lastSeq, writeID), markedStatusWriteKey(writeID, before.lastSeq, 0))
		if response.Code != http.StatusOK {
			t.Fatalf("the marked reopen: status=%d body=%s, want 200", response.Code, response.Body.String())
		}
		marked := requireOneMarkedEvent(t, handler, issue.Key, before.lastSeq, writeID, "todo")
		restored := false
		for _, event := range readMarkedLog(t, handler, issue.Key) {
			if event.Seq <= before.lastSeq || event.Type != "ask.opened" {
				continue
			}
			var payload struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(event.Payload, &payload); err != nil {
				t.Fatalf("decode the ask.opened payload %s: %v", event.Payload, err)
			}
			if payload.ID == ask.ID && event.Seq < marked.Seq {
				restored = true
			}
		}
		if !restored {
			t.Fatalf("the reopen wrote no ask.opened of %s between %d and the marked event at %d, want the restored ask's first", ask.ID, before.lastSeq, marked.Seq)
		}
		requirePublishedMarkedEvent(t, published, issue.Key, marked.ID, writeID)
	})
}

// A marked status write's body without write_id, with a write_id that is no UUID, without
// expected_sequence or without status is refused 400 with the code the route declares for it, at
// both versions, and writes no event and leaves the status as it was.
func TestAMarkedStatusWriteWithNoUUIDIsRefusedAndWritesNothing(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	createReferenceAPIProject(t, handler, markedStatusWriteProject)
	code := markedStatusWriteCode(t, apicode.StatusWriteInputInvalid)
	issue := markedIssue(t, handler, "A write with no UUID")
	before := readMarkedIssueState(t, database, issue.Key)
	whole := func() map[string]any { return markedStatusWriteBody("todo", before.lastSeq, uuid.NewString()) }
	without := func(member string) map[string]any {
		body := whole()
		delete(body, member)
		return body
	}
	withWriteID := func(writeID string) map[string]any {
		body := whole()
		body["write_id"] = writeID
		return body
	}
	for _, refused := range []struct {
		name   string
		bodies []map[string]any
	}{
		{"no write_id", []map[string]any{without("write_id"), withWriteID("")}},
		{"not a UUID", []map[string]any{
			withWriteID("write-1"),
			withWriteID("0b9c1e7a55f44d2e9a6b3c2f1d0e8a71"),
			withWriteID("{0b9c1e7a-55f4-4d2e-9a6b-3c2f1d0e8a71}"),
			withWriteID("00000000-0000-0000-0000-000000000000"),
		}},
		{"no expected_sequence", []map[string]any{without("expected_sequence")}},
		{"no status", []map[string]any{without("status")}},
	} {
		t.Run(refused.name, func(t *testing.T) {
			for _, body := range refused.bodies {
				for _, version := range []string{"v1", "v2"} {
					response := sendMarkedStatusWrite(t, handler, version, issue.Key, body, "")
					wantStatus, wantCode := code.Status(), code.Name()
					if version == "v1" {
						wantStatus, wantCode = code.V1Status(), code.V1Name()
					}
					if got, _ := refusalOf(t, response); response.Code != http.StatusBadRequest || response.Code != wantStatus || got != wantCode {
						t.Errorf("/api/%s with %v: status=%d body=%s, want 400 %s", version, body, response.Code, response.Body.String(), wantCode)
					}
					if after := readMarkedIssueState(t, database, issue.Key); after != before {
						t.Fatalf("/api/%s with %v left %s %+v, want it as it was, %+v", version, body, issue.Key, after, before)
					}
				}
			}
		})
	}
}

// A marked status write at a sequence the issue has moved past is answered as PATCH answers its
// status write at that sequence, at each version, and writes no event.
func TestAMarkedStatusWriteAtAStaleSequenceAnswersAsPatchAndWritesNoEvent(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	createReferenceAPIProject(t, handler, markedStatusWriteProject)
	issue := markedIssue(t, handler, "A write at a stale sequence")
	stale := readMarkedIssueState(t, database, issue.Key).lastSeq
	if moved := dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+issue.Key, map[string]any{"title": "Moved past the read"}, "alice"); moved.Code != http.StatusOK {
		t.Fatalf("move %s past its read: status=%d body=%s", issue.Key, moved.Code, moved.Body.String())
	}
	before := readMarkedIssueState(t, database, issue.Key)
	for _, version := range []string{"v1", "v2"} {
		marked := sendMarkedStatusWrite(t, handler, version, issue.Key, markedStatusWriteBody("todo", stale, uuid.NewString()), "")
		if after := readMarkedIssueState(t, database, issue.Key); after != before {
			t.Fatalf("the stale marked write at /api/%s left %s %+v, want it as it was, %+v", version, issue.Key, after, before)
		}
		patch := sendIssuePatch(t, handler, version, issue.Key, map[string]any{
			"status": "todo", "expected_sequence": stale, "actor": daemonSessionOf(markedStatusWriteProject),
		})
		markedCode, _ := refusalOf(t, marked)
		patchCode, _ := refusalOf(t, patch)
		if marked.Code != patch.Code || markedCode != patchCode {
			t.Errorf("at /api/%s the stale marked write answered %d %s and the stale PATCH %d %s, want one answer",
				version, marked.Code, marked.Body.String(), patch.Code, patch.Body.String())
		}
		if marked.Code != http.StatusConflict || markedCode != apicode.IssueChanged.Name() {
			t.Errorf("at /api/%s the stale marked write answered %d %s, want 409 %s", version, marked.Code, marked.Body.String(), apicode.IssueChanged.Name())
		}
	}
}

// A marked status write is refused to whom PATCH refuses its status write, with PATCH's answer,
// and writes nothing:
//
//   - with DISPATCH_LEGION_STATUS_SCOPE on, the shared token, which holds neither person nor
//     legion-status, on a Legion issue: 403 LEGION_STATUS_SCOPE_REQUIRED, where the daemon's broker
//     token, which holds legion-status, writes;
//   - a broker token that names one project, on an issue of a private project it does not name:
//     403 PROJECT_SCOPE, where a token that names that project writes. Such a token covers every
//     public project (access.CredentialCovers), so the route's own project check (its row's
//     Scope and ProjectOf) is the only thing that refuses it here.
func TestAMarkedStatusWriteRefusesWhomPatchRefuses(t *testing.T) {
	t.Parallel()

	t.Run("a credential without the Legion status scope", func(t *testing.T) {
		t.Parallel()
		rig := newLegionStatusRig(t, true)
		shared := rig.credential(t, legionSharedToken)
		// The body names the daemon's session, which the daemon's broker token proves and the
		// shared token, a bearer, only names.
		daemon := daemonSessionOf(brokerTestProject)
		bodyOf := func(sequence int) map[string]any {
			body := markedStatusWriteBody("todo", sequence, uuid.NewString())
			body["actor"] = daemon
			return body
		}
		for _, version := range []string{"v1", "v2"} {
			key := rig.issue(t, []string{"legion"}, "", "")
			before := readLegionIssue(t, rig.database, key)
			marked := shared.send(t, http.MethodPost, markedStatusWritePath(version, key), bodyOf(before.lastSeq))
			requireLegionStatusRefusal(t, marked)
			requireLegionIssueUnchanged(t, rig.database, key, before)
			patch := shared.send(t, http.MethodPatch, "/api/"+version+"/issues/"+key,
				map[string]any{"status": "todo", "expected_sequence": before.lastSeq, "actor": daemon})
			markedCode, _ := refusalOf(t, marked)
			patchCode, _ := refusalOf(t, patch)
			if marked.Code != patch.Code || markedCode != patchCode {
				t.Errorf("at /api/%s the shared token's marked write answered %d %s and its PATCH %d %s, want one answer",
					version, marked.Code, marked.Body.String(), patch.Code, patch.Body.String())
			}
			requireLegionIssueUnchanged(t, rig.database, key, before)
			taken := rig.credential(t, legionDaemonToken).send(t, http.MethodPost, markedStatusWritePath(version, key), bodyOf(before.lastSeq))
			if taken.Code != http.StatusOK || decodeBody[model.Issue](t, taken).Status != "todo" {
				t.Fatalf("at /api/%s the daemon's marked write answered %d %s, want 200 at todo", version, taken.Code, taken.Body.String())
			}
		}
	})

	t.Run("a credential scoped to another project, on an issue of a private project", func(t *testing.T) {
		t.Parallel()
		rig := newPrivateProjectRig(t, testServerOptions{})
		private := rig.issue(t, privateTestProject, "A private project's issue", nil)
		rig.makePrivate(t)
		for _, version := range []string{"v1", "v2"} {
			sequence := readMarkedIssueState(t, rig.database, private).lastSeq
			before := rig.written(t, private)
			marked := rig.send(t, scopedToken, http.MethodPost, markedStatusWritePath(version, private),
				map[string]any{"status": "todo", "expected_sequence": sequence, "write_id": uuid.NewString()})
			if after := rig.written(t, private); after != before {
				t.Errorf("at /api/%s the refused marked write changed %s to %s, want nothing written", version, before, after)
			}
			patch := rig.send(t, scopedToken, http.MethodPatch, "/api/"+version+"/issues/"+private,
				map[string]any{"status": "todo", "expected_sequence": sequence})
			if after := rig.written(t, private); after != before {
				t.Errorf("at /api/%s the refused PATCH changed %s to %s, want nothing written", version, before, after)
			}
			markedCode, _ := refusalOf(t, marked)
			patchCode, _ := refusalOf(t, patch)
			if marked.Code != patch.Code || markedCode != patchCode {
				t.Errorf("at /api/%s the scoped token's marked write answered %d %s and its PATCH %d %s, want one answer",
					version, marked.Code, marked.Body.String(), patch.Code, patch.Body.String())
			}
			if marked.Code != http.StatusForbidden || markedCode != apicode.ProjectScope.Name() {
				t.Errorf("at /api/%s the scoped token's marked write answered %d %s, want 403 %s", version, marked.Code, marked.Body.String(), apicode.ProjectScope.Name())
			}
			taken := rig.send(t, namingToken, http.MethodPost, markedStatusWritePath(version, private),
				map[string]any{"status": "todo", "expected_sequence": sequence, "write_id": uuid.NewString()})
			requireTaken(t, "at /api/"+version+" the marked write of the token that names the private project", taken, http.StatusOK)
		}
	})
}

// GET /api/v1 and GET /api/v2 each list the marked status write: one row served at both versions.
func TestTheRouteIndexListsTheMarkedStatusWrite(t *testing.T) {
	t.Parallel()
	handler := newTestHandler(t)
	v1 := dispatchRequest(t, handler, http.MethodGet, "/api/v1", nil, "")
	if v1.Code != http.StatusOK {
		t.Fatalf("GET /api/v1: status=%d body=%s", v1.Code, v1.Body.String())
	}
	listed := false
	for _, entry := range decodeBody[routeIndex](t, v1).Routes {
		listed = listed || entry.Method == http.MethodPost && entry.Path == "/api/v1/issues/{key}/status-writes"
	}
	if !listed {
		t.Errorf("GET /api/v1 lists no POST /api/v1/issues/{key}/status-writes")
	}
	v2 := dispatchRequest(t, handler, http.MethodGet, "/api/v2", nil, "")
	if v2.Code != http.StatusOK {
		t.Fatalf("GET /api/v2: status=%d body=%s", v2.Code, v2.Body.String())
	}
	listed = false
	for _, entry := range decodeBody[routeIndexV2](t, v2).Items {
		listed = listed || entry.Method == http.MethodPost && entry.Path == "/api/v2/issues/{key}/status-writes"
	}
	if !listed {
		t.Errorf("GET /api/v2 lists no POST /api/v2/issues/{key}/status-writes")
	}
}

// eventWriteIDsDown is the way back of the migration that holds each UUID to one event
// (20261207134734_event_write_ids), as an operator runs it by hand, in the store's embedded set.
const eventWriteIDsDown = "migrations/20261207134734_event_write_ids.down.sql"

// writeIDRow is one row of event_write_ids: a UUID, the event that carries it and its issue.
type writeIDRow struct {
	writeID  string
	eventID  int64
	issueKey string
}

// readWriteIDRows is every row of event_write_ids, in the order of their UUIDs.
func readWriteIDRows(t *testing.T, database *store.Store) []writeIDRow {
	t.Helper()
	rows, err := database.Pool.Query(context.Background(), `select write_id::text, event_id, issue_key from event_write_ids order by write_id`)
	if err != nil {
		t.Fatalf("read event_write_ids: %v", err)
	}
	defer rows.Close()
	var read []writeIDRow
	for rows.Next() {
		var row writeIDRow
		if err := rows.Scan(&row.writeID, &row.eventID, &row.issueKey); err != nil {
			t.Fatalf("read a row of event_write_ids: %v", err)
		}
		read = append(read, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read event_write_ids: %v", err)
	}
	return read
}

// markedWriteIDRig is a marked status write that landed: the issue it wrote, its state before the
// write, the write's UUID, its request key, its answer and the event that carries the UUID; and the
// code the route declares for a UUID an event already carries, and the round of the next request
// requireTaken sends, so each goes under a key of its own.
type markedWriteIDRig struct {
	handler  http.Handler
	database *store.Store
	code     apicode.Code
	issue    model.Issue
	before   markedIssueState
	writeID  string
	firstKey string
	first    *httptest.ResponseRecorder
	event    markedLogEvent
	round    int
}

// newMarkedWriteIDRig files an issue titled title and makes a marked write of it to todo, at the
// sequence it stands at, under a fresh UUID, which lands.
func newMarkedWriteIDRig(t *testing.T, handler http.Handler, database *store.Store, title string) *markedWriteIDRig {
	t.Helper()
	r := &markedWriteIDRig{handler: handler, database: database, code: markedStatusWriteCode(t, apicode.WriteIDCarried),
		issue: markedIssue(t, handler, title), writeID: uuid.NewString()}
	r.before = readMarkedIssueState(t, database, r.issue.Key)
	r.firstKey = markedStatusWriteKey(r.writeID, r.before.lastSeq, 0)
	r.first = sendMarkedStatusWrite(t, handler, "v2", r.issue.Key, markedStatusWriteBody("todo", r.before.lastSeq, r.writeID), r.firstKey)
	if r.first.Code != http.StatusOK {
		t.Fatalf("the first marked write: status=%d body=%s, want 200", r.first.Code, r.first.Body.String())
	}
	r.event = requireOneMarkedEvent(t, handler, r.issue.Key, r.before.lastSeq, r.writeID, "todo")
	return r
}

// requireTaken sends, at each version, a marked write of key with the UUID id at the sequence key
// stands at now, under a key of its own, as a caller's new request goes (the sequence it read and
// a round no earlier request of the UUID took), and fails t unless each is refused with the code
// the route declares for a UUID an event already carries and leaves key as it was.
func (r *markedWriteIDRig) requireTaken(t *testing.T, key, id string) {
	t.Helper()
	for _, version := range []string{"v1", "v2"} {
		was := readMarkedIssueState(t, r.database, key)
		r.round++
		response := sendMarkedStatusWrite(t, r.handler, version, key, markedStatusWriteBody("backlog", was.lastSeq, id),
			markedStatusWriteKey(id, was.lastSeq, r.round))
		wantStatus, wantCode := r.code.Status(), r.code.Name()
		if version == "v1" {
			wantStatus, wantCode = r.code.V1Status(), r.code.V1Name()
		}
		if got, _ := refusalOf(t, response); response.Code != http.StatusConflict || response.Code != wantStatus || got != wantCode {
			t.Fatalf("/api/%s: the marked write of %s with the UUID %s, which an event of %s carries, answered %d %s, want 409 %s",
				version, key, id, r.issue.Key, response.Code, response.Body.String(), wantCode)
		}
		if after := readMarkedIssueState(t, r.database, key); after != was {
			t.Fatalf("/api/%s: the refused marked write left %s %+v, want it as it was, %+v", version, key, after, was)
		}
	}
}

// requireOneRow fails t unless event_write_ids holds the first write's one row, naming its event.
func (r *markedWriteIDRig) requireOneRow(t *testing.T) {
	t.Helper()
	if rows, want := readWriteIDRows(t, r.database), []writeIDRow{{writeID: r.writeID, eventID: r.event.ID, issueKey: r.issue.Key}}; !slices.Equal(rows, want) {
		t.Fatalf("event_write_ids holds %+v, want %+v: the UUID's one row, naming its event", rows, want)
	}
}

// A marked status write whose UUID an event already carries is refused 409 with the code the
// route declares for it, at each version, and writes no event and leaves the status as it was:
// on the issue whose event carries the UUID, at the sequence that issue stands at now and under a
// request key of its own, and on another issue, with the UUID in upper case too, which is the same
// UUID. A repeat of the first write under its own Idempotency-Key is still that write's stored
// answer, and event_write_ids holds the UUID's one row, naming its event.
//
// The subtests run in order and do not call t.Parallel: each reads the issues as the ones before
// it left them.
func TestAMarkedStatusWriteWhoseUUIDAnEventCarriesIsRefusedAndWritesNoEvent(t *testing.T) {
	t.Parallel()
	handler, database, _ := newTestServer(t, testServerOptions{})
	createReferenceAPIProject(t, handler, markedStatusWriteProject)
	r := newMarkedWriteIDRig(t, handler, database, "A write whose UUID its own event carries")
	other := markedIssue(t, handler, "An issue a copy of that UUID names")

	t.Run("on the issue its event is on, at the sequence the issue stands at now", func(t *testing.T) {
		r.requireTaken(t, r.issue.Key, r.writeID)
		requireOneMarkedEvent(t, handler, r.issue.Key, r.before.lastSeq, r.writeID, "todo")
	})
	t.Run("on another issue, in lower and in upper case", func(t *testing.T) {
		r.requireTaken(t, other.Key, r.writeID)
		r.requireTaken(t, other.Key, strings.ToUpper(r.writeID))
		if carrying := carryingWriteID(t, readMarkedLog(t, handler, other.Key)); len(carrying) != 0 {
			t.Fatalf("%s's log holds %d events carrying a write_id, want none: %+v", other.Key, len(carrying), carrying)
		}
	})
	t.Run("a repeat of the first write under its own key", func(t *testing.T) {
		was := readMarkedIssueState(t, database, r.issue.Key)
		again := sendMarkedStatusWrite(t, handler, "v2", r.issue.Key, markedStatusWriteBody("todo", r.before.lastSeq, r.writeID), r.firstKey)
		if again.Code != http.StatusOK || !replayed(again) || again.Body.String() != r.first.Body.String() {
			t.Fatalf("the repeat under the first key answered %d %s (replayed %v), want the first answer replayed", again.Code, again.Body.String(), replayed(again))
		}
		if after := readMarkedIssueState(t, database, r.issue.Key); after != was {
			t.Fatalf("the repeat left %s %+v, want it as it was, %+v", r.issue.Key, after, was)
		}
	})
	t.Run("event_write_ids holds the UUID's one row", r.requireOneRow)
}

// The way back of event_write_ids by hand (20261207134734_event_write_ids.down.sql), run on a
// database whose table holds one UUID, refuses with SQLSTATE 55000, saying that the events that
// carry the UUIDs stay and that a copy of one would land on a second event, and leaves the table,
// its row and the migration's version row; a marked status write that then reuses that UUID, at
// the sequence its issue stands at and under a request key of its own, is refused 409 still, at
// each version, and writes no event.
func TestAMarkedStatusWriteReusingAUUIDIsRefusedStillAfterTheWayBackOfItsTableRefuses(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	handler, database, _ := newTestServer(t, testServerOptions{})
	createReferenceAPIProject(t, handler, markedStatusWriteProject)
	r := newMarkedWriteIDRig(t, handler, database, "A write whose UUID outlives the way back")
	r.requireOneRow(t)

	down, err := fs.ReadFile(store.Migrations(), eventWriteIDsDown)
	if err != nil {
		t.Fatalf("read %s: %v", eventWriteIDsDown, err)
	}
	_, err = database.Pool.Exec(ctx, string(down))
	var refusal *pgconn.PgError
	if !errors.As(err, &refusal) || refusal.Code != "55000" ||
		!strings.Contains(refusal.Message, "the events that carry them stay") || !strings.Contains(refusal.Message, "a second event") {
		t.Fatalf("the way back over the UUID's row: %v, want SQLSTATE 55000 saying the events that carry the UUIDs stay and a copy would land on a second event", err)
	}
	r.requireOneRow(t)
	var recorded bool
	if err := database.Pool.QueryRow(ctx, `select exists (select 1 from schema_migrations where version = 20261207134734)`).Scan(&recorded); err != nil {
		t.Fatalf("read whether 20261207134734 is recorded: %v", err)
	}
	if !recorded {
		t.Fatal("schema_migrations no longer records 20261207134734 after the refused way back")
	}
	r.requireTaken(t, r.issue.Key, r.writeID)
	requireOneMarkedEvent(t, handler, r.issue.Key, r.before.lastSeq, r.writeID, "todo")
}
