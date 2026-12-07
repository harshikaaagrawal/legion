package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// collaboratorsAnswer is GET /api/v1/issues/{key}/collaborators as a reader decodes it.
type collaboratorsAnswer struct {
	IssueKey string `json:"issue_key"`
	People   []struct {
		Kind    string   `json:"kind"`
		Login   string   `json:"login"`
		Reasons []string `json:"reasons"`
		LastAt  *string  `json:"last_at"`
	} `json:"people"`
	Agents []struct {
		Kind      string   `json:"kind"`
		SessionID string   `json:"session_id"`
		Title     *string  `json:"title"`
		Reasons   []string `json:"reasons"`
		LastAt    *string  `json:"last_at"`
		Legion    *struct {
			Role       string  `json:"role"`
			RoleToken  string  `json:"role_token"`
			StartedAt  string  `json:"started_at"`
			ReplacedBy *string `json:"replaced_by"`
			ReplacedAt *string `json:"replaced_at"`
		} `json:"legion"`
	} `json:"agents"`
	LegionRegistry string `json:"legion_registry"`
}

// person is the row for login, failing the test when there is not exactly one.
func (a collaboratorsAnswer) person(t *testing.T, login string) (reasons []string, lastAt *string) {
	t.Helper()
	found := 0
	for _, row := range a.People {
		if row.Login == login {
			found++
			reasons, lastAt = row.Reasons, row.LastAt
		}
	}
	if found != 1 {
		t.Fatalf("people hold %d rows for %s, want 1: %+v", found, login, a.People)
	}
	return reasons, lastAt
}

func (a collaboratorsAnswer) logins() []string {
	logins := make([]string, len(a.People))
	for index, row := range a.People {
		logins[index] = row.Login
	}
	return logins
}

func (a collaboratorsAnswer) sessionIDs() []string {
	ids := make([]string, len(a.Agents))
	for index, row := range a.Agents {
		ids[index] = row.SessionID
	}
	return ids
}

// collaboratorsListenerKind is how a collaboratorsListener answers what is not a session lookup.
type collaboratorsListenerKind int

const (
	// listenerRefusing fails the test on any request but a session lookup: nothing a test that runs
	// beside it does asks the listener anything else.
	listenerRefusing collaboratorsListenerKind = iota
	// listenerFailing answers 503, as a listener with no NATS responder does.
	listenerFailing
	// listenerHolding answers no request at all, a session lookup included, until the test ends,
	// and the server's client gives each request 100 ms.
	listenerHolding
)

// collaboratorsListener is the Envoy listener a collaborators test runs beside. It counts every
// request it is sent, and answers a session lookup "no live session", as a listener does for a
// session that is not running (a claim asks about the holder it would replace), unless it holds
// every request (listenerHolding). It serves no Legion agent registry: the view reads an issue's
// Legion agents from Dispatch's own records and asks the listener nothing.
type collaboratorsListener struct {
	kind     collaboratorsListenerKind
	mu       sync.Mutex
	requests int
}

// serve starts l for the length of t and answers the options of a server that calls it.
func (l *collaboratorsListener) serve(t *testing.T) testServerOptions {
	t.Helper()
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		l.requests++
		l.mu.Unlock()
		session, lookup := strings.CutPrefix(r.URL.Path, "/v1/registry/")
		switch {
		case l.kind == listenerHolding:
			select {
			case <-release:
			case <-r.Context().Done():
			}
		case lookup:
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "no live session " + session})
		case l.kind == listenerFailing:
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "nats: no responders available for request"})
		default:
			t.Errorf("the listener was asked %s %s", r.Method, r.URL.String())
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })
	options := testServerOptions{envoyURL: server.URL}
	if l.kind == listenerHolding {
		options.envoyTimeout = 100 * time.Millisecond
	}
	return options
}

// requestCount is how many requests l was sent, none for a nil l, a deployment that configured no
// listener.
func (l *collaboratorsListener) requestCount() int {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.requests
}

// roleRecordedAt is the time the stored set records for role, failing the test when it holds no
// such role.
func roleRecordedAt(t *testing.T, stored issueRoleHolders, role string) time.Time {
	t.Helper()
	for _, holder := range stored.Holders {
		if holder.Role == role {
			return holder.RecordedAt
		}
	}
	t.Fatalf("the stored set %+v holds no %s", stored, role)
	return time.Time{}
}

func readCollaborators(t *testing.T, handler http.Handler, key string) collaboratorsAnswer {
	t.Helper()
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/"+key+"/collaborators", nil, "alice")
	if response.Code != http.StatusOK {
		t.Fatalf("read collaborators: status=%d body=%s", response.Code, response.Body.String())
	}
	answer := decodeBody[collaboratorsAnswer](t, response)
	if answer.IssueKey != key {
		t.Fatalf("collaborators issue_key = %q, want %q", answer.IssueKey, key)
	}
	for _, row := range answer.People {
		if row.Kind != "user" {
			t.Fatalf("person %s has kind %q, want user", row.Login, row.Kind)
		}
	}
	for _, row := range answer.Agents {
		if row.Kind != "session" {
			t.Fatalf("agent %s has kind %q, want session", row.SessionID, row.Kind)
		}
	}
	return answer
}

// insertIssueEvent appends one event row to key's log as an older server stored it, with an empty
// payload (insertEventRow).
func insertIssueEvent(t *testing.T, database *store.Store, key, eventType, actor string, at time.Time) {
	t.Helper()
	insertEventRow(t, database, key, eventType, actor, "{}", at)
}

// insertEventRow appends one event of eventType to key's log by SQL, as the actor actorJSON spells
// and with the payload payloadJSON spells, at the time at. It takes the issue's next sequence, so a
// later write through the broker still takes the one after, and notifies nobody, as an event the
// broker appends quietly.
func insertEventRow(t *testing.T, database *store.Store, key, eventType, actorJSON, payloadJSON string, at time.Time) {
	t.Helper()
	if _, err := database.Pool.Exec(context.Background(), `
		with next as (update issues set last_seq = last_seq + 1 where key = $1 returning last_seq)
		insert into events (issue_key, seq, type, actor, payload, notify, created_at)
		select $1, last_seq, $2, $3::jsonb, $4::jsonb, false, $5 from next
	`, key, eventType, actorJSON, payloadJSON, at); err != nil {
		t.Fatalf("insert a %s event on %s: %v", eventType, key, err)
	}
}

// wantStatus fails unless response answered status, and answers it.
func wantStatus(t *testing.T, what string, response *httptest.ResponseRecorder, status int) *httptest.ResponseRecorder {
	t.Helper()
	if response.Code != status {
		t.Fatalf("%s: status=%d body=%s, want %d", what, response.Code, response.Body.String(), status)
	}
	return response
}

// Every source names its collaborator through the real write routes: the assignee, a claim, an
// anchored comment on the issue's spec, a message, an ask and its answer, a document edit, and
// the role holders the issue's daemon published, the tester held by one session and the reviewer
// by one session and then by another; a session that holds a role and also posted is one agent
// carrying both; the daemon's lifecycle writer is nobody.
func TestIssueCollaboratorsListsEverySourceOncePerPersonAndSession(t *testing.T) {
	t.Parallel()
	listener := &collaboratorsListener{}
	handler, database, _ := newTestServer(t, listener.serve(t))
	seedPeople(t, database, "carol")
	issue := createInteractionIssue(t, handler, "TEST", "Collaborators", "The quick brown fox")
	key := issue.Key
	// Each publication waits for the database's clock to pass the last one's, so each pair it adds
	// starts after every pair before it.
	testerAt := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "tester", Session: "ses-tester"}}), "tester")
	awaitDatabasePast(t, database, testerAt)
	oldReviewerAt := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{
		{Role: "tester", Session: "ses-tester"}, {Role: "reviewer", Session: "ses-old-reviewer"},
	}), "reviewer")
	awaitDatabasePast(t, database, oldReviewerAt)
	newReviewerAt := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{
		{Role: "tester", Session: "ses-tester"}, {Role: "reviewer", Session: "ses-new-reviewer"},
	}), "reviewer")

	wantStatus(t, "claim", bearerRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/claim", map[string]any{
		"actor": claimActorBody("ses-claimer", "Implementer worker"),
	}), http.StatusOK)
	wantStatus(t, "bob's anchored comment", dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/comments", map[string]any{
		"body": "Why brown?", "anchor": map[string]any{"artifact": "spec", "quote": "brown"},
	}, "bob"), http.StatusCreated)
	wantStatus(t, "carol's message", dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/messages", map[string]any{
		"body": "A note from carol",
	}, "carol"), http.StatusCreated)
	wantStatus(t, "the tester's message", bearerRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/messages", map[string]any{
		"body": "Tests pass", "actor": claimActorBody("ses-tester", "stamped tester title"),
	}), http.StatusCreated)
	wantStatus(t, "the daemon's message", bearerRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/messages", map[string]any{
		"body": "Legion moved the issue", "actor": map[string]any{"kind": "session", "id": "legion-daemon:TEST"},
	}), http.StatusCreated)
	asked := bearerRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/asks", map[string]any{
		"question": "Ship it?", "actor": map[string]any{"kind": "session", "id": "ses-asker"},
	})
	wantStatus(t, "ask", asked, http.StatusCreated)
	askID := decodeBody[struct {
		ID string `json:"id"`
	}](t, asked).ID
	wantStatus(t, "alice's answer", dispatchRequest(t, handler, http.MethodPost, "/api/v1/asks/"+askID+"/answer", map[string]any{
		"text": "Yes",
	}, "alice"), http.StatusOK)
	wantStatus(t, "document edit", bearerRequest(t, handler, http.MethodPost, "/api/v1/artifacts/"+issue.PrimaryArtifactID+"/edits", map[string]any{
		"ops": []map[string]string{{"op": "replace", "find": "quick", "with": "slow"}}, "actor": map[string]any{"kind": "session", "id": "ses-editor"},
	}), http.StatusOK)

	sentBefore := listener.requestCount()
	answer := readCollaborators(t, handler, key)
	if answer.LegionRegistry != "ok" {
		t.Fatalf("legion_registry = %q, want ok", answer.LegionRegistry)
	}
	if got := listener.requestCount() - sentBefore; got != 0 {
		t.Fatalf("the collaborators read sent the listener %d requests, want none", got)
	}
	if got, want := answer.logins(), []string{"alice", "carol", "bob"}; !slices.Equal(got, want) {
		t.Fatalf("people = %v, want %v (newest last_at first)", got, want)
	}
	for login, want := range map[string][]string{
		"alice": {"assignee", "answered"},
		"bob":   {"posted"},
		"carol": {"posted"},
	} {
		reasons, lastAt := answer.person(t, login)
		if !slices.Equal(reasons, want) {
			t.Fatalf("%s reasons = %v, want %v", login, reasons, want)
		}
		if lastAt == nil {
			t.Fatalf("%s has no last_at", login)
		}
	}

	if got, want := answer.sessionIDs(), []string{
		"ses-tester", "ses-new-reviewer", "ses-old-reviewer", "ses-editor", "ses-asker", "ses-claimer",
	}; !slices.Equal(got, want) {
		t.Fatalf("agents = %v, want %v: the role holders by role, each role newest first, then the others newest first, no daemon", got, want)
	}
	tester, newReviewer, oldReviewer, editor, asker, claimer := answer.Agents[0], answer.Agents[1], answer.Agents[2], answer.Agents[3], answer.Agents[4], answer.Agents[5]
	token := func(role string) string { return "legion-test-" + strings.ToLower(key) + "-" + role }
	if tester.Legion == nil || tester.Legion.Role != "tester" || tester.Legion.RoleToken != token("tester") ||
		tester.Legion.StartedAt != timestampValue(testerAt) || tester.Legion.ReplacedBy != nil || tester.Legion.ReplacedAt != nil {
		t.Fatalf("tester legion = %+v, want tester %s since %s, replaced by none", tester.Legion, token("tester"), timestampValue(testerAt))
	}
	if tester.Title == nil || *tester.Title != "stamped tester title" {
		t.Fatalf("tester title = %v, want the title it stamped", tester.Title)
	}
	if !slices.Equal(tester.Reasons, []string{"posted"}) || tester.LastAt == nil {
		t.Fatalf("tester, who posted and holds a role: reasons=%v last_at=%v", tester.Reasons, tester.LastAt)
	}
	if newReviewer.Legion == nil || newReviewer.Legion.Role != "reviewer" || newReviewer.Legion.RoleToken != token("reviewer") ||
		newReviewer.Legion.StartedAt != timestampValue(newReviewerAt) || newReviewer.Legion.ReplacedBy != nil || newReviewer.Legion.ReplacedAt != nil ||
		len(newReviewer.Reasons) != 0 || newReviewer.LastAt != nil || newReviewer.Title != nil {
		t.Fatalf("the current reviewer = %+v legion %+v, want the reviewer since %s, replaced by none, with no events and no title",
			newReviewer, newReviewer.Legion, timestampValue(newReviewerAt))
	}
	if oldReviewer.Legion == nil || oldReviewer.Legion.Role != "reviewer" || oldReviewer.Legion.RoleToken != token("reviewer") ||
		oldReviewer.Legion.StartedAt != timestampValue(oldReviewerAt) ||
		oldReviewer.Legion.ReplacedBy == nil || *oldReviewer.Legion.ReplacedBy != "ses-new-reviewer" ||
		oldReviewer.Legion.ReplacedAt == nil || *oldReviewer.Legion.ReplacedAt != timestampValue(newReviewerAt) {
		t.Fatalf("the replaced reviewer's legion = %+v, want the reviewer since %s, replaced by ses-new-reviewer at its start %s",
			oldReviewer.Legion, timestampValue(oldReviewerAt), timestampValue(newReviewerAt))
	}
	if !slices.Equal(editor.Reasons, []string{"posted"}) || editor.Legion != nil {
		t.Fatalf("editor = %+v", editor)
	}
	if !slices.Equal(asker.Reasons, []string{"posted"}) || asker.Legion != nil {
		t.Fatalf("asker = %+v", asker)
	}
	if !slices.Equal(claimer.Reasons, []string{"claimed"}) || claimer.Legion != nil {
		t.Fatalf("claimer = %+v", claimer)
	}
	if claimer.Title == nil || *claimer.Title != "Implementer worker" {
		t.Fatalf("claimer title = %v, want the newest stamped title", claimer.Title)
	}

	// An agent token reads it as a person does.
	read := sessionRequest(t, handler, http.MethodGet, "/api/v1/issues/"+key+"/collaborators", nil)
	if read.Code != http.StatusOK || decodeBody[collaboratorsAnswer](t, read).LegionRegistry != "ok" {
		t.Fatalf("agent read: status=%d body=%s", read.Code, read.Body.String())
	}
}

// Each event type that makes its actor a collaborator gives the reason it means, a person's and a
// session's alike; an event of any other type makes nobody one, the role holders' change, which
// the same read reads for its pairs, among them.
func TestIssueCollaboratorsTakesEachEventTypesReason(t *testing.T) {
	t.Parallel()
	handler, database := newTestHandlerWithStore(t)
	key := createInteractionIssue(t, handler, "TEST", "Event types", "spec").Key
	wantStatus(t, "unassign", dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{"assignee": nil}, "alice"), http.StatusOK)
	at := time.Date(2026, 10, 26, 12, 0, 0, 0, time.UTC)
	want := map[string]string{
		"issue.claimed":    "claimed",
		"comment.created":  "posted",
		"message.created":  "posted",
		"ask.opened":       "posted",
		"artifact.version": "posted",
		"comment.answered": "posted",
		"message.answered": "posted",
		"ask.answered":     "answered",
	}
	for eventType := range want {
		id := strings.ReplaceAll(eventType, ".", "-")
		insertIssueEvent(t, database, key, eventType, `{"kind":"user","id":"`+id+`@example.com"}`, at)
		insertIssueEvent(t, database, key, eventType, `{"kind":"session","id":"ses-`+id+`"}`, at)
	}
	for _, eventType := range []string{"issue.created", "issue.updated", "issue.released", "comment.resolved", "ask.resolved", "ask.edited", "artifact.created", "message.delivery", "issue.role_holders_changed"} {
		insertIssueEvent(t, database, key, eventType, `{"kind":"user","id":"bystander@example.com"}`, at)
		insertIssueEvent(t, database, key, eventType, `{"kind":"session","id":"ses-bystander"}`, at)
	}
	insertIssueEvent(t, database, key, "comment.created", `{"kind":"system","id":"architecture-importer"}`, at)

	answer := readCollaborators(t, handler, key)
	if len(answer.People) != len(want) || len(answer.Agents) != len(want) {
		t.Fatalf("people %v and agents %v, want one of each per collaborator event type (%d)", answer.logins(), answer.sessionIDs(), len(want))
	}
	for eventType, reason := range want {
		id := strings.ReplaceAll(eventType, ".", "-")
		reasons, lastAt := answer.person(t, id+"@example.com")
		if !slices.Equal(reasons, []string{reason}) || lastAt == nil || *lastAt != "2026-10-26T12:00:00Z" {
			t.Fatalf("the %s person: reasons=%v last_at=%v, want [%s] at 2026-10-26T12:00:00Z", eventType, reasons, lastAt, reason)
		}
		index := slices.Index(answer.sessionIDs(), "ses-"+id)
		if index < 0 || !slices.Equal(answer.Agents[index].Reasons, []string{reason}) {
			t.Fatalf("the %s session: %v, want reasons [%s]", eventType, answer.sessionIDs(), reason)
		}
	}
}

// One login is one person whatever case and spacing its rows were stored in, its reasons and its
// newest time gathered from all of them; a session acting for a person's token is an agent, not
// that person; the daemon's lifecycle writer is left out under any project. A session that takes a
// role back is that role's current holder while keeping its first start time, a session that
// moves from one role to another is one row carrying its current role, and two sessions the stored
// set names for one role are both current holders of it, the one whose claim does not work the
// role's step among them.
func TestIssueCollaboratorsFoldsLoginsAndSortsSessions(t *testing.T) {
	t.Parallel()
	handler, database, deps := newTestServer(t, testServerOptions{})
	key := createInteractionIssue(t, handler, "TEST", "Login case", "spec").Key
	wantStatus(t, "assign bob", dispatchRequest(t, handler, http.MethodPatch, "/api/v1/issues/"+key, map[string]any{"assignee": "bob"}, "alice"), http.StatusOK)
	early := time.Date(2026, 10, 26, 9, 0, 0, 0, time.UTC)
	late := early.Add(time.Hour)
	insertIssueEvent(t, database, key, "comment.created", `{"kind":"user","id":" Bob "}`, early)
	insertIssueEvent(t, database, key, "ask.answered", `{"kind":"user","id":"BOB"}`, late)
	insertIssueEvent(t, database, key, "issue.claimed", `{"kind":"user","id":"bob"}`, early)
	insertIssueEvent(t, database, key, "message.created", `{"kind":"session","id":"ses-owned","owner":"carol@example.com"}`, early)
	insertIssueEvent(t, database, key, "message.created", `{"kind":"session","id":"legion-daemon:TEST"}`, late)
	insertIssueEvent(t, database, key, "issue.claimed", `{"kind":"session","id":"legion-daemon:OTHER"}`, late)

	answer := readCollaborators(t, handler, key)
	if got := answer.logins(); !slices.Equal(got, []string{"bob"}) {
		t.Fatalf("people = %v, want bob alone: the assignee and his rows in any case, and no token owner", got)
	}
	reasons, lastAt := answer.person(t, "bob")
	if !slices.Equal(reasons, []string{"assignee", "claimed", "posted", "answered"}) {
		t.Fatalf("bob reasons = %v, want every reason in order", reasons)
	}
	if lastAt == nil || *lastAt != "2026-10-26T10:00:00Z" {
		t.Fatalf("bob last_at = %v, want his newest row's", lastAt)
	}
	if got := answer.sessionIDs(); !slices.Equal(got, []string{"ses-owned"}) {
		t.Fatalf("agents = %v, want the owned session and no daemon writer", got)
	}
	if answer.LegionRegistry != "ok" {
		t.Fatalf("legion_registry = %q with no listener configured, want ok", answer.LegionRegistry)
	}

	t.Run("a session that takes a role back is current", func(t *testing.T) {
		t.Parallel()
		key := createInteractionIssue(t, handler, "TAKE", "Role take-back", "spec").Key
		firstA := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "architect", Session: "ses-a"}}), "architect")
		awaitDatabasePast(t, database, firstA)
		atB := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "architect", Session: "ses-b"}}), "architect")
		awaitDatabasePast(t, database, atB)
		takeBackA := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "architect", Session: "ses-a"}}), "architect")

		answer := readCollaborators(t, handler, key)
		if got, want := answer.sessionIDs(), []string{"ses-a", "ses-b"}; !slices.Equal(got, want) {
			t.Fatalf("agents = %v, want %v (the session that took architect back is current)", got, want)
		}
		token := "legion-take-" + strings.ToLower(key) + "-architect"
		if a := answer.Agents[0].Legion; a == nil || a.Role != "architect" || a.RoleToken != token ||
			a.StartedAt != timestampValue(firstA) || a.ReplacedBy != nil || a.ReplacedAt != nil {
			t.Fatalf("ses-a legion = %+v, want architect %s started at %s and replaced by none", a, token, timestampValue(firstA))
		}
		if b := answer.Agents[1].Legion; b == nil || b.Role != "architect" || b.RoleToken != token ||
			b.StartedAt != timestampValue(atB) ||
			b.ReplacedBy == nil || *b.ReplacedBy != "ses-a" ||
			b.ReplacedAt == nil || *b.ReplacedAt != timestampValue(takeBackA) {
			t.Fatalf("ses-b legion = %+v, want architect %s started at %s, replaced by ses-a at %s",
				b, token, timestampValue(atB), timestampValue(takeBackA))
		}

		// A third session takes the role from the stored A. The sessions that no longer hold it
		// stand in the order each last took it, so A, who last took it after B, stands after B.
		awaitDatabasePast(t, database, takeBackA)
		atC := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "architect", Session: "ses-c"}}), "architect")
		later := readCollaborators(t, handler, key)
		if got, want := later.sessionIDs(), []string{"ses-c", "ses-a", "ses-b"}; !slices.Equal(got, want) {
			t.Fatalf("agents after ses-c took architect = %v, want %v (by when each last took the role)", got, want)
		}
		if c := later.Agents[0].Legion; c == nil || c.ReplacedBy != nil || c.ReplacedAt != nil {
			t.Fatalf("ses-c legion = %+v, want replaced by none", c)
		}
		if a := later.Agents[1].Legion; a == nil || a.ReplacedBy == nil || *a.ReplacedBy != "ses-c" ||
			a.ReplacedAt == nil || *a.ReplacedAt != timestampValue(atC) {
			t.Fatalf("ses-a legion = %+v, want replaced by ses-c at %s", a, timestampValue(atC))
		}
		if b := later.Agents[2].Legion; b == nil || b.ReplacedBy == nil || *b.ReplacedBy != "ses-a" ||
			b.ReplacedAt == nil || *b.ReplacedAt != timestampValue(takeBackA) {
			t.Fatalf("ses-b legion = %+v, want replaced by ses-a at %s", b, timestampValue(takeBackA))
		}
	})

	t.Run("a session that moves to another role carries its current role", func(t *testing.T) {
		t.Parallel()
		key := createInteractionIssue(t, handler, "MOVE", "Re-role", "spec").Key
		firstImpAt := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "implementer", Session: "ses-first-imp"}}), "implementer")
		awaitDatabasePast(t, database, firstImpAt)
		impAt := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "implementer", Session: "ses-worker"}}), "implementer")
		awaitDatabasePast(t, database, impAt)
		testerAt := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "tester", Session: "ses-worker"}}), "tester")

		answer := readCollaborators(t, handler, key)
		if got, want := answer.sessionIDs(), []string{"ses-first-imp", "ses-worker"}; !slices.Equal(got, want) {
			t.Fatalf("agents = %v, want %v (ses-worker stands at tester after implementer)", got, want)
		}
		impToken := "legion-move-" + strings.ToLower(key) + "-implementer"
		testerToken := "legion-move-" + strings.ToLower(key) + "-tester"
		if first := answer.Agents[0].Legion; first == nil || first.Role != "implementer" || first.RoleToken != impToken ||
			first.StartedAt != timestampValue(firstImpAt) ||
			first.ReplacedBy == nil || *first.ReplacedBy != "ses-worker" ||
			first.ReplacedAt == nil || *first.ReplacedAt != timestampValue(impAt) {
			t.Fatalf("ses-first-imp legion = %+v, want implementer %s started at %s, replaced by ses-worker at %s",
				first, impToken, timestampValue(firstImpAt), timestampValue(impAt))
		}
		if worker := answer.Agents[1].Legion; worker == nil || worker.Role != "tester" || worker.RoleToken != testerToken ||
			worker.StartedAt != timestampValue(testerAt) || worker.ReplacedBy != nil || worker.ReplacedAt != nil {
			t.Fatalf("ses-worker legion = %+v, want tester %s started at %s, replaced by none",
				worker, testerToken, timestampValue(testerAt))
		}

		// Once the session holds no role in the stored set, its one row carries the role it took last.
		awaitDatabasePast(t, database, testerAt)
		publishRoleHolders(t, handler, key, []issueRoleHolder{})
		after := readCollaborators(t, handler, key)
		if got, want := after.sessionIDs(), []string{"ses-first-imp", "ses-worker"}; !slices.Equal(got, want) {
			t.Fatalf("agents after release = %v, want %v", got, want)
		}
		if worker := after.Agents[1].Legion; worker == nil || worker.Role != "tester" || worker.RoleToken != testerToken ||
			worker.StartedAt != timestampValue(testerAt) || worker.ReplacedBy != nil || worker.ReplacedAt != nil {
			t.Fatalf("ses-worker legion after release = %+v, want tester %s started at %s, replaced by none",
				worker, testerToken, timestampValue(testerAt))
		}
	})

	// The stored set by session names two implementers: ses-implementer, whose claim is the role's
	// own and works the step, and ses-implementer-2, whose claim does not work it, so the fold
	// (issue_role_holders and the issue.role_holders_changed event) names ses-implementer alone.
	// Both are agents of the view, each the implementer under the role's token, and neither
	// replaced the other.
	t.Run("two sessions of one role, one working its step and one not, are both current", func(t *testing.T) {
		t.Parallel()
		key := createInteractionIssue(t, handler, "ACME", "Two sessions of one role", "spec").Key
		stored := publishRoleHolderSessionSet(t, handler, key, []issueRoleHolderSetEntry{
			{Role: "implementer", Session: "ses-implementer", Claim: claimTokenOf(key, "implementer"), WorksStep: true},
			{Role: "implementer", Session: "ses-implementer-2", Claim: claimTokenOf(key, "implementer-2")},
		})
		startedAt := map[string]string{}
		for _, holder := range stored.Holders {
			startedAt[holder.Session] = timestampValue(holder.RecordedAt)
		}

		answer := readCollaborators(t, handler, key)
		if got, want := slices.Sorted(slices.Values(answer.sessionIDs())), []string{"ses-implementer", "ses-implementer-2"}; !slices.Equal(got, want) {
			t.Fatalf("agents = %v, want %v: every session the stored set names for implementer, the one whose claim does not work the step among them",
				answer.sessionIDs(), want)
		}
		token := "legion-acme-" + strings.ToLower(key) + "-implementer"
		for _, agent := range answer.Agents {
			if legion := agent.Legion; legion == nil || legion.Role != "implementer" || legion.RoleToken != token ||
				legion.StartedAt != startedAt[agent.SessionID] || legion.ReplacedBy != nil || legion.ReplacedAt != nil {
				t.Fatalf("%s legion = %+v, want implementer %s since %s, replaced by none: both sessions hold the role",
					agent.SessionID, legion, token, startedAt[agent.SessionID])
			}
		}
	})

	// A, then B; B's claim ends (its session leaves the set) and is retried in the same session.
	// B took architect from A when it first took it, so A's replaced_at is that time, B's
	// started_at, and not the time B's retried claim came back: replaced_by and replaced_at name
	// the session that took the role after A's last hold and the time it did.
	t.Run("a successor whose claim ends and comes back replaced its predecessor when it first took the role", func(t *testing.T) {
		t.Parallel()
		key := createInteractionIssue(t, handler, "BACK", "Successor retried", "spec").Key
		atA := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "architect", Session: "ses-a"}}), "architect")
		awaitDatabasePast(t, database, atA)
		firstB := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "architect", Session: "ses-b"}}), "architect")
		awaitDatabasePast(t, database, firstB)
		publishRoleHolders(t, handler, key, []issueRoleHolder{})
		againB := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "architect", Session: "ses-b"}}), "architect")
		if !againB.After(firstB) {
			t.Fatalf("the retried pair was recorded at %s, not after B's first take at %s", timestampValue(againB), timestampValue(firstB))
		}

		answer := readCollaborators(t, handler, key)
		if got, want := answer.sessionIDs(), []string{"ses-b", "ses-a"}; !slices.Equal(got, want) {
			t.Fatalf("agents = %v, want %v (ses-b holds architect)", got, want)
		}
		if b := answer.Agents[0].Legion; b == nil || b.StartedAt != timestampValue(firstB) || b.ReplacedBy != nil || b.ReplacedAt != nil {
			t.Fatalf("ses-b legion = %+v, want architect started at %s and replaced by none", b, timestampValue(firstB))
		}
		if a := answer.Agents[1].Legion; a == nil || a.StartedAt != timestampValue(atA) ||
			a.ReplacedBy == nil || *a.ReplacedBy != "ses-b" ||
			a.ReplacedAt == nil || *a.ReplacedAt != timestampValue(firstB) {
			t.Fatalf("ses-a legion = %+v, want replaced by ses-b at %s, when ses-b took architect from it, not at %s, when ses-b's retried claim came back",
				a, timestampValue(firstB), timestampValue(againB))
		}
	})

	// Rows whose recorded_at is each write's transaction start (the column's default) rather than
	// the clock under the issue's lock: two such writes that overlap can store B, recorded at t1,
	// through a change that names A, recorded at the later t2, as the set it replaced. The session
	// the stored set names is the role's current one, whatever the times.
	t.Run("the stored holder is current when an overlapping write recorded it earlier", func(t *testing.T) {
		t.Parallel()
		key := createInteractionIssue(t, handler, "LAPS", "Overlapping writes", "spec").Key
		daemon := model.Actor{Kind: "session", ID: legionDaemonSessionOf(key)}
		t1 := time.Date(2026, 10, 26, 9, 0, 0, 0, time.UTC)
		t2 := t1.Add(50 * time.Millisecond)
		a := issueRoleHolderRecord{Role: "implementer", Session: "ses-a", RecordedAt: t2}
		b := issueRoleHolderRecord{Role: "implementer", Session: "ses-b", RecordedAt: t1}
		insertEventAt(t, database, key, "issue.role_holders_changed", daemon,
			issueRoleHoldersChange{Key: key, Holders: []issueRoleHolderRecord{a}, PreviousHolders: []issueRoleHolderRecord{}}, t2)
		insertEventAt(t, database, key, "issue.role_holders_changed", daemon,
			issueRoleHoldersChange{Key: key, Holders: []issueRoleHolderRecord{b}, PreviousHolders: []issueRoleHolderRecord{a}}, t2.Add(time.Millisecond))
		if _, err := database.Pool.Exec(context.Background(), `
			insert into issue_role_holders (issue_key, role, session, recorded_at, daemon_proven) values ($1, $2, $3, $4, false)
		`, key, b.Role, b.Session, b.RecordedAt); err != nil {
			t.Fatalf("store %s's implementer ses-b: %v", key, err)
		}

		answer := readCollaborators(t, handler, key)
		if got, want := answer.sessionIDs(), []string{"ses-b", "ses-a"}; !slices.Equal(got, want) {
			t.Fatalf("agents = %v, want %v (the stored set names ses-b)", got, want)
		}
		if stored := answer.Agents[0].Legion; stored == nil || stored.ReplacedBy != nil || stored.ReplacedAt != nil {
			t.Fatalf("ses-b legion = %+v, want the current implementer, replaced by none", stored)
		}
		if replaced := answer.Agents[1].Legion; replaced == nil || replaced.ReplacedBy == nil || *replaced.ReplacedBy != "ses-b" {
			t.Fatalf("ses-a legion = %+v, want replaced by ses-b", replaced)
		}
	})

	// A write records its pairs at the clock it reads under the issue's lock, not at its
	// transaction's start: B's write begins while another transaction holds that lock and waits
	// for it, so B's pair is recorded at or after the lock's release. Then the times follow the
	// order the writes stored their sets in, and the chain the view answers is the one the writes
	// made: B replaced A, C replaced B, each replaced_at at or after the started_at it ends. B's
	// write runs on a store of one connection (oneConnectionHandler), so the wait watches its
	// backend and not the issue's document settlement, which takes the same lock.
	t.Run("a write that waits for the issue's lock records its pairs after it takes the lock", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		key := createInteractionIssue(t, handler, "LOCK", "A write that waits", "spec").Key
		atA := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "architect", Session: "ses-a"}}), "architect")

		holder, err := database.Pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin the lock's holder: %v", err)
		}
		defer func() { _ = holder.Rollback(ctx) }()
		if err := store.LockOwner(ctx, holder, store.IssueOwner(key)); err != nil {
			t.Fatalf("hold %s's owner lock: %v", key, err)
		}
		callHandler, callPID := oneConnectionHandler(t, deps)
		answers := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			answers <- putRoleHoldersAs(t, callHandler, key, map[string]any{
				"holders": []issueRoleHolder{{Role: "architect", Session: "ses-b"}}, "actor": daemonSessionOf(legionProjectOf(key)),
			})
		}()
		if response, early := storetest.WaitForQueuedBehind(t, holder, callPID, answers); early {
			t.Fatalf("the write answered %d before it queued behind %s's owner lock: %s", response.Code, key, response.Body.String())
		}
		var released time.Time
		if err := holder.QueryRow(ctx, `select clock_timestamp()`).Scan(&released); err != nil {
			t.Fatalf("read the clock before the release: %v", err)
		}
		if err := holder.Rollback(ctx); err != nil {
			t.Fatalf("release %s's owner lock: %v", key, err)
		}
		response := testwait.Receive(t, "ses-b's write once the lock it waited for was released", answers)
		if response.Code != http.StatusOK {
			t.Fatalf("publish architect ses-b on %s: status=%d body=%s", key, response.Code, response.Body.String())
		}
		atB := roleRecordedAt(t, decodeBody[issueRoleHolders](t, response), "architect")
		if atB.Before(released) {
			t.Fatalf("ses-b's pair is recorded at %s, before the lock it waited for was released at %s",
				timestampValue(atB), timestampValue(released))
		}
		awaitDatabasePast(t, database, atB)
		atC := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "architect", Session: "ses-c"}}), "architect")

		answer := readCollaborators(t, handler, key)
		if got, want := answer.sessionIDs(), []string{"ses-c", "ses-b", "ses-a"}; !slices.Equal(got, want) {
			t.Fatalf("agents = %v, want %v (C replaced B, which replaced A)", got, want)
		}
		c, b, a := answer.Agents[0].Legion, answer.Agents[1].Legion, answer.Agents[2].Legion
		if c == nil || c.StartedAt != timestampValue(atC) || c.ReplacedBy != nil || c.ReplacedAt != nil {
			t.Fatalf("ses-c legion = %+v, want started at %s and replaced by none", c, timestampValue(atC))
		}
		if b == nil || b.StartedAt != timestampValue(atB) || b.ReplacedBy == nil || *b.ReplacedBy != "ses-c" ||
			b.ReplacedAt == nil || *b.ReplacedAt != timestampValue(atC) {
			t.Fatalf("ses-b legion = %+v, want started at %s, replaced by ses-c at %s", b, timestampValue(atB), timestampValue(atC))
		}
		if a == nil || a.StartedAt != timestampValue(atA) || a.ReplacedBy == nil || *a.ReplacedBy != "ses-b" ||
			a.ReplacedAt == nil || *a.ReplacedAt != timestampValue(atB) {
			t.Fatalf("ses-a legion = %+v, want started at %s, replaced by ses-b at %s", a, timestampValue(atA), timestampValue(atB))
		}
		// ses-a ends at atB and ses-b at atC, the started_at of the session after each.
		if atB.Before(atA) || atC.Before(atB) {
			t.Fatalf("the pairs are recorded at %s (ses-a), %s (ses-b) and %s (ses-c): a replaced_at falls before the started_at it ends",
				timestampValue(atA), timestampValue(atB), timestampValue(atC))
		}
	})
}

// The view asks no listener: whether the configured listener errors, never answers, or none is
// configured, it answers legion_registry ok, the people and the sessions the events name, and the
// Legion entry of the tester the issue's daemon published, and the listener receives no request
// from the read.
func TestIssueCollaboratorsAskNoListener(t *testing.T) {
	t.Parallel()
	for name, listener := range map[string]*collaboratorsListener{
		"listener errors":        {kind: listenerFailing},
		"listener times out":     {kind: listenerHolding},
		"no listener configured": nil,
	} {
		t.Run(name, func(t *testing.T) {
			options := testServerOptions{}
			if listener != nil {
				options = listener.serve(t)
			}
			handler, _, _ := newTestServer(t, options)
			key := createInteractionIssue(t, handler, "TEST", "No listener", "spec").Key
			testerAt := roleRecordedAt(t, publishRoleHolders(t, handler, key, []issueRoleHolder{{Role: "tester", Session: "ses-tester"}}), "tester")
			wantStatus(t, "bob's comment", dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/comments", map[string]any{
				"body": "Still here",
			}, "bob"), http.StatusCreated)
			wantStatus(t, "the tester's comment", bearerRequest(t, handler, http.MethodPost, "/api/v1/issues/"+key+"/comments", map[string]any{
				"body": "Tests pass", "actor": claimActorBody("ses-tester", "Legion tester"),
			}), http.StatusCreated)

			sentBefore := listener.requestCount()
			answer := readCollaborators(t, handler, key)
			if got := listener.requestCount() - sentBefore; got != 0 {
				t.Fatalf("the collaborators read sent the listener %d requests, want none", got)
			}
			if answer.LegionRegistry != "ok" {
				t.Fatalf("legion_registry = %q, want ok", answer.LegionRegistry)
			}
			if got := answer.logins(); !slices.Equal(got, []string{"bob", "alice"}) {
				t.Fatalf("people = %v, want bob (posted) then alice (assignee)", got)
			}
			if got := answer.sessionIDs(); !slices.Equal(got, []string{"ses-tester"}) ||
				answer.Agents[0].Title == nil || *answer.Agents[0].Title != "Legion tester" {
				t.Fatalf("agents = %+v, want the tester by its stamped title", answer.Agents)
			}
			if legion := answer.Agents[0].Legion; legion == nil || legion.Role != "tester" ||
				legion.RoleToken != "legion-test-"+strings.ToLower(key)+"-tester" || legion.StartedAt != timestampValue(testerAt) ||
				legion.ReplacedBy != nil || legion.ReplacedAt != nil {
				t.Fatalf("the tester's legion = %+v, want the tester since %s, replaced by none", legion, timestampValue(testerAt))
			}
		})
	}
}

// An issue that does not exist is the ordinary 404, and the listener is asked nothing.
func TestIssueCollaboratorsOfAnUnknownIssueIs404(t *testing.T) {
	t.Parallel()
	listener := &collaboratorsListener{}
	handler, _, _ := newTestServer(t, listener.serve(t))
	response := dispatchRequest(t, handler, http.MethodGet, "/api/v1/issues/TEST-404/collaborators", nil, "alice")
	refusal := decodeBody[struct {
		Code  string `json:"code"`
		Error string `json:"error"`
	}](t, response)
	if response.Code != http.StatusNotFound || refusal.Code != "NOT_FOUND" || refusal.Error == "" {
		t.Fatalf("collaborators of an unknown issue = %d %s, want 404 NOT_FOUND", response.Code, response.Body.String())
	}
	if asked := listener.requestCount(); asked != 0 {
		t.Fatalf("the listener was asked %d times for an unknown issue, want 0", asked)
	}
}
