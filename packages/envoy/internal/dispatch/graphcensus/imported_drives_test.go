package graphcensus_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/envoy"
	"github.com/sjawhar/envoy/internal/dispatch/events"
	"github.com/sjawhar/envoy/internal/dispatch/graphcensus"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/identity"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/dispatch/text"
	"github.com/sjawhar/envoy/internal/testwait"
)

// This file is the package's external test: its drives reach the API and the document service,
// which no test of the package's own imports, through the routes and the calls cmd/dispatch
// serves them by. It hands its drives to TestTheSizingCountsEveryTupleTheWritersAppend as the
// test binary starts.
func init() { graphcensus.ImportedDrives = importedDrives }

// writersServerURL is the public origin the writers' server serves under.
const writersServerURL = "https://dispatch.sizing.invalid"

// The sessions the stand-in listener knows, each live: the mention whose send it holds until the
// test lets it go, the mention whose send it refuses, and the message's target, whose send it
// takes at once.
const (
	heldSession    = "ses_mentioned"
	refusedSession = "ses_refused"
	messageSession = "ses_messaged"
)

// writersRig is the Dispatch API as cmd/dispatch builds it (api.NewDeps, api.Register) over a
// database of its own and the document service beside it (docs.New), with a stand-in Envoy
// listener, and the rows its drives leave for the drives after them. The document service settles
// nothing on a timer of its own (Settle is an hour): the one settlement a drive runs, it asks for
// (docs.Service.SettleNow).
type writersRig struct {
	database  *store.Store
	documents *docs.Service
	handler   http.Handler
	// arrived is signalled once the held mention's send reaches the listener, and release lets it
	// answer.
	arrived chan struct{}
	release func()
	// The issue and its spec, the issue's notes document and the slug an anchor names it by, the
	// comment whose held send the settle settles, the ask the follower follows, the targeted message
	// the session's reply answers, and the untouched document the removal removes.
	issue, spec, notes, notesSlug, mentioned, ask, message, removable string
}

func newWritersRig(t *testing.T) *writersRig {
	t.Helper()
	ctx := context.Background()
	rig := &writersRig{arrived: make(chan struct{}, 1)}
	clock := clocktest.Held()
	released := make(chan struct{})
	var once sync.Once
	rig.release = func() { once.Do(func() { close(released) }) }
	record := func(session string) map[string]any {
		return map[string]any{
			"session_id": session, "title": session, "capabilities": []string{"btw", "steer"},
			"state": envoy.StateLive, "last_seen": clock.Now().UnixMilli(),
		}
	}
	known := []string{heldSession, refusedSession, messageSession}
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sessions":
			var records []map[string]any
			for _, session := range known {
				records = append(records, record(session))
			}
			_ = json.NewEncoder(w).Encode(records)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/registry/"):
			session := strings.TrimPrefix(r.URL.Path, "/v1/registry/")
			for _, live := range known {
				if live == session {
					_ = json.NewEncoder(w).Encode(record(session))
					return
				}
			}
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"no live session"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/messages/send":
			var send struct {
				TargetSession string `json:"target_session"`
			}
			if err := json.NewDecoder(r.Body).Decode(&send); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			switch send.TargetSession {
			case refusedSession:
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":"the session's pane is gone"}`))
				return
			case heldSession:
				select {
				case rig.arrived <- struct{}{}:
				default:
				}
				select {
				case <-released:
				case <-r.Context().Done():
					return
				}
			}
			_, _ = fmt.Fprintf(w, `{"event_id":"envelope-%s","recipient":%q,"duplicate":false}`, send.TargetSession, send.TargetSession)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"no live session"}`))
		}
	}))
	t.Cleanup(listener.Close)

	rig.database = storetest.Open(t)
	people := store.NewPgPeopleStore(rig.database.Pool, auth.SingleSigningKey("signing-key"), nil)
	if err := people.Record(ctx, "alice"); err != nil {
		t.Fatalf("record alice: %v", err)
	}
	// One identity for the API and the document service, so a person's browser that connects to a
	// document's room is admitted by the same header the API reads (emptyAskQuestion).
	caller := identity.HeaderIdentity{People: people}
	broker := events.NewBroker()
	rig.documents = docs.New(docs.Deps{Store: rig.database, Events: broker, Identity: caller, Origins: text.NewOrigins(writersServerURL), Settle: time.Hour})
	t.Cleanup(func() {
		if err := rig.documents.Shutdown(context.Background()); err != nil {
			t.Errorf("shut down the document service: %v", err)
		}
	})
	tokens, err := auth.ParseSharedAgentTokens("agent-token")
	if err != nil {
		t.Fatalf("parse the agent token: %v", err)
	}
	// Dispatch presents an identity of its own to the listener, as a deployment does: without one
	// it refuses every send (envoy.ErrNoListenerIdentity), and the drives' mentions and message
	// are sends. The stand-in listener checks no bearer.
	accountToken := filepath.Join(t.TempDir(), "envoy-account-token")
	if err := os.WriteFile(accountToken, []byte("dispatch-test-account-token\n"), 0o600); err != nil {
		t.Fatalf("write Dispatch's test account token: %v", err)
	}
	deps, err := api.NewDeps(api.DepsInput{
		Store:                 rig.database,
		Identity:              caller,
		AgentTokens:           tokens,
		ServerURL:             writersServerURL,
		EnvoyURL:              listener.URL,
		EnvoyAccountTokenFile: accountToken,
		// The API's timers and the listener client's window run on a held fake clock whose
		// timers never fire on their own, so the held send waits on the test for as long as the
		// test holds it. The refused session's stand-in answers 500, which a sender does not
		// retry, so no take-over window runs and production's twelve-second window stays.
		Clock:  clock,
		Docs:   rig.documents,
		Events: broker,
	})
	if err != nil {
		t.Fatalf("build the API's dependencies: %v", err)
	}
	mux := http.NewServeMux()
	// t.Context, the server's lifetime, ends before the cleanups run, so Wait returns once the
	// deliveries and handlers it started have ended, before the database closes under them; the
	// held send is let go first, so none of them waits on the test.
	t.Cleanup(api.Register(mux, t.Context(), deps).Wait)
	t.Cleanup(rig.release)
	rig.handler = mux
	rig.request(t, http.MethodPost, "/api/v1/projects", map[string]any{"key": "SIZE", "name": "Sizing"}, "alice", http.StatusCreated)
	return rig
}

// request sends one request to the server: as the person login names, or, with no login, under
// the shared agent bearer, whose body names the session it acts as. It fails the test unless the
// answer is want, and answers the body.
func (r *writersRig) request(t *testing.T, method, target string, body any, login string, want int) []byte {
	t.Helper()
	return r.requestForRun(t, "", method, target, body, login, want)
}

// requestForRun is request made for run, which it names in contracts.GoingRunHeader as a write
// made for that run sends it (api's GoingCaller.Do); with no run it names none.
func (r *writersRig) requestForRun(t *testing.T, run, method, target string, body any, login string, want int) []byte {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encode %s %s: %v", method, target, err)
	}
	request := httptest.NewRequest(method, target, bytes.NewReader(encoded))
	request.Header.Set("Content-Type", "application/json")
	if login != "" {
		request.Header.Set("X-Dispatch-User", login)
	} else {
		request.Header.Set("Authorization", "Bearer agent-token")
	}
	if run != "" {
		request.Header.Set(contracts.GoingRunHeader, run)
	}
	response := httptest.NewRecorder()
	r.handler.ServeHTTP(response, request)
	if response.Code != want {
		t.Fatalf("%s %s: status=%d body=%s, want %d", method, target, response.Code, response.Body.String(), want)
	}
	return response.Body.Bytes()
}

// askRun asks a question of the command bar as alice under the issue's project and answers the
// run's id once the run's one frame has landed: the rig holds no model, so the answer the POST
// starts stores the no-model error as the run's terminal frame, after the POST has answered. The
// run is live for contracts.GoingRunWindow from its POST, the window a write made for it has.
func (r *writersRig) askRun(t *testing.T, words string) string {
	t.Helper()
	run := decoded[struct {
		ID string `json:"id"`
	}](t, r.request(t, http.MethodPost, "/api/v1/going/requests", map[string]any{"words": words, "project": "SIZE"},
		"alice", http.StatusCreated)).ID
	r.awaitTrue(t, "run "+run+"'s answer storing its frame", `
		select exists (select 1 from going_events where request_id = $1::uuid)
	`, run)
	return run
}

// uploadBase is the token an upload replacing the document artifact names, the one it carries
// now, which Dispatch checks under the write's own lock (a replacement that names none is taken
// unchecked and counted: api/unguarded_replacements.go).
func (r *writersRig) uploadBase(t *testing.T, artifact string) map[string]string {
	t.Helper()
	document := decoded[struct {
		Token string `json:"token"`
	}](t, r.request(t, http.MethodGet, "/api/v1/artifacts/"+artifact+"/text", nil, "alice", http.StatusOK))
	if document.Token == "" {
		t.Fatalf("the document %s answers no token", artifact)
	}
	return map[string]string{"document": document.Token}
}

// decoded decodes body into a T, failing the test where it cannot.
func decoded[T any](t *testing.T, body []byte) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(body, &value); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	return value
}

// sessionActor is a body's actor for the session id.
func sessionActor(id string) map[string]any { return map[string]any{"kind": "session", "id": id} }

// awaitTrue waits through the shared wait until query, a select of one boolean over args, answers
// true.
func (r *writersRig) awaitTrue(t *testing.T, what, query string, args ...any) {
	t.Helper()
	testwait.Until(t, what, func() (bool, bool) {
		var done bool
		if err := r.database.Pool.QueryRow(context.Background(), query, args...).Scan(&done); err != nil {
			t.Fatalf("read whether %s: %v", what, err)
		}
		return done, done
	})
}

// sweepUntil runs api.RunMaintenanceSweep, with a pass every 50 ms rather than a deployment's one
// a minute, until query answers true (awaitTrue), and then stops it and waits until it has stopped.
func (r *writersRig) sweepUntil(t *testing.T, what, query string, args ...any) {
	t.Helper()
	leases := storetest.Leases(t, r.database.Pool)
	sweeping, stop := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		api.RunMaintenanceSweep(sweeping, r.database.Pool, 50*time.Millisecond, leases, nil)
	}()
	defer func() {
		stop()
		<-stopped
	}()
	r.awaitTrue(t, what, query, args...)
}

// settledAttempts waits through the shared wait until no attempt of the comment or message id is
// pending and one of them is in state. of is "comment" or "message", which names the table its
// attempts are in (<of>_deliveries) and the column that names id there (<of>_id). The wait's
// reading is the attempt states, so a give-up prints the ones it read last.
func (r *writersRig) settledAttempts(t *testing.T, of, id, state string) {
	t.Helper()
	query := fmt.Sprintf(`select coalesce(array_agg(state order by attempt), '{}'::text[]) from %s_deliveries where %s_id = $1::uuid`, of, of)
	testwait.Until(t, of+" "+id+"'s attempt settling "+state, func() ([]string, bool) {
		var states []string
		if err := r.database.Pool.QueryRow(context.Background(), query, id).Scan(&states); err != nil {
			t.Fatalf("read %s %s's attempt states: %v", of, id, err)
		}
		return states, !slices.Contains(states, model.DeliveryStatePending) && slices.Contains(states, state)
	})
}

// importedDrives are the drives of every site the register of the store's writers lists in api,
// docs and asks, each the real site reached as its own lock-step driver reaches it: the API's
// through its HTTP routes, the settle of a delivery through the send the stand-in listener
// answers, and the settlement and the block-index tick through the document service. They run in
// this order over one database, each needing what the ones before it wrote: an issue with its
// spec, an upload and an edit of a document, a comment on the issue and one anchored to the
// document mentioning a session whose send is held, that send's settle, a reply to a mention whose
// send was refused, a targeted message's delivery, an ask a session opens, a follow of it, the
// spec's approval request renewed on a retry and handed back, a settlement opening an ask a
// session wrote as a block, and the tick indexing a version a build without the block index
// wrote. The comment path's drives name the sites the path runs in turn (comment): the path
// itself, which writes the comment's node before its row (queueCommentRow) and its tuples under its
// event (queueCommentCreated), and who wrote it.
//
// The drives of a run's writes and of the reasoning kinds run right after the tick's, in this
// order: a run of the command bar alice asks, a run an older pod recorded that a pass of the
// maintenance sweep ends, a run an hour old the maintenance sweep states gone, the issue's title,
// the question of an ask alice opens and a comment of alice's each written for a run she asked,
// a message of alice's edited, a comment of hers deleted and a message of hers deleted, each for
// a run she asked, a lens with a finding, a finding, a risk and a constraint, a pointer appended
// and one retargeted, and the lens's state.
func importedDrives(t *testing.T) []graphcensus.StoreDrive {
	t.Helper()
	r := newWritersRig(t)
	ctx := context.Background()
	comment := func(name string, sites ...string) []string {
		return append([]string{name, "graphstore/people.go#QueueAuthored"}, sites...)
	}
	// What the drives of a run's writes and of the reasoning kinds leave for the drives after them:
	// the run the sweep states gone, the run a write is made for, the ask and the comment the run
	// rewords, the message the run edits, the comment and the message it deletes, the trade-off
	// lens on the spec, the pre-mortem a risk stands under, the issue whose spec holds a
	// requirement, and the constraint under that issue.
	var swept, run, reworded, edited, correctedMessage, deletedComment, deletedMessage, lens, premortem, requiring, constraint string
	nodeRoute := func(issue, address, route string) string {
		return "/api/v1/issues/" + issue + "/nodes/" + url.PathEscape(address) + "/" + route
	}
	type addressed struct {
		Address string `json:"address"`
	}
	return append([]graphcensus.StoreDrive{{
		Name: "api/issue_create.go#createIssueFrom", Database: r.database,
		Sites: []string{"api/issue_create.go#createIssueFrom", "refs/blocks.go#Queue"},
		Drive: func(t *testing.T) {
			created := decoded[struct {
				Key     string `json:"key"`
				Primary string `json:"primary_artifact_id"`
			}](t, r.request(t, http.MethodPost, "/api/v1/issues", map[string]any{
				"project": "SIZE", "title": "What the writers write", "spec": "# Spec\n\nWhat the writers write.\n",
			}, "alice", http.StatusCreated))
			r.issue, r.spec = created.Key, created.Primary
		},
		Counts: merged(newBlockCounted, objectNodeCounted(graphstore.KindIssue), objectNodeCounted(graphstore.KindArtifact)),
	}, {
		Name: "api/artifacts.go#storeArtifact", Database: r.database,
		Sites: []string{"api/artifacts.go#storeArtifact", "docs/new_document.go#QueueNewArtifact", "refs/blocks.go#Queue"},
		Drive: func(t *testing.T) {
			notes := decoded[struct {
				Artifact model.Artifact `json:"artifact"`
			}](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/artifacts", map[string]any{
				"name": "notes.md", "content": "# Notes\n\nA paragraph the upload indexes.\n",
			}, "alice", http.StatusCreated)).Artifact
			r.notes, r.notesSlug = notes.ID, notes.Slug
		},
		Counts: merged(newBlockCounted, objectNodeCounted(graphstore.KindArtifact)),
	}, {
		Name: "api/artifacts.go#commitArtifactVersionEvent", Database: r.database,
		Sites: []string{"api/artifacts.go#commitArtifactVersionEvent", "refs/blocks.go#Queue"},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, "/api/v1/artifacts/"+r.notes+"/edits", map[string]any{
				"ops": []map[string]any{{"op": "insert", "after": "end", "markdown": "A paragraph the edit adds."}},
			}, "alice", http.StatusOK)
		},
		Counts: newBlockCounted,
	}, {
		Name: "api/comment_create.go#queueCommentRow, on an issue", Database: r.database,
		Sites: comment("api/comment_create.go#queueCommentRow", "api/comment_create.go#queueCommentCreated"),
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/comments",
				map[string]any{"body": "A remark on the issue."}, "alice", http.StatusCreated)
		},
		// The comment, the first alice writes, and alice: her node is made by the write that first
		// records her.
		Counts: map[graphcensus.StoredKind][]string{
			{graphstore.KindComment, graphstore.AttributeVisibility}: {"comment"},
			{graphstore.KindComment, graphstore.AttributeState}:      {"comment"},
			{graphstore.KindComment, graphstore.AttributeProject}:    {"comment"},
			{graphstore.KindComment, graphstore.TupleAuthoredBy}:     {graphstore.TupleAuthoredBy},
			{graphstore.KindPerson, graphstore.AttributeVisibility}:  {graphstore.KindPerson},
			{graphstore.KindPerson, graphstore.AttributeState}:       {graphstore.KindPerson},
		},
	}, {
		// A comment anchored to the notes, whose mention resolves to the held session: the
		// listener holds that send, so what the comment's create appends is read before its settle
		// runs.
		Name: "api/comment_create.go#queueCommentRow, anchored to a document, mentioning a session", Database: r.database,
		Sites: comment("api/comment_create.go#queueCommentRow", "api/comment_create.go#queueCommentCreated"),
		Drive: func(t *testing.T) {
			r.mentioned = decoded[model.Comment](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/comments", map[string]any{
				"body": "Does this ship, @" + heldSession + "?", "mentions": []map[string]any{{"target": "session:" + heldSession}},
				"anchor": map[string]any{"artifact": r.notesSlug, "quote": "the upload indexes"},
			}, "alice", http.StatusCreated)).ID
			testwait.Receive(t, "the mention of "+heldSession+" to reach the listener", r.arrived)
		},
		Counts: map[graphcensus.StoredKind][]string{
			{graphstore.KindComment, graphstore.AttributeVisibility}: {"comment"},
			{graphstore.KindComment, graphstore.AttributeState}:      {"comment"},
			{graphstore.KindComment, graphstore.AttributeProject}:    {"comment"},
			{graphstore.KindComment, graphstore.TupleAuthoredBy}:     {graphstore.TupleAuthoredBy},
			{graphstore.KindComment, graphstore.TupleAnchoredTo}:     {graphstore.TupleAnchoredTo},
		},
	}, {
		Name: "api/comment_delivery.go#completeCommentDelivery", Database: r.database,
		Sites: []string{"api/comment_delivery.go#completeCommentDelivery", "graphstore/people.go#QueueReached",
			"graphstore/people.go#QueueSessionRecorded"},
		Drive: func(t *testing.T) {
			r.release()
			r.settledAttempts(t, "comment", r.mentioned, model.DeliveryStateSent)
		},
		Counts: sessionNodeCounted,
	}, {
		// The reply answers an attempt the listener refused, which the answer flips to sent: a
		// delivery its session is owed a node for, and the one write that states it delivered.
		Name: "api/comment_delivery.go#answerCommentDelivery", Database: r.database,
		Sites: comment("api/comment_delivery.go#answerCommentDelivery",
			"api/comment_delivery.go#queueAnsweredDelivery", "graphstore/people.go#QueueSessionRecorded"),
		Ready: func(t *testing.T) {
			refused := decoded[model.Comment](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/comments", map[string]any{
				"body": "Can you take this, @" + refusedSession + "?", "mentions": []map[string]any{{"target": "session:" + refusedSession}},
			}, "alice", http.StatusCreated)).ID
			r.settledAttempts(t, "comment", refused, model.DeliveryStateFailed)
			r.mentioned = refused
		},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, "/api/v1/comments/"+r.mentioned+"/reply", map[string]any{
				"actor": sessionActor(refusedSession), "attempt": 1, "body": "Yes, I take it.",
			}, "", http.StatusCreated)
		},
		// The reply, its author's node, the first write that records the session, and the
		// delivered_to of the attempt the reply makes a delivery, which the term delivery counts
		// once for each attempt the listener took or an answer flipped to sent.
		Counts: map[graphcensus.StoredKind][]string{
			{graphstore.KindComment, graphstore.AttributeVisibility}: {"comment"},
			{graphstore.KindComment, graphstore.AttributeState}:      {"comment"},
			{graphstore.KindComment, graphstore.AttributeProject}:    {"comment"},
			{graphstore.KindComment, graphstore.TupleAuthoredBy}:     {graphstore.TupleAuthoredBy},
			{graphstore.KindComment, graphstore.TupleDeliveredTo}:    {"delivery"},
			{graphstore.KindSession, graphstore.AttributeVisibility}: {graphstore.KindSession},
			{graphstore.KindSession, graphstore.AttributeState}:      {graphstore.KindSession},
		},
	}, {
		// A message the request stores on the issue, targeted at a session the listener takes the
		// send of at once: the message's node, in the issue's project, and the session's node the
		// settle of its attempt records.
		Name: "api/message_delivery.go#completeMessageDelivery", Database: r.database,
		Sites: []string{"api/message_delivery.go#completeMessageDelivery", "api/messages.go#createStoredMessage",
			"graphstore/people.go#QueueReached", "graphstore/people.go#QueueSessionRecorded"},
		Drive: func(t *testing.T) {
			r.message = decoded[model.Message](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/messages", map[string]any{
				"body": "Over to you.", "target": "session:" + messageSession, "delivery": "steer",
			}, "alice", http.StatusCreated)).ID
			r.settledAttempts(t, "message", r.message, model.DeliveryStateSent)
		},
		Counts: merged(sessionNodeCounted, objectNodeCounted(graphstore.KindMessage)),
	}, {
		// The session's reply to that message, a message of the same issue's project.
		Name: "api/message_delivery.go#insertSessionReply", Database: r.database,
		Sites: []string{"api/message_delivery.go#insertSessionReply", "api/server.go#appendCausingEvent"},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, "/api/v1/messages/"+r.message+"/reply", map[string]any{
				"actor": sessionActor(messageSession), "attempt": 1, "body": "On it.",
			}, "", http.StatusCreated)
		},
		Counts: objectNodeCounted(graphstore.KindMessage),
	}, {
		// A broadcast to the message's session: the copy it stores for that session, a message on
		// no issue, between alice and the session, whose node names those parties.
		Name: "api/broadcasts.go#writeBroadcast", Database: r.database,
		Sites: []string{"api/broadcasts.go#writeBroadcast", "api/server.go#appendCausingEvent"},
		Drive: func(t *testing.T) {
			broadcast := decoded[struct {
				Recipients []struct {
					SessionID string        `json:"session_id"`
					Message   model.Message `json:"message"`
				} `json:"recipients"`
			}](t, r.request(t, http.MethodPost, "/api/v1/broadcasts", map[string]any{
				"body": "To everyone.", "delivery": "btw", "session_ids": []string{messageSession},
			}, "alice", http.StatusCreated))
			if len(broadcast.Recipients) != 1 || broadcast.Recipients[0].SessionID != messageSession {
				t.Fatalf("broadcast answered recipients %+v, want one copy for %s", broadcast.Recipients, messageSession)
			}
			r.settledAttempts(t, "message", broadcast.Recipients[0].Message.ID, model.DeliveryStateSent)
		},
		Counts: map[graphcensus.StoredKind][]string{
			{graphstore.KindMessage, graphstore.AttributeVisibility}: {graphstore.KindMessage},
			{graphstore.KindMessage, graphstore.AttributeState}:      {graphstore.KindMessage},
			{graphstore.KindMessage, graphstore.AttributeParties}:    {graphstore.KindMessage},
		},
	}, {
		// A session's ask on the issue: the ask's node, in the issue's project, who asked it, and
		// the asker's follow, planned in the create's read phase (asks.PlanFollowNewAsk).
		Name: "api/asks.go#openAsk", Database: r.database,
		Sites: []string{"api/asks.go#openAsk", "asks/followers.go#Queue", "asks/followers.go#queueFollow"},
		Drive: func(t *testing.T) {
			r.ask = decoded[model.Ask](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/asks", map[string]any{
				"question": "Which store do the writers take?", "actor": sessionActor("ses_asker"),
			}, "", http.StatusCreated)).ID
		},
		Counts: merged(sessionNodeCounted, objectNodeCounted(graphstore.KindAsk), askAuthorCounted, followCounted),
	}, {
		// The removal of an untouched document of the issue, made just before by typing a title,
		// with alice's trade-off lens on it: its node stated gone, which the term artifact_removed
		// counts, and the lens, stale once the row it recorded is deleted, stated gone in the
		// removal's own write of the stale lenses on the document (refs.StaleLensesOn), whose state
		// tuple the term lens counts.
		Name: "api/artifact_removal.go#removeArtifact", Database: r.database,
		Sites: []string{"api/artifact_removal.go#removeArtifact", "api/server.go#appendCausingEvent"},
		Ready: func(t *testing.T) {
			removable := decoded[struct {
				Artifact model.Artifact `json:"artifact"`
			}](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/artifacts",
				map[string]any{"name": "scratch.md"}, "alice", http.StatusCreated)).Artifact
			r.removable = removable.ID
			r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/lenses", map[string]any{
				"on": "dispatch://" + r.issue + "/artifact/" + removable.Slug, "kind": "trade-off",
			}, "alice", http.StatusCreated)
		},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodDelete, "/api/v1/artifacts/"+r.removable, nil, "alice", http.StatusNoContent)
		},
		Counts: map[graphcensus.StoredKind][]string{
			{graphstore.KindArtifact, graphstore.AttributeState}: {"artifact_removed"},
			{graphstore.KindLens, graphstore.AttributeState}:     {graphstore.KindLens},
		},
	}, {
		// The follower route's follow of that ask (asks.Follow), whose node it moves onto the
		// event it appends after it.
		Name: "api/server.go#appendCausingEvent", Database: r.database,
		Sites: []string{"api/server.go#appendCausingEvent", "asks/followers.go#Follow", "asks/followers.go#queueFollow"},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPut, "/api/v1/asks/"+r.ask+"/followers/ses_follower",
				map[string]any{"actor": sessionActor("ses_follower")}, "", http.StatusNoContent)
		},
		Counts: merged(sessionNodeCounted, followCounted),
	}, {
		// The spec's approval request, which a session opens: the request's node, in the spec's
		// project, and the requester's follow.
		Name: "api/reviews.go#openApprovalAsk", Database: r.database,
		Sites: []string{"api/reviews.go#openApprovalAsk", "asks/followers.go#Queue", "asks/followers.go#queueFollow"},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, "/api/v1/artifacts/"+r.spec+"/approval-requests",
				map[string]any{"actor": sessionActor("ses_requester")}, "", http.StatusCreated)
		},
		Counts: merged(sessionNodeCounted, objectNodeCounted(graphstore.KindAsk), askAuthorCounted, followCounted),
	}, {
		// That request renewed by another session while it waits on the person: a retry, which
		// appends no event.
		Name: "api/reviews.go#renewApprovalAsk, on a retry", Database: r.database,
		Sites: []string{"api/reviews.go#renewApprovalAsk", "asks/followers.go#Queue", "asks/followers.go#queueFollow"},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, "/api/v1/artifacts/"+r.spec+"/approval-requests",
				map[string]any{"actor": sessionActor("ses_retry")}, "", http.StatusOK)
		},
		Counts: merged(sessionNodeCounted, followCounted),
	}, {
		// A new version of the spec moves the request to its agent, and a session asking for the
		// approval again hands it back to the person.
		Name: "api/reviews.go#renewApprovalAsk, handing the request back", Database: r.database,
		Sites: []string{"api/reviews.go#renewApprovalAsk", "asks/followers.go#Queue", "asks/followers.go#queueFollow"},
		Ready: func(t *testing.T) {
			r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/artifacts", map[string]any{
				"name": "spec.md", "content": "# Spec\n\nWhat the writers write, read once more.\n",
				"precondition": r.uploadBase(t, r.spec),
			}, "alice", http.StatusCreated)
		},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, "/api/v1/artifacts/"+r.spec+"/approval-requests",
				map[string]any{"actor": sessionActor("ses_handback")}, "", http.StatusCreated)
		},
		Counts: merged(sessionNodeCounted, followCounted),
	}, {
		// A session writes an ask as a block of the notes through the edits route, which writes
		// the version holding it, and the settlement opens the ask, in the notes and part of them,
		// and follows it for that session.
		Name: "docs/settlement.go#appendEvents", Database: r.database,
		Sites: []string{"docs/settlement.go#appendEvents", "docs/ask_blocks.go#createAskBlock", "asks/followers.go#Queue",
			"asks/followers.go#queueFollow"},
		Ready: func(t *testing.T) {
			r.request(t, http.MethodPost, "/api/v1/artifacts/"+r.notes+"/edits", map[string]any{
				"actor": sessionActor("ses_editor"),
				"ops":   []map[string]any{{"op": "insert", "after": "end", "markdown": ":::ask{#sizing-ask}\nWhich store do the writers take?\n:::"}},
			}, "", http.StatusOK)
		},
		Drive: func(t *testing.T) {
			r.documents.SettleNow(r.notes)
			r.awaitTrue(t, "the settlement opening the notes' ask block", `
				select exists (select 1 from asks where block_artifact_id = $1::uuid and block_id = 'sizing-ask')
			`, r.notes)
		},
		Counts: merged(sessionNodeCounted, objectNodeCounted(graphstore.KindAsk), askAuthorCounted, followCounted,
			map[graphcensus.StoredKind][]string{
				{graphstore.KindAsk, graphstore.TupleAnchoredTo}: {"ask_opened"},
				{graphstore.KindAsk, graphstore.TuplePartOf}:     {"ask_opened"},
			}),
	}, {
		// A person's live edit of the notes, which a build without the block index then wrote as a
		// version of its own: the version's insert owes the document its index (migration 0122's
		// trigger), and the tick's pass indexes it. A tick first runs through whatever the drives
		// before left owed, so the one that is read indexes this document alone.
		Name: "docs/block_index.go#indexOwedDocument", Database: r.database,
		Sites: []string{"docs/block_index.go#indexOwedDocument", "refs/blocks.go#Queue"},
		Ready: func(t *testing.T) {
			if _, err := r.documents.ReconcileBlockIndex(ctx, docs.BlockIndexCursors{}, nil); err != nil {
				t.Fatalf("run the block-index tick over what the drives before left owed: %v", err)
			}
			tx, err := r.database.Pool.Begin(ctx)
			if err != nil {
				t.Fatalf("begin the live edit: %v", err)
			}
			defer tx.Rollback(ctx)
			joined, ledger := r.documents.Join(ctx, tx)
			defer ledger.Discard()
			if edit, err := r.documents.ApplyOps(joined, r.notes, []model.EditOp{{
				Op: "insert", After: "end", Markdown: "A paragraph a live edit adds.",
			}}, model.Actor{Kind: "user", ID: "alice"}, nil); err != nil || !edit.Changed {
				t.Fatalf("edit the notes live (changed %v): %v", edit.Changed, err)
			}
			if err := ledger.Commit(ctx); err != nil {
				t.Fatalf("commit the live edit: %v", err)
			}
			live, _, err := r.documents.TextWithBlocks(ctx, r.notes)
			if err != nil {
				t.Fatalf("read the notes' live text: %v", err)
			}
			if _, err := r.database.Pool.Exec(ctx, `
				insert into artifact_versions (artifact_id, number, markdown, authors)
				select $1::uuid, max(number) + 1, $2, '[{"kind":"user","id":"alice"}]' from artifact_versions where artifact_id = $1::uuid
			`, r.notes, live); err != nil {
				t.Fatalf("write the live edit as a version a build without the block index writes: %v", err)
			}
		},
		Drive: func(t *testing.T) {
			tick, err := r.documents.ReconcileBlockIndex(ctx, docs.BlockIndexCursors{}, nil)
			if err != nil {
				t.Fatalf("run the block-index tick: %v", err)
			}
			if tick.Documents != 1 {
				t.Fatalf("the tick indexed %d document(s) (%d live ahead), want the notes alone", tick.Documents, tick.LiveAhead)
			}
		},
		Counts: newBlockCounted,
	}, {
		// A run of the command bar alice asks under the issue's project: its interaction node,
		// written before its going_requests row, and its one frame, the no-model error the answer
		// stores once the POST has answered.
		Name: "api/going.go#recordGoingRequest", Database: r.database,
		Sites:  []string{"api/going.go#recordGoingRequest", "api/going.go#appendGoingEvent"},
		Drive:  func(t *testing.T) { r.askRun(t, "What do the writers write?") },
		Counts: runNodeCounted,
	}, {
		// A run a process of the release before recorded with no node and left past its window
		// with no terminal frame: a pass of the maintenance sweep ends it with the deadline's error,
		// and that frame's write gives the run its node from its row first (lockGoingRun,
		// graphstore.WriteRun).
		Name: "api/going.go#lockGoingRun, a run an older pod recorded", Database: r.database,
		Sites: []string{"api/going.go#lockGoingRun", "graphstore/interaction.go#WriteRun", "api/going.go#appendGoingEvent"},
		Ready: func(t *testing.T) {
			if _, err := r.database.Pool.Exec(ctx, `
				insert into going_requests (author, project, words, created_at, ends_at)
				values ('{"kind":"user","id":"alice"}', 'SIZE', 'Who answered this?', now() - interval '1 minute', now() - interval '30 seconds')
			`); err != nil {
				t.Fatalf("record a run as an older pod does, with no node: %v", err)
			}
		},
		Drive: func(t *testing.T) {
			r.sweepUntil(t, "the maintenance sweep ending the older pod's run", `
				select exists (select 1 from going_events e join going_requests q on q.id = e.request_id
				               where q.words = 'Who answered this?')
			`)
		},
		Counts: runNodeCounted,
	}, {
		// A run alice asked an hour and a minute ago, ended with the no-model error: a pass of the
		// maintenance sweep states its interaction node gone and removes its rows (goRunGone, under
		// its node's row, which lockGoingRun takes), which appends the node's state tuple alone.
		Name: "api/going.go#goRunGone, a run an hour old", Database: r.database,
		Sites: []string{"api/going.go#goRunGone", "api/going.go#lockGoingRun"},
		Ready: func(t *testing.T) {
			swept = r.askRun(t, "Which run goes after an hour?")
			if _, err := r.database.Pool.Exec(ctx, `
				update going_requests set created_at = now() - interval '61 minutes', ends_at = now() - interval '60 minutes'
				where id = $1::uuid
			`, swept); err != nil {
				t.Fatalf("date run %s an hour and a minute back: %v", swept, err)
			}
		},
		Drive: func(t *testing.T) {
			r.sweepUntil(t, "the maintenance sweep stating run "+swept+" gone and removing its rows", `
				select exists (select 1 from graph_nodes where kind = $1 and id = $2 and state = $3)
				   and not exists (select 1 from going_requests where id = $2::uuid)
			`, graphstore.KindInteraction, swept, graphstore.StateGone)
		},
		Counts: map[graphcensus.StoredKind][]string{{graphstore.KindInteraction, graphstore.AttributeState}: {graphstore.KindInteraction}},
	}, {
		// An issue's title written for a run alice asked: the issue's node named changed by it.
		Name: "api/issue_patch.go#patchIssue, made for a run", Database: r.database,
		Sites: []string{"api/issue_patch.go#writeIssue"},
		Ready: func(t *testing.T) { run = r.askRun(t, "Retitle the issue.") },
		Drive: func(t *testing.T) {
			r.requestForRun(t, run, http.MethodPatch, "/api/v1/issues/"+r.issue,
				map[string]any{"title": "What the writers write, run by run"}, "alice", http.StatusOK)
		},
		Counts: changedByRunCounted(graphstore.KindIssue),
	}, {
		// An ask alice opens on the issue, its question reworded for a run she asked: the ask's node
		// named changed by it. The ask is one of its own, so the ask ses_asker opened keeps the
		// question alice's answer of it confirms (askDrives).
		Name: "api/asks.go#rewordAsk, made for a run", Database: r.database,
		Sites: []string{"api/asks.go#writeAskEdit"},
		Ready: func(t *testing.T) {
			reworded = decoded[model.Ask](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/asks",
				map[string]any{"question": "Which store does a run reword?"}, "alice", http.StatusCreated)).ID
			run = r.askRun(t, "Reword the ask.")
		},
		Drive: func(t *testing.T) {
			r.requestForRun(t, run, http.MethodPatch, "/api/v1/asks/"+reworded,
				map[string]any{"question": "Which store does a run reword, run by run?"}, "alice", http.StatusOK)
		},
		Counts: changedByRunCounted(graphstore.KindAsk),
	}, {
		// A comment of alice's reworded for a run she asked: the comment's node named changed by it.
		Name: "api/comment_actions.go#editCommentAs, made for a run", Database: r.database,
		Sites: []string{"api/comment_actions.go#editCommentAs"},
		Ready: func(t *testing.T) {
			edited = decoded[model.Comment](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/comments",
				map[string]any{"body": "A remark a run rewords."}, "alice", http.StatusCreated)).ID
			run = r.askRun(t, "Reword the remark.")
		},
		Drive: func(t *testing.T) {
			r.requestForRun(t, run, http.MethodPatch, "/api/v1/comments/"+edited,
				map[string]any{"body": "A remark a run reworded."}, "alice", http.StatusOK)
		},
		Counts: changedByRunCounted(graphstore.KindComment),
	}, {
		// A message of alice's on the issue, its words edited for a run she asked: the message's
		// node named changed by it.
		Name: "api/message_corrections.go#editMessageAs, made for a run", Database: r.database,
		Sites: []string{"api/message_corrections.go#editMessageAs"},
		Ready: func(t *testing.T) {
			correctedMessage = decoded[model.Message](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/messages",
				map[string]any{"body": "A message a run edits."}, "alice", http.StatusCreated)).ID
			run = r.askRun(t, "Edit the message.")
		},
		Drive: func(t *testing.T) {
			r.requestForRun(t, run, http.MethodPatch, "/api/v1/messages/"+correctedMessage,
				map[string]any{"body": "A message a run edited."}, "alice", http.StatusOK)
		},
		Counts: changedByRunCounted(graphstore.KindMessage),
	}, {
		// A comment of alice's on the issue deleted for a run she asked: the comment's node named
		// changed by it.
		Name: "api/comment_delete.go#deleteCommentAs, made for a run", Database: r.database,
		Sites: []string{"api/comment_delete.go#deleteCommentAs"},
		Ready: func(t *testing.T) {
			deletedComment = decoded[model.Comment](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/comments",
				map[string]any{"body": "A remark a run deletes."}, "alice", http.StatusCreated)).ID
			run = r.askRun(t, "Delete the remark.")
		},
		Drive: func(t *testing.T) {
			r.requestForRun(t, run, http.MethodDelete, "/api/v1/comments/"+deletedComment, nil, "alice", http.StatusOK)
		},
		Counts: changedByRunCounted(graphstore.KindComment),
	}, {
		// A message of alice's on the issue deleted for a run she asked: the message's node named
		// changed by it.
		Name: "api/message_corrections.go#deleteMessageAs, made for a run", Database: r.database,
		Sites: []string{"api/message_corrections.go#deleteMessageAs"},
		Ready: func(t *testing.T) {
			deletedMessage = decoded[model.Message](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/messages",
				map[string]any{"body": "A message a run deletes."}, "alice", http.StatusCreated)).ID
			run = r.askRun(t, "Delete the message.")
		},
		Drive: func(t *testing.T) {
			r.requestForRun(t, run, http.MethodDelete, "/api/v1/messages/"+deletedMessage, nil, "alice", http.StatusOK)
		},
		Counts: changedByRunCounted(graphstore.KindMessage),
	}, {
		// A trade-off lens on the spec with its verdict and one finding, as alice invokes it.
		Name: "api/reasoning_write.go#writeReasoningNodes, a lens and its finding", Database: r.database,
		Sites: []string{"api/reasoning_write.go#writeReasoningNodes"},
		Drive: func(t *testing.T) {
			lens = decoded[addressed](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/lenses", map[string]any{
				"on": "dispatch://" + r.issue + "/spec", "kind": "trade-off", "verdict": "Keep one store.",
				"findings": []string{"One store halves the writes."},
			}, "alice", http.StatusCreated)).Address
		},
		Counts: merged(lensCounted, findingCounted),
	}, {
		// A finding added to that lens on its own.
		Name: "api/reasoning_write.go#writeReasoningNodes, a finding", Database: r.database,
		Sites: []string{"api/reasoning_write.go#writeReasoningNodes"},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, nodeRoute(r.issue, lens, "findings"),
				map[string]any{"text": "Two stores double the reads."}, "alice", http.StatusCreated)
		},
		Counts: findingCounted,
	}, {
		// A risk under a pre-mortem lens of the spec.
		Name: "api/reasoning_write.go#writeReasoningNodes, a risk", Database: r.database,
		Sites: []string{"api/reasoning_write.go#writeReasoningNodes"},
		Ready: func(t *testing.T) {
			premortem = decoded[addressed](t, r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/lenses", map[string]any{
				"on": "dispatch://" + r.issue + "/spec", "kind": graphstore.LensKindPreMortem,
			}, "alice", http.StatusCreated)).Address
		},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, "/api/v1/issues/"+r.issue+"/risks", map[string]any{
				"lens": premortem, "heading": "The store outgrows its disk.", "early_warning": "The disk alarm fires.",
				"prevention": "Size the store before it ships.",
			}, "alice", http.StatusCreated)
		},
		Counts: map[graphcensus.StoredKind][]string{
			{graphstore.KindRisk, graphstore.AttributeVisibility}:   {graphstore.KindRisk},
			{graphstore.KindRisk, graphstore.AttributeState}:        {graphstore.KindRisk},
			{graphstore.KindRisk, graphstore.AttributeProject}:      {graphstore.KindRisk},
			{graphstore.KindRisk, graphstore.TuplePartOf}:           {graphstore.KindRisk},
			{graphstore.KindRisk, graphstore.AttributeHeading}:      {graphstore.KindRisk},
			{graphstore.KindRisk, graphstore.AttributeEarlyWarning}: {graphstore.KindRisk},
			{graphstore.KindRisk, graphstore.AttributePrevention}:   {graphstore.KindRisk},
			{graphstore.KindRisk, graphstore.TupleAuthoredBy}:       {graphstore.KindRisk},
		},
	}, {
		// A constraint under an issue whose spec holds a requirement, which the drive after this
		// one points at it.
		Name: "api/reasoning_write.go#writeReasoningNodes, a constraint", Database: r.database,
		Sites: []string{"api/reasoning_write.go#writeReasoningNodes"},
		Ready: func(t *testing.T) {
			requiring = decoded[struct {
				Key string `json:"key"`
			}](t, r.request(t, http.MethodPost, "/api/v1/issues", map[string]any{
				"project": "SIZE", "title": "What forces the writers",
				"spec": "An opening paragraph.\n\n:::requirement{#r1}\nEvery write is idempotent.\n:::\n",
			}, "alice", http.StatusCreated)).Key
		},
		Drive: func(t *testing.T) {
			constraint = decoded[addressed](t, r.request(t, http.MethodPost, "/api/v1/issues/"+requiring+"/constraints",
				map[string]any{"standard": "RFC 9110", "reference": "section 9.2.2"}, "alice", http.StatusCreated)).Address
		},
		Counts: map[graphcensus.StoredKind][]string{
			{graphstore.KindConstraint, graphstore.AttributeVisibility}: {graphstore.KindConstraint},
			{graphstore.KindConstraint, graphstore.AttributeState}:      {graphstore.KindConstraint},
			{graphstore.KindConstraint, graphstore.AttributeProject}:    {graphstore.KindConstraint},
			{graphstore.KindConstraint, graphstore.TuplePartOf}:         {graphstore.KindConstraint},
			{graphstore.KindConstraint, graphstore.AttributeStandard}:   {graphstore.KindConstraint},
			{graphstore.KindConstraint, graphstore.AttributeReference}:  {graphstore.KindConstraint},
			{graphstore.KindConstraint, graphstore.TupleAuthoredBy}:     {graphstore.KindConstraint},
		},
	}, {
		// The requirement's constrained_by appended to that constraint.
		Name: "api/reasoning_write.go#writeReasoningPointer, an append", Database: r.database,
		Sites: []string{"api/reasoning_write.go#writeReasoningPointer"},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, nodeRoute(requiring, refs.BlockRef("dispatch://"+requiring+"/spec", "r1"), "pointers"), map[string]any{
				"kind": graphstore.TupleConstrainedBy, "action": "append", "to": constraint,
			}, "alice", http.StatusOK)
		},
		Counts: map[graphcensus.StoredKind][]string{{refs.BlockNodeKind, graphstore.TupleConstrainedBy}: {graphstore.KindConstraint}},
	}, {
		// The trade-off lens's has_kind moved to another kind of the catalogue (graphstore.Retarget).
		Name: "api/reasoning_write.go#writeReasoningPointer, a retarget", Database: r.database,
		Sites: []string{"api/reasoning_write.go#writeReasoningPointer", "graphstore/reasoning.go#Retarget"},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, nodeRoute(r.issue, lens, "pointers"), map[string]any{
				"kind": graphstore.TupleHasKind, "action": "retarget", "from": "trade-off", "to": "botec",
			}, "alice", http.StatusOK)
		},
		Counts: map[graphcensus.StoredKind][]string{{graphstore.KindLens, graphstore.TupleHasKind}: {graphstore.KindLens}},
	}, {
		// The trade-off lens taken to overtaken.
		Name: "api/reasoning_write.go#writeNodeState", Database: r.database,
		Sites: []string{"api/reasoning_write.go#writeNodeState"},
		Drive: func(t *testing.T) {
			r.request(t, http.MethodPost, nodeRoute(r.issue, lens, "state"),
				map[string]any{"state": graphstore.StateOvertaken}, "alice", http.StatusOK)
		},
		Counts: map[graphcensus.StoredKind][]string{{graphstore.KindLens, graphstore.AttributeState}: {graphstore.KindLens}},
	}}, askDrives(t, r)...)
}

// The terms that count what several drives here append: a block a version states afresh, with its
// two base attributes, its in_document and its part_of, which the term block counts; a session's
// node with its two base attributes, made by the first write that records the session, which the
// term session counts; a run's interaction node, with its base attributes, its words, ends_at and
// source values and its authored_by, which the term interaction counts, and the one frame value of
// the run's terminal frame, which the term frame counts; a lens of alice's with its verdict and a
// finding under it, which the terms lens and lens_finding count; who asked an ask, which the term
// ask_opened counts beside the ask's other facts its create states; and a session's follow of an
// ask, which the term ask_follower counts.
var (
	newBlockCounted = map[graphcensus.StoredKind][]string{
		{refs.BlockNodeKind, graphstore.AttributeVisibility}: {"block"},
		{refs.BlockNodeKind, graphstore.AttributeState}:      {"block"},
		{refs.BlockNodeKind, graphstore.AttributeProject}:    {"block"},
		{refs.BlockNodeKind, refs.TupleInDocument}:           {"block"},
		{refs.BlockNodeKind, graphstore.TuplePartOf}:         {"block"},
	}
	sessionNodeCounted = map[graphcensus.StoredKind][]string{
		{graphstore.KindSession, graphstore.AttributeVisibility}: {graphstore.KindSession},
		{graphstore.KindSession, graphstore.AttributeState}:      {graphstore.KindSession},
	}
	runNodeCounted = map[graphcensus.StoredKind][]string{
		{graphstore.KindInteraction, graphstore.AttributeVisibility}: {graphstore.KindInteraction},
		{graphstore.KindInteraction, graphstore.AttributeState}:      {graphstore.KindInteraction},
		{graphstore.KindInteraction, graphstore.AttributeProject}:    {graphstore.KindInteraction},
		{graphstore.KindInteraction, graphstore.AttributeWords}:      {graphstore.KindInteraction},
		{graphstore.KindInteraction, graphstore.AttributeEndsAt}:     {graphstore.KindInteraction},
		{graphstore.KindInteraction, graphstore.AttributeSource}:     {graphstore.KindInteraction},
		{graphstore.KindInteraction, graphstore.TupleAuthoredBy}:     {graphstore.KindInteraction},
		{graphstore.KindInteraction, graphstore.AttributeFrame}:      {graphstore.AttributeFrame},
	}
	lensCounted = map[graphcensus.StoredKind][]string{
		{graphstore.KindLens, graphstore.AttributeVisibility}: {graphstore.KindLens},
		{graphstore.KindLens, graphstore.AttributeState}:      {graphstore.KindLens},
		{graphstore.KindLens, graphstore.AttributeProject}:    {graphstore.KindLens},
		{graphstore.KindLens, graphstore.TuplePartOf}:         {graphstore.KindLens},
		{graphstore.KindLens, graphstore.TupleHasKind}:        {graphstore.KindLens},
		{graphstore.KindLens, graphstore.AttributeVerdict}:    {graphstore.KindLens},
		{graphstore.KindLens, graphstore.AttributeArtifactID}: {graphstore.KindLens},
		{graphstore.KindLens, graphstore.TupleAuthoredBy}:     {graphstore.KindLens},
	}
	findingCounted = map[graphcensus.StoredKind][]string{
		{refs.BlockNodeKind, graphstore.AttributeVisibility}: {"lens_finding"},
		{refs.BlockNodeKind, graphstore.AttributeState}:      {"lens_finding"},
		{refs.BlockNodeKind, graphstore.AttributeProject}:    {"lens_finding"},
		{refs.BlockNodeKind, graphstore.TuplePartOf}:         {"lens_finding"},
		{refs.BlockNodeKind, graphstore.AttributeText}:       {"lens_finding"},
		{refs.BlockNodeKind, graphstore.TupleAuthoredBy}:     {"lens_finding"},
	}
	askAuthorCounted = map[graphcensus.StoredKind][]string{
		{graphstore.KindAsk, graphstore.TupleAuthoredBy}: {"ask_opened"},
	}
	followCounted = map[graphcensus.StoredKind][]string{
		{graphstore.KindAsk, graphstore.TupleFollowedBy}: {"ask_follower"},
	}
	// What a person's answer of an ask states on its node, which the term answer counts, and what
	// a resolution states, which the term ask_resolved counts.
	answerCounted = map[graphcensus.StoredKind][]string{
		{graphstore.KindAsk, graphstore.TupleAnswerState}: {"answer"},
		{graphstore.KindAsk, graphstore.TupleAnswer}:      {"answer"},
		{graphstore.KindAsk, graphstore.TupleSelected}:    {"answer"},
		{graphstore.KindAsk, graphstore.TupleAnsweredAt}:  {"answer"},
		{graphstore.KindAsk, graphstore.TupleAnsweredBy}:  {"answer"},
		{graphstore.KindAsk, graphstore.TupleDecidedBy}:   {"answer"},
	}
	resolutionCounted = map[graphcensus.StoredKind][]string{
		{graphstore.KindAsk, graphstore.TupleAnswerState}: {"ask_resolved"},
		{graphstore.KindAsk, graphstore.TupleResolution}:  {"ask_resolved"},
	}
)

// changedByRunCounted is what a write made for a run appends of the node of kind it changed and
// moved nothing else of: the changed_by_run into the run's interaction, which the term interaction
// counts.
func changedByRunCounted(kind string) map[graphcensus.StoredKind][]string {
	return map[graphcensus.StoredKind][]string{{kind, graphstore.TupleChangedByRun}: {graphstore.KindInteraction}}
}

// objectNodeCounted is what a create of an issue, a document, an ask or a message of a project
// appends of the object's node: its visibility, its state and its project, which the term of its
// kind counts.
func objectNodeCounted(kind string) map[graphcensus.StoredKind][]string {
	return map[graphcensus.StoredKind][]string{
		{kind, graphstore.AttributeVisibility}: {kind},
		{kind, graphstore.AttributeState}:      {kind},
		{kind, graphstore.AttributeProject}:    {kind},
	}
}

// merged is every kind each of counts holds, its terms joined where two hold one kind.
func merged(counts ...map[graphcensus.StoredKind][]string) map[graphcensus.StoredKind][]string {
	joined := map[graphcensus.StoredKind][]string{}
	for _, count := range counts {
		for kind, terms := range count {
			for _, term := range terms {
				if !slices.Contains(joined[kind], term) {
					joined[kind] = append(joined[kind], term)
				}
			}
		}
	}
	return joined
}
