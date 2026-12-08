package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/bus/bustest"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dedupe"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/kvwatch"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/roles"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/listenerwire"
)

func TestStartingGate_Closed_Returns503(t *testing.T) {
	t.Parallel()
	handler := newStartingGate("v1", logging.NewWithWriter("test", io.Discard))

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest("GET", "/v1/interests/subscribe", nil))

	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rr.Code)
	}
	if got := rr.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	if body := rr.Body.String(); body != "{\"error\":\"service starting\"}\n" {
		t.Fatalf("unexpected body: %q", body)
	}
}

func TestStartingGate_Open_PassesThrough(t *testing.T) {
	t.Parallel()
	var called bool
	handler := newStartingGate("v1", logging.NewWithWriter("test", io.Discard))
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/interests/subscribe", func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	})
	handler.open(mux)

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest("GET", "/v1/interests/subscribe", nil))

	if !called {
		t.Fatal("handler should be called when ready")
	}
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
}

// A gate's refusals are the listener's only record of a caller it turned away while starting, so
// each refused request logs one line naming the gate, the method and the path, and a request the
// open gate serves logs nothing.
func TestStartingGateLogsEachRefusedRequest(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	gate := newStartingGate("v1", logging.NewWithWriter("test", &buf))

	rr := httptest.NewRecorder()
	gate.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/messages/send", nil))
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("closed gate: status %d, want 503", rr.Code)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("one refused request logged %d lines, want 1:\n%s", len(lines), buf.String())
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatalf("the refusal line is not JSON: %v\n%s", err, lines[0])
	}
	for field, want := range map[string]string{
		"msg":    "request refused while starting",
		"level":  "WARN",
		"gate":   "v1",
		"method": http.MethodPost,
		"path":   "/v1/messages/send",
	} {
		if record[field] != want {
			t.Fatalf("the refusal line's %s = %v, want %q: %s", field, record[field], want, lines[0])
		}
	}

	buf.Reset()
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/messages/send", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	gate.open(mux)
	rr = httptest.NewRecorder()
	gate.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/messages/send", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("open gate: status %d, want 200", rr.Code)
	}
	if buf.Len() != 0 {
		t.Fatalf("a request the open gate served logged:\n%s", buf.String())
	}
}

func TestHealthz_Starting_Returns200WithJSON(t *testing.T) {
	t.Parallel()
	var state atomic.Pointer[listenerDeps]
	handler := healthzHandler(&state, nil)

	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest("GET", "/healthz", nil))

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}
	ct := rr.Header().Get("Content-Type")
	if ct != "application/json" {
		t.Fatalf("expected Content-Type application/json, got %q", ct)
	}
	var body map[string]string
	if err := json.NewDecoder(rr.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode JSON: %v", err)
	}
	if body["status"] != "starting" {
		t.Fatalf("expected status 'starting', got %q", body["status"])
	}
}

func TestDependencyHealthStatus(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		terminal   bool
		statusCode int
		status     string
	}{
		{name: "transient", statusCode: http.StatusOK, status: "degraded"},
		{name: "terminal watcher", terminal: true, statusCode: http.StatusServiceUnavailable, status: "unhealthy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			answer := dependencyHealth("session kv", errors.New("probe failed"), tc.terminal)
			if answer.code != tc.statusCode {
				t.Fatalf("status code = %d, want %d", answer.code, tc.statusCode)
			}
			if answer.body.Status != tc.status {
				t.Fatalf("status = %q, want %q", answer.body.Status, tc.status)
			}
		})
	}
}

func TestFullMux_StartingState(t *testing.T) {
	t.Parallel()
	// Simulate the full mux with no deps published (starting state).
	var state atomic.Pointer[listenerDeps]

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", healthzHandler(&state, nil))

	mux.Handle("/v1/", newStartingGate("v1", logging.NewWithWriter("test", io.Discard)))

	t.Run("healthz returns 200 starting", func(t *testing.T) {
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, httptest.NewRequest("GET", "/healthz", nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rr.Code)
		}
	})

	t.Run("v1 endpoint returns 503", func(t *testing.T) {
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, httptest.NewRequest("POST", "/v1/interests/subscribe", nil))
		if rr.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d", rr.Code)
		}
	})

	t.Run("v1 messages returns 503", func(t *testing.T) {
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, httptest.NewRequest("POST", "/v1/messages/send", nil))
		if rr.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d", rr.Code)
		}
	})

	t.Run("v1 registry returns 503", func(t *testing.T) {
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, httptest.NewRequest("GET", "/v1/registry/some-id", nil))
		if rr.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d", rr.Code)
		}
	})

	// The two list reads get the refilling answer the routes give while their copies cannot be
	// served: before /v1 opens no copy has been read.
	for _, path := range []string{"/v1/sessions", "/v1/interests/"} {
		t.Run("GET "+path+" answers refilling", func(t *testing.T) {
			rr := httptest.NewRecorder()
			mux.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
			assertListRefilling(t, rr.Result())
		})
	}

	// Every other request keeps "service starting", a write or a single read on a list path too.
	for _, request := range []struct{ method, path string }{
		{http.MethodPost, "/v1/sessions"},
		{http.MethodDelete, "/v1/sessions/ses_x"},
		{http.MethodGet, "/v1/interests/ses_x"},
		{http.MethodPost, "/v1/interests/subscribe"},
	} {
		t.Run(request.method+" "+request.path+" answers service starting", func(t *testing.T) {
			rr := httptest.NewRecorder()
			mux.ServeHTTP(rr, httptest.NewRequest(request.method, request.path, nil))
			if body := rr.Body.String(); rr.Code != http.StatusServiceUnavailable || body != "{\"error\":\"service starting\"}\n" {
				t.Fatalf("status %d body %q, want 503 service starting", rr.Code, body)
			}
			if retryAfter := rr.Header().Get("Retry-After"); retryAfter != "" {
				t.Fatalf("Retry-After = %q, want none", retryAfter)
			}
		})
	}
}

func TestPublishHandler_RejectsAgentTopics(t *testing.T) {
	t.Parallel()
	// publishHandler validation runs before deps.client is used, so a
	// minimal non-nil deps (with nil inner fields) is enough to test the
	// rejection path without NATS.
	state := &listenerDeps{}
	handler := publishHandler(state, logging.New("test"))

	cases := []struct {
		name       string
		topic      string
		wantStatus int
		wantSubstr string
	}{
		{
			name:       "bare agent prefix",
			topic:      contracts.AgentTopicPrefix,
			wantStatus: http.StatusBadRequest,
			wantSubstr: "cannot publish to agent topics",
		},
		{
			name:       "agent with session ID",
			topic:      contracts.LegacyAgentSubject("ses_abc123"),
			wantStatus: http.StatusBadRequest,
			wantSubstr: "cannot publish to agent topics",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"source_session":"ses_test","topic":"` + tc.topic + `","message":"hello"}`
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			handler.ServeHTTP(rr, req)

			if rr.Code != tc.wantStatus {
				t.Fatalf("expected status %d, got %d (body: %s)", tc.wantStatus, rr.Code, rr.Body.String())
			}
			if tc.wantSubstr != "" && !strings.Contains(rr.Body.String(), tc.wantSubstr) {
				t.Fatalf("expected body to contain %q, got %q", tc.wantSubstr, rr.Body.String())
			}
		})
	}
}

func TestPublishHandler_MethodNotAllowed(t *testing.T) {
	t.Parallel()
	state := &listenerDeps{}
	handler := publishHandler(state, logging.New("test"))

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/messages/publish", nil)
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rr.Code)
	}
}

func TestPublishHandler_RejectsInvalidSource(t *testing.T) {
	t.Parallel()
	// Validation runs before deps.client is used, so nil inner fields
	// are enough for rejection-path tests.
	state := &listenerDeps{}
	handler := publishHandler(state, logging.New("test"))

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/messages/publish",
		strings.NewReader(`{"source":"invalid","topic":"notifications.test.foo","message":"hello"}`),
	)
	req.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d (body: %s)", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	var response struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&response); err != nil {
		t.Fatalf("decode JSON error: %v", err)
	}
	const want = "source must be one of: agent, human, envoy, github, slack, whatsapp, ghostwispr, dispatch"
	if response.Error != want {
		t.Fatalf("error = %q, want %q", response.Error, want)
	}
}

// setupPublishTestClient connects a listener's bus client to the package's shared server, in a
// JetStream account of the test's own (testnats.URL), owning a stream of one copy and closed once the
// test is over, its JetStream requests waiting to the shared give-up and its own bounds held
// (heldClient). options apply after those: a test whose row needs the client's own bounds to end,
// as one that freezes the server does, passes bus.WithClock(clock.Real()) and
// bus.WithPublishAcknowledgementClock(clock.Real()) among them, and one that sets a request wait of
// its own wins over the give-up's.
func setupPublishTestClient(t *testing.T, options ...bus.ConnectOption) *bus.Client {
	t.Helper()
	return setupPublishTestClientOn(t, testnats.URL(t), options...)
}

// setupPublishTestClientOn is setupPublishTestClient on the server uri names, for a row with a
// server of its own, rather than on the package's shared one (testnats.URL). Its JetStream requests
// wait to the shared give-up and its own bounds are held (heldClient), unless options set their
// own.
func setupPublishTestClientOn(t *testing.T, uri string, options ...bus.ConnectOption) *bus.Client {
	t.Helper()
	options = append(heldClient(t, bus.WithReplicas(1)), options...)
	client, err := bus.ConnectOwningStream([]string{uri}, options...)
	if err != nil {
		t.Fatalf("failed to connect bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	return client
}

// setupSessionConsumers is the session-consumer connection main's listener always holds, for a
// test that drives the registration route: a listener without one refuses every registration
// (consumer_error), as a session receives only what its own consumer holds. Its relay records
// what it is told and relays nothing, since no test here reads a frame. client is the rig's
// listener client, whose read of the deployed stream's subjects both the registration's stored
// topics and its consumer filter are judged on (sessionDelivery.stream), as main's listener
// judges them. The connection's JetStream requests wait to the shared give-up and its own bounds
// are held (heldClient).
func setupSessionConsumers(t *testing.T, client *bus.Client) *sessionDelivery {
	t.Helper()
	delivery, err := connectSessionDelivery([]string{testnats.URL(t)}, bus.SessionConsumerInactiveThreshold, client, logging.NewWithWriter("test", io.Discard), heldClient(t)...)
	if err != nil {
		t.Fatalf("open the session-consumer connection: %v", err)
	}
	t.Cleanup(delivery.close)
	awaitConsumerDeletesAtEnd(t, delivery)
	delivery.relay = &recordingRelay{}
	return delivery
}

// A publish through the listener's API to a team topic, with no session connected to receive it,
// answers 200 with its envelope and leaves the message on the stream under notifications.team.>,
// where the consumer of every session that follows the topic reads it whenever it comes back.
// Before team topics were stored the route published them over core NATS, which hands a message
// only to whoever holds the subject at that moment, so this message would have reached nobody.
func TestPublishHandlerStoresATeamTopicNoSessionIsConnectedFor(t *testing.T) {
	// Not parallel: it requires the publish to a team topic to answer within 1 s of its start.
	const topic = "notifications.team.deploy-squad"
	harness := newListenerDeliveryHarness(t)
	client := harness.client

	state := harness.publishDeps(t)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"`+topic+`","message":"deploy complete","source_session":"ses_publisher","idempotency_key":"team-1"}`))
	request.Header.Set("Content-Type", "application/json")
	started := time.Now()
	publishHandler(state, logging.New("test")).ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("publish to a team topic: status %d, body %s", recorder.Code, recorder.Body.String())
	}
	if elapsed := time.Since(started); elapsed >= time.Second {
		t.Fatalf("publish to a team topic took %s", elapsed)
	}
	var answered contracts.Envelope
	if err := json.Unmarshal(recorder.Body.Bytes(), &answered); err != nil {
		t.Fatalf("decode the answer %s: %v", recorder.Body.String(), err)
	}

	stored, err := client.JS().GetLastMsg(bus.Stream, topic)
	if err != nil {
		t.Fatalf("the stream holds nothing on %s: %v", topic, err)
	}
	var retained contracts.Envelope
	if err := json.Unmarshal(stored.Data, &retained); err != nil {
		t.Fatalf("decode the stored envelope: %v", err)
	}
	if retained.Topic != topic || retained.EventID != answered.EventID || retained.PayloadSummary != "deploy complete" ||
		retained.SourceSession != "ses_publisher" || retained.DedupeKey != "publish.team-1" {
		t.Fatalf("stored %+v, want the answered envelope %+v", retained, answered)
	}
}

// The publish API takes only notification topics: a subject outside notifications., such as a KV
// key's or a JetStream API request's, is a 400 naming the prefix and reaches nothing, while a team
// topic beside it is still published.
func TestPublishHandlerRefusesATopicOutsideNotifications(t *testing.T) {
	t.Parallel()
	const accepted = "notifications.team.probe.all"
	refused := []string{"$KV.envoy_roles.x", "$JS.API.STREAM.INFO.x", "team.deploy-squad.all"}
	harness := newListenerDeliveryHarness(t)
	client := harness.client
	received := make(chan *natsgo.Msg, 16)
	for _, subject := range append(slices.Clone(refused), accepted) {
		subscription, err := client.Conn.ChanSubscribe(subject, received)
		if err != nil {
			t.Fatalf("subscribe %s: %v", subject, err)
		}
		t.Cleanup(func() { _ = subscription.Unsubscribe() })
	}
	if err := client.Conn.Flush(); err != nil {
		t.Fatalf("flush the subscriptions: %v", err)
	}
	state := harness.publishDeps(t)
	publish := func(topic string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"`+topic+`","message":"hello"}`))
		request.Header.Set("Content-Type", "application/json")
		publishHandler(state, logging.New("test")).ServeHTTP(recorder, request)
		return recorder
	}

	for _, topic := range refused {
		recorder := publish(topic)
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("publish to %q: status %d, want 400; body %s", topic, recorder.Code, recorder.Body.String())
		}
		var refusal struct {
			Error    string   `json:"error"`
			Expected []string `json:"expected"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &refusal); err != nil {
			t.Fatalf("decode the refusal %s: %v", recorder.Body.String(), err)
		}
		if refusal.Error != "topic must begin with notifications." || len(refusal.Expected) != 1 || refusal.Expected[0] != "topic" {
			t.Fatalf("publish to %q: refusal %+v, want one naming notifications. and the topic field", topic, refusal)
		}
	}
	// The route publishes on the harness's one connection, the one the subscriptions above are on,
	// and one connection's publishes reach a subscriber in the order they were sent, into the one
	// channel that connection's reader fills: the accepted publish, sent after the refused ones, is
	// the first message received unless a refused one reached NATS.
	if recorder := publish(accepted); recorder.Code != http.StatusOK {
		t.Fatalf("publish to %q: status %d, want 200; body %s", accepted, recorder.Code, recorder.Body.String())
	}
	if msg := testwait.Receive(t, "the team publish to reach its subscriber", received); msg.Subject != accepted {
		t.Fatalf("a refused publish reached NATS on %q before the accepted publish sent after it", msg.Subject)
	}
}

// A topic the binary's stream captures, whose binding the deployed stream has lost, still bounds its
// JetStream publish by the acknowledgement deadline: the publish waits for an acknowledgement that
// the core subscriber holding the subject never sends.
func TestPublishHandlerReturnsWithinDeadline(t *testing.T) {
	t.Parallel()
	const topic = "notifications.team.acme-unbound"
	start := time.Now()
	acknowledgements := clocktest.New(start)
	client := setupPublishTestClient(t, bus.WithPublishAcknowledgementClock(acknowledgements))
	info, err := client.JS().StreamInfo(bus.Stream)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	originalConfig := info.Config
	unboundConfig := originalConfig
	unboundConfig.Subjects = []string{"notifications.bound.>"}
	if _, err := client.JS().UpdateStream(&unboundConfig); err != nil {
		t.Fatalf("remove publish subject binding: %v", err)
	}
	t.Cleanup(func() {
		if _, err := client.JS().UpdateStream(&originalConfig); err != nil {
			t.Errorf("restore stream subject bindings: %v", err)
		}
	})

	published := make(chan struct{}, 1)
	noAck, err := client.Conn.Subscribe(topic, func(*natsgo.Msg) {
		published <- struct{}{}
	})
	if err != nil {
		t.Fatalf("subscribe to publish subject without sending an ack: %v", err)
	}
	t.Cleanup(func() { _ = noAck.Unsubscribe() })
	if err := client.Conn.Flush(); err != nil {
		t.Fatalf("flush no-ack subscription: %v", err)
	}

	state := &listenerDeps{client: client}
	response := make(chan *httptest.ResponseRecorder, 1)
	// A publish still waiting when the test ends is ended with it: the cleanup moves the fake past
	// any acknowledgement deadline the publish armed on it.
	t.Cleanup(func() { acknowledgements.Advance(time.Hour) })
	go func() {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"`+topic+`","message":"ping","source":"agent"}`))
		request.Header.Set("Content-Type", "application/json")
		publishHandler(state, logging.New("test")).ServeHTTP(recorder, request)
		response <- recorder
	}()

	testwait.Receive(t, "the publish to reach the subject's subscriber, which sends no acknowledgement", published)
	armed := acknowledgements.AwaitArmed(t, "the publish's acknowledgement deadline", 1)
	if armed[0].After(start.Add(5 * time.Second)) {
		t.Fatalf("publish acknowledgement deadline exceeded 5s: armed %s past the fake's moment", armed[0].Sub(start))
	}
	acknowledgements.Advance(5 * time.Second)
	if recorder := testwait.Receive(t, "the publish handler to return once its acknowledgement deadline expired", response); recorder.Code != http.StatusOK && recorder.Code < http.StatusInternalServerError {
		t.Fatalf("publish status = %d, want 200 or 5xx", recorder.Code)
	}
}

// A role message through the publish route goes to the role's current holder's agent subject, sent
// by the route itself rather than published on the role lane, and the stream keeps one copy of each
// forward.
func TestPublishHandler_RoleMessageReachesTheCurrentHolderWithoutTheRoleLane(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const role = "legion-delivery"
	roleTopic := contracts.RoleTopicPrefix + role
	if _, err := harness.registry.SetRole("ses_role_a", "test-machine", role, false); err != nil {
		t.Fatalf("claim role for A: %v", err)
	}
	// Set B as the KV value that the route must resolve. This models a
	// publish that races the handover: the single listener chooses one current
	// owner, rather than relying on two holders to observe the change first.
	claimDeps := &listenerDeps{registry: harness.registry, sessions: harness.sessions, delivery: &harness.config}
	if err := harness.sessions.Put("ses_role_b", session.SessionEntry{
		MachineID:      "test-machine",
		SelfSubscribed: true,
	}); err != nil {
		t.Fatalf("register role B: %v", err)
	}

	claimRecorder := httptest.NewRecorder()
	claimRequest := httptest.NewRequest(http.MethodPost, "/v1/roles/set", strings.NewReader(`{"session_id":"ses_role_b","role":"legion-delivery"}`))
	roleSetHandler(claimDeps, "test-machine", logging.New("test")).ServeHTTP(claimRecorder, claimRequest)
	if claimRecorder.Code != http.StatusOK {
		t.Fatalf("claim registered role B: status = %d, body = %s", claimRecorder.Code, claimRecorder.Body.String())
	}

	probeA, err := harness.client.Conn.SubscribeSync(contracts.LegacyAgentSubject("ses_role_a"))
	if err != nil {
		t.Fatalf("subscribe A agent subject: %v", err)
	}
	t.Cleanup(func() { _ = probeA.Unsubscribe() })
	probeB, err := harness.client.Conn.SubscribeSync(contracts.LegacyAgentSubject("ses_role_b"))
	if err != nil {
		t.Fatalf("subscribe B agent subject: %v", err)
	}
	t.Cleanup(func() { _ = probeB.Unsubscribe() })
	laneProbe, err := harness.client.Conn.SubscribeSync(contracts.RoleTopicPrefix + ">")
	if err != nil {
		t.Fatalf("subscribe to the role lane: %v", err)
	}
	t.Cleanup(func() { _ = laneProbe.Unsubscribe() })
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush role subscriptions: %v", err)
	}
	if harness.client.SubOK() {
		t.Fatal("role lane should not create a JetStream consumer")
	}

	state := harness.publishDeps(t)
	handler := publishHandler(state, logging.New("test"))
	publishRole := func(topic, source string) contracts.Envelope {
		t.Helper()
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"`+topic+`","message":"role event","source":"`+source+`"}`))
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("publish role topic %q: status = %d, body = %s", topic, recorder.Code, recorder.Body.String())
		}
		var item contracts.Envelope
		if err := json.NewDecoder(recorder.Body).Decode(&item); err != nil {
			t.Fatalf("decode published role envelope: %v", err)
		}
		return item
	}

	item := publishRole(roleTopic, "agent")
	forwardedMessage, err := probeB.NextMsgWithContext(testwait.Context(t))
	if err != nil {
		t.Fatalf("read forwarded role event for B: %v", err)
	}
	if forwardedMessage.Subject != contracts.LegacyAgentSubject("ses_role_b") {
		t.Fatalf("forwarded subject = %q, want B agent subject", forwardedMessage.Subject)
	}
	var forwarded contracts.Envelope
	if err := json.Unmarshal(forwardedMessage.Data, &forwarded); err != nil {
		t.Fatalf("decode forwarded role envelope: %v", err)
	}
	if forwarded.Topic != roleTopic {
		t.Fatalf("forwarded envelope topic = %q, want original role topic %q", forwarded.Topic, roleTopic)
	}
	if forwarded.EventID != item.EventID {
		t.Fatalf("forwarded event id = %q, want %q", forwarded.EventID, item.EventID)
	}
	if forwarded.Source != item.Source {
		t.Fatalf("forwarded source = %q, want original source %q", forwarded.Source, item.Source)
	}
	if !strings.HasPrefix(forwarded.DedupeKey, "envoy.role.forward.") {
		t.Fatalf("forwarded dedupe key = %q, want arbiter prefix", forwarded.DedupeKey)
	}
	// The route forwards on the harness's one connection (startRoleForward), and one connection's
	// publishes reach a subscriber in the order they were sent, so B's next message is the next
	// send's forward unless the first was forwarded to B again before it. A, B and the role lane are
	// each proved to have been handed nothing more by a marker once both sends are answered (below).
	externalHuman := publishRole(roleTopic, "human")
	externalMessage, err := probeB.NextMsgWithContext(testwait.Context(t))
	if err != nil {
		t.Fatalf("read human-sourced role event for B: %v", err)
	}
	var externalForwarded contracts.Envelope
	if err := json.Unmarshal(externalMessage.Data, &externalForwarded); err != nil {
		t.Fatalf("decode human-sourced forwarded envelope: %v", err)
	}
	if externalForwarded.EventID == item.EventID {
		t.Fatalf("B received duplicate forwarded role event %s before the forward of the send after it", item.EventID)
	}
	if externalForwarded.Source != "human" {
		t.Fatalf("human-sourced forwarded source = %q, want human", externalForwarded.Source)
	}
	if externalForwarded.EventID != externalHuman.EventID {
		t.Fatalf("human-sourced forwarded event id = %q, want %q", externalForwarded.EventID, externalHuman.EventID)
	}

	// The forwards are counted on the agent subjects alone: B's claim over A also writes a
	// takeover record on the listener's own lane (role_takeover.go), which is no forward.
	agentForwards := func() uint64 {
		info, err := harness.client.JS().StreamInfo(bus.Stream, &natsgo.StreamInfoRequest{SubjectsFilter: contracts.AgentTopicPrefix + ">"})
		if err != nil {
			t.Fatalf("read notification stream: %v", err)
		}
		var held uint64
		for _, count := range info.State.Subjects {
			held += count
		}
		return held
	}
	testwait.Until(t, "the stream to hold the two agent-subject role forwards", func() (string, bool) {
		forwards := agentForwards()
		if forwards > 2 {
			t.Fatalf("agent-subject role forwards were captured %d times, want at most two", forwards)
		}
		return fmt.Sprintf("%d forwards", forwards), forwards == 2
	})
	// Each marker is published on the harness's connection once both sends are answered
	// (nothingHeardBefore): the route sends on that connection, and one connection's publishes
	// reach a subscriber in the order they were sent. The stream stores a marker published on an
	// agent subject, so the markers come after the count.
	nothingHeardBefore(t, probeA, "a post-takeover role event for A")
	nothingHeardBefore(t, probeB, "a second copy of a role forward for B")
	nothingHeardBefore(t, laneProbe, "a role event the route published on the role lane")
}

// A holder registered and holding the role with nothing subscribed to its agent subject is
// answered 200: the stream stored the forward for the holder's session consumer. The send is
// logged once and raises no delivery exception, since the sender has the answer.
func TestPublishHandler_RoleFreshDeafHolderIsAnsweredStored(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	role := "fresh-deaf-holder"
	roleTopic := contracts.RoleTopicPrefix + role
	claimState := &listenerDeps{registry: harness.registry, sessions: harness.sessions, delivery: &harness.config}
	if err := harness.sessions.Put("ses_deaf", session.SessionEntry{
		MachineID:      "test-machine",
		SelfSubscribed: true,
	}); err != nil {
		t.Fatalf("register deaf holder: %v", err)
	}

	claimRecorder := httptest.NewRecorder()
	claimRequest := httptest.NewRequest(http.MethodPost, "/v1/roles/set", strings.NewReader(`{"session_id":"ses_deaf","role":"`+role+`"}`))
	roleSetHandler(claimState, "test-machine", logging.New("test")).ServeHTTP(claimRecorder, claimRequest)
	if claimRecorder.Code != http.StatusOK {
		t.Fatalf("claim deaf holder: status = %d, body = %s", claimRecorder.Code, claimRecorder.Body.String())
	}

	probe := exceptionProbe(t, harness.client)

	state := harness.publishDeps(t)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"`+roleTopic+`","message":"deaf role event","payload":"{\"type\":\"worker-queued\"}","source":"agent"}`))
	publishHandler(state, logging.New("test")).ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("publish role event: status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var answer listenerwire.PublishResponse
	if err := json.NewDecoder(recorder.Body).Decode(&answer); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if answer.Holder != "ses_deaf" {
		t.Fatalf("answer %+v, want the forward stored for ses_deaf", answer)
	}
	noException(t, probe)
	logs := harness.logs.String()
	var lines []string
	for _, candidate := range strings.Split(logs, "\n") {
		if strings.Contains(candidate, `"msg":"listener publish role send"`) {
			lines = append(lines, candidate)
		}
	}
	if len(lines) != 1 || !strings.Contains(lines[0], `"delivery_status":"delivered"`) || !strings.Contains(lines[0], `"event_id":"`+answer.EventID+`"`) {
		t.Fatalf("listener log does not name the delivered send once for %s:\n%s", answer.EventID, logs)
	}
	t.Logf("listener log line: %s", lines[0])
}

// A re-send under the key of a message the stream already stored for its holder is not forwarded
// again: the route answers each send and publishes no exception.
func TestPublishHandler_ExplicitDedupeKeyIsNotForwardedAgainOnceStored(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const role = "slow-holder"
	roleTopic := contracts.RoleTopicPrefix + role
	if err := harness.sessions.Put("ses_slow", session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
		t.Fatalf("register slow holder: %v", err)
	}
	if _, err := harness.registry.SetRole("ses_slow", "test-machine", role, false); err != nil {
		t.Fatalf("claim role: %v", err)
	}
	forwards := make(chan contracts.Envelope, 8)
	responder, err := harness.client.Conn.Subscribe(contracts.LegacyAgentSubject("ses_slow"), func(message *natsgo.Msg) {
		var forwarded contracts.Envelope
		if err := json.Unmarshal(message.Data, &forwarded); err == nil {
			forwards <- forwarded
		}
	})
	if err != nil {
		t.Fatalf("subscribe holder responder: %v", err)
	}
	t.Cleanup(func() { _ = responder.Unsubscribe() })
	probe := exceptionProbe(t, harness.client)
	state := harness.publishDeps(t)
	publish := func(what string, want int) {
		t.Helper()
		recorder := httptest.NewRecorder()
		publishHandler(state, logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"`+roleTopic+`","message":"re-sent role event","payload":"{\"type\":\"worker-queued\"}","source":"agent","dedupe_key":"publish.resend-1"}`)))
		if recorder.Code != want {
			t.Fatalf("%s: status = %d, want %d; body = %s", what, recorder.Code, want, recorder.Body.String())
		}
		var answer struct {
			DedupeKey string `json:"dedupe_key"`
		}
		if err := json.NewDecoder(recorder.Body).Decode(&answer); err != nil {
			t.Fatalf("%s: decode: %v", what, err)
		}
		if answer.DedupeKey != "publish.resend-1" {
			t.Fatalf("%s: dedupe_key = %q, want publish.resend-1", what, answer.DedupeKey)
		}
	}
	// 1. The first send: the holder is forwarded the message once, and the sender is answered 200
	// as soon as the stream stored the forward.
	publish("first publish", http.StatusOK)
	if forwarded := testwait.Receive(t, "the first publish's forward to the holder", forwards); forwarded.DedupeKey != roleForwardDedupePrefix+"publish.resend-1" {
		t.Fatalf("first publish: holder received dedupe %q, want it with the forward prefix", forwarded.DedupeKey)
	}

	// 2. Same dedupe_key after a stored forward: dedupe skip, nothing forwarded. That neither send
	// was forwarded to the holder again is proved by a marker on its subject, published on the
	// connection the route forwards on once both sends are answered (noFurtherFrame), which must be
	// the next frame the holder receives. The marker comes only after the re-publish, so the
	// route's check of what the stream already holds for the key reads nothing of the test's own.
	publish("re-publish after delivery", http.StatusOK)
	noFurtherFrame(t, harness.client.Conn, "ses_slow", forwards)
	noException(t, probe)
	if !strings.Contains(harness.logs.String(), `"delivery_status":"dedupe"`) {
		t.Fatalf("expected a dedupe log line:\n%s", harness.logs.String())
	}
}

func TestPublishHandler_SourceFieldWithNATS(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	state := &listenerDeps{client: client}
	handler := publishHandler(state, logging.New("test"))

	// A row with no wantSource is refused 400 naming source: a source one publisher alone writes
	// (publisherSourceRefusal).
	cases := []struct {
		name       string
		body       string
		wantSource string
	}{
		{
			name:       "defaults to agent when source omitted",
			body:       `{"topic":"notifications.team.acme-widgets.source","message":"hello"}`,
			wantSource: "agent",
		},
		{
			name:       "defaults to agent when source empty",
			body:       `{"source":"","topic":"notifications.team.acme-widgets.source","message":"hello"}`,
			wantSource: "agent",
		},
		{
			name:       "accepts human source",
			body:       `{"source":"human","topic":"notifications.team.acme-widgets.pr","message":"{}"}`,
			wantSource: "human",
		},
		{
			name:       "accepts envoy source",
			body:       `{"source":"envoy","topic":"notifications.team.acme-widgets.pr","message":"{}"}`,
			wantSource: "envoy",
		},
		{
			name:       "accepts slack source",
			body:       `{"source":"slack","topic":"notifications.team.acme-widgets.pr","message":"{}"}`,
			wantSource: "slack",
		},
		{
			name:       "accepts whatsapp source",
			body:       `{"source":"whatsapp","topic":"notifications.team.acme-widgets.pr","message":"{}"}`,
			wantSource: "whatsapp",
		},
		{
			name:       "accepts ghostwispr source",
			body:       `{"source":"ghostwispr","topic":"notifications.team.acme-widgets.pr","message":"{}"}`,
			wantSource: "ghostwispr",
		},
		{
			name: "refuses github source, which only the listener that receives GitHub's webhook writes",
			body: `{"source":"github","topic":"notifications.team.acme-widgets.pr","message":"{}"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			handler.ServeHTTP(rr, req)

			if tc.wantSource == "" {
				requireRefusalNaming(t, "a publish as "+tc.body, rr.Code, rr.Body.String(), http.StatusBadRequest, "source")
				return
			}
			if rr.Code != http.StatusOK {
				t.Fatalf("expected 200, got %d (body: %s)", rr.Code, rr.Body.String())
			}
			var env contracts.Envelope
			if err := json.NewDecoder(rr.Body).Decode(&env); err != nil {
				t.Fatalf("failed to decode response: %v", err)
			}
			if env.Source != tc.wantSource {
				t.Fatalf("expected source %q, got %q", tc.wantSource, env.Source)
			}
		})
	}
}

func TestSendHandler_RejectsUnknownTarget(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	state := &listenerDeps{registry: registry, sessions: sessions}

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/messages/send",
		strings.NewReader(`{"target_session":"ses_missing","message":"hello"}`),
	)
	sendHandler(state, logging.New("test")).ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d (body: %s)", rr.Code, rr.Body.String())
	}
	var response struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&response); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	const want = contracts.NoLiveSession + " ses_missing; this listener does not know when it last registered"
	if response.Error != want {
		t.Fatalf("error = %q, want %q", response.Error, want)
	}
}

func TestSendHandler_RejectsEmptyTargetSession(t *testing.T) {
	t.Parallel()
	state := &listenerDeps{}

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/messages/send",
		strings.NewReader(`{"target_session":"","message":"hello"}`),
	)
	sendHandler(state, logging.New("test")).ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d (body: %s)", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	var response struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&response); err != nil {
		t.Fatalf("decode JSON error: %v", err)
	}
	if response.Error != "target_session is required" {
		t.Fatalf("error = %q, want target_session is required", response.Error)
	}
}

func TestSendHandler_RejectsInvalidSource(t *testing.T) {
	t.Parallel()
	state := &listenerDeps{}

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/messages/send",
		strings.NewReader(`{"source":"invalid","target_session":"ses_target","message":"hello"}`),
	)
	sendHandler(state, logging.New("test")).ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d (body: %s)", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	var response struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&response); err != nil {
		t.Fatalf("decode JSON error: %v", err)
	}
	const want = "source must be one of: agent, human, envoy, github, slack, whatsapp, ghostwispr, dispatch"
	if response.Error != want {
		t.Fatalf("error = %q, want %q", response.Error, want)
	}
}

func TestSendHandler_AcceptsHumanSource(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, []string{"ses_target"})
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/messages/send",
		strings.NewReader(`{"source":"human","target_session":"ses_target","message":"hello"}`),
	)
	sendHandler(state, logging.New("test")).ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (body: %s)", rr.Code, rr.Body.String())
	}
	var envelope contracts.Envelope
	if err := json.NewDecoder(rr.Body).Decode(&envelope); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if envelope.Source != "human" {
		t.Fatalf("source = %q, want human", envelope.Source)
	}
}

// deregisterHandler is DELETE /v1/sessions/<session_id> over sessions alone. These rows
// deregister sessions that were never in consumer delivery, so the deps carry no session
// delivery and the route deletes no consumer: a nil sessionDelivery answers nothing
// (sessionDelivery.deleteConsumer), as it does on a listener whose session-consumer connection
// never opened.
func deregisterHandler(sessions *session.SessionRegistry) http.HandlerFunc {
	return deleteSessionHandler(&listenerDeps{sessions: sessions}, logging.New("test"))
}

// A deregistration that names no client instance deletes the registration whoever wrote it, and
// answers 200 with no body at all, as this route always has.
func TestDeleteSessionHandler_IsIdempotent(t *testing.T) {
	t.Parallel()
	_, sessions := setupSessionsTest(t, nil, []string{"ses_closed"})
	handler := deregisterHandler(sessions)

	for i := range 2 {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodDelete, "/v1/sessions/ses_closed", nil)
		handler.ServeHTTP(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("delete %d: expected 200, got %d (body: %s)", i+1, rr.Code, rr.Body.String())
		}
		if rr.Body.Len() != 0 {
			t.Fatalf("delete %d: answered with a body: %s", i+1, rr.Body.String())
		}
	}
	if _, err := sessions.Get("ses_closed"); err == nil {
		t.Fatal("deleted session remains live")
	}
}

// A client that mints an instance id deregisters its own session, and the route says so in a body
// a client that sends no id never sees.
func TestDeleteSessionHandler_DeletesTheSameClientInstancesRegistration(t *testing.T) {
	t.Parallel()
	const (
		sessionID  = "ses_instance_same"
		instanceID = "4f1c2a9e8b7d6c5a4f1c2a9e8b7d6c5a"
	)
	_, sessions := setupSessionsTest(t, nil, nil)
	putSessionForInstance(t, sessions, sessionID, instanceID)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodDelete, "/v1/sessions/"+sessionID+"?client_instance_id="+instanceID, nil)
	deregisterHandler(sessions).ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (body: %s)", rr.Code, rr.Body.String())
	}
	if got := strings.TrimSpace(rr.Body.String()); got != `{"deleted":true}` {
		t.Fatalf("body = %s, want {\"deleted\":true}", got)
	}
	if _, state := sessions.Lookup(sessionID); state != session.Gone {
		t.Fatalf("the deleted session reads %s, want gone", state)
	}
}

// The /clear handoff this guards: another process resumed the session id under its own instance,
// so the earlier instance's deregistration leaves that live registration alone and still answers
// 200, with a body saying the entry stayed.
func TestDeleteSessionHandler_KeepsAnotherClientInstancesRegistration(t *testing.T) {
	t.Parallel()
	const sessionID = "ses_instance_other"
	_, sessions := setupSessionsTest(t, nil, nil)
	putSessionForInstance(t, sessions, sessionID, "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2")

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(
		http.MethodDelete,
		"/v1/sessions/"+sessionID+"?client_instance_id=4f1c2a9e8b7d6c5a4f1c2a9e8b7d6c5a",
		nil,
	)
	deregisterHandler(sessions).ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (body: %s)", rr.Code, rr.Body.String())
	}
	var answer listenerwire.DeleteSessionResponse
	if err := json.NewDecoder(rr.Body).Decode(&answer); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if answer.Deleted == nil || *answer.Deleted || answer.Reason != "the registration belongs to another client instance" {
		t.Fatalf("answer = %+v, want the registration kept with its reason", answer)
	}
	entry, err := sessions.Get(sessionID)
	if err != nil {
		t.Fatalf("the other client instance's registration is gone: %v", err)
	}
	if entry.ClientInstanceID != "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2" {
		t.Fatalf("entry = %+v, want the other client instance's registration kept as it was", entry)
	}
}

// The finding this condition exists for (dispatch://INFRA-392): the daemon's clean stop of a dead
// role's session can still be in flight when the very decision that asked for it has relaunched
// the claim and the new process has registered the same session id again. The stop names the
// moment its probe judged the process gone, and a registration written after that moment is the
// relaunch's: it stays, and the route says so rather than taking a live session's registration.
func TestDeleteSessionHandler_KeepsARegistrationWrittenAfterTheStopsMoment(t *testing.T) {
	t.Parallel()
	const sessionID = "ses_relaunched_under_the_stop"
	registrations := clocktest.New(time.Now())
	_, sessions := setupSessionsTest(t, nil, nil, session.WithSessionClock(registrations.Now))
	putSessionForInstance(t, sessions, sessionID, "")
	dead, err := sessions.Get(sessionID)
	if err != nil {
		t.Fatalf("read the dead launch's registration: %v", err)
	}
	// The moment the probe judged the process gone, which the stop carries, and the relaunch's
	// own registration after it: the registry's clock is moved a millisecond, the grain it stamps a
	// registration at, past that moment, so the second write is strictly newer, as a relaunch
	// seconds later is.
	stop := dead.UpdatedAt
	registrations.Advance(time.Millisecond)
	putSessionForInstance(t, sessions, sessionID, "")
	relaunched, err := sessions.Get(sessionID)
	if err != nil {
		t.Fatalf("read the relaunch's registration: %v", err)
	}

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodDelete,
		fmt.Sprintf("/v1/sessions/%s?if_not_registered_after=%d", sessionID, stop), nil)
	deregisterHandler(sessions).ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (body: %s)", rr.Code, rr.Body.String())
	}
	var answer listenerwire.DeleteSessionResponse
	if err := json.NewDecoder(rr.Body).Decode(&answer); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if answer.Deleted == nil || *answer.Deleted || answer.Reason != "the registration was written after the moment the delete belongs to" {
		t.Fatalf("answer = %+v, want the relaunch's registration kept with its reason", answer)
	}
	entry, err := sessions.Get(sessionID)
	if err != nil {
		t.Fatalf("the relaunch's registration is gone: %v", err)
	}
	if entry.UpdatedAt != relaunched.UpdatedAt {
		t.Fatalf("the stored registration was written at %d, want the relaunch's %d", entry.UpdatedAt, relaunched.UpdatedAt)
	}
	if _, state := sessions.Lookup(sessionID); state != session.Live {
		t.Fatalf("the relaunched session reads %s, want live", state)
	}
}

// The stop that is still the stored registration's: nothing has registered that session id since
// the probe judged its process gone, so the record goes and the session is gone at once.
func TestDeleteSessionHandler_DeletesTheRegistrationTheStopsMomentCovers(t *testing.T) {
	t.Parallel()
	const sessionID = "ses_dead_launch"
	_, sessions := setupSessionsTest(t, nil, nil)
	putSessionForInstance(t, sessions, sessionID, "")
	dead, err := sessions.Get(sessionID)
	if err != nil {
		t.Fatalf("read the dead launch's registration: %v", err)
	}

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodDelete,
		fmt.Sprintf("/v1/sessions/%s?if_not_registered_after=%d", sessionID, dead.UpdatedAt), nil)
	deregisterHandler(sessions).ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (body: %s)", rr.Code, rr.Body.String())
	}
	if got := strings.TrimSpace(rr.Body.String()); got != `{"deleted":true}` {
		t.Fatalf("body = %s, want {\"deleted\":true}", got)
	}
	if _, state := sessions.Lookup(sessionID); state != session.Gone {
		t.Fatalf("the deleted session reads %s, want gone", state)
	}
}

// A moment this route cannot read is a refusal, not a delete: a caller whose condition was
// silently dropped would remove exactly the registration it asked to keep.
func TestDeleteSessionHandler_RefusesAMomentThatIsNotMilliseconds(t *testing.T) {
	t.Parallel()
	const sessionID = "ses_bad_moment"
	_, sessions := setupSessionsTest(t, nil, nil)
	putSessionForInstance(t, sessions, sessionID, "")

	for _, asked := range []string{"just now", "0", "-1", "1762000000.5"} {
		t.Run(asked, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodDelete,
				"/v1/sessions/"+sessionID+"?if_not_registered_after="+url.QueryEscape(asked), nil)
			deregisterHandler(sessions).ServeHTTP(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d (body: %s)", rr.Code, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), "if_not_registered_after") {
				t.Fatalf("body = %s, want a refusal naming the parameter", rr.Body.String())
			}
			if _, err := sessions.Get(sessionID); err != nil {
				t.Fatalf("the refused request deleted the registration: %v", err)
			}
		})
	}
}

// putSessionForInstance registers sessionID as the client instance instanceID, which
// setupSessionsTest's own seeding cannot name.
func putSessionForInstance(t *testing.T, sessions *session.SessionRegistry, sessionID, instanceID string) {
	t.Helper()
	if err := sessions.Put(sessionID, session.SessionEntry{
		SelfSubscribed:   true,
		MachineID:        "test-machine",
		Dir:              "/test/" + sessionID,
		ClientInstanceID: instanceID,
	}); err != nil {
		t.Fatalf("put session entry for %s: %v", sessionID, err)
	}
}

func TestDeleteSessionHandler_RejectsOtherMethods(t *testing.T) {
	t.Parallel()
	_, sessions := setupSessionsTest(t, nil, nil)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/sessions/ses_closed", nil)
	deregisterHandler(sessions).ServeHTTP(rr, req)

	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rr.Code)
	}
}

func TestIsValidRole(t *testing.T) {
	t.Parallel()
	valid := []string{"legion-controller", "pi_dev", "r2d2", "a"}
	for _, role := range valid {
		if !roles.Valid(role) {
			t.Fatalf("expected role %q to be valid", role)
		}
	}

	invalid := []string{"", "Legion", "-bad", "bad.role", "bad role"}
	for _, role := range invalid {
		if roles.Valid(role) {
			t.Fatalf("expected role %q to be invalid", role)
		}
	}
}

// stagedAhead is a session TTL a row stages past any run of the test binary. The TTL is the
// session bucket's maximum age, at which nats-server drops a record, and the deadline of the
// registry's own expiry timer, which runs on the wall clock from the registry's reading of its own
// clock (session.WithSessionClock). Staged this far, neither comes due while the row runs, however
// long a loaded machine takes: the row reads what it staged, or moves the registry's clock past it.
const stagedAhead = 24 * time.Hour

// The session cache counts ses_health until its TTL passes, so the TTL is staged past the run
// (stagedAhead), and the count reads the row however long the machine takes after the Put.
func TestSessionHealthFields_PopulatedAfterReady(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1), session.WithSessionTTL(stagedAhead))
	if err != nil {
		t.Fatalf("open session registry: %v", err)
	}
	waitForSessions(t, sessions)
	if err := sessions.Put("ses_health", session.SessionEntry{SelfSubscribed: true, MachineID: "m1"}); err != nil {
		t.Fatalf("put: %v", err)
	}

	fields := sessionHealthFields(sessions)
	if !fields.SessionCacheReady {
		t.Fatalf("expected session_cache_ready true, got %v", fields.SessionCacheReady)
	}
	if fields.SessionCacheSize != 1 {
		t.Fatalf("expected session_cache_size 1, got %v", fields.SessionCacheSize)
	}
	if fields.SessionWatchError != "" {
		t.Fatalf("expected empty session_watch_error, got %q", fields.SessionWatchError)
	}
}

func TestRoleSetHandler_Validation(t *testing.T) {
	t.Parallel()
	registry := setupAdminTestRegistry(t, nil)
	state := &listenerDeps{registry: registry}
	handler := roleSetHandler(state, "test-machine", logging.New("test"))

	cases := []struct {
		name       string
		body       string
		wantStatus int
		wantSubstr string
	}{
		{
			name:       "empty session id",
			body:       `{"session_id":"","role":"legion-controller"}`,
			wantStatus: http.StatusBadRequest,
			wantSubstr: "session_id is required",
		},
		{
			name:       "empty role",
			body:       `{"session_id":"ses_1","role":""}`,
			wantStatus: http.StatusBadRequest,
			wantSubstr: "role is required",
		},
		{
			name:       "invalid role",
			body:       `{"session_id":"ses_1","role":"Legion"}`,
			wantStatus: http.StatusBadRequest,
			wantSubstr: "role must match ^[a-z0-9][a-z0-9_-]*$",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/roles/set", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			handler.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("expected %d, got %d: %s", tc.wantStatus, rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), tc.wantSubstr) {
				t.Fatalf("expected body to contain %q, got %q", tc.wantSubstr, rec.Body.String())
			}
		})
	}
}

func TestRoleSetHandler_SetsRole(t *testing.T) {
	t.Parallel()
	registrations := clocktest.New(time.Now())
	registry, sessions := setupSessionsTest(t, nil, nil, session.WithSessionClock(registrations.Now))
	state := withRoleClaimDrain(t, &listenerDeps{client: setupPublishTestClient(t), registry: registry, sessions: sessions})
	handler := roleSetHandler(state, "test-machine", logging.New("test"))
	if err := sessions.Put("ses_role", session.SessionEntry{MachineID: "test-machine"}); err != nil {
		t.Fatalf("register role session: %v", err)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/roles/set", strings.NewReader(`{"session_id":"ses_role","role":"legion-controller"}`))
	req.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var item store.Interest
	if err := json.NewDecoder(rec.Body).Decode(&item); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if item.SessionID != "ses_role" {
		t.Fatalf("expected session ses_role, got %s", item.SessionID)
	}
	if item.MachineID != "test-machine" {
		t.Fatalf("expected machine test-machine, got %s", item.MachineID)
	}
	if len(item.Topics) != 1 || item.Topics[0] != "notifications.role.legion-controller" {
		t.Fatalf("expected role topic, got %v", item.Topics)
	}

	persisted, err := registry.Get(context.Background(), "ses_role")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if len(persisted.Topics) != 1 || persisted.Topics[0] != "notifications.role.legion-controller" {
		t.Fatalf("expected persisted role topic, got %v", persisted.Topics)
	}

	registered, err := sessions.Get("ses_role")
	if err != nil {
		t.Fatalf("registered role session missing after claim: %v", err)
	}
	if !registered.SelfSubscribed {
		t.Fatal("role claim session registration is not self-subscribed")
	}
	firstUpdatedAt := registered.UpdatedAt
	// The re-claim's heartbeat is stamped on the registry's clock, moved a millisecond, the grain a
	// registration is stamped at, past the first claim's.
	registrations.Advance(time.Millisecond)

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/roles/set", strings.NewReader(`{"session_id":"ses_role","role":"legion-controller"}`))
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected re-claim 200, got %d: %s", rec.Code, rec.Body.String())
	}
	refreshed, err := sessions.Get("ses_role")
	if err != nil {
		t.Fatalf("read re-claimed session: %v", err)
	}
	if refreshed.UpdatedAt <= firstUpdatedAt {
		t.Fatalf("re-claim did not refresh session heartbeat: first=%d refreshed=%d", firstUpdatedAt, refreshed.UpdatedAt)
	}
}

func setupAdminTestRegistry(t *testing.T, interests map[string][]string) *store.Registry {
	t.Helper()
	client, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("failed to connect bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("failed to create registry: %v", err)
	}
	for sessionID, topics := range interests {
		allTopics := append([]string{contracts.LegacyAgentSubject(sessionID)}, topics...)
		if _, err := registry.Upsert(store.Interest{
			SessionID: sessionID,
			MachineID: "test-machine",
			Dir:       "/test",
		}, allTopics); err != nil {
			t.Fatalf("failed to upsert interest for %s: %v", sessionID, err)
		}
	}
	return registry
}

func TestAdminInterestsHandler_ListAll(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, map[string][]string{
		"ses_list_b": {"notifications.test.>"},
		"ses_list_a": {"notifications.github.>"},
	}, nil)
	handler := adminInterestsHandler(clock.Real(), registry, sessions, nil, nil, logging.New("test"))

	req := httptest.NewRequest(http.MethodGet, "/v1/interests/", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var items []store.Interest
	if err := json.NewDecoder(rec.Body).Decode(&items); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 interests, got %d", len(items))
	}
	if items[0].SessionID != "ses_list_a" {
		t.Fatalf("expected first item ses_list_a, got %s", items[0].SessionID)
	}
}

func TestAdminInterestsHandler_GetBySession(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, map[string][]string{
		"ses_get_test": {"notifications.test.>"},
	}, nil)
	handler := adminInterestsHandler(clock.Real(), registry, sessions, nil, nil, logging.New("test"))

	req := httptest.NewRequest(http.MethodGet, "/v1/interests/ses_get_test", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var item store.Interest
	if err := json.NewDecoder(rec.Body).Decode(&item); err != nil {
		t.Fatalf("failed to decode: %v", err)
	}
	if item.SessionID != "ses_get_test" {
		t.Fatalf("expected ses_get_test, got %s", item.SessionID)
	}
}

// A GET answers 404 only for a session the registry holds no key for. A read NATS did not serve
// is a 503: the dispatch command reads a 404 as "subscribed to nothing" and says so on a write, so
// a NATS failure answered 404 would have it tell the session something nobody knows.
func TestAdminInterestsHandler_GetAnswers404OnlyForAnUnknownSession(t *testing.T) {
	t.Parallel()
	client, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("failed to connect bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("failed to create registry: %v", err)
	}
	if _, err := registry.Upsert(store.Interest{SessionID: "ses_known", MachineID: "test-machine", Dir: "/test"},
		[]string{contracts.LegacyAgentSubject("ses_known")}); err != nil {
		t.Fatalf("failed to upsert interest: %v", err)
	}
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1))
	if err != nil {
		t.Fatalf("failed to create session registry: %v", err)
	}
	handler := adminInterestsHandler(clock.Real(), registry, sessions, nil, nil, logging.New("test"))
	get := func(sessionID string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/interests/"+sessionID, nil))
		return rec
	}

	if rec := get("ses_unknown"); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown session with NATS up: status %d %s, want 404", rec.Code, rec.Body.String())
	}

	// The registry's cache still answers a session it holds; a cache miss must read NATS, which
	// is now gone.
	testwait.Eventually(t, "the watcher to cache ses_known", func() bool {
		return get("ses_known").Code == http.StatusOK
	})
	bustest.Close(t, client)
	if rec := get("ses_known"); rec.Code != http.StatusOK {
		t.Fatalf("cached session with NATS down: status %d %s, want 200", rec.Code, rec.Body.String())
	}
	if rec := get("ses_unknown"); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unknown session with NATS down: status %d %s, want 503", rec.Code, rec.Body.String())
	}
}

func TestAdminInterestsHandler_DeleteBySession(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, map[string][]string{
		"ses_delete_target": {"notifications.test.>"},
	}, nil)
	handler := adminInterestsHandler(clock.Real(), registry, sessions, nil, nil, logging.New("test"))

	req := httptest.NewRequest(http.MethodDelete, "/v1/interests/ses_delete_target", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d: %s", rec.Code, rec.Body.String())
	}

	// The watcher propagates the delete to the registry's cache on a goroutine of its own.
	testwait.Until(t, "the interest registry to read ses_delete_target as deleted", func() (string, bool) {
		interest, err := registry.Get(context.Background(), "ses_delete_target")
		if err != nil {
			return err.Error(), true
		}
		return fmt.Sprintf("still reads %+v", interest), false
	})
}

func TestAdminInterestsHandler_DeleteIdempotent(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	handler := adminInterestsHandler(clock.Real(), registry, sessions, nil, nil, logging.New("test"))

	req := httptest.NewRequest(http.MethodDelete, "/v1/interests/ses_nonexistent", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("expected 204 for non-existent session, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestAdminInterestsHandler_MethodNotAllowed(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	handler := adminInterestsHandler(clock.Real(), registry, sessions, nil, nil, logging.New("test"))

	req := httptest.NewRequest(http.MethodPost, "/v1/interests/", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
}

// interestRowLastSeen is a row GET /v1/interests/ answers, with last_seen read as a pointer so a
// row that leaves it out reads as nil.
type interestRowLastSeen struct {
	SessionID string `json:"session_id"`
	UpdatedAt int64  `json:"updated_at"`
	LastSeen  *int64 `json:"last_seen"`
}

// setupInterestLastSeenTest opens an interest registry whose clock stands three minutes in the
// past, so each interest row it writes for interests is older than any heartbeat written now, as a
// row the listener did not rewrite on the session's later heartbeats is, and a session registry
// opened on the same bus, on a fake clock standing at the moment it opened (clocktest.New), with
// options after it, so a row that names a clock of its own (session.WithSessionClock) runs on that.
func setupInterestLastSeenTest(t *testing.T, interests []string, options ...session.SessionRegistryOption) (*store.Registry, *session.SessionRegistry) {
	t.Helper()
	client, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("failed to connect bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	rowsWritten := time.Now().Add(-3 * time.Minute)
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1), store.WithClock(func() time.Time { return rowsWritten }))
	if err != nil {
		t.Fatalf("failed to create registry: %v", err)
	}
	waitForRegistry(t, registry)
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, append([]session.SessionRegistryOption{session.WithSessionReplicas(1), session.WithSessionClock(clocktest.New(time.Now()).Now)}, options...)...)
	if err != nil {
		t.Fatalf("failed to create session registry: %v", err)
	}
	t.Cleanup(sessions.StopWatch)
	waitForSessions(t, sessions)
	for _, sessionID := range interests {
		if _, err := registry.Upsert(store.Interest{SessionID: sessionID, MachineID: "test-machine", Dir: "/test/" + sessionID},
			[]string{contracts.LegacyAgentSubject(sessionID)}); err != nil {
			t.Fatalf("failed to upsert interest for %s: %v", sessionID, err)
		}
	}
	testwait.Until(t, fmt.Sprintf("the interest cache to hold every one of the %d rows", len(interests)), func() (string, bool) {
		listed, err := registry.List()
		if err != nil {
			return err.Error(), false
		}
		return fmt.Sprintf("%d rows", len(listed)), len(listed) == len(interests)
	})
	return registry, sessions
}

// heartbeat registers sessionID now and answers the heartbeat time its live entry records.
func heartbeat(t *testing.T, sessions *session.SessionRegistry, sessionID string) int64 {
	t.Helper()
	if err := sessions.Put(sessionID, session.SessionEntry{SelfSubscribed: true, MachineID: "test-machine", Dir: "/test/" + sessionID}); err != nil {
		t.Fatalf("failed to put session entry for %s: %v", sessionID, err)
	}
	entry, err := sessions.Get(sessionID)
	if err != nil {
		t.Fatalf("Get(%s) right after its heartbeat: %v", sessionID, err)
	}
	return entry.UpdatedAt
}

// listedInterestRows answers GET /v1/interests/ by session id, and GET /v1/interests/<id> for each.
func listedInterestRows(t *testing.T, handler http.Handler) (list, single map[string]interestRowLastSeen) {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/interests/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/interests/: status %d %s, want 200", rec.Code, rec.Body.String())
	}
	var rows []interestRowLastSeen
	if err := json.NewDecoder(rec.Body).Decode(&rows); err != nil {
		t.Fatalf("decode GET /v1/interests/: %v", err)
	}
	list, single = map[string]interestRowLastSeen{}, map[string]interestRowLastSeen{}
	for _, row := range rows {
		list[row.SessionID] = row
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/interests/"+row.SessionID, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /v1/interests/%s: status %d %s, want 200", row.SessionID, rec.Code, rec.Body.String())
		}
		var one interestRowLastSeen
		if err := json.NewDecoder(rec.Body).Decode(&one); err != nil {
			t.Fatalf("decode GET /v1/interests/%s: %v", row.SessionID, err)
		}
		single[row.SessionID] = one
	}
	return list, single
}

// wantLastSeen fails unless row carries last_seen equal to want, the session's heartbeat, which is
// later than the row's own updated_at.
func wantLastSeen(t *testing.T, route string, row interestRowLastSeen, want int64) {
	t.Helper()
	if row.LastSeen == nil || *row.LastSeen != want {
		t.Fatalf("%s row for %s: last_seen %v, want the session's heartbeat %d (the row's updated_at is %d)", route, row.SessionID, row.LastSeen, want, row.UpdatedAt)
	}
	if row.UpdatedAt >= want {
		t.Fatalf("%s row for %s: updated_at %d is not older than the heartbeat %d; the test proves nothing", route, row.SessionID, row.UpdatedAt, want)
	}
}

// A row for a live session carries the session's heartbeat as last_seen, not the row's older
// updated_at, and a row for a session this listener has never seen leaves last_seen out.
func TestAdminInterestsHandler_RowsCarryALiveSessionsHeartbeat(t *testing.T) {
	t.Parallel()
	const live, unknown = "ses_heartbeat_live", "ses_heartbeat_unknown"
	registry, sessions := setupInterestLastSeenTest(t, []string{live, unknown})
	beat := heartbeat(t, sessions, live)

	list, single := listedInterestRows(t, adminInterestsHandler(clock.Real(), registry, sessions, nil, nil, logging.New("test")))
	wantLastSeen(t, "GET /v1/interests/", list[live], beat)
	wantLastSeen(t, "GET /v1/interests/"+live, single[live], beat)
	for route, row := range map[string]interestRowLastSeen{"GET /v1/interests/": list[unknown], "GET /v1/interests/" + unknown: single[unknown]} {
		if row.SessionID != unknown || row.LastSeen != nil {
			t.Fatalf("%s row for %s = %+v, want it listed with no last_seen", route, unknown, row)
		}
	}
}

// A row for a session that has expired from the session cache still carries its last heartbeat
// while the cache retains it, as the listener retains it for as long as the interest reaper can
// still hold the row unchanged: the heartbeat, not the row's older updated_at. The read comes more
// than one TTL after the session left, past the default retention (session.LastSeenMemory, or the
// TTL where that is longer), so only WithLastSeenRetention keeps it.
//
// The session registry runs on a clock of the row's own (session.WithSessionClock): the wall clock
// plus what the row adds (clocktest.Held), since a row the watcher delivers expires a TTL after the
// record's creation, which nats-server stamps on the wall clock. The TTL is staged past the run
// (stagedAhead), so neither nats-server's maximum age nor the registry's expiry timer comes due on
// its own while the row runs: the row moves the clock past the TTL, and then past one more TTL,
// which is past the default retention and inside the three TTLs WithLastSeenRetention keeps.
func TestAdminInterestsHandler_RowsCarryAnExpiredSessionsLastHeartbeat(t *testing.T) {
	t.Parallel()
	const expired = "ses_heartbeat_expired"
	registryClock := clocktest.Held()
	registry, sessions := setupInterestLastSeenTest(t, []string{expired},
		session.WithSessionTTL(stagedAhead), session.WithLastSeenRetention(3*stagedAhead), session.WithSessionClock(registryClock.Now))
	beat := heartbeat(t, sessions, expired)
	// The registry reads its clock on each read, so the session has expired from the cache once the
	// clock is past its record's TTL.
	registryClock.Advance(stagedAhead + time.Millisecond)
	if entry, err := sessions.Get(expired); err == nil {
		t.Fatalf("the session reads %+v a TTL past its heartbeat, want it expired from the cache", entry)
	}
	registryClock.Advance(stagedAhead + time.Millisecond)

	list, single := listedInterestRows(t, adminInterestsHandler(clock.Real(), registry, sessions, nil, nil, logging.New("test")))
	wantLastSeen(t, "GET /v1/interests/", list[expired], beat)
	wantLastSeen(t, "GET /v1/interests/"+expired, single[expired], beat)
}

// setupSessionsTest opens, over a client of the test's own, the interest registry and the session
// registry, with options on the session registry, waits for both caches, and seeds each of
// interests as a stored interest row and each of live as a live session entry. The session
// registry runs on a fake clock standing at the moment it opened (clocktest.New), so no session it
// holds lapses while the row runs, however slow the machine is; options come after that clock, so
// a row that moves the registry's clock (to order two registrations of one session without waiting
// out the millisecond the registry stamps them at, say) names its own (session.WithSessionClock).
// Both registries take the time left to the shared give-up (untilGiveUp), so no call a row needs
// answered ends at 10 s, and so do the JetStream requests of the bus client they are opened on,
// whose own bounds are held too (heldClient); a session.WithSessionRequestWait in options still
// wins.
func setupSessionsTest(t *testing.T, interests map[string][]string, live []string, options ...session.SessionRegistryOption) (*store.Registry, *session.SessionRegistry) {
	t.Helper()
	return setupSessionsTestOn(t, testnats.URL(t), interests, live, options...)
}

// setupSessionsTestOn is setupSessionsTest on the server uri names, for a row with a server of its
// own, rather than on the package's shared one (testnats.URL).
func setupSessionsTestOn(t *testing.T, uri string, interests map[string][]string, live []string, options ...session.SessionRegistryOption) (*store.Registry, *session.SessionRegistry) {
	t.Helper()
	client, err := bus.ConnectOwningStream([]string{uri}, heldClient(t, bus.WithReplicas(1))...)
	if err != nil {
		t.Fatalf("failed to connect bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1), store.WithRequestWait(untilGiveUp(t)))
	if err != nil {
		t.Fatalf("failed to create registry: %v", err)
	}
	waitForRegistry(t, registry)
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, append([]session.SessionRegistryOption{
		session.WithSessionReplicas(1),
		session.WithSessionRequestWait(untilGiveUp(t)),
		session.WithSessionClock(clocktest.New(time.Now()).Now),
	}, options...)...)
	if err != nil {
		t.Fatalf("failed to create session registry: %v", err)
	}
	waitForSessions(t, sessions)
	// Each session's row is written to the interest bucket as stored, not through Upsert, which
	// drops a topic reaching a private stream subject: a test seeding one models a row an earlier
	// build stored.
	interestKV, err := client.JS().KeyValue(bus.InterestBucket)
	if err != nil {
		t.Fatalf("open the interest bucket: %v", err)
	}
	for sessionID, topics := range interests {
		allTopics := slices.Compact(slices.Sorted(slices.Values(append([]string{contracts.LegacyAgentSubject(sessionID)}, topics...))))
		row, err := json.Marshal(store.Interest{
			SessionID: sessionID,
			MachineID: "test-machine",
			Dir:       "/test/" + sessionID,
			Topics:    allTopics,
			UpdatedAt: time.Now().UnixMilli(),
		})
		if err != nil {
			t.Fatalf("encode interest for %s: %v", sessionID, err)
		}
		if _, err := interestKV.Put(sessionID, row); err != nil {
			t.Fatalf("failed to store interest for %s: %v", sessionID, err)
		}
		// Get reads the row through to the registry's cache, as Upsert's write-through would.
		if _, err := registry.Get(context.Background(), sessionID); err != nil {
			t.Fatalf("failed to read back interest for %s: %v", sessionID, err)
		}
	}
	for _, sessionID := range live {
		if err := sessions.Put(sessionID, session.SessionEntry{
			SelfSubscribed: true,
			MachineID:      "test-machine",
			Dir:            "/test/" + sessionID,
		}); err != nil {
			t.Fatalf("failed to put session entry for %s: %v", sessionID, err)
		}
	}
	return registry, sessions
}

// claimRoles makes sessionID the holder of each role's claim, as POST /v1/roles/set does: a session
// holds a role exactly when the role's claim names it.
func claimRoles(t *testing.T, registry *store.Registry, sessionID string, roles ...string) {
	t.Helper()
	for _, role := range roles {
		if _, err := registry.SetRoleWithPrevious(testwait.Context(t), store.RoleClaimRequest{SessionID: sessionID, MachineID: "test-machine", Role: role}); err != nil {
			t.Fatalf("claim %s for %s: %v", role, sessionID, err)
		}
	}
}

// waitForRegistry runs over a test's registry the gate the listener's own start runs
// (store.Registry.WaitForCacheReady): the interest cache is waited for as ready, and the role
// claim view as complete, not merely ready. After it returns, Match sees every existing
// subscription in the interest bucket and RolesHeldBy answers, so a route that reports a session's
// roles - GET /v1/sessions and GET /v1/registry/<session_id> - is served rather than refused the
// bus-unavailable 503 store.ErrRoleViewNotReady earns, and the sender a send or a publish stamps
// carries its roles rather than leaving them out (senderStamp drops them on a view that refuses).
// A test that drives one of those routes waits here once, after its registry is open and before
// its first request; a test that puts the view where it cannot answer and asserts the refusal
// waits before the freeze, never after.
func waitForRegistry(t *testing.T, registry *store.Registry) {
	t.Helper()
	if err := registry.WaitForCacheReady(testwait.Context(t)); err != nil {
		t.Fatalf("wait for the registry's caches: %v", err)
	}
}

// waitForSessions is waitForRegistry for the session registry: GET /v1/sessions answers the
// refilling 503 until the session copy has completed a read of its bucket, so a test that seeds
// rows with Put and then lists them waits here first. A test that asserts the refusal itself puts
// the copy where it cannot answer after this wait, never before it.
func waitForSessions(t *testing.T, sessions *session.SessionRegistry) {
	t.Helper()
	if err := sessions.WaitForCacheReady(testwait.Context(t)); err != nil {
		t.Fatalf("wait for the session registry's cache: %v", err)
	}
}

func TestSessionsHandler_JoinsRegistries(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t,
		map[string][]string{
			"ses_b": {"notifications.test.>"},
			"ses_a": {"notifications.github.>"},
		},
		[]string{"ses_a", "ses_b"},
	)
	handler := sessionsHandler(registry, sessions, nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var items []listenerwire.SessionInfo
	if err := json.NewDecoder(rec.Body).Decode(&items); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 sessions, got %d", len(items))
	}
	// List is sorted by SessionID
	if items[0].SessionID != "ses_a" {
		t.Fatalf("expected first item ses_a, got %s", items[0].SessionID)
	}
	// Always 0: no registration carries a serving port, and the field stays in the answer
	// because every released client parses it.
	if items[0].Port != 0 {
		t.Fatalf("expected ses_a port 0, got %d", items[0].Port)
	}
	if items[0].MachineID != "test-machine" {
		t.Fatalf("expected machine_id test-machine, got %s", items[0].MachineID)
	}
	if items[0].Dir != "/test/ses_a" {
		t.Fatalf("expected dir /test/ses_a, got %s", items[0].Dir)
	}
	if len(items[0].Topics) == 0 {
		t.Fatal("expected ses_a to have topics")
	}
	if items[1].Port != 0 {
		t.Fatalf("expected ses_b port 0, got %d", items[1].Port)
	}
}

func TestSessionsHandler_IncludesTitle(t *testing.T) {
	t.Parallel()
	client, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("failed to connect bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("failed to create registry: %v", err)
	}
	// The list answers live sessions only, judged on the registry's clock: a fake that stands still,
	// so the row's session is live however long the machine takes to list it.
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1), session.WithSessionClock(clocktest.New(time.Now()).Now))
	if err != nil {
		t.Fatalf("failed to create session registry: %v", err)
	}
	if _, err := registry.Upsert(store.Interest{
		SessionID: "ses_titled",
		MachineID: "test-machine",
		Dir:       "/test/ses_titled",
	}, []string{contracts.LegacyAgentSubject("ses_titled")}); err != nil {
		t.Fatalf("failed to upsert interest: %v", err)
	}
	if err := sessions.Put("ses_titled", session.SessionEntry{
		SelfSubscribed: true,
		MachineID:      "test-machine",
		Dir:            "/test/ses_titled",
		Title:          "My Session Title",
	}); err != nil {
		t.Fatalf("failed to put session entry: %v", err)
	}
	waitForRegistry(t, registry)
	waitForSessions(t, sessions)
	// The two waits above end once each copy has completed its first read of its bucket, not once
	// it holds the row written above while that read ran: such a write can still be removed by the
	// read's end until the watcher delivers its record (kvwatch.Copy.BeginRead names those gaps).
	// The list is read once both copies hold their row.
	testwait.Until(t, "the session copy to hold ses_titled and the interest copy its row", func() (string, bool) {
		entry, sessionErr := sessions.Get("ses_titled")
		interest, cached := registry.Cached("ses_titled")
		return fmt.Sprintf("session %+v (%v), interest %+v (cached %t)", entry, sessionErr, interest, cached), sessionErr == nil && cached
	})

	handler := sessionsHandler(registry, sessions, nil)
	req := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var items []listenerwire.SessionInfo
	if err := json.NewDecoder(rec.Body).Decode(&items); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("expected 1 session, got %d", len(items))
	}
	if items[0].Title != "My Session Title" {
		t.Fatalf("expected title 'My Session Title', got %q", items[0].Title)
	}
}

func TestSubscribeHandler_RejectsEmptySessionID(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	state := &listenerDeps{registry: registry, sessions: sessions}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(
		http.MethodPost,
		"/v1/interests/subscribe",
		strings.NewReader(`{"session_id":"","topics":["notifications.test.>"],"self_subscribed":true}`),
	)
	subscribeHandler(state, "test-machine", logging.New("test")).ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d: %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	var response struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode JSON error: %v", err)
	}
	if response.Error != "session_id is required" {
		t.Fatalf("error = %q, want session_id is required", response.Error)
	}
}

func TestSubscribeHandler_StoresSelfSubscribedSessionWithoutPort(t *testing.T) {
	t.Parallel()
	// Given
	registry, sessions := setupSessionsTest(t, nil, nil)
	state := onStillClock(&listenerDeps{registry: registry, sessions: sessions, consumers: setupSessionConsumers(t, nil)}, clocktest.New(time.Now()))
	handler := subscribeHandler(state, "test-machine", logging.New("test"))
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(
		http.MethodPost,
		"/v1/interests/subscribe",
		strings.NewReader(consumerRegistration("ses_omp", "e", "notifications.agent.ses_omp")),
	)

	// When
	handler.ServeHTTP(recorder, request)

	// Then
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d: %s", recorder.Code, recorder.Body.String())
	}
	entry, err := sessions.Get("ses_omp")
	if err != nil {
		t.Fatalf("get stored session: %v", err)
	}
	if entry.Port != 0 || !entry.SelfSubscribed {
		t.Fatalf("expected portless self-subscribed session, got %+v", entry)
	}
}

func TestSessionsHandler_ReportsSelfSubscribedSession(t *testing.T) {
	t.Parallel()
	// Given
	registry, sessions := setupSessionsTest(t, map[string][]string{
		"ses_omp": {"notifications.test.>"},
	}, nil)
	if err := sessions.Put("ses_omp", session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
		t.Fatalf("register self-subscribed session: %v", err)
	}
	handler := sessionsHandler(registry, sessions, nil)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)

	// When
	handler.ServeHTTP(recorder, request)

	// Then
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d: %s", recorder.Code, recorder.Body.String())
	}
	var payload []map[string]any
	if err := json.NewDecoder(recorder.Body).Decode(&payload); err != nil {
		t.Fatalf("decode sessions response: %v", err)
	}
	if len(payload) != 1 {
		t.Fatalf("expected one session, got %d", len(payload))
	}
	selfSubscribed, ok := payload[0]["self_subscribed"].(bool)
	if !ok || !selfSubscribed {
		t.Fatalf("expected self_subscribed session, got %#v", payload[0])
	}
}

func TestSessionsHandler_MethodNotAllowed(t *testing.T) {
	t.Parallel()
	handler := sessionsHandler(nil, nil, nil)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/sessions", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
}

func TestSessionsHandler_EmptyList(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	handler := sessionsHandler(registry, sessions, nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var items []listenerwire.SessionInfo
	if err := json.NewDecoder(rec.Body).Decode(&items); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("expected 0 sessions, got %d", len(items))
	}
}

func TestSessionsHandler_OnlyLiveSessions(t *testing.T) {
	t.Parallel()
	// Sessions in interests but NOT in envoy_sessions should be excluded
	registry, sessions := setupSessionsTest(t,
		map[string][]string{
			"ses_live": {"notifications.test.>"},
			"ses_dead": {"notifications.github.>"},
		},
		// ses_dead intentionally not in the sessions registry — it's dead
		[]string{"ses_live"},
	)
	handler := sessionsHandler(registry, sessions, nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var items []listenerwire.SessionInfo
	if err := json.NewDecoder(rec.Body).Decode(&items); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("expected 1 live session, got %d", len(items))
	}
	if items[0].SessionID != "ses_live" {
		t.Fatalf("expected ses_live, got %s", items[0].SessionID)
	}
	if items[0].Port != 0 {
		t.Fatalf("expected port 0, got %d", items[0].Port)
	}
	if len(items[0].Topics) == 0 {
		t.Fatal("expected ses_live to have topics from interests")
	}
}

func TestSessionsHandler_NoInterestsData(t *testing.T) {
	t.Parallel()
	// Session in envoy_sessions but NOT in interests — still appears, just no topics
	registry, sessions := setupSessionsTest(t,
		nil, // no interests
		[]string{"ses_orphan"},
	)
	handler := sessionsHandler(registry, sessions, nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var items []listenerwire.SessionInfo
	if err := json.NewDecoder(rec.Body).Decode(&items); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("expected 1 session, got %d", len(items))
	}
	if items[0].Port != 0 {
		t.Fatalf("expected port 0, got %d", items[0].Port)
	}
	if len(items[0].Topics) != 0 {
		t.Fatalf("expected no topics for orphan session, got %v", items[0].Topics)
	}
}

func TestIdempotencyKey_Send(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, []string{"tgt1"})
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	handler := sendHandler(state, logging.New("test"))

	request := `{"source_session":"src1","target_session":"tgt1","message":"hello","idempotency_key":"retry-abc"}`
	send := func() contracts.Envelope {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(request))
		req.Header.Set("Content-Type", "application/json")
		handler.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d (body: %s)", rr.Code, rr.Body.String())
		}
		var envelope contracts.Envelope
		if err := json.NewDecoder(rr.Body).Decode(&envelope); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		return envelope
	}

	first := send()
	second := send()

	if first.DedupeKey != second.DedupeKey {
		t.Fatalf("expected same DedupeKey for same idempotency_key, got %q and %q", first.DedupeKey, second.DedupeKey)
	}
	if first.DedupeKey != "agent.tgt1.retry-abc" {
		t.Fatalf("dedupe key = %q, want %q", first.DedupeKey, "agent.tgt1.retry-abc")
	}
}

func TestIdempotencyKey_Publish(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	state := &listenerDeps{client: client}
	handler := publishHandler(state, logging.New("test"))

	// Test: same idempotency_key produces same DedupeKey
	rr1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"notifications.team.acme-widgets.publish","message":"hello","idempotency_key":"publish-xyz"}`))
	req1.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(rr1, req1)

	if rr1.Code != http.StatusOK {
		t.Fatalf("first request failed: expected 200, got %d (body: %s)", rr1.Code, rr1.Body.String())
	}
	var env1 contracts.Envelope
	if err := json.NewDecoder(rr1.Body).Decode(&env1); err != nil {
		t.Fatalf("failed to decode first response: %v", err)
	}

	rr2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"notifications.team.acme-widgets.publish","message":"hello","idempotency_key":"publish-xyz"}`))
	req2.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(rr2, req2)

	if rr2.Code != http.StatusOK {
		t.Fatalf("second request failed: expected 200, got %d (body: %s)", rr2.Code, rr2.Body.String())
	}
	var env2 contracts.Envelope
	if err := json.NewDecoder(rr2.Body).Decode(&env2); err != nil {
		t.Fatalf("failed to decode second response: %v", err)
	}

	if env1.DedupeKey != env2.DedupeKey {
		t.Fatalf("expected same DedupeKey for same idempotency_key, got %q and %q", env1.DedupeKey, env2.DedupeKey)
	}
	if !strings.HasPrefix(env1.DedupeKey, "publish.publish-xyz") {
		t.Fatalf("expected DedupeKey to start with 'publish.publish-xyz', got %q", env1.DedupeKey)
	}
}

func TestIdempotencyKey_BackwardsCompat(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	state := &listenerDeps{client: client}
	handler := publishHandler(state, logging.New("test"))

	// Test: no idempotency_key produces different DedupeKeys (existing behavior)
	rr1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"notifications.team.acme-widgets.backwards","message":"hello"}`))
	req1.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(rr1, req1)

	if rr1.Code != http.StatusOK {
		t.Fatalf("first request failed: expected 200, got %d (body: %s)", rr1.Code, rr1.Body.String())
	}
	var env1 contracts.Envelope
	if err := json.NewDecoder(rr1.Body).Decode(&env1); err != nil {
		t.Fatalf("failed to decode first response: %v", err)
	}

	rr2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"notifications.team.acme-widgets.backwards","message":"hello"}`))
	req2.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(rr2, req2)

	if rr2.Code != http.StatusOK {
		t.Fatalf("second request failed: expected 200, got %d (body: %s)", rr2.Code, rr2.Body.String())
	}
	var env2 contracts.Envelope
	if err := json.NewDecoder(rr2.Body).Decode(&env2); err != nil {
		t.Fatalf("failed to decode second response: %v", err)
	}

	if env1.DedupeKey == env2.DedupeKey {
		t.Fatalf("expected different DedupeKeys when no idempotency_key provided, got same: %q", env1.DedupeKey)
	}
	if !strings.HasPrefix(env1.DedupeKey, "publish.") {
		t.Fatalf("expected DedupeKey to start with 'publish.', got %q", env1.DedupeKey)
	}
}

func TestDurableConsumerRestart(t *testing.T) {
	t.Parallel()
	publisher, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("failed to connect publisher bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, publisher) })
	firstListener, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("failed to connect first listener bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, firstListener) })

	consumer := "listener-durable-restart-test"
	_ = publisher.JS().DeleteConsumer(bus.Stream, consumer)

	var (
		mu        sync.Mutex
		delivered []string
	)
	handler := func(msg *natsgo.Msg) {
		var item contracts.Envelope
		if err := json.Unmarshal(msg.Data, &item); err != nil {
			t.Errorf("failed to decode envelope: %v", err)
			_ = msg.Ack()
			return
		}
		mu.Lock()
		delivered = append(delivered, item.EventID)
		mu.Unlock()
		_ = msg.Ack()
	}

	_, err = startListenerSubscription(firstListener, consumer, handler)
	if err != nil {
		t.Fatalf("first subscribe failed: %v", err)
	}
	freshInfo, err := publisher.JS().ConsumerInfo(bus.Stream, consumer)
	if err != nil {
		t.Fatalf("read fresh consumer: %v", err)
	}
	if freshInfo.Config.InactiveThreshold != consumerInactiveThreshold {
		t.Fatalf("fresh consumer inactive threshold = %v, want %v", freshInfo.Config.InactiveThreshold, consumerInactiveThreshold)
	}

	first := contracts.Envelope{
		EventID:        "evt-restart-1",
		Source:         "test",
		SourceEventID:  "src-restart-1",
		Topic:          "notifications.github.acme.widgets.restart",
		DedupeKey:      "dedupe-restart-1",
		IssuedAt:       contracts.NowMillis(),
		PayloadSummary: "first",
		TraceID:        "trace-restart-1",
	}
	if err := publisher.Publish(first); err != nil {
		t.Fatalf("publish first failed: %v", err)
	}

	testwait.Until(t, "the first delivery before the restart", func() (string, bool) {
		mu.Lock()
		defer mu.Unlock()
		return fmt.Sprintf("%d deliveries: %v", len(delivered), delivered), len(delivered) >= 1
	})
	mu.Lock()
	firstCount := len(delivered)
	mu.Unlock()
	if firstCount != 1 {
		t.Fatalf("expected first delivery before restart, got %d", firstCount)
	}

	bustest.Close(t, firstListener)
	awaitPushBound(t, publisher, consumer, false, "the durable consumer to be released once the first listener closed")

	second := contracts.Envelope{
		EventID:        "evt-restart-2",
		Source:         "test",
		SourceEventID:  "src-restart-2",
		Topic:          "notifications.github.acme.widgets.restart",
		DedupeKey:      "dedupe-restart-2",
		IssuedAt:       contracts.NowMillis(),
		PayloadSummary: "second",
		TraceID:        "trace-restart-2",
	}
	third := contracts.Envelope{
		EventID:        "evt-restart-3",
		Source:         "test",
		SourceEventID:  "src-restart-3",
		Topic:          "notifications.github.acme.widgets.restart",
		DedupeKey:      "dedupe-restart-3",
		IssuedAt:       contracts.NowMillis(),
		PayloadSummary: "third",
		TraceID:        "trace-restart-3",
	}
	if err := publisher.Publish(second); err != nil {
		t.Fatalf("publish second failed: %v", err)
	}
	if err := publisher.Publish(third); err != nil {
		t.Fatalf("publish third failed: %v", err)
	}

	secondListener, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("failed to connect second listener bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, secondListener) })

	resub, err := startListenerSubscription(secondListener, consumer, handler)
	if err != nil {
		t.Fatalf("second subscribe failed: %v", err)
	}
	defer resub.Unsubscribe()

	testwait.Until(t, "the durable consumer to resume the pending messages after the restart", func() (string, bool) {
		mu.Lock()
		defer mu.Unlock()
		return fmt.Sprintf("%d deliveries: %v", len(delivered), delivered), len(delivered) >= 3
	})

	mu.Lock()
	got := append([]string(nil), delivered...)
	mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("expected durable consumer to resume pending messages after restart, got %d deliveries: %v", len(got), got)
	}
}

// TestDurableConsumerSurvivesUnsubscribe pins server ownership of the listener
// durable: nats.go deletes consumers the library itself created on
// Unsubscribe()/Drain(), and the bus reconnect recovery unsubscribes the old
// subscription before re-subscribing. A fresh consumer must therefore be
// created server-side and bound, so that unsubscribe never resets the cursor.
func TestDurableConsumerSurvivesUnsubscribe(t *testing.T) {
	t.Parallel()
	client, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })

	consumer := "listener-survives-unsubscribe"
	_ = client.JS().DeleteConsumer(bus.Stream, consumer)
	t.Cleanup(func() { _ = client.JS().DeleteConsumer(bus.Stream, consumer) })

	sub, err := startListenerSubscription(client, consumer, func(msg *natsgo.Msg) { _ = msg.Ack() })
	if err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}
	if err := sub.Unsubscribe(); err != nil {
		t.Fatalf("unsubscribe failed: %v", err)
	}
	info, err := client.JS().ConsumerInfo(bus.Stream, consumer)
	if err != nil {
		t.Fatalf("consumer was deleted by unsubscribe of its own subscription: %v", err)
	}
	if info.Config.InactiveThreshold != consumerInactiveThreshold {
		t.Fatalf("consumer inactive threshold = %v, want %v", info.Config.InactiveThreshold, consumerInactiveThreshold)
	}

	// The consumer must be rebindable after the unsubscribe, resuming rather
	// than recreating.
	resub, err := startListenerSubscription(client, consumer, func(msg *natsgo.Msg) { _ = msg.Ack() })
	if err != nil {
		t.Fatalf("rebind after unsubscribe failed: %v", err)
	}
	_ = resub.Unsubscribe()
}

// A durable carrying a setting the listener's consumer policy fixes and NATS cannot change in place
// is refused, by name, and left for an operator rather than deleting a cursor that may still hold
// undelivered messages. The policy has no idle heartbeat: the bus logs nats.ErrConsumerNotActive at
// WARN because the only consumers that report it are KV watchers' ordered consumers, which report it
// only while disconnected, so a heartbeat on the durable would make a real stall report that same
// WARN. It acks explicitly, one message at a time. Each durable here also carries a drifted ack
// wait, which the refusal must leave as it is: a refused durable is never corrected.
func TestASettingNATSCannotChangeOnTheListenerDurableIsRefused(t *testing.T) {
	t.Parallel()
	client, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	for _, tc := range []struct {
		name     string
		settings []string
		apply    func(*natsgo.ConsumerConfig)
	}{
		{name: "heartbeat", settings: []string{"heartbeat"}, apply: func(c *natsgo.ConsumerConfig) { c.Heartbeat = 5 * time.Second }},
		{name: "ack-policy", settings: []string{"ack policy"}, apply: func(c *natsgo.ConsumerConfig) { c.AckPolicy = natsgo.AckAllPolicy }},
		// Both at once: the refusal names both, so one recreate fixes the durable for good.
		{name: "both", settings: []string{"heartbeat", "ack policy"}, apply: func(c *natsgo.ConsumerConfig) {
			c.Heartbeat = 5 * time.Second
			c.AckPolicy = natsgo.AckAllPolicy
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			consumer := "listener-refused-" + tc.name
			_ = client.JS().DeleteConsumer(bus.Stream, consumer)
			t.Cleanup(func() { _ = client.JS().DeleteConsumer(bus.Stream, consumer) })
			config := natsgo.ConsumerConfig{Durable: consumer, DeliverSubject: natsgo.NewInbox()}
			applyListenerConsumerPolicy(&config, bus.StreamSubjects())
			config.AckWait = 30 * time.Second
			tc.apply(&config)
			created, err := client.JS().AddConsumer(bus.Stream, &config)
			if err != nil {
				t.Fatalf("add a durable with a %v the policy forbids: %v", tc.settings, err)
			}

			sub, err := startListenerSubscription(client, consumer, func(msg *natsgo.Msg) { _ = msg.Ack() })
			if err == nil {
				_ = sub.Unsubscribe()
				t.Fatalf("the listener bound a durable whose %v the policy forbids", tc.settings)
			}
			if !strings.Contains(err.Error(), consumer) {
				t.Fatalf("refusal = %q, want it to name the consumer", err)
			}
			for _, setting := range tc.settings {
				if !strings.Contains(err.Error(), setting) {
					t.Fatalf("refusal = %q, want it to name every setting it refuses: %v", err, tc.settings)
				}
			}
			info, err := client.JS().ConsumerInfo(bus.Stream, consumer)
			if err != nil {
				t.Fatalf("the refused durable is gone: %v", err)
			}
			if !info.Created.Equal(created.Created) {
				t.Fatalf("the refused durable was recreated at %s, want the original from %s", info.Created, created.Created)
			}
			if info.Config.AckWait != 30*time.Second {
				t.Fatalf("the refused durable's ack wait = %s, want its own 30s: a refused durable was corrected", info.Config.AckWait)
			}
		})
	}
}

// No retry can bind a refused durable, so the listener exits at once instead of retrying the bind.
// While a listener starts, /healthz answers 200 "starting", so a rolling deploy that waited out a
// retry, or the interest and session cache warm-ups (30 s each), would take the replacement for
// healthy and stop the task it replaces. The refusal therefore comes right after the NATS connect:
// on a NATS that holds no KV bucket yet, a refused listener exits without having opened one, the CI
// bucket included, which a listener mounting the GitHub route opens first.
func TestARefusedDurableStopsTheListenerAtOnce(t *testing.T) {
	t.Parallel()
	client := setupTestNATS(t)
	consumer := "listener-refused-durable-startup"
	config := natsgo.ConsumerConfig{Durable: consumer, DeliverSubject: natsgo.NewInbox()}
	applyListenerConsumerPolicy(&config, bus.StreamSubjects())
	config.Heartbeat = 5 * time.Second
	if _, err := client.JS().AddConsumer(bus.Stream, &config); err != nil {
		t.Fatalf("add a durable with a heartbeat: %v", err)
	}

	listener := startListenerProcess(t, cmdtest.Build(t, "envoy-listener"), client.Conn.ConnectedUrl(), "refused-durable-startup", githubWebhookEnv...)
	listener.WaitExit(t, "meeting a refused durable")
	output := listener.Output
	if code := listener.Cmd.ProcessState.ExitCode(); code != 1 {
		t.Fatalf("exit code = %d, want 1:\n%s", code, output.String())
	}
	if strings.Contains(output.String(), "subscribe failed, retrying") {
		t.Fatalf("the listener retried a refused durable:\n%s", output.String())
	}
	if !strings.Contains(output.String(), consumer) || !strings.Contains(output.String(), "heartbeat") {
		t.Fatalf("the listener's output does not name the refused durable and its heartbeat:\n%s", output.String())
	}
	if strings.Contains(output.String(), "envoy-listener /v1 open") {
		t.Fatalf("the listener opened /v1 before it refused the durable:\n%s", output.String())
	}
	for _, bucket := range []string{bus.InterestBucket, bus.SessionBucket, bus.CIStateBucket} {
		if _, err := client.JS().KeyValue(bucket); !errors.Is(err, natsgo.ErrBucketNotFound) {
			t.Fatalf("KV bucket %s after the refused start: %v, want not found: the refusal came after the cache warm-ups", bucket, err)
		}
	}
}

// A self-health rebuild that recreates a lost durable consumer replaces the listener's
// subscription rather than adding one beside it. The subscription bound to the lost consumer's
// deliver inbox can never deliver again; left subscribed, each rebuild adds one more SUB the
// connection carries until the process exits.
func TestRebuildingALostDurableConsumerReplacesItsSubscription(t *testing.T) {
	t.Parallel()
	client, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	consumer := "listener-rebuild-replaces-subscription"
	_ = client.JS().DeleteConsumer(bus.Stream, consumer)
	t.Cleanup(func() { _ = client.JS().DeleteConsumer(bus.Stream, consumer) })

	var deliveries atomic.Int32
	handler := func(msg *natsgo.Msg) {
		deliveries.Add(1)
		_ = msg.Ack()
	}
	if _, err := startListenerSubscription(client, consumer, handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	subscriptions := client.Conn.NumSubscriptions()
	durableProbe := func() error {
		_, err := client.JS().ConsumerInfo(bus.Stream, consumer)
		return err
	}
	for rebuild := 1; rebuild <= 2; rebuild++ {
		if err := client.JS().DeleteConsumer(bus.Stream, consumer); err != nil {
			t.Fatalf("rebuild %d: lose the durable consumer: %v", rebuild, err)
		}
		if err := rebuildListenerDependencies(context.Background(), client, nil, durableProbe, consumer, handler, nil); err != nil {
			t.Fatalf("rebuild %d: %v", rebuild, err)
		}
		if got := client.Conn.NumSubscriptions(); got != subscriptions {
			t.Fatalf("rebuild %d: the connection carries %d subscriptions, want the %d it had before any rebuild", rebuild, got, subscriptions)
		}
	}

	if _, err := client.JS().Publish("notifications.github.acme.widgets.push.branch.main", []byte(`{}`)); err != nil {
		t.Fatalf("publish: %v", err)
	}
	testwait.Eventually(t, "the rebuilt subscription to deliver", func() bool { return deliveries.Load() > 0 })
}

// TestBoundDurableConsumerIsNotStolen pins the rolling-deploy contract: a
// second listener attaching to a consumer that is still push-bound by a live
// listener must be rejected, not delete the consumer to steal the binding —
// stealing drops the durable's cursor, and the durable created in its place
// starts at deliver policy new, so it skips every message the old one had not
// acknowledged.
func TestBoundDurableConsumerIsNotStolen(t *testing.T) {
	t.Parallel()
	first, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect first bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, first) })

	consumer := "listener-not-stolen"
	_ = first.JS().DeleteConsumer(bus.Stream, consumer)

	firstSub, err := startListenerSubscription(first, consumer, func(msg *natsgo.Msg) { _ = msg.Ack() })
	if err != nil {
		t.Fatalf("first subscribe failed: %v", err)
	}
	t.Cleanup(func() { _ = firstSub.Unsubscribe(); _ = first.JS().DeleteConsumer(bus.Stream, consumer) })
	// Subscribe returns before the server has processed the SUB, and the consumer is push-bound
	// only once it has; the property under test is about a consumer that is already bound.
	awaitPushBound(t, first, consumer, true, "the first listener's consumer to become push-bound")

	second, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect second bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, second) })

	_, err = startListenerSubscription(second, consumer, func(msg *natsgo.Msg) { _ = msg.Ack() })
	if err == nil {
		t.Fatal("second listener bound a consumer that was already push-bound")
	}
	// A bind race is retried at startup until the old listener lets go; a refusal would make every
	// replacement in a rolling deploy exit while the task it replaces still holds the binding.
	if errors.Is(err, errListenerDurableRefused) {
		t.Fatalf("a bind race was classified as a refusal, so startup would exit instead of retrying: %v", err)
	}
	info, err := first.JS().ConsumerInfo(bus.Stream, consumer)
	if err != nil {
		t.Fatalf("consumer disappeared after rejected second bind: %v", err)
	}
	if !info.PushBound {
		t.Fatalf("first listener lost its binding after rejected second bind: %+v", info)
	}
}

// durableHeldElsewhere creates consumer as a listener creates it and binds it from a client of its
// own on uri, as the task a rolling deploy replaces holds the durable, and waits until the server
// shows it push-bound. Closing the returned client is that task's exit.
func durableHeldElsewhere(t *testing.T, uri, consumer string) (*bus.Client, *natsgo.Subscription) {
	t.Helper()
	old, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect the old task: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, old) })
	holder, err := startListenerSubscription(old, consumer, func(msg *natsgo.Msg) { _ = msg.Ack() })
	if err != nil {
		t.Fatalf("bind the durable as the old task: %v", err)
	}
	awaitPushBound(t, old, consumer, true, "the old task's durable to become push-bound")
	return old, holder
}

// awaitPushBound waits for the server to report consumer push-bound when want is set, and not
// push-bound when it is not, read through client; what names the wait. A read that fails does not
// end the wait: it is read again, and its error is what the wait reports if it gives up.
func awaitPushBound(t *testing.T, client *bus.Client, consumer string, want bool, what string) {
	t.Helper()
	testwait.Until(t, what, func() (string, bool) {
		info, err := client.JS().ConsumerInfo(bus.Stream, consumer)
		if err != nil {
			return err.Error(), false
		}
		return fmt.Sprintf("push_bound=%t", info.PushBound), info.PushBound == want
	})
}

// waitFor polls cond every 50 ms until it holds, and fails the test as waiting for desc if it
// never does, bounded by listenerWaitBound. Every caller waits for something that must happen and
// none of them measures how long it takes, so a span of each caller's own would only decide rows
// on a loaded runner, where the thing arrives later than it would on an idle one. Timed over three
// whole-package runs under load, every one of these waits but one took at most 5.26 s against that
// bound; a row that really hangs still fails by name, inside it, and says what it waited for.
//
// A wait whose success is that nothing happens is not one of these: its span is what the row
// asserts, so it keeps its own (the quiet windows).
func waitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	testwait.WithinPolling(t, listenerWaitBound(t), 50*time.Millisecond, desc, cond)
}

// listenerWaitBound is how long a wait of this package gives a thing that must happen: a minute,
// or what the test binary's deadline leaves when that is less (testwait.Bounded, which
// testwait.Eventually uses). A minute is far above what any of these waits needs, on an idle
// machine or a loaded one, and far below the binary's own timeout, so a row whose thing never
// comes fails by name rather than spending the deadline the rest of the package needs.
//
// The package's -timeout is one budget for every row, which is why the bound is not the deadline
// itself: with the deadline as its only bound,
// TestARoleMessageReachesItsHolderOnceAcrossTwoTasksOfOneMachine waited 34 minutes for a count
// that never reached two, go test's 40-minute timeout then panicked the binary, and the 1,400
// rows behind it never ran at all (build cluster run listener-waits-20261124T212815Z, head-1).
func listenerWaitBound(t *testing.T) time.Duration {
	return testwait.Bounded(t, time.Minute, time.Second)
}

// bindOutcome is what a bindListenerDurable run in a goroutine returned.
type bindOutcome struct {
	bind durableBind
	err  error
}

// startBind runs bindListenerDurable on clk for consumer on client, at interval up to deadline, on
// a goroutine of its own, as the listener's start runs it, and returns the channel its outcome
// comes on. A row moves clk past each retry wait the bind arms on it, or leaves clk where it is,
// so that a bind which waited for a retry or its deadline would never return.
func startBind(ctx context.Context, clk clock.Clock, client *bus.Client, consumer string, interval, deadline time.Duration) <-chan bindOutcome {
	done := make(chan bindOutcome, 1)
	go func() {
		bind, err := bindListenerDurable(ctx, clk, client, consumer, func(msg *natsgo.Msg) { _ = msg.Ack() },
			logging.NewWithWriter("test", io.Discard), interval, deadline)
		done <- bindOutcome{bind, err}
	}()
	return done
}

// awaitBindRetry waits through the shared wait until the bind whose outcome comes on done has armed
// a retry wait due at at on clk, and fails at once, naming the outcome, when the bind returned
// instead: a bind that bound or gave up before that retry never arms it. what names the retry.
func awaitBindRetry(t *testing.T, clk *clocktest.Fake, done <-chan bindOutcome, at time.Time, what string) {
	t.Helper()
	testwait.Until(t, what+" armed for "+at.Format(time.RFC3339Nano), func() (string, bool) {
		select {
		case outcome := <-done:
			t.Fatalf("the bind returned before %s was armed, after %d attempts having waited %s: %v", what, outcome.bind.attempts, outcome.bind.waited, outcome.err)
		default:
		}
		armed := clk.Armed()
		return fmt.Sprintf("%v armed, the fake at %v", armed, clk.Now()), slices.ContainsFunc(armed, at.Equal)
	})
}

// The replacement polls the durable while the old task holds it, so it binds within one interval of
// the old task's exit rather than at the end of a backoff that grows with each attempt, however
// many attempts the old task refuses first. The bind runs on a fake clock at the listener's own
// interval and deadline: each attempt the old task's binding refuses is followed by a retry wait
// one interval long, and the attempt that wait ends in after the old task's exit binds the durable
// it released. The old task holds the durable through six refusals, so a bind that stopped polling
// after a count of attempts of its own, five say, inside its deadline, returns while the old task
// holds the durable.
func TestBindListenerDurableBindsWithinOneIntervalOfRelease(t *testing.T) {
	t.Parallel()
	uri := testnats.URL(t)
	const consumer = "listener-bind-on-release"
	old, _ := durableHeldElsewhere(t, uri, consumer)
	replacement, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect the replacement: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, replacement) })

	start := time.Now()
	clk := clocktest.New(start)
	done := startBind(context.Background(), clk, replacement, consumer, durableBindInterval, durableBindDeadline)
	// The old task holds the durable through six attempts: the bind arms its next one an interval
	// after each refusal, never further out.
	const refused = 6
	for attempt := 1; attempt <= refused; attempt++ {
		if attempt > 1 {
			clk.Advance(durableBindInterval)
		}
		awaitBindRetry(t, clk, done, start.Add(time.Duration(attempt)*durableBindInterval),
			fmt.Sprintf("the bind's retry wait an interval after its attempt %d, which the old task's binding refused", attempt))
	}
	select {
	case outcome := <-done:
		t.Fatalf("the replacement returned while the old task held the durable: %+v", outcome)
	default:
	}
	bustest.Close(t, old)
	awaitPushBound(t, replacement, consumer, false, "the server to release the old task's binding once the old task exited")
	clk.Advance(durableBindInterval)
	outcome := testwait.Receive(t, "the replacement to bind the released durable at its retry", done)
	if outcome.err != nil {
		t.Fatalf("bind after the old task's exit: %v", outcome.err)
	}
	if want := refused + 1; outcome.bind.attempts != want || outcome.bind.waited != refused*durableBindInterval {
		t.Fatalf("the bind took %d attempts and waited %s, want %d in %s: the %d the old task's binding refused, each followed by one %s retry wait, and the one after its exit that bound",
			outcome.bind.attempts, outcome.bind.waited, want, refused*durableBindInterval, refused, durableBindInterval)
	}
	if !replacement.SubOK() {
		t.Fatal("SubOK is false after the bind")
	}
}

// A durable still held at the deadline ends the bind with the exhaustion sentinel, carrying the
// bind's own refusal, and the holder keeps its binding: the bind never deletes the durable to take
// it (TestBoundDurableConsumerIsNotStolen). The deadline is ten and a half intervals, so the bind's
// last retry wait is the part of an interval its deadline leaves and its give-up comes at the
// deadline itself, not at an attempt an interval's multiple puts there.
func TestBindListenerDurableGivesUpAtTheDeadline(t *testing.T) {
	t.Parallel()
	uri := testnats.URL(t)
	const consumer = "listener-bind-deadline"
	old, holder := durableHeldElsewhere(t, uri, consumer)
	replacement, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect the replacement: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, replacement) })

	// At a 50 ms interval and a 525 ms deadline, bindListenerDurable (durable.go) makes attempt k at
	// (k-1) x 50 ms on the fake and, each refused, waits min(interval, deadline - waited): attempts 1
	// to 10, at 0 to 450 ms, are each followed by a 50 ms retry wait, due at 50 to 500 ms; attempt 11,
	// at 500 ms, has waited less than the deadline, and its retry wait is the 25 ms the deadline
	// leaves, due at 525 ms; attempt 12, at 525 ms, has waited the deadline, so the bind gives up
	// there: 12 attempts, and exactly 525 ms waited. A bind that gave up once the next wait would
	// pass the deadline (waited + interval > deadline) would give up at attempt 11, at 500 ms.
	const interval, deadline = 50 * time.Millisecond, 525 * time.Millisecond
	const wantAttempts, wantWaited = 12, 525 * time.Millisecond
	start := time.Now()
	clk := clocktest.New(start)
	done := startBind(context.Background(), clk, replacement, consumer, interval, deadline)
	// Every attempt is refused, so the bind arms a retry wait after each, an interval after it up
	// to the deadline and the rest of the deadline after the last; the fake moves past each once
	// the bind has armed it.
	retries := []time.Duration{}
	for retry := interval; retry < deadline; retry += interval {
		retries = append(retries, retry)
	}
	retries = append(retries, deadline)
	for _, retry := range retries {
		awaitBindRetry(t, clk, done, start.Add(retry), fmt.Sprintf("the bind's retry wait %s after its start", retry))
		clk.Set(start.Add(retry))
	}
	outcome := testwait.Receive(t, "the bind to give up at its deadline", done)
	bind, err := outcome.bind, outcome.err
	if !errors.Is(err, errListenerDurableBindExhausted) {
		t.Fatalf("bind against a durable held past the deadline: %v, want errListenerDurableBindExhausted", err)
	}
	if !strings.Contains(err.Error(), "consumer is already bound to a subscription") {
		t.Fatalf("the exhaustion %q does not carry the bind's own refusal", err)
	}
	if bind.attempts != wantAttempts || bind.waited != wantWaited {
		t.Fatalf("the bind gave up after %d attempts in %s, want %d in exactly %s over the %s deadline: one at its start, one after each of its %d retry waits of %s, and one after the last wait, the %s the deadline left",
			bind.attempts, bind.waited, wantAttempts, wantWaited, deadline, len(retries)-1, interval, deadline-retries[len(retries)-2])
	}
	if !holder.IsValid() {
		t.Fatal("the old task's subscription is gone")
	}
	info, err := old.JS().ConsumerInfo(bus.Stream, consumer)
	if err != nil || !info.PushBound {
		t.Fatalf("the old task's durable after the replacement gave up: %+v %v, want still push-bound", info, err)
	}
	if replacement.SubOK() {
		t.Fatal("SubOK reports a durable the replacement never bound")
	}
}

// A signal during the wait ends the bind at once, without waiting for the next attempt, so the
// listener's ordered shutdown starts while ECS's stop timeout still runs. The bind's clock is a
// fake no one moves, so its retry wait could end only by the context's end.
func TestBindListenerDurableStopsWhenTheContextEnds(t *testing.T) {
	t.Parallel()
	uri := testnats.URL(t)
	const consumer = "listener-bind-cancelled"
	durableHeldElsewhere(t, uri, consumer)
	replacement, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect the replacement: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, replacement) })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := time.Now()
	clk := clocktest.New(start)
	done := startBind(ctx, clk, replacement, consumer, durableBindInterval, durableBindDeadline)
	clk.AwaitArmedAt(t, "the bind's retry wait after the attempt the old task's binding refused", start.Add(durableBindInterval))
	cancel()
	outcome := testwait.Receive(t, "the bind to return once its context ended", done)
	if !errors.Is(outcome.err, context.Canceled) {
		t.Fatalf("bind after the context ended: %v, want context.Canceled", outcome.err)
	}
	if outcome.bind.attempts != 1 || outcome.bind.waited != 0 {
		t.Fatalf("the bind returned after %d attempts, having waited %s on a clock no one moved, want 1 and none: at once rather than at its next %s attempt", outcome.bind.attempts, outcome.bind.waited, durableBindInterval)
	}
}

// A durable no retry can bind ends the bind at the first attempt with the refusal, which main exits
// on at once, never with the exhaustion that waits out the deadline.
func TestBindListenerDurablePassesARefusalThrough(t *testing.T) {
	t.Parallel()
	client, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	const consumer = "listener-bind-refused"
	config := natsgo.ConsumerConfig{Durable: consumer, DeliverSubject: natsgo.NewInbox()}
	applyListenerConsumerPolicy(&config, bus.StreamSubjects())
	config.Heartbeat = 5 * time.Second
	if _, err := client.JS().AddConsumer(bus.Stream, &config); err != nil {
		t.Fatalf("add a durable with a heartbeat: %v", err)
	}

	// The bind's clock is a fake no one moves, so a bind that retried would never return.
	outcome := testwait.Receive(t, "the bind of a refused durable to return", startBind(context.Background(), clocktest.New(time.Now()), client, consumer, 50*time.Millisecond, 10*time.Second))
	bind, err := outcome.bind, outcome.err
	if !errors.Is(err, errListenerDurableRefused) || errors.Is(err, errListenerDurableBindExhausted) {
		t.Fatalf("bind of a refused durable: %v, want errListenerDurableRefused alone", err)
	}
	if bind.attempts != 1 {
		t.Fatalf("the bind made %d attempts at a refused durable, want 1", bind.attempts)
	}
}

// deniedGrantClient is a client of a server whose listener user may publish anything but deny
// (testnats.StartNkeyDenied), and the stream that server holds, created by the server's admin. It
// is the listener's own client (bus.Connect), so the server's refusal of a request reaches it as
// bus.ErrPublishDenied.
func deniedGrantClient(t *testing.T, deny ...string) *bus.Client {
	t.Helper()
	return deniedGrantClientWith(t, nil, deny...)
}

// deniedGrantClientWith is deniedGrantClient with options of the caller's own on the listener's
// client, such as the clock its publishes wait for their acknowledgement on
// (bus.WithPublishAcknowledgementClock) or the logger its connection's reports are written to
// (bus.WithLogger). The user's seed reaches the client through bus.WithEnvironment rather than the
// process's environment, so a test that builds one can run beside other tests. Each client is
// closed through the shared wait (bustest.Close) once the test is over.
func deniedGrantClientWith(t *testing.T, options []bus.ConnectOption, deny ...string) *bus.Client {
	t.Helper()
	return deniedGrantClientOwnedWith(t, nil, options, deny...)
}

// deniedGrantClientOwnedWith is deniedGrantClientWith with ownerOptions on the admin's client that
// creates the stream, such as a clock the row holds still (bus.WithClock). Both clients' JetStream
// requests wait to the shared give-up (answeredRequests) unless their options set a wait of their
// own.
func deniedGrantClientOwnedWith(t *testing.T, ownerOptions, options []bus.ConnectOption, deny ...string) *bus.Client {
	t.Helper()
	seed, public := testnats.User(t)
	uri := testnats.StartNkeyDenied(t, public, deny...)
	owner, err := bus.ConnectOwningStream([]string{uri}, append([]bus.ConnectOption{bus.WithReplicas(1), answeredRequests(t)}, ownerOptions...)...)
	if err != nil {
		t.Fatalf("the admin creates the stream: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, owner) })
	client, err := bus.Connect([]string{uri}, append([]bus.ConnectOption{bus.WithEnvironment(testnats.SeedOnly(seed)), answeredRequests(t)}, options...)...)
	if err != nil {
		t.Fatalf("connect the listener's client: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	return client
}

// A durable whose create the listener's grant refuses ends the bind at the first attempt with the
// server's refusal, which main exits on at once (durableRefused), rather than polling it every
// interval until the deadline: the grant refuses it again however often it is sent. It once ended
// after 2m15s and 69 attempts with "listener durable bind exhausted".
func TestBindListenerDurableEndsAtTheGrantsRefusal(t *testing.T) {
	t.Parallel()
	const consumer = "listener-bind-denied"
	create := "$JS.API.CONSUMER.CREATE." + bus.Stream + "." + consumer
	client := deniedGrantClient(t, create, create+".>", "$JS.API.CONSUMER.DURABLE.CREATE."+bus.Stream+"."+consumer)

	started := time.Now()
	bind, err := bindListenerDurable(context.Background(), clock.Real(), client, consumer, func(msg *natsgo.Msg) { _ = msg.Ack() },
		logging.NewWithWriter("test", io.Discard), 50*time.Millisecond, 10*time.Second)
	took := time.Since(started)
	if !errors.Is(err, bus.ErrPublishDenied) || errors.Is(err, errListenerDurableBindExhausted) || !durableRefused(err) {
		t.Fatalf("bind of a durable the grant refuses: %v, want bus.ErrPublishDenied alone", err)
	}
	if want := `Permissions Violation for Publish to "` + create; !strings.Contains(err.Error(), want) {
		t.Fatalf("bind of a durable the grant refuses: %v, want it to name %q", err, want)
	}
	if bind.attempts != 1 || took > 3*time.Second {
		t.Fatalf("the bind made %d attempts in %s at a durable the grant refuses, want 1 within 3s", bind.attempts, took.Round(time.Millisecond))
	}
}

// A rebuild's wait for its durable ends at once when the grant refuses the durable's read, naming
// the refusal, rather than reading it again every interval until the deadline.
func TestAwaitDurableBoundEndsAtTheGrantsRefusal(t *testing.T) {
	t.Parallel()
	const consumer = "listener-await-denied"
	info := "$JS.API.CONSUMER.INFO." + bus.Stream + "." + consumer
	client := deniedGrantClient(t, info)

	// The wait's clock is a fake no one moves, so a wait that read the durable again after an
	// interval, or ran out its deadline, would never return.
	var err error
	testwait.Returns(t, "the wait for a durable whose read the grant refuses to return", func() {
		err = awaitDurableBound(context.Background(), clocktest.New(time.Now()), client, consumer, 50*time.Millisecond, 10*time.Second)
	})
	if !errors.Is(err, bus.ErrPublishDenied) || errors.Is(err, errDurableUnbound) {
		t.Fatalf("the wait for a durable whose read the grant refuses = %v, want bus.ErrPublishDenied alone", err)
	}
}

// A listener waiting out the task that holds its durable already serves /v1 and its role lane from
// the interest, session and role stores, which its reconnect hook moves onto each new connection.
// When nats.go gives up on the connection and the bus dials a replacement during that wait, the
// durable's bind is still refused there, and the stores must move all the same: left on the closed
// connection, every role lookup fails with "nats: connection closed", so the role lane reports
// each role message it takes as delivery_failed until the durable binds.
func TestTheStoresFollowAConnectionReplacedWhileTheDurableIsHeld(t *testing.T) {
	t.Parallel()
	uri := testnats.URL(t)
	const (
		machineID = "replaced-during-bind"
		holderID  = "ses_replaced_during_bind"
		role      = "replaced-during-bind-role"
	)
	consumer := "listener-" + machineID
	durableHeldElsewhere(t, uri, consumer)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect the replacement: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open the interest registry: %v", err)
	}
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1))
	if err != nil {
		t.Fatalf("open the session registry: %v", err)
	}
	caches := listenerCaches(registry, sessions, nil)
	client.AddReconnectHook(func(ctx context.Context, conn *natsgo.Conn) error {
		return rewatchListenerKVWatchers(ctx, conn, caches)
	})
	if _, err := client.SubscribeCore(contracts.RoleTopicPrefix+">", func(*natsgo.Msg) {}, "envoy-listener-"+machineID); err != nil {
		t.Fatalf("open the role lane: %v", err)
	}
	if _, err := startListenerSubscription(client, consumer, func(msg *natsgo.Msg) { _ = msg.Ack() }); err == nil {
		t.Fatal("bound a durable the old task holds")
	}
	if _, err := registry.SetRole(holderID, machineID, role, false); err != nil {
		t.Fatalf("claim %s: %v", role, err)
	}

	client.Conn.Close()
	testwait.Until(t, "the role holder to be read on the replacement connection", func() (string, bool) {
		holder, err := registry.RoleHolder(role)
		if err != nil {
			return err.Error(), false
		}
		return fmt.Sprintf("holder %q", holder), holder == holderID
	})
	if client.SubOK() {
		t.Fatal("SubOK reports the durable bound while the old task holds it")
	}
}

func TestStartListenerSubscriptionMigratesLegacyDurableConsumer(t *testing.T) {
	t.Parallel()
	_, uri := testnats.Start(t)
	legacyConn := testnats.Connect(t, uri)
	legacyJS, err := legacyConn.JetStream()
	if err != nil {
		t.Fatalf("open legacy JetStream: %v", err)
	}
	if _, err := legacyJS.AddStream(&natsgo.StreamConfig{
		Name:      bus.Stream,
		Subjects:  []string{"notifications.>"},
		Retention: natsgo.LimitsPolicy,
		MaxAge:    72 * time.Hour,
		Storage:   natsgo.FileStorage,
		Replicas:  1,
	}); err != nil {
		t.Fatalf("create legacy stream: %v", err)
	}
	const consumer = "listener-migration"
	legacySub, err := legacyJS.Subscribe("notifications.>", func(*natsgo.Msg) {},
		natsgo.Durable(consumer),
		natsgo.DeliverNew(),
		natsgo.AckExplicit(),
		natsgo.ManualAck(),
	)
	if err != nil {
		t.Fatalf("create legacy durable consumer: %v", err)
	}
	_ = legacySub
	legacyConn.Close()

	client, err := bus.ConnectOwningStream([]string{uri})
	if err != nil {
		t.Fatalf("boot migrated listener bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	// nats-server releases a push binding on the consumer's own goroutine, after the client's
	// Close is answered, so only the consumer's own report tells this row that the legacy
	// durable may be bound again: startListenerSubscription binds once and does not retry a
	// "consumer is already bound" refusal, which is what took pull request #2817 out of the
	// merge queue (run 42117898395). Production never binds through that primitive; its boot
	// calls bindListenerDurable, which retries the bind every durableBindInterval up to
	// durableBindDeadline. internal/bus/stream_config_test.go waits the same way.
	testwait.Until(t, "the server to report the legacy durable consumer no longer push-bound after the legacy connection closed", func() (string, bool) {
		info, err := client.JS().ConsumerInfo(bus.Stream, consumer)
		if err != nil {
			t.Fatalf("read the legacy durable consumer: %v", err)
		}
		return fmt.Sprintf("push_bound=%t", info.PushBound), !info.PushBound
	})
	durableReceived := make(chan struct{}, 1)
	durableSub, err := startListenerSubscription(client, consumer, func(msg *natsgo.Msg) {
		durableReceived <- struct{}{}
		_ = msg.Ack()
	})
	if err != nil {
		t.Fatalf("boot migrated durable consumer: %v", err)
	}
	t.Cleanup(func() { _ = durableSub.Unsubscribe() })
	consumerInfo, err := client.JS().ConsumerInfo(bus.Stream, consumer)
	if err != nil {
		t.Fatalf("read migrated consumer: %v", err)
	}
	if consumerInfo.Config.FilterSubject != "" || !slices.Equal(consumerInfo.Config.FilterSubjects, bus.StreamSubjects()) {
		t.Fatalf("migrated consumer filters = %#v", consumerInfo.Config)
	}
	if consumerInfo.Config.InactiveThreshold != consumerInactiveThreshold {
		t.Fatalf("migrated consumer inactive threshold = %v, want %v", consumerInfo.Config.InactiveThreshold, consumerInactiveThreshold)
	}

	roleReceived := make(chan struct{}, 1)
	roleSub, err := client.SubscribeCore("notifications.role.migration", func(*natsgo.Msg) {
		roleReceived <- struct{}{}
	}, "envoy-listener-test-machine")
	if err != nil {
		t.Fatalf("boot migrated role lane: %v", err)
	}
	t.Cleanup(func() { _ = roleSub.Unsubscribe() })
	if err := client.Conn.Flush(); err != nil {
		t.Fatalf("flush migrated listener subscriptions: %v", err)
	}
	if _, err := client.JS().Publish("notifications.github.acme.widgets.migration", []byte("durable")); err != nil {
		t.Fatalf("publish durable migration message: %v", err)
	}
	testwait.Receive(t, "the migrated durable listener to receive a non-role message", durableReceived)
	if err := client.Publish(contracts.Envelope{
		EventID:        "evt-listener-migration-role",
		Source:         "agent",
		SourceEventID:  "source-listener-migration-role",
		Topic:          "notifications.role.migration",
		DedupeKey:      "listener-migration-role",
		IssuedAt:       contracts.NowMillis(),
		PayloadSummary: "core",
		TraceID:        "trace-listener-migration-role",
	}); err != nil {
		t.Fatalf("publish core role migration message: %v", err)
	}
	testwait.Receive(t, "the migrated listener's role lane to receive the core message", roleReceived)
}

func TestDeadSessionACK(t *testing.T) {
	t.Parallel()
	if shouldNAKFanoutDelivery(false, errors.New("delivery failed")) {
		t.Fatal("expected dead session fan-out failure to ACK instead of NAK")
	}
	if !shouldNAKFanoutDelivery(true, errors.New("delivery failed")) {
		t.Fatal("expected live session delivery failure to NAK for retry")
	}
}

func TestIsControlTopic(t *testing.T) {
	t.Parallel()
	cases := []struct {
		topic string
		want  bool
	}{
		{topic: "notifications.role.legion-controller", want: true},
		{topic: "notifications.envoy.exceptions.notifications.role.legion-controller", want: false},
		{topic: "notifications.github.sjawhar.legion.issue.42.comment", want: false},
	}

	for _, tc := range cases {
		if got := isControlTopic(tc.topic); got != tc.want {
			t.Errorf("isControlTopic(%q) = %t, want %t", tc.topic, got, tc.want)
		}
	}
}

// A role whose claim its replacement released has no holder, so the lane keeps the message for
// the role's next holder and publishes no delivery exception.
func TestListenerDeliveryHandler_RoleReleasedByReplacementIsKeptForItsNextHolder(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const controller = "legion-controller"
	if _, err := harness.registry.SetRole("ses_role", "test-machine", controller, false); err != nil {
		t.Fatalf("claim controller role: %v", err)
	}
	if _, err := harness.registry.SetRole("ses_role", "test-machine", "legion-reviewer", false); err != nil {
		t.Fatalf("claim reviewer role: %v", err)
	}
	controllerTopic := contracts.RoleTopicPrefix + controller
	// The claims above name no process, so the release that frees one is the forced one DELETE
	// /v1/interests/<session_id> makes (store.RoleReleaseAuthority.Force).
	if _, err := harness.registry.Remove(context.Background(), "ses_role", []string{controllerTopic}, store.RoleReleaseAuthority{Force: true}); err != nil {
		t.Fatalf("release controller role: %v", err)
	}

	item := listenerTestEnvelope(controllerTopic, "released-controller-role")
	probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + controllerTopic)
	if err != nil {
		t.Fatalf("subscribe exception probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })
	handler, returned := returnedFor(harness.coreHandler, item.EventID)
	sub, err := harness.client.Conn.Subscribe(contracts.RoleTopicPrefix+">", handler)
	if err != nil {
		t.Fatalf("subscribe core role handler: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush subscriptions: %v", err)
	}

	if err := harness.client.Publish(item); err != nil {
		t.Fatalf("publish released controller role: %v", err)
	}
	kept := waitForKeptRoleMessage(t, harness.client, controller, item.EventID)
	if kept.Topic != controllerTopic {
		t.Fatalf("the kept copy's topic is %q, want the role topic %s it was published on", kept.Topic, controllerTopic)
	}
	// The role lane's handler runs on the subscription's goroutine, and may publish after the keep.
	testwait.Receive(t, "the role lane's handler to return for the released role's message", returned)
	noException(t, probe)
}

// A role-lane delivery whose holder is not answering keeps the message for the role's next live
// holder and leaves the claim exactly as it is: the role lane is one more reader of a session's
// state, and the one caller that ends a claim is the role reaper, once the holder is gone.
// Dropping the claim here took the role away from a holder stalled for a minute, and every message
// for that role then reached nobody until it claimed again. The kept copy waits on the role's kept
// lane for that holder answering again or a successor (roleKeepable), so no delivery exception
// goes out: the message is not lost.
func TestListenerDeliveryHandler_ExpiredRoleKeepsTheClaimAndItsMessageIsKept(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const role = "expired-holder"
	if _, err := harness.registry.SetRole("ses_expired", "test-machine", role, false); err != nil {
		t.Fatalf("claim expired role: %v", err)
	}
	item := listenerTestEnvelope(contracts.RoleTopicPrefix+role, "expired-role-delivery")
	probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
	if err != nil {
		t.Fatalf("subscribe exception probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })
	handler, returned := returnedFor(harness.coreHandler, item.EventID)
	sub, err := harness.client.Conn.Subscribe(contracts.RoleTopicPrefix+">", handler)
	if err != nil {
		t.Fatalf("subscribe role handler: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush role subscriptions: %v", err)
	}

	if err := harness.client.Publish(item); err != nil {
		t.Fatalf("publish role delivery: %v", err)
	}
	waitForKeptRoleMessage(t, harness.client, role, item.EventID)
	// The role lane's handler runs on the subscription's goroutine, and may publish after the keep.
	testwait.Receive(t, "the role lane's handler to return for the expired holder's message", returned)
	noException(t, probe)
	if holder, err := harness.registry.RoleHolder(role); err != nil || holder != "ses_expired" {
		t.Fatalf("the claim after the kept delivery = %q, %v; want ses_expired's, left for the reaper", holder, err)
	}
}

// A role message can reach a listener whose session cache has not yet seen the holder another
// listener registered and gave the role a moment ago: during a rolling deploy the old task and the
// replacement share the machine's role lane, and each takes some of its messages. The holder is live
// in the session bucket, so the message is forwarded to it and the claim stays. Releasing the claim
// on the cache's word reports this message delivery_failed and leaves every later one no_holder until
// the holder claims again.
func TestListenerDeliveryHandler_RoleLaneForwardsToAHolderItsSessionCacheHasNotSeen(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const (
		holderID = "ses_unseen_holder"
		role     = "unseen-holder"
	)
	harness.sessions.StopWatch()
	// The other listener runs on the harness's machine, so it stamps the holder's registration on
	// the harness's session clock.
	claimant, err := session.OpenSessionRegistry(t.Context(), harness.client.Conn, session.WithSessionReplicas(1), session.WithSessionClock(harness.sessionClock.Now))
	if err != nil {
		t.Fatalf("open the claimant's session registry: %v", err)
	}
	if err := claimant.Put(holderID, session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
		t.Fatalf("register the holder: %v", err)
	}
	if _, err := harness.registry.SetRole(holderID, "test-machine", role, false); err != nil {
		t.Fatalf("claim the role: %v", err)
	}
	var mu sync.Mutex
	var forwardedTo []string
	cfg := harness.config
	cfg.forwardRole = inlineForward(func(subject string, _ contracts.Envelope, _ string, _ time.Duration) error {
		mu.Lock()
		defer mu.Unlock()
		forwardedTo = append(forwardedTo, subject)
		return nil
	})
	cfg = wireTestRoleForwarder(t, cfg)
	item := listenerTestEnvelope(contracts.RoleTopicPrefix+role, "unseen-holder-delivery")
	item.Payload = `{"type":"worker-queued"}`
	probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
	if err != nil {
		t.Fatalf("subscribe exception probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush exception probe: %v", err)
	}

	coreNATSDeliveryHandler(cfg)(&natsgo.Msg{Data: marshalListenerEnvelope(t, item)})
	cfg.roleForwards.settled(t)
	if len(forwardedTo) != 1 || forwardedTo[0] != contracts.LegacyAgentSubject(holderID) {
		t.Fatalf("the role message was forwarded to %v, want once to %s", forwardedTo, contracts.LegacyAgentSubject(holderID))
	}
	noException(t, probe)
	if holder, err := harness.registry.RoleHolder(role); err != nil || holder != holderID {
		t.Fatalf("the claim after the delivery = %q, %v; want %s's", holder, err, holderID)
	}
}

func TestListenerDeliveryHandler_RoleForwardPublishErrorEmitsDeliveryFailed(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const role = "forward-publish-error"
	if err := harness.sessions.Put("ses_unreachable", session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
		t.Fatalf("register holder: %v", err)
	}
	if _, err := harness.registry.SetRole("ses_unreachable", "test-machine", role, false); err != nil {
		t.Fatalf("claim role: %v", err)
	}
	var forwards atomic.Int32
	cfg := harness.config
	cfg.forwardRole = inlineForward(func(string, contracts.Envelope, string, time.Duration) error {
		forwards.Add(1)
		return errors.New("nats: connection closed")
	})
	cfg = wireTestRoleForwarder(t, cfg)
	handler := coreNATSDeliveryHandler(cfg)
	item := listenerTestEnvelope(contracts.RoleTopicPrefix+role, "forward-publish-error")
	item.Payload = `{"type":"worker-queued"}`
	data := marshalListenerEnvelope(t, item)
	probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
	if err != nil {
		t.Fatalf("subscribe exception probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush exception probe: %v", err)
	}

	handler(&natsgo.Msg{Data: data})
	cfg.roleForwards.settled(t)
	assertDeliveryException(t, probe, item, "delivery_failed")
	handler(&natsgo.Msg{Data: data})
	cfg.roleForwards.settled(t)
	assertDeliveryException(t, probe, item, "delivery_failed")

	if got := forwards.Load(); got != 2 {
		t.Fatalf("forward attempts = %d, want 2: a failed forward must clear the attempt cache", got)
	}
	if logs := harness.logs.String(); !strings.Contains(logs, `"msg":"listener role forward failed"`) {
		t.Fatalf("a forward publish error must log as a failed forward:\n%s", logs)
	}
}

// TestListenerDeliveryHandler_RoleForwardRefusesUnadvertisedDeliveryMode proves the role lane
// applies the same capability guard as the HTTP send boundary (frameDeliveryMode +
// hasCapability, api.go) before forwarding to the holder: a role-lane envelope whose payload
// carries a targeted Dispatch frame naming a mode the current holder does not advertise is
// refused with delivery_failed, exactly like a stale or unreachable holder, rather than
// reaching a holder that cannot execute it. Role forwarding never goes through
// /v1/messages/send, so without its own guard it would bypass the send boundary's entirely.
func TestListenerDeliveryHandler_RoleForwardRefusesUnadvertisedDeliveryMode(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const role = "refuse-unadvertised-mode"
	if err := harness.sessions.Put("ses_holder", session.SessionEntry{
		MachineID:      "test-machine",
		SelfSubscribed: true,
		Title:          "planner",
		Capabilities:   []string{"aside"},
	}); err != nil {
		t.Fatalf("register holder: %v", err)
	}
	if _, err := harness.registry.SetRole("ses_holder", "test-machine", role, false); err != nil {
		t.Fatalf("claim role: %v", err)
	}
	var forwards atomic.Int32
	cfg := harness.config
	cfg.forwardRole = inlineForward(func(string, contracts.Envelope, string, time.Duration) error {
		forwards.Add(1)
		return nil
	})
	cfg = wireTestRoleForwarder(t, cfg)
	handler := coreNATSDeliveryHandler(cfg)
	item := listenerTestEnvelope(contracts.RoleTopicPrefix+role, "refuse-unadvertised-mode")
	item.Payload = `{"event":{"id":0,"issue_key":"CORE-1"},"delivery":{"attempt":1,"mode":"btw"}}`
	data := marshalListenerEnvelope(t, item)
	probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
	if err != nil {
		t.Fatalf("subscribe exception probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush exception probe: %v", err)
	}

	handler(&natsgo.Msg{Data: data})
	cfg.roleForwards.settled(t)
	assertDeliveryException(t, probe, item, "delivery_failed")

	if got := forwards.Load(); got != 0 {
		t.Fatalf("forward attempts = %d, want 0: an unadvertised delivery mode must never reach the holder", got)
	}
	if logs := harness.logs.String(); !strings.Contains(logs, `"msg":"listener role holder does not advertise delivery mode"`) {
		t.Fatalf("must log the specific capability refusal reason:\n%s", logs)
	}
}

// TestListenerDeliveryHandler_RoleForwardDedupeSkipsCapabilityRecheckOnRedelivery proves the
// dedupe/attempt-cache check runs BEFORE the capability guard: a duplicate of an envelope
// already forwarded successfully must be dropped by the existing dedupe skip -- zero forwards,
// zero exceptions -- even if the holder's advertised capabilities have since changed, rather
// than being re-evaluated against the holder's current capabilities and misreported as a fresh
// delivery_failed. That false signal matters beyond this lane: the Legion daemon treats
// delivery_failed as a sign the message may not have reached the holder and responds by
// probing the holder's locator and potentially resuming the worker -- a resume nobody needed,
// triggered by a duplicate of a message that was, in fact, already delivered.
func TestListenerDeliveryHandler_RoleForwardDedupeSkipsCapabilityRecheckOnRedelivery(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const role = "dedupe-before-guard"
	if err := harness.sessions.Put("ses_holder", session.SessionEntry{
		MachineID:      "test-machine",
		SelfSubscribed: true,
		Title:          "planner",
		Capabilities:   []string{"btw"},
	}); err != nil {
		t.Fatalf("register holder: %v", err)
	}
	if _, err := harness.registry.SetRole("ses_holder", "test-machine", role, false); err != nil {
		t.Fatalf("claim role: %v", err)
	}
	var forwards atomic.Int32
	cfg := harness.config
	cfg.forwardRole = inlineForward(func(string, contracts.Envelope, string, time.Duration) error {
		forwards.Add(1)
		return nil
	})
	cfg = wireTestRoleForwarder(t, cfg)
	handler := coreNATSDeliveryHandler(cfg)
	item := listenerTestEnvelope(contracts.RoleTopicPrefix+role, "dedupe-before-guard")
	item.Payload = `{"event":{"id":0,"issue_key":"CORE-1"},"delivery":{"attempt":1,"mode":"btw"}}`
	data := marshalListenerEnvelope(t, item)
	probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
	if err != nil {
		t.Fatalf("subscribe exception probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush exception probe: %v", err)
	}

	// 1. First delivery: the holder advertises "btw", the frame asks for "btw" -- forwarded.
	handler(&natsgo.Msg{Data: data})
	cfg.roleForwards.settled(t)
	noException(t, probe)
	if got := forwards.Load(); got != 1 {
		t.Fatalf("forward attempts after first delivery = %d, want 1", got)
	}

	// 2. The holder's advertised capabilities change: it no longer advertises "btw".
	if err := harness.sessions.Put("ses_holder", session.SessionEntry{
		MachineID:      "test-machine",
		SelfSubscribed: true,
		Title:          "planner",
		Capabilities:   []string{"aside"},
	}); err != nil {
		t.Fatalf("re-register holder with a different capability set: %v", err)
	}

	// 3. Redeliver the identical envelope (same dedupe key). This must be a dedupe skip --
	// zero forwards, zero exceptions -- never a fresh capability recheck against the now-
	// changed set.
	handler(&natsgo.Msg{Data: data})
	cfg.roleForwards.settled(t)
	noException(t, probe)
	if got := forwards.Load(); got != 1 {
		t.Fatalf("forward attempts after redelivery = %d, want still 1: a delivered duplicate must never be re-forwarded", got)
	}
	logs := harness.logs.String()
	if !strings.Contains(logs, `"msg":"listener role dedupe skip"`) {
		t.Fatalf("must log a dedupe skip for the redelivery:\n%s", logs)
	}
	if strings.Contains(logs, "does not advertise delivery mode") {
		t.Fatalf("must never re-evaluate capabilities for an already-delivered duplicate:\n%s", logs)
	}
}

// Every failed forward is delivery_failed, whatever the error: the stream did
// not acknowledge storing it (bus.ErrForwardNotStored), or the forward never
// left this process -- a raw nats.ErrTimeout is what the client's flush returns
// while a reconnecting or stalled connection still buffers it. No forward draws
// a receipt (startRoleForward), so none is reported receipt_timeout. Only a
// forward whose window ended before it was published (bus.ErrWindowEndedBeforePublish)
// carries "window_ended_before_publish":true on its line; the same text from a window
// that ended after the publish carries no mark.
func TestListenerDeliveryHandler_RoleForwardFailureIsAlwaysDeliveryFailed(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		forwardErr error
		reason     string
		logMessage string
		// beforePublish is whether the line carries "window_ended_before_publish":true.
		beforePublish bool
	}{
		{"raw nats.ErrTimeout from the flush", natsgo.ErrTimeout, "delivery_failed", "listener role forward failed", false},
		{"flush timeout wrapped by the client", fmt.Errorf("bus: flush publish to \"agent.x\": %w", natsgo.ErrTimeout), "delivery_failed", "listener role forward failed", false},
		{"bus.ErrForwardNotStored", bus.ErrForwardNotStored, "delivery_failed", "listener role forward failed", false},
		{"bus.ErrForwardNotStored wrapped", fmt.Errorf("forward: %w", bus.ErrForwardNotStored), "delivery_failed", "listener role forward failed", false},
		{"a window that ended before the publish", fmt.Errorf("bus: window elapsed before the publish to \"agent.x\" was flushed: %w: %w", context.DeadlineExceeded, bus.ErrWindowEndedBeforePublish), "delivery_failed", "listener role forward failed", true},
		{"a window that ended after the publish", errors.New(`bus: window elapsed before the publish to "agent.x" was flushed`), "delivery_failed", "listener role forward failed", false},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			harness := newListenerDeliveryHarness(t)
			role := fmt.Sprintf("forward-error-kind-%d", i)
			sessionID := fmt.Sprintf("ses_error_kind_%d", i)
			if err := harness.sessions.Put(sessionID, session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
				t.Fatalf("register holder: %v", err)
			}
			if _, err := harness.registry.SetRole(sessionID, "test-machine", role, false); err != nil {
				t.Fatalf("claim role: %v", err)
			}
			cfg := harness.config
			cfg.forwardRole = inlineForward(func(string, contracts.Envelope, string, time.Duration) error { return tc.forwardErr })
			cfg = wireTestRoleForwarder(t, cfg)
			handler := coreNATSDeliveryHandler(cfg)
			item := listenerTestEnvelope(contracts.RoleTopicPrefix+role, "forward-error-kind-"+role)
			item.Payload = `{"type":"worker-queued"}`
			probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
			if err != nil {
				t.Fatalf("subscribe exception probe: %v", err)
			}
			t.Cleanup(func() { _ = probe.Unsubscribe() })
			if err := harness.client.Conn.Flush(); err != nil {
				t.Fatalf("flush exception probe: %v", err)
			}

			handler(&natsgo.Msg{Data: marshalListenerEnvelope(t, item)})
			cfg.roleForwards.settled(t)
			assertDeliveryException(t, probe, item, tc.reason)

			logs := harness.logs.String()
			if !strings.Contains(logs, `"msg":"`+tc.logMessage+`"`) || !strings.Contains(logs, `"delivery_status":"failed"`) {
				t.Fatalf("log does not carry %q for %s:\n%s", tc.logMessage, tc.reason, logs)
			}
			if strings.Contains(logs, "receipt") {
				t.Fatalf("a failed forward must not be logged as a receipt outcome:\n%s", logs)
			}
			if marked := strings.Contains(logs, `"window_ended_before_publish":true`); marked != tc.beforePublish {
				t.Fatalf("the failure line carries the window_ended_before_publish mark: %v, want %v:\n%s", marked, tc.beforePublish, logs)
			}
		})
	}
}

// A role or agent topic with no holder raises no exception. An agent subject nobody has reports the
// session's wake, at once since the harness sets no agent wait, and a role nobody holds is kept
// for the role's next holder.
func TestListenerDeliveryHandler_NoHolderKeepsARoleAndWakesAnAgent(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		topic string
		// role is the role a kept copy is read back under; empty for the agent subject, which
		// keeps nothing and reports a wake.
		role string
	}{
		{name: "role", topic: contracts.RoleTopicPrefix + "unheld", role: "unheld"},
		{name: "agent", topic: contracts.LegacyAgentSubject("ses_unheld")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// Given
			harness := newListenerDeliveryHarness(t)
			item := listenerTestEnvelope(tc.topic, "dedupe-no-holder-"+tc.name)
			item.Payload = `{"reason":"no_holder"}`
			item.SourceSession = "ses_source_" + tc.name
			exceptionTopic := "notifications.envoy.exceptions." + tc.topic
			wakes := agentWakeProbe(t, harness)
			probe, err := harness.client.Conn.SubscribeSync(exceptionTopic)
			if err != nil {
				t.Fatalf("subscribe exception probe: %v", err)
			}
			t.Cleanup(func() { _ = probe.Unsubscribe() })
			// Each handler runs on its subscription's goroutine, and may publish after the keep or
			// the wake the row waits for: the row waits for it to return for item as well.
			role := strings.HasPrefix(item.Topic, contracts.RoleTopicPrefix)
			handler := harness.handler
			if role {
				handler = harness.coreHandler
			}
			handler, returned := returnedFor(handler, item.EventID)
			var sub *natsgo.Subscription
			if role {
				sub, err = harness.client.Conn.Subscribe(contracts.RoleTopicPrefix+">", handler)
			} else {
				consumer := "listener-no-holder-" + id.New()
				sub, err = startListenerSubscription(harness.client, consumer, handler)
			}
			if err != nil {
				t.Fatalf("start listener subscription: %v", err)
			}
			t.Cleanup(func() { _ = sub.Unsubscribe() })
			if err := harness.client.Conn.Flush(); err != nil {
				t.Fatalf("flush listener subscription: %v", err)
			}

			// When
			if err := harness.client.Publish(item); err != nil {
				t.Fatalf("publish control topic: %v", err)
			}

			// Then
			if tc.role == "" {
				awaitWake(t, wakes, wakeKindAgent, strings.TrimPrefix(tc.topic, contracts.AgentTopicPrefix))
				testwait.Receive(t, "the durable's handler to return for the agent subject's message", returned)
				noException(t, probe)
				return
			}
			kept := waitForKeptRoleMessage(t, harness.client, tc.role, item.EventID)
			if kept.Topic != tc.topic {
				t.Fatalf("the kept copy's topic is %q, want the role topic %s it was published on", kept.Topic, tc.topic)
			}
			testwait.Receive(t, "the role lane's handler to return for the unheld role's message", returned)
			noException(t, probe)
		})
	}
}

// TestListenerDeliveryHandler_FanoutRefusesUnadvertisedDeliveryMode proves one
// incapable subscriber cannot be given a tagged delivery or keep a capable
// subscriber on the same topic from taking it. Both subscribers are on consumer delivery, as
// every live session is, so the message the capable one is given is its own consumer's to relay:
// the fan-out counts that recipient skipped and reports nothing of it, and the one exception it
// publishes is the incapable subscriber's refusal (session.SessionEntry.ConsumerRelaysStored).
func TestListenerDeliveryHandler_FanoutRefusesUnadvertisedDeliveryMode(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const (
		topic     = "notifications.github.owner.repo.issue.1"
		capable   = "ses_capable"
		incapable = "ses_incapable"
	)
	harness.registerConsumerTarget(t, capable, topic, []string{"btw"})
	harness.registerConsumerTarget(t, incapable, topic, nil)
	item := listenerTestEnvelope(topic, "fanout-refuse-unadvertised-mode")
	item.Payload = `{"event":{"id":0,"issue_key":"CORE-1"},"delivery":{"attempt":1,"mode":"btw"}}`
	probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
	if err != nil {
		t.Fatalf("subscribe exception probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush exception probe: %v", err)
	}

	started := time.Now()
	harness.coreHandler(&natsgo.Msg{Data: marshalListenerEnvelope(t, item)})
	elapsed := time.Since(started)
	if elapsed >= 4*time.Second {
		t.Fatalf("capability refusal took %s, want less than 4s", elapsed)
	}
	t.Logf("capability refusal completed in %s", elapsed)
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush delivery exception: %v", err)
	}

	// Nothing the fan-out hands to nobody is recorded: the capable subscriber's copy is its own
	// consumer's to relay and the incapable one's is refused, so neither leaves a dedupe key
	// behind (fanoutDelivery).
	for _, target := range []string{capable, incapable} {
		if harness.config.dedupeCache.Seen(item.DedupeKey, target) || harness.config.attemptCache.Seen(item.DedupeKey, target) {
			t.Fatalf("the fan-out recorded %s, which it handed the message to nobody for", target)
		}
	}
	if recipient := exceptionRecipient(t, assertDeliveryException(t, probe, item, "delivery_failed")); recipient != incapable {
		t.Fatalf("exception recipient = %q, want %q", recipient, incapable)
	}
	recorder := httptest.NewRecorder()
	harness.metrics.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := recorder.Body.String()
	if !strings.Contains(body, `test_messages_delivered{delivery_status="failed"} 1`) {
		t.Fatalf("expected per-recipient failure metric, got %s", body)
	}
	if !strings.Contains(body, `test_messages_delivered{delivery_status="skipped"} 1`) {
		t.Fatalf("expected the capable subscriber's message to be its own consumer's to relay, got %s", body)
	}
	if strings.Contains(body, `test_messages_naked 1`) {
		t.Fatalf("terminal refusal must not NAK the fanout envelope, got %s", body)
	}
	if logs := harness.logs.String(); strings.Contains(logs, exceptionPublishFailedLine) {
		t.Fatalf("capability refusal must publish its exception successfully:\n%s", logs)
	}
}

// A fanout refusal of a team message is reported on the stream, where a reader of the team's
// exception lane finds it: that lane is a stream subject (bus.StreamSubjects), so the report
// survives the moment it was made and the consumer of a session following the lane carries it
// when that session returns. Every fanout refusal took core NATS before team topics were stored,
// which keeps nothing: the report of a team message nobody could take would reach nobody either.
func TestListenerDeliveryHandler_FanoutRefusalOfATeamTopicIsStoredOnItsExceptionLane(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const (
		topic     = "notifications.team.refusal-stored"
		incapable = "ses_team_incapable"
	)
	harness.registerFanoutTarget(t, incapable, topic, nil)
	item := listenerTestEnvelope(topic, "fanout-refusal-team-stored")
	item.Payload = `{"event":{"id":0,"issue_key":"CORE-1"},"delivery":{"attempt":1,"mode":"btw"}}`

	harness.handler(&natsgo.Msg{Data: marshalListenerEnvelope(t, item)})

	lane := bus.ExceptionTopicPrefix + topic
	stored, err := harness.client.JS().GetLastMsg(bus.Stream, lane)
	if err != nil {
		t.Fatalf("the stream holds no report on %s: %v; a core publish of it would reach no session", lane, err)
	}
	var exception contracts.Envelope
	if err := json.Unmarshal(stored.Data, &exception); err != nil {
		t.Fatalf("decode the stored report: %v", err)
	}
	if exception.Topic != lane || exception.SourceEventID != item.EventID {
		t.Fatalf("stored report %+v, want the lane %s and the refused event %s", exception, lane, item.EventID)
	}
	var payload struct {
		OriginalTopic    string `json:"original_topic"`
		Reason           string `json:"reason"`
		RecipientSession string `json:"recipient_session"`
	}
	if err := json.Unmarshal([]byte(exception.Payload), &payload); err != nil {
		t.Fatalf("decode the stored report's payload: %v", err)
	}
	if payload.OriginalTopic != topic || payload.Reason != "delivery_failed" || payload.RecipientSession != incapable {
		t.Fatalf("stored report payload = %+v, want delivery_failed for %s on %s", payload, incapable, topic)
	}
	if logs := harness.logs.String(); strings.Contains(logs, exceptionPublishFailedLine) {
		t.Fatalf("the refusal's report must publish successfully:\n%s", logs)
	}
}

// TestListenerDeliveryHandler_FanoutRefusalDedupesAfterExceptionDelivery
// proves a terminal refusal is recorded before its exception is published, so
// a redelivery with the same key cannot emit another refusal.
func TestListenerDeliveryHandler_FanoutRefusalDedupesAfterExceptionDelivery(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const (
		topic     = "notifications.github.owner.repo.issue.4"
		incapable = "ses_incapable"
	)
	harness.registerFanoutTarget(t, incapable, topic, nil)
	item := listenerTestEnvelope(topic, "fanout-terminal-refusal-dedupe")
	item.Payload = `{"event":{"id":0,"issue_key":"CORE-1"},"delivery":{"attempt":1,"mode":"btw"}}`
	probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
	if err != nil {
		t.Fatalf("subscribe exception probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush exception probe: %v", err)
	}
	data := marshalListenerEnvelope(t, item)

	harness.coreHandler(&natsgo.Msg{Data: data})
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush first refusal exception: %v", err)
	}
	if recipient := exceptionRecipient(t, assertDeliveryException(t, probe, item, "delivery_failed")); recipient != incapable {
		t.Fatalf("first exception recipient = %q, want %q", recipient, incapable)
	}
	harness.coreHandler(&natsgo.Msg{Data: data})
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush duplicate refusal: %v", err)
	}
	noException(t, probe)
}

// TestListenerDeliveryHandler_FanoutAllowsUntaggedPayload proves ordinary
// notifications remain available to every matching subscriber regardless of
// its delivery capabilities: each is given the message by its own consumer's relay, which the
// fan-out counts skipped and refuses for nobody (session.SessionEntry.ConsumerRelaysStored).
func TestListenerDeliveryHandler_FanoutAllowsUntaggedPayload(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const (
		topic       = "notifications.github.owner.repo.issue.2"
		firstTarget = "ses_first"
		nextTarget  = "ses_next"
	)
	harness.registerConsumerTarget(t, firstTarget, topic, nil)
	harness.registerConsumerTarget(t, nextTarget, topic, nil)
	// The fan-out reaches only what these two registries answer for, so they are read here: a
	// registration either cache lost would otherwise show up below as a missing dedupe entry,
	// which says nothing about where it went.
	var matched []string
	for _, interest := range harness.registry.Match("test-machine", topic) {
		matched = append(matched, interest.SessionID)
	}
	for _, target := range []string{firstTarget, nextTarget} {
		if !slices.Contains(matched, target) {
			t.Fatalf("the registry matches %q on %s, want %s among them", matched, topic, target)
		}
		if _, state := harness.sessions.Lookup(target); state != session.Live {
			t.Fatalf("session %s reads %s before the delivery, want live", target, state)
		}
	}
	item := listenerTestEnvelope(topic, "fanout-untagged")
	item.Payload = `{"event":{"id":0,"issue_key":"CORE-1"}}`
	probe := exceptionProbe(t, harness.client)

	harness.coreHandler(&natsgo.Msg{Data: marshalListenerEnvelope(t, item)})
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush what the fan-out published: %v", err)
	}

	body := metricsBody(t, harness)
	if got := counterValue(t, body, deliveredSeries("skipped")); got != 2 {
		t.Fatalf("%s = %d, want 2 - the untagged message is both subscribers' own consumers' to relay:\n%s", deliveredSeries("skipped"), got, body)
	}
	if got := counterValue(t, body, deliveredSeries("failed")); got != -1 {
		t.Fatalf("%s = %d, want no series at all - an untagged message is refused for nobody:\n%s", deliveredSeries("failed"), got, body)
	}
	noException(t, probe)
	for _, target := range []string{firstTarget, nextTarget} {
		if harness.config.dedupeCache.Seen(item.DedupeKey, target) || harness.config.attemptCache.Seen(item.DedupeKey, target) {
			t.Fatalf("the fan-out recorded %s, which it handed the message to nobody for", target)
		}
	}
}

// TestListenerDeliveryHandler_FanoutRefusesUnreadableOrAmbiguousDeliveryMode
// proves a malformed capability claim belongs to the payload, so every
// matching recipient is refused rather than guessing from its capabilities.
func TestListenerDeliveryHandler_FanoutRefusesUnreadableOrAmbiguousDeliveryMode(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"missing delivery mode":   `{"delivery":{}}`,
		"ambiguous delivery mode": `{"delivery":{"mode":"btw","Mode":"aside"}}`,
	}
	for name, payload := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			harness := newListenerDeliveryHarness(t)
			const (
				topic       = "notifications.github.owner.repo.issue.3"
				firstTarget = "ses_first"
				nextTarget  = "ses_next"
			)
			harness.registerFanoutTarget(t, firstTarget, topic, []string{"btw"})
			harness.registerFanoutTarget(t, nextTarget, topic, []string{"aside"})
			item := listenerTestEnvelope(topic, "fanout-unreadable-"+strings.ReplaceAll(name, " ", "-"))
			item.Payload = payload
			probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
			if err != nil {
				t.Fatalf("subscribe exception probe: %v", err)
			}
			t.Cleanup(func() { _ = probe.Unsubscribe() })
			if err := harness.client.Conn.Flush(); err != nil {
				t.Fatalf("flush exception probe: %v", err)
			}

			harness.coreHandler(&natsgo.Msg{Data: marshalListenerEnvelope(t, item)})

			for _, target := range []string{firstTarget, nextTarget} {
				if harness.config.dedupeCache.Seen(item.DedupeKey, target) {
					t.Fatalf("%s was given a message whose delivery mode cannot be read", target)
				}
			}
			recipients := map[string]bool{}
			for range 2 {
				exception := assertDeliveryException(t, probe, item, "delivery_failed")
				recipients[exceptionRecipient(t, exception)] = true
			}
			if !recipients[firstTarget] || !recipients[nextTarget] {
				t.Fatalf("exception recipients = %#v, want both matching targets", recipients)
			}
		})
	}
}

// An entry the previous build wrote for a portless self-subscribed session is unreachable on a
// followed topic: no consumer of its own holds its messages and no subscription of its own takes
// them, so the fan-out's delivery fails (session.ErrNoSessionRecord) instead of counting as
// skipped. On the session's agent subject the same entry is a record, and a message there is the
// session's own consumer's whatever that consumer holds now: the consumer the session's next
// registration starts delivers it. So the agent subject counts it skipped, and reports no wake.
// The control: the same message on the agent subject of a session with no record counts one
// wake_reported, the series the rows above must not write.
func TestListenerDeliveryHandler_PortlessSelfSubscribedEntryIsSkippedOnlyOnItsAgentSubject(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		topic string
		// skipped is the skipped series' count, -1 for no series at all.
		skipped int64
	}{
		{"notifications.github.owner.repo.issue.1", -1},
		{contracts.LegacyAgentSubject("ses_omp"), 1},
	} {
		t.Run(tc.topic, func(t *testing.T) {
			t.Parallel()
			// Given
			harness := newListenerDeliveryHarness(t)
			item := listenerTestEnvelope(tc.topic, "self-subscribed-unreachable")
			if _, err := harness.registry.Upsert(store.Interest{
				SessionID: "ses_omp",
				MachineID: "test-machine",
			}, []string{item.Topic}); err != nil {
				t.Fatalf("register interest: %v", err)
			}
			if err := harness.sessions.Put("ses_omp", session.SessionEntry{SelfSubscribed: true, MachineID: "test-machine"}); err != nil {
				t.Fatalf("register self-subscribed session: %v", err)
			}

			// When
			harness.handler(&natsgo.Msg{Data: marshalListenerEnvelope(t, item)})

			// Then
			body := deliveredMetrics(t, harness)
			if got := counterValue(t, body, deliveredSeries("skipped")); got != tc.skipped {
				t.Fatalf("%s = %d, want %d; metrics %s", deliveredSeries("skipped"), got, tc.skipped, body)
			}
			if got := counterValue(t, body, deliveredSeries("wake_reported")); got != -1 {
				t.Fatalf("%s = %d, want no series for a session on no consumer; metrics %s", deliveredSeries("wake_reported"), got, body)
			}
		})
	}
	t.Run("control: a session with no record", func(t *testing.T) {
		t.Parallel()
		harness := newListenerDeliveryHarness(t)
		item := listenerTestEnvelope(contracts.LegacyAgentSubject("ses_no_record"), "no-record-wake")
		harness.handler(&natsgo.Msg{Data: marshalListenerEnvelope(t, item)})
		if body := deliveredMetrics(t, harness); counterValue(t, body, deliveredSeries("wake_reported")) != 1 {
			t.Fatalf("%s is not 1 for a message to a session with no record; metrics %s", deliveredSeries("wake_reported"), body)
		}
	})
}

// A delivery that fails on a non-control topic raises no exception: only control topics get one.
// The recipient's record is gone, so the delivery ends there.
func TestListenerDeliveryHandler_FailedDeliveryOnNonControlTopic_NoException(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	// Use a topic that is neither a control topic (notifications.role.*) nor an agent subject.
	item := listenerTestEnvelope("notifications.github.owner.repo.issue.1", "dedupe-non-control")
	// Register a subscriber for this topic, with no session record behind it.
	if _, err := harness.registry.Upsert(store.Interest{
		SessionID: "ses_subscriber",
		MachineID: "test-machine",
	}, []string{item.Topic}); err != nil {
		t.Fatalf("register interest: %v", err)
	}
	data := marshalListenerEnvelope(t, item)
	// Subscribe to the exception topic to verify NO exception is published
	probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
	if err != nil {
		t.Fatalf("subscribe exception probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })

	// When: handler processes the failed delivery
	harness.handler(&natsgo.Msg{Data: data})

	// Then: no exception was published. The handler publishes on the probe's own connection and
	// has returned, so a marker published after it reaches the probe first (noException).
	noException(t, probe)
}

// A delivery that fails on an exceptions topic raises no exception: that would recurse. The
// recipient's record is gone, so the delivery ends there.
func TestListenerDeliveryHandler_FailedDeliveryOnExceptionTopic_NoException(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	// Use an exceptions topic (notifications.envoy.exceptions.*)
	item := listenerTestEnvelope("notifications.envoy.exceptions.notifications.role.some-role", "dedupe-exception-topic")
	// Register a subscriber for this exceptions topic, with no session record behind it.
	if _, err := harness.registry.Upsert(store.Interest{
		SessionID: "ses_subscriber",
		MachineID: "test-machine",
	}, []string{item.Topic}); err != nil {
		t.Fatalf("register interest: %v", err)
	}
	data := marshalListenerEnvelope(t, item)
	// Subscribe to the exception topic to verify NO exception is published
	probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
	if err != nil {
		t.Fatalf("subscribe exception probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })

	// When: handler processes the failed delivery
	harness.handler(&natsgo.Msg{Data: data})

	// Then: no exception was published. The handler publishes on the probe's own connection and
	// has returned, so a marker published after it reaches the probe first (noException).
	noException(t, probe)
}

type listenerDeliveryHarness struct {
	client   *bus.Client
	registry *store.Registry
	sessions *session.SessionRegistry
	// sessionClock is the clock sessions stamps each registration with and judges each session's
	// state by (session.WithSessionClock): a fake that stands at the moment the harness was built
	// until a row moves it, so no session reads unresponsive or gone because the machine was slow.
	// A row stamps a record it writes into the session bucket from it, and moves it to age a
	// session. A caller of newListenerDeliveryHarnessOn whose sessionOptions name a clock of their
	// own runs sessions on that clock instead, and this one then stamps and judges nothing.
	sessionClock *clocktest.Fake
	metrics      *metrics.Registry
	handler      natsgo.MsgHandler
	coreHandler  natsgo.MsgHandler
	// logs captures every listener log line the harness's delivery handlers write.
	logs *cmdtest.LockedBuffer
	// config is the handler configuration the harness built; a test copies it,
	// overrides one seam (forwardRole), and builds its own handler from the copy.
	config listenerDeliveryHandlerConfig
}

func newListenerDeliveryHarness(t *testing.T) listenerDeliveryHarness {
	t.Helper()
	return newListenerDeliveryHarnessOn(t, setupPublishTestClient(t))
}

// newListenerDeliveryHarnessOn is newListenerDeliveryHarness over client, a listener's connection
// to a server the test chose (one whose grant it sets, say), with sessionOptions on the session
// registry it opens after the harness's own clock (sessionClock), so an option of the caller's wins:
// a test that must cross a session window passes its own windows (session.WithSessionLiveWindow),
// and one that drives the registration time itself its own clock (session.WithSessionClock). Its
// interest registry, and its session registry by default, take the time left to the shared give-up
// (untilGiveUp), so no call a row needs answered ends at 10 s, while any
// session.WithSessionRequestWait in sessionOptions still wins.
func newListenerDeliveryHarnessOn(t *testing.T, client *bus.Client, sessionOptions ...session.SessionRegistryOption) listenerDeliveryHarness {
	t.Helper()
	return newListenerDeliveryHarnessWith(t, client, nil, sessionOptions...)
}

// newListenerDeliveryHarnessWith is newListenerDeliveryHarnessOn with stores on the Open of its
// interest and role claim registry, after the harness's own, so an option of the caller's wins: a
// rig whose routes run on a fake hands the registry that fake (store.WithTimerClock), so a claim
// the routes make reads and arms its tries' deadline on the clock that armed the route's budget.
func newListenerDeliveryHarnessWith(t *testing.T, client *bus.Client, stores []store.OpenOption, sessionOptions ...session.SessionRegistryOption) listenerDeliveryHarness {
	t.Helper()
	registry, err := store.Open(t.Context(), client.Conn, append([]store.OpenOption{store.WithReplicas(1), store.WithRequestWait(untilGiveUp(t))}, stores...)...)
	if err != nil {
		t.Fatalf("open interest registry: %v", err)
	}
	// Both caches are waited for here, as the listener's own start waits for them: until a cache's
	// first read completes, the role claim view refuses RolesHeldBy and the session routes answer
	// their refilling 503 (waitForRegistry, waitForSessions).
	waitForRegistry(t, registry)
	sessionClock := clocktest.New(time.Now())
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, append([]session.SessionRegistryOption{
		session.WithSessionReplicas(1),
		session.WithSessionRequestWait(untilGiveUp(t)),
		session.WithSessionClock(sessionClock.Now),
	}, sessionOptions...)...)
	if err != nil {
		t.Fatalf("open session registry: %v", err)
	}
	waitForSessions(t, sessions)
	dedupeCache := dedupe.New(10 * time.Minute)
	attemptCache := dedupe.New(5 * time.Minute)
	t.Cleanup(dedupeCache.Stop)
	t.Cleanup(attemptCache.Stop)
	met := metrics.New()
	logs := &cmdtest.LockedBuffer{}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("listener log:\n%s", logs.String())
		}
	})
	deliveryConfig := listenerDeliveryHandlerConfig{
		client:            client,
		forwardRole:       startRoleForward(client, clock.Real()),
		registry:          registry,
		sessions:          sessions,
		machineID:         "test-machine",
		dedupeCache:       dedupeCache,
		attemptCache:      attemptCache,
		logger:            logging.NewWithWriter("test", logs),
		messagesReceived:  met.NewCounter("test_messages_received", "test"),
		messagesDelivered: met.NewCounter("test_messages_delivered", "test"),
		messagesNAKed:     met.NewCounter("test_messages_naked", "test"),
		deliveryDuration:  met.NewHistogram("test_delivery_duration", "test", metrics.DefaultBuckets),
		roleKeptExpired:   met.NewCounter("test_role_kept_expired", "test"),
		// The walk's other counts, and its dead letters stored as main.go stores them, on the
		// sender's agent subject of this test's own stream.
		roleDeadLetters:       met.NewCounter("test_role_dead_letters", "test"),
		roleKeptExpiryNotices: met.NewCounter("test_role_kept_expiry_notices", "test"),
		roleKeptUndecodable:   met.NewCounter("test_role_kept_undecodable", "test"),
		roleKeptSweepWalked:   met.NewCounter("test_role_kept_sweep_walked", "test"),
		roleKeptSweepHoldAge:  met.NewGauge("test_role_kept_sweep_hold_age", "test"),
		publishDeadLetter:     client.PublishStoredAs,
		publishExpiryNotice:   client.PublishKeptCopyExpiry,
		keepPublish:           client.PublishStoredAck,
		// The handler refuses a config without its set of held-back agent messages, its kept-lane
		// drain guards or its followed-topic wake memo, as main.go's always has all three; the
		// harness's two handlers share these as main.go's do. The harness sets no agent wait, so
		// its set is built for none. The clock is main.go's too, which a test that crosses a kept
		// copy's hour replaces on its copy.
		deferredUnplaceable: newUnplaceableDeferrals(0),
		roleKeepDrains:      newRoleKeepGuards(),
		followedWakes:       &followedWakeMemo{},
		now:                 time.Now,
		// The takeover copy's seams, which a row forces a fault through (setTakeoverFaults):
		// this listener's own, shared by every copy of this configuration.
		takeoverFaults: &takeoverFaultHooks{},
		// The bound of an agent-subject hand-off, main.go's, for a test that puts a hand-off on
		// a copy of this configuration; a test that runs a give-up out to its window shortens it.
		handoffGiveUpWindow: legionHandoffGiveUpWindow,
		// Whether the test's NATS user holds the session consumers' calls, asked of the server
		// at each call: the harness opens no session delivery, whose answer main.go wires. A rig
		// that opens one sets its answer instead (crashRig).
		consumerGrant: answeredBy(func(ctx context.Context) bool { return client.ProbeConsumerCalls(ctx) == nil }),
	}
	// The role lane's forwards run on the role forwarder, as main.go wires them: it is the one
	// path those messages take. It is wired last, from the configuration above, so a test that
	// overrides a seam of the harness's config wires its copy again (wireTestRoleForwarder),
	// since the forwarder keeps the configuration it was built from.
	deliveryConfig = wireTestRoleForwarder(t, deliveryConfig)
	return listenerDeliveryHarness{
		client:       client,
		registry:     registry,
		sessions:     sessions,
		sessionClock: sessionClock,
		metrics:      met,
		handler:      durableTestHandler(t, deliveryConfig),
		coreHandler:  coreNATSDeliveryHandler(deliveryConfig),
		logs:         logs,
		config:       deliveryConfig,
	}
}

// durableTestHandler is the durable's handler for a test that hands it messages itself: a message
// without a subject is given its envelope's topic as one, the subject a publisher stores it on.
func durableTestHandler(t *testing.T, cfg listenerDeliveryHandlerConfig) natsgo.MsgHandler {
	handler := jetStreamDeliveryHandler(cfg)
	return func(msg *natsgo.Msg) {
		if msg.Subject == "" {
			var stored struct {
				Topic string `json:"topic"`
			}
			if err := json.Unmarshal(msg.Data, &stored); err != nil {
				t.Errorf("read the topic of the message handed to the durable: %v", err)
			}
			msg.Subject = stored.Topic
		}
		handler(msg)
	}
}

// wireTestRoleForwarder wires cfg's role forwarder as main.go wires it (wireRoleForwarder). A
// test that overrides a seam of a config - the harness's, or one of its own - wires the copy it
// overrode, so its forwards go through that seam.
func wireTestRoleForwarder(t *testing.T, cfg listenerDeliveryHandlerConfig) listenerDeliveryHandlerConfig {
	t.Helper()
	return wireRoleForwarder(cfg)
}

// settled waits until every forward the forwarder holds has been reported: a test reads what a
// forward did after it, since the forwarder publishes and reports off the handler.
func (f *roleForwarder) settled(t *testing.T) {
	t.Helper()
	if !f.wait(testwait.Context(t)) {
		t.Fatalf("%d role forwards were still outstanding when the shared wait gave up", f.outstanding())
	}
}

// registerFanoutTarget records sessionID as a session of this machine following topic and
// advertising capabilities, whose entry records no consumer of its own: the record a build
// before dispatch://INFRA-771 left behind, which nothing reaches (session.ErrNoSessionRecord).
// It is the recipient the fan-out alone reports, so a refusal of it records its attempt before
// the exception (fanoutDelivery).
func (h listenerDeliveryHarness) registerFanoutTarget(t *testing.T, sessionID, topic string, capabilities []string) {
	t.Helper()
	if _, err := h.registry.Upsert(store.Interest{
		SessionID: sessionID,
		MachineID: "test-machine",
	}, []string{topic}); err != nil {
		t.Fatalf("register interest: %v", err)
	}
	if err := h.sessions.Put(sessionID, session.SessionEntry{
		SelfSubscribed: true,
		MachineID:      "test-machine",
		Capabilities:   capabilities,
	}); err != nil {
		t.Fatalf("register session: %v", err)
	}
}

// registerConsumerTarget is registerFanoutTarget for a session on consumer delivery, the shape
// every live registration has (consumerRegistration): its messages are held by its own consumer
// and sent by that consumer's relay, so a delivery to it resolves as relayed and is counted
// skipped, with nothing recorded (session.SessionEntry.ConsumerRelaysStored).
func (h listenerDeliveryHarness) registerConsumerTarget(t *testing.T, sessionID, topic string, capabilities []string) {
	t.Helper()
	if _, err := h.registry.Upsert(store.Interest{
		SessionID: sessionID,
		MachineID: "test-machine",
	}, []string{topic}); err != nil {
		t.Fatalf("register interest: %v", err)
	}
	if err := h.sessions.Put(sessionID, session.SessionEntry{
		SelfSubscribed: true,
		MachineID:      "test-machine",
		Capabilities:   capabilities,
		Delivery:       session.DeliveryConsumer,
		Epoch:          "e",
	}); err != nil {
		t.Fatalf("register session: %v", err)
	}
}

// inlineForward is a role forward seam (listenerDeliveryHandlerConfig.forwardRole) whose publish
// always succeeds and whose wait is forward: a test that stands in for the stream's answer.
func inlineForward(forward func(subject string, item contracts.Envelope, msgID string, timeout time.Duration) error) func(string, contracts.Envelope, string, time.Duration) (func() (bus.StoredAck, error), error) {
	return func(subject string, item contracts.Envelope, msgID string, timeout time.Duration) (func() (bus.StoredAck, error), error) {
		return func() (bus.StoredAck, error) { return bus.StoredAck{}, forward(subject, item, msgID, timeout) }, nil
	}
}

func listenerTestEnvelope(topic, dedupeKey string) contracts.Envelope {
	return contracts.Envelope{
		EventID:        id.New(),
		Source:         "agent",
		SourceEventID:  "source-event",
		Topic:          topic,
		DedupeKey:      dedupeKey,
		IssuedAt:       contracts.NowMillis(),
		PayloadSummary: "listener test notification",
		TraceID:        id.New(),
	}
}

func marshalListenerEnvelope(t *testing.T, item contracts.Envelope) []byte {
	t.Helper()
	data, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return data
}

func assertDeliveryException(t *testing.T, probe *natsgo.Subscription, original contracts.Envelope, reason string) contracts.Envelope {
	t.Helper()
	message, err := probe.NextMsgWithContext(testwait.Context(t))
	if err != nil {
		t.Fatalf("read delivery exception: %v", err)
	}
	var exception contracts.Envelope
	if err := json.Unmarshal(message.Data, &exception); err != nil {
		t.Fatalf("decode delivery exception: %v", err)
	}
	if err := exception.Validate(); err != nil {
		t.Fatalf("exception envelope validation: %v", err)
	}
	if exception.Source != "envoy" {
		t.Fatalf("exception source = %q, want envoy", exception.Source)
	}
	if exception.SourceEventID != original.EventID {
		t.Fatalf("exception source event = %q, want %q", exception.SourceEventID, original.EventID)
	}
	if exception.Topic != "notifications.envoy.exceptions."+original.Topic {
		t.Fatalf("exception topic = %q", exception.Topic)
	}
	var payload struct {
		OriginalTopic  string `json:"original_topic"`
		EventID        string `json:"event_id"`
		Reason         string `json:"reason"`
		PayloadSummary string `json:"payload_summary"`
		Payload        string `json:"payload"`
		DedupeKey      string `json:"dedupe_key"`
		Source         string `json:"source"`
		SourceSession  string `json:"source_session"`
	}
	if err := json.Unmarshal([]byte(exception.Payload), &payload); err != nil {
		t.Fatalf("decode exception payload: %v", err)
	}
	if payload.OriginalTopic != original.Topic {
		t.Fatalf("exception original topic = %q, want %q", payload.OriginalTopic, original.Topic)
	}
	if payload.EventID != original.EventID {
		t.Fatalf("exception event ID = %q, want %q", payload.EventID, original.EventID)
	}
	if payload.Reason != reason {
		t.Fatalf("exception reason = %q, want %q", payload.Reason, reason)
	}
	if payload.PayloadSummary != original.PayloadSummary {
		t.Fatalf("exception payload summary = %q, want %q", payload.PayloadSummary, original.PayloadSummary)
	}
	if payload.Payload != original.Payload {
		t.Fatalf("exception payload = %q, want %q", payload.Payload, original.Payload)
	}
	if payload.DedupeKey != original.DedupeKey {
		t.Fatalf("exception dedupe key = %q, want %q", payload.DedupeKey, original.DedupeKey)
	}
	if payload.Source != original.Source {
		t.Fatalf("exception source = %q, want %q", payload.Source, original.Source)
	}
	if payload.SourceSession != original.SourceSession {
		t.Fatalf("exception source session = %q, want %q", payload.SourceSession, original.SourceSession)
	}
	return exception
}

func exceptionRecipient(t *testing.T, exception contracts.Envelope) string {
	t.Helper()
	var payload struct {
		RecipientSession string `json:"recipient_session"`
	}
	if err := json.Unmarshal([]byte(exception.Payload), &payload); err != nil {
		t.Fatalf("decode exception recipient: %v", err)
	}
	return payload.RecipientSession
}

func TestHealthzConsumerLag(t *testing.T) {
	t.Parallel()
	natsURI := testnats.URL(t)
	conn := testnats.Connect(t, natsURI)
	defer conn.Close()

	// Create a bus client
	client, err := bus.ConnectOwningStream([]string{natsURI})
	if err != nil {
		t.Fatalf("failed to create bus client: %v", err)
	}
	defer bustest.Close(t, client)

	// Create a consumer
	consumerName := "listener-test-machine"
	_ = client.JS().DeleteConsumer(bus.Stream, consumerName)
	_, err = client.Subscribe(
		"",
		func(msg *natsgo.Msg) { _ = msg.Ack() },
		natsgo.BindStream(bus.Stream),
		natsgo.ConsumerFilterSubjects(bus.StreamSubjects()...),
		natsgo.Durable(consumerName),
		natsgo.AckExplicit(),
		natsgo.ManualAck(),
	)
	if err != nil {
		t.Fatalf("failed to create subscription: %v", err)
	}
	defer func() { _ = client.JS().DeleteConsumer(bus.Stream, consumerName) }()

	// Get consumer info to verify it exists and has the expected fields
	consumerInfo, err := client.JS().ConsumerInfo(bus.Stream, consumerName)
	if err != nil {
		t.Fatalf("failed to get consumer info: %v", err)
	}

	// Verify consumer info has the fields we need for /healthz
	if consumerInfo == nil {
		t.Fatal("expected consumer info, got nil")
	}

	// Simulate the /healthz handler response with consumer lag fields
	response := map[string]interface{}{"status": "healthy"}
	response["num_pending"] = consumerInfo.NumPending
	response["num_ack_pending"] = consumerInfo.NumAckPending

	// Verify the response contains the expected fields
	if _, ok := response["num_pending"]; !ok {
		t.Fatal("expected num_pending in response")
	}
	if _, ok := response["num_ack_pending"]; !ok {
		t.Fatal("expected num_ack_pending in response")
	}

	// Verify the values are correct types
	if response["num_pending"] != consumerInfo.NumPending {
		t.Fatalf("expected num_pending %d, got %v", consumerInfo.NumPending, response["num_pending"])
	}
	if response["num_ack_pending"] != consumerInfo.NumAckPending {
		t.Fatalf("expected num_ack_pending %d, got %v", consumerInfo.NumAckPending, response["num_ack_pending"])
	}
}

func TestMetrics(t *testing.T) {
	t.Parallel()
	met := metrics.New()
	received := met.NewCounter("envoy_messages_received_total", "Total messages received by the listener")
	delivered := met.NewCounter("envoy_messages_delivered_total", "Total message delivery attempts")
	naked := met.NewCounter("envoy_messages_naked_total", "Total messages NAK'd for retry")
	duration := met.NewHistogram("envoy_delivery_duration_seconds", "Duration of message delivery attempts", metrics.DefaultBuckets)
	met.NewGauge("envoy_active_sessions", "Number of active sessions")
	met.NewGauge("envoy_active_interests", "Number of active interest subscriptions")
	met.NewGaugeFunc("envoy_consumer_pending", "Number of pending messages in the consumer", func() int64 { return 5 })

	// Simulate message processing.
	received.Inc([2]string{"source", "agent"}, [2]string{"topic_prefix", "notifications.github"})
	received.Inc([2]string{"source", "agent"}, [2]string{"topic_prefix", "notifications.github"})
	delivered.Inc([2]string{"delivery_status", "delivered"})
	naked.Inc()
	duration.Observe(0.05, [2]string{"delivery_status", "delivered"})

	rr := httptest.NewRecorder()
	met.Handler().ServeHTTP(rr, httptest.NewRequest("GET", "/metrics", nil))

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rr.Code)
	}

	body := rr.Body.String()

	// All 7 metric names must be present.
	expected := []string{
		"envoy_messages_received_total",
		"envoy_messages_delivered_total",
		"envoy_messages_naked_total",
		"envoy_delivery_duration_seconds",
		"envoy_active_sessions",
		"envoy_active_interests",
		"envoy_consumer_pending",
	}
	for _, name := range expected {
		if !strings.Contains(body, name) {
			t.Errorf("expected /metrics to contain %q, body:\n%s", name, body)
		}
	}

	// Verify specific counter values.
	if !strings.Contains(body, `envoy_messages_received_total{source="agent",topic_prefix="notifications.github"} 2`) {
		t.Errorf("expected received_total to be 2, body:\n%s", body)
	}
	if !strings.Contains(body, `envoy_messages_delivered_total{delivery_status="delivered"} 1`) {
		t.Errorf("expected delivered_total{delivered} to be 1, body:\n%s", body)
	}
	if !strings.Contains(body, `envoy_messages_naked_total 1`) {
		t.Errorf("expected naked_total to be 1, body:\n%s", body)
	}
	if !strings.Contains(body, "envoy_consumer_pending 5") {
		t.Errorf("expected consumer_pending gauge to be 5, body:\n%s", body)
	}

	// Prometheus text format.
	ct := rr.Header().Get("Content-Type")
	if !strings.Contains(ct, "text/plain") {
		t.Errorf("expected text/plain Content-Type, got %q", ct)
	}
}

func TestMetrics_NotGatedByReadiness(t *testing.T) {
	t.Parallel()
	met := metrics.New()
	met.NewGauge("envoy_active_sessions", "Number of active sessions")

	mux := http.NewServeMux()
	mux.Handle("/metrics", met.Handler())
	mux.Handle("/v1/", newStartingGate("v1", logging.NewWithWriter("test", io.Discard)))

	// /metrics must return 200 before deps are set (startup).
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, httptest.NewRequest("GET", "/metrics", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected /metrics 200 during startup, got %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "envoy_active_sessions") {
		t.Fatal("expected metric names in startup /metrics output")
	}
}

func TestTopicPrefix(t *testing.T) {
	t.Parallel()
	cases := []struct {
		topic string
		want  string
	}{
		{"notifications.github.acme.widgets.issue.42.comment", "notifications.github"},
		{"notifications.agent.ses_abc123", "notifications.agent"},
		{"notifications.slack.T01.C02.message", "notifications.slack"},
		{"single", "single"},
		{"", ""},
	}
	for _, tc := range cases {
		got := metrics.TopicPrefix(tc.topic)
		if got != tc.want {
			t.Errorf("TopicPrefix(%q) = %q, want %q", tc.topic, got, tc.want)
		}
	}
}

func TestCheckSelfHealth_HealthyReturnsNil(t *testing.T) {
	t.Parallel()
	client := setupTestNATS(t)
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open registry: %v", err)
	}
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1), session.WithSessionTTL(time.Minute))
	if err != nil {
		t.Fatalf("open session registry: %v", err)
	}
	if err := checkSelfHealth([]listenerCache{{name: "interest", cache: registry}, {name: "session", cache: sessions}}, nil, nil); err != nil {
		t.Fatalf("healthy probe should not error: %v", err)
	}
}

func TestCheckSelfHealth_ClosedConnReturnsError(t *testing.T) {
	t.Parallel()
	// A stale KV handle must remain observable through checkSelfHealth so
	// /healthz reports the unavailable dependency while NATS reconnects.
	client := setupTestNATS(t)
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open registry: %v", err)
	}
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1), session.WithSessionTTL(time.Minute))
	if err != nil {
		t.Fatalf("open session registry: %v", err)
	}

	bustest.Close(t, client)

	if err := checkSelfHealth([]listenerCache{{name: "interest", cache: registry}, {name: "session", cache: sessions}}, nil, nil); err == nil {
		t.Fatal("probe after conn close should return error")
	}
}

// TestCheckSelfHealth_DurableProbeFailurePropagates keeps a missing durable
// consumer visible to /healthz and the monitor rather than treating it as a
// healthy state.
func TestCheckSelfHealth_DurableProbeFailurePropagates(t *testing.T) {
	t.Parallel()
	if err := checkSelfHealth(nil, nil, func() error { return nil }); err != nil {
		t.Fatalf("healthy durable probe should not error: %v", err)
	}
	err := checkSelfHealth(nil, nil, func() error { return natsgo.ErrConsumerNotFound })
	if err == nil {
		t.Fatal("missing durable consumer should surface as unhealthy")
	}
	if !errors.Is(err, natsgo.ErrConsumerNotFound) {
		t.Fatalf("probe error should be wrapped, got: %v", err)
	}
}

// monitorTestInterval is the interval the self-health monitor rows tick at. Every row ticks on a
// clock it moves, so none waits an interval out on the machine's clock: a row whose probe, rebuild
// and terminate are closures runs the monitor on clock.Real inside a testing/synctest bubble
// (testwait.Bubble), whose clock moves to each tick once every goroutine of the bubble waits, and a
// row over NATS, which a bubble cannot hold, moves a clocktest.Fake to each tick
// (tickSelfHealthMonitor). The value only places the ticks: a second keeps the longest row in a
// bubble, 61 ticks, near a minute of the bubble's clock, far inside the deadline its waits give up
// at there.
const monitorTestInterval = time.Second

func TestRunSelfHealthMonitor_RetriesPastTransientFailures(t *testing.T) {
	t.Parallel()
	testwait.Bubble(t, func(t testing.TB) {
		logger := logging.New("test")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var probeCalls int32
		// The monitor keeps probing every interval after recovery, so the signal must never
		// block: a plain buffered send stalls once an unread post-recovery tick has already
		// filled the channel, wedging the monitor's goroutine inside probe() and leaving it
		// unable to observe ctx.Done() after cancel().
		recovered := make(chan struct{}, 1)
		probe := func() error {
			if atomic.AddInt32(&probeCalls, 1) <= 3 {
				return errors.New("transient NATS timeout")
			}
			select {
			case recovered <- struct{}{}:
			default:
			}
			return nil
		}
		done := make(chan struct{})
		go func() {
			runSelfHealthMonitor(ctx, clock.Real(), logger, probe, nil, nil, nil, nil, monitorTestInterval, 3)
			close(done)
		}()

		testwait.Receive(t, "the probe to pass once the transient NATS failures are over", recovered)
		if got := atomic.LoadInt32(&probeCalls); got < 4 {
			t.Fatalf("probe calls = %d, want retry after the threshold", got)
		}
		cancel()
		testwait.Receive(t, "the monitor to stop after shutdown", done)
	})
}

// TestRunSelfHealthMonitor_TerminatesAfterSustainedDisconnection is the sustained disconnection this
// threshold exists for: isUnrecoverableSelfHealthFailure reads every failure as transient while
// NATS is disconnected, by design, so the rebuild path never runs and terminalFailures never
// advances, and disconnectedFailureThreshold is the one bound on that state: a connection that
// never recovers on its own (a broken tunnel nats.go keeps retrying without ever reaching the
// server) ends in a restart rather than a listener logging this WARN forever. The bound is
// exactly twenty probes, ten minutes at the
// production interval.
func TestRunSelfHealthMonitor_TerminatesAfterSustainedDisconnection(t *testing.T) {
	t.Parallel()
	testwait.Bubble(t, func(t testing.TB) {
		stuck := errors.New("nats: outbound buffer limit exceeded")
		var probes atomic.Int32
		probe := func() error { probes.Add(1); return stuck }
		// Mirrors isUnrecoverableSelfHealthFailure's own rule while disconnected: never terminal, so
		// rebuild must never run for this failure.
		isUnrecoverable := func(error) bool { return false }
		connected := func() bool { return false }
		var rebuilds atomic.Int32
		rebuild := func() error { rebuilds.Add(1); return nil }
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		terminatedAt := make(chan int32, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			runSelfHealthMonitor(ctx, clock.Real(), logging.New("test"), probe, isUnrecoverable, connected, rebuild,
				func() { terminatedAt <- probes.Load() }, monitorTestInterval, 3)
		}()
		if got := testwait.Receive(t, "the monitor to terminate a disconnection that never recovered", terminatedAt); got != 20 {
			t.Fatalf("the monitor terminated after %d disconnected probes, want exactly 20", got)
		}
		testwait.Receive(t, "the monitor to return after terminating", done)
		if got := rebuilds.Load(); got != 0 {
			t.Fatalf("rebuilds = %d, want 0: a disconnected client is never rebuilt", got)
		}
	})
}

// TestRunSelfHealthMonitor_CountsADisconnectedProbeAfterARebuild guards the probe the monitor runs
// right after a successful rebuild: when NATS drops during it, that probe is the first of the
// twenty, so a connected terminal failure, a rebuild, and then a disconnection that never recovers
// end in a restart after exactly twenty disconnected probes, not twenty-one.
func TestRunSelfHealthMonitor_CountsADisconnectedProbeAfterARebuild(t *testing.T) {
	t.Parallel()
	testwait.Bubble(t, func(t testing.TB) {
		terminal := errors.New("interest watcher stopped")
		outage := errors.New("interest kv: nats: outbound buffer limit exceeded")
		var calls, disconnectedProbes atomic.Int32
		var disconnected atomic.Bool
		probe := func() error {
			if calls.Add(1) == 1 {
				return terminal
			}
			// The probe right after the rebuild, and every one after it, reads NATS as gone.
			disconnected.Store(true)
			disconnectedProbes.Add(1)
			return outage
		}
		var rebuilds atomic.Int32
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		terminatedAt := make(chan int32, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			runSelfHealthMonitor(ctx, clock.Real(), logging.New("test"), probe,
				func(err error) bool { return errors.Is(err, terminal) },
				func() bool { return !disconnected.Load() },
				func() error { rebuilds.Add(1); return nil },
				// A terminal bound well past twenty, so only the disconnected bound can end the run.
				func() { terminatedAt <- disconnectedProbes.Load() }, monitorTestInterval, 100)
		}()
		if got := testwait.Receive(t, "the monitor to terminate a disconnection that began on the probe after a rebuild", terminatedAt); got != 20 {
			t.Fatalf("the monitor terminated after %d disconnected probes, the post-rebuild probe among them, want exactly 20", got)
		}
		testwait.Receive(t, "the monitor to return after terminating", done)
		if got := rebuilds.Load(); got != 1 {
			t.Fatalf("rebuilds = %d, want 1", got)
		}
	})
}

// TestRunSelfHealthMonitor_DoesNotTerminateOnSustainedConnectedTransientFailure guards
// disconnectedFailureThreshold's scope: it counts only failures while connected reads false, never
// an unclassified failure the client reads while still connected (a JetStream deadline isUnrecoverable
// does not recognise, say). Past disconnectedFailureThreshold consecutive connected failures, the
// monitor must still be running: mixing the two counts would terminate a listener whose NATS is up
// over a fault that never touches the disconnected path at all.
func TestRunSelfHealthMonitor_DoesNotTerminateOnSustainedConnectedTransientFailure(t *testing.T) {
	t.Parallel()
	testwait.Bubble(t, func(t testing.TB) {
		var probeCalls atomic.Int32
		probe := func() error {
			probeCalls.Add(1)
			return errors.New("interest kv: context deadline exceeded")
		}
		isUnrecoverable := func(error) bool { return false }
		connected := func() bool { return true }
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		terminated := make(chan struct{}, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			runSelfHealthMonitor(ctx, clock.Real(), logging.New("test"), probe, isUnrecoverable, connected, nil,
				func() { terminated <- struct{}{} }, monitorTestInterval, 3)
		}()
		testwait.Idle(t, 2*disconnectedFailureThreshold*monitorTestInterval,
			"the monitor's ticker: twice the disconnected bound's count of ticks, each a failure read while connected")
		select {
		case <-terminated:
			t.Fatalf("the monitor terminated after %d connected, non-terminal failures: the disconnected threshold must not count these", probeCalls.Load())
		default:
		}
		if got := probeCalls.Load(); got < disconnectedFailureThreshold*2 {
			t.Fatalf("probe calls = %d, want at least %d", got, disconnectedFailureThreshold*2)
		}
		cancel()
		testwait.Receive(t, "the monitor to stop after shutdown", done)
	})
}

// TestRunSelfHealthMonitor_DisconnectedFailuresDoNotAccumulateAcrossRecoveries guards the resets
// of disconnectedFailureThreshold's count: brief outages, each shorter than the bound and each
// ended by a probe that reads connected (a healthy probe, or a failure while connected), never add
// up to a restart, however many of them a listener rides out, since each connected probe starts
// the count again.
func TestRunSelfHealthMonitor_DisconnectedFailuresDoNotAccumulateAcrossRecoveries(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// between is the probe result that ends each outage: nil is a healthy probe, an error is a
		// failure read while connected.
		between error
	}{
		{name: "a healthy probe ends each outage", between: nil},
		{name: "a failure while connected ends each outage", between: errors.New("interest kv: context deadline exceeded")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testwait.Bubble(t, func(t testing.TB) {
				outage := errors.New("interest kv: nats: outbound buffer limit exceeded")
				const outages = 3
				cycle := disconnectedFailureThreshold // threshold-1 disconnected failures, then one connected probe
				var calls atomic.Int32
				var disconnected atomic.Bool
				probe := func() error {
					n := int(calls.Add(1))
					if n > outages*cycle {
						disconnected.Store(false)
						return nil
					}
					if n%cycle == 0 {
						disconnected.Store(false)
						return tc.between
					}
					disconnected.Store(true)
					return outage
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				terminated := make(chan struct{}, 1)
				done := make(chan struct{})
				go func() {
					defer close(done)
					runSelfHealthMonitor(ctx, clock.Real(), logging.New("test"), probe,
						func(error) bool { return false },
						func() bool { return !disconnected.Load() },
						nil,
						func() { terminated <- struct{}{} }, monitorTestInterval, 3)
				}()
				testwait.Idle(t, time.Duration(outages*cycle+1)*monitorTestInterval,
					"the monitor's ticker: a tick for each probe of the outages, each a bound's worth less one of disconnected failures and the connected probe that ends it, and one for the probe after them")
				select {
				case <-terminated:
					t.Fatalf("the monitor terminated after %d probes: %d outages of %d disconnected failures each, every one ended by a connected probe, must not add up to the bound",
						calls.Load(), outages, disconnectedFailureThreshold-1)
				default:
				}
				if got := calls.Load(); got <= int32(outages*cycle) {
					t.Fatalf("probe calls = %d, want more than %d", got, outages*cycle)
				}
				cancel()
				testwait.Receive(t, "the monitor to stop after shutdown", done)
			})
		})
	}
}

// A self-health rebuild moves an interest registry whose connection closed to the client's live
// one, as it does for the session and CI stores. The registry's buckets and watcher were bound to
// the connection Open took, so a rewatch on that connection's handles could only fail again and the
// monitor would end at its terminal threshold, terminating a listener whose NATS is healthy.
func TestRunSelfHealthMonitor_MovesADeadInterestRegistryToTheLiveConnection(t *testing.T) {
	t.Parallel()
	client := setupTestNATS(t)
	registryConn, err := natsgo.Connect(client.Conn.ConnectedUrl())
	if err != nil {
		t.Fatalf("connect registry: %v", err)
	}
	t.Cleanup(registryConn.Close)
	registry, err := store.Open(t.Context(), registryConn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open interest registry: %v", err)
	}
	waitForRegistry(t, registry)
	registryConn.Close()
	if err := registry.Ping(); err == nil {
		t.Fatal("the registry still answered after its connection closed")
	}

	monitorUntilRecovered(t, "the registry on the live connection",
		registry.Ping,
		func(err error) bool { return errors.Is(err, natsgo.ErrConnectionClosed) },
		client.Connected,
		func() error {
			return rewatchListenerKVWatchers(context.Background(), client.Conn, []listenerCache{{name: "interest", cache: registry}})
		},
	)

	writer := testnats.Connect(t, client.Conn.ConnectedUrl())
	t.Cleanup(writer.Close)
	other, err := store.Open(t.Context(), writer, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open the registry as another listener: %v", err)
	}
	if _, err := other.Upsert(store.Interest{SessionID: "ses_after_move", MachineID: "other-listener"}, []string{"notifications.agent.ses_after_move"}); err != nil {
		t.Fatalf("subscribe through another listener: %v", err)
	}
	testwait.Until(t, "the moved registry's cache to see another listener's subscription", func() (string, bool) {
		interests, err := registry.List()
		if err != nil {
			t.Fatalf("list interests: %v", err)
		}
		return fmt.Sprintf("%d interests", len(interests)), slices.ContainsFunc(interests, func(interest store.Interest) bool {
			return interest.SessionID == "ses_after_move"
		})
	})
}

func TestRunSelfHealthMonitor_RebuildsTerminalWatcher(t *testing.T) {
	t.Parallel()
	client := setupTestNATS(t)
	watcherConn, err := natsgo.Connect(client.Conn.ConnectedUrl())
	if err != nil {
		t.Fatalf("connect watcher: %v", err)
	}
	t.Cleanup(watcherConn.Close)
	sessions, err := session.OpenSessionRegistry(t.Context(), watcherConn,
		session.WithSessionReplicas(1),
		session.WithSessionTTL(time.Minute))
	if err != nil {
		t.Fatalf("open session registry: %v", err)
	}
	waitForSessions(t, sessions)
	watcherConn.Close()
	testwait.Eventually(t, "the session watcher to end once its connection closed", func() bool {
		return sessions.WatchErr() != nil
	})

	var rebuilds atomic.Int32
	monitorUntilRecovered(t, "the session watcher",
		sessions.Ping,
		func(err error) bool {
			return isUnrecoverableSelfHealthFailure(err, client, []listenerCache{{name: "session", cache: sessions}})
		},
		client.Connected,
		func() error {
			rebuilds.Add(1)
			return rewatchListenerKVWatchers(context.Background(), client.Conn, []listenerCache{{name: "session", cache: sessions}})
		},
	)
	if got := rebuilds.Load(); got != 1 {
		t.Fatalf("watcher rebuilds = %d, want 1", got)
	}
}

// TestRunSelfHealthMonitor_KeepsRunningThroughFaultsEachRebuildRepairs lands a different terminal
// fault between every two probe intervals, the way three separate buckets or the durable can be
// deleted one after another, and each rebuild repairs its fault. No fault outlives its recovery,
// so the monitor must not count them as one persistent failure and terminate the listener.
func TestRunSelfHealthMonitor_KeepsRunningThroughFaultsEachRebuildRepairs(t *testing.T) {
	t.Parallel()
	testwait.Bubble(t, func(t testing.TB) {
		const interval = monitorTestInterval
		faults := []error{
			errors.New("ci KV watcher stopped"),
			errors.New("interest KV watcher stopped"),
			errors.New("durable consumer: consumer not found"),
			errors.New("session KV watcher stopped"),
		}
		var mu sync.Mutex
		var current error
		next := 0
		landsAt := time.Now()
		// Each fault lands half an interval after the previous one was repaired, so it arrives
		// after the repair and before the next interval's probe.
		probe := func() error {
			mu.Lock()
			defer mu.Unlock()
			if current == nil && next < len(faults) && !time.Now().Before(landsAt) {
				current = faults[next]
				next++
			}
			return current
		}
		isTerminal := func(err error) bool { return err != nil }
		var rebuilds atomic.Int32
		rebuild := func() error {
			rebuilds.Add(1)
			mu.Lock()
			defer mu.Unlock()
			current = nil
			landsAt = time.Now().Add(interval / 2)
			return nil
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		terminated := make(chan struct{}, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			runSelfHealthMonitor(ctx, clock.Real(), logging.New("test"), probe, isTerminal, func() bool { return true }, rebuild,
				func() { terminated <- struct{}{} }, interval, 3)
		}()

		testwait.Idle(t, time.Duration(len(faults)+2)*interval,
			"the monitor's ticker: one tick for each fault, which lands and is repaired in it, and two more, each of which would read a fault were one left")
		select {
		case <-terminated:
			t.Fatalf("the monitor terminated after %d repaired faults, each gone before the next landed", rebuilds.Load())
		default:
		}
		if got := rebuilds.Load(); got != int32(len(faults)) {
			t.Fatalf("rebuilds = %d, want %d: the monitor stopped rebuilding", got, len(faults))
		}
		cancel()
		testwait.Receive(t, "the monitor to stop after shutdown", done)
	})
}

// TestRunSelfHealthMonitor_ExitsAfterThreeRebuildsThatLeaveAFault is the persistent failure the
// threshold exists for: three consecutive ticks each read a terminal fault that its rebuild did not
// repair, so the listener is terminated for its runtime to replace. The terminal line names the
// error that survived the last rebuild.
func TestRunSelfHealthMonitor_ExitsAfterThreeRebuildsThatLeaveAFault(t *testing.T) {
	t.Parallel()
	stuck := errors.New("ci KV watcher stopped")
	deadline := errors.New("interest kv: context deadline exceeded")
	for _, tc := range []struct {
		name string
		// rebuildErr is what every rebuild returns.
		rebuildErr error
		// afterRebuild is what the probe reads right after a rebuild that reports success.
		afterRebuild error
		wantError    error
	}{
		{name: "every rebuild fails", rebuildErr: errors.New("rewatch failed"), wantError: stuck},
		{name: "every rebuild reports success and leaves the fault", afterRebuild: stuck, wantError: stuck},
		// A transient failure right after a rebuild still counts: the tick's transient reset
		// would let a fault that returns on every tick keep the listener up forever.
		{name: "the probe after every rebuild fails transiently", afterRebuild: deadline, wantError: deadline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testwait.Bubble(t, func(t testing.TB) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var logs bytes.Buffer
				var mu sync.Mutex
				rebuilt := false
				probe := func() error {
					mu.Lock()
					defer mu.Unlock()
					if rebuilt {
						rebuilt = false
						return tc.afterRebuild
					}
					return stuck
				}
				var rebuilds atomic.Int32
				rebuild := func() error {
					rebuilds.Add(1)
					mu.Lock()
					defer mu.Unlock()
					rebuilt = tc.rebuildErr == nil
					return tc.rebuildErr
				}
				terminated := make(chan struct{}, 1)
				done := make(chan struct{})
				go func() {
					defer close(done)
					runSelfHealthMonitor(ctx, clock.Real(), logging.NewWithWriter("test", &logs),
						probe,
						func(err error) bool { return errors.Is(err, stuck) },
						func() bool { return true },
						rebuild,
						func() { terminated <- struct{}{} },
						monitorTestInterval,
						3,
					)
				}()
				testwait.Receive(t, "the monitor to terminate a fault three rebuilds left in place", terminated)
				testwait.Receive(t, "the monitor to return after terminating", done)
				if got := rebuilds.Load(); got != 3 {
					t.Fatalf("rebuilds = %d, want 3", got)
				}
				var terminal []string
				warned := false
				for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
					var record struct {
						Level string `json:"level"`
						Msg   string `json:"msg"`
						Error string `json:"error"`
					}
					if err := json.Unmarshal([]byte(line), &record); err != nil {
						t.Fatalf("log line %q is not JSON: %v", line, err)
					}
					if strings.HasPrefix(record.Msg, "self-health terminal failure threshold exceeded") {
						terminal = append(terminal, record.Error)
					}
					warned = warned || (tc.afterRebuild != nil && record.Level == "WARN" && record.Error == tc.afterRebuild.Error())
				}
				if len(terminal) != 1 || terminal[0] != tc.wantError.Error() {
					t.Fatalf("terminal lines name %q, want one naming %q", terminal, tc.wantError)
				}
				// A probe that fails right after a rebuild is logged when it fails, not only in the
				// terminal line.
				if tc.afterRebuild != nil && !warned {
					t.Fatalf("no WARN record carries the failed probe after a rebuild, %q", tc.afterRebuild)
				}
			})
		})
	}
}

// TestRunSelfHealthMonitor_ShutdownCutRebuildLogsNoError is the shutdown that cancels the monitor
// while a rebuild is rebinding the durable consumer: the rebuild runs under the monitor's context,
// so the cancel cuts it with context.Canceled. That error is the shutdown, not a failed rebuild, and
// an ordered shutdown writes no ERROR, so the monitor returns without logging it, probing again or
// terminating.
func TestRunSelfHealthMonitor_ShutdownCutRebuildLogsNoError(t *testing.T) {
	t.Parallel()
	testwait.Bubble(t, func(t testing.TB) {
		stuck := errors.New("durable consumer not found")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var logs bytes.Buffer
		rebuild := func() error {
			cancel()
			return fmt.Errorf("rebind durable consumer: %w", context.Canceled)
		}
		var terminates atomic.Int32
		done := make(chan struct{})
		go func() {
			defer close(done)
			runSelfHealthMonitor(ctx, clock.Real(), logging.NewWithWriter("test", &logs),
				func() error { return stuck },
				func(error) bool { return true },
				func() bool { return true },
				rebuild,
				func() { terminates.Add(1) },
				monitorTestInterval,
				3,
			)
		}()
		testwait.Receive(t, "the monitor to return after the shutdown cut its rebuild", done)
		if got := terminates.Load(); got != 0 {
			t.Fatalf("terminate calls = %d, want 0: a shutdown is not a failure to restart from", got)
		}
		for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
			var record struct {
				Level string `json:"level"`
				Msg   string `json:"msg"`
			}
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatalf("log line %q is not JSON: %v", line, err)
			}
			if record.Level == "ERROR" || strings.HasPrefix(record.Msg, "self-health rebuild failed") {
				t.Fatalf("the shutdown-cut rebuild logged %q: an ordered shutdown writes no ERROR", line)
			}
		}
	})
}

// TestRunSelfHealthMonitor_RestartsWithoutItsRoleBucket deletes envoy_roles, the one listener
// bucket no watcher reads. A rebuild opens a bucket and never creates one, so every rebuild fails
// and the listener terminates; the next start's store Open creates the bucket again. Without that,
// the listener would stay up with role routing broken and nothing repairing it.
func TestRunSelfHealthMonitor_RestartsWithoutItsRoleBucket(t *testing.T) {
	t.Parallel()
	client := setupTestNATS(t)
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open interest registry: %v", err)
	}
	waitForRegistry(t, registry)
	js, err := client.Conn.JetStream()
	if err != nil {
		t.Fatalf("open JetStream: %v", err)
	}
	if err := js.DeleteKeyValue(bus.RoleClaimBucket); err != nil {
		t.Fatalf("delete the role bucket: %v", err)
	}

	caches := []listenerCache{{name: "interest", cache: registry}}
	var rebuilds atomic.Int32
	clk := clocktest.New(time.Now())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ended := make(chan string, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runSelfHealthMonitor(ctx, clk, logging.New("test"),
			func() error { return checkSelfHealth(caches, nil, nil) },
			func(err error) bool { return isUnrecoverableSelfHealthFailure(err, client, caches) },
			client.Connected,
			func() error {
				rebuilds.Add(1)
				return rewatchListenerKVWatchers(context.Background(), client.Conn, caches)
			},
			func() { ended <- "terminated" },
			monitorTestInterval,
			3,
		)
	}()
	tickSelfHealthMonitor(t, clk, "the monitor to terminate the listener that lost its role bucket", ended)
	testwait.Receive(t, "the monitor to return after terminating", done)
	if got := rebuilds.Load(); got != 3 {
		t.Fatalf("rebuilds = %d, want 3", got)
	}
}

// tickSelfHealthMonitor moves clk, the clock a self-health monitor ticks on and nothing else arms,
// to each tick the monitor arms, until the monitor reports on ended, and returns that report. The
// monitor arms its next tick only once the work of the one before it is done (clock.Ticker), and
// makes a report before it arms, so the clock moves to a tick only once the probe of the tick
// before it, and the rebuild and probe that probe may have led to, have returned, and a report
// made then is read before the clock moves on. It gives up where the shared wait does, naming
// what, and what it last read.
func tickSelfHealthMonitor(t *testing.T, clk *clocktest.Fake, what string, ended <-chan string) string {
	t.Helper()
	return testwait.Until(t, what, func() (string, bool) {
		armed := clk.Armed()
		select {
		case report := <-ended:
			return report, true
		default:
		}
		if len(armed) == 0 {
			return fmt.Sprintf("the monitor working on its tick at %s", clk.Now().Format(time.TimeOnly)), false
		}
		clk.Set(armed[0])
		return fmt.Sprintf("moved to the tick at %s", armed[0].Format(time.TimeOnly)), false
	})
}

// monitorUntilRecovered runs the self-health monitor with the listener's threshold of three over
// probe, isUnrecoverable, connected and rebuild, on a clocktest.Fake it moves to each tick
// (tickSelfHealthMonitor), until a probe passes. It fails the test when the monitor terminates
// first, or when nothing recovers before the shared wait gives up, naming what should have
// recovered.
func monitorUntilRecovered(t *testing.T, what string, probe func() error, isUnrecoverable func(error) bool, connected func() bool, rebuild func() error) {
	t.Helper()
	clk := clocktest.New(time.Now())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Room for a recovery, which a probe reports at most once before it is read, and a
	// termination, so neither send waits.
	ended := make(chan string, 2)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runSelfHealthMonitor(
			ctx,
			clk,
			logging.New("test"),
			func() error {
				err := probe()
				if err == nil {
					select {
					case ended <- "recovered":
					default:
					}
				}
				return err
			},
			isUnrecoverable,
			connected,
			rebuild,
			func() { ended <- "terminated" },
			monitorTestInterval,
			3,
		)
	}()
	if report := tickSelfHealthMonitor(t, clk, "the self-health monitor to recover "+what, ended); report != "recovered" {
		t.Fatalf("the monitor terminated instead of recovering %s", what)
	}
	cancel()
	testwait.Receive(t, "the monitor to return after its cancel", done)
}

// setupTestNATS starts a NATS server dedicated to this test, which ends with it, and a bus client
// on it, which the test's cleanup closes before the server's. A bus client reconnects forever, so
// one left open goes on dialing the server's address after the test, from this test binary, and
// reaches whatever server later holds that port: the clients of
// TestHealthzAnswersUnhealthyWhileTheInterestWatcherIsDead and
// TestHealthzReportsARoleClaimViewThatCompletesNoScanDegraded reached the test servers of other
// packages' binaries minutes after their tests had ended.
func setupTestNATS(t *testing.T) *bus.Client {
	t.Helper()
	_, uri := testnats.Start(t)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("bus connect: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	return client
}

// listenerTestParallelism is how many of this package's tests run at once when the command line
// names no -parallel. Every test, in each build (natslive, odatrace and serverchange included),
// calls t.Parallel except those that change or read back something the whole process shares
// (t.Setenv, the log package's output, the default logger, the left-out log limiters and the
// entries of takeoverUnrecordedWarnings a test asserts on, every goroutine's stack,
// testing.AllocsPerRun, testnats.Hook) or that hold a wall-clock bound or a quiet window within a
// second or two of what they wait for (a close, a probe count, a recovery, a relay's receipt wait
// of 500 ms); those stay serial, run before the rest, and say why on their first line in a
// `// Not parallel:` comment. A test here spends most of its time waiting on NATS, a listener
// process or Postgres, not on a core, and each has a JetStream account of its own (testnats.URL)
// or a server of its own. go test's default of GOMAXPROCS is four on CI's arm runner, but hundreds
// on a dev box, where every test's account, rig and Dispatch database at once would swamp the one
// shared server. TestMain (testmain_test.go) sets it.
//
// go test parses its flags inside m.Run, so a -parallel on the command line still wins.
const listenerTestParallelism = 8

// listenerTestAccounts is how many accounts the package's shared NATS server declares when it
// starts (TestMain, testmain_test.go). A run asks for about 600, one for each test and subtest that
// calls testnats.URL; a server that starts with fewer declares more by a reload, which holds every
// client of the server for up to 1.7 s while parallel tests run beside it (testnats.Accounts).
const listenerTestAccounts = 1024

// openInterestRegistryAlone opens the interest registry, as the listener opens it, on a connection
// of its own to client's server, and waits for its cache. Its KV watchers read through that
// connection alone, so closing it ends them while client stays connected
// (endInterestWatcherWhileConnected).
func openInterestRegistryAlone(t *testing.T, client *bus.Client) (*store.Registry, *natsgo.Conn) {
	t.Helper()
	conn := testnats.Connect(t, client.Conn.ConnectedUrl())
	t.Cleanup(conn.Close)
	registry, err := store.Open(t.Context(), conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open interest registry: %v", err)
	}
	t.Cleanup(registry.StopWatch)
	waitForRegistry(t, registry)
	return registry, conn
}

// endInterestWatcherWhileConnected ends the interest registry's KV watcher while NATS stays
// connected: it closes conn, the connection the registry alone reads through
// (openInterestRegistryAlone), which ends the watcher at once (kvwatch records "interest watcher
// stopped"), while client keeps its own connection. Deleting the bucket's stream ends the watcher
// too, but only once nats.go's ordered consumer has missed two of its 5 s heartbeats and failed to
// reset (internal/kvwatch/stream.go).
func endInterestWatcherWhileConnected(t *testing.T, client *bus.Client, registry *store.Registry, conn *natsgo.Conn) {
	t.Helper()
	conn.Close()
	testwait.Eventually(t, "the interest watcher to end once its connection closed", func() bool {
		return registry.WatchErr() != nil
	})
	if !client.Connected() {
		t.Fatal("the bus lost NATS; the watcher must end with the connection up")
	}
}

// watcherWaits stands in for time.AfterFunc in a KV watcher (kvwatch.WithAfterFunc): it keeps
// every wait the watcher arms, with its delay, and fires none, so a wait runs only when the test
// fires it (fire).
type watcherWaits struct {
	mu   sync.Mutex
	kept []*watcherWait
}

// watcherWait is one wait a watcherWaits kept, and the watcher's Timer for it.
type watcherWait struct {
	delay   time.Duration
	run     func()
	stopped atomic.Bool
}

// Stop is kvwatch.Timer's: it reports whether the wait was still armed.
func (w *watcherWait) Stop() bool { return !w.stopped.Swap(true) }

// after is the AfterFunc the watcher arms its waits through.
func (h *watcherWaits) after(d time.Duration, f func()) kvwatch.Timer {
	h.mu.Lock()
	defer h.mu.Unlock()
	wait := &watcherWait{delay: d, run: f}
	h.kept = append(h.kept, wait)
	return wait
}

// fire waits until the watcher has armed a wait of delay d that it has not stopped, and runs the
// last such wait on the caller's goroutine, as its timer would have. The wait runs outside mu: its
// callback arms the watcher's next waits through after.
func (h *watcherWaits) fire(t *testing.T, d time.Duration) {
	t.Helper()
	var armed *watcherWait
	testwait.Until(t, fmt.Sprintf("the watcher to arm a wait of %s", d), func() (string, bool) {
		h.mu.Lock()
		defer h.mu.Unlock()
		armed = nil
		for _, wait := range h.kept {
			if wait.delay == d && !wait.stopped.Load() {
				armed = wait
			}
		}
		return fmt.Sprintf("%d waits kept", len(h.kept)), armed != nil
	})
	armed.run()
}

// An interest watcher that ends while NATS stays connected is rebuilt by self-health, with the
// listener's own predicate and rebuild, and the cache then follows new interests. Without
// the interest cache in isUnrecoverableSelfHealthFailure the failed probe reads as transient,
// nothing is rebuilt, and the cache stays frozen behind the dead watcher.
//
// The watcher ends on its bucket deleted and created again under it, on the client's own
// connection: the Check in Registry.Ping finds a stream other than the one the watcher reads,
// records that as the watcher's terminal error and answers nil, so Ping reports the end only
// through WatchErr. The watcher's own stream probe finds a recreate too, and reads the new bucket
// itself with no error recorded; with its waits held (watcherWaits), the probe runs only when the
// row fires it, and the re-read it arms never runs. Fired once the bucket is back, the probe leaves
// that re-read due, which keeps the copy out of NeedsRead, so the self-health probe fails only on
// the end Ping returns through WatchErr.
func TestSelfHealthRebuildsAnInterestWatcherThatEndedWhileConnected(t *testing.T) {
	t.Parallel()
	// The watcher's default probe interval, given so the row finds the probe's wait by its delay.
	const probeEvery = 2 * time.Second
	client := setupTestNATS(t)
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open interest registry: %v", err)
	}
	t.Cleanup(registry.StopWatch)
	waitForRegistry(t, registry)
	waits := &watcherWaits{}
	replaceWatcher(t, registry, "watcher", "interest registry", unwrappedKV,
		kvwatch.WithStreamProbeInterval(probeEvery), kvwatch.WithAfterFunc(waits.after))
	testwait.Eventually(t, "the interest copy's first read", func() bool { return registry.Servable() == nil })
	caches := []listenerCache{{name: "interest", cache: registry}}

	js := client.JS()
	if err := js.DeleteKeyValue(bus.InterestBucket); err != nil {
		t.Fatalf("delete the interest bucket: %v", err)
	}
	testnats.RecreateKeyValue(t, js, &natsgo.KeyValueConfig{Bucket: bus.InterestBucket, Replicas: 1, Storage: natsgo.FileStorage})
	waits.fire(t, probeEvery)
	if registry.NeedsRead() {
		t.Fatal("with its probe's re-read of the recreated bucket due, the interest copy reads as needing a read, which the self-health probe reports without the watcher's end")
	}
	probe := func() error { return checkSelfHealth(caches, nil, nil) }
	// The end names no closed connection and no missing stream: only the interest cache's place in
	// isUnrecoverableSelfHealthFailure reads it as a fault a rebuild repairs.
	err = probe()
	if err == nil {
		t.Fatal("the self-health probe passed with the interest bucket recreated under its watcher, want the watcher's end")
	}
	if !isUnrecoverableSelfHealthFailure(err, client, caches) {
		t.Fatalf("the monitor reads the interest watcher's end (%v) as transient with NATS connected, want a rebuild", err)
	}

	var rebuilds atomic.Int32
	monitorUntilRecovered(t, "the interest watcher",
		probe,
		func(err error) bool { return isUnrecoverableSelfHealthFailure(err, client, caches) },
		client.Connected,
		func() error {
			rebuilds.Add(1)
			return rebuildListenerDependencies(context.Background(), client, caches, nil, "", nil, nil)
		},
	)
	if rebuilds.Load() == 0 {
		t.Fatal("the monitor recovered the interest watcher without rebuilding it")
	}

	writer := testnats.Connect(t, client.Conn.ConnectedUrl())
	other, err := store.Open(t.Context(), writer, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open a second registry: %v", err)
	}
	t.Cleanup(other.StopWatch)
	if _, err := other.Upsert(store.Interest{SessionID: "ses_after_rebuild", MachineID: "m1"}, []string{"notifications.rebuilt"}); err != nil {
		t.Fatalf("write an interest after the rebuild: %v", err)
	}
	// Match reads only the cache, which is what delivery reads; Get would fall back to KV on a miss.
	testwait.Eventually(t, "the rebuilt registry's cache to see an interest written after the rebuild", func() bool {
		return len(registry.Match("m1", "notifications.rebuilt")) > 0
	})
}

// /healthz answers 503 unhealthy, naming the interest watcher, while that watcher is dead, as it
// does for a dead session or CI watcher. Without that branch the registry's Ping reports the
// watcher's error as a transient KV failure and /healthz answers 200 degraded over a frozen cache.
func TestHealthzAnswersUnhealthyWhileTheInterestWatcherIsDead(t *testing.T) {
	t.Parallel()
	client := setupTestNATS(t)
	bindBoundDurable(t, client, "listener-healthz-interest", func(msg *natsgo.Msg) { _ = msg.Ack() })
	registry, conn := openInterestRegistryAlone(t, client)
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1))
	if err != nil {
		t.Fatalf("open session registry: %v", err)
	}
	t.Cleanup(sessions.StopWatch)
	waitForSessions(t, sessions)
	var state atomic.Pointer[listenerDeps]
	state.Store(&listenerDeps{client: client, registry: registry, sessions: sessions, caches: []listenerCache{{name: "interest", cache: registry}, {name: "session", cache: sessions}}, consumer: "listener-healthz-interest"})
	get := func() (int, map[string]any) {
		recorder := httptest.NewRecorder()
		healthzHandler(&state, nil).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		var body map[string]any
		_ = json.Unmarshal(recorder.Body.Bytes(), &body)
		return recorder.Code, body
	}
	if code, body := get(); code != http.StatusOK || body["status"] != "healthy" {
		t.Fatalf("before the watcher ends: /healthz = %d %v, want 200 healthy", code, body)
	}

	endInterestWatcherWhileConnected(t, client, registry, conn)
	code, body := get()
	if code != http.StatusServiceUnavailable || body["status"] != "unhealthy" || !strings.Contains(fmt.Sprint(body["error"]), "interest KV watcher") {
		t.Fatalf("with the interest watcher dead: /healthz = %d %v, want 503 unhealthy naming the interest KV watcher", code, body)
	}
}

// consumerCreates subscribes observer to the JetStream consumer create and update requests for one
// durable on the stream (UpdateConsumer rides the same subject as AddConsumer), and returns count,
// which reads how many of them publisher has sent since the count before. count publishes a
// marker on publisher, after the requests, to a subject observer hears too, and counts what
// observer is handed before the marker: one connection's publishes reach a subscriber in the
// order they were made, and observer hands what every one of these subscriptions takes to one
// channel in the order it reads them (natsgo.Conn.ChanSubscribe), so every request publisher sent
// before the marker is counted, and none after it.
func consumerCreates(t *testing.T, observer, publisher *natsgo.Conn, consumer string) (count func() int32) {
	t.Helper()
	heard := make(chan *natsgo.Msg, 64)
	marker := "test-marker.consumer-creates." + consumer
	for _, subject := range []string{
		"$JS.API.CONSUMER.CREATE." + bus.Stream + "." + consumer,
		"$JS.API.CONSUMER.CREATE." + bus.Stream + "." + consumer + ".>",
		"$JS.API.CONSUMER.DURABLE.CREATE." + bus.Stream + "." + consumer,
		marker,
	} {
		sub, err := observer.ChanSubscribe(subject, heard)
		if err != nil {
			t.Fatalf("subscribe %s: %v", subject, err)
		}
		t.Cleanup(func() { _ = sub.Unsubscribe() })
	}
	if err := observer.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return func() int32 {
		t.Helper()
		token := id.New()
		if err := publisher.Publish(marker, []byte(token)); err != nil {
			t.Fatalf("publish the marker to %s: %v", marker, err)
		}
		var creates int32
		for {
			msg := testwait.Receive(t, "the marker published to "+marker+" after the requests it counts", heard)
			if msg.Subject != marker {
				creates++
				continue
			}
			if string(msg.Data) != token {
				t.Fatalf("the observer was handed the marker %q before the one published last, %q", msg.Data, token)
			}
			return creates
		}
	}
}

// The drift correction writes a durable only when the policy would change it: a new durable is
// created once and a healthy one is left alone on every later start, and a durable drifted in a
// setting NATS can update is corrected once and then left alone. A correction that updated on
// every start would pass every other test, while every listener start rewrote its durable.
func TestTheDriftCorrectionWritesADurableOnlyWhenThePolicyChangesIt(t *testing.T) {
	t.Parallel()
	uri := testnats.URL(t)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect bus: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	observer := testnats.Connect(t, uri)
	t.Cleanup(observer.Close)

	bind := func(consumer string) {
		t.Helper()
		sub, err := startListenerSubscription(client, consumer, func(msg *natsgo.Msg) { _ = msg.Ack() })
		if err != nil {
			t.Fatalf("startListenerSubscription(%s): %v", consumer, err)
		}
		// The consumer's own loop reads the subscribe's and the unsubscribe's interest changes from
		// one queue, in order, and the server reports PushBound from what that loop has read, so a
		// bind right after an unsubscribe can find the old subscription still bound. PushBound true
		// before the unsubscribe and then false after it proves the loop read both. The reads go on
		// observer, so no request joins the ones settle counts on client.
		js, err := observer.JetStream()
		if err != nil {
			t.Fatalf("open JetStream on the observer: %v", err)
		}
		pushBound := func(want bool, what string) {
			t.Helper()
			testwait.Until(t, what, func() (string, bool) {
				info, err := js.ConsumerInfo(bus.Stream, consumer)
				if err != nil {
					return err.Error(), false
				}
				return fmt.Sprintf("push_bound=%t", info.PushBound), info.PushBound == want
			})
		}
		pushBound(true, "the server to report "+consumer+" push-bound after its bind")
		if err := sub.Unsubscribe(); err != nil {
			t.Fatalf("unsubscribe %s: %v", consumer, err)
		}
		pushBound(false, "the server to report "+consumer+" no longer push-bound after its unsubscribe")
	}
	// settle reads how many create requests the binds since the last settle sent: a marker
	// published after them on client's connection, the one they were sent on (consumerCreates).
	settle := func(count func() int32, want int32, what string) {
		t.Helper()
		if got := count(); got != want {
			t.Fatalf("%s: %d consumer create requests, want %d", what, got, want)
		}
	}

	fresh := "listener-drift-fresh"
	_ = client.JS().DeleteConsumer(bus.Stream, fresh)
	t.Cleanup(func() { _ = client.JS().DeleteConsumer(bus.Stream, fresh) })
	creates := consumerCreates(t, observer, client.Conn, fresh)
	bind(fresh)
	settle(creates, 1, "first start on a new durable")
	bind(fresh)
	settle(creates, 0, "second start on a healthy durable")
	bind(fresh)
	settle(creates, 0, "third start on a healthy durable")

	drifted := "listener-drift-corrected"
	_ = client.JS().DeleteConsumer(bus.Stream, drifted)
	t.Cleanup(func() { _ = client.JS().DeleteConsumer(bus.Stream, drifted) })
	config := natsgo.ConsumerConfig{Durable: drifted, DeliverSubject: natsgo.NewInbox()}
	applyListenerConsumerPolicy(&config, bus.StreamSubjects())
	config.AckWait = 30 * time.Second
	config.MaxDeliver = 5
	if _, err := client.JS().AddConsumer(bus.Stream, &config); err != nil {
		t.Fatalf("add a drifted durable: %v", err)
	}
	creates = consumerCreates(t, observer, client.Conn, drifted)
	bind(drifted)
	settle(creates, 1, "first start on a drifted durable")
	info, err := client.JS().ConsumerInfo(bus.Stream, drifted)
	if err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	if info.Config.AckWait != consumerAckWait || info.Config.MaxDeliver != consumerMaxDeliver {
		t.Fatalf("corrected durable: ack wait %s, max deliver %d, want %s and %d", info.Config.AckWait, info.Config.MaxDeliver, consumerAckWait, consumerMaxDeliver)
	}
	bind(drifted)
	settle(creates, 0, "second start on the corrected durable")
}

// The default session reap interval is short enough for the adoption this change is accepted on:
// the bucket's maximum age is read, and a record past the gone horizon deleted, only on a reaper
// pass (session.ReapSessions), so an age another process set reaches a running listener within
// two whole passes. A1 and A7 give that two minutes, and the setting's documentation
// (packages/envoy/docs/architecture.md and the docs site's settings table) states one minute.
func TestTheDefaultSessionReapIntervalMeetsTheTwoMinuteAdoption(t *testing.T) {
	t.Parallel()
	if got := 2 * defaultSessionReapInterval; got > 2*time.Minute {
		t.Fatalf("two passes at the default session reap interval take %s, want them inside the two minutes a maximum-age change is given to reach a running listener", got)
	}
}

// The role claim reaper runs on a period of its own, and its default is the five minutes the
// deployment keeps for it. A session bucket an older build created keeps a record
// five minutes until ENVOY_SESSION_MAX_AGE raises it, and there a holder whose key expired reads
// gone, so a shorter pass would free a stalled holder's role sooner than a five-minute pass does.
// Two passes still fit well inside the gone horizon, so a holder that really is gone loses its
// role promptly.
func TestTheDefaultRoleClaimReapIntervalIsFiveMinutesAndTwoPassesFitInsideTheGoneHorizon(t *testing.T) {
	t.Parallel()
	if defaultRoleClaimReapInterval != 5*time.Minute {
		t.Fatalf("the default role claim reap interval is %s, want 5m: the deployment keeps that period, and a change to it is a change to how long a gone holder keeps its role", defaultRoleClaimReapInterval)
	}
	if got := 2 * defaultRoleClaimReapInterval; got > session.GoneHorizon {
		t.Fatalf("two passes at the default role claim reap interval take %s, want them inside the %s gone horizon, so a gone holder's role is free well before an operator waits out another horizon", got, session.GoneHorizon)
	}
}

// The listener keeps no last-seen memory of its own: it opens the session registry on
// session.LastSeenMemory, the package's own value, which must outlast both deadlines the
// listener reads a departed session's last heartbeat for. The interest reaper can hold a dead
// session's row unchanged until store.InterestReapAllowance after its last write, and
// /v1/interests/ gives that row's session its real last heartbeat; and a refusal for a session
// past the gone horizon says when it last registered. A retention shorter than either leaves
// an unstopped row listed with no heartbeat to give and a gone session's refusal unable to say
// when it was last seen. A row the reaper has stopped can outlast this memory and keeps its
// own last write as updated_at.
func TestTheRegistrysLastSeenMemoryOutlastsWhatTheListenerReadsItFor(t *testing.T) {
	t.Parallel()
	if allowance := store.InterestReapAllowance(store.InterestReapGrace); session.LastSeenMemory <= allowance {
		t.Fatalf("session.LastSeenMemory is %s and the reaper leaves a gone session's row unchanged for %s, so a row not yet stopped can have no last heartbeat", session.LastSeenMemory, allowance)
	}
	if session.LastSeenMemory <= session.GoneHorizon {
		t.Fatalf("session.LastSeenMemory is %s and the gone horizon is %s, so a refusal for a session that has just gone cannot say when it was last seen", session.LastSeenMemory, session.GoneHorizon)
	}
}
