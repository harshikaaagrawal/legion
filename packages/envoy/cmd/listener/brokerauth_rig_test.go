package main

import (
	"bytes"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/ciphertoken"
	"github.com/sjawhar/envoy/internal/ciphertoken/ciphertokentest"
	"github.com/sjawhar/envoy/internal/legionagents"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// brokerRig is a listener's /v1 as a deployment runs it, with every piece of the broker-token
// credential real but the broker itself: the routes over a real bus (internal/testnats), the
// spent-proof bucket that bus holds, the verifier brokerTokens.open builds over it, and a caller
// whose proofs come from the DPoP transport its real client uses. The broker is the stub, which
// answers what each test says each token is.
type brokerRig struct {
	deps    *listenerDeps
	handler http.Handler
	// open is the same routes behind an apiAuth given no broker setting at all, which is the
	// listener R9 is about: the no-bearer one a GCP VM and the clustered hub run, the VM's on
	// loopback and the hub's off it behind its NetworkPolicy.
	open http.Handler
	// daemon is the same routes behind an apiAuth that requires the shared bearer
	// listenerTestToken and takes broker tokens beside it, which is the listener the Legion
	// daemon's registry writer presents that bearer to (packages/daemon/internal/registrywrite).
	daemon http.Handler
	// routes is the mux registerV1Routes filled, which every handler above serves behind its
	// apiAuth: a test resolves a path through it (ServeMux.Handler) to the pattern registered
	// for it.
	routes *http.ServeMux
	broker *ciphertokentest.StubBroker
	caller *ciphertokentest.Caller
	logs   *bytes.Buffer
}

// newBrokerRig opens the stores on one bus, opens the spent-proof bucket through the very call
// main makes, and mounts /v1 behind apiAuth with no bearer configured: an open listener, which
// is what a dev box and the dev stack run, so the session binding below is proved where it has
// to hold rather than behind a bearer that already keeps strangers out. Its interest and session
// registries, its Legion agent registry store and its spent-proof bucket take the time left to the
// shared give-up (untilGiveUp), so no call a row needs answered ends at its production wait.
func newBrokerRig(t *testing.T) *brokerRig {
	t.Helper()
	return newBrokerRigWith(t)
}

// newBrokerRigWith is newBrokerRig with options on the bus client its stores are opened on
// (setupPublishTestClient).
func newBrokerRigWith(t *testing.T, options ...bus.ConnectOption) *brokerRig {
	t.Helper()
	client := setupPublishTestClient(t, options...)
	ctx := testwait.Context(t)
	registry, err := store.Open(ctx, client.Conn, store.WithReplicas(1), store.WithRequestWait(untilGiveUp(t)))
	if err != nil {
		t.Fatalf("open the interest and role registry: %v", err)
	}
	if err := registry.WaitForCacheReady(ctx); err != nil {
		t.Fatalf("warm the interest and role claim caches: %v", err)
	}
	sessions, err := session.OpenSessionRegistry(ctx, client.Conn, session.WithSessionReplicas(1), session.WithSessionRequestWait(untilGiveUp(t)))
	if err != nil {
		t.Fatalf("open the session registry: %v", err)
	}
	if err := sessions.WaitForCacheReady(ctx); err != nil {
		t.Fatalf("warm the session cache: %v", err)
	}
	// The rig mounts every v1 route, so it needs the delivery the real listener always carries:
	// the roles/set handler drains the role's kept message through it (runTakenRoleDrain), and the
	// registration route gives the session its own consumer through the session-consumer
	// connection, a listener without which refuses every registration (consumer_error). It
	// needs the Legion agent registry too, which the /v1/legion/agents routes read: main always
	// hands them one (openLegionAgentRegistry), so they read it with no nil check of their own.
	agents, err := legionagents.Open(t.Context(), client.Conn, legionagents.WithReplicas(1), legionagents.WithOpenWait(untilGiveUp(t)), legionagents.WithReadWait(untilGiveUp(t)))
	if err != nil {
		t.Fatalf("open the legion agent registry: %v", err)
	}
	deps := withRoleClaimDrain(t, &listenerDeps{
		client:       client,
		registry:     registry,
		sessions:     sessions,
		consumers:    setupSessionConsumers(t, client),
		legionAgents: newLegionAgentRegistry(agents),
	})

	broker := ciphertokentest.NewStubBroker(t)
	accountFile := filepath.Join(t.TempDir(), "account-token")
	if err := os.WriteFile(accountFile, []byte("listener-account-token\n"), 0o600); err != nil {
		t.Fatalf("write the listener's own account token: %v", err)
	}
	tokens := newBrokerTokens(listenerBrokerConfig{
		BrokerURL:        broker.Server.URL,
		AccountTokenFile: accountFile,
		Origin:           listenerBrokerOrigin,
	})
	if err := tokens.open(t.Context(), client.Conn, 1, withSpentProofRequestWait(untilGiveUp(t))); err != nil {
		t.Fatalf("open the spent-proof bucket: %v", err)
	}

	logs := &bytes.Buffer{}
	logger := logging.NewWithWriter("test-machine", logs)
	routes := http.NewServeMux()
	registerV1Routes(routes, deps, "test-machine", logger)
	return &brokerRig{
		deps:    deps,
		handler: apiAuth(listenerAPIAuth{brokers: tokens, logger: logger}, routes),
		open:    apiAuth(listenerAPIAuth{logger: logger}, routes),
		daemon:  apiAuth(listenerAPIAuth{token: listenerTestToken, brokers: tokens, logger: logger}, routes),
		routes:  routes,
		broker:  broker,
		caller:  ciphertokentest.NewCaller(t),
		logs:    logs,
	}
}

// register puts a live session in the registry, as a plugin's own registration does, so the
// routes that read one find it.
func (r *brokerRig) register(t *testing.T, sessionID string) {
	t.Helper()
	if err := r.deps.sessions.Put(sessionID, session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
		t.Fatalf("register %s: %v", sessionID, err)
	}
}

// send drives one POST through the whole stack: the credential, then the route.
func (r *brokerRig) send(t *testing.T, token, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	return r.call(t, r.handler, http.MethodPost, token, path, body)
}

// call is send for the routes that are not POSTs and for the listener that takes no broker
// token: one request of any method, through the handler named.
func (r *brokerRig) call(t *testing.T, handler http.Handler, method, token, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, brokerTokenRequest(t, r.caller, method, path, token, body))
	return recorder
}

// The whole of R6 on a real bus: a request presenting a broker access token acts as the session
// that token names and as no other, on each of the seven routes that act as a session (the replay
// of a session's inbox is gone with the core receive path); a revoked
// token reaches no route at all; a token naming a service and no person is admitted as any other
// session's is; and a request presenting no token is served exactly as it was before this
// credential existed. R9 is here too: the same routes behind a listener given no broker setting
// serve that very presentation and read no credential out of it (rig.open).
func TestBrokerTokenBindsEveryWriteRouteToTheSessionItNames(t *testing.T) {
	t.Parallel()
	rig := newBrokerRig(t)
	const (
		bound    = "ses_rig_bound"
		other    = "ses_rig_other"
		target   = "ses_rig_target"
		service  = "ses_rig_service"
		token    = "access-token-of-the-bound-session"
		revoked  = "access-token-revoked"
		machines = "access-token-of-a-machine"
	)
	rig.broker.Says(token, sessionAnswer(bound, "ada@example.com", rig.caller.JKT()))
	rig.broker.Says(revoked, ciphertoken.Introspection{Active: false})
	rig.broker.Says(machines, serviceAnswer(service, "example-fleet", rig.caller.JKT()))
	rig.register(t, bound)
	rig.register(t, service)
	rig.register(t, target)
	// The session this token does not name is registered too: the read routes below answer about
	// it, which is the point of not narrowing them.
	rig.register(t, other)

	// Each route as the session it names: the body's session is the field that route reads, and
	// the request's own credential names the same session.
	routes := []struct {
		name string
		path string
		// body takes the session the request acts as, so one line drives the bound case and the
		// impersonating one.
		body func(session string) string
	}{
		{name: "subscribe", path: "/v1/interests/subscribe", body: func(s string) string {
			return `{"session_id":"` + s + `","topics":["notifications.github.rig"],` +
				`"delivery":{"consumer":true,"epoch":"rig"}}`
		}},
		{name: "unsubscribe", path: "/v1/interests/unsubscribe", body: func(s string) string {
			return `{"session_id":"` + s + `","topics":["notifications.github.rig"]}`
		}},
		{name: "roles/set", path: "/v1/roles/set", body: func(s string) string {
			return `{"session_id":"` + s + `","role":"rig-role"}`
		}},
		{name: "messages/send", path: "/v1/messages/send", body: func(s string) string {
			return `{"target_session":"` + target + `","source_session":"` + s + `","message":"a message of the rig"}`
		}},
		{name: "messages/publish", path: "/v1/messages/publish", body: func(s string) string {
			return `{"topic":"notifications.team.rig","source_session":"` + s + `","message":"a message of the rig"}`
		}},
	}

	for _, route := range routes {
		t.Run(route.name+" acts as the session the token names", func(t *testing.T) {
			answer := rig.send(t, token, route.path, route.body(bound))
			if answer.Code != http.StatusOK {
				t.Fatalf("POST %s as %s: status = %d, want 200; body = %s", route.path, bound, answer.Code, answer.Body.String())
			}
		})
		t.Run(route.name+" refuses the session the token does not name", func(t *testing.T) {
			before := rig.logs.Len()
			answer := rig.send(t, token, route.path, route.body(other))
			if answer.Code != http.StatusForbidden {
				t.Fatalf("POST %s as %s: status = %d, want 403; body = %s", route.path, other, answer.Code, answer.Body.String())
			}
			if body := answer.Body.String(); !strings.Contains(body, bound) || !strings.Contains(body, other) {
				t.Fatalf("POST %s as %s: body = %s, want it to name both sessions", route.path, other, body)
			}
			logged := rig.logs.String()[before:]
			if !strings.Contains(logged, "listener: broker token acts as another session") {
				t.Fatalf("POST %s as %s logged no refusal line: %s", route.path, other, logged)
			}
			if strings.Contains(logged, token) {
				t.Fatalf("the refusal line repeats the access token: %s", logged)
			}
		})
	}

	t.Run("a token naming a service and no person acts as its own session", func(t *testing.T) {
		answer := rig.send(t, machines, "/v1/interests/subscribe", `{"session_id":"`+service+`","topics":[],"delivery":{"consumer":true,"epoch":"rig"}}`)
		if answer.Code != http.StatusOK {
			t.Fatalf("a service-only token subscribing as %s: status = %d, want 200; body = %s", service, answer.Code, answer.Body.String())
		}
		refused := rig.send(t, machines, "/v1/interests/subscribe", `{"session_id":"`+other+`","topics":[]}`)
		if refused.Code != http.StatusForbidden {
			t.Fatalf("a service-only token subscribing as %s: status = %d, want 403; body = %s", other, refused.Code, refused.Body.String())
		}
	})

	t.Run("a revoked token reaches no route", func(t *testing.T) {
		answer := rig.send(t, revoked, "/v1/interests/subscribe", `{"session_id":"`+bound+`","topics":[]}`)
		if answer.Code != http.StatusUnauthorized {
			t.Fatalf("a revoked token: status = %d, want 401; body = %s", answer.Code, answer.Body.String())
		}
		if _, err := rig.deps.registry.Get(testwait.Context(t), bound); err != nil {
			t.Fatalf("read %s's interests after the refusal: %v", bound, err)
		}
	})

	t.Run("a request presenting no token keeps the open listener's rule", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe",
			strings.NewReader(`{"session_id":"`+other+`","topics":[],"delivery":{"consumer":true,"epoch":"rig"}}`))
		request.Host = "127.0.0.1:9020"
		request.Header.Set("Content-Type", "application/json")
		answer := httptest.NewRecorder()
		rig.handler.ServeHTTP(answer, request)
		if answer.Code != http.StatusOK {
			t.Fatalf("an unauthenticated subscribe naming any session: status = %d, want 200; body = %s", answer.Code, answer.Body.String())
		}
	})

	t.Run("the read routes that name another session by design are not narrowed", func(t *testing.T) {
		for _, path := range []string{"/v1/registry/" + other, "/v1/interests/" + other, "/v1/sessions"} {
			signed := rig.caller.Signed(t, http.MethodGet, listenerBrokerOrigin+path, token)
			request := httptest.NewRequest(http.MethodGet, path, nil)
			request.Host = "127.0.0.1:9020"
			request.Header.Set("Authorization", signed.Header.Get("Authorization"))
			request.Header.Set("DPoP", signed.Header.Get("DPoP"))
			answer := httptest.NewRecorder()
			rig.handler.ServeHTTP(answer, request)
			if answer.Code != http.StatusOK {
				t.Fatalf("GET %s under a token naming %s: status = %d, want 200; body = %s", path, bound, answer.Code, answer.Body.String())
			}
		}
	})

	// The two routes that act on one session without naming it in a message body: the deletes,
	// whose session is the path. Each is driven as the session the token names and then as a
	// session it does not.
	t.Run("a session's interests are removed only under the token that names it", func(t *testing.T) {
		refused := rig.call(t, rig.handler, http.MethodDelete, token, "/v1/interests/"+other, "")
		if refused.Code != http.StatusForbidden {
			t.Fatalf("DELETE /v1/interests/%s under a token naming %s: status = %d, want 403; body = %s",
				other, bound, refused.Code, refused.Body.String())
		}
		if _, err := rig.deps.registry.Get(testwait.Context(t), other); err != nil {
			t.Fatalf("read %s's interests after the refusal: %v", other, err)
		}
		own := rig.call(t, rig.handler, http.MethodDelete, token, "/v1/interests/"+bound, "")
		if own.Code != http.StatusNoContent {
			t.Fatalf("DELETE /v1/interests/%s under its own token: status = %d, want 204; body = %s",
				bound, own.Code, own.Body.String())
		}
	})

	t.Run("a session registration is removed only under the token that names it", func(t *testing.T) {
		refused := rig.call(t, rig.handler, http.MethodDelete, token, "/v1/sessions/"+other, "")
		if refused.Code != http.StatusForbidden {
			t.Fatalf("DELETE /v1/sessions/%s under a token naming %s: status = %d, want 403; body = %s",
				other, bound, refused.Code, refused.Body.String())
		}
		if _, err := rig.deps.sessions.Refresh(testwait.Context(t), other); err != nil {
			t.Fatalf("%s's registration after the refusal: %v", other, err)
		}
		// The Claude Code /clear handoff's own shape: the client instance id of the process
		// leaving, beside the session its token still names, since it deregisters the session it
		// hands off from before it adopts the new id.
		own := rig.call(t, rig.handler, http.MethodDelete, token,
			"/v1/sessions/"+bound+"?client_instance_id=4f1c2a9e8b7d6c5a4f1c2a9e8b7d6c5a", "")
		if own.Code != http.StatusOK {
			t.Fatalf("DELETE /v1/sessions/%s under its own token: status = %d, want 200; body = %s",
				bound, own.Code, own.Body.String())
		}
		if !strings.Contains(own.Body.String(), `"deleted":true`) {
			t.Fatalf("DELETE /v1/sessions/%s answered %s, want the registration gone", bound, own.Body.String())
		}
	})

	t.Run("a listener with no broker setting reads no credential out of the same request", func(t *testing.T) {
		// R9: with none of the broker variables set, the request the listener above holds to one
		// session is served by this one as an unauthenticated request was before this credential
		// existed — it names any session it likes — and nothing of it reaches the broker. A
		// client presents a broker token to whatever listener it is pointed at, so refusing it
		// here would lock every such client out of the listeners that take no broker token.
		asked := rig.broker.Count()
		answer := rig.call(t, rig.open, http.MethodPost, token, "/v1/interests/subscribe",
			`{"session_id":"`+other+`","topics":[],"delivery":{"consumer":true,"epoch":"rig"}}`)
		if answer.Code != http.StatusOK {
			t.Fatalf("subscribing as %s under a DPoP presentation to a listener that takes no broker token: status = %d, want 200; body = %s",
				other, answer.Code, answer.Body.String())
		}
		if asked != rig.broker.Count() {
			t.Fatalf("the listener that takes no broker token made %d introspections, want none", rig.broker.Count()-asked)
		}
	})
}

// The Legion agent registry's three writes are the Legion daemon's alone: a request presenting a
// broker access token, which always names a session, is refused 403 on each and writes nothing,
// whether the entry names another session or the token's own, and each refusal is one line naming
// the token's session and the path and never the token. The daemon's own credential, the shared
// bearer its registry writer sends, still writes each, to a listener that takes broker tokens too.
func TestNoBrokerTokenWritesTheLegionAgentRegistry(t *testing.T) {
	t.Parallel()
	rig := newBrokerRig(t)
	const (
		bound = "ses_rig_legion_bound"
		other = "ses_rig_legion_other"
		token = "access-token-of-a-legion-session"
	)
	rig.broker.Says(token, sessionAnswer(bound, "ada@example.com", rig.caller.JKT()))
	writes := []struct{ name, path, body string }{
		{"an entry naming another session", "/v1/legion/agents/sessions/" + other,
			legionEntry(other, "INFRA-204", "implementer", "2026-10-26T03:00:00Z")},
		{"an entry naming the token's own session", "/v1/legion/agents/sessions/" + bound,
			legionEntry(bound, "INFRA-204", "tester", "2026-10-26T03:00:00Z")},
		{"a batch", "/v1/legion/agents", `{"entries":[` + legionEntry(other, "INFRA-204", "implementer", "2026-10-26T03:00:00Z") + `]}`},
		{"a project's answering record", "/v1/legion/projects/infra", `{"answering":true,"updated_at":"2026-10-26T04:00:00Z"}`},
	}
	const refusedLine = "listener: broker token of a session writes the Legion agent registry"
	for _, write := range writes {
		before := rig.logs.Len()
		refused := rig.call(t, rig.handler, http.MethodPut, token, write.path, write.body)
		if refused.Code != http.StatusForbidden || !strings.Contains(refused.Body.String(), bound) {
			t.Fatalf("%s under a broker token of %s: status = %d, body = %s; want 403 naming the session",
				write.name, bound, refused.Code, refused.Body.String())
		}
		var lines []string
		for line := range strings.SplitSeq(rig.logs.String()[before:], "\n") {
			if strings.Contains(line, refusedLine) {
				lines = append(lines, line)
			}
		}
		if len(lines) != 1 || !strings.Contains(lines[0], `"token_session":"`+bound+`"`) ||
			!strings.Contains(lines[0], `"path":"`+write.path+`"`) || strings.Contains(lines[0], token) {
			t.Fatalf("%s logged %q, want one refusal line naming %s and %s and not the token", write.name, lines, bound, write.path)
		}
	}
	agents := rig.deps.legionAgents.store()
	for _, session := range []string{bound, other} {
		if _, err := agents.Get(testwait.Context(t), session); !errors.Is(err, legionagents.ErrNotFound) {
			t.Fatalf("after the refusals the registry read of %s answered %v, want no entry", session, err)
		}
	}
	if _, found, err := agents.Project(testwait.Context(t), "infra"); err != nil || found {
		t.Fatalf("after the refusals the project infra's record is found %t (%v), want none", found, err)
	}

	for _, write := range writes {
		request := httptest.NewRequest(http.MethodPut, write.path, strings.NewReader(write.body))
		request.Host = "127.0.0.1:9020"
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Authorization", "Bearer "+listenerTestToken)
		answer := httptest.NewRecorder()
		rig.daemon.ServeHTTP(answer, request)
		if answer.Code != http.StatusOK {
			t.Fatalf("%s under the daemon's bearer: status = %d, body = %s; want 200", write.name, answer.Code, answer.Body.String())
		}
	}
	if _, found, err := agents.Project(testwait.Context(t), "infra"); err != nil || !found {
		t.Fatalf("after the daemon's writes the project infra's record is found %t (%v), want it stored", found, err)
	}
}

// v1RoutePatterns is how many patterns registerV1Routes registers today, each of which the walk
// below must visit at least once.
const v1RoutePatterns = 18

// walkSession is where a walk request's path or body names the session its token names.
const walkSession = "<session>"

// v1Walk is every path registerV1Routes registers, under each method its handler serves (a
// handler that serves two is walked under both), with the pattern it must resolve to and its
// body. The listener has no route table, so the list is the walk's own. Each request is first
// resolved through the rig's own mux to the pattern the list names, so an entry that no longer
// reaches its registered pattern — one the catch-all would swallow, say — fails rather than
// walking the wrong handler. A path and a body name the session the presenting token names, so
// the session binding refuses none of these requests and a 401 can only be the credential's. A
// path registerV1Routes gains later is behind apiAuth all the same, since apiAuth wraps the whole
// of /v1 once (main.go); TestAPIAuthBrokerToken holds that apiAuth refuses the token before any
// handler runs.
var v1Walk = []struct {
	method  string
	path    string
	pattern string
	body    string
}{
	{http.MethodPost, "/v1/interests/subscribe", "/v1/interests/subscribe",
		`{"session_id":"<session>","topics":["notifications.github.rig"],"delivery":{"consumer":true,"epoch":"rig"}}`},
	{http.MethodPost, "/v1/interests/unsubscribe", "/v1/interests/unsubscribe",
		`{"session_id":"<session>","topics":["notifications.github.rig"]}`},
	{http.MethodPost, "/v1/roles/set", "/v1/roles/set", `{"session_id":"<session>","role":"rig-walk-role"}`},
	{http.MethodGet, "/v1/roles/rig-walk-role", "/v1/roles/", ""},
	{http.MethodGet, "/v1/registry/<session>", "/v1/registry/", ""},
	{http.MethodGet, "/v1/legion/agents?issue=INFRA-3825", "/v1/legion/agents", ""},
	{http.MethodPut, "/v1/legion/agents", "/v1/legion/agents", `{"entries":[]}`},
	{http.MethodGet, "/v1/legion/agents/sessions/<session>", "/v1/legion/agents/sessions/", ""},
	{http.MethodPut, "/v1/legion/agents/sessions/<session>", "/v1/legion/agents/sessions/", `{"session_id":"<session>"}`},
	{http.MethodGet, "/v1/legion/agents/roles/legion-infra-infra-3825-tester", "/v1/legion/agents/roles/", ""},
	{http.MethodPut, "/v1/legion/projects/infra", "/v1/legion/projects/", `{"answering":true,"updated_at":"2026-10-26T04:00:00Z"}`},
	{http.MethodGet, "/v1/interests/<session>", "/v1/interests/", ""},
	{http.MethodDelete, "/v1/interests/<session>", "/v1/interests/", ""},
	{http.MethodGet, "/v1/sessions", "/v1/sessions", ""},
	{http.MethodPost, "/v1/messages/send", "/v1/messages/send",
		`{"target_session":"<session>","source_session":"<session>","message":"a message of the walk"}`},
	{http.MethodPost, "/v1/messages/publish", "/v1/messages/publish",
		`{"topic":"notifications.team.rig","source_session":"<session>","message":"a message of the walk"}`},
	{http.MethodDelete, "/v1/sessions/<session>", "/v1/sessions/", ""},
	{http.MethodGet, "/v1/sessions/<session>/relay", relaySocketPattern, ""},
	{http.MethodGet, "/v1/sessions/<session>/successors", sessionSuccessorsPattern, ""},
	{http.MethodGet, "/v1", "/v1", ""},
	{http.MethodGet, "/v1/no-such-route", "/v1/", ""},
}

// walkToken is a token a walk presents, by what it is, and the session it names.
type walkToken struct {
	what    string
	token   string
	session string
}

// walkEveryV1Route sends each request of v1Walk under each token of refused and then under
// control, each naming its own token's session. Every refused token is answered 401 and writes
// one rejection line of the class not_a_session; control is answered anything but 401 and writes
// no rejection line, so each refusal is the token's and not the route's. A request is counted
// once its assertions have run, and the walk is held to every request and every pattern
// registerV1Routes registers.
func walkEveryV1Route(t *testing.T, rig *brokerRig, refused []walkToken, control walkToken) {
	t.Helper()
	walked, patterns := 0, map[string]bool{}
	for _, route := range v1Walk {
		t.Run(route.method+" "+route.pattern, func(t *testing.T) {
			as := func(id string) (string, string) {
				return strings.ReplaceAll(route.path, walkSession, id), strings.ReplaceAll(route.body, walkSession, id)
			}
			path, _ := as(control.session)
			if _, pattern := rig.routes.Handler(httptest.NewRequest(route.method, path, nil)); pattern != route.pattern {
				t.Fatalf("%s %s resolves to the pattern %q, want %q: the list no longer names what registerV1Routes registers",
					route.method, path, pattern, route.pattern)
			}

			for _, presented := range refused {
				path, body := as(presented.session)
				before := rig.logs.Len()
				answered := rig.call(t, rig.handler, route.method, presented.token, path, body)
				if answered.Code != http.StatusUnauthorized {
					t.Fatalf("%s %s under %s: status = %d, want 401; body = %s", route.method, path, presented.what, answered.Code, answered.Body.String())
				}
				assertBrokerRejectionLog(t, rig.logs.String()[before:], "not_a_session", presented.token, "")
			}

			path, body := as(control.session)
			before := rig.logs.Len()
			admitted := rig.call(t, rig.handler, route.method, control.token, path, body)
			if admitted.Code == http.StatusUnauthorized {
				t.Fatalf("%s %s under %s: status = 401, want anything but; body = %s", route.method, path, control.what, admitted.Body.String())
			}
			assertBrokerRejectionLog(t, rig.logs.String()[before:], "", control.token, "")
			t.Logf("%s %s: %d refused tokens 401, %s %d", route.method, path, len(refused), control.what, admitted.Code)
			walked++
			patterns[route.pattern] = true
		})
	}
	t.Logf("walked %d requests over %d patterns", walked, len(patterns))
	if walked != len(v1Walk) || len(patterns) != v1RoutePatterns {
		t.Fatalf("walked %d of %d requests over %d of the %d patterns registerV1Routes registers", walked, len(v1Walk), len(patterns), v1RoutePatterns)
	}
}

// On a real bus, with no change to the listener's own code: a read-only token — the project
// scope none beside the one scope read, which a read entry mints for Dispatch's read class — is
// answered 401 not_a_session on every path registerV1Routes registers (v1Walk), because the
// verifier brokerTokens.open builds leaves the read-only switch unset
// (ciphertoken.Options.ServesReadOnly) and so refuses the token as a build before the switch
// refuses it. A token of a named project, the same kind of token but for its project scope, its
// project and its scope, is answered anything but 401 on each of the same requests, and its
// presentation writes no rejection line, so the refusal is the scope's and not the route's.
func TestAPIAuthRefusesAReadOnlyTokenOnEveryV1Route(t *testing.T) {
	t.Parallel()
	rig := newBrokerRig(t)
	const (
		reader        = "ses_rig_reader"
		named         = "ses_rig_named"
		readOnlyToken = "access-token-that-only-reads"
		namedToken    = "access-token-of-a-named-project"
	)
	rig.broker.Says(readOnlyToken, readOnlyAnswer(reader, "example-reader", rig.caller.JKT()))
	rig.broker.Says(namedToken, serviceAnswer(named, "example-fleet", rig.caller.JKT()))
	rig.register(t, reader)
	rig.register(t, named)
	walkEveryV1Route(t, rig, []walkToken{{"a read-only token", readOnlyToken, reader}},
		walkToken{"a named project's token", namedToken, named})
}

// On a real bus, with no change to the listener's own code: a results token — the project scope
// results beside the one scope results and the run a result entry mints it for, the one token
// Dispatch's results route takes — is answered 401 not_a_session on every path registerV1Routes
// registers (v1Walk), because the verifier brokerTokens.open builds leaves the results switch
// unset (ciphertoken.Options.ServesResults) and so refuses the token as a build before the switch
// refuses it. A CI job's token writes its results and reaches no listener. A token of a named
// project is answered anything but 401 on each of the same requests and writes no rejection line,
// so the refusal is the scope's and not the route's.
func TestAPIAuthRefusesAResultsTokenOnEveryV1Route(t *testing.T) {
	t.Parallel()
	rig := newBrokerRig(t)
	const (
		results      = "ses_rig_results"
		named        = "ses_rig_named"
		resultsToken = "access-token-that-writes-results"
		namedToken   = "access-token-of-a-named-project"
	)
	rig.broker.Says(resultsToken, resultsAnswer(results, rig.caller.JKT()))
	rig.broker.Says(namedToken, serviceAnswer(named, "example-fleet", rig.caller.JKT()))
	rig.register(t, results)
	rig.register(t, named)
	walkEveryV1Route(t, rig, []walkToken{{"a results token", resultsToken, results}},
		walkToken{"a named project's token", namedToken, named})
}

// A token narrowed to reading, of every kind of trade the broker narrows, is refused on every
// path registerV1Routes registers (v1Walk) as the read entry's token is: each answer of the
// golden file the broker's own test holds its narrowed answers to is answered 401 with one
// not_a_session line, since the verifier brokerTokens.open builds leaves the read-only switch
// unset (ciphertoken.Options.ServesReadOnly), and no code of the listener's own names a narrowed
// token. A token of a named project is answered anything but 401 on each of the same requests
// and writes no rejection line, so each refusal is the token's and not the route's.
func TestAPIAuthRefusesANarrowedTokenOfEveryKindOnEveryV1Route(t *testing.T) {
	t.Parallel()
	rig := newBrokerRig(t)
	const (
		narrowedSession = "ses_rig_narrowed"
		named           = "ses_rig_named"
		namedToken      = "access-token-of-a-named-project"
	)
	// The answers expire at a fixed moment past any run of this row, so each is live wherever the
	// verifier's clock stands and the row reads no clock to name it.
	answers := ciphertokentest.NarrowedAnswers(t, rig.caller.JKT(), narrowedSession, time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC).Unix())
	var refused []walkToken
	for _, kind := range slices.Sorted(maps.Keys(answers)) {
		token := "access-token-narrowed-from-a-" + kind
		rig.broker.Says(token, answers[kind])
		refused = append(refused, walkToken{"a token narrowed from a " + kind, token, narrowedSession})
	}
	rig.broker.Says(namedToken, serviceAnswer(named, "example-fleet", rig.caller.JKT()))
	rig.register(t, narrowedSession)
	rig.register(t, named)
	walkEveryV1Route(t, rig, refused, walkToken{"a named project's token", namedToken, named})
}

// The spent-proof bucket is the record two listeners of one deployment share: the first create of
// a key succeeds and every later one reports the proof spent, which is what refuses a captured
// proof presented to the replica that never saw it. Two handles on one bucket stand in for the
// two listeners.
func TestSpentProofsRefuseAProofTheBucketAlreadyHolds(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	js, err := client.Conn.JetStream()
	if err != nil {
		t.Fatalf("open JetStream: %v", err)
	}
	open := func() spentProofs {
		kv, err := bus.EnsureKeyValue(t.Context(), client.Conn, js, &natsgo.KeyValueConfig{
			Bucket: bus.DPoPProofBucket, TTL: spentProofRetention, Storage: natsgo.FileStorage, Replicas: 1,
		})
		if err != nil {
			t.Fatalf("open %s: %v", bus.DPoPProofBucket, err)
		}
		return spentProofs{kv: kv}
	}
	first, second := open(), open()
	ctx := testwait.Context(t)
	// The bucket's TTL decides how long a spent proof is kept, and spentProofs reads no expiry of
	// the proof's own, so any moment stands for it.
	expiry := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)

	used, err := first.CheckAndSetDPoPProofUsed(ctx, "jti-rig-1", "jkt", "", "POST", "http://127.0.0.1:9020/v1/messages/send", expiry)
	if err != nil || used {
		t.Fatalf("the first sight of a proof = (%t, %v), want (false, nil)", used, err)
	}
	used, err = second.CheckAndSetDPoPProofUsed(ctx, "jti-rig-1", "jkt", "", "POST", "http://127.0.0.1:9020/v1/messages/send", expiry)
	if err != nil || !used {
		t.Fatalf("the same proof at the other listener = (%t, %v), want (true, nil)", used, err)
	}
	// A different target URI is a different proof, as it is in Dispatch's own store: the key is
	// the 'jti' and the URI together.
	used, err = second.CheckAndSetDPoPProofUsed(ctx, "jti-rig-1", "jkt", "", "POST", "http://127.0.0.1:9020/v1/messages/publish", expiry)
	if err != nil || used {
		t.Fatalf("the same jti on another target URI = (%t, %v), want (false, nil)", used, err)
	}
	// The bucket keeps a spent proof for its whole window and no longer, so a listener that has
	// been up for days holds only the last few minutes of them.
	status, err := first.kv.Status()
	if err != nil {
		t.Fatalf("read the bucket's status: %v", err)
	}
	if status.TTL() != spentProofRetention {
		t.Fatalf("the bucket's TTL = %s, want %s", status.TTL(), spentProofRetention)
	}
}

// A listener configured to take broker access tokens on a bus with no JetStream refuses to start,
// naming the setting that asked for it. The alternative — a spent-proof store in this process's
// memory — would let a proof captured from one replica be presented to another, so there is no
// fallback to refuse into.
func TestBrokerTokensRefuseABusWithNoJetStream(t *testing.T) {
	t.Parallel()
	// A server of this test's own with no -js, connected to directly: testnats.Connect waits for
	// JetStream, which this one will never have.
	_, uri := testnats.StartConfig(t, "", nil, true)
	conn, err := natsgo.Connect(uri)
	if err != nil {
		t.Fatalf("connect to a bus with no JetStream: %v", err)
	}
	t.Cleanup(conn.Close)

	tokens := newBrokerTokens(listenerBrokerConfig{
		BrokerURL:        "https://broker.example",
		AccountTokenFile: "/var/run/secrets/broker/token",
		Origin:           listenerBrokerOrigin,
	})
	err = tokens.open(t.Context(), conn, 1)
	if err == nil {
		t.Fatal("a listener took broker tokens on a bus with no JetStream")
	}
	if !strings.Contains(err.Error(), EnvBrokerURL) || !strings.Contains(err.Error(), bus.DPoPProofBucket) {
		t.Fatalf("the refusal = %q, want it to name %s and %s", err, EnvBrokerURL, bus.DPoPProofBucket)
	}
	if tokens.verifier.Load() != nil {
		t.Fatal("the credential is live after its bucket could not be opened")
	}
	// Nothing of it serves either: a presentation reaching a listener in that state is the
	// starting 503 and never an admission.
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
	request.Host = "127.0.0.1:9020"
	request.Header.Set("Authorization", "DPoP some-access-token")
	apiAuth(listenerAPIAuth{brokers: tokens, logger: logging.NewWithWriter("test-machine", &bytes.Buffer{})},
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })).
		ServeHTTP(recorder, request)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", recorder.Code)
	}
}
