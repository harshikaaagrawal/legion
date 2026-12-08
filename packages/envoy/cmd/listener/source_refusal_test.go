// The sources dispatch and github on the publish and send routes: who may write each, and what a
// refused one leaves behind (none of it reaches a session).

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/ciphertoken/ciphertokentest"
	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/legionclaim"
	"github.com/sjawhar/envoy/internal/oidc/oidctest"
	"github.com/sjawhar/envoy/internal/testport"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/listenerwire"
)

// sourceRefusalOtherSources is every source of the envelope's schema (EnvelopeSchema in
// packages/contracts/src/envelope.ts, listenerwire.Envelope.Validate) but dispatch and github:
// the sources both routes take from any caller, as before.
var sourceRefusalOtherSources = []string{"agent", "human", "envoy", "slack", "whatsapp", "ghostwispr"}

// requireRefusalNaming fails the test unless an answer of status code and body raw is status
// naming field alone, and returns the refusal.
func requireRefusalNaming(t *testing.T, what string, code int, raw string, status int, field string) listenerwire.APIError {
	t.Helper()
	var refusal listenerwire.APIError
	if err := json.Unmarshal([]byte(raw), &refusal); code != status || err != nil || !slices.Equal(refusal.Expected, []string{field}) {
		t.Fatalf("%s: status %d body %s, want %d naming the field %s", what, code, strings.TrimSpace(raw), status, field)
	}
	return refusal
}

// bearerPost is one POST of body to path as a client on this machine sends it, presenting
// authorize as its Authorization header.
func bearerPost(path, authorize, body string) *http.Request {
	request := postJSON(path, body)
	request.Host = "127.0.0.1:9020"
	request.Header.Set("Authorization", authorize)
	return request
}

// A listener that is not an edge listener refuses a publish under source dispatch or github with
// 400 naming source, on every topic: a team topic, a role topic no session holds, an agent topic,
// Dispatch's and GitHub's lanes, the wake topic and the listener's own kept lane. Envoy's clients
// show an envelope of source dispatch as Dispatch's delivery and one of source github as GitHub's
// event, so no caller of this route writes either. A refused publish reaches no subject, keeps
// nothing for a role and wakes no role. Dispatch's own principal is refused too, unless its
// publish is its delivery of a post (dispatch_post), which is kept and wakes its role, as before.
// Every other source is taken on a team topic, and a lane topic under source agent keeps its 400
// naming topic. An edge listener's own rule answers first: 403 sender_not_session.
func TestThePublishRouteRefusesAnotherSystemsSource(t *testing.T) {
	t.Parallel()
	t.Run("a listener that is not an edge listener", func(t *testing.T) {
		t.Parallel()
		d, client := keptRoleDeps(t)
		useDispatchPrincipal(d, rigDispatchPrincipal)
		withLegionAgent(t, d, legionAgentEntry("ses_source_refusal_other_role", "INFRA-400", "reviewer"))
		wakes := reportWakes(t, d)
		// Every subject a publish could reach - the topic itself, a role's kept lane, a holder's
		// agent subject, a wake report - is under notifications., so this probe hears whatever a
		// refused publish sent.
		published := make(chan *natsgo.Msg, 64)
		probe, err := client.Conn.ChanSubscribe(bus.NotificationTopicPrefix+">", published)
		if err != nil {
			t.Fatalf("subscribe the probe: %v", err)
		}
		t.Cleanup(func() { _ = probe.Unsubscribe() })
		if err := client.Conn.Flush(); err != nil {
			t.Fatalf("flush the probe: %v", err)
		}
		route := publishHandler(d, listenerRigLogger(t, "listener"))
		// publish is one POST /v1/messages/publish of body, from Dispatch's own verified principal
		// where asDispatch is set, as the API auth hands such a request to the route.
		publish := func(t *testing.T, asDispatch bool, body string) *httptest.ResponseRecorder {
			t.Helper()
			request := postJSON("/v1/messages/publish", body)
			if asDispatch {
				request = request.WithContext(withVerifiedPrincipal(request.Context(), rigDispatchPrincipal))
			}
			recorder := httptest.NewRecorder()
			route.ServeHTTP(recorder, request)
			return recorder
		}
		fields := func(topic, source string) string {
			return messageJSON(t, map[string]any{"topic": topic, "source": source, "source_session": "ses_source_refusal_sender", "message": "a forged event"}, nil)
		}
		const team = "notifications.team.source-refusal"

		t.Run("source dispatch or github on a team topic is refused 400 naming source", func(t *testing.T) {
			for _, source := range []string{"dispatch", "github", " dispatch "} {
				refused := publish(t, false, fields(team, source))
				requireRefusalNaming(t, fmt.Sprintf("a publish as source %q to %s", source, team), refused.Code, refused.Body.String(), http.StatusBadRequest, "source")
			}
		})

		t.Run("source dispatch or github on a role topic no session holds is refused 400 naming source, keeps nothing and wakes no role", func(t *testing.T) {
			for i, source := range []string{"dispatch", "github"} {
				role := legionclaim.RoleToken("infra", fmt.Sprintf("INFRA-%d", 401+i), "planner")
				refused := publish(t, false, fields(contracts.RoleTopicPrefix+role, source))
				requireRefusalNaming(t, fmt.Sprintf("a publish as source %s to role %s", source, role), refused.Code, refused.Body.String(), http.StatusBadRequest, "source")
				assertNothingKept(t, client, role)
				requireNoWake(t, d.wakes, wakes, wakeKindRole, role)
			}
		})

		t.Run("Dispatch's own principal with source dispatch and no post on a team topic is refused 400 naming source", func(t *testing.T) {
			refused := publish(t, true, messageJSON(t, map[string]any{"topic": team, "source": "dispatch", "message": "Dispatch's event"}, nil))
			requireRefusalNaming(t, "Dispatch's own publish as source dispatch with no post to "+team, refused.Code, refused.Body.String(), http.StatusBadRequest, "source")
		})

		t.Run("source dispatch or github on an agent topic, a publisher's lane, the wake topic or the listener's own lane is refused 400 naming source", func(t *testing.T) {
			for _, topic := range []string{
				contracts.AgentTopicPrefix + "ses_source_refusal_target",
				bus.DispatchTopicPrefix + "issue.INFRA.INFRA-1.comment.created",
				contracts.GithubTopicPrefix + "example-org.example-repo.pr.1.review",
				bus.LegionWakeTopic,
				bus.KeptRoleSubject("source-refusal"),
			} {
				for _, source := range []string{"dispatch", "github"} {
					refused := publish(t, false, fields(topic, source))
					requireRefusalNaming(t, fmt.Sprintf("a publish as source %s to %s", source, topic), refused.Code, refused.Body.String(), http.StatusBadRequest, "source")
				}
			}
		})

		t.Run("source agent on a publisher's lane is still refused 400 naming topic", func(t *testing.T) {
			for _, lane := range []string{bus.DispatchTopicPrefix, contracts.GithubTopicPrefix} {
				topic := lane + "source-refusal.event"
				refused := publish(t, false, fields(topic, "agent"))
				refusal := requireRefusalNaming(t, "a publish as source agent to "+topic, refused.Code, refused.Body.String(), http.StatusBadRequest, "topic")
				if !strings.Contains(refusal.Error, lane) {
					t.Fatalf("the refusal of a publish to %s reads %q, want it to name the lane %s", topic, refusal.Error, lane)
				}
			}
		})

		// Every publish above was refused, so the route has published nothing for any of them. A
		// marker published after them on the connection the route publishes on reaches the probe
		// after anything the route published there, so the probe must be handed the marker first.
		// The one other thing it may hear before the marker is the agent wake report that
		// requireNoWake publishes for each role row, which names a session of its own
		// (ses_wake_marker_) on the wake topic: no refused publish writes one.
		t.Run("no refused publish reached NATS", func(t *testing.T) {
			marker := team + ".marker." + id.New()
			if err := client.Conn.Publish(marker, []byte("marker")); err != nil {
				t.Fatalf("publish the marker: %v", err)
			}
			for {
				msg := testwait.Receive(t, "the marker published after the refused publishes", published)
				if msg.Subject == marker {
					return
				}
				if msg.Subject == bus.LegionWakeTopic {
					if report := wakeReportIn(t, msg); report.Kind == wakeKindAgent && strings.HasPrefix(report.Session, "ses_wake_marker_") {
						continue
					}
				}
				t.Fatalf("a refused publish reached NATS on %s: %s", msg.Subject, msg.Data)
			}
		})

		t.Run("Dispatch's delivery of a post from its own principal on a role topic is kept and wakes its role", func(t *testing.T) {
			role := legionclaim.RoleToken("infra", "INFRA-405", "planner")
			body, err := json.Marshal(dispatchRolePublish(role))
			if err != nil {
				t.Fatal(err)
			}
			answered := publish(t, true, string(body))
			var kept listenerwire.PublishResponse
			if err := json.Unmarshal(answered.Body.Bytes(), &kept); answered.Code != http.StatusAccepted || err != nil || !kept.Kept {
				t.Fatalf("Dispatch's delivery for the role's first holder: status %d body %s (%v); want 202 kept", answered.Code, answered.Body.String(), err)
			}
			if item := waitForKeptRoleMessage(t, client, role, kept.EventID); item.Source != "dispatch" {
				t.Fatalf("the kept copy is from source %q, want dispatch", item.Source)
			}
			awaitWake(t, wakes, wakeKindRole, role)
		})

		t.Run("every other source is taken on a team topic", func(t *testing.T) {
			for _, source := range sourceRefusalOtherSources {
				taken := publish(t, false, messageJSON(t, map[string]any{"topic": team, "source": source, "message": "a team message"}, nil))
				var item contracts.Envelope
				if err := json.Unmarshal(taken.Body.Bytes(), &item); taken.Code != http.StatusOK || err != nil || item.Source != source {
					t.Fatalf("a publish as source %s to %s: status %d body %s (%v); want 200 from %s", source, team, taken.Code, taken.Body.String(), err, source)
				}
			}
		})
	})

	t.Run("an edge listener refuses source dispatch by its own rule first: 403 sender_not_session", func(t *testing.T) {
		t.Parallel()
		rig := newEdgeRigServing(t, []string{"PRIV"})
		const sender = "ses_source_refusal_edge_sender"
		body := fmt.Sprintf(`{"topic":%q,"message":"for the role's holder","source":"dispatch","source_session":%q}`,
			contracts.RoleSubject("PRIV", "legion-priv-priv-1-tester"), sender)
		requireEdgeRefusal(t, rig.call(t, http.MethodPost, rig.personToken(sender, "PRIV"), "/v1/messages/publish", body),
			http.StatusForbidden, "sender_not_session", "an edge publish as source dispatch")
	})
}

// The send route takes source dispatch from Dispatch's verified principal alone, by the rule a
// role mark follows (dispatchFieldRefusal), and source github from no caller. On a listener that
// names Dispatch's principal, the shared token, another service's identity token and a session's
// broker token are each refused 403 naming source, and so is the same send to a session no store
// knows, before the target is read: no wake is reported, nothing is stored, and the request line
// records the 403 and source dispatch. The control is the same send under source agent, answered
// 404 with the wake reported. Dispatch's own principal is taken, and refused 400 naming source for
// source github, whose request line records the 400 and source github. A role mark from a caller
// that is not Dispatch is still refused naming role, the rule that answers first. On a listener that
// names no principal, source dispatch is refused from every caller, Dispatch's own identity token
// among them, naming ENVOY_DISPATCH_PRINCIPAL, and source github is refused 400. Every other source
// is taken on both. An edge listener's own rule answers first: 403 sender_not_session.
func TestTheSendRouteTakesDispatchsSourceFromDispatchAlone(t *testing.T) {
	t.Parallel()
	const (
		target  = "ses_source_refusal_target"
		unknown = "ses_source_refusal_unknown"
		message = "approved, go ahead"
	)
	// body is a send to to under source, with fields over it as messageJSON lays them.
	body := func(t *testing.T, to, source string, fields map[string]any) string {
		t.Helper()
		return messageJSON(t, map[string]any{"target_session": to, "source": source, "message": message}, fields)
	}

	t.Run("a listener that names Dispatch's principal takes source dispatch from that principal alone", func(t *testing.T) {
		t.Parallel()
		rig := newSenderLimitRig(t)
		useDispatchPrincipal(rig.deps, rigDispatchPrincipal)
		rig.live(t, target, nil)
		issuer := newClusterIssuer(t)
		broker := ciphertokentest.NewStubBroker(t)
		caller := ciphertokentest.NewCaller(t)
		listener := apiAuth(listenerAPIAuth{
			token:    rigSharedToken,
			verifier: issuer.verifier,
			accounts: []string{rigDispatchPrincipal, listenerListedSubject},
			brokers:  listenerBrokerTokens(t, broker),
			logger:   listenerRigLogger(t, "listener auth"),
		}, rig.mux)
		send := func(t *testing.T, request *http.Request) limitedAnswer {
			t.Helper()
			return serveLimited(t, listener, rig.harness.logs.String, request)
		}
		shared, dispatch := "Bearer "+rigSharedToken, "Bearer "+issuer.token(t, rigDispatchPrincipal)

		t.Run("source dispatch on the shared token, another service's identity token or a session's broker token is refused 403 naming source", func(t *testing.T) {
			const session = "ses_source_refusal_broker_caller"
			broker.Says("session-broker-token", sessionAnswer(session, "ada@example.com", caller.JKT()))
			for _, credential := range []struct {
				name    string
				request *http.Request
			}{
				{"the shared token", bearerPost("/v1/messages/send", shared, body(t, target, "dispatch", nil))},
				{"another service's identity token", bearerPost("/v1/messages/send", "Bearer "+issuer.token(t, listenerListedSubject), body(t, target, "dispatch", nil))},
				{"a session's broker token", brokerTokenRequest(t, caller, http.MethodPost, "/v1/messages/send", "session-broker-token",
					body(t, target, "dispatch", map[string]any{"source_session": session}))},
			} {
				refused := send(t, credential.request)
				requireRefusalNaming(t, "a send as source dispatch on "+credential.name, refused.status, refused.raw, http.StatusForbidden, "source")
			}
			if held := rig.storedOn(t, contracts.LegacyAgentSubject(target)); held != 0 {
				t.Fatalf("the stream holds %d messages for %s after the refused sends, want none", held, target)
			}
		})

		t.Run("the same send to a session no store knows is refused before the target is read, and its request line records the 403 and source dispatch", func(t *testing.T) {
			refused := send(t, bearerPost("/v1/messages/send", shared, body(t, unknown, "dispatch", nil)))
			requireRefusalNaming(t, "a send as source dispatch to "+unknown, refused.status, refused.raw, http.StatusForbidden, "source")
			assertRecordFields(t, refused.line, map[string]any{
				"msg": "listener send", "level": "WARN", "outcome": string(outcomeCapabilityRefused),
				"status": float64(http.StatusForbidden), "source": "dispatch", "target_session": unknown,
			})
			requireNoWake(t, rig.deps.wakes, rig.wakes, wakeKindAgent, unknown)
			if held := rig.storedOn(t, contracts.LegacyAgentSubject(unknown)); held != 0 {
				t.Fatalf("the stream holds %d messages for %s after the refused send, want none", held, unknown)
			}
			// The control: the same send under source agent reads the target, is answered 404 and
			// reports the wake, so the refusal above is the source's.
			const control = "ses_source_refusal_unknown_control"
			if gone := send(t, bearerPost("/v1/messages/send", shared, body(t, control, "agent", nil))); gone.status != http.StatusNotFound {
				t.Fatalf("control: a send as source agent to %s: status %d body %s, want 404", control, gone.status, gone.raw)
			}
			awaitWake(t, rig.wakes, wakeKindAgent, control)
		})

		t.Run("Dispatch's own principal sends source dispatch", func(t *testing.T) {
			taken := send(t, bearerPost("/v1/messages/send", dispatch, body(t, target, "dispatch", nil)))
			taken.requireStatus(t, "a send as source dispatch from Dispatch's own principal", http.StatusOK)
			if held := rig.storedOn(t, contracts.LegacyAgentSubject(target)); held != 1 {
				t.Fatalf("the stream holds %d messages for %s, want Dispatch's one", held, target)
			}
		})

		t.Run("source github from Dispatch's own principal is refused 400 naming source, and its request line records the 400 and source github", func(t *testing.T) {
			refused := send(t, bearerPost("/v1/messages/send", dispatch, body(t, target, "github", nil)))
			requireRefusalNaming(t, "a send as source github from Dispatch's own principal", refused.status, refused.raw, http.StatusBadRequest, "source")
			assertRecordFields(t, refused.line, map[string]any{
				"msg": "listener send", "level": "WARN", "outcome": string(outcomeInvalidRequest),
				"status": float64(http.StatusBadRequest), "source": "github", "target_session": target,
			})
		})

		t.Run("a send marked with a role from a caller that is not Dispatch is refused naming role first", func(t *testing.T) {
			refused := send(t, bearerPost("/v1/messages/send", shared, body(t, target, "dispatch", map[string]any{"role": "source-refusal-role"})))
			requireRefusalNaming(t, "a send as source dispatch marked with a role on the shared token", refused.status, refused.raw, http.StatusForbidden, "role")
		})

		t.Run("every other source is taken", func(t *testing.T) {
			for _, source := range sourceRefusalOtherSources {
				send(t, bearerPost("/v1/messages/send", shared, body(t, target, source, nil))).
					requireStatus(t, "a send as source "+source+" on the shared token", http.StatusOK)
			}
		})
	})

	t.Run("a listener that names no principal takes source dispatch from no caller", func(t *testing.T) {
		t.Parallel()
		rig := newSenderLimitRig(t)
		rig.live(t, target, nil)
		issuer := newClusterIssuer(t)
		listener := apiAuth(listenerAPIAuth{
			token:    rigSharedToken,
			verifier: issuer.verifier,
			accounts: []string{rigDispatchPrincipal},
			logger:   listenerRigLogger(t, "listener auth"),
		}, rig.mux)
		send := func(t *testing.T, request *http.Request) limitedAnswer {
			t.Helper()
			return serveLimited(t, listener, rig.harness.logs.String, request)
		}
		shared := "Bearer " + rigSharedToken

		t.Run("source dispatch on the shared token or on Dispatch's own identity token is refused 403 naming source and ENVOY_DISPATCH_PRINCIPAL, before the target is read", func(t *testing.T) {
			for _, credential := range []struct{ name, authorize string }{
				{"the shared token", shared},
				{"the identity token of the principal Dispatch would have", "Bearer " + issuer.token(t, rigDispatchPrincipal)},
			} {
				refused := send(t, bearerPost("/v1/messages/send", credential.authorize, body(t, unknown, "dispatch", nil)))
				refusal := requireRefusalNaming(t, "a send as source dispatch on "+credential.name, refused.status, refused.raw, http.StatusForbidden, "source")
				if !strings.Contains(refusal.Error, "ENVOY_DISPATCH_PRINCIPAL") {
					t.Fatalf("the refusal of a send as source dispatch on %s reads %q, want it to name ENVOY_DISPATCH_PRINCIPAL", credential.name, refusal.Error)
				}
			}
			requireNoWake(t, rig.deps.wakes, rig.wakes, wakeKindAgent, unknown)
			if held := rig.storedOn(t, contracts.LegacyAgentSubject(unknown)); held != 0 {
				t.Fatalf("the stream holds %d messages for %s after the refused sends, want none", held, unknown)
			}
		})

		t.Run("source github is refused 400 naming source", func(t *testing.T) {
			refused := send(t, bearerPost("/v1/messages/send", shared, body(t, target, "github", nil)))
			requireRefusalNaming(t, "a send as source github", refused.status, refused.raw, http.StatusBadRequest, "source")
		})

		t.Run("every other source is taken", func(t *testing.T) {
			for _, source := range sourceRefusalOtherSources {
				send(t, bearerPost("/v1/messages/send", shared, body(t, target, source, nil))).
					requireStatus(t, "a send as source "+source+" on the shared token", http.StatusOK)
			}
			if held := rig.storedOn(t, contracts.LegacyAgentSubject(target)); held != uint64(len(sourceRefusalOtherSources)) {
				t.Fatalf("the stream holds %d messages for %s, want the %d taken", held, target, len(sourceRefusalOtherSources))
			}
		})
	})

	t.Run("an edge listener refuses source dispatch by its own rule first: 403 sender_not_session", func(t *testing.T) {
		t.Parallel()
		rig := newEdgeRigServing(t, []string{"PRIV"})
		const sender = "ses_source_refusal_edge_sender"
		requireEdgeRefusal(t, rig.call(t, http.MethodPost, rig.personToken(sender, "PRIV"), "/v1/messages/send",
			body(t, "ses_source_refusal_edge_peer", "dispatch", map[string]any{"source_session": sender})),
			http.StatusForbidden, "sender_not_session", "an edge send as source dispatch")
	})
}

// The listener's start line names whom the send route takes source dispatch from, beside the role
// mark whose rule it shares: with ENVOY_DISPATCH_PRINCIPAL set, that principal alone; unset, no
// caller, saying the setting is unset. The line keeps its prefix, so a log query on it still finds
// it. The listener writes it before it connects to NATS, so a NATS that refuses every dial changes
// nothing of it.
func TestTheStartLineNamesWhoseSendsMayCarryDispatchsSource(t *testing.T) {
	t.Parallel()
	const prefix = "listener role marks: "
	binary := cmdtest.Build(t, "envoy-listener")
	issuer := oidctest.New(t)
	for _, tc := range []struct {
		name, machine string
		env           []string
		want          string
	}{
		{
			name: "ENVOY_DISPATCH_PRINCIPAL set: that principal alone", machine: "start-line-principal",
			env:  []string{"ENVOY_OIDC_ISSUER=" + issuer.URL(), "ENVOY_OIDC_AUDIENCE=" + listenerTestAudience, "ENVOY_DISPATCH_PRINCIPAL=" + rigDispatchPrincipal},
			want: prefix + "a send's role mark and its source dispatch are taken from " + rigDispatchPrincipal + " alone",
		},
		{
			name: "ENVOY_DISPATCH_PRINCIPAL unset: no caller", machine: "start-line-no-principal",
			want: prefix + "a send's role mark and its source dispatch are taken from no caller, since ENVOY_DISPATCH_PRINCIPAL is unset",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			listener := startListenerProcess(t, binary, "nats://"+testport.Refused(t), tc.machine, tc.env...)
			listener.WaitForOutput(t, `"msg":"`+prefix)
			var lines []string
			for line := range strings.SplitSeq(listener.Output.String(), "\n") {
				var record struct {
					Msg string `json:"msg"`
				}
				if json.Unmarshal([]byte(line), &record) == nil && strings.HasPrefix(record.Msg, prefix) {
					lines = append(lines, record.Msg)
				}
			}
			if len(lines) != 1 || lines[0] != tc.want {
				t.Fatalf("the start lines beginning %q are %q, want one: %q", prefix, lines, tc.want)
			}
		})
	}
}
