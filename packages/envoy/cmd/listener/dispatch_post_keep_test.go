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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/ciphertoken/ciphertokentest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/legionclaim"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/listenerwire"
)

// Dispatch's message or mention for a role no session holds, whose Legion agent registry holds no
// entry for the role while its project answers, is published on the role's topic for the role's
// first holder (publishForRole in cybermonklabs/legion#2230). It names no source session, and
// names the Dispatch post it delivers (listenerwire.PublishRequest.DispatchPost), which the
// listener takes from Dispatch's own principal alone: such a copy is kept, wakes the role, reaches
// the role's first holder, and ends with an expiry notice to Dispatch rather than a dead letter.

// deliveredPost is the Dispatch post these tests' publishes deliver.
var deliveredPost = listenerwire.DispatchPost{Kind: listenerwire.DispatchPostMessage, ID: "6f1c2b9a-4d3e-4f5a-8b7c-9d0e1f2a3b4c"}

// dispatchRolePublish is the body of Dispatch's publish of its delivery of deliveredPost for
// role's first holder, with the fields Dispatch's listener client writes for it (PublishToRole and
// deliveryBody in cybermonklabs/legion#2230): from dispatch, naming no source session, the
// delivery's frame whole as its payload, the key the post and the delivery mode make,
// expects_reply optional, on role's topic, keep written out, and the post.
func dispatchRolePublish(role string) listenerwire.PublishRequest {
	post := deliveredPost
	return listenerwire.PublishRequest{
		MessageBody: listenerwire.MessageBody{
			Source: "dispatch", Message: "For the role's first holder",
			Payload: new(`{"delivery":{"attempt":1,"mode":"btw"}}`), IdempotencyKey: deliveredPost.ID + ":btw",
			ExpectsReply: json.RawMessage(`"optional"`),
		},
		Topic:        contracts.RoleTopicPrefix + role,
		Keep:         new(true),
		DispatchPost: &post,
	}
}

// publishAs is one POST /v1/messages/publish of body to handler, as a client on this machine sends
// it, presenting authorize as its Authorization header when it is not empty.
func publishAs(handler http.Handler, body []byte, authorize string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", bytes.NewReader(body))
	request.Host = "127.0.0.1:9020"
	request.Header.Set("Content-Type", "application/json")
	if authorize != "" {
		request.Header.Set("Authorization", authorize)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

// refusedForDispatchPost fails the test unless response is the 403 naming the field dispatch_post.
func refusedForDispatchPost(t *testing.T, what string, response *httptest.ResponseRecorder) {
	t.Helper()
	requireRefusalNaming(t, what, response.Code, response.Body.String(), http.StatusForbidden, dispatchPostField)
}

// Dispatch's delivery to a Legion role no session holds and the registry holds no entry for,
// while its project answers, is published over HTTP on Dispatch's projected token to the real
// publish route behind its real API auth, in the body Dispatch's listener client writes for it
// (dispatchRolePublish): answered 202 kept, the kept copy naming no source session and naming the
// post as its source_event_id, the role's wake reported, and the session that claims the role
// first handed the copy once. The same body from any other caller cannot name the post: the shared
// token, a session's broker token, another service's identity token, and Dispatch's own token at a
// listener that names no Dispatch principal are each answered 403 naming dispatch_post, and
// nothing is kept for any of them. The same publish from Dispatch's principal with no post, under
// source dispatch, is the 400 naming source that every publish under that source gets
// (publisherSourceRefusal), and keeps nothing. The control is the rule for every publish that
// names no post: a publish that names no post and no source session is answered 404, and nothing
// is kept, here Dispatch's principal's under source agent.
func TestADispatchDeliveryToARolesFirstHolderIsKeptOnDispatchsPrincipalAlone(t *testing.T) {
	t.Parallel()
	d, client := keptRoleDeps(t)
	useDispatchPrincipal(d, rigDispatchPrincipal)
	withLegionAgent(t, d, legionAgentEntry("ses_post_other_role", "INFRA-300", "reviewer"))
	wakes := reportWakes(t, d)
	role := legionclaim.RoleToken("infra", "INFRA-301", "planner")
	control := legionclaim.RoleToken("infra", "INFRA-302", "planner")

	broker := ciphertokentest.NewStubBroker(t)
	accountFile := filepath.Join(t.TempDir(), "listener-account-token")
	if err := os.WriteFile(accountFile, []byte("listener-account-token\n"), 0o600); err != nil {
		t.Fatalf("write the listener's own account token: %v", err)
	}
	tokens := newBrokerTokens(listenerBrokerConfig{BrokerURL: broker.Server.URL, AccountTokenFile: accountFile, Origin: listenerBrokerOrigin})
	if err := tokens.open(t.Context(), d.client.Conn, 1); err != nil {
		t.Fatalf("open the spent-proof bucket: %v", err)
	}
	issuer := newClusterIssuer(t)
	routes := http.NewServeMux()
	routes.Handle("/v1/messages/publish", publishHandler(d, listenerRigLogger(t, "listener")))
	listener := apiAuth(listenerAPIAuth{
		token:    rigSharedToken,
		verifier: issuer.verifier,
		accounts: []string{rigDispatchPrincipal, listenerListedSubject},
		brokers:  tokens,
		logger:   listenerRigLogger(t, "listener auth"),
	}, routes)
	dispatchToken := issuer.token(t, rigDispatchPrincipal)
	body, err := json.Marshal(dispatchRolePublish(role))
	if err != nil {
		t.Fatal(err)
	}

	const brokerSession = "ses_post_broker_caller"
	caller := ciphertokentest.NewCaller(t)
	broker.Says("session-broker-token", sessionAnswer(brokerSession, "ada@example.com", caller.JKT()))
	fromSession := httptest.NewRecorder()
	listener.ServeHTTP(fromSession, brokerTokenRequest(t, caller, http.MethodPost, "/v1/messages/publish", "session-broker-token", string(body)))
	refusedForDispatchPost(t, "the publish from a session's broker token", fromSession)
	refusedForDispatchPost(t, "the publish on the shared token", publishAs(listener, body, "Bearer "+rigSharedToken))
	refusedForDispatchPost(t, "the publish from another service's identity token",
		publishAs(listener, body, "Bearer "+issuer.token(t, listenerListedSubject)))
	unconfigured := *d
	useDispatchPrincipal(&unconfigured, "")
	unconfiguredRoutes := http.NewServeMux()
	unconfiguredRoutes.Handle("/v1/messages/publish", publishHandler(&unconfigured, listenerRigLogger(t, "unconfigured listener")))
	refusedForDispatchPost(t, "the publish on Dispatch's token to a listener that names no Dispatch principal",
		publishAs(apiAuth(listenerAPIAuth{verifier: issuer.verifier, logger: listenerRigLogger(t, "unconfigured listener auth")}, unconfiguredRoutes),
			body, "Bearer "+dispatchToken))
	assertNothingKept(t, client, role)

	// With no post, the publish under source dispatch is refused for its source, even from
	// Dispatch's principal, and keeps nothing.
	unnamed := dispatchRolePublish(control)
	unnamed.DispatchPost = nil
	plain, err := json.Marshal(unnamed)
	if err != nil {
		t.Fatal(err)
	}
	refused := publishAs(listener, plain, "Bearer "+dispatchToken)
	requireRefusalNaming(t, "Dispatch's publish under source dispatch naming no post", refused.Code, refused.Body.String(), http.StatusBadRequest, "source")
	assertNothingKept(t, client, control)

	// Control: a publish that names no post and no source session is answered 404, and nothing is
	// kept, here Dispatch's principal's under source agent.
	unnamed.Source = "agent"
	asAgent, err := json.Marshal(unnamed)
	if err != nil {
		t.Fatal(err)
	}
	if refused := publishAs(listener, asAgent, "Bearer "+dispatchToken); refused.Code != http.StatusNotFound {
		t.Fatalf("control: Dispatch's publish as agent naming no post and no source session: status %d body %s, want 404", refused.Code, refused.Body.String())
	}
	assertNothingKept(t, client, control)

	server := httptest.NewServer(listener)
	t.Cleanup(server.Close)
	request, err := http.NewRequestWithContext(testwait.Context(t), http.MethodPost, server.URL+"/v1/messages/publish", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(listenerwire.ReadsHeader, listenerwire.ReadsKeyTaken)
	request.Header.Set("Authorization", "Bearer "+dispatchToken)
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatalf("Dispatch's publish for the role's first holder: %v", err)
	}
	answered, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatalf("read the answer to Dispatch's publish for the role's first holder: %v", err)
	}
	var result listenerwire.PublishResponse
	if err := json.Unmarshal(answered, &result); response.StatusCode != http.StatusAccepted || err != nil ||
		!result.Kept || result.KeptUntil == 0 || result.EventID == "" {
		t.Fatalf("Dispatch's publish for the role's first holder: status %d body %s (%v); want 202 kept, naming the copy and kept_until",
			response.StatusCode, answered, err)
	}
	kept := waitForKeptRoleMessage(t, client, role, result.EventID)
	if kept.Source != "dispatch" || kept.SourceSession != "" || kept.SourceEventID != bus.DispatchPostEventID(deliveredPost) {
		t.Fatalf("the kept copy is from %q, session %q, source event %q; want Dispatch's, naming no session and the post %q",
			kept.Source, kept.SourceSession, kept.SourceEventID, bus.DispatchPostEventID(deliveredPost))
	}
	ctx := testwait.Context(t)
	keptCopy, err := client.LastStoredMessage(ctx, bus.KeptRoleSubject(role))
	if err != nil {
		t.Fatalf("read role %s's kept copy: %v", role, err)
	}
	awaitWake(t, wakes, wakeKindRole, role)

	const holder = "ses_post_first_holder"
	frames := startStandIn(t, testnats.URL(t), holder)
	if err := d.sessions.Put(holder, session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true, Capabilities: []string{"aside", "btw", "steer"}}); err != nil {
		t.Fatalf("register the role's first holder: %v", err)
	}
	claim := func(what string) {
		t.Helper()
		if claimed := postRoleClaim(roleSetHandler(d, "test-machine", logging.New("test")), holder, role, "", false); claimed.Code != http.StatusOK {
			t.Fatalf("%s claim of %s: status %d, body %s", what, role, claimed.Code, claimed.Body.String())
		}
	}
	claim("first")
	forwarded := expectFrames(t, frames, 1)[0]
	if forwarded.EventID != result.EventID || forwarded.SourceEventID != kept.SourceEventID {
		t.Fatalf("the first holder received event %s (source event %s), want the kept %s", forwarded.EventID, forwarded.SourceEventID, result.EventID)
	}
	// What keeps a second claim from forwarding the copy again is the cursor the first claim's
	// handover leaves: past the copy, with no claim of it outstanding. It is read once that
	// handover is over.
	awaitKeptHandoversIdle(t, d.delivery, role)
	cursor, err := client.ReadKeptRoleCursor(ctx, role)
	if err != nil {
		t.Fatalf("read role %s's drain cursor: %v", role, err)
	}
	if cursor.Cursor.Kept < keptCopy.Sequence || cursor.Cursor.Claiming != 0 {
		t.Fatalf("role %s's drain cursor after the first claim's handover is %+v, want it past the kept copy at %d with no claim outstanding",
			role, cursor.Cursor, keptCopy.Sequence)
	}
	claim("second")
	// Once the second claim's handover is over too, the holder's agent subject holds every forward
	// either handover stored, and a marker published after them on the client they forward on
	// reaches the stand-in before any frame they did not send.
	awaitKeptHandoversIdle(t, d.delivery, role)
	if count := storedForwards(t, client, contracts.LegacyAgentSubject(holder)); count != 1 {
		t.Fatalf("the stream holds %d messages on %s's agent subject after two claims of %s, want the one forward of the kept copy", count, holder, role)
	}
	noFurtherFrame(t, client.Conn, holder, frames)
}

// Dispatch's own principal publishing a post that is no delivery Dispatch makes for a role's first
// holder is answered 400 naming dispatch_post (refuseDispatchPost), and nothing is kept for the
// role: one row for each thing such a delivery must be, each the kept body (dispatchRolePublish)
// with that one thing changed - a topic that is not a role's, a source other than dispatch, a
// source_session named, and a post that is no comment or message or whose id is no UUID in lower
// case. The control is the kept body itself, for a role of its own, answered 202 and kept, so the
// rows' refusals are their own change's and not the rig's.
func TestRefuseDispatchPostRejectsInvalidPublishesWith400(t *testing.T) {
	t.Parallel()
	d, client := keptRoleDeps(t)
	useDispatchPrincipal(d, rigDispatchPrincipal)
	withLegionAgent(t, d, legionAgentEntry("ses_post_400_other_role", "INFRA-310", "reviewer"))
	// publish is one POST /v1/messages/publish of request whose credential proved Dispatch's own
	// principal, as the API auth hands such a request to the route.
	publish := func(t *testing.T, request listenerwire.PublishRequest) *httptest.ResponseRecorder {
		t.Helper()
		body, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		r := postJSON("/v1/messages/publish", string(body))
		r = r.WithContext(withVerifiedPrincipal(r.Context(), rigDispatchPrincipal))
		recorder := httptest.NewRecorder()
		publishHandler(d, listenerRigLogger(t, "listener")).ServeHTTP(recorder, r)
		return recorder
	}

	control := legionclaim.RoleToken("infra", "INFRA-311", "planner")
	answered := publish(t, dispatchRolePublish(control))
	var kept listenerwire.PublishResponse
	if err := json.Unmarshal(answered.Body.Bytes(), &kept); answered.Code != http.StatusAccepted || err != nil || !kept.Kept {
		t.Fatalf("control: Dispatch's delivery for the role's first holder: status %d body %s (%v); want 202 kept", answered.Code, answered.Body.String(), err)
	}
	waitForKeptRoleMessage(t, client, control, kept.EventID)

	for i, row := range []struct {
		name   string
		change func(*listenerwire.PublishRequest)
	}{
		{"a topic that is not a role's", func(p *listenerwire.PublishRequest) { p.Topic = contracts.AgentTopicPrefix + "ses_post_400_target" }},
		{"a source other than dispatch", func(p *listenerwire.PublishRequest) { p.Source = "agent" }},
		{"a source_session named", func(p *listenerwire.PublishRequest) { p.SourceSession = "ses_post_400_sender" }},
		{"a post that is no comment or message", func(p *listenerwire.PublishRequest) {
			p.DispatchPost = &listenerwire.DispatchPost{Kind: "issue", ID: deliveredPost.ID}
		}},
		{"a post whose id is no UUID in lower case", func(p *listenerwire.PublishRequest) {
			p.DispatchPost = &listenerwire.DispatchPost{Kind: deliveredPost.Kind, ID: strings.ToUpper(deliveredPost.ID)}
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			role := legionclaim.RoleToken("infra", fmt.Sprintf("INFRA-%d", 312+i), "planner")
			request := dispatchRolePublish(role)
			row.change(&request)
			refused := publish(t, request)
			var refusal listenerwire.APIError
			if err := json.Unmarshal(refused.Body.Bytes(), &refusal); refused.Code != http.StatusBadRequest || err != nil ||
				!slices.Equal(refusal.Expected, []string{"dispatch_post"}) {
				t.Fatalf("status %d body %s (%v); want 400 naming the field dispatch_post", refused.Code, refused.Body.String(), err)
			}
			assertNothingKept(t, client, role)
		})
	}
}

// keptForDispatch publishes, through l's publish route on Dispatch's own principal, Dispatch's
// delivery of post to role in the delivery mode the payload names, and fails unless the route
// answered 202 kept. It returns the copy the role's kept lane holds for it.
func (r *hourRig) keptForDispatch(l *hourListener, role, mode string) laneCopy {
	r.t.Helper()
	useDispatchPrincipal(l.route, rigDispatchPrincipal)
	body, err := json.Marshal(listenerwire.PublishRequest{
		MessageBody: listenerwire.MessageBody{
			Source: "dispatch", Message: "A person's message for the role's first holder",
			Payload: new(`{"delivery":{"attempt":1,"mode":"` + mode + `"}}`), IdempotencyKey: deliveredPost.ID + ":" + mode,
		},
		Topic:        contracts.RoleTopicPrefix + role,
		Keep:         new(true),
		DispatchPost: &deliveredPost,
	})
	if err != nil {
		r.t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	request = request.WithContext(withVerifiedPrincipal(request.Context(), rigDispatchPrincipal))
	recorder := httptest.NewRecorder()
	publishHandler(l.route, logging.New("test")).ServeHTTP(recorder, request)
	var answer hourAnswer
	if recorder.Code != http.StatusAccepted || json.Unmarshal(recorder.Body.Bytes(), &answer) != nil || !answer.Kept {
		r.t.Fatalf("Dispatch's delivery to role %s: status %d, body %s; want 202 kept", role, recorder.Code, recorder.Body.String())
	}
	return r.copyOf(role, answer.EventID)
}

// assertDeliveryNoticeOf fails unless notices is the one expiry notice of held, the copy of
// Dispatch's delivery of deliveredPost on role's kept lane, naming the post as its source event
// and stored under the copy's own message id, and saying that the copy's forward may have reached
// a holder exactly when forwardUnconfirmed is set.
func assertDeliveryNoticeOf(t *testing.T, notices []storedNotice, role string, held laneCopy, forwardUnconfirmed bool) {
	t.Helper()
	if len(notices) != 1 {
		t.Fatalf("the stream holds %d expiry notices for role %s, want the delivery's one: %+v", len(notices), role, notices)
	}
	got := notices[0].notice
	if got.EventID != held.item.EventID || got.SourceEventID != bus.DispatchPostEventID(deliveredPost) || got.Role != role ||
		got.DedupeKey != held.item.DedupeKey || got.Sequence != held.sequence || got.KeptAt != held.stored.UnixMilli() {
		t.Fatalf("the expiry notice is %+v, want the copy %s at %d naming the post %q", got, held.item.EventID, held.sequence, bus.DispatchPostEventID(deliveredPost))
	}
	if got.ForwardUnconfirmed != forwardUnconfirmed {
		t.Fatalf("the expiry notice says forward_unconfirmed %t, want %t: %+v", got.ForwardUnconfirmed, forwardUnconfirmed, got)
	}
	if post, ok := bus.ParseDispatchPostEventID(got.SourceEventID); !ok || post != deliveredPost {
		t.Fatalf("the expiry notice's source event %q names %+v (%t), want the post %+v", got.SourceEventID, post, ok, deliveredPost)
	}
	if want := bus.KeptExpiryMsgID(role, held.sequence); notices[0].stored.MsgID != want {
		t.Fatalf("the expiry notice is stored under message id %q, want %q", notices[0].stored.MsgID, want)
	}
}

// A copy of Dispatch's delivery of a post that the publish route kept names no source session, so
// the walk that ends it sends no dead letter: it tells Dispatch with one expiry notice on the
// role's expiry subject naming the copy and the post, under the copy's own message id, which
// Dispatch settles the delivery's attempt by. It does so at the end of the copy's hour, for a copy
// no walk reached for hours as for any, and inside the hour when the role's live holder does not
// take the copy's delivery mode, so the attempt does not wait queued for good. The copy is the
// listener's own (kept_by listener). At this change's base the route answers such a publish 404,
// keeping nothing, and a walk tells nobody of a listener copy that names no session.
func TestADispatchDeliverysKeptCopyEndsWithANoticeToDispatch(t *testing.T) {
	t.Parallel()
	t.Run("a the copy's hour ends: one notice naming the post, and no dead letter", func(t *testing.T) {
		rig := newHourRig(t)
		const role = "hour-delivery-told"
		held := rig.keptForDispatch(rig.listeners[0], role, "btw")
		if held.item.SourceSession != "" {
			t.Fatalf("the kept copy names source session %q, want none", held.item.SourceSession)
		}
		rig.sweep()
		if notices := rig.expiryNotices(role); len(notices) != 0 {
			t.Fatalf("inside the copy's hour the stream holds expiry notices %+v, want none", notices)
		}

		rig.moveClock(time.Hour + time.Minute)
		rig.sweep()
		rig.waitPassed(role, held.sequence)
		rig.waitReported(role, expiryNoticeLine, 1)
		rig.sweep()

		assertDeliveryNoticeOf(t, rig.expiryNotices(role), role, held, false)
		if letters := rig.envoyLetters(); len(letters) != 0 {
			t.Fatalf("the stream holds dead letters %+v, want none", letters)
		}
		if stored := rig.count(expiryNoticesStored); stored != 1 {
			t.Fatalf("envoy_role_kept_expiry_notices_total counts %d stored, want one", stored)
		}
		if drops := rig.count(hourExpired); drops != 1 {
			t.Fatalf("%s is %d, want the one copy, kept by the listener", hourExpired, drops)
		}
		if lines := rig.lines(expiryNoticeLine, map[string]any{"role": role, "event_id": held.item.EventID}); len(lines) != 1 || lines[0]["kept_by"] != keptByListener {
			t.Fatalf("the notice lines are %v, want one naming kept_by %s", lines, keptByListener)
		}
	})

	t.Run("b a copy no walk reached until its hour had ended more than an hour before is told to Dispatch all the same", func(t *testing.T) {
		rig := newHourRig(t)
		const role = "hour-delivery-stale"
		held := rig.keptForDispatch(rig.listeners[0], role, "btw")
		// Every claim reads older than bus.KeptRoleClaimWindow under the clock moved 3 h on, so the
		// second listener's guard is held for the row and one walk judges the copy, as row (b) of
		// TestAnOutboxCopyWhoseHourEndsIsToldToDispatch holds it.
		release, taken := rig.listeners[1].cfg.roleKeepDrains.hold(context.Background(), role)
		if !taken {
			t.Fatalf("take role %s's handover guard on the second listener", role)
		}
		defer release()
		awaitKeptHandoversIdle(t, &rig.listeners[0].cfg, role)
		rig.moveClock(3 * time.Hour)
		rig.sweep()
		rig.waitPassed(role, held.sequence)
		rig.waitReported(role, expiryNoticeLine, 1)
		rig.sweep()

		assertDeliveryNoticeOf(t, rig.expiryNotices(role), role, held, false)
		if letters := rig.envoyLetters(); len(letters) != 0 {
			t.Fatalf("the stream holds dead letters %+v, want none", letters)
		}
		if drops := rig.count(hourExpiredStale); drops != 1 {
			t.Fatalf("%s is %d, want the stale copy counted once", hourExpiredStale, drops)
		}
	})

	t.Run("c a live holder that does not take the copy's delivery mode: one notice, nothing forwarded, no dead letter", func(t *testing.T) {
		rig := newHourRig(t)
		const (
			role   = "hour-delivery-mode"
			holder = "ses_hour_delivery_mode_holder"
		)
		held := rig.keptForDispatch(rig.listeners[0], role, "steer")
		rig.sweep()
		rig.claim(rig.listeners[1], holder, role,
			session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true, Capabilities: []string{"btw"}})
		rig.waitPassed(role, held.sequence)
		rig.waitReported(role, expiryNoticeLine, 1)
		rig.sweep()

		assertDeliveryNoticeOf(t, rig.expiryNotices(role), role, held, false)
		if lines := rig.lines(hourModeLine, map[string]any{"role": role, "event_id": held.item.EventID}); len(lines) != 1 {
			t.Fatalf("the copy's refusal for its delivery mode is logged %d times, want once: %v", len(lines), lines)
		}
		if stored := rig.envelopesOn(contracts.LegacyAgentSubject(holder)); len(stored) != 0 {
			t.Fatalf("the holder's agent subject holds %+v, want nothing", stored)
		}
		if letters := rig.envoyLetters(); len(letters) != 0 {
			t.Fatalf("the stream holds dead letters %+v, want none", letters)
		}
		if drops := rig.count(hourExpired); drops != 0 {
			t.Fatalf("%s is %d, want no expired copy: the copy ended inside its hour", hourExpired, drops)
		}
	})
}

// writeForwardClaim writes onto role's drain cursor the claim a walk leaves when it ends after it
// claimed the copy stored at seq to forward it and before it confirmed the forward: the stream may
// hold that forward, so the copy may have reached the session that held the role then.
func (r *hourRig) writeForwardClaim(role string, seq uint64) {
	r.t.Helper()
	current, err := r.client().ReadKeptRoleCursor(r.ctx, role)
	if err != nil {
		r.t.Fatalf("read role %s's drain cursor: %v", role, err)
	}
	body, err := json.Marshal(bus.KeptRoleCursor{Kept: current.Cursor.Kept, Claiming: seq})
	if err != nil {
		r.t.Fatalf("encode the forward's claim: %v", err)
	}
	if _, err := r.client().PublishCursorAt(r.ctx, bus.KeptRoleCursorSubject(role), body, current.Sequence); err != nil {
		r.t.Fatalf("write the forward's claim of the copy at %d: %v", seq, err)
	}
}

// The notice of a copy of Dispatch's delivery says whether the copy's forward may have reached a
// holder (bus.KeptCopyExpiry.ForwardUnconfirmed), however many walks took the claim over before
// the one whose confirm landed, and whichever way the copy ended: a walk claimed it to forward it
// and no walk confirmed the forward, so the stream may hold that forward, and Dispatch must not
// tell a person who retries the delivery that nothing took it. The first walk's publish of the
// notice fails with an error that can pass, so a second walk takes the claim over; the claim both
// find names the copy's end and, for a copy whose forward was claimed, the qualifier
// (keptRoleDrop.claimReason). A delivery mode refusal's claim is read back as one, so the walk
// that takes it over reports no expired copy: nothing is counted on envoy_role_kept_expired_total
// and no drop line names the keep window, though the copy's hour had not ended when it was refused.
func TestADeliverysNoticeKeepsWhatItsClaimSaidWhenAnotherWalkTakesTheClaimOver(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// refused is whether the role's live holder, which takes btw alone, refuses the copy's
		// steer, which ends the copy inside its hour; otherwise nobody holds the role and the
		// copy's hour ends.
		refused bool
		// forward is whether a walk claimed the copy to forward it and no walk confirmed that.
		forward bool
		// claim is the dead_letter value of the claim the notice's publish finds on the cursor.
		claim string
	}{
		{"the hour ends on a copy no walk claimed", false, false, "expired"},
		{"the hour ends on a copy whose forward was claimed", false, true, "expired_unconfirmed"},
		{"the holder refuses the mode of a copy no walk claimed", true, false, "delivery_mode"},
		{"the holder refuses the mode of a copy whose forward was claimed", true, true, "delivery_mode_unconfirmed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newHourRig(t)
			const (
				role   = "hour-delivery-claimed"
				holder = "ses_hour_delivery_claimed_holder"
			)
			mode := "btw"
			if tc.refused {
				mode = "steer"
			}
			held := rig.keptForDispatch(rig.listeners[0], role, mode)
			if tc.forward {
				rig.writeForwardClaim(role, held.sequence)
			}
			seam := failingOnce(role, nil)
			seam.installExpiryNotices(t, rig)
			// Holding the clock at the copy's stored time plus 30 minutes, or plus an hour and a
			// minute, makes every claim read older than bus.KeptRoleClaimWindow to the listeners the
			// moment it is written, which lets a walk take the claims over. It would let the first
			// listener's sweep take over the notice's claim while the second listener's walk
			// publishes, so the first listener's guard is held for the whole row: both walks are the
			// second listener's.
			release, taken := rig.listeners[0].cfg.roleKeepDrains.hold(context.Background(), role)
			if !taken {
				t.Fatalf("take role %s's handover guard on the first listener", role)
			}
			defer release()
			if tc.refused {
				rig.holdClock(held.stored.Add(30 * time.Minute))
			} else {
				rig.holdClock(held.stored.Add(time.Hour + time.Minute))
			}
			rig.sweep()
			if tc.refused {
				rig.claim(rig.listeners[1], holder, role,
					session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true, Capabilities: []string{"btw"}})
			}
			rig.waitPassed(role, held.sequence)
			rig.waitReported(role, expiryNoticeLine, 1)
			rig.sweep()

			assertDeliveryNoticeOf(t, rig.expiryNotices(role), role, held, tc.forward)
			for i, call := range seam.assertTakenOver(t, "expiry notice", held, 0) {
				if call.cursor.DeadLetter != tc.claim {
					t.Fatalf("call %d of the notice's publish found the claim %+v, want its dead_letter to be %q", i+1, call.cursor, tc.claim)
				}
			}
			expired, stale := rig.count(hourExpired), rig.count(hourExpiredStale)
			drops := rig.lines(hourDropLine, map[string]any{"role": role})
			if tc.refused && (expired != 0 || stale != 0 || len(drops) != 0) {
				t.Fatalf("a delivery mode refusal taken over counts %d expired and %d stale copies and logs %d drop lines %v, want none: the copy ended inside its hour",
					expired, stale, len(drops), drops)
			}
			if !tc.refused && (expired != 1 || stale != 0 || len(drops) != 1) {
				t.Fatalf("an expired copy counts %d expired and %d stale copies and logs %d drop lines %v, want one expired copy and one line",
					expired, stale, len(drops), drops)
			}
		})
	}
}

// The claim a walk writes for the notice of a copy of Dispatch's delivery (keptRoleDrop.claimReason)
// is read back by the walk that takes it over (keptCopyClaimOf) as the end it was made for, and
// that walk judges the copy as the first did, whatever its age on its own clock and whoever holds
// the role now: the notice's reason is the delivery mode or the hour, a forward that may have
// reached a holder stays a notice that says so (bus.KeptCopyExpiry.ForwardUnconfirmed), and a
// delivery mode refusal is reported as no expired copy by the walk that takes its claim over.
func TestADeliverysNoticeClaimIsTakenOverForTheReasonItWasMade(t *testing.T) {
	t.Parallel()
	const role = "delivery-claimed-role"
	stored := bus.StoredMessage{Sequence: 7, Time: time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)}
	data, err := json.Marshal(contracts.Envelope{
		EventID: "evt_delivery", Source: "dispatch", SourceEventID: bus.DispatchPostEventID(deliveredPost),
		DedupeKey: bus.PublishDedupePrefix + "claimed", Payload: `{"delivery":{"mode":"steer"}}`,
	})
	if err != nil {
		t.Fatalf("encode the copy: %v", err)
	}
	stored.Data = data
	forward := bus.KeptRoleCursor{Kept: 6, Claiming: 7}
	const refuser = "ses_delivery_claim_holder"
	// judged is the judgement of a walk for holder - refuser, a live holder that takes btw alone,
	// or none - of the copy under cursor's claim, by a clock at after the keep.
	judged := func(holder string, cursor bus.KeptRoleCursor, at time.Duration) keptCopyVerdict {
		return judgeKeptRoleCopy(listenerDeliveryHandlerConfig{}, role, holder, session.SessionEntry{Capabilities: []string{"btw"}}, stored,
			keptCopyClaimOf(cursor, stored.Sequence), func() time.Time { return stored.Time.Add(at) }, func(string, string) bool { return false })
	}
	for _, tc := range []struct {
		name      string
		holder    string
		cursor    bus.KeptRoleCursor
		at        time.Duration
		reason    deadLetterReason
		forwarded bool
		// reported is whether the walk's own judgement reports the copy: an expired copy or the
		// refusal of a holder, and not a delivery mode claim taken over.
		reported bool
		// claim is the dead_letter value the claim of that notice carries.
		claim string
	}{
		{"a copy no walk claimed, read after its hour", "", bus.KeptRoleCursor{Kept: 6}, time.Hour + time.Minute, deadLetterExpired, false, true, "expired"},
		{"a forward's claim taken over after the hour", "", forward, time.Hour + time.Minute, deadLetterExpired, true, true, "expired_unconfirmed"},
		{"a delivery mode claim taken over after the hour", "", bus.KeptRoleCursor{Kept: 6, Claiming: 7, DeadLetter: "delivery_mode"}, 3 * time.Hour, deadLetterDeliveryMode, false, false, "delivery_mode"},
		{"a delivery mode claim of a forwarded copy taken over after the hour", "", bus.KeptRoleCursor{Kept: 6, Claiming: 7, DeadLetter: "delivery_mode_unconfirmed"}, 3 * time.Hour, deadLetterDeliveryMode, true, false, "delivery_mode_unconfirmed"},
		{"a copy no walk claimed, read inside its hour for a holder that does not take its delivery mode", refuser, bus.KeptRoleCursor{Kept: 6}, 30 * time.Minute, deadLetterDeliveryMode, false, true, "delivery_mode"},
		{"a forward's claim taken over inside the hour for a holder that does not take its delivery mode", refuser, forward, 30 * time.Minute, deadLetterDeliveryMode, true, true, "delivery_mode_unconfirmed"},
	} {
		first := judged(tc.holder, tc.cursor, tc.at)
		if first.step != keptCopyExpiryNotice || first.drop.reason != tc.reason || first.drop.forwarded != tc.forwarded || (first.report != nil) != tc.reported {
			t.Fatalf("%s: judged %+v, want a notice for %s with forwarded %t and a report: %t", tc.name, first, tc.reason, tc.forwarded, tc.reported)
		}
		claimed := bus.KeptRoleCursor{Kept: 6, Claiming: 7, DeadLetter: first.drop.claimReason()}
		if claimed.DeadLetter != tc.claim {
			t.Fatalf("%s: the notice's claim names %q, want %q", tc.name, claimed.DeadLetter, tc.claim)
		}
		for _, at := range []time.Duration{59 * time.Minute, 3 * time.Hour} {
			again := judged("", claimed, at)
			if again.step != keptCopyExpiryNotice || again.drop.reason != tc.reason || again.drop.forwarded != tc.forwarded ||
				again.drop.claimReason() != tc.claim || (again.report != nil) != (tc.reason == deadLetterExpired) {
				t.Fatalf("%s: its claim taken over by a clock %s after the keep is judged %+v, want a notice for %s with forwarded %t under the claim %q, reported only for an expired copy",
					tc.name, at, again, tc.reason, tc.forwarded, tc.claim)
			}
		}
	}
}

// A walk whose forward of a copy failed releases its claim, so the role's next walk reads the copy
// at once, and the release keeps what the claim said of the copy's forward: where the walk had
// taken over a forward's claim another walk left, or its own forward may have stored the copy
// (mayHaveStored), the stream may hold a forward of it, and the release names the copy as one
// whose forward may have reached the holder (roleKeepLaneCursor.release,
// bus.KeptRoleCursor.ForwardUnconfirmed), which the next walk reads as a forward's claim
// (keptCopyClaimOf). When the hour of that copy of Dispatch's delivery then ends, the walk that
// drops it tells Dispatch so (bus.KeptCopyExpiry.ForwardUnconfirmed), and a person who retries the
// delivery is not told that nothing took it. The control is a first forward that failed storing
// nothing: its release names no forward, and its notice says none may have reached a holder. With
// the release writing only the cursor the claim replaced, the first two rows' notices say none.
func TestAReleasedForwardClaimStillSaysItsForwardMayHaveReachedAHolder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		role string
		// claimed is whether a walk before the failing one claimed the copy to forward it and
		// ended with neither its forward confirmed nor its claim released.
		claimed bool
		// failure is what the failing walk's forward answers.
		failure error
		// forwarded is whether the copy's forward may have reached a holder, which the release
		// and the notice both say.
		forwarded bool
	}{
		{"a forward's claim taken over, whose forward then fails", "released-forward-taken-over", true, errors.New("nats: connection closed"), true},
		{"a first forward that may have stored the copy", "released-forward-unacknowledged", false, fmt.Errorf("forward the copy: %w", bus.ErrUnacknowledged), true},
		{"control: a first forward that stored nothing", "released-forward-unsent", false, errors.New("nats: connection closed"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			harness := newListenerDeliveryHarness(t)
			const holder = "ses_released_forward_holder"
			item := listenerTestEnvelope(contracts.RoleTopicPrefix+tc.role, bus.PublishDedupePrefix+tc.role)
			item.Source, item.SourceEventID = "dispatch", bus.DispatchPostEventID(deliveredPost)
			if kind := bus.ClassifyKeptCopy(item); kind != bus.KeptCopyDispatchDelivery {
				t.Fatalf("the copy is kind %d, want a copy of Dispatch's delivery of a post", kind)
			}
			kept, err := keepRoleMessage(harness.config, tc.role, item)
			if err != nil {
				t.Fatalf("keep the copy of Dispatch's delivery: %v; the listener log says why:\n%s", err, harness.logs.String())
			}
			ctx := testwait.Context(t)
			if tc.claimed {
				// The cursor a walk leaves when it ends with the copy claimed to forward it,
				// written as the bytes a walk writes.
				claim := []byte(fmt.Sprintf(`{"kept":0,"claiming":%d}`, kept.sequence))
				if _, err := harness.client.PublishCursorAt(ctx, bus.KeptRoleCursorSubject(tc.role), claim, 0); err != nil {
					t.Fatalf("write the forward's claim an ended walk left: %v", err)
				}
			}
			claimRoleWith(t, harness, holder, tc.role, liveRoleActEntry)
			// walk reads role's kept lane head and walks it once with cfg, for forHolder (empty
			// for a walk with no live holder), by a clock at after now.
			walk := func(cfg listenerDeliveryHandlerConfig, forHolder string, at time.Duration) error {
				t.Helper()
				head, err := readKeptLaneHead(ctx, harness.client, tc.role)
				if err != nil || !head.left {
					t.Fatalf("read role %s's kept lane head: %+v, %v; want the copy left on it", tc.role, head, err)
				}
				_, err = walkKeptRole(ctx, cfg, tc.role, forHolder, liveRoleActEntry, head, func() time.Time { return time.Now().Add(at) })
				return err
			}

			// Inside the copy's hour, and past the window of any claim on it, the walk for the
			// live holder claims the copy to forward it, and its forward fails.
			failing := harness.config
			failing.forwardRole = inlineForward(func(string, contracts.Envelope, string, time.Duration) error { return tc.failure })
			if err := walk(failing, holder, bus.KeptRoleClaimWindow+time.Minute); !errors.Is(err, tc.failure) {
				t.Fatalf("the walk whose forward failed ended with %v, want the forward's failure %v", err, tc.failure)
			}
			released, err := harness.client.ReadKeptRoleCursor(ctx, tc.role)
			if err != nil {
				t.Fatalf("read role %s's drain cursor: %v", tc.role, err)
			}
			want := bus.KeptRoleCursor{}
			if tc.forwarded {
				want.ForwardUnconfirmed = kept.sequence
			}
			if released.Cursor != want {
				t.Fatalf("the walk's release left the drain cursor %+v, want %+v: nothing claimed, and the copy named as one whose forward may have reached the holder exactly when the stream may hold that forward",
					released.Cursor, want)
			}

			// After the copy's hour, the walk drops it and tells Dispatch.
			var notices []bus.KeptCopyExpiry
			ending := harness.config
			ending.forwardRole = inlineForward(func(string, contracts.Envelope, string, time.Duration) error {
				t.Error("a walk after the copy's hour forwarded it")
				return nil
			})
			ending.publishExpiryNotice = func(ctx context.Context, notice bus.KeptCopyExpiry) error {
				notices = append(notices, notice)
				return harness.client.PublishKeptCopyExpiry(ctx, notice)
			}
			if err := walk(ending, "", roleKeepWindow+time.Minute); err != nil {
				t.Fatalf("the walk after the copy's hour: %v\n%s", err, harness.logs.String())
			}
			if len(notices) != 1 || notices[0].Sequence != kept.sequence || notices[0].ForwardUnconfirmed != tc.forwarded {
				t.Fatalf("the walk after the copy's hour stored the notices %+v, want the one of the copy at %d with forward_unconfirmed %t",
					notices, kept.sequence, tc.forwarded)
			}
		})
	}
}
