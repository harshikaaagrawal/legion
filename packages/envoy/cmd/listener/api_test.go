package main

//ci:reads packages/contracts/fixtures/dispatch-targeted-delivery.json TestDispatchClientSendUsesListenerWireContract and TestSendHandlerRefusesUnadvertisedModeFromDerivedPayload and TestDispatchClientSendFrameModeIsGuardedEndToEnd
//ci:reads packages/contracts/fixtures/envoy-session-no-interests.json readNoInterestRecordFixture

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
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/bus/bustest"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	dispatchenvoy "github.com/sjawhar/envoy/internal/dispatch/envoy"
	"github.com/sjawhar/envoy/internal/kvwatch"
	"github.com/sjawhar/envoy/internal/legionagents"
	"github.com/sjawhar/envoy/internal/legionclaim"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/listenerwire"
)

type fakeStreamInfo struct {
	info           *nats.StreamInfo
	err            error
	stream         string
	subjectsFilter string
	calls          int
}

func (f *fakeStreamInfo) StreamInfo(stream string, opts ...nats.JSOpt) (*nats.StreamInfo, error) {
	f.calls++
	f.stream = stream
	if len(opts) > 0 {
		if request, ok := opts[0].(*nats.StreamInfoRequest); ok {
			f.subjectsFilter = request.SubjectsFilter
		}
	}
	return f.info, f.err
}

// stalledStreamInfo is a stream-info lookup that never answers until the test ends, like a
// JetStream API that has stopped responding. It hands each lookup's context over on issued as the
// lookup is issued: the context nats.go was handed (nats.ContextOpt), whose deadline is what
// nats.go bounds its own wait for the answer by, or nil for a lookup issued with none.
type stalledStreamInfo struct {
	issued  chan context.Context
	release chan struct{}
}

func (f stalledStreamInfo) StreamInfo(_ string, opts ...nats.JSOpt) (*nats.StreamInfo, error) {
	var issued context.Context
	for _, opt := range opts {
		if ctx, ok := opt.(nats.ContextOpt); ok {
			issued = ctx.Context
		}
	}
	f.issued <- issued
	<-f.release
	return &nats.StreamInfo{}, nil
}

func TestSendHandler_StampsSenderAndReturnsRecipient(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, map[string][]string{
		"ses_source": nil,
	}, []string{"ses_source", "ses_target"})
	claimRoles(t, registry, "ses_source", "reviewer", "maintainer")
	if err := sessions.Put("ses_source", session.SessionEntry{
		SelfSubscribed: true,
		MachineID:      "test-machine",
		Dir:            "/test/ses_source",
		Title:          "Release sender",
	}); err != nil {
		t.Fatalf("register source session: %v", err)
	}

	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	message := strings.Repeat("a", 161) + "\n\nsecond paragraph\n\nthird paragraph"
	requestBody, err := json.Marshal(map[string]interface{}{
		"source_session": "ses_source",
		"target_session": "ses_target",
		"message":        message,
		"in_reply_to":    "evt-parent",
		"supersedes":     "evt-old",
		"urgency":        "high",
		"expects_reply":  "required",
		"expires_at":     1757221200000,
	})
	if err != nil {
		t.Fatalf("marshal send request: %v", err)
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(string(requestBody)))

	sendHandler(state, logging.New("test")).ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("send status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	t.Logf("send success: %s", recorder.Body.String())
	responseBody := recorder.Body.Bytes()
	var response contracts.Envelope
	if err := json.Unmarshal(responseBody, &response); err != nil {
		t.Fatalf("decode send envelope: %v", err)
	}
	var metadata struct {
		Recipient string `json:"recipient"`
	}
	if err := json.Unmarshal(responseBody, &metadata); err != nil {
		t.Fatalf("decode send recipient: %v", err)
	}
	if metadata.Recipient != "ses_target" {
		t.Fatalf("recipient = %q, want ses_target", metadata.Recipient)
	}
	if response.PayloadSummary != strings.Repeat("a", 159)+"…" {
		t.Fatalf("payload_summary = %q, want 160-rune summary with ellipsis", response.PayloadSummary)
	}
	if response.Payload != message {
		t.Fatalf("payload = %q, want original message", response.Payload)
	}
	if response.InReplyTo != "evt-parent" || response.Supersedes != "evt-old" || response.Urgency != "high" || response.ExpectsReply != "required" {
		t.Fatalf("correlation fields = %+v", response)
	}
	if response.ExpiresAt == nil || *response.ExpiresAt != 1757221200000 {
		t.Fatalf("expires_at = %v, want 1757221200000", response.ExpiresAt)
	}
	if response.Sender == nil {
		t.Fatal("sender stamp is missing")
	}
	if response.Sender.SessionID != "ses_source" || response.Sender.Machine != "test-machine" || response.Sender.Cwd != "/test/ses_source" || response.Sender.Title != "Release sender" {
		t.Fatalf("sender = %+v", response.Sender)
	}
	if got := strings.Join(response.Sender.Roles, ","); got != "maintainer,reviewer" {
		t.Fatalf("sender roles = %q, want maintainer,reviewer", got)
	}
}

// TestDispatchClientSendUsesListenerWireContract keeps Dispatch's client and the
// listener's real send handler on the same JSON boundary. In particular, payload
// is an opaque JSON string on this HTTP API, rather than an embedded JSON value.
// Dispatch sends on its own identity to a listener that names its principal
// (dispatchsListener), the one caller whose send may carry source dispatch.
func TestDispatchClientSendUsesListenerWireContract(t *testing.T) {
	t.Parallel()
	publisher := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, []string{"ses_target"})
	if err := sessions.Put("ses_target", session.SessionEntry{
		SelfSubscribed: true, MachineID: "test-machine", Dir: "/test/ses_target",
		Title: "planner", Capabilities: []string{"btw"},
	}); err != nil {
		t.Fatalf("register target session: %v", err)
	}
	state := &listenerDeps{client: publisher, registry: registry, sessions: sessions}

	var wire string
	handler, tokenFile := dispatchsListener(t, state, sendHandler(state, logging.New("test")))
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("capture Dispatch send: %v", err)
		}
		wire = string(body)
		r.Body = io.NopCloser(strings.NewReader(wire))
		handler.ServeHTTP(w, r)
	}))
	defer listener.Close()
	payloadBytes, err := os.ReadFile("../../../contracts/fixtures/dispatch-targeted-delivery.json")
	if err != nil {
		t.Fatalf("read targeted delivery fixture: %v", err)
	}
	payload := string(payloadBytes)

	result, err := dispatchenvoy.New(listener.URL, dispatchenvoy.WithAccountTokenFile(tokenFile)).Send(context.Background(), dispatchenvoy.SendInput{
		TargetSession:  "ses_target",
		Message:        "Can this ship?",
		Payload:        json.RawMessage(payload),
		IdempotencyKey: "message-1:1",
		ExpectsReply:   "required",
	})
	if err != nil {
		t.Fatalf("Dispatch send through listener: %v", err)
	}
	if result.Recipient != "ses_target" || result.EnvelopeID == "" {
		t.Fatalf("send result = %#v, want listener envelope for ses_target", result)
	}
	var request struct {
		Payload      string  `json:"payload"`
		Urgency      *string `json:"urgency"`
		ExpectsReply string  `json:"expects_reply"`
	}
	if err := json.Unmarshal([]byte(wire), &request); err != nil {
		t.Fatalf("decode captured Dispatch wire request: %v", err)
	}
	if request.Payload != payload || request.Urgency != nil || request.ExpectsReply != "required" {
		t.Fatalf("captured Dispatch wire request = %s", wire)
	}
	t.Logf("targeted Dispatch send wire: %s", wire)
}

// TestSendHandlerRefusesTargetThatDoesNotAdvertiseFrameMode proves the listener refuses a
// send when the TARGETED FRAME embedded in payload's own delivery.mode names a mode the
// target session does not advertise -- reading the mode a caller actually asks the receiver
// to execute, not a separate, omittable top-level hint a caller could leave off (or set to a
// different, still-advertised mode) to bypass the guard. There is no top-level delivery field
// on the wire at all; both of a review reproducer's bypass cases -- an omitted hint, and a
// hint that disagrees with the frame -- are closed by construction because the hint does not
// exist to omit or disagree: only the frame's own mode is ever read.
func TestSendHandlerRefusesTargetThatDoesNotAdvertiseFrameMode(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	if err := sessions.Put("ses_target", session.SessionEntry{
		SelfSubscribed: true,
		MachineID:      "test-machine",
		Dir:            "/test/ses_target",
		Title:          "planner",
		Capabilities:   []string{"aside", "btw"},
	}); err != nil {
		t.Fatalf("register target session: %v", err)
	}
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	handler := sendHandler(state, logging.New("test"))
	steerFrame := `{"event":{"id":0,"issue_key":"CORE-1"},"delivery":{"attempt":1,"mode":"steer"}}`

	for name, requestJSON := range map[string]string{
		"no top-level delivery field on the wire at all": fmt.Sprintf(
			`{"target_session":"ses_target","message":"Can this ship?","payload":%s}`, mustJSONString(t, steerFrame),
		),
		"a stray unrelated field cannot override the frame": fmt.Sprintf(
			`{"target_session":"ses_target","message":"Can this ship?","payload":%s,"urgency":"high"}`, mustJSONString(t, steerFrame),
		),
	} {
		t.Run(name, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(requestJSON))
			handler.ServeHTTP(rr, req)
			if rr.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want 403 (body: %s)", rr.Code, rr.Body.String())
			}
			var response struct {
				Error string `json:"error"`
			}
			if err := json.NewDecoder(rr.Body).Decode(&response); err != nil {
				t.Fatalf("decode error response: %v", err)
			}
			if response.Error != "session ses_target (planner) does not advertise steer" {
				t.Fatalf("error = %q, want the standard does-not-advertise shape", response.Error)
			}
		})
	}
}

// TestSendHandlerAllowsAdvertisedFrameModeAndUntaggedSends proves the guard only refuses a
// genuine mismatch: a frame naming a mode the target does advertise still sends, and a
// genuinely untagged send -- no payload, or a payload whose exact "delivery" key is entirely
// absent, including a payload that is not even valid JSON -- is never subjected to an
// inferred check. This is deliberately distinct from a payload that DOES carry the exact
// "delivery" key but cannot be read unambiguously (TestSendHandlerRefusesUnreadableOr
// AmbiguousDeliveryFrames): presence of that key is a claim of a targeted send, and an
// unreadable claim is refused, never defaulted open the way genuine absence is here.
func TestSendHandlerAllowsAdvertisedFrameModeAndUntaggedSends(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	if err := sessions.Put("ses_target", session.SessionEntry{
		SelfSubscribed: true,
		MachineID:      "test-machine",
		Dir:            "/test/ses_target",
		Title:          "planner",
		Capabilities:   []string{"aside", "btw"},
	}); err != nil {
		t.Fatalf("register target session: %v", err)
	}
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	handler := sendHandler(state, logging.New("test"))
	btwFrame := `{"event":{"id":0,"issue_key":"CORE-1"},"delivery":{"attempt":1,"mode":"btw"}}`

	for name, requestJSON := range map[string]string{
		"advertised frame mode": fmt.Sprintf(
			`{"target_session":"ses_target","message":"Can this ship?","payload":%s}`, mustJSONString(t, btwFrame),
		),
		"no payload at all": `{"target_session":"ses_target","message":"Can this ship?"}`,
		"delivery key entirely absent from a valid JSON payload": fmt.Sprintf(
			`{"target_session":"ses_target","message":"Can this ship?","payload":%s}`, mustJSONString(t, `{"note":"plain interest notification"}`),
		),
		"payload is not valid JSON at all, so it has no delivery key either": fmt.Sprintf(
			`{"target_session":"ses_target","message":"Can this ship?","payload":%s}`, mustJSONString(t, "not json at all"),
		),
	} {
		t.Run(name, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(requestJSON))
			handler.ServeHTTP(rr, req)
			if rr.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body: %s)", rr.Code, rr.Body.String())
			}
		})
	}
}

// TestSendHandlerRefusesUnreadableOrAmbiguousDeliveryFrames proves the listener refuses, rather
// than silently allows, a send whose targeted frame claims
// delivery (the exact "delivery" key is present) but whose mode cannot be read as a single,
// unambiguous, non-empty string: an empty delivery object, a non-string mode, an empty mode
// string, a delivery value that is not even an object, and a same-key-different-case sibling
// key at either level. Presence of the exact "delivery" key is itself a claim that this send
// is targeted; an unreadable or ambiguous claim is refused, never defaulted open the way a
// send with no "delivery" key at all is (see TestSendHandlerAllowsAdvertisedFrameModeAnd
// UntaggedSends). The case-variant case is why the guard never decodes the payload into a Go
// struct: case-insensitive key matching could read a same-key-different-case sibling
// ("Delivery") instead of the exact "delivery" key the receiving client actually executes, so an
// attacker could hide an unadvertised real mode ("btw", exact key) behind an advertised decoy in
// the wrong-cased key ("aside", sibling key).
func TestSendHandlerRefusesUnreadableOrAmbiguousDeliveryFrames(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	if err := sessions.Put("ses_target", session.SessionEntry{
		SelfSubscribed: true,
		MachineID:      "test-machine",
		Dir:            "/test/ses_target",
		Title:          "planner",
		Capabilities:   []string{"aside"},
	}); err != nil {
		t.Fatalf("register target session: %v", err)
	}
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	handler := sendHandler(state, logging.New("test"))

	for name, payload := range map[string]string{
		"delivery present with no mode key at all":  `{"delivery":{}}`,
		"delivery.mode is not a JSON string":        `{"delivery":{"mode":123}}`,
		"delivery.mode is an empty string":          `{"delivery":{"mode":""}}`,
		"delivery is present but not a JSON object": `{"delivery":"btw"}`,
		"case-variant duplicate delivery key hides an unadvertised real mode behind an advertised decoy (the second reviewer's reproducer)": `{"event":{"id":0,"issue_key":"CORE-1"},"delivery":{"attempt":1,"mode":"btw"},"Delivery":{"mode":"aside"}}`,
		"case-variant duplicate mode key inside an otherwise well-formed delivery object":                                                   `{"delivery":{"mode":"btw","Mode":"aside"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			requestJSON := fmt.Sprintf(
				`{"target_session":"ses_target","message":"Can this ship?","payload":%s}`, mustJSONString(t, payload),
			)
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(requestJSON))
			handler.ServeHTTP(rr, req)
			if rr.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want 403 (body: %s)", rr.Code, rr.Body.String())
			}
			var response struct {
				Error string `json:"error"`
			}
			if err := json.NewDecoder(rr.Body).Decode(&response); err != nil {
				t.Fatalf("decode error response: %v", err)
			}
			if response.Error != "session ses_target (planner) sent a delivery mode that cannot be read unambiguously" {
				t.Fatalf("error = %q, want the unreadable-delivery refusal shape", response.Error)
			}
		})
	}
}

// TestSendHandlerRefusesAModeThatIsNotADeliveryMode proves the listener decides what a delivery
// mode is, rather than deferring to what the target session advertises. `capabilities` is an
// open string list the session itself writes at registration, so "no session advertises a bogus
// capability" is an assumption about every present and future client, not a property of this
// boundary. A session that advertises "agentstream" and a frame claiming that mode would pass
// both checks and reach the receiver, so the mode itself is refused, as the Dispatch server's
// own `validDelivery` refuses it.
func TestSendHandlerRefusesAModeThatIsNotADeliveryMode(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	if err := sessions.Put("ses_target", session.SessionEntry{
		SelfSubscribed: true,
		MachineID:      "test-machine",
		Dir:            "/test/ses_target",
		Title:          "planner",
		Capabilities:   []string{"aside", "btw", "steer", "agentstream"},
	}); err != nil {
		t.Fatalf("register target session: %v", err)
	}
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}

	rr := httptest.NewRecorder()
	requestJSON := fmt.Sprintf(
		`{"target_session":"ses_target","message":"Can this ship?","payload":%s}`,
		mustJSONString(t, `{"delivery":{"attempt":1,"mode":"agentstream"}}`),
	)
	sendHandler(state, logging.New("test")).ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(requestJSON)))

	if rr.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 (body: %s)", rr.Code, rr.Body.String())
	}
	var response struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&response); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if response.Error != "session ses_target (planner) sent a delivery mode that cannot be read unambiguously" {
		t.Fatalf("error = %q, want the unreadable-delivery refusal shape", response.Error)
	}
}

// TestSendHandlerRefusesUnadvertisedModeFromDerivedPayload proves the guard
// checks the envelope's effective payload (contracts.MessageEnvelope), not only
// the optional HTTP payload field. A long structured message becomes the
// receiver's payload, whatever its source: the send is an agent's, which takes no
// principal, so the refusal is the guard's alone.
func TestSendHandlerRefusesUnadvertisedModeFromDerivedPayload(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	if err := sessions.Put("ses_target", session.SessionEntry{
		SelfSubscribed: true, MachineID: "test-machine", Dir: "/test/ses_target", Title: "planner",
	}); err != nil {
		t.Fatalf("register target session: %v", err)
	}
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	frame, err := os.ReadFile("../../../contracts/fixtures/dispatch-targeted-delivery.json")
	if err != nil {
		t.Fatalf("read targeted delivery fixture: %v", err)
	}
	if string(frame) == contracts.OneLineSummary(string(frame)) {
		t.Fatal("targeted delivery fixture must derive an effective payload from message")
	}

	rr := httptest.NewRecorder()
	request := fmt.Sprintf(
		`{"target_session":"ses_target","source":"agent","message":%s}`,
		mustJSONString(t, string(frame)),
	)
	sendHandler(state, logging.New("test")).ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(request)))

	if rr.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 (body: %s)", rr.Code, rr.Body.String())
	}
	var response struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(rr.Body).Decode(&response); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if response.Error != "session ses_target (planner) does not advertise btw" {
		t.Fatalf("error = %q, want derived-payload capability refusal", response.Error)
	}
}

// TestDispatchClientSendFrameModeIsGuardedEndToEnd proves the guard reads the mode from a
// real Dispatch client Send call, using the same targeted-delivery fixture the existing
// wire-contract test uses (delivery.mode "btw"), through the real listener handler -- not a
// synthetic minimal payload -- so the parsing is proven against production shape. Dispatch
// sends on its own identity to a listener that names its principal (dispatchsListener), so the
// refusal is the guard's and not the source's.
func TestDispatchClientSendFrameModeIsGuardedEndToEnd(t *testing.T) {
	t.Parallel()
	publisher := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	if err := sessions.Put("ses_target", session.SessionEntry{
		SelfSubscribed: true, MachineID: "test-machine", Dir: "/test/ses_target",
		Title: "planner", Capabilities: []string{"aside"},
	}); err != nil {
		t.Fatalf("register target session: %v", err)
	}
	state := &listenerDeps{client: publisher, registry: registry, sessions: sessions}
	handler, tokenFile := dispatchsListener(t, state, sendHandler(state, logging.New("test")))
	payloadBytes, err := os.ReadFile("../../../contracts/fixtures/dispatch-targeted-delivery.json")
	if err != nil {
		t.Fatalf("read targeted delivery fixture: %v", err)
	}

	listener := httptest.NewServer(handler)
	defer listener.Close()
	result, sendErr := dispatchenvoy.New(listener.URL, dispatchenvoy.WithAccountTokenFile(tokenFile)).Send(context.Background(), dispatchenvoy.SendInput{
		TargetSession: "ses_target",
		Message:       "Can this ship?",
		Payload:       payloadBytes,
	})
	if sendErr == nil {
		t.Fatalf("Dispatch send through listener = %#v, want a refusal: the fixture's mode is btw and ses_target only advertises aside", result)
	}
	if sendErr.Error() != "session ses_target (planner) does not advertise btw" {
		t.Fatalf("send error = %q, want the standard does-not-advertise shape", sendErr.Error())
	}
}

func mustJSONString(t *testing.T, value string) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode JSON string literal: %v", err)
	}
	return string(encoded)
}

func TestMessageHandlersRejectInvalidEnums(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, []string{"ses_target"})
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}

	cases := []struct {
		name  string
		path  string
		body  string
		want  string
		field string
	}{
		{
			name:  "send urgency",
			path:  "/v1/messages/send",
			body:  `{"target_session":"ses_target","message":"hello","urgency":"critical"}`,
			want:  "urgency must be one of low, med, high, blocking",
			field: "urgency",
		},
		{
			name:  "publish expects reply",
			path:  "/v1/messages/publish",
			body:  `{"topic":"notifications.team.example-team","message":"hello","expects_reply":"soon"}`,
			want:  "expects_reply must be one of false, optional, required",
			field: "expects_reply",
		},
		{
			name:  "send expects reply",
			path:  "/v1/messages/send",
			body:  `{"target_session":"ses_target","message":"hello","expects_reply":"later"}`,
			want:  "expects_reply must be one of false, optional, required",
			field: "expects_reply",
		},
		{
			// true is the one JSON literal the new vocabulary leaves out, and reading the
			// field raw means it is refused by name rather than as unreadable JSON.
			name:  "send expects reply true",
			path:  "/v1/messages/send",
			body:  `{"target_session":"ses_target","message":"hello","expects_reply":true}`,
			want:  "expects_reply must be one of false, optional, required",
			field: "expects_reply",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			if tc.path == "/v1/messages/send" {
				sendHandler(state, logging.New("test")).ServeHTTP(recorder, request)
			} else {
				publishHandler(state, logging.New("test")).ServeHTTP(recorder, request)
			}
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %s", recorder.Code, recorder.Body.String())
			}
			var response struct {
				Error    string   `json:"error"`
				Expected []string `json:"expected"`
			}
			if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
				t.Fatalf("decode error body: %v", err)
			}
			if response.Error != tc.want || len(response.Expected) != 1 || response.Expected[0] != tc.field {
				t.Fatalf("error response = %+v, want field %q", response, tc.field)
			}
		})
	}
}

func TestMessageHandlersRejectBlankMessage(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, []string{"ses_target"})
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}

	cases := []struct {
		name string
		path string
		body string
	}{
		{
			name: "send",
			path: "/v1/messages/send",
			body: `{"target_session":"ses_target","message":"   "}`,
		},
		{
			name: "publish",
			path: "/v1/messages/publish",
			body: `{"topic":"notifications.team.example-team","message":"   "}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			if tc.path == "/v1/messages/send" {
				sendHandler(state, logging.New("test")).ServeHTTP(recorder, request)
			} else {
				publishHandler(state, logging.New("test")).ServeHTTP(recorder, request)
			}

			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %s", recorder.Code, recorder.Body.String())
			}
			t.Logf("%s blank message: %s", tc.name, recorder.Body.String())
			if body := recorder.Body.String(); body != "{\"error\":\"message is required\",\"expected\":[\"message\"]}\n" {
				t.Fatalf("body = %q", body)
			}
		})
	}
}

// Each route that resolves a role names the state it found. The lookup answers 404 with the
// reason, unclaimed or holder_lapsed; the publish route keeps the message for the role's next live
// holder in both states and answers 202 with kept true, the same reason as kept_reason and the end
// of the copy's hour as kept_until, and for a lapsed holder that holder, its state and when it was
// last seen, as the 404 names them. Neither releases a lapsed holder's claim.
func TestRoleHolderStateIsNamedByEachRoutesAnswer(t *testing.T) {
	t.Parallel()
	type roleError struct {
		Error         string `json:"error"`
		Reason        string `json:"reason"`
		Holder        string `json:"holder"`
		HolderState   string `json:"holder_state"`
		LastSeen      int64  `json:"last_seen"`
		ClaimReleased bool   `json:"claim_released"`
	}
	assertKept := func(t *testing.T, client *bus.Client, recorder *httptest.ResponseRecorder, reason, holder, holderState string, lastSeen int64) {
		t.Helper()
		if recorder.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 for a message the listener kept; body = %s", recorder.Code, recorder.Body.String())
		}
		t.Logf("kept role response: %s", recorder.Body.String())
		var kept struct {
			EventID     string `json:"event_id"`
			Kept        bool   `json:"kept"`
			KeptReason  string `json:"kept_reason"`
			KeptUntil   int64  `json:"kept_until"`
			Holder      string `json:"holder"`
			HolderState string `json:"holder_state"`
			LastSeen    int64  `json:"last_seen"`
			Topic       string `json:"topic"`
		}
		if err := json.NewDecoder(recorder.Body).Decode(&kept); err != nil {
			t.Fatalf("decode kept response: %v", err)
		}
		if !kept.Kept || kept.KeptReason != reason || kept.Holder != holder || kept.HolderState != holderState ||
			kept.LastSeen != lastSeen || kept.Topic != "notifications.role.reviewer" {
			t.Fatalf("kept response = %+v, want kept with reason %s, holder %q as %q last seen %d, on the role topic", kept, reason, holder, holderState, lastSeen)
		}
		// kept_until is the end of the hour of the copy the stream stored for this message
		// (keptCopyHourEnd of its store time), the moment a walk starts to drop it: read from the
		// copy itself, which the keep stored before the route answered and which no handover has
		// moved, since the subtest holds the role's handover guard.
		item, stored, held := readKeptRoleCopy(t, client, "reviewer")
		if !held || item.EventID != kept.EventID {
			t.Fatalf("role reviewer's kept lane holds event %q (any copy: %t), want the copy of event %s the answer kept", item.EventID, held, kept.EventID)
		}
		if want := keptCopyHourEnd(stored).UnixMilli(); kept.KeptUntil != want {
			t.Fatalf("kept response names kept_until %d, want %d: the end of the hour of the copy the stream stored at %s", kept.KeptUntil, want, stored)
		}
	}
	tests := []struct {
		name string
		// kept is whether this route keeps a role message it cannot deliver, answering 202,
		// where the lookup, which has no message to keep, answers its 404.
		kept    bool
		request func() *http.Request
		handler func(*listenerDeps) http.Handler
	}{
		{
			name: "publish",
			kept: true,
			request: func() *http.Request {
				return httptest.NewRequest(
					http.MethodPost,
					"/v1/messages/publish",
					strings.NewReader(`{"topic":"notifications.role.reviewer","source_session":"ses_role_state_sender","message":"please review"}`),
				)
			},
			handler: func(d *listenerDeps) http.Handler {
				return publishHandler(d, logging.New("test"))
			},
		},
		{
			name: "role lookup",
			request: func() *http.Request {
				return httptest.NewRequest(http.MethodGet, "/v1/roles/reviewer", nil)
			},
			handler: func(d *listenerDeps) http.Handler {
				return roleGetHandler(d, logging.New("test"))
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := setupPublishTestClient(t)
			registry, sessions := setupSessionsTest(t, nil, nil)
			deps := withPublishRoute(t, &listenerDeps{client: client, registry: registry, sessions: sessions})
			handler := tc.handler(deps)
			// The publish route's keep hands the role's lane over in a goroutine of its own
			// (keepForNextHolder), and that handover reads the role's claim and its holder while
			// this test is changing both, which is the product's business and not that of a test
			// about what each route answers. The guard one handover of a role takes is held here
			// for the whole subtest, so every handover the keeps start waits and none resolves a
			// holder while the test is setting one up.
			release, held := deps.delivery.roleKeepDrains.hold(context.Background(), "reviewer")
			if !held {
				t.Fatalf("take the reviewer role's handover guard")
			}
			defer release()

			unclaimedRecorder := httptest.NewRecorder()
			handler.ServeHTTP(unclaimedRecorder, tc.request())
			if tc.kept {
				assertKept(t, client, unclaimedRecorder, "unclaimed", "", "", 0)
			} else {
				if unclaimedRecorder.Code != http.StatusNotFound {
					t.Fatalf("unclaimed status = %d, want 404; body = %s", unclaimedRecorder.Code, unclaimedRecorder.Body.String())
				}
				t.Logf("unclaimed role response: %s", unclaimedRecorder.Body.String())
				var unclaimed roleError
				if err := json.NewDecoder(unclaimedRecorder.Body).Decode(&unclaimed); err != nil {
					t.Fatalf("decode unclaimed response: %v", err)
				}
				if unclaimed.Error != "no holder for role reviewer" || unclaimed.Reason != "unclaimed" ||
					unclaimed.Holder != "" || unclaimed.LastSeen != 0 || unclaimed.ClaimReleased {
					t.Fatalf("unclaimed response = %+v", unclaimed)
				}
			}

			if err := sessions.Put("ses_holder", session.SessionEntry{
				MachineID:      "test-machine",
				SelfSubscribed: true,
			}); err != nil {
				t.Fatalf("register holder: %v", err)
			}
			entry, err := sessions.Get("ses_holder")
			if err != nil {
				t.Fatalf("read holder last seen: %v", err)
			}
			if _, err := registry.SetRole("ses_holder", "test-machine", "reviewer", false); err != nil {
				t.Fatalf("set holder: %v", err)
			}
			if err := sessions.Delete(context.Background(), "ses_holder"); err != nil {
				t.Fatalf("expire holder session: %v", err)
			}

			lapsedRecorder := httptest.NewRecorder()
			handler.ServeHTTP(lapsedRecorder, tc.request())
			// A lapsed claim is kept for on the publish route, and the lookup still answers 404:
			// no resolution releases a claim, so the holder keeps its role, and both answers name
			// it, its state and when it was last seen (roleKeepable).
			if tc.kept {
				assertKept(t, client, lapsedRecorder, "holder_lapsed", "ses_holder", "gone", entry.UpdatedAt)
			} else {
				if lapsedRecorder.Code != http.StatusNotFound {
					t.Fatalf("lapsed status = %d, want 404; body = %s", lapsedRecorder.Code, lapsedRecorder.Body.String())
				}
				t.Logf("lapsed role response: %s", lapsedRecorder.Body.String())
				var lapsed roleError
				if err := json.NewDecoder(lapsedRecorder.Body).Decode(&lapsed); err != nil {
					t.Fatalf("decode lapsed response: %v", err)
				}
				if lapsed.Error != fmt.Sprintf(
					"role reviewer holder ses_holder lapsed; claim retained (last seen %d)",
					entry.UpdatedAt,
				) || lapsed.Reason != "holder_lapsed" || lapsed.Holder != "ses_holder" ||
					lapsed.HolderState != "gone" ||
					lapsed.LastSeen != entry.UpdatedAt || lapsed.ClaimReleased {
					t.Fatalf("lapsed response = %+v", lapsed)
				}
			}
			// Nothing but the role reaper releases a claim, so the holder this answer reported
			// lapsed still holds it: a replacement takes it with a soft claim, or the reaper does.
			holder, err := registry.RoleHolder("reviewer")
			if err != nil {
				t.Fatalf("read the retained claim: %v", err)
			}
			if holder != "ses_holder" {
				t.Fatalf("claim holder after the lapsed answer = %q, want ses_holder's, untouched", holder)
			}
		})
	}
}

func TestRoleHolderLapsedResponseDoesNotInventLastSeen(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	if _, err := registry.SetRole("ses_lapsed", "test-machine", "reviewer", false); err != nil {
		t.Fatalf("set lapsed holder: %v", err)
	}
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}

	recorder := httptest.NewRecorder()
	roleGetHandler(state, logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/roles/reviewer", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body = %s", recorder.Code, recorder.Body.String())
	}
	var response struct {
		LastSeen *int64 `json:"last_seen"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode lapsed response: %v", err)
	}
	if response.LastSeen != nil {
		t.Fatalf("last_seen = %d, want omitted when no session heartbeat is available", *response.LastSeen)
	}
}

// trailingListeners opens two listeners' stores on one NATS account: claimant, through which a
// holder registers and claims a role, and observer, whose session cache stops following the session
// bucket once it is warm. The stopped watcher stands in for one that has not yet delivered what the
// claimant just wrote: either way the observer's cache answers from what it last applied, while a
// role claim is read from the role bucket itself. During a rolling deploy the old task is the
// observer of every claim the replacement accepts.
// Each listener's interest and role claim caches are waited for (waitForRegistry) before the
// observer stops following the session bucket, so a route either of them serves reports the
// session's roles rather than the bus-unavailable 503 an incomplete claims view earns. Each
// listener's interest registry opens with stores beside its replica count, for a test that puts
// the registries on a clock of its own (store.WithClock). Both session registries run on one fake
// clock, as two listeners of one machine do, which stands at the moment they opened
// (trailingListenersOn names it for a row that stamps or ages a registration). Both delivery
// configurations (listenerDeps.delivery, withRoleClaimDrain's) run on a second fake that stands
// still too (trailingListenersOn says how a row moves it).
func trailingListeners(t *testing.T, stores ...store.OpenOption) (claimant, observer *listenerDeps) {
	t.Helper()
	return trailingListenersOn(t, clocktest.New(time.Now()), nil, stores...)
}

// trailingListenersOn is trailingListeners with both session registries on sessionClock
// (session.WithSessionClock): each stamps a registration with it and judges a session's state by
// it, so a row that writes a registration into the session bucket itself stamps it from
// sessionClock, and a row that ages a session moves it. clientOptions go on the one bus client
// both listeners open their stores over and publish on (setupPublishTestClient), for a rig that
// opens that client its own way: stillRouteListeners puts its acknowledgement wait on a fake
// nothing moves.
//
// Both listeners' delivery configurations run on one clocktest.Fake made here
// (listenerDeliveryHandlerConfig.clock), which nothing moves, and so does the durable handler a
// listener's delivery runs (startListenerDelivery takes d.delivery's clock): a kept-lane handover
// either listener starts (handOverKeptRole) waits each of its pauses - the busy lane's claim
// window (bus.KeptRoleClaimWindow) and the widening pause after a walk or a read that failed
// (roleKeepDrainBackoff) - and bounds each holder and claim read it makes (roleHolderReadTimeout)
// on that fake, so none of them ends because time passed on the machine. A row whose handover must
// get past one of those pauses reaches the fake through either listener's configuration
// (d.delivery.clock.(*clocktest.Fake)), waits for the pause to be armed on it
// (clocktest.Fake.AwaitArmedAt) and moves it past the pause then.
func trailingListenersOn(t *testing.T, sessionClock *clocktest.Fake, clientOptions []bus.ConnectOption, stores ...store.OpenOption) (claimant, observer *listenerDeps) {
	t.Helper()
	client := setupPublishTestClient(t, clientOptions...)
	deliveryClock := clocktest.New(time.Now())
	open := func(name string) *listenerDeps {
		t.Helper()
		registry, err := store.Open(t.Context(), client.Conn, append([]store.OpenOption{store.WithReplicas(1)}, stores...)...)
		if err != nil {
			t.Fatalf("open the %s's interest registry: %v", name, err)
		}
		waitForRegistry(t, registry)
		sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1), session.WithSessionClock(sessionClock.Now))
		if err != nil {
			t.Fatalf("open the %s's session registry: %v", name, err)
		}
		waitForSessions(t, sessions)
		// Every listener serves the Legion agent registry's routes, empty until a daemon writes
		// (main.go's openLegionAgentRegistry); a Dispatch in front of this one asks them for a
		// session it delivers to, and a registry left nil would panic on that read.
		agents, err := legionagents.Open(t.Context(), client.Conn, legionagents.WithReplicas(1))
		if err != nil {
			t.Fatalf("open the %s's legion agent registry: %v", name, err)
		}
		d := withRoleClaimDrain(t, &listenerDeps{client: client, registry: registry, sessions: sessions, legionAgents: newLegionAgentRegistry(agents)})
		d.delivery.clock = deliveryClock
		return d
	}
	claimant, observer = open("claimant"), open("observer")
	observer.sessions.StopWatch()
	return claimant, observer
}

// claimRole registers sessionID through d and has it claim role, as a session's plugin does.
func claimRole(t *testing.T, d *listenerDeps, sessionID, role string) {
	t.Helper()
	if err := d.sessions.Put(sessionID, session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
		t.Fatalf("register %s: %v", sessionID, err)
	}
	recorder := httptest.NewRecorder()
	roleSetHandler(d, "test-machine", logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/roles/set",
		strings.NewReader(fmt.Sprintf(`{"session_id":%q,"role":%q}`, sessionID, role))))
	if recorder.Code != http.StatusOK {
		t.Fatalf("%s claims %s: status %d %s", sessionID, role, recorder.Code, recorder.Body.String())
	}
}

// roleClaimLiveWindow is the live window d's session registry runs with, which POST /v1/roles/set
// weighs a standing claim's renewal against (store.Registry.ClaimRenewedWithin): read from that
// registry exactly as the route reads it, so a test ages a claim past the very window the route
// will judge it by.
func roleClaimLiveWindow(d *listenerDeps) time.Duration {
	live, _ := d.sessions.Windows()
	return live
}

// ageRoleClaim moves role's stored claim back by age, both the moment it was claimed and the
// renewal that follows it (store.RoleClaim), as a holder that has stopped answering for its claim
// leaves it. Nothing frees a claim renewed inside the live window, so a test about a holder that
// is gone has to age the claim the holder left behind.
func ageRoleClaim(t *testing.T, d *listenerDeps, role string, age time.Duration) {
	t.Helper()
	roles, err := d.client.JS().KeyValue(bus.RoleClaimBucket)
	if err != nil {
		t.Fatalf("open the role bucket: %v", err)
	}
	entry, err := roles.Get(role)
	if err != nil {
		t.Fatalf("read %s's claim: %v", role, err)
	}
	claim, err := store.DecodeRoleClaim(entry.Value())
	if err != nil {
		t.Fatalf("decode %s's claim: %v", role, err)
	}
	aged := time.Now().Add(-age).UnixMilli()
	claim.ClaimedAt, claim.RenewedAt = aged, aged
	record, err := json.Marshal(claim)
	if err != nil {
		t.Fatalf("encode %s's aged claim: %v", role, err)
	}
	if _, err := roles.Update(role, record, entry.Revision()); err != nil {
		t.Fatalf("store %s's aged claim: %v", role, err)
	}
}

// A role claim refreshes the claimant's session entry, and the entry it writes names no serving
// port. An entry an earlier listener stored with one would otherwise be renewed by every claim
// its client makes, while each of that client's registrations is refused (subscribeHandler); and
// while such an entry lives, Resolve passes the session over as self-subscribed and Dispatch's
// outbox counts the stream's ack as its delivery, so its messages are reported delivered when
// nobody delivered them.
func TestARoleClaimWritesTheServingPortOutOfTheClaimantsEntry(t *testing.T) {
	t.Parallel()
	const sessionID = "ses_ported_claimant"
	registry, sessions := setupSessionsTest(t, nil, nil)
	if err := sessions.Put(sessionID, session.SessionEntry{Port: 8080, MachineID: "test-machine", SelfSubscribed: true}); err != nil {
		t.Fatalf("store the entry an earlier listener wrote: %v", err)
	}

	recorder := httptest.NewRecorder()
	// withRoleClaimDrain, because a claim that lands hands the role's kept lane to its new
	// holder (runTakenRoleDrain), which needs the delivery configuration and a bus.
	deps := withRoleClaimDrain(t, &listenerDeps{client: setupPublishTestClient(t), registry: registry, sessions: sessions})
	roleSetHandler(deps, "test-machine", logging.New("test")).ServeHTTP(recorder,
		httptest.NewRequest(http.MethodPost, "/v1/roles/set", strings.NewReader(`{"session_id":"`+sessionID+`","role":"ported-claimant"}`)))
	if recorder.Code != http.StatusOK {
		t.Fatalf("%s claims ported-claimant: status %d %s", sessionID, recorder.Code, recorder.Body.String())
	}

	entry, err := sessions.Get(sessionID)
	if err != nil {
		t.Fatalf("read the claimant's entry back: %v", err)
	}
	if entry.Port != 0 {
		t.Fatalf("the refreshed entry names port %d, want none: this listener delivers nothing to a port, and a renewed entry that names one is a session reported as receiving messages nobody hands it", entry.Port)
	}
	if !entry.SelfSubscribed || entry.MachineID != "test-machine" {
		t.Fatalf("the refreshed entry %+v, want it still self-subscribed on test-machine", entry)
	}
}

// A listener's session cache trails the session bucket, so a holder another listener registered and
// gave a role a moment ago can be in the bucket and not yet in this listener's cache. A lookup there
// answers that holder. Reading the cache's word as the end of that session deletes the claim the
// other listener just wrote, and every later lookup and role message finds the role unclaimed
// until its holder claims it again.
//
// Once the holder has left the bucket, the lookup reports it lapsed and still releases nothing:
// only the role reaper ends a claim, so a holder that stalled and a holder that ended are told
// apart by one reader rather than by whoever looked first. The same holds for a holder no session
// can register as: an id outside nats.go's key alphabet, which an earlier build or a direct
// bucket write can leave in a claim.
func TestARoleLookupWhoseSessionCacheTrailsTheBucketKeepsAFreshClaim(t *testing.T) {
	t.Parallel()
	claimant, observer := trailingListeners(t)
	lookup := func(role string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		roleGetHandler(observer, logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/roles/"+role, nil))
		return recorder
	}

	claimRole(t, claimant, "ses_fresh_holder", "fresh-claim")
	if answer := lookup("fresh-claim"); answer.Code != http.StatusOK || !strings.Contains(answer.Body.String(), `"holder":"ses_fresh_holder"`) {
		t.Fatalf("GET /v1/roles/fresh-claim on a listener whose session cache trails the bucket: status %d %s, want 200 naming ses_fresh_holder", answer.Code, answer.Body.String())
	}
	if holder, err := claimant.registry.RoleHolder("fresh-claim"); err != nil || holder != "ses_fresh_holder" {
		t.Fatalf("the fresh claim after the lookup = %q, %v; want ses_fresh_holder's", holder, err)
	}

	claimRole(t, claimant, "ses_gone_holder", "lapsed-claim")
	if err := claimant.sessions.Delete(context.Background(), "ses_gone_holder"); err != nil {
		t.Fatalf("end ses_gone_holder's session: %v", err)
	}
	if answer := lookup("lapsed-claim"); answer.Code != http.StatusNotFound || !strings.Contains(answer.Body.String(), `"claim_released":false`) {
		t.Fatalf("GET /v1/roles/lapsed-claim for a holder gone from the bucket: status %d %s, want 404 retaining the claim", answer.Code, answer.Body.String())
	}
	if holder, err := claimant.registry.RoleHolder("lapsed-claim"); err != nil || holder != "ses_gone_holder" {
		t.Fatalf("the lapsed claim after the lookup = %q, %v; want it left for the reaper", holder, err)
	}

	roles, err := claimant.client.JS().KeyValue(bus.RoleClaimBucket)
	if err != nil {
		t.Fatalf("open the role bucket: %v", err)
	}
	stored, err := json.Marshal(store.RoleClaim{HolderSessionID: "ses:bad", ClaimedAt: time.Now().UnixMilli()})
	if err != nil {
		t.Fatalf("encode the ses:bad claim: %v", err)
	}
	if _, err := roles.Put("invalid-holder", stored); err != nil {
		t.Fatalf("store the ses:bad claim: %v", err)
	}
	if answer := lookup("invalid-holder"); answer.Code != http.StatusNotFound || !strings.Contains(answer.Body.String(), `"holder_state":"gone"`) {
		t.Fatalf("GET /v1/roles/invalid-holder for holder ses:bad, which no session can register as: status %d %s, want 404 naming it gone", answer.Code, answer.Body.String())
	}
	if holder, err := claimant.registry.RoleHolder("invalid-holder"); err != nil || holder != "ses:bad" {
		t.Fatalf("the ses:bad claim after the lookup = %q, %v; want it left for the reaper", holder, err)
	}
}

// A soft claim takes a role only from a holder that is gone, and a holder another listener just
// registered is gone only from this listener's trailing cache, not from the session bucket: the soft
// claim is refused, naming the live holder.
func TestASoftClaimWhoseSessionCacheTrailsTheBucketLeavesALiveHolderItsRole(t *testing.T) {
	t.Parallel()
	claimant, observer := trailingListeners(t)
	claimRole(t, claimant, "ses_live_holder", "contested")
	if err := observer.sessions.Put("ses_resumer", session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
		t.Fatalf("register ses_resumer: %v", err)
	}
	recorder := httptest.NewRecorder()
	roleSetHandler(observer, "test-machine", logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/roles/set",
		strings.NewReader(`{"session_id":"ses_resumer","role":"contested","soft":true}`)))
	if recorder.Code != http.StatusConflict || !strings.Contains(recorder.Body.String(), `"holder":"ses_live_holder"`) {
		t.Fatalf("soft claim of a live holder's role on a listener whose session cache trails the bucket: status %d %s, want 409 naming ses_live_holder", recorder.Code, recorder.Body.String())
	}
	if holder, err := claimant.registry.RoleHolder("contested"); err != nil || holder != "ses_live_holder" {
		t.Fatalf("the contested claim after the soft claim = %q, %v; want ses_live_holder's", holder, err)
	}
}

// The role reaper runs on every listener, so it reaches claims other listeners accepted: it ends a
// claim only when the session bucket has lost the holder, not when this listener's trailing cache has
// yet to see it.
func TestTheRoleReaperWhoseSessionCacheTrailsTheBucketKeepsAFreshClaim(t *testing.T) {
	t.Parallel()
	claimant, observer := trailingListeners(t)
	claimRole(t, claimant, "ses_fresh_holder", "fresh-claim")
	claimRole(t, claimant, "ses_gone_holder", "lapsed-claim")
	if err := claimant.sessions.Delete(context.Background(), "ses_gone_holder"); err != nil {
		t.Fatalf("end ses_gone_holder's session: %v", err)
	}
	// The gone holder stopped answering for its claim when its session ended, which the claim's
	// renewal has to say too: a claim renewed inside the live window is kept whatever the
	// session bucket has lost.
	ageRoleClaim(t, claimant, "lapsed-claim", 2*observer.sessions.TTL())
	live := func(sessionID string) bool {
		return roleHolderMayBeLive(logging.New("test"), clock.Real(), observer.sessions, sessionID)
	}
	if sweep, err := observer.registry.ReapRoleClaims(context.Background(), live, observer.sessions.TTL(), observer.sessions.TTL()); err != nil || sweep.Reaped != 1 {
		t.Fatalf("reap role claims = %+v, %v; want the one claim whose holder left the bucket", sweep, err)
	}
	for role, want := range map[string]string{"fresh-claim": "ses_fresh_holder", "lapsed-claim": ""} {
		if holder, err := claimant.registry.RoleHolder(role); err != nil || holder != want {
			t.Fatalf("%s after the reaper = %q, %v; want %q", role, holder, err, want)
		}
	}
}

// The interest reaper runs on every listener too, and a session missing from this listener's
// session cache -- one another listener registered that the cache has yet to see, or one a copy
// reading its bucket again has not delivered yet -- is not gone: the reaper asks the session bucket
// before it changes anything, keeps the interest of a session the bucket holds, and removes the
// interest of one the bucket has lost when that interest holds only the session's inbox.
//
// Both listeners' interest registries read their time from the test's clock, which stands at
// judged, so each interest is exactly as old as the test wrote it: 20 minutes, past the reap's 10.
func TestTheInterestReaperWhoseSessionCacheTrailsTheBucketKeepsALiveSessionsInterest(t *testing.T) {
	t.Parallel()
	judged := time.Now()
	claimant, observer := trailingListeners(t, store.WithClock(func() time.Time { return judged }))
	interests, err := claimant.client.JS().KeyValue(bus.InterestBucket)
	if err != nil {
		t.Fatalf("open the interest bucket: %v", err)
	}
	stale := judged.Add(-20 * time.Minute).UnixMilli()
	for _, sessionID := range []string{"ses_fresh", "ses_gone"} {
		if err := claimant.sessions.Put(sessionID, session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
			t.Fatalf("register %s: %v", sessionID, err)
		}
		stored, err := json.Marshal(store.Interest{SessionID: sessionID, MachineID: "test-machine", Topics: []string{"notifications.agent." + sessionID}, UpdatedAt: stale})
		if err != nil {
			t.Fatalf("encode %s's interest: %v", sessionID, err)
		}
		if _, err := interests.Put(sessionID, stored); err != nil {
			t.Fatalf("store %s's interest: %v", sessionID, err)
		}
	}
	if err := claimant.sessions.Delete(context.Background(), "ses_gone"); err != nil {
		t.Fatalf("end ses_gone's session: %v", err)
	}
	testwait.Until(t, "the observer's interest cache to hold the interests of ses_fresh and ses_gone", func() (string, bool) {
		_, fresh := observer.registry.Cached("ses_fresh")
		_, gone := observer.registry.Cached("ses_gone")
		return fmt.Sprintf("holds ses_fresh's %t, ses_gone's %t", fresh, gone), fresh && gone
	})
	if _, err := observer.sessions.Get("ses_fresh"); err == nil {
		t.Fatal("the observer's session cache already holds ses_fresh, so the reaper's bucket read is not under test")
	}

	sweep, err := observer.registry.Reap(func(sessionID string) (bool, error) {
		return sessionMayBeLive(clock.Real(), observer.sessions, sessionID)
	}, 10*time.Minute)
	if err != nil || sweep != (store.InterestSweep{Reaped: 1}) {
		t.Fatalf("Reap = %+v, %v; want only the interest whose session left the bucket deleted", sweep, err)
	}
	if _, err := interests.Get("ses_fresh"); err != nil {
		t.Fatalf("ses_fresh's interest after the reaper: %v, want it kept", err)
	}
	if _, err := interests.Get("ses_gone"); !errors.Is(err, nats.ErrKeyNotFound) {
		t.Fatalf("ses_gone's interest after the reaper: %v, want it deleted", err)
	}
}

// stalledReadKV is a session bucket whose writes land and whose reads it stalls never answer, like
// a bucket the listener can write through but whose direct get and stream message get have
// stopped answering for those reads: a direct get waits until the test ends, and a leader read
// (bus.LeaderReads) until its context ends. stalls decides, for each read as it is about to begin,
// whether the read is one it stalls. Each read it stalls is named on began as the read starts
// (stalledRead), so a test knows the read is under way, under the bound its caller armed before
// it, and can read whether a leader read's context has ended. Any other read is the bucket's own,
// a leader read through leader, the handle it stands over.
type stalledReadKV struct {
	nats.KeyValue
	leader   bus.KeyValue
	stalls   func(stalledRead) bool
	began    *testwait.Stream[stalledRead]
	released <-chan struct{}
}

// stalledRead is a read stalledReadKV holds, as it begins: the key it reads, and the context a
// leader read was made under. A direct get takes no context (nats.KeyValue.Get): its caller's
// bound is bus.BoundedOn's wait around the get, which hands the get nothing, so ctx is nil for it.
type stalledRead struct {
	key string
	ctx context.Context
}

func (kv stalledReadKV) Get(key string) (nats.KeyValueEntry, error) {
	read := stalledRead{key: key}
	if !kv.stalls(read) {
		return kv.KeyValue.Get(key)
	}
	kv.began.Add(read)
	<-kv.released
	return nil, errors.New("the session bucket's read never answered")
}

func (kv stalledReadKV) NewestFromLeader(ctx context.Context, key string) (nats.KeyValueEntry, error) {
	read := stalledRead{key: key, ctx: ctx}
	if !kv.stalls(read) {
		return kv.leader.NewestFromLeader(ctx, key)
	}
	kv.began.Add(read)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-kv.released:
		return nil, errors.New("the session bucket's leader read never answered")
	}
}

// swapSessionBucket puts the handle sessions' (stopped) watcher hands out behind what wrap
// returns over it, so every read sessions makes of the session bucket from here on goes through
// it: a resolution of a role's holder reads the holder's session that way whenever this
// listener's cache does not hold it (session.SessionRegistry.Refresh), which is how a test
// counts those reads, fails one, or stalls them all. The field the handle hangs off is the
// registry's own, so one helper holds the reflection that reaches it and a rename of it breaks
// here alone. The field is written under the registry's own mutex, which sessionCache.Apply holds
// while it reads the field (SessionRegistry.following): stopping the watcher first does not wait
// for an apply already past its generation check, and that apply still reads the field after
// the swap (review 5911599468 of cybermonklabs/legion#4087 made that interleaving with a delay).
// delivery is as swapSessionHandle takes it.
func swapSessionBucket(t *testing.T, delivery *sessionDelivery, sessions *session.SessionRegistry, wrap func(nats.KeyValue) nats.KeyValue) {
	t.Helper()
	swapSessionHandle(t, delivery, sessions, func(old bus.KeyValue) bus.KeyValue {
		return bus.NewKeyValue(wrap(old.Legacy()), old.WatchHandle(), old.Streams())
	})
}

// swapSessionHandle is swapSessionBucket for a test that replaces more than the legacy handle: the
// jetstream context the bucket's stream is read through (bus.KeyValue.Streams), which the stream
// leader's reads take, among them.
//
// It waits first for every consumer delete delivery runs off a deregistration's goroutine
// (awaitConsumerDeletes): such a delete reads sessions' handle without the mutex the write below
// takes (deleteConsumer's leader read, registeredTarget's read of the record), and a stop the test
// made earlier answered before its delete ended. delivery is the session delivery of the listener
// whose routes read sessions, nil for a test that holds a registry and no listener; one with no
// session consumers starts no delete, and the wait returns at once.
func swapSessionHandle(t *testing.T, delivery *sessionDelivery, sessions *session.SessionRegistry, swap func(bus.KeyValue) bus.KeyValue) {
	t.Helper()
	awaitConsumerDeletes(t, delivery, "the session registry's bucket handle is swapped")
	registry := reflect.ValueOf(sessions).Elem()
	field := registry.FieldByName("watcher")
	watcher := reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem()
	swapped := swap(watcher.Interface().(*kvwatch.Watcher).KV())
	replacement := reflect.ValueOf(kvwatch.New("session registry", swapped, discardingCache{}))
	// The cast below trusts the field's type, so the type is checked first: a sync.Mutex there
	// would compile, and RWMutex.Lock would write past it into the next field.
	muField := registry.FieldByName("mu")
	if muField.Type() != reflect.TypeOf(sync.RWMutex{}) {
		t.Fatalf("session.SessionRegistry.mu is %s, want sync.RWMutex: swapSessionBucket locks it as one", muField.Type())
	}
	mu := (*sync.RWMutex)(unsafe.Pointer(muField.UnsafeAddr()))
	mu.Lock()
	watcher.Set(replacement)
	mu.Unlock()
}

// stallSessionReads makes bucket reads of sessions stall until the test ends, keeping its writes:
// the reads of keys, or every read when keys names none. A read that does not answer must take
// nothing from a role holder. It returns each read it stalls as that read begins (stalledRead),
// for a test that moves its clock past a read's bound only once the read is under way. delivery
// is as swapSessionHandle takes it.
func stallSessionReads(t *testing.T, delivery *sessionDelivery, sessions *session.SessionRegistry, keys ...string) *testwait.Stream[stalledRead] {
	t.Helper()
	return stallSessionReadsWhen(t, delivery, sessions, func(read stalledRead) bool { return len(keys) == 0 || slices.Contains(keys, read.key) })
}

// stallSessionReadsWhen is stallSessionReads for the reads stalls reports true for, asked of each
// read as it is about to begin, for a test whose stall turns on more than the key: which read of
// a key it is, or whether it is a direct get (a stalledRead with no context).
func stallSessionReadsWhen(t *testing.T, delivery *sessionDelivery, sessions *session.SessionRegistry, stalls func(stalledRead) bool) *testwait.Stream[stalledRead] {
	t.Helper()
	released := make(chan struct{})
	t.Cleanup(func() { close(released) })
	began := &testwait.Stream[stalledRead]{}
	swapSessionHandle(t, delivery, sessions, func(old bus.KeyValue) bus.KeyValue {
		stalled := stalledReadKV{KeyValue: old.Legacy(), leader: old, stalls: stalls, began: began, released: released}
		return bus.NewKeyValue(stalled, old.WatchHandle(), old.Streams())
	})
	return began
}

// serveOnItsOwn serves request with handler on a goroutine of its own and hands its answer over,
// for a request whose answer waits on a clock the test moves once the request is under way.
func serveOnItsOwn(handler http.Handler, request *http.Request) <-chan *httptest.ResponseRecorder {
	answered := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		answered <- recorder
	}()
	return answered
}

// sessionRead is the read of a session's record that a caller of pastStalledRead turns on, which
// decides what of that read's own end the stalled bucket can show.
type sessionRead int

const (
	// directGet is session.SessionRegistry.Refresh, a direct get. nats.go's KV Get takes no
	// context: the caller's bound is bus.BoundedOn's wait around the get, and nothing that ends
	// with that bound reaches the bucket, so no read of the stalled bucket can show which clock
	// ended the read. The answer that comes once the fake passed the bound is all the row reads.
	directGet sessionRead = iota
	// leaderRead is session.SessionRegistry.RefreshFromLeader under a caller's context that
	// reports a deadline (a route's clock.WithShownTimeout): the read's bound is then the fake's
	// own deadline context (clock.WithShownDeadline returns it as it is), which the fake ends
	// inline in Advance, so it has ended once Advance returns.
	leaderRead
	// backgroundLeaderRead is RefreshFromLeader under a caller's context that reports no deadline,
	// a reaper's context.Background() (sessionMayBeLive): clock.WithShownDeadline wraps the fake's
	// deadline context in a deadline context of the context package's, on the wall clock, whose end
	// the context package passes on from the fake's on a goroutine of its own. Whether it has ended
	// right after Advance is a race, so pastStalledRead reads only that the read is a leader read.
	backgroundLeaderRead
)

func (r sessionRead) String() string {
	switch r {
	case directGet:
		return "direct get"
	case leaderRead:
		return "leader read"
	default:
		return "leader read under no deadline"
	}
}

// pastStalledRead waits until the read of sessionID's session the stall holds has begun (began,
// from stallSessionReads) and its bound is armed on fake at exactly roleHolderReadTimeout past
// the fake's present, the moment fake was made at and has stood at since: the caller moves fake
// no further before this call. read is the read the caller's row turns on, and the read the stall
// holds must be of that kind: a direct get, which hands the bucket no context, or a leader read,
// which hands it its own. It fails if what answers on answered has answered while that read is
// held, then moves fake past the bound, which ends the read as its caller's bound does. A
// leaderRead's context has ended once that move returns, since the fake ends its own deadline
// contexts inline in Advance: one still running is held by a bound other than its caller's on
// fake, a timer of the wall clock's among them, which the answer that comes later would not tell
// apart. It returns what answers then. what names the call that answers. A read the row
// makes itself, rather than one stallSessionReads holds, names itself on began as it begins.
func pastStalledRead[T any](t *testing.T, fake *clocktest.Fake, began *testwait.Stream[stalledRead], sessionID string, read sessionRead, answered <-chan T, what string) T {
	t.Helper()
	start := fake.Now()
	stalled := testwait.Next(t, "the read of "+sessionID+"'s session to reach the stalled bucket", began, func(r stalledRead) bool { return r.key == sessionID })
	if leader := stalled.ctx != nil; leader != (read != directGet) {
		t.Fatalf("the read of %s's session reached the stalled bucket as a leader read: %t, want a %s", sessionID, leader, read)
	}
	fake.AwaitArmedAt(t, "the bound of the read of "+sessionID+"'s session, roleHolderReadTimeout on its caller's clock", start.Add(roleHolderReadTimeout))
	select {
	case <-answered:
		t.Fatalf("%s answered while the read of %s's session was still held, before its bound passed", what, sessionID)
	default:
	}
	fake.Advance(roleHolderReadTimeout)
	if read == leaderRead && stalled.ctx.Err() == nil {
		t.Fatalf("the leader read of %s's session was still under way once the fake passed its bound: its context had not ended, so a bound other than roleHolderReadTimeout on its caller's clock holds it", sessionID)
	}
	return testwait.Receive(t, what+" to answer once the bound of the read of "+sessionID+"'s session passed", answered)
}

// discardingCache is a kvwatch.Cache that keeps nothing: stallSessionReads's watcher never starts,
// and only its handle is read.
type discardingCache struct{}

func (discardingCache) Apply(kvwatch.Entry, kvwatch.Read) {}
func (discardingCache) BeginRead(kvwatch.Read)            {}
func (discardingCache) CompleteRead(kvwatch.Read)         {}

// When a role holder's session cannot be read from the session bucket, every path that could take
// the role from that holder takes nothing, and answers once the bound of that read has passed
// (roleHolderReadTimeout, well under the 10 s HTTP write timeout): a lookup and a soft claim answer
// 503 naming the read, a role delivery reports delivery_failed, and the reaper keeps the claim.
//
// Only the holder's reads stall (stallSessionReads), so the read each row turns on is the one that
// does not answer: a soft claim's reads of its own claimant answer, and its 503 is that of the
// holder's liveness read. Each row's caller times that read's bound on a fake clock (a route's on
// listenerDeps.clock, the role lane's on its cfg.clock, the reaper's on the clock it is given), and
// the row moves the fake past the bound only once the read is under way and its bound armed at
// exactly roleHolderReadTimeout (pastStalledRead): the answer comes then, and not before. The
// lookup and the role delivery read the holder by a direct get (roleHolderSessions, Refresh); the
// soft claim's liveness read is a leader read under the route's deadline (liveSessionEntry,
// RefreshFromLeader), whose context has ended once the fake passed its bound; the reaper's is a
// leader read under context.Background() (sessionMayBeLive) (sessionRead says what each shows).
// A direct get's context reaches no bucket, so the last row calls the holder read the lookup and
// the role delivery make (holderRecord) itself, with a read that takes its context, and reads that
// context ended once the fake passed the bound.
func TestARoleHolderWhoseSessionCannotBeReadKeepsItsClaim(t *testing.T) {
	t.Parallel()
	holderOf := func(t *testing.T, d *listenerDeps, role string) string {
		t.Helper()
		holder, err := d.registry.RoleHolder(role)
		if err != nil {
			t.Fatalf("read the %s claim: %v", role, err)
		}
		return holder
	}
	t.Run("lookup", func(t *testing.T) {
		t.Parallel()
		claimant, observer := trailingListeners(t)
		claimRole(t, claimant, "ses_holder", "unread")
		began := stallSessionReads(t, observer.consumers, observer.sessions, "ses_holder")
		fake := clocktest.New(time.Now())
		observer.clock = fake
		answered := serveOnItsOwn(roleGetHandler(observer, logging.New("test")), httptest.NewRequest(http.MethodGet, "/v1/roles/unread", nil))
		recorder := pastStalledRead(t, fake, began, "ses_holder", directGet, answered, "GET /v1/roles/unread")
		const read = "read role holder session: read session ses_holder from the bucket: context deadline exceeded"
		if recorder.Code != http.StatusServiceUnavailable || !strings.Contains(recorder.Body.String(), read) {
			t.Fatalf("GET /v1/roles/unread while the holder's session cannot be read: status %d %s, want 503 naming %q", recorder.Code, recorder.Body.String(), read)
		}
		if holder := holderOf(t, claimant, "unread"); holder != "ses_holder" {
			t.Fatalf("the claim after the lookup is held by %q, want ses_holder", holder)
		}
	})
	t.Run("soft claim", func(t *testing.T) {
		t.Parallel()
		claimant, observer := trailingListeners(t)
		claimRole(t, claimant, "ses_holder", "unread")
		if err := observer.sessions.Put("ses_resumer", session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
			t.Fatalf("register ses_resumer: %v", err)
		}
		began := stallSessionReads(t, observer.consumers, observer.sessions, "ses_holder")
		fake := clocktest.New(time.Now())
		observer.clock = fake
		answered := serveOnItsOwn(roleSetHandler(observer, "test-machine", logging.New("test")), httptest.NewRequest(http.MethodPost, "/v1/roles/set",
			strings.NewReader(`{"session_id":"ses_resumer","role":"unread","soft":true}`)))
		recorder := pastStalledRead(t, fake, began, "ses_holder", leaderRead, answered, "the soft claim of role unread")
		const read = "read role holder liveness: read session ses_holder from the bucket: context deadline exceeded"
		if recorder.Code != http.StatusServiceUnavailable || !strings.Contains(recorder.Body.String(), read) {
			t.Fatalf("soft claim while the holder's session cannot be read: status %d %s, want 503 naming %q", recorder.Code, recorder.Body.String(), read)
		}
		if holder := holderOf(t, claimant, "unread"); holder != "ses_holder" {
			t.Fatalf("the claim after the soft claim is held by %q, want ses_holder", holder)
		}
	})
	t.Run("role delivery", func(t *testing.T) {
		t.Parallel()
		harness := newListenerDeliveryHarness(t)
		claimant := &listenerDeps{client: harness.client, registry: harness.registry, delivery: &harness.config}
		var err error
		// The claimant is another listener of the harness's machine, so it stamps on the harness's
		// session clock.
		if claimant.sessions, err = session.OpenSessionRegistry(t.Context(), harness.client.Conn, session.WithSessionReplicas(1), session.WithSessionClock(harness.sessionClock.Now)); err != nil {
			t.Fatalf("open the claimant's session registry: %v", err)
		}
		harness.sessions.StopWatch()
		claimRole(t, claimant, "ses_holder", "unread")
		// The claim hands the role's kept lane to its holder on a goroutine of its own
		// (startHandover), which reads ses_holder's session through the harness's registry too:
		// it has ended before the stall, so the one read the stall holds is the role lane's.
		awaitKeptHandoversIdle(t, &harness.config, "unread")
		began := stallSessionReads(t, nil, harness.sessions, "ses_holder")
		fake := clocktest.New(time.Now())
		var forwards atomic.Int32
		cfg := harness.config
		cfg.clock = fake
		cfg.forwardRole = inlineForward(func(string, contracts.Envelope, string, time.Duration) error {
			forwards.Add(1)
			return nil
		})
		cfg = wireTestRoleForwarder(t, cfg)
		item := listenerTestEnvelope(contracts.RoleTopicPrefix+"unread", "unread-holder-delivery")
		probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
		if err != nil {
			t.Fatalf("subscribe exception probe: %v", err)
		}
		t.Cleanup(func() { _ = probe.Unsubscribe() })
		if err := harness.client.Conn.Flush(); err != nil {
			t.Fatalf("flush exception probe: %v", err)
		}
		data := marshalListenerEnvelope(t, item)
		delivered := make(chan struct{})
		go func() {
			defer close(delivered)
			coreNATSDeliveryHandler(cfg)(&nats.Msg{Data: data})
		}()
		pastStalledRead(t, fake, began, "ses_holder", directGet, delivered, "the role lane's delivery to role unread")
		cfg.roleForwards.settled(t)
		if forwards.Load() != 0 {
			t.Fatalf("role delivery while the holder's session cannot be read forwarded %d times, want none", forwards.Load())
		}
		assertDeliveryException(t, probe, item, "delivery_failed")
		if holder := holderOf(t, claimant, "unread"); holder != "ses_holder" {
			t.Fatalf("the claim after the delivery is held by %q, want ses_holder", holder)
		}
	})
	t.Run("reaper", func(t *testing.T) {
		t.Parallel()
		claimant, observer := trailingListeners(t)
		claimRole(t, claimant, "ses_holder", "unread")
		began := stallSessionReads(t, observer.consumers, observer.sessions, "ses_holder")
		fake := clocktest.New(time.Now())
		live := func(sessionID string) bool {
			return roleHolderMayBeLive(logging.New("test"), fake, observer.sessions, sessionID)
		}
		type sweepAnswer struct {
			sweep store.RoleClaimSweep
			err   error
		}
		swept := make(chan sweepAnswer, 1)
		go func() {
			// A live window of zero so the claim's own renewal keeps nothing here: what must
			// keep it is the session bucket the reaper cannot read.
			sweep, err := observer.registry.ReapRoleClaims(context.Background(), live, observer.sessions.TTL(), 0)
			swept <- sweepAnswer{sweep: sweep, err: err}
		}()
		answer := pastStalledRead(t, fake, began, "ses_holder", backgroundLeaderRead, swept, "the role reaper's sweep")
		if answer.err != nil || answer.sweep.Reaped != 0 {
			t.Fatalf("reap role claims while the holder's session cannot be read = %+v, %v; want none", answer.sweep, answer.err)
		}
		if holder := holderOf(t, claimant, "unread"); holder != "ses_holder" {
			t.Fatalf("the claim after the reaper is held by %q, want ses_holder", holder)
		}
	})
	t.Run("a resolution's read of its holder", func(t *testing.T) {
		t.Parallel()
		// holderRecord is the holder read of every resolution through roleHolderSessions and
		// cachedThenLeaderHolderSessions, the lookup's and the role delivery's among them. Its
		// read here is one of the row's own: it hands over the context holderRecord gives it on
		// began, as a leader read that stallSessionReads holds does, and holds until that
		// context ends, as a bucket that stopped answering would. The registry holds no entry
		// for ses_holder, so its cache shows it nothing live and holderRecord reads.
		// The caller's context reports a deadline (clock.WithShownTimeout on the fake), so the
		// read's bound is the fake's own deadline context, which the fake ends inline in Advance.
		_, sessions := setupSessionsTest(t, nil, nil)
		fake := clocktest.New(time.Now())
		ctx, cancel := clock.WithShownTimeout(fake, t.Context(), time.Hour)
		defer cancel()
		began := &testwait.Stream[stalledRead]{}
		read := func(readCtx context.Context, sessionID string) (session.SessionEntry, error) {
			began.Add(stalledRead{key: "ses_holder", ctx: readCtx})
			<-readCtx.Done()
			return session.SessionEntry{}, fmt.Errorf("read session %s from the bucket: %w", sessionID, readCtx.Err())
		}
		type holderAnswer struct {
			entry session.SessionEntry
			err   error
		}
		answered := make(chan holderAnswer, 1)
		go func() {
			entry, err := holderRecord(ctx, fake, sessions, "ses_holder", read)
			answered <- holderAnswer{entry: entry, err: err}
		}()
		answer := pastStalledRead(t, fake, began, "ses_holder", leaderRead, answered, "holderRecord")
		if !errors.Is(answer.err, context.DeadlineExceeded) {
			t.Fatalf("holderRecord once the bound of its read passed = %+v, %v; want the read's context.DeadlineExceeded", answer.entry, answer.err)
		}
	})
}

func TestPublishHandler_ReportsRoleHolderOnlyWhenLive(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	if err := sessions.Put("ses_holder", session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
		t.Fatalf("register holder: %v", err)
	}
	if _, err := registry.SetRole("ses_holder", "test-machine", "reviewer", false); err != nil {
		t.Fatalf("set holder: %v", err)
	}
	state := withPublishRoute(t, &listenerDeps{client: client, registry: registry, sessions: sessions})
	handler := publishHandler(state, logging.New("test"))
	// Each subtest is a test of its own to testnats.URL, with an account of its own, so the holder
	// stand-in connects with the parent's.
	uri := testnats.URL(t)

	t.Run("unheld role is kept and answered 202 without publishing on the role topic", func(t *testing.T) {
		roleProbe, err := client.Conn.SubscribeSync("notifications.role.unheld")
		if err != nil {
			t.Fatalf("subscribe to unheld role: %v", err)
		}
		t.Cleanup(func() { _ = roleProbe.Unsubscribe() })
		exceptionProbe, err := client.Conn.SubscribeSync("notifications.envoy.exceptions.notifications.role.unheld")
		if err != nil {
			t.Fatalf("subscribe to unheld-role exception lane: %v", err)
		}
		t.Cleanup(func() { _ = exceptionProbe.Unsubscribe() })
		if err := client.Conn.Flush(); err != nil {
			t.Fatalf("flush unheld-role subscriptions: %v", err)
		}

		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"notifications.role.unheld","source_session":"ses_holder_only_sender","message":"please review"}`))
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 for a kept message; body = %s", recorder.Code, recorder.Body.String())
		}
		t.Logf("publish unheld role: %s", recorder.Body.String())
		var kept struct {
			Kept       bool   `json:"kept"`
			KeptReason string `json:"kept_reason"`
			Holder     string `json:"holder"`
		}
		if err := json.NewDecoder(recorder.Body).Decode(&kept); err != nil {
			t.Fatalf("decode the kept answer: %v", err)
		}
		if !kept.Kept || kept.KeptReason != "unclaimed" || kept.Holder != "" {
			t.Fatalf("kept answer = %+v, want kept with reason unclaimed and no holder", kept)
		}
		// The keep hands the role's lane over on a goroutine of its own (startHandover), which
		// publishes on the route's connection too: once it has ended, the route and its handover
		// have made every publish they make, and a marker on each probe's own connection, the
		// route's (nothingHeardBefore), reaches the probe after any of them.
		awaitKeptHandoversIdle(t, state.delivery, "unheld")
		nothingHeardBefore(t, roleProbe, "an unheld role message on the role topic")
		nothingHeardBefore(t, exceptionProbe, "an unheld-role exception")
	})

	t.Run("live holder is returned", func(t *testing.T) {
		startStandIn(t, uri, "ses_holder")
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"notifications.role.reviewer","message":"please review"}`))
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
		}
		t.Logf("publish live-held role: %s", recorder.Body.String())
		var response struct {
			Holder string `json:"holder"`
		}
		if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
			t.Fatalf("decode publish holder: %v", err)
		}
		if response.Holder != "ses_holder" {
			t.Fatalf("holder = %q, want ses_holder", response.Holder)
		}
	})

	t.Run("a lapsed holder keeps its claim, so the publish is kept for it and the lookup answers 404", func(t *testing.T) {
		if err := sessions.Delete(context.Background(), "ses_holder"); err != nil {
			t.Fatalf("delete holder session: %v", err)
		}
		publishRecorder := httptest.NewRecorder()
		handler.ServeHTTP(publishRecorder, httptest.NewRequest(
			http.MethodPost,
			"/v1/messages/publish",
			strings.NewReader(`{"topic":"notifications.role.reviewer","source_session":"ses_holder_only_sender","message":"please review"}`),
		))
		// A claim whose holder is not live is kept for, as a role nobody claims is: the copy
		// waits on the role's kept lane for the next session that holds the role live, and the
		// answer names the holder the 404 would have named (roleKeepable).
		if publishRecorder.Code != http.StatusAccepted {
			t.Fatalf("publish status = %d, want 202 with the message kept; body = %s", publishRecorder.Code, publishRecorder.Body.String())
		}
		var kept struct {
			EventID     string `json:"event_id"`
			Holder      string `json:"holder"`
			HolderState string `json:"holder_state"`
			Kept        bool   `json:"kept"`
			KeptReason  string `json:"kept_reason"`
			KeptUntil   int64  `json:"kept_until"`
		}
		if err := json.NewDecoder(publishRecorder.Body).Decode(&kept); err != nil {
			t.Fatalf("decode the kept answer: %v", err)
		}
		if !kept.Kept || kept.KeptReason != "holder_lapsed" || kept.Holder != "ses_holder" || kept.HolderState != "gone" || kept.KeptUntil == 0 {
			t.Fatalf("kept answer = %+v, want kept with reason holder_lapsed naming ses_holder as gone, and its kept_until", kept)
		}
		waitForKeptRoleMessage(t, client, "reviewer", kept.EventID)
		roleRecorder := httptest.NewRecorder()
		roleGetHandler(state, logging.New("test")).ServeHTTP(roleRecorder, httptest.NewRequest(http.MethodGet, "/v1/roles/reviewer", nil))
		if roleRecorder.Code != http.StatusNotFound {
			t.Fatalf("role lookup status = %d, want 404; body = %s", roleRecorder.Code, roleRecorder.Body.String())
		}
		if holder, err := registry.RoleHolder("reviewer"); err != nil || holder != "ses_holder" {
			t.Fatalf("the claim after the kept publish = %q, %v; want ses_holder's, retained", holder, err)
		}
	})
}

func TestRoleGetHandlerReturnsLiveHolder(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	if err := sessions.Put("ses_holder", session.SessionEntry{MachineID: "test-machine", Host: "example-host-a", SelfSubscribed: true}); err != nil {
		t.Fatalf("register holder: %v", err)
	}
	if _, err := registry.SetRole("ses_holder", "test-machine", "reviewer", false); err != nil {
		t.Fatalf("set holder: %v", err)
	}
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	mux := http.NewServeMux()
	registerV1Routes(mux, state, "test-machine", logging.New("test"))

	t.Run("live", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/roles/reviewer", nil))
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
		}
		var response struct {
			Role      string `json:"role"`
			Holder    string `json:"holder"`
			MachineID string `json:"machine_id"`
			Host      string `json:"host"`
			LastSeen  int64  `json:"last_seen"`
		}
		if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
			t.Fatalf("decode role response: %v", err)
		}
		if response.Role != "reviewer" || response.Holder != "ses_holder" || response.LastSeen == 0 {
			t.Fatalf("role response = %+v", response)
		}
		if response.MachineID != "test-machine" {
			t.Fatalf("machine_id = %q, want the routing listener's own machine unchanged", response.MachineID)
		}
		if response.Host != "example-host-a" {
			t.Fatalf("host = %q, want the holder's reported host", response.Host)
		}
	})

	t.Run("unheld", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/roles/unheld", nil))
		if recorder.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404; body = %s", recorder.Code, recorder.Body.String())
		}
		if body := recorder.Body.String(); body != "{\"error\":\"no holder for role unheld\",\"reason\":\"unclaimed\",\"claim_revision\":0}\n" {
			t.Fatalf("body = %q", body)
		}
	})
}

// A restored role claim routes while its holder is live, survives the holder's absence for one
// session TTL after the registry opened, and is released after that. Deleting the holder's session
// ends its liveness and the registry's clock ends the grace window, so no step waits on a real TTL
// and none can lose a race with one: both listeners' session registries judge the holder on one
// fake that stands still (session.WithSessionClock), and the session bucket keeps its record past
// any run of the test binary (stagedAhead), so nats-server drops nothing while the row runs.
func TestRoleClaimRestoresWhileHolderIsLiveAndDropsAfterTTL(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	const (
		sessionID  = "ses_role_restart"
		role       = "restart-survivor"
		sessionTTL = stagedAhead
	)
	sessionClock := clocktest.New(time.Now())
	firstRegistry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open first role registry: %v", err)
	}
	firstSessions, err := session.OpenSessionRegistry(t.Context(), client.Conn,
		session.WithSessionReplicas(1),
		session.WithSessionTTL(sessionTTL),
		session.WithSessionClock(sessionClock.Now))
	if err != nil {
		t.Fatalf("open first session registry: %v", err)
	}
	if err := firstSessions.Put(sessionID, session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
		t.Fatalf("register role holder: %v", err)
	}
	firstState := withRoleClaimDrain(t, &listenerDeps{client: client, registry: firstRegistry, sessions: firstSessions})
	claim := httptest.NewRecorder()
	roleSetHandler(firstState, "test-machine", logging.New("test")).ServeHTTP(
		claim,
		httptest.NewRequest(
			http.MethodPost,
			"/v1/roles/set",
			strings.NewReader(`{"session_id":"ses_role_restart","role":"restart-survivor","soft":true,"previous_session_id":"ses_previous"}`),
		),
	)
	if claim.Code != http.StatusOK {
		t.Fatalf("claim role: status = %d, body = %s", claim.Code, claim.Body.String())
	}
	persisted, err := firstRegistry.RoleClaim(context.Background(), role)
	if err != nil {
		t.Fatalf("read persisted role claim: %v", err)
	}
	if persisted.HolderSessionID != sessionID || persisted.ClaimedAt <= 0 ||
		persisted.PreviousSessionID != "ses_previous" {
		t.Fatalf("persisted claim = %+v", persisted)
	}

	var elapsed atomic.Int64
	opened := time.Now()
	clock := func() time.Time { return opened.Add(time.Duration(elapsed.Load())) }
	restoredRegistry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1), store.WithClock(clock))
	if err != nil {
		t.Fatalf("restore role registry: %v", err)
	}
	restoredSessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1), session.WithSessionClock(sessionClock.Now))
	if err != nil {
		t.Fatalf("restore session registry: %v", err)
	}
	waitForSessions(t, restoredSessions)
	restoredState := &listenerDeps{client: client, registry: restoredRegistry, sessions: restoredSessions}
	get := func() *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		roleGetHandler(restoredState, logging.New("test")).ServeHTTP(
			recorder,
			httptest.NewRequest(http.MethodGet, "/v1/roles/"+role, nil),
		)
		return recorder
	}

	if response := get(); response.Code != http.StatusOK {
		t.Fatalf("restored live role: status = %d, body = %s", response.Code, response.Body.String())
	}

	if err := restoredSessions.Delete(context.Background(), sessionID); err != nil {
		t.Fatalf("expire restored holder: %v", err)
	}
	if response := get(); response.Code != http.StatusNotFound {
		t.Fatalf("unregistered restored role: status = %d, want 404; body = %s", response.Code, response.Body.String())
	}
	if holder, err := restoredRegistry.RoleHolder(role); err != nil || holder != sessionID {
		t.Fatalf("restored grace claim = %q, %v; want %q", holder, err, sessionID)
	}

	if ttl := restoredSessions.TTL(); ttl != sessionTTL {
		t.Fatalf("restored session TTL = %s, want the bucket's %s", ttl, sessionTTL)
	}
	// The grace a restored claim's holder gets to register again is the live window, the window
	// that makes a session live to every other reader, and no longer the bucket's maximum age,
	// which a deployment raises past the gone horizon for reasons that have nothing to do with
	// how long a restarted listener waits for a holder.
	live, _ := restoredSessions.Windows()
	elapsed.Store(int64(live))
	if response := get(); response.Code != http.StatusNotFound {
		t.Fatalf("expired role status = %d, want 404; body = %s", response.Code, response.Body.String())
	}
	if holder, err := restoredRegistry.RoleHolder(role); err != nil || holder != sessionID {
		t.Fatalf("the claim after the grace and a lookup = %q, %v; want %q, since a lookup releases nothing", holder, err, sessionID)
	}
	sweep, err := restoredRegistry.ReapRoleClaims(context.Background(), func(id string) bool {
		return roleHolderMayBeLive(logging.New("test"), restoredState.clk(), restoredSessions, id)
	}, live, live)
	if err != nil || sweep.Reaped != 1 {
		t.Fatalf("the role reaper released %+v, %v; want the one claim whose holder is gone", sweep, err)
	}
	if holder, err := restoredRegistry.RoleHolder(role); err != nil || holder != "" {
		t.Fatalf("expired role claim = %q, %v; want removed", holder, err)
	}
}

func TestRoleSetHandlerSoftClaim(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	for _, id := range []string{"ses_live", "ses_resumer", "ses_heir"} {
		if err := sessions.Put(id, session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}
	state := withRoleClaimDrain(t, &listenerDeps{client: client, registry: registry, sessions: sessions})
	mux := http.NewServeMux()
	registerV1Routes(mux, state, "test-machine", logging.New("test"))
	post := func(body string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/roles/set", strings.NewReader(body)))
		return recorder
	}

	t.Run("live holder is refused with 409 naming the holder", func(t *testing.T) {
		if rec := post(`{"session_id":"ses_live","role":"sre"}`); rec.Code != http.StatusOK {
			t.Fatalf("seed hard claim: status = %d, body = %s", rec.Code, rec.Body.String())
		}
		rec := post(`{"session_id":"ses_resumer","role":"sre","soft":true}`)
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409; body = %s", rec.Code, rec.Body.String())
		}
		var response struct {
			Error  string `json:"error"`
			Role   string `json:"role"`
			Holder string `json:"holder"`
		}
		if err := json.NewDecoder(rec.Body).Decode(&response); err != nil {
			t.Fatalf("decode 409 body: %v", err)
		}
		if response.Role != "sre" || response.Holder != "ses_live" || response.Error == "" {
			t.Fatalf("409 body = %+v", response)
		}
		holder, err := registry.RoleHolder("sre")
		if err != nil || holder != "ses_live" {
			t.Fatalf("holder after refused soft claim = %q, %v; want ses_live", holder, err)
		}
	})

	t.Run("dead holder is superseded", func(t *testing.T) {
		// ses_live's session entry ages out at the session bucket's maximum age; here it is
		// deleted, which is what the listener observes either way.
		if err := sessions.Delete(context.Background(), "ses_live"); err != nil {
			t.Fatalf("expire holder session: %v", err)
		}
		rec := post(`{"session_id":"ses_heir","role":"sre","soft":true}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
		}
		holder, err := registry.RoleHolder("sre")
		if err != nil || holder != "ses_heir" {
			t.Fatalf("holder after soft claim over dead holder = %q, %v; want ses_heir", holder, err)
		}
	})

	t.Run("hard claim still takes a live holder's role", func(t *testing.T) {
		rec := post(`{"session_id":"ses_resumer","role":"sre"}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
		}
		holder, err := registry.RoleHolder("sre")
		if err != nil || holder != "ses_resumer" {
			t.Fatalf("holder after hard claim = %q, %v; want ses_resumer", holder, err)
		}
	})

	t.Run("a live predecessor of the claimant's own client instance gives up the role", func(t *testing.T) {
		// ses_resumer holds the role and is still live (a fork's parent keeps
		// heartbeating). The forked child runs inside the same client instance
		// - one Oh My Pi Envoy extension instance, one Claude Code
		// channel-server process - and names it as its predecessor, so the
		// role is the same conversation's and passes to the child.
		const instance = "4f1c2a9e8b7d6c5a4f1c2a9e8b7d6c5a"
		for _, id := range []string{"ses_resumer", "ses_fork_child"} {
			if err := sessions.Put(id, session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true, ClientInstanceID: instance}); err != nil {
				t.Fatalf("register %s in the forking client instance: %v", id, err)
			}
		}
		rec := post(`{"session_id":"ses_fork_child","role":"sre","soft":true,"previous_session_id":"ses_resumer"}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
		}
		holder, err := registry.RoleHolder("sre")
		if err != nil || holder != "ses_fork_child" {
			t.Fatalf("holder after child's soft claim = %q, %v; want ses_fork_child", holder, err)
		}
	})

	t.Run("a live holder that is not the declared predecessor is still refused", func(t *testing.T) {
		// ses_resumer now resumes its own transcript, which still records the
		// role, but the live child holds it and ses_resumer continues nobody.
		rec := post(`{"session_id":"ses_resumer","role":"sre","soft":true,"previous_session_id":"ses_heir"}`)
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409; body = %s", rec.Code, rec.Body.String())
		}
		holder, err := registry.RoleHolder("sre")
		if err != nil || holder != "ses_fork_child" {
			t.Fatalf("holder after refused claim = %q, %v; want ses_fork_child", holder, err)
		}
	})

	t.Run("a holder no session can register as is superseded", func(t *testing.T) {
		// ses:bad is outside nats.go's key alphabet, so no session registers under it, and its
		// interest can be neither read nor written (bus.ErrInvalidKey). An earlier build's
		// bare-string claim, or a direct bucket write, can still name it as the holder.
		roles, err := client.JS().KeyValue(bus.RoleClaimBucket)
		if err != nil {
			t.Fatalf("open the role bucket: %v", err)
		}
		if _, err := roles.Put("legacy", []byte("ses:bad")); err != nil {
			t.Fatalf("store the bare-string ses:bad claim: %v", err)
		}
		rec := post(`{"session_id":"ses_heir","role":"legacy","soft":true}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", rec.Code, rec.Body.String())
		}
		holder, err := registry.RoleHolder("legacy")
		if err != nil || holder != "ses_heir" {
			t.Fatalf("holder after soft claim over ses:bad = %q, %v; want ses_heir", holder, err)
		}
	})
}

// registerInstance registers sessionID through sessions as its client instance's plugin does, with
// the client instance id that instance mints at its own start (empty for a client predating the
// field).
func registerInstance(t *testing.T, sessions *session.SessionRegistry, sessionID, instanceID string) {
	t.Helper()
	if err := sessions.Put(sessionID, session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true, ClientInstanceID: instanceID}); err != nil {
		t.Fatalf("register %s: %v", sessionID, err)
	}
}

// A soft claim that names a predecessor asks which client instance that predecessor belongs to -
// one Oh My Pi Envoy extension instance, one Claude Code channel-server process - and takes the
// role from it only when the predecessor has no live entry, when its entry carries the claimant's
// own instance id, or when either side carries no instance id at all. A predecessor still live
// inside another instance keeps the role: knowing its session id is not enough to take it.
//
// The rows share one pair of listeners (trailingListeners), each row with session ids and a role
// of its own and a claim route of its own whose log it reads alone: claimant, whose session cache
// follows its bucket, serves every row but two. The row about a cache that trails its bucket posts
// through that pair's observer (route(observer)). The row whose predecessor cannot be read builds a
// pair of its own, stalls that read on its own observer, and runs that observer's routes on a fake
// clock it moves.
func TestRoleSetHandlerSoftClaimPredecessorInstance(t *testing.T) {
	t.Parallel()
	const (
		claimantInstance = "4f1c2a9e8b7d6c5a4f1c2a9e8b7d6c5a"
		otherInstance    = "9b8a7c6d5e4f3a2b9b8a7c6d5e4f3a2b"
	)
	claimant, observer := trailingListeners(t)
	// route is POST /v1/roles/set on d, through a handler whose log is the row's own.
	route := func(d *listenerDeps) (*bytes.Buffer, func(body string) *httptest.ResponseRecorder) {
		logs := &bytes.Buffer{}
		handler := roleSetHandler(d, "test-machine", logging.NewWithWriter("test", logs))
		return logs, func(body string) *httptest.ResponseRecorder {
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/roles/set", strings.NewReader(body)))
			return recorder
		}
	}
	claim := func(t *testing.T, post func(string) *httptest.ResponseRecorder, body string) {
		t.Helper()
		if rec := post(body); rec.Code != http.StatusOK {
			t.Fatalf("seed claim %s: status = %d, body = %s", body, rec.Code, rec.Body.String())
		}
	}
	holderOf := func(t *testing.T, registry *store.Registry, role string) string {
		t.Helper()
		holder, err := registry.RoleHolder(role)
		if err != nil {
			t.Fatalf("read the %s claim: %v", role, err)
		}
		return holder
	}

	t.Run("a live predecessor of another client instance keeps the role", func(t *testing.T) {
		t.Parallel()
		// The predecessor is another process entirely, whose session id this claimant knows: a
		// resumed transcript records it, and the role must not follow the id out of its own
		// instance.
		const pred, claimer, role = "ses_pred_live_elsewhere", "ses_claimant_live_elsewhere", "sre-live-elsewhere"
		_, post := route(claimant)
		registerInstance(t, claimant.sessions, pred, otherInstance)
		claim(t, post, fmt.Sprintf(`{"session_id":%q,"role":%q}`, pred, role))
		registerInstance(t, claimant.sessions, claimer, claimantInstance)
		rec := post(fmt.Sprintf(`{"session_id":%q,"role":%q,"soft":true,"previous_session_id":%q}`, claimer, role, pred))
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), fmt.Sprintf(`"holder":%q`, pred)) {
			t.Fatalf("soft claim naming a predecessor live in another client instance: status %d %s, want 409 naming %s", rec.Code, rec.Body.String(), pred)
		}
		if holder := holderOf(t, claimant.registry, role); holder != pred {
			t.Fatalf("holder after the refused claim = %q, want %s", holder, pred)
		}
	})

	t.Run("a predecessor with no registry entry gives up the role", func(t *testing.T) {
		t.Parallel()
		// The predecessor's process is gone: its entry has left the session bucket (aged out at
		// the bucket's maximum age, deleted here), and its role is the resumed session's to take
		// whatever instance that predecessor ran in.
		const pred, claimer, role = "ses_pred_gone", "ses_claimant_after_gone", "sre-gone"
		_, post := route(claimant)
		registerInstance(t, claimant.sessions, pred, otherInstance)
		claim(t, post, fmt.Sprintf(`{"session_id":%q,"role":%q}`, pred, role))
		if err := claimant.sessions.Delete(context.Background(), pred); err != nil {
			t.Fatalf("end the predecessor's session: %v", err)
		}
		registerInstance(t, claimant.sessions, claimer, claimantInstance)
		rec := post(fmt.Sprintf(`{"session_id":%q,"role":%q,"soft":true,"previous_session_id":%q}`, claimer, role, pred))
		if rec.Code != http.StatusOK {
			t.Fatalf("soft claim naming a predecessor the bucket has lost: status %d %s, want 200", rec.Code, rec.Body.String())
		}
		if holder := holderOf(t, claimant.registry, role); holder != claimer {
			t.Fatalf("holder after the claim = %q, want %s", holder, claimer)
		}
	})

	t.Run("a claim from the process that holds the role keeps it", func(t *testing.T) {
		t.Parallel()
		// The holder's own process re-claims its role and names a predecessor of another
		// instance. The predecessor rule is never reached: the role is held under this
		// claimant's own session id, by the very process making the claim, so the route
		// decides on that claim alone.
		const holder, other, role = "ses_holder_own_process", "ses_other_own_process", "sre-own-process"
		_, post := route(claimant)
		registerInstance(t, claimant.sessions, holder, claimantInstance)
		claim(t, post, fmt.Sprintf(`{"session_id":%q,"role":%q,"client_instance_id":%q}`, holder, role, claimantInstance))
		registerInstance(t, claimant.sessions, other, otherInstance)
		rec := post(fmt.Sprintf(`{"session_id":%q,"role":%q,"soft":true,"previous_session_id":%q,"client_instance_id":%q}`, holder, role, other, claimantInstance))
		if rec.Code != http.StatusOK {
			t.Fatalf("the holder's own soft claim: status %d %s, want 200", rec.Code, rec.Body.String())
		}
		if got := holderOf(t, claimant.registry, role); got != holder {
			t.Fatalf("holder after its own claim = %q, want %s", got, holder)
		}
	})

	t.Run("a live predecessor gives the role up to the process the request states", func(t *testing.T) {
		t.Parallel()
		// The claimant states its own process rather than leaving the route to read it from
		// its registration, and the predecessor belongs to that same process: the role
		// follows it, and the takeover is not the logged one, since neither side is
		// unidentified. The claimant's registration carries no instance at all, so this is
		// the stated id deciding and not the stored one.
		const pred, claimer, role = "ses_pred_stated_process", "ses_claimant_stated_process", "sre-stated-process"
		logs, post := route(claimant)
		registerInstance(t, claimant.sessions, pred, claimantInstance)
		claim(t, post, fmt.Sprintf(`{"session_id":%q,"role":%q}`, pred, role))
		registerInstance(t, claimant.sessions, claimer, "")
		rec := post(fmt.Sprintf(`{"session_id":%q,"role":%q,"soft":true,"previous_session_id":%q,"client_instance_id":%q}`, claimer, role, pred, claimantInstance))
		if rec.Code != http.StatusOK {
			t.Fatalf("soft claim stating the predecessor's own client instance: status %d %s, want 200", rec.Code, rec.Body.String())
		}
		if holder := holderOf(t, claimant.registry, role); holder != claimer {
			t.Fatalf("holder after the claim = %q, want %s", holder, claimer)
		}
		if logged := logs.String(); strings.Contains(logged, "carries no client instance id") {
			t.Fatalf("takeover log = %q, want none: the request named the instance both sides share", logged)
		}
	})

	for _, tc := range []struct {
		name                string
		claimantInstance    string
		predecessorInstance string
		pred, claimer, role string
	}{
		{
			name:             "a claimant with no client instance id takes the role",
			claimantInstance: "", predecessorInstance: otherInstance,
			pred: "ses_pred_of_unidentified_claimant", claimer: "ses_unidentified_claimant", role: "sre-unidentified-claimant",
		},
		{
			name:             "a predecessor with no client instance id gives up the role",
			claimantInstance: claimantInstance, predecessorInstance: "",
			pred: "ses_unidentified_pred", claimer: "ses_claimant_of_unidentified_pred", role: "sre-unidentified-pred",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// A client predating the field names no instance, and must still recover its own
			// role rather than be stranded by the new rule; the listener logs the takeover with both
			// session ids, since this is the one it cannot tell from another instance's.
			logs, post := route(claimant)
			registerInstance(t, claimant.sessions, tc.pred, tc.predecessorInstance)
			claim(t, post, fmt.Sprintf(`{"session_id":%q,"role":%q}`, tc.pred, tc.role))
			registerInstance(t, claimant.sessions, tc.claimer, tc.claimantInstance)
			rec := post(fmt.Sprintf(`{"session_id":%q,"role":%q,"soft":true,"previous_session_id":%q}`, tc.claimer, tc.role, tc.pred))
			if rec.Code != http.StatusOK {
				t.Fatalf("soft claim with a missing client instance id: status %d %s, want 200", rec.Code, rec.Body.String())
			}
			if holder := holderOf(t, claimant.registry, tc.role); holder != tc.claimer {
				t.Fatalf("holder after the claim = %q, want %s", holder, tc.claimer)
			}
			logged := logs.String()
			if !strings.Contains(logged, fmt.Sprintf(`"session_id":%q`, tc.claimer)) || !strings.Contains(logged, fmt.Sprintf(`"previous_session_id":%q`, tc.pred)) {
				t.Fatalf("takeover log = %q, want a line naming both session ids", logged)
			}
		})
	}

	t.Run("a claim leaves the claimant's stored client instance id as it found it", func(t *testing.T) {
		t.Parallel()
		// The claim refreshes the claimant's registration, and that refresh must leave the id the
		// next soft claim's predecessor rule reads: a claim that cleared it would demote every
		// later claim. The instance the request states is not written there either, whatever it
		// names: one registration per session id is a non-goal, and a second process claiming
		// under this id must leave the registration of the process that registered it alone.
		const claimer, role = "ses_claimant_keeps_instance", "sre-keeps-instance"
		_, post := route(claimant)
		registerInstance(t, claimant.sessions, claimer, claimantInstance)
		claim(t, post, fmt.Sprintf(`{"session_id":%q,"role":%q,"soft":true,"client_instance_id":%q}`, claimer, role, otherInstance))
		stored, err := claimant.sessions.Refresh(testwait.Context(t), claimer)
		if err != nil {
			t.Fatalf("read the claimant's entry back from the bucket: %v", err)
		}
		if stored.ClientInstanceID != claimantInstance {
			t.Fatalf("stored client instance id after the claim = %q, want %q", stored.ClientInstanceID, claimantInstance)
		}
	})

	t.Run("a predecessor whose entry cannot be read keeps the role", func(t *testing.T) {
		t.Parallel()
		// A read that does not answer takes nothing from a holder, predecessor or not: the claim
		// is the bus-unavailable 503 naming the predecessor's read, once that read's bound has
		// passed on the route's clock. Only the predecessor's reads stall, so the claimant's own
		// reads answer and the read that ends the claim is the one this row is about.
		claimant, observer := trailingListeners(t) // a pair of its own, whose observer the row stalls
		claimRole(t, claimant, "ses_pred", "unread-predecessor")
		registerInstance(t, observer.sessions, "ses_claimant", claimantInstance)
		began := stallSessionReads(t, observer.consumers, observer.sessions, "ses_pred")
		fake := clocktest.New(time.Now())
		observer.clock = fake
		answered := serveOnItsOwn(roleSetHandler(observer, "test-machine", logging.New("test")), httptest.NewRequest(http.MethodPost, "/v1/roles/set",
			strings.NewReader(`{"session_id":"ses_claimant","role":"unread-predecessor","soft":true,"previous_session_id":"ses_pred"}`)))
		recorder := pastStalledRead(t, fake, began, "ses_pred", leaderRead, answered, "the soft claim naming ses_pred")
		const read = "read role predecessor registration: read session ses_pred from the bucket: context deadline exceeded"
		if recorder.Code != http.StatusServiceUnavailable || !strings.Contains(recorder.Body.String(), read) {
			t.Fatalf("soft claim whose predecessor cannot be read: status %d %s, want 503 naming %q", recorder.Code, recorder.Body.String(), read)
		}
		if holder := holderOf(t, claimant.registry, "unread-predecessor"); holder != "ses_pred" {
			t.Fatalf("holder after the unanswered read = %q, want ses_pred", holder)
		}
	})

	t.Run("a cached predecessor entry the bucket has replaced does not decide", func(t *testing.T) {
		t.Parallel()
		// The observer's cache still holds an entry of the instance the claimant belongs to,
		// while the bucket's entry says the predecessor now runs in another one. The cache trails
		// the bucket, so it cannot be what decides: the bucket's entry is read, and the live
		// predecessor keeps the role.
		const pred, claimer, role = "ses_pred_replaced", "ses_claimant_of_replaced", "contested-instance"
		claimRole(t, claimant, pred, role)
		registerInstance(t, observer.sessions, pred, claimantInstance)
		registerInstance(t, claimant.sessions, pred, otherInstance)
		registerInstance(t, observer.sessions, claimer, claimantInstance)
		if cached, err := observer.sessions.Get(pred); err != nil || cached.ClientInstanceID != claimantInstance {
			t.Fatalf("the observer's cached predecessor = %+v, %v; want the claimant's instance %q", cached, err, claimantInstance)
		}
		if current, err := claimant.sessions.Refresh(testwait.Context(t), pred); err != nil || current.ClientInstanceID != otherInstance {
			t.Fatalf("the bucket's predecessor = %+v, %v; want instance %q", current, err, otherInstance)
		}
		_, post := route(observer)
		rec := post(fmt.Sprintf(`{"session_id":%q,"role":%q,"soft":true,"previous_session_id":%q}`, claimer, role, pred))
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), fmt.Sprintf(`"holder":%q`, pred)) {
			t.Fatalf("soft claim decided on a trailing cache: status %d %s, want 409 naming %s", rec.Code, rec.Body.String(), pred)
		}
		if holder := holderOf(t, claimant.registry, role); holder != pred {
			t.Fatalf("holder after the refused claim = %q, want %s", holder, pred)
		}
	})
}

// A soft claim that states no client instance is weighed against its named predecessor with the
// instance the claimant's registration carries, read from the record the refresh of that
// registration read from the stream leader (session.SessionRegistry.PutClearingGap), not from the
// entry a trailing cache still holds. The observer cached the claimant registered under one
// instance; the claimant then registered again, through the other listener, under the instance its
// live predecessor runs in, which the observer's cache has not followed. The predecessor gives the
// role up to the instance it runs in. Control: with the fallback taken from the cached entry alone
// (roleSetHandler's `if own` block deleted), the claimant reads as another instance and the live
// predecessor keeps the role, a 409 naming it.
func TestASoftClaimFallsBackToTheClaimantsInstanceTheRefreshReadNotATrailingCache(t *testing.T) {
	t.Parallel()
	const (
		cachedInstance = "1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a"
		bucketInstance = "2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b"
	)
	claimant, observer := trailingListeners(t)
	claimRole(t, claimant, "ses_pred", "trailing-claimant")
	registerInstance(t, claimant.sessions, "ses_pred", bucketInstance)
	registerInstance(t, observer.sessions, "ses_claimant", cachedInstance)
	registerInstance(t, claimant.sessions, "ses_claimant", bucketInstance)
	if cached, _ := observer.sessions.Lookup("ses_claimant"); cached.ClientInstanceID != cachedInstance {
		t.Fatalf("the observer's cached claimant carries instance %q, want %q: its cache does not trail the bucket, so this test proves nothing", cached.ClientInstanceID, cachedInstance)
	}
	recorder := httptest.NewRecorder()
	roleSetHandler(observer, "test-machine", logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/roles/set",
		strings.NewReader(`{"session_id":"ses_claimant","role":"trailing-claimant","soft":true,"previous_session_id":"ses_pred"}`)))
	if recorder.Code != http.StatusOK {
		t.Fatalf("soft claim naming a predecessor live in the instance the claimant's registration carries, through a listener whose cache holds the claimant's earlier instance: status %d %s, want 200", recorder.Code, recorder.Body.String())
	}
	if holder, err := claimant.registry.RoleHolder("trailing-claimant"); err != nil || holder != "ses_claimant" {
		t.Fatalf("holder after the claim = %q, %v; want ses_claimant", holder, err)
	}
}

func TestSubscribeHandlerWarnsWhenGitHubRepositoryIsUnwired(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	inspector := &fakeStreamInfo{info: &nats.StreamInfo{}}
	state := onStillClock(&listenerDeps{
		client:     client,
		registry:   registry,
		sessions:   sessions,
		consumers:  setupSessionConsumers(t, client),
		streamName: "notifications",
		streamInfo: inspector,
	}, clocktest.New(time.Now()))

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(`{
		"session_id":"ses_subscriber",
		"self_subscribed":true,
		"delivery":{"consumer":true,"epoch":"e"},
		"topics":["notifications.github.example-org.example-repo.pr","notifications.github.example-org.example-repo.pr.>"]
	}`))
	subscribeHandler(state, "test-machine", logging.New("test")).ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	t.Logf("subscribe unwired repository: %s", recorder.Body.String())
	var response struct {
		Warnings []string `json:"warnings"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode subscribe response: %v", err)
	}
	const want = "no GitHub event for example-org/example-repo in the stream's retention window; is the App installed there?"
	if len(response.Warnings) != 1 || response.Warnings[0] != want {
		t.Fatalf("warnings = %#v, want [%q]", response.Warnings, want)
	}
	if inspector.stream != "notifications" || inspector.subjectsFilter != "notifications.github.example-org.example-repo.>" {
		t.Fatalf("stream inspection = stream %q subjects_filter %q", inspector.stream, inspector.subjectsFilter)
	}
	if inspector.calls != 1 {
		t.Fatalf("stream inspector calls = %d, want one per repository", inspector.calls)
	}
}

func TestSubscribeHandlerWarnsWhenGitHubWiringLookupFails(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	inspector := &fakeStreamInfo{err: errors.New("nats unavailable")}
	state := onStillClock(&listenerDeps{
		client:     client,
		registry:   registry,
		sessions:   sessions,
		consumers:  setupSessionConsumers(t, client),
		streamName: "notifications",
		streamInfo: inspector,
	}, clocktest.New(time.Now()))

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(`{
		"session_id":"ses_subscriber",
		"self_subscribed":true,
		"delivery":{"consumer":true,"epoch":"e"},
		"topics":["notifications.github.example-org.example-repo.pr.>"]
	}`))
	subscribeHandler(state, "test-machine", logging.New("test")).ServeHTTP(recorder, request)

	var response struct {
		Warnings []string `json:"warnings"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode subscribe response: %v", err)
	}
	const want = "could not verify GitHub wiring for example-org/example-repo: nats unavailable"
	if len(response.Warnings) != 1 || response.Warnings[0] != want {
		t.Fatalf("warnings = %#v, want [%q]", response.Warnings, want)
	}
}

// Identical subscribe calls inside store.InterestRefreshAge (a session's heartbeats) write its
// interest row once: the first creates it, and each later call answers with that stored row,
// updated_at included, without a write. The session row is still written on every call.
func TestSubscribeHandlerWritesAnUnchangedInterestOnce(t *testing.T) {
	t.Parallel()
	const calls = 5
	registry, sessions := setupSessionsTest(t, nil, nil)
	state := onStillClock(&listenerDeps{registry: registry, sessions: sessions, consumers: setupSessionConsumers(t, nil)}, clocktest.New(time.Now()))
	conn := testnats.Connect(t, testnats.URL(t))
	t.Cleanup(conn.Close)
	js, err := conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	interests, err := js.KeyValue(bus.InterestBucket)
	if err != nil {
		t.Fatalf("interest bucket: %v", err)
	}
	sessionRows, err := js.KeyValue(bus.SessionBucket)
	if err != nil {
		t.Fatalf("session bucket: %v", err)
	}
	revision := func(kv nats.KeyValue) uint64 {
		t.Helper()
		entry, err := kv.Get("ses_steady")
		if err != nil {
			t.Fatalf("get ses_steady from %s: %v", kv.Bucket(), err)
		}
		return entry.Revision()
	}

	var first store.Interest
	var interestRevision, sessionRevision uint64
	for call := range calls {
		recorder := httptest.NewRecorder()
		subscribeHandler(state, "test-machine", logging.NewWithWriter("test", io.Discard)).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(`{
			"session_id":"ses_steady",
			"dir":"/work/steady",
			"self_subscribed":true,
			"delivery":{"consumer":true,"epoch":"e"},
			"topics":["notifications.team.steady"]
		}`)))
		if recorder.Code != http.StatusOK {
			t.Fatalf("subscribe %d: status %d, body %s", call, recorder.Code, recorder.Body.String())
		}
		var got store.Interest
		if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode subscribe %d: %v", call, err)
		}
		if call == 0 {
			first, interestRevision, sessionRevision = got, revision(interests), revision(sessionRows)
			continue
		}
		if !reflect.DeepEqual(got, first) {
			t.Fatalf("subscribe %d answered %+v, want the stored row %+v", call, got, first)
		}
		if got := revision(interests); got != interestRevision {
			t.Fatalf("subscribe %d moved the interest row from revision %d to %d", call, interestRevision, got)
		}
		if got := revision(sessionRows); got <= sessionRevision {
			t.Fatalf("subscribe %d left the session row at revision %d, want a write past %d", call, got, sessionRevision)
		}
		sessionRevision = revision(sessionRows)
	}
	if want := []string{contracts.LegacyAgentSubject("ses_steady"), "notifications.team.steady"}; !reflect.DeepEqual(first.Topics, want) || first.MachineID != "test-machine" || first.Dir != "/work/steady" {
		t.Fatalf("stored interest = %+v, want topics %v on test-machine in /work/steady", first, want)
	}
}

func TestUnwiredRepositoryWarningSkipsWildcardRepositorySegment(t *testing.T) {
	t.Parallel()
	inspector := &fakeStreamInfo{info: &nats.StreamInfo{}}
	deps := &listenerDeps{streamName: "notifications", streamInfo: inspector}
	if warning := unwiredRepositoryWarning(context.Background(), deps, "notifications.github.*.example-repo.pr.>", logging.New("test")); warning != "" {
		t.Fatalf("warning = %q, want no warning for invalid repository segment", warning)
	}
	if inspector.calls != 0 {
		t.Fatalf("stream inspector calls = %d, want zero for invalid repository segment", inspector.calls)
	}
}

// subscribeWarnings registers the topics for one session through subscribeHandler and returns the
// warnings its answer carries.
func subscribeWarnings(t *testing.T, state *listenerDeps, topics ...string) []string {
	t.Helper()
	body := consumerRegistration("ses_subscriber", "e", topics...)
	recorder := httptest.NewRecorder()
	subscribeHandler(state, "test-machine", logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(body)))
	if recorder.Code != http.StatusOK {
		t.Fatalf("subscribe %v: status %d, body %s", topics, recorder.Code, recorder.Body.String())
	}
	var response struct {
		Warnings []string `json:"warnings"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatal(err)
	}
	return response.Warnings
}

// A pull request's bare subject, `pr.<n>`, carries its lifecycle alone, so a session that follows
// it and nothing that reaches the pull request's reviews hears no review, comment or check of it,
// and the listener says so. The plugins register the bare subject beside every `pr.<n>.>`, and a
// session may follow the repository's pull requests or the whole repository instead: none of
// those is warned. Another pull request's family does not reach this one, and neither does a
// subject that only starts the same way (`pr.70` is not `pr.7`).
func TestSubscribeHandlerWarnsWhenAPullRequestSubscriptionCarriesOnlyItsLifecycle(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	inspector := &fakeStreamInfo{info: &nats.StreamInfo{State: nats.StreamState{Subjects: map[string]uint64{"notifications.github.example-org.example-repo.pr.1": 1}}}}
	state := onStillClock(&listenerDeps{client: client, registry: registry, sessions: sessions, consumers: setupSessionConsumers(t, client), streamName: "notifications", streamInfo: inspector}, clocktest.New(time.Now()))
	const bare = "notifications.github.example-org.example-repo.pr.7"
	want := bare + " carries only the pull request's own events (opened, synchronize, closed and its other actions): subscribe to " + bare + ".> for its reviews, comments, mentions and checks as well"
	for _, others := range [][]string{
		nil,
		{"notifications.github.example-org.example-repo.pr.8.>"},
		{"notifications.github.example-org.example-repo.pr.70.>"},
		{"notifications.github.example-org.example-repo.pr.7.checks"},
	} {
		if got := subscribeWarnings(t, state, append([]string{bare}, others...)...); len(got) != 1 || got[0] != want {
			t.Errorf("subscribe %s beside %v: warnings %q, want [%q]", bare, others, got, want)
		}
	}
	for _, covering := range []string{
		bare + ".>",
		bare + ".review",
		"notifications.github.example-org.example-repo.pr.>",
		"notifications.github.example-org.example-repo.>",
		"notifications.github.example-org.example-repo.pr.*.review",
	} {
		if got := subscribeWarnings(t, state, bare, covering); len(got) != 0 {
			t.Errorf("subscribe %s beside %s: warnings %q, want none", bare, covering, got)
		}
	}
	for _, family := range []string{bare + ".comment", "notifications.github.example-org.example-repo.issue.7"} {
		if got := subscribeWarnings(t, state, family); len(got) != 0 {
			t.Errorf("subscribe %s: warnings %q, want none", family, got)
		}
	}
}

// A GitHub topic writes each dot in a repository's name as `_`, and the token after the name is
// one of contracts.GithubTopicKinds, so a subscription whose token there is not a kind or a
// wildcard would receive nothing, and the listener warns. When a kind follows the extra tokens,
// or the name holds an empty token, the topic spells a dotted name with its dot, and the warning
// names the spelling Envoy publishes. Otherwise the token is a mistyped kind, and the warning names
// the kinds rather than suggesting a name that receives nothing either. A row per kind and
// wildcard holds that no published kind is mistaken for either.
func TestSubscribeHandlerWarnsWhenAGitHubTopicSpellsARepositoryWithADot(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	inspector := &fakeStreamInfo{info: &nats.StreamInfo{State: nats.StreamState{Subjects: map[string]uint64{"notifications.github.example-org.example-repo.pr.1": 1}}}}
	state := onStillClock(&listenerDeps{client: client, registry: registry, sessions: sessions, consumers: setupSessionConsumers(t, client), streamName: "notifications", streamInfo: inspector}, clocktest.New(time.Now()))
	warnings := func(t *testing.T, topic string) []string {
		t.Helper()
		return subscribeWarnings(t, state, topic)
	}
	for _, kind := range append(append([]string{}, contracts.GithubTopicKinds...), "*", ">") {
		topic := "notifications.github.example-org.example-repo." + kind
		if kind != ">" {
			topic += ".>"
		}
		if got := warnings(t, topic); len(got) != 0 {
			t.Errorf("subscribe %s: warnings %q, want none", topic, got)
		}
	}
	for _, tc := range []struct{ topic, spelled string }{
		{"notifications.github.acme.site.io.pr.7.>", "notifications.github.acme.site_io.pr.7.>"},
		{"notifications.github.acme.a.b.c.pr.>", "notifications.github.acme.a_b_c.pr.>"},
		{"notifications.github.sjawhar..github.>", "notifications.github.sjawhar._github.>"},
	} {
		want := tc.topic + ` spells a repository name with a dot, and GitHub topics write each dot in a name as "_": subscribe to ` + tc.spelled
		if got := warnings(t, tc.topic); len(got) != 1 || got[0] != want {
			t.Errorf("subscribe %s: warnings %q, want [%q]", tc.topic, got, want)
		}
	}
	kinds := strings.Join(contracts.GithubTopicKinds, ", ")
	for _, tc := range []struct{ topic, token, repository string }{
		{"notifications.github.acme.widgets.checks.>", "checks", "acme/widgets"},
		{"notifications.github.acme.widgets.pull_request.>", "pull_request", "acme/widgets"},
		{"notifications.github.acme.widgets.release.>", "release", "acme/widgets"},
		{"notifications.github.acme.a.b.c.>", "b", "acme/a"},
	} {
		want := tc.topic + `: "` + tc.token + `" after ` + tc.repository + ` is not a GitHub topic kind (` + kinds + `), and a dot in a repository name is written "_"`
		if got := warnings(t, tc.topic); len(got) != 1 || got[0] != want {
			t.Errorf("subscribe %s: warnings %q, want [%q]", tc.topic, got, want)
		}
	}
}

// A controller subscribes the default-branch copy of each watched workflow's runs
// (contracts.GithubDefaultBranchWorkflowSubject). The copy's first token after the repository,
// default_branch, is a GitHub topic kind, so the listener reads the repository the topic was built
// for, a dotted name written with `_` among them, looks in the stream for that repository's events
// alone, and warns nothing. A listener without the kind reads default_branch as the second token of
// a dotted repository name, warns that the topic misspells it, and looks for a repository nobody has.
func TestSubscribeHandlerReadsADefaultBranchWorkflowTopicsRepositoryWithoutWarning(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	inspector := &fakeStreamInfo{info: &nats.StreamInfo{State: nats.StreamState{Subjects: map[string]uint64{"notifications.github.example-org.example-repo.workflow.nightly_yaml.completed": 1}}}}
	state := onStillClock(&listenerDeps{client: client, registry: registry, sessions: sessions, consumers: setupSessionConsumers(t, client), streamName: "notifications", streamInfo: inspector}, clocktest.New(time.Now()))
	for _, tc := range []struct{ topic, filter string }{
		{
			topic:  contracts.GithubDefaultBranchWorkflowSubject("example-org", "example-repo", "nightly.yaml", "completed", "schedule"),
			filter: "notifications.github.example-org.example-repo.>",
		},
		{
			topic:  contracts.GithubDefaultBranchWorkflowSubject("example-org", "site.io", "nightly.yaml", "completed", "workflow_dispatch"),
			filter: "notifications.github.example-org.site_io.>",
		},
	} {
		calls := inspector.calls
		if got := subscribeWarnings(t, state, tc.topic); len(got) != 0 {
			t.Errorf("subscribe %s: warnings %q, want none", tc.topic, got)
		}
		if inspector.calls != calls+1 || inspector.subjectsFilter != tc.filter {
			t.Errorf("subscribe %s read the stream %d times, the last for %q; want once, for %q", tc.topic, inspector.calls-calls, inspector.subjectsFilter, tc.filter)
		}
	}
}

// A registration naming a GitHub topic checks that the topic's repository is wired
// (unwiredRepositoryWarning), and the check is advice: a stream-info lookup that never answers is
// abandoned at the check's own bound, unwiredRepositoryWarningTimeout on the route's clock
// (listenerDeps.clock), and the registration answers 200 with a warning that the wiring could not
// be verified. The route runs on a fake clock: the lookup is issued with a deadline nats.go reads,
// the bound is armed at exactly unwiredRepositoryWarningTimeout past the fake's start, and the
// route answers once the fake moves past it, and not before. The lookup itself ends with the
// check: once the route has answered, the context the lookup was issued on has ended, so no bound
// other than the check's keeps the lookup running (a context of the lookup's own, detached from
// the check's, would). The route has ended that context before it answers, so the read waits on no
// clock. The deadline the lookup's context reports is, on the fake, the one
// clock.WithShownDeadline shows, which bounds nothing (a fake keeps its own deadlines to itself),
// so the row reads the lookup's end rather than how far off its deadline is.
func TestSubscribeHandlerDoesNotBlockOnUnwiredRepositoryCheck(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	lookup := stalledStreamInfo{issued: make(chan context.Context, 1), release: make(chan struct{})}
	t.Cleanup(func() { close(lookup.release) })
	start := time.Now()
	fake := clocktest.New(start)
	state := &listenerDeps{
		client:     client,
		registry:   registry,
		sessions:   sessions,
		clock:      fake,
		consumers:  setupSessionConsumers(t, client),
		streamName: "notifications",
		streamInfo: lookup,
	}

	answered := serveOnItsOwn(subscribeHandler(state, "test-machine", logging.New("test")), httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(`{
		"session_id":"ses_subscriber",
		"self_subscribed":true,
		"delivery":{"consumer":true,"epoch":"e"},
		"topics":["notifications.github.example-org.example-repo.pr.>"]
	}`)))
	lookupCtx := testwait.Receive(t, "subscribe's stream-info lookup of example-org/example-repo to be issued", lookup.issued)
	if lookupCtx == nil {
		t.Fatal("the stream-info lookup was issued with no context, which nats.go waits out on a bound of its own")
	}
	if _, shown := lookupCtx.Deadline(); !shown {
		t.Fatal("the stream-info lookup was issued on a context that reports no deadline, which nats.go waits out on a bound of its own")
	}
	fake.AwaitArmedAt(t, "the unwired-repository check's bound, unwiredRepositoryWarningTimeout on the subscribe route's clock", start.Add(unwiredRepositoryWarningTimeout))
	// The lookup never answers, so the handler can only respond by abandoning it at the check's
	// own bound, which has not passed yet.
	select {
	case recorder := <-answered:
		t.Fatalf("subscribe answered %d %s while its stream-info lookup was held, before the check's bound passed", recorder.Code, recorder.Body.String())
	default:
	}
	fake.Advance(unwiredRepositoryWarningTimeout)
	recorder := testwait.Receive(t, "subscribe to answer once its unwired-repository check's bound passed", answered)
	if lookupCtx.Err() == nil {
		t.Fatal("subscribe answered once its check's bound passed while the context of its stream-info lookup had not ended: the lookup outlives the check, under a bound other than unwiredRepositoryWarningTimeout on the route's clock")
	}
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var response struct {
		Warnings []string `json:"warnings"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode subscribe response: %v", err)
	}
	const want = "could not verify GitHub wiring for example-org/example-repo: context deadline exceeded"
	if len(response.Warnings) != 1 || response.Warnings[0] != want {
		t.Fatalf("warnings = %#v, want [%q]", response.Warnings, want)
	}
}

func TestSubscribeHandlerFailsWhenSessionRegistryPutFails(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open interest registry: %v", err)
	}
	routeClient, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("open session registry connection: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, routeClient) })
	sessions, err := session.OpenSessionRegistry(t.Context(), routeClient.Conn, session.WithSessionReplicas(1))
	if err != nil {
		t.Fatalf("open session registry: %v", err)
	}
	routeClient.Close()

	state := onStillClock(&listenerDeps{client: client, registry: registry, sessions: sessions, consumers: setupSessionConsumers(t, client)}, clocktest.New(time.Now()))

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(`{
		"session_id":"ses_unroutable",
		"self_subscribed":true,
		"delivery":{"consumer":true,"epoch":"e"},
		"topics":["notifications.github.example-org.example-repo.pr.>"]
	}`))
	subscribeHandler(state, "test-machine", logging.New("test")).ServeHTTP(recorder, request)

	// A put on a closed connection did not answer, so it is the bus-unavailable 503 a caller retries,
	// still naming the session registry.
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body = %s", recorder.Code, recorder.Body.String())
	}
	var refusal listenerwire.APIError
	if err := json.Unmarshal(recorder.Body.Bytes(), &refusal); err != nil {
		t.Fatalf("decode the refusal %s: %v", recorder.Body.String(), err)
	}
	if want := busUnansweredPrefix + ": session registry unavailable: "; !strings.HasPrefix(refusal.Error, want) {
		t.Fatalf("body = %q, want it to begin %q", refusal.Error, want)
	}
	if got := recorder.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}
}

// An interest write that loses its compare-and-set on every attempt is a 503 with Retry-After: 1,
// not a 500: nothing was written, and the row holds the status and the header the listener
// answers, not a client's reading of them. envoy-client's listener client
// (packages/envoy-client/src/transport.ts) reads no Retry-After and sends a 500 again as it sends
// a 503, after the same fixed delay. The interest writer gives up with
// store.ErrInterestTopicsNotMerged, and the 503's error opens with busUnansweredPrefix
// (writeNATSError): TestALostWriteAnswersA503ThatDeployedClientsReadAsABusOutage checks that
// opening, so this row names the status and the header rather than the error's spelling. Its
// control: with that error taken out of writeNATSError's case, the answer is a 500 with no
// Retry-After.
func TestAnInterestWriteThatGivesUpIsRetryable(t *testing.T) {
	t.Parallel()
	recorder := httptest.NewRecorder()
	status := writeNATSError(recorder, fmt.Errorf("merge topics into %s's interest record: %w after %d attempts",
		"ses_raced", store.ErrInterestTopicsNotMerged, 3), http.StatusInternalServerError, "write the interest record")
	if status != http.StatusServiceUnavailable || recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("writeNATSError answered %d (recorder %d), want 503: a write that gave up is retryable",
			status, recorder.Code)
	}
	if got := recorder.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q, want 1", got)
	}
}

func TestUnsubscribeRequiresSessionIDAndReturnsRemovedTopics(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, map[string][]string{
		"ses_subscriber": {"notifications.github.example-org.example-repo.pr.>"},
	}, nil)
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	mux := http.NewServeMux()
	registerV1Routes(mux, state, "test-machine", logging.New("test"))

	t.Run("missing session id", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/interests/unsubscribe", strings.NewReader(`{"topics":["notifications.github.example-org.example-repo.pr.>"]}`)))
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400; body = %s", recorder.Code, recorder.Body.String())
		}
		t.Logf("unsubscribe missing session_id: %s", recorder.Body.String())
		if body := recorder.Body.String(); body != "{\"error\":\"session_id is required\",\"expected\":[\"session_id\"]}\n" {
			t.Fatalf("body = %q", body)
		}
	})

	t.Run("success reports removed topics", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/interests/unsubscribe", strings.NewReader(`{"session_id":"ses_subscriber","topics":["notifications.github.example-org.example-repo.pr.>"]}`)))
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
		}
		if body := recorder.Body.String(); body != "{\"removed\":[\"notifications.github.example-org.example-repo.pr.\\u003e\"]}\n" {
			t.Fatalf("body = %q", body)
		}
	})
}

// The empty-topics unsubscribe is the shape a client leaving sends, and it frees the role claims
// of the process it names (client_instance_id): the claim here names that very process, so the
// role is free for its next holder.
func TestUnsubscribeAllReleasesTheRoleClaimsOfTheProcessThatAsked(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	const (
		sessionID = "ses_unsubscribe_role"
		role      = "legion-controller"
	)
	claimRequest := store.RoleClaimRequest{SessionID: sessionID, MachineID: "test-machine", ClientInstanceID: holdingProcess, Role: role}
	if _, err := registry.SetRoleWithPrevious(testwait.Context(t), claimRequest); err != nil {
		t.Fatalf("claim %s for %s: %v", role, sessionID, err)
	}

	mux := http.NewServeMux()
	registerV1Routes(mux, &listenerDeps{client: client, registry: registry, sessions: sessions}, "test-machine", logging.New("test"))

	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(
		http.MethodPost,
		"/v1/interests/unsubscribe",
		strings.NewReader(`{"session_id":"ses_unsubscribe_role","topics":[],"client_instance_id":"`+holdingProcess+`"}`),
	))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	holder, err := registry.RoleHolder(role)
	if err != nil {
		t.Fatalf("RoleHolder: %v", err)
	}
	if holder != "" {
		t.Fatalf("role holder = %q, want removed session", holder)
	}
}

func TestSessionsHandlerFiltersAndReportsRoles(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, map[string][]string{
		"ses_match": nil,
		"ses_other": nil,
	}, []string{"ses_match", "ses_other"})
	claimRoles(t, registry, "ses_match", "reviewer", "maintainer")
	claimRoles(t, registry, "ses_other", "observer")
	if err := sessions.Put("ses_match", session.SessionEntry{SelfSubscribed: true, MachineID: "test-machine", Dir: "/work/example", Title: "Release work"}); err != nil {
		t.Fatalf("set matching session: %v", err)
	}
	if err := sessions.Put("ses_other", session.SessionEntry{SelfSubscribed: true, MachineID: "test-machine", Dir: "/work/other", Title: "Other work"}); err != nil {
		t.Fatalf("set nonmatching session: %v", err)
	}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v1/sessions?dir=example&title=Release", nil)
	sessionsHandler(registry, sessions, nil).ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var response []struct {
		SessionID string   `json:"session_id"`
		Roles     []string `json:"roles"`
		LastSeen  int64    `json:"last_seen"`
		UpdatedAt int64    `json:"updated_at"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode sessions response: %v", err)
	}
	if len(response) != 1 || response[0].SessionID != "ses_match" {
		t.Fatalf("sessions = %+v", response)
	}
	if got := strings.Join(response[0].Roles, ","); got != "maintainer,reviewer" {
		t.Fatalf("roles = %q, want maintainer,reviewer", got)
	}
	if response[0].LastSeen == 0 || response[0].LastSeen != response[0].UpdatedAt {
		t.Fatalf("last_seen = %d, updated_at = %d", response[0].LastSeen, response[0].UpdatedAt)
	}
}

// GET /v1/sessions must report each session's real machine, not whichever listener happened to
// handle its registration: a session whose plugin sent "host" shows that, and a session whose
// plugin predates the field falls back to machine_id instead of an empty string.
func TestSessionsHandlerReportsHostWithFallbackToMachineID(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	if err := sessions.Put("ses_reported", session.SessionEntry{SelfSubscribed: true, MachineID: "example-listener", Host: "example-host-a"}); err != nil {
		t.Fatalf("put reported-host session: %v", err)
	}
	if err := sessions.Put("ses_legacy", session.SessionEntry{SelfSubscribed: true, MachineID: "example-listener"}); err != nil {
		t.Fatalf("put legacy session: %v", err)
	}

	recorder := httptest.NewRecorder()
	sessionsHandler(registry, sessions, nil).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/sessions", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var response []struct {
		SessionID string `json:"session_id"`
		MachineID string `json:"machine_id"`
		Host      string `json:"host"`
	}
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode sessions response: %v", err)
	}
	byID := make(map[string]string, len(response))
	for _, row := range response {
		if row.MachineID != "example-listener" {
			t.Fatalf("machine_id = %q, want the routing listener's own machine unchanged", row.MachineID)
		}
		byID[row.SessionID] = row.Host
	}
	if byID["ses_reported"] != "example-host-a" {
		t.Fatalf("host for ses_reported = %q, want example-host-a", byID["ses_reported"])
	}
	if byID["ses_legacy"] != "example-listener" {
		t.Fatalf("host for ses_legacy = %q, want the machine_id fallback", byID["ses_legacy"])
	}
}

// exampleTmuxPlace is the place the listener's tmux tests register, all ten members named so
// that a member dropped on the way to an answer shows up as a changed value.
func exampleTmuxPlace() *session.TmuxPlace {
	return &session.TmuxPlace{
		Socket:      "/tmp/tmux-1000/default",
		ServerPID:   "4242",
		SessionName: "legion",
		WindowID:    "@7",
		WindowIndex: 3,
		WindowName:  "infra-883",
		PaneID:      "%12",
		PaneIndex:   1,
		Layout:      "a1b2,180x44,0,0,7",
		Zoomed:      true,
	}
}

// GET /v1/sessions answers the whole place of a session that sits in a pane, and leaves the key
// off a session that does not: a cluster whose sessions run outside tmux pays no bytes per row,
// and a reader can tell "no pane" from a pane whose members happen to be empty.
func TestSessionsHandlerAnswersTheTmuxPlaceAndOmitsItForASessionOutsideTmux(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	if err := sessions.Put("ses_paned", session.SessionEntry{SelfSubscribed: true, MachineID: "example-listener", TmuxPlace: exampleTmuxPlace()}); err != nil {
		t.Fatalf("put the session sitting in a pane: %v", err)
	}
	if err := sessions.Put("ses_outside", session.SessionEntry{SelfSubscribed: true, MachineID: "example-listener"}); err != nil {
		t.Fatalf("put the session outside tmux: %v", err)
	}

	recorder := httptest.NewRecorder()
	sessionsHandler(registry, sessions, nil).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/sessions", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var rows []map[string]json.RawMessage
	if err := json.NewDecoder(recorder.Body).Decode(&rows); err != nil {
		t.Fatalf("decode sessions response: %v", err)
	}
	byID := make(map[string]map[string]json.RawMessage, len(rows))
	for _, row := range rows {
		var sessionID string
		if err := json.Unmarshal(row["session_id"], &sessionID); err != nil {
			t.Fatalf("decode a row's session id: %v", err)
		}
		byID[sessionID] = row
	}
	raw, named := byID["ses_paned"]["tmux_place"]
	if !named {
		t.Fatalf("row for ses_paned = %v, want a tmux_place", byID["ses_paned"])
	}
	var answered session.TmuxPlace
	if err := json.Unmarshal(raw, &answered); err != nil {
		t.Fatalf("decode the answered place: %v", err)
	}
	if answered != *exampleTmuxPlace() {
		t.Fatalf("answered place = %+v, want %+v", answered, *exampleTmuxPlace())
	}
	if _, named := byID["ses_outside"]["tmux_place"]; named {
		t.Fatalf("row for ses_outside = %v, want no tmux_place key at all", byID["ses_outside"])
	}
}

// A session leaves tmux when its pane closes or its server dies, and registers again with no
// place. That registration must clear the place its entry held: the entry is built fresh from
// each body and written whole, so nothing carries the stale pane forward onto the layout.
func TestASecondRegistrationWithoutATmuxPlaceClearsTheStoredTmuxPlace(t *testing.T) {
	t.Parallel()
	_, sessions := setupSessionsTest(t, nil, nil)
	var placed listenerwire.SubscribeRequest
	if err := json.Unmarshal([]byte(`{
		"session_id":"ses_moved",
		"tmux_place":{
			"socket":"/tmp/tmux-1000/default","server_pid":"4242","session_name":"legion",
			"window_id":"@7","window_index":3,"window_name":"infra-883",
			"pane_id":"%12","pane_index":1,"layout":"a1b2,180x44,0,0,7","zoomed":true
		}
	}`), &placed); err != nil {
		t.Fatalf("decode the registration that names a pane: %v", err)
	}
	if err := sessions.Put("ses_moved", sessionEntryFromSubscribe(placed, "example-listener", sessionDeliveryOutcome{}, nil)); err != nil {
		t.Fatalf("store the registration that names a pane: %v", err)
	}

	var left listenerwire.SubscribeRequest
	if err := json.Unmarshal([]byte(`{"session_id":"ses_moved"}`), &left); err != nil {
		t.Fatalf("decode the registration that names none: %v", err)
	}
	if err := sessions.Put("ses_moved", sessionEntryFromSubscribe(left, "example-listener", sessionDeliveryOutcome{}, nil)); err != nil {
		t.Fatalf("store the registration that names none: %v", err)
	}

	stored, err := sessions.Get("ses_moved")
	if err != nil {
		t.Fatalf("read the session back: %v", err)
	}
	if stored.TmuxPlace != nil {
		t.Fatalf("stored place = %+v, want nil once the session registered with none", stored.TmuxPlace)
	}
}

func TestSendHandler_StampsInterestSenderWithoutSessionEntry(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, map[string][]string{
		"ses_source": nil,
	}, []string{"ses_target"})
	claimRoles(t, registry, "ses_source", "reviewer", "maintainer")
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(`{
		"source_session":"ses_source",
		"target_session":"ses_target",
		"message":"review this"
	}`))
	sendHandler(state, logging.New("test")).ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var response contracts.Envelope
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode send response: %v", err)
	}
	if response.Sender == nil || response.Sender.Title != "" {
		t.Fatalf("sender = %+v, want stamp without title", response.Sender)
	}
	if response.Sender.Machine != "test-machine" || response.Sender.Cwd != "/test/ses_source" {
		t.Fatalf("sender = %+v", response.Sender)
	}
	if got := strings.Join(response.Sender.Roles, ","); got != "maintainer,reviewer" {
		t.Fatalf("roles = %q, want maintainer,reviewer", got)
	}
}

// The sender stamp reads an interest record its cache misses through to the bucket - any sender's,
// while the cache refills after a reconnect - and, with the bus answering, stamps the machine and
// directory from it as a cache hit would: bounding that read (senderStampReadTimeout) so a silent
// bus cannot hold a send or a publish past its budget must not cost a healthy bus the stamp. The
// cache is kept from the record by ending its watcher before another listener writes it, so nothing
// but the read-through can find it. The roles come from the claims, not the record
// (TestARoleIsHeldByTheSessionItsClaimNamesWhateverTheRecordsTopics).
func TestTheSenderStampReadsAnInterestTheCacheMissedThroughToTheBucket(t *testing.T) {
	t.Parallel()
	const (
		target = "ses_stamp_target"
		sender = "ses_stamp_sender_the_cache_missed"
	)
	for _, route := range []struct {
		name    string
		handler func(*listenerDeps) http.HandlerFunc
		path    string
		body    map[string]any
	}{
		{
			name:    "send",
			handler: func(d *listenerDeps) http.HandlerFunc { return sendHandler(d, logging.New("test")) },
			path:    "/v1/messages/send",
			body:    map[string]any{"target_session": target, "source": "agent", "source_session": sender, "message": "who sent this?"},
		},
		{
			name:    "publish",
			handler: func(d *listenerDeps) http.HandlerFunc { return publishHandler(d, logging.New("test")) },
			path:    "/v1/messages/publish",
			body:    map[string]any{"topic": "notifications.team.example-team", "source": "agent", "source_session": sender, "message": "who sent this?"},
		},
	} {
		t.Run(route.name, func(t *testing.T) {
			t.Parallel()
			client := setupPublishTestClient(t)
			registry, sessions := setupSessionsTest(t, nil, []string{target})
			registry.EndWatch(testwait.Context(t))
			writer, err := store.Open(t.Context(), setupPublishTestClient(t).Conn, store.WithReplicas(1))
			if err != nil {
				t.Fatalf("open the writing listener's registry: %v", err)
			}
			if _, err := writer.Upsert(store.Interest{
				SessionID: sender, MachineID: "test-machine", Dir: "/test/" + sender,
			}, []string{contracts.LegacyAgentSubject(sender)}); err != nil {
				t.Fatalf("write %s's interest record: %v", sender, err)
			}
			listed, err := registry.List()
			if err != nil {
				t.Fatalf("list the interest cache: %v", err)
			}
			for _, cached := range listed {
				if cached.SessionID == sender {
					t.Fatalf("the listener's interest cache holds %s: the stamp could be read from the cache", sender)
				}
			}
			state := &listenerDeps{client: client, registry: registry, sessions: sessions}

			recorder := httptest.NewRecorder()
			route.handler(state).ServeHTTP(recorder, postJSON(route.path, sendBody(route.body)))
			if recorder.Code != http.StatusOK {
				t.Fatalf("%s: status %d, body %s; want 200", route.name, recorder.Code, recorder.Body.String())
			}
			var response contracts.Envelope
			if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
				t.Fatalf("decode the %s response %s: %v", route.name, recorder.Body.String(), err)
			}
			if response.Sender == nil || response.Sender.SessionID != sender || response.Sender.Machine != "test-machine" || response.Sender.Cwd != "/test/"+sender {
				t.Fatalf("sender = %+v, want %s on test-machine in /test/%s", response.Sender, sender, sender)
			}
		})
	}
}

// The sender stamp reads a title its cache misses through to the bucket - a sender that
// registered a moment ago through another listener, or any sender while the session cache refills
// after a reconnect - and stamps it as a cache hit would, within the one window the stamp already
// spends on its interest read (senderStamp). The cache is kept from the registration by ending
// its watcher before the second listener writes it, so nothing but the read-through can find it,
// and the miss is asserted before anything is driven: a cache that already held the row would
// prove nothing. A registration that carries no title is a hit with an empty value rather than a
// miss, and still gives a message with no title, as a sender with no registration at all does
// (TestSendHandler_StampsInterestSenderWithoutSessionEntry).
func TestTheSenderStampReadsATitleTheCacheMissedThroughToTheBucket(t *testing.T) {
	t.Parallel()
	const (
		target   = "ses_title_stamp_target"
		sender   = "ses_title_stamp_sender_the_cache_missed"
		untitled = "ses_title_stamp_sender_that_registered_no_title"
		title    = "the sender's title"
	)
	for _, route := range []struct {
		name    string
		handler func(*listenerDeps) http.HandlerFunc
		path    string
		body    func(source string) map[string]any
	}{
		{
			name:    "send",
			handler: func(d *listenerDeps) http.HandlerFunc { return sendHandler(d, logging.New("test")) },
			path:    "/v1/messages/send",
			body: func(source string) map[string]any {
				return map[string]any{"target_session": target, "source": "agent", "source_session": source, "message": "who sent this?"}
			},
		},
		{
			name:    "publish",
			handler: func(d *listenerDeps) http.HandlerFunc { return publishHandler(d, logging.New("test")) },
			path:    "/v1/messages/publish",
			body: func(source string) map[string]any {
				return map[string]any{"topic": "notifications.team.example-team", "source": "agent", "source_session": source, "message": "who sent this?"}
			},
		},
	} {
		t.Run(route.name, func(t *testing.T) {
			t.Parallel()
			client := setupPublishTestClient(t)
			// The writing listener and this one judge the senders on one fake clock, as two
			// listeners of one machine do.
			sessionClock := clocktest.New(time.Now())
			registry, sessions := setupSessionsTest(t, nil, []string{target}, session.WithSessionClock(sessionClock.Now))
			sessions.EndWatch(testwait.Context(t))
			writer, err := session.OpenSessionRegistry(t.Context(), setupPublishTestClient(t).Conn, session.WithSessionReplicas(1), session.WithSessionClock(sessionClock.Now))
			if err != nil {
				t.Fatalf("open the writing listener's session registry: %v", err)
			}
			for _, registration := range []struct {
				sessionID string
				title     string
			}{{sessionID: sender, title: title}, {sessionID: untitled}} {
				if err := writer.Put(registration.sessionID, session.SessionEntry{
					SelfSubscribed: true,
					MachineID:      "test-machine",
					Dir:            "/test/" + registration.sessionID,
					Title:          registration.title,
				}); err != nil {
					t.Fatalf("register %s through the writing listener: %v", registration.sessionID, err)
				}
				if _, err := sessions.Get(registration.sessionID); !errors.Is(err, nats.ErrKeyNotFound) {
					t.Fatalf("the listener's session cache answers %s with %v: the title could be read from the cache", registration.sessionID, err)
				}
			}
			state := &listenerDeps{client: client, registry: registry, sessions: sessions}

			for _, want := range []struct {
				sender string
				title  string
			}{{sender: sender, title: title}, {sender: untitled}} {
				recorder := httptest.NewRecorder()
				route.handler(state).ServeHTTP(recorder, postJSON(route.path, sendBody(route.body(want.sender))))
				if recorder.Code != http.StatusOK {
					t.Fatalf("%s from %s: status %d, body %s; want 200", route.name, want.sender, recorder.Code, recorder.Body.String())
				}
				var response contracts.Envelope
				if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
					t.Fatalf("decode the %s response %s: %v", route.name, recorder.Body.String(), err)
				}
				if response.Sender == nil || response.Sender.SessionID != want.sender || response.Sender.Title != want.title {
					t.Fatalf("sender = %+v, want %s carrying the title %q the bucket holds", response.Sender, want.sender, want.title)
				}
			}
		})
	}
}

func TestPublishHandler_SuppliedPayloadWins(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	state := &listenerDeps{client: client}
	payload := `{"kind":"structured"}`
	requestBody, err := json.Marshal(map[string]string{
		"topic":   "notifications.team.example-team",
		"message": "first line\nsecond line",
		"payload": payload,
	})
	if err != nil {
		t.Fatalf("marshal publish request: %v", err)
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(string(requestBody)))
	publishHandler(state, logging.New("test")).ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var response contracts.Envelope
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode publish response: %v", err)
	}
	if response.PayloadSummary != "first line" || response.Payload != payload {
		t.Fatalf("published payload = summary %q, payload %q", response.PayloadSummary, response.Payload)
	}
}

func TestPublishHandlerPreservesAllOptionalMessageFields(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	state := &listenerDeps{client: client}
	recorder := httptest.NewRecorder()
	publishHandler(state, logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(
		http.MethodPost,
		"/v1/messages/publish",
		strings.NewReader(`{
			"topic":"notifications.team.example-team",
			"message":"first paragraph\n\nsecond paragraph",
			"in_reply_to":"evt_parent",
			"supersedes":"evt_old",
			"urgency":"blocking",
			"expects_reply":"required"
		}`),
	))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var response contracts.Envelope
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode publish response: %v", err)
	}
	if response.InReplyTo != "evt_parent" ||
		response.Supersedes != "evt_old" ||
		response.Urgency != "blocking" ||
		response.ExpectsReply != "required" {
		t.Fatalf("optional fields = %+v", response)
	}
}

// The answer to a send or a publish is the request's own expects_reply bytes, so every sender
// reads back the dialect it spoke: a request that wrote the old string "none" is answered
// "none", since the plugin build old enough to write that word holds an EnvelopeSchema whose
// expects_reply is the three-word enum and fails to parse the literal false in the answer to its
// own send - a delivered message reported unconfirmed and sent again. The envelope the listener
// puts on the bus is the parsed value instead, so it carries the one new vocabulary - false,
// "optional" or "required" - whichever spelling the request used, and carries no expects_reply
// at all for a request that said nothing about a reply.
//
// Each case therefore asserts both: the answer's bytes, and the field of the envelope that
// reached the bus. Reading the bus is what proves the route still carries the sender's intent:
// the answer alone is only the request read back.
func TestTheMessageRoutesAnswerExpectsReplyInTheRequestsOwnDialect(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, []string{"ses_target"})
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	const topic = "notifications.team.example-team.expects-reply-dialect"
	for _, tc := range []struct {
		// wantAnswer and wantBus are the expects_reply bytes the answer and the envelope on the
		// bus carry, and the empty string is neither word nor literal: it is the field absent.
		name, path, body, subject, wantAnswer, wantBus string
	}{
		{
			name:       "a send writing the literal false",
			path:       "/v1/messages/send",
			body:       `{"target_session":"ses_target","message":"hello","expects_reply":false,"idempotency_key":"dialect-send-false"}`,
			subject:    contracts.LegacyAgentSubject("ses_target"),
			wantAnswer: `false`,
			wantBus:    `false`,
		},
		{
			name:       "a send writing the old none",
			path:       "/v1/messages/send",
			body:       `{"target_session":"ses_target","message":"hello","expects_reply":"none","idempotency_key":"dialect-send-none"}`,
			subject:    contracts.LegacyAgentSubject("ses_target"),
			wantAnswer: `"none"`,
			wantBus:    `false`,
		},
		{
			name:       "a send writing required",
			path:       "/v1/messages/send",
			body:       `{"target_session":"ses_target","message":"hello","expects_reply":"required","idempotency_key":"dialect-send-required"}`,
			subject:    contracts.LegacyAgentSubject("ses_target"),
			wantAnswer: `"required"`,
			wantBus:    `"required"`,
		},
		{
			name:       "a publish writing the literal false",
			path:       "/v1/messages/publish",
			body:       `{"topic":"` + topic + `","message":"hello","expects_reply":false}`,
			subject:    topic,
			wantAnswer: `false`,
			wantBus:    `false`,
		},
		{
			name:       "a publish writing the old none",
			path:       "/v1/messages/publish",
			body:       `{"topic":"` + topic + `","message":"hello","expects_reply":"none"}`,
			subject:    topic,
			wantAnswer: `"none"`,
			wantBus:    `false`,
		},
		{
			name:       "a publish writing optional",
			path:       "/v1/messages/publish",
			body:       `{"topic":"` + topic + `","message":"hello","expects_reply":"optional"}`,
			subject:    topic,
			wantAnswer: `"optional"`,
			wantBus:    `"optional"`,
		},
		{
			// The escaped spelling of "none" is the one input that tells the two answers apart:
			// echoing the request's own bytes writes these very bytes back, while re-marshalling
			// the envelope would write the literal false. The bus gets the parsed value, false.
			name:       "a publish writing the escaped spelling of the old none",
			path:       "/v1/messages/publish",
			body:       `{"topic":"` + topic + `","message":"hello","expects_reply":"\u006eone"}`,
			subject:    topic,
			wantAnswer: `"\u006eone"`,
			wantBus:    `false`,
		},
		{
			// A request that wrote null said nothing about a reply, and an answer that wrote
			// null back would be refused by the EnvelopeSchema of a plugin whose expects_reply
			// is the three-word enum, so the answer omits the field, as the envelope does.
			name:       "a publish writing null",
			path:       "/v1/messages/publish",
			body:       `{"topic":"` + topic + `","message":"hello","expects_reply":null}`,
			subject:    topic,
			wantAnswer: ``,
			wantBus:    ``,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe, err := client.Conn.SubscribeSync(tc.subject)
			if err != nil {
				t.Fatalf("subscribe %s: %v", tc.subject, err)
			}
			t.Cleanup(func() { _ = probe.Unsubscribe() })
			if err := client.Conn.Flush(); err != nil {
				t.Fatalf("flush the probe on %s: %v", tc.subject, err)
			}
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			if tc.path == "/v1/messages/send" {
				sendHandler(state, logging.New("test")).ServeHTTP(recorder, request)
			} else {
				publishHandler(state, logging.New("test")).ServeHTTP(recorder, request)
			}
			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
			}
			if answered := rawJSONField(t, recorder.Body.Bytes(), "expects_reply"); answered != tc.wantAnswer {
				t.Fatalf("answered expects_reply = %s, want %s; body = %s", quotedOrAbsent(answered), quotedOrAbsent(tc.wantAnswer), recorder.Body.String())
			}
			message, err := probe.NextMsgWithContext(testwait.Context(t))
			if err != nil {
				t.Fatalf("read the envelope on %s: %v", tc.subject, err)
			}
			if wire := rawJSONField(t, message.Data, "expects_reply"); wire != tc.wantBus {
				t.Fatalf("the envelope on %s carries expects_reply %s, want %s: %s", tc.subject, quotedOrAbsent(wire), quotedOrAbsent(tc.wantBus), message.Data)
			}
		})
	}
}

// rawJSONField reads one top-level field of document exactly as it is written there, escapes and
// all, and answers the empty string for a document with no such key - which no value can be
// mistaken for, since the empty string is not JSON.
func rawJSONField(t *testing.T, document []byte, name string) string {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(document, &fields); err != nil {
		t.Fatalf("decode %s: %v", document, err)
	}
	return string(fields[name])
}

// quotedOrAbsent names what rawJSONField read in a failure, so the absent field reads as a word
// rather than as nothing at all.
func quotedOrAbsent(raw string) string {
	if raw == "" {
		return "no expects_reply key"
	}
	return raw
}

// A caller's message NATS cannot take whole is the caller's to fix, so both message routes answer
// it 413 and say how large it was against the server's max payload, rather than a 500 that reads
// as the listener's own failure.
func TestMessageHandlersAnswerAMessageNATSCannotTakeWholeWith413(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, map[string][]string{}, []string{"ses_target"})
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	message := strings.Repeat("m", 2<<20)
	for _, tc := range []struct {
		path    string
		handler http.Handler
		body    map[string]string
	}{
		{"/v1/messages/publish", publishHandler(state, logging.New("test")), map[string]string{
			"topic": "notifications.team.example-team", "message": message,
		}},
		{"/v1/messages/send", sendHandler(state, logging.New("test")), map[string]string{"target_session": "ses_target", "message": message}},
	} {
		t.Run(tc.path, func(t *testing.T) {
			body, err := json.Marshal(tc.body)
			if err != nil {
				t.Fatalf("marshal request: %v", err)
			}
			recorder := httptest.NewRecorder()
			tc.handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(string(body))))
			if recorder.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("status = %d, want 413; body = %.300s", recorder.Code, recorder.Body.String())
			}
			if got := recorder.Body.String(); !strings.Contains(got, "max payload of 1048576 bytes") {
				t.Fatalf("body = %.300s, want it to name the server's max payload", got)
			}
		})
	}
}

// A session id or role a caller names becomes a KV key, and a key NATS would refuse (one long enough
// to take its subject past the server's protocol line, which would close the connection every
// subscription and watcher of the listener runs on, one holding an empty token, which no stream
// matches, or one outside nats.go's key alphabet, which nats.go refuses before sending anything) is
// the caller's to fix: every /v1 route that reads or writes one answers 413 or 400, as for a message
// NATS cannot take, and the connection stays up.
func TestV1RoutesAnswerAKeyNATSWouldRefuseWith4xx(t *testing.T) {
	t.Parallel()
	client, err := bus.Connect([]string{testnats.URL(t)}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open registry: %v", err)
	}
	// ses_live, the claimant of a long role, stays live on a clock that stands still.
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1), session.WithSessionClock(clocktest.New(time.Now()).Now))
	if err != nil {
		t.Fatalf("open session registry: %v", err)
	}
	if err := sessions.Put("ses_live", session.SessionEntry{SelfSubscribed: true, MachineID: "test-machine"}); err != nil {
		t.Fatalf("register ses_live: %v", err)
	}
	legionAgents, err := legionagents.Open(t.Context(), client.Conn, legionagents.WithReplicas(1))
	if err != nil {
		t.Fatalf("open legion agent registry: %v", err)
	}
	mux := http.NewServeMux()
	registerV1Routes(mux, withPublishRoute(t, &listenerDeps{client: client, registry: registry, sessions: sessions, legionAgents: newLegionAgentRegistry(legionAgents)}), "test-machine", logging.New("test"))

	long := strings.Repeat("s", 5000)
	longRole := strings.Repeat("r", 4100)
	for _, tc := range []struct {
		name, method, path, body string
		want                     int
	}{
		{"subscribe a long session id", http.MethodPost, "/v1/interests/subscribe", `{"session_id":"` + long + `","self_subscribed":true}`, http.StatusRequestEntityTooLarge},
		{"subscribe a session id holding an empty token", http.MethodPost, "/v1/interests/subscribe", `{"session_id":"sess..x","self_subscribed":true}`, http.StatusBadRequest},
		{"unsubscribe a long session id", http.MethodPost, "/v1/interests/unsubscribe", `{"session_id":"` + long + `","topics":["notifications.agent.x"]}`, http.StatusRequestEntityTooLarge},
		{"read a long session id's interests", http.MethodGet, "/v1/interests/" + long, "", http.StatusRequestEntityTooLarge},
		{"remove a long session id's interests", http.MethodDelete, "/v1/interests/" + long, "", http.StatusRequestEntityTooLarge},
		{"remove a long session id", http.MethodDelete, "/v1/sessions/" + long, "", http.StatusRequestEntityTooLarge},
		{"read a long session id's entry", http.MethodGet, "/v1/registry/" + long, "", http.StatusRequestEntityTooLarge},
		{"read a long role", http.MethodGet, "/v1/roles/" + long, "", http.StatusRequestEntityTooLarge},
		{"claim a long role", http.MethodPost, "/v1/roles/set", `{"session_id":"ses_live","role":"` + longRole + `"}`, http.StatusRequestEntityTooLarge},
		{"publish to a long role", http.MethodPost, "/v1/messages/publish", `{"topic":"notifications.role.` + longRole + `","message":"hi"}`, http.StatusRequestEntityTooLarge},
		{"subscribe a session id outside the key alphabet", http.MethodPost, "/v1/interests/subscribe", `{"session_id":"ses:bad","self_subscribed":true}`, http.StatusBadRequest},
		{"unsubscribe a session id outside the key alphabet", http.MethodPost, "/v1/interests/unsubscribe", `{"session_id":"ses:bad","topics":["notifications.agent.x"]}`, http.StatusBadRequest},
		{"read the interests of a session id outside the key alphabet", http.MethodGet, "/v1/interests/ses:bad", "", http.StatusBadRequest},
		{"remove the interests of a session id outside the key alphabet", http.MethodDelete, "/v1/interests/ses:bad", "", http.StatusBadRequest},
		{"remove a session id outside the key alphabet", http.MethodDelete, "/v1/sessions/ses:bad", "", http.StatusBadRequest},
		{"read the entry of a session id outside the key alphabet", http.MethodGet, "/v1/registry/ses:bad", "", http.StatusBadRequest},
		{"read a role outside the key alphabet", http.MethodGet, "/v1/roles/bad:role", "", http.StatusBadRequest},
		{"publish to a role outside the key alphabet", http.MethodPost, "/v1/messages/publish", `{"topic":"notifications.role.bad:role","message":"hi"}`, http.StatusBadRequest},
		// The Legion agent registry bounds and checks every name it keys before NATS sees it, so
		// each is its 400 naming the field.
		{"read a long legion agent's entry", http.MethodGet, "/v1/legion/agents/sessions/" + long, "", http.StatusBadRequest},
		{"record a long legion agent", http.MethodPut, "/v1/legion/agents/sessions/" + long, legionEntry(long, "INFRA-1", "tester", "2026-10-26T03:15:00Z"), http.StatusBadRequest},
		{"record a batch holding a long legion agent", http.MethodPut, "/v1/legion/agents", `{"entries":[` + legionEntry(long, "INFRA-1", "tester", "2026-10-26T03:15:00Z") + `]}`, http.StatusBadRequest},
		{"read a long role token's legion agents", http.MethodGet, "/v1/legion/agents/roles/legion-" + long + "-infra-1-tester", "", http.StatusBadRequest},
		{"read a long issue's legion agents", http.MethodGet, "/v1/legion/agents?issue=INFRA-" + strings.Repeat("1", 5000), "", http.StatusBadRequest},
		{"read the legion agent entry of a session id outside the key alphabet", http.MethodGet, "/v1/legion/agents/sessions/ses:bad", "", http.StatusBadRequest},
		{"record a legion agent outside the key alphabet", http.MethodPut, "/v1/legion/agents/sessions/ses:bad", legionEntry("ses:bad", "INFRA-1", "tester", "2026-10-26T03:15:00Z"), http.StatusBadRequest},
		{"read the legion agent entry of a session id holding an empty token", http.MethodGet, "/v1/legion/agents/sessions/ses..x", "", http.StatusBadRequest},
		{"read the legion agents of a role token holding an empty token", http.MethodGet, "/v1/legion/agents/roles/legion..infra-1-tester", "", http.StatusBadRequest},
		{"read the legion agents of an issue outside the key alphabet", http.MethodGet, "/v1/legion/agents?issue=INFRA:1", "", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			mux.ServeHTTP(recorder, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
			if recorder.Code != tc.want {
				t.Fatalf("status = %d, want %d; body = %.300s", recorder.Code, tc.want, recorder.Body.String())
			}
			// A server that refuses a line closes the connection once it has read it, before it
			// reads the PING a flush sends after it: a flush answered on this connection proves the
			// request left it up, where a read of its state alone could come before the close.
			flushCtx, cancel := clock.WithShownDeadline(testwait.Context(t))
			defer cancel()
			if err := client.Conn.FlushWithContext(flushCtx); err != nil || !client.Conn.IsConnected() {
				t.Fatalf("the refusal left the connection %v (its round trip after the request: %v), want it connected", client.Conn.Status(), err)
			}
		})
	}
}

func TestPublishHandler_DedupeKeySelection(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	state := &listenerDeps{client: client}
	const topic = "notifications.team.example-team.dedupe-key"
	probe, err := client.Conn.SubscribeSync(topic)
	if err != nil {
		t.Fatalf("subscribe topic probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })
	if err := client.Conn.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	minted := func(key string) bool { return strings.HasPrefix(key, "publish.") && len(key) > len("publish.") }
	cases := []struct {
		name string
		body string
		want func(key string) bool
	}{
		{"explicit dedupe_key is used verbatim", `{"topic":"` + topic + `","message":"hello","dedupe_key":"publish.abc"}`, func(key string) bool { return key == "publish.abc" }},
		{"empty dedupe_key is absent", `{"topic":"` + topic + `","message":"hello","dedupe_key":""}`, minted},
		{"idempotency_key keeps the publish prefix", `{"topic":"` + topic + `","message":"hello","idempotency_key":"k1"}`, func(key string) bool { return key == "publish.k1" }},
		{"neither mints a key", `{"topic":"` + topic + `","message":"hello"}`, minted},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			publishHandler(state, logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(tc.body)))
			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
			}
			var response contracts.Envelope
			if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if !tc.want(response.DedupeKey) {
				t.Fatalf("response dedupe_key = %q", response.DedupeKey)
			}
			message, err := probe.NextMsgWithContext(testwait.Context(t))
			if err != nil {
				t.Fatalf("read published envelope: %v", err)
			}
			var wire contracts.Envelope
			if err := json.Unmarshal(message.Data, &wire); err != nil {
				t.Fatalf("decode wire envelope: %v", err)
			}
			if wire.DedupeKey != response.DedupeKey || wire.EventID != response.EventID {
				t.Fatalf("wire envelope dedupe_key %q event %q; response %q %q", wire.DedupeKey, wire.EventID, response.DedupeKey, response.EventID)
			}
		})
	}
}

func TestPublishHandler_RejectsDedupeKeyWithIdempotencyKey(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	state := &listenerDeps{client: client}
	const topic = "notifications.team.example-team.dedupe-key-conflict"
	probe, err := client.Conn.SubscribeSync(topic)
	if err != nil {
		t.Fatalf("subscribe topic probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })
	if err := client.Conn.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	recorder := httptest.NewRecorder()
	publishHandler(state, logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"`+topic+`","message":"hello","dedupe_key":"publish.abc","idempotency_key":"k1"}`)))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body = %s", recorder.Code, recorder.Body.String())
	}
	var response listenerwire.APIError
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode 400 body: %v", err)
	}
	if response.Error == "" || len(response.Expected) != 2 || response.Expected[0] != "dedupe_key" || response.Expected[1] != "idempotency_key" {
		t.Fatalf("400 body = %+v, want expected [dedupe_key idempotency_key]", response)
	}
	nothingHeardBefore(t, probe, "the rejected publish")
}

// The role arbiter drops an envelope whose dedupe_key already carries the
// forward prefix (it is how a forwarded copy is kept out of the arbiter), so a
// caller who supplies one would get a 200 for a message that vanishes: no
// forward, no exception, no log line. The prefix is reserved at the API.
func TestPublishHandler_RejectsReservedDedupeKeyPrefix(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	for _, topic := range []string{
		"notifications.team.example-team.reserved-prefix",
		contracts.RoleTopicPrefix + "reserved-prefix-unheld",
	} {
		t.Run(topic, func(t *testing.T) {
			probe, err := client.Conn.SubscribeSync(topic)
			if err != nil {
				t.Fatalf("subscribe topic probe: %v", err)
			}
			t.Cleanup(func() { _ = probe.Unsubscribe() })
			if err := client.Conn.Flush(); err != nil {
				t.Fatalf("flush: %v", err)
			}
			recorder := httptest.NewRecorder()
			publishHandler(state, logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"`+topic+`","message":"hello","dedupe_key":"`+roleForwardDedupePrefix+`publish.abc"}`)))
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %s", recorder.Code, recorder.Body.String())
			}
			var response listenerwire.APIError
			if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
				t.Fatalf("decode 400 body: %v", err)
			}
			if response.Error != "dedupe_key must not begin with the reserved prefix "+roleForwardDedupePrefix || len(response.Expected) != 1 || response.Expected[0] != "dedupe_key" {
				t.Fatalf("400 body = %+v", response)
			}
			nothingHeardBefore(t, probe, "the rejected publish")
		})
	}
}

// A publish to a notifications. topic no stream subject captures is refused by name, and nothing
// is published: a session reads only what its own consumer holds, so the message would reach
// nobody, now or later, and no retry of the same topic could change that. A team topic, which
// the stream stores, is accepted on the same route.
func TestPublishHandlerRefusesAnUncapturedNotificationTopicByName(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	publish := func(topic string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		publishHandler(state, logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{"topic":"`+topic+`","message":"hello"}`)))
		return recorder
	}
	for _, topic := range []string{"notifications.lxspec.probe.all", "notifications.teamx.deploy", bus.ExceptionTopicPrefix + "notifications.github.acme.widgets.pr.1"} {
		t.Run(topic, func(t *testing.T) {
			probe, err := client.Conn.SubscribeSync(topic)
			if err != nil {
				t.Fatalf("subscribe topic probe: %v", err)
			}
			t.Cleanup(func() { _ = probe.Unsubscribe() })
			if err := client.Conn.Flush(); err != nil {
				t.Fatalf("flush: %v", err)
			}
			recorder := publish(topic)
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %s", recorder.Code, recorder.Body.String())
			}
			var response listenerwire.APIError
			if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
				t.Fatalf("decode 400 body: %v", err)
			}
			if !strings.Contains(response.Error, topic) || !strings.Contains(response.Error, "no stream subject captures") ||
				!reflect.DeepEqual(response.Expected, []string{"topic"}) {
				t.Fatalf("400 body = %+v, want it to name %s and the topic field", response, topic)
			}
			nothingHeardBefore(t, probe, "the refused publish")
		})
	}
	if recorder := publish("notifications.team.captured"); recorder.Code != http.StatusOK {
		t.Fatalf("a team topic: status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
}

// A dispatch envelope's dedupe key is recognised by every host as the Dispatch event it names, and
// Dispatch's outbox numbers its keys in sequence, so a key a caller chose there would make a host
// drop the real event when it arrives. The one dispatch envelope the route takes is Dispatch's own
// delivery of a post, from Dispatch's own principal (refuseDispatchPost): that publish choosing its
// key is refused 400 naming dedupe_key and keeps nothing, and the same publish under the key the
// route mints is kept, the control. Any other publish under source dispatch is refused for its
// source before its key is read (publisherSourceRefusal), and publishes nothing. The key is still
// the caller's on any other source: a publish as agent to a team topic under a dispatch- key is
// taken.
func TestPublishHandler_RefusesAChosenKeyOnADispatchEnvelope(t *testing.T) {
	t.Parallel()
	d, client := keptRoleDeps(t)
	useDispatchPrincipal(d, rigDispatchPrincipal)
	withLegionAgent(t, d, legionAgentEntry("ses_squat_other_role", "INFRA-320", "reviewer"))
	const topic = "notifications.team.squat-1"
	probe, err := client.Conn.SubscribeSync(topic)
	if err != nil {
		t.Fatalf("subscribe topic probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })
	if err := client.Conn.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	// publish is one POST /v1/messages/publish of body, from Dispatch's own verified principal
	// where asDispatch is set, as the API auth hands such a request to the route.
	publish := func(asDispatch bool, body string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(body))
		if asDispatch {
			request = request.WithContext(withVerifiedPrincipal(request.Context(), rigDispatchPrincipal))
		}
		recorder := httptest.NewRecorder()
		publishHandler(d, logging.New("test")).ServeHTTP(recorder, request)
		return recorder
	}
	marshal := func(request listenerwire.PublishRequest) string {
		body, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}

	refused := publish(false, `{"topic":"`+topic+`","source":"dispatch","message":"squat","dedupe_key":"dispatch-1000"}`)
	requireRefusalNaming(t, "a publish as source dispatch with no post under a chosen key", refused.Code, refused.Body.String(), http.StatusBadRequest, "source")

	role := legionclaim.RoleToken("infra", "INFRA-321", "planner")
	chosen := dispatchRolePublish(role)
	chosen.IdempotencyKey, chosen.DedupeKey = "", "dispatch-1000"
	refused = publish(true, marshal(chosen))
	response := requireRefusalNaming(t, "Dispatch's delivery of a post under a chosen key", refused.Code, refused.Body.String(), http.StatusBadRequest, "dedupe_key")
	if response.Error != "dedupe_key cannot be chosen for a dispatch envelope" {
		t.Fatalf("400 body = %+v", response)
	}
	assertNothingKept(t, client, role)

	control := legionclaim.RoleToken("infra", "INFRA-322", "planner")
	kept := publish(true, marshal(dispatchRolePublish(control)))
	var answer listenerwire.PublishResponse
	if err := json.Unmarshal(kept.Body.Bytes(), &answer); kept.Code != http.StatusAccepted || err != nil || !answer.Kept {
		t.Fatalf("control: Dispatch's delivery of a post under the key the route mints: status %d body %s (%v); want 202 kept", kept.Code, kept.Body.String(), err)
	}
	waitForKeptRoleMessage(t, client, control, answer.EventID)

	// The re-send goes out on the route's connection, the one probe listens on, after the
	// refusals, so the first message the probe hears is the re-send: a message a refused publish
	// put on that connection would reach the probe before it.
	const resend = `{"topic":"` + topic + `","source":"agent","message":"a re-send","dedupe_key":"dispatch-1000"}`
	recorder := publish(false, resend)
	if recorder.Code != http.StatusOK {
		t.Fatalf("%s: status = %d, want 200; body = %s", resend, recorder.Code, recorder.Body.String())
	}
	var answered contracts.Envelope
	if err := json.Unmarshal(recorder.Body.Bytes(), &answered); err != nil {
		t.Fatalf("%s: decode the answer %s: %v", resend, recorder.Body.String(), err)
	}
	message, err := probe.NextMsgWithContext(testwait.Context(t))
	if err != nil {
		t.Fatalf("%s: read published envelope: %v", resend, err)
	}
	var wire contracts.Envelope
	if err := json.Unmarshal(message.Data, &wire); err != nil {
		t.Fatalf("%s: decode the published envelope %s: %v", resend, message.Data, err)
	}
	if wire.EventID != answered.EventID {
		t.Fatalf("%s: the probe heard event %s (%s) where the publish answered event %s: a message was published before it, a refused publish's among them", resend, wire.EventID, message.Data, answered.EventID)
	}
}

// The mutual-exclusion rule is publish's alone: send ignores dedupe_key as it
// ignores any field it does not read, so a body carrying both keys is still a
// send keyed by its idempotency_key (LEGION-108, architect decision).
func TestSendHandler_IgnoresDedupeKeyBesideIdempotencyKey(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, []string{"ses_target"})
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	recorder := httptest.NewRecorder()
	sendHandler(state, logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(`{"target_session":"ses_target","message":"hello","dedupe_key":"publish.abc","idempotency_key":"k1"}`)))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var response contracts.Envelope
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.DedupeKey != "agent.ses_target.k1" {
		t.Fatalf("send dedupe_key = %q, want agent.ses_target.k1", response.DedupeKey)
	}
}

// Dispatch's outbox keys the copy of a comment it publishes to a session whose mention failed by
// contracts.AgentSendDedupeKey, so a host that holds the mention drops the copy; that holds only
// while the listener keys the mention's send by the same function, byte for byte. The mention's
// send is Dispatch's, from its own verified principal, the one caller whose send may carry source
// dispatch.
func TestSendHandler_KeysASendByAgentSendDedupeKey(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, []string{"ses_target"})
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	useDispatchPrincipal(state, rigDispatchPrincipal)
	const idempotencyKey = "00000000-0000-0000-0000-000000000001:role:reviewer:steer"
	request := httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(
		`{"target_session":"ses_target","source":"dispatch","message":"ship it","idempotency_key":"`+idempotencyKey+`"}`,
	))
	recorder := httptest.NewRecorder()
	sendHandler(state, logging.New("test")).ServeHTTP(recorder, request.WithContext(withVerifiedPrincipal(request.Context(), rigDispatchPrincipal)))
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var response contracts.Envelope
	if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if want := contracts.AgentSendDedupeKey("ses_target", idempotencyKey); response.DedupeKey != want {
		t.Fatalf("send dedupe_key = %q, want %q", response.DedupeKey, want)
	}
}

func TestRegisterV1Routes_UnknownRouteReturnsJSONError(t *testing.T) {
	t.Parallel()
	mux := http.NewServeMux()
	// No known route is requested, so no store is read.
	registerV1Routes(mux, &listenerDeps{}, "test-machine", logging.New("test"))

	for _, path := range []string{"/v1", "/v1/not-a-route"} {
		t.Run(path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))

			if recorder.Code != http.StatusNotFound {
				t.Fatalf("status = %d, want 404; body = %s", recorder.Code, recorder.Body.String())
			}
			if got := recorder.Header().Get("Content-Type"); got != "application/json" {
				t.Fatalf("content type = %q, want application/json", got)
			}
			if body := recorder.Body.String(); body != "{\"error\":\"not found\"}\n" {
				t.Fatalf("body = %q", body)
			}
		})
	}
}

// LEGION-271. The send handler publishes before it answers, so a caller whose window expires
// cannot tell whether the message landed. Its retry under the same idempotency key is a
// JetStream duplicate, which the stream stores no second time; the answer has to say so, or
// Dispatch records the retry as an ordinary send and the attempt history claims a delivery that
// never happened. A send under a key its caller chose carries no MsgId, so it can never be one;
// a key minted once for its message can. Each send names the key-taken answer as one it reads,
// as Dispatch's client does: a Dispatch copy names no session, so its repeat is answered with the
// copy's ids alone (requestSender.answer), whose event_id is the first send's. Dispatch's sends
// are made from its own verified principal, the one caller whose send may carry source dispatch.
func TestSendHandler_ReportsAJetStreamDuplicate(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, []string{"ses_target"})
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	useDispatchPrincipal(state, rigDispatchPrincipal)

	// sendAs is one send of body from principal, as the API auth hands the route a request whose
	// credential proved it, or from no principal where principal is empty.
	sendAs := func(t *testing.T, principal, body string) listenerwire.SendResponse {
		t.Helper()
		request := readingKeyTaken(httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(body)))
		if principal != "" {
			request = request.WithContext(withVerifiedPrincipal(request.Context(), principal))
		}
		recorder := httptest.NewRecorder()
		sendHandler(state, logging.New("test")).ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
		}
		var response listenerwire.SendResponse
		if err := json.NewDecoder(recorder.Body).Decode(&response); err != nil {
			t.Fatalf("decode send response: %v", err)
		}
		return response
	}
	send := func(t *testing.T, body string) listenerwire.SendResponse {
		t.Helper()
		return sendAs(t, "", body)
	}
	dispatchSends := func(t *testing.T, body string) listenerwire.SendResponse {
		t.Helper()
		return sendAs(t, rigDispatchPrincipal, body)
	}

	const dispatchSend = `{"target_session":"ses_target","source":"dispatch","message":"ship it","idempotency_key":"message-dup:steer"}`
	first := dispatchSends(t, dispatchSend)
	if first.Duplicate {
		t.Fatalf("first send reported a duplicate; the stream held nothing")
	}
	second := dispatchSends(t, dispatchSend)
	if !second.Duplicate {
		t.Fatalf("a repeat of a landed idempotency key must answer duplicate: %+v", second)
	}
	if second.EventID != first.EventID {
		t.Fatalf("a duplicate names event %s, want the copy the stream holds, the first send's %s: %+v", second.EventID, first.EventID, second)
	}

	// The control: a different key is not a duplicate, so the flag is not simply what every
	// send after the first answers.
	fresh := dispatchSends(t, `{"target_session":"ses_target","source":"dispatch","message":"ship it","idempotency_key":"message-dup:btw"}`)
	if fresh.Duplicate {
		t.Fatalf("a different idempotency key must not answer duplicate: %+v", fresh)
	}

	// An agent-sourced send under a key its caller chose carries no MsgId, so the stream cannot
	// recognise a repeat.
	const agentSend = `{"target_session":"ses_target","source":"agent","message":"ship it","idempotency_key":"agent-dup:steer"}`
	send(t, agentSend)
	if repeated := send(t, agentSend); repeated.Duplicate {
		t.Fatalf("an agent-sourced send under its caller's own key cannot be a duplicate: %+v", repeated)
	}

	// The shared transport mints a UUID idempotency key once per message and re-sends under it only
	// when the answer to a send that landed was lost, so that key names its event.
	const transportSend = `{"target_session":"ses_target","source":"agent","message":"ship it","idempotency_key":"3f2a9c1e-5b7d-4e8f-9a0b-1c2d3e4f5a6b"}`
	if first := send(t, transportSend); first.Duplicate {
		t.Fatalf("first transport send reported a duplicate; the stream held nothing")
	}
	if repeated := send(t, transportSend); !repeated.Duplicate {
		t.Fatalf("the transport's re-send under its minted key must answer duplicate: %+v", repeated)
	}
}
func TestMessageHandlersRejectPresentEmptyOptionalFields(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, []string{"ses_target"})
	deps := &listenerDeps{client: client, registry: registry, sessions: sessions}
	for _, tc := range []struct {
		path, body, field string
	}{
		{"/v1/messages/send", `{"target_session":"ses_target","message":"hello","in_reply_to":""}`, "in_reply_to"},
		{"/v1/messages/send", `{"target_session":"ses_target","message":"hello","supersedes":""}`, "supersedes"},
		{"/v1/messages/publish", `{"topic":"notifications.team.example-team","message":"hello","urgency":""}`, "urgency"},
		{"/v1/messages/publish", `{"topic":"notifications.team.example-team","message":"hello","expects_reply":""}`, "expects_reply"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			if tc.path == "/v1/messages/send" {
				sendHandler(deps, logging.New("test")).ServeHTTP(rr, req)
			} else {
				publishHandler(deps, logging.New("test")).ServeHTTP(rr, req)
			}
			var response listenerwire.APIError
			_ = json.NewDecoder(rr.Body).Decode(&response)
			if rr.Code != http.StatusBadRequest || len(response.Expected) != 1 || response.Expected[0] != tc.field {
				t.Fatalf("status=%d response=%+v, want expected %q", rr.Code, response, tc.field)
			}
		})
	}
}

func TestMessageHandlersUseFirstNonEmptyLine(t *testing.T) {
	t.Parallel()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, nil, []string{"ses_target"})
	state := &listenerDeps{client: client, registry: registry, sessions: sessions}
	for _, tc := range []struct{ path, body string }{
		{"/v1/messages/send", `{"target_session":"ses_target","message":"\n  \nFirst paragraph.\n\nSecond paragraph."}`},
		{"/v1/messages/publish", `{"topic":"notifications.team.example-team","message":"\n  \nFirst paragraph.\n\nSecond paragraph."}`},
	} {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
		if tc.path == "/v1/messages/send" {
			sendHandler(state, logging.New("test")).ServeHTTP(rr, req)
		} else {
			publishHandler(state, logging.New("test")).ServeHTTP(rr, req)
		}
		var envelope contracts.Envelope
		_ = json.NewDecoder(rr.Body).Decode(&envelope)
		if rr.Code != http.StatusOK || envelope.PayloadSummary != "First paragraph." || envelope.Payload == "" {
			t.Fatalf("%s response = %d %+v", tc.path, rr.Code, envelope)
		}
	}
}
func TestSubscribeHandlerStoresAndListsCapabilities(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	handler := subscribeHandler(onStillClock(&listenerDeps{registry: registry, sessions: sessions, consumers: setupSessionConsumers(t, nil)}, clocktest.New(time.Now())), "test-machine", logging.New("test"))

	for _, body := range []string{
		`{"session_id":"ses_capable","topics":[],"self_subscribed":true,"delivery":{"consumer":true,"epoch":"e"},"capabilities":["aside","btw"]}`,
		`{"session_id":"ses_legacy","topics":[],"self_subscribed":true,"delivery":{"consumer":true,"epoch":"e"}}`,
	} {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(
			recorder,
			httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(body)),
		)
		if recorder.Code != http.StatusOK {
			t.Fatalf("subscribe: status=%d body=%s", recorder.Code, recorder.Body.String())
		}
	}

	list := httptest.NewRecorder()
	sessionsHandler(registry, sessions, nil).ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/v1/sessions", nil))
	if list.Code != http.StatusOK {
		t.Fatalf("list sessions: status=%d body=%s", list.Code, list.Body.String())
	}
	var payload []struct {
		SessionID    string   `json:"session_id"`
		Capabilities []string `json:"capabilities"`
	}
	if err := json.NewDecoder(list.Body).Decode(&payload); err != nil {
		t.Fatalf("decode sessions: %v", err)
	}
	if len(payload) != 2 {
		t.Fatalf("sessions = %#v, want two", payload)
	}
	if payload[0].SessionID != "ses_capable" || strings.Join(payload[0].Capabilities, ",") != "aside,btw" {
		t.Fatalf("capable session = %#v, want advertised capabilities", payload[0])
	}
	if payload[1].SessionID != "ses_legacy" || len(payload[1].Capabilities) != 0 {
		t.Fatalf("legacy session = %#v, want empty capabilities", payload[1])
	}
}

// A registration names its plugin and that plugin's build; both reach the session list and the
// per-session route, trimmed. A registration from a plugin predating the fields lists neither key.
func TestSubscribeHandlerStoresAndListsThePluginAndItsVersion(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	state := onStillClock(&listenerDeps{registry: registry, sessions: sessions, consumers: setupSessionConsumers(t, nil)}, clocktest.New(time.Now()))
	handler := subscribeHandler(state, "test-machine", logging.New("test"))
	for _, body := range []string{
		`{"session_id":"ses_versioned","topics":[],"self_subscribed":true,"delivery":{"consumer":true,"epoch":"e"},"plugin":" @sjawhar/pi-envoy ","plugin_version":" 11.0.0 "}`,
		`{"session_id":"ses_unversioned","topics":[],"self_subscribed":true,"delivery":{"consumer":true,"epoch":"e"}}`,
	} {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(body)))
		if recorder.Code != http.StatusOK {
			t.Fatalf("subscribe: status=%d body=%s", recorder.Code, recorder.Body.String())
		}
	}

	list := httptest.NewRecorder()
	sessionsHandler(registry, sessions, nil).ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/v1/sessions", nil))
	if list.Code != http.StatusOK {
		t.Fatalf("list sessions: status=%d body=%s", list.Code, list.Body.String())
	}
	var rows []map[string]any
	if err := json.NewDecoder(list.Body).Decode(&rows); err != nil {
		t.Fatalf("decode sessions: %v", err)
	}
	byID := map[string]map[string]any{}
	for _, row := range rows {
		byID[row["session_id"].(string)] = row
	}
	versioned, unversioned := byID["ses_versioned"], byID["ses_unversioned"]
	if versioned["plugin"] != "@sjawhar/pi-envoy" || versioned["plugin_version"] != "11.0.0" {
		t.Fatalf("versioned row = %#v, want plugin @sjawhar/pi-envoy at 11.0.0", versioned)
	}
	if _, ok := unversioned["plugin"]; ok {
		t.Fatalf("unversioned row = %#v, want no plugin key", unversioned)
	}
	if _, ok := unversioned["plugin_version"]; ok {
		t.Fatalf("unversioned row = %#v, want no plugin_version key", unversioned)
	}

	answer := sessionEntryRoute(t, state, "ses_versioned")
	if answer.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/ses_versioned: status %d %s, want 200", answer.Code, answer.Body.String())
	}
	if got := decodeSessionInfo(t, answer); got.Plugin != "@sjawhar/pi-envoy" || got.PluginVersion != "11.0.0" {
		t.Fatalf("the route answered %#v, want plugin @sjawhar/pi-envoy at 11.0.0", got)
	}
}

// The production reading of "how many sessions are still on the core path" is taken from these
// two routes, so each says how the listener delivers to every session it reports: the consumer
// path by name (session.DeliveryConsumer), the core path as the empty string under a key that is
// always written. A row with no "delivery" key at all is then a listener older than the field,
// which that reading must not count as a session on the core path.
func TestSessionRoutesReportEachSessionsDeliveryMode(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	state := &listenerDeps{registry: registry, sessions: sessions}
	for id, entry := range map[string]session.SessionEntry{
		"ses_relayed": {
			Port:      4242,
			MachineID: "test-machine",
			Dir:       "/test/ses_relayed",
			Delivery:  session.DeliveryConsumer,
			Epoch:     "epoch-1",
		},
		"ses_core": {Port: 4243, MachineID: "test-machine", Dir: "/test/ses_core"},
	} {
		if err := sessions.Put(id, entry); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}

	list := httptest.NewRecorder()
	sessionsHandler(registry, sessions, nil).ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/v1/sessions", nil))
	if list.Code != http.StatusOK {
		t.Fatalf("GET /v1/sessions: status %d %s, want 200", list.Code, list.Body.String())
	}
	var rows []map[string]any
	if err := json.NewDecoder(list.Body).Decode(&rows); err != nil {
		t.Fatalf("decode GET /v1/sessions: %v", err)
	}
	byID := map[string]map[string]any{}
	for _, row := range rows {
		byID[row["session_id"].(string)] = row
	}
	for id, want := range map[string]string{"ses_relayed": session.DeliveryConsumer, "ses_core": ""} {
		row, listed := byID[id]
		if !listed {
			t.Fatalf("GET /v1/sessions did not list %s: %v", id, rows)
		}
		got, present := row["delivery"]
		if !present || got != want {
			t.Fatalf("the row of %s reports delivery %#v (key present %v), want %q under a key that is always there",
				id, got, present, want)
		}

		answer := sessionEntryRoute(t, state, id)
		if answer.Code != http.StatusOK {
			t.Fatalf("GET /v1/registry/%s: status %d %s, want 200", id, answer.Code, answer.Body.String())
		}
		var single map[string]any
		if err := json.Unmarshal(answer.Body.Bytes(), &single); err != nil {
			t.Fatalf("decode GET /v1/registry/%s: %v", id, err)
		}
		if got, present := single["delivery"]; !present || got != want {
			t.Fatalf("GET /v1/registry/%s reports delivery %#v (key present %v), want %q under a key that is always there",
				id, got, present, want)
		}
	}
}

// A registration naming a notifications. topic no stream subject captures stores it with every
// other topic, names it in a warning, and answers 200: a subject a later build adds captures it
// from then on, and the session's consumer, which filters on it already, delivers what the stream
// stores on it, where a topic left out until the next registration would lose every message
// stored on it before then. A role lane draws no such warning: its holder registers it and the
// listener stores each role message for it on its agent subject, which the stream does capture
// (startRoleForward). A team topic is stored as it always was. A topic that does not begin with
// the literal notifications. is left out of the row, with a warning of its own and not the
// uncaptured one: the session's consumer filter carries no such topic, so the plan keeps it out of
// the row and the answer names it in that filter's words (planWithoutLeftOut).
func TestSubscribeHandlerKeepsAnUncapturedNotificationTopicAndWarns(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	// withRoleClaimDrain, because the last registration names a role lane, and a registration
	// that makes its session live again hands it the kept lane of each role its row names
	// (runKeptRoleDrain), claimed or not.
	deps := withRoleClaimDrain(t, onStillClock(&listenerDeps{client: setupPublishTestClient(t), registry: registry, sessions: sessions, consumers: setupSessionConsumers(t, nil)}, clocktest.New(time.Now())))
	handler := subscribeHandler(deps, "test-machine", logging.New("test"))
	subscribe := func(t *testing.T, sessionID string, topics ...string) *httptest.ResponseRecorder {
		t.Helper()
		encoded, err := json.Marshal(map[string]any{"session_id": sessionID, "topics": topics, "self_subscribed": true, "delivery": map[string]any{"consumer": true, "epoch": "e"}})
		if err != nil {
			t.Fatal(err)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(string(encoded))))
		return recorder
	}
	for index, topic := range []string{"notifications.lxspec.probe.all", "notifications.teamx.deploy", bus.DeliverSubject("ses_other")} {
		t.Run(topic, func(t *testing.T) {
			sessionID := fmt.Sprintf("ses_uncaptured_%d", index)
			recorder := subscribe(t, sessionID, "notifications.team.kept", topic)
			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
			}
			var answer interestSubscribeAnswer
			if err := json.NewDecoder(recorder.Body).Decode(&answer); err != nil {
				t.Fatalf("decode the answer: %v", err)
			}
			want := slices.Sorted(slices.Values([]string{contracts.LegacyAgentSubject(sessionID), "notifications.team.kept", topic}))
			if !slices.Equal(answer.Topics, want) {
				t.Fatalf("answered topics = %v, want %v: the topic no stream subject captures is kept", answer.Topics, want)
			}
			if len(answer.Warnings) != 1 || answer.Warnings[0] != listenerwire.UncapturedTopicWarning(topic, sessionID) {
				t.Fatalf("warnings = %q, want only %q", answer.Warnings, listenerwire.UncapturedTopicWarning(topic, sessionID))
			}
			stored, err := registry.Get(context.Background(), sessionID)
			if err != nil {
				t.Fatalf("read the stored interest: %v", err)
			}
			if !slices.Equal(stored.Topics, want) {
				t.Fatalf("stored topics = %v, want %v", stored.Topics, want)
			}
			if _, err := sessions.Get(sessionID); err != nil {
				t.Fatalf("the registration wrote no session entry: %v", err)
			}
		})
	}

	recorder := subscribe(t, "ses_captured", "notifications.team.kept", contracts.RoleTopicPrefix+"reviewer", "team.bridge.>")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	stored, err := registry.Get(context.Background(), "ses_captured")
	if err != nil {
		t.Fatalf("read the stored interest: %v", err)
	}
	want := []string{contracts.LegacyAgentSubject("ses_captured"), contracts.RoleTopicPrefix + "reviewer", "notifications.team.kept"}
	if !slices.Equal(stored.Topics, want) {
		t.Fatalf("stored topics = %v, want %v", stored.Topics, want)
	}
	var answer interestSubscribeAnswer
	if err := json.NewDecoder(recorder.Body).Decode(&answer); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	// The role lane in its old form earns a warning of its own (store.Registry.LegacyTopicWarnings),
	// so the check is on the warnings that name team.bridge.>: one, in the filter's words.
	var named []string
	for _, warning := range answer.Warnings {
		if strings.HasPrefix(warning, "team.bridge.> ") {
			named = append(named, warning)
		}
	}
	if want := (filterLeftOut{topic: "team.bridge.>"}).warning("ses_captured"); !slices.Equal(named, []string{want}) {
		t.Fatalf("warnings = %q, want one naming team.bridge.>: %q", answer.Warnings, want)
	}
}

// Which warning a topic a registration names earns, sentence for sentence. A wildcard such as
// notifications.> is both uncaptured (no stream subject captures it, read literally) and a reach
// into every session's inbox, and what it earns is the private one, which also leaves it out of
// the row: the uncaptured sentence tells its caller to follow a notifications.team.<name> topic,
// which is no answer to a wildcard over every private subject there is.
func TestSubscribeHandlerNamesThePrivateRuleBeforeTheUncapturedOne(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, nil)
	handler := subscribeHandler(onStillClock(&listenerDeps{registry: registry, sessions: sessions, consumers: setupSessionConsumers(t, nil)}, clocktest.New(time.Now())), "test-machine", logging.New("test"))
	private := func(topic, sessionID string) string {
		return fmt.Sprintf("%s was not registered: it reaches a private stream subject (another session's inbox, a failed-delivery lane, or a Legion controller notice lane), and of those a session registers only its own agent subject, %s, and the notice lane of a project whose controller role it holds",
			topic, contracts.LegacyAgentSubject(sessionID))
	}
	for index, tc := range []struct {
		topic string
		want  func(topic, sessionID string) string
	}{
		{topic: "notifications.>", want: private},
		{topic: "notifications.*.x", want: private},
		{topic: "notifications.agent.ses_other", want: private},
		{topic: "notifications.lxspec.probe.all", want: listenerwire.UncapturedTopicWarning},
		{topic: "notifications.teamx.deploy", want: listenerwire.UncapturedTopicWarning},
	} {
		t.Run(tc.topic, func(t *testing.T) {
			sessionID := fmt.Sprintf("ses_warned_%d", index)
			encoded, err := json.Marshal(map[string]any{
				"session_id": sessionID, "topics": []string{"notifications.team.kept", tc.topic},
				"self_subscribed": true, "delivery": map[string]any{"consumer": true, "epoch": "e"},
			})
			if err != nil {
				t.Fatal(err)
			}
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(string(encoded))))
			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
			}
			var answer interestSubscribeAnswer
			if err := json.NewDecoder(recorder.Body).Decode(&answer); err != nil {
				t.Fatalf("decode the answer: %v", err)
			}
			want := tc.want(tc.topic, sessionID)
			if len(answer.Warnings) != 1 || answer.Warnings[0] != want {
				t.Fatalf("warnings = %q, want only %q", answer.Warnings, want)
			}
		})
	}
}

// interestSession is the session the three registration tests below register topics for, and
// interestIssueTopic a Dispatch issue topic it follows.
const (
	interestSession    = "ses_interests"
	interestIssueTopic = "notifications.dispatch.issue.KEY-1.>"
)

// interestRig is a listener's /v1 routes over the test's own notification stream, with topics
// already registered for interestSession. The routes carry the delivery configuration a kept-lane
// handover runs on (withRoleClaimDrain), as main's do: a registration that makes its session live
// again hands it the kept lane of each role whose claim record it read for that session
// (runKeptRoleDrain).
type interestRig struct {
	deps *listenerDeps
	mux  *http.ServeMux
}

func newInterestRig(t *testing.T, topics ...string) *interestRig {
	t.Helper()
	client := setupPublishTestClient(t)
	registry, sessions := setupSessionsTest(t, map[string][]string{interestSession: topics}, nil)
	deps := withRoleClaimDrain(t, onStillClock(&listenerDeps{client: client, registry: registry, sessions: sessions, consumers: setupSessionConsumers(t, client)}, clocktest.New(time.Now())))
	mux := http.NewServeMux()
	registerV1Routes(mux, deps, "test-machine", logging.New("test"))
	return &interestRig{deps: deps, mux: mux}
}

// interestSubscribeAnswer is the part of a /v1/interests/subscribe answer these tests read.
type interestSubscribeAnswer struct {
	Topics   []string `json:"topics"`
	Warnings []string `json:"warnings"`
}

// subscribeInterest registers topics for interestSession through /v1/interests/subscribe, requires
// a 200, and returns the answer.
func subscribeInterest(t *testing.T, mux *http.ServeMux, topics []string) interestSubscribeAnswer {
	t.Helper()
	body, err := json.Marshal(listenerwire.SubscribeRequest{SessionID: interestSession, Topics: topics, SelfSubscribed: true,
		Delivery: &listenerwire.SubscribeDelivery{Consumer: true, Epoch: "e"}})
	if err != nil {
		t.Fatalf("marshal subscribe: %v", err)
	}
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(string(body))))
	if recorder.Code != http.StatusOK {
		t.Fatalf("subscribe status = %d, want 200; body = %s", recorder.Code, recorder.Body.String())
	}
	var answer interestSubscribeAnswer
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode subscribe answer %s: %v", recorder.Body.String(), err)
	}
	return answer
}

// A registration naming topics that reach another session's inbox stores the rest of it and names
// each topic it left out: a wildcard over the agent subjects, another session's agent subject, and
// notifications.> are not stored, while the session's own agent subject and an issue topic are.
// The registration is not refused whole, since a released pi-envoy registers a fork parent's agent
// subject with the rest of what it follows.
func TestInterestSubscribeStoresOnlyTopicsThatCannotReachAnotherSessionsInbox(t *testing.T) {
	t.Parallel()
	rig := newInterestRig(t)
	own, other := contracts.LegacyAgentSubject(interestSession), contracts.LegacyAgentSubject("ses_other")
	refused := []string{"notifications.agent.>", "notifications.agent.*", other, "notifications.>"}
	answer := subscribeInterest(t, rig.mux, append([]string{own, interestIssueTopic}, refused...))
	if want := []string{own, interestIssueTopic}; !slices.Equal(answer.Topics, want) {
		t.Fatalf("answered topics = %v, want %v", answer.Topics, want)
	}
	// One warning names each refused topic, in order; the last names the issue topic the caller
	// gave in the old form with its new form (store.Registry.LegacyTopicWarnings), which this
	// registration stored as written.
	if len(answer.Warnings) != len(refused)+1 {
		t.Fatalf("warnings = %q, want one naming each of %v and one naming %s's new form", answer.Warnings, refused, interestIssueTopic)
	}
	for index, topic := range refused {
		if !strings.HasPrefix(answer.Warnings[index], topic+" was not registered") {
			t.Fatalf("warning %d = %q, want it to name %s as not registered", index, answer.Warnings[index], topic)
		}
	}
	if last := answer.Warnings[len(refused)]; !strings.HasPrefix(last, interestIssueTopic+" is the old form of notifications.dispatch.issue.KEY.KEY-1.>") {
		t.Fatalf("warning %d = %q, want it to name %s's new form", len(refused), last, interestIssueTopic)
	}
	stored, err := rig.deps.registry.Get(context.Background(), interestSession)
	if err != nil {
		t.Fatalf("read the stored interest: %v", err)
	}
	if want := []string{own, interestIssueTopic}; !slices.Equal(stored.Topics, want) {
		t.Fatalf("stored topics = %v, want %v", stored.Topics, want)
	}
}

// Every private stream subject is left out of a registration, not only the agent subjects: a
// failed-delivery lane carries the undelivered message's payload and the session it was for (the
// session's own lane included), and a Legion controller notice lane is for the session holding
// that project's controller role, which this one does not, so neither is stored, nor is a
// wildcard reaching them (notifications.envoy.>). A GitHub topic, a team topic and the session's
// own agent subject are stored, and the answer stays 200.
func TestInterestSubscribeLeavesOutEveryPrivateStreamSubject(t *testing.T) {
	t.Parallel()
	rig := newInterestRig(t)
	own := contracts.LegacyAgentSubject(interestSession)
	githubTopic, teamTopic := "notifications.github.acme.widgets.pr.7.>", "notifications.team.x.>"
	refused := []string{
		bus.ExceptionTopicPrefix + contracts.AgentTopicPrefix + ">",
		bus.ExceptionTopicPrefix + own,
		"notifications.legion.ACME.controller",
		"notifications.envoy.>",
	}
	answer := subscribeInterest(t, rig.mux, append([]string{githubTopic, teamTopic, own}, refused...))

	// Stored topics are kept sorted.
	want := []string{own, githubTopic, teamTopic}
	if !slices.Equal(answer.Topics, want) {
		t.Fatalf("answered topics = %v, want %v", answer.Topics, want)
	}
	stored, err := rig.deps.registry.Get(context.Background(), interestSession)
	if err != nil {
		t.Fatalf("read the stored interest: %v", err)
	}
	if !slices.Equal(stored.Topics, want) {
		t.Fatalf("stored topics = %v, want %v", stored.Topics, want)
	}
	// The GitHub topic may draw its own unwired-repository warning; only the ones left out are
	// named as not registered.
	notRegistered := make([]string, 0, len(refused))
	for _, warning := range answer.Warnings {
		if topic, _, found := strings.Cut(warning, " was not registered"); found {
			notRegistered = append(notRegistered, topic)
		}
	}
	if !slices.Equal(notRegistered, refused) {
		t.Fatalf("warnings = %q, want exactly %v named as not registered", answer.Warnings, refused)
	}
}

// The two kinds of topic a registration warns about are told apart: one reaching another
// session's inbox, which it leaves out, and one no stream subject captures, which it stores, each
// draw their own warning, naming themselves. The registration is still answered 200, its session
// entry is written, and the topics the listener does store are stored. The uncaptured topic is the
// bare notifications.team, the base a plugin registers beside the team topic it follows under
// notifications.team.>. A refusal would leave that session with no consumer at every heartbeat.
func TestInterestSubscribeWarnsAboutAnUncapturedTopicAndAPrivateOneTogether(t *testing.T) {
	t.Parallel()
	rig := newInterestRig(t)
	own, other := contracts.LegacyAgentSubject(interestSession), contracts.LegacyAgentSubject("ses_other")
	const stale, team = "notifications.team", "notifications.team.deploy-squad"

	answer := subscribeInterest(t, rig.mux, []string{stale, other, team})

	want := []string{own, stale, team}
	if !slices.Equal(answer.Topics, want) {
		t.Fatalf("answered topics = %v, want %v", answer.Topics, want)
	}
	if len(answer.Warnings) != 2 {
		t.Fatalf("warnings = %q, want one for %s and one for %s", answer.Warnings, stale, other)
	}
	if answer.Warnings[0] != listenerwire.UncapturedTopicWarning(stale, interestSession) {
		t.Fatalf("warning for %s = %q, want %q", stale, answer.Warnings[0], listenerwire.UncapturedTopicWarning(stale, interestSession))
	}
	if !strings.HasPrefix(answer.Warnings[1], other+" was not registered: it reaches a private stream subject") {
		t.Fatalf("warning for %s = %q, want it named as reaching a private stream subject", other, answer.Warnings[1])
	}
	stored, err := rig.deps.registry.Get(context.Background(), interestSession)
	if err != nil {
		t.Fatalf("read the stored interest: %v", err)
	}
	if !slices.Equal(stored.Topics, want) {
		t.Fatalf("stored topics = %v, want %v", stored.Topics, want)
	}
	if _, err := rig.deps.sessions.Get(interestSession); err != nil {
		t.Fatalf("the registration wrote no session entry: %v", err)
	}
}

// The controller notice lane of the project whose controller role a session holds is the one
// private stream subject its registration stores: a Legion controller receives those notices from
// its own consumer, whose filter is built from the stored topics, and no longer from a core
// subscription of its own (INFRA-771). The lane is answered, stored and routed by the listener's
// fan-out (Registry.Match), with the issue topic the session also follows.
func TestInterestSubscribeStoresTheControllerLaneOfTheRoleTheSessionHolds(t *testing.T) {
	t.Parallel()
	rig := newInterestRig(t)
	own := contracts.LegacyAgentSubject(interestSession)
	const (
		role = "legion-ACME-controller"
		lane = "notifications.legion.ACME.controller"
	)
	claimRoles(t, rig.deps.registry, interestSession, role)

	answer := subscribeInterest(t, rig.mux, []string{lane, interestIssueTopic})

	want := []string{own, interestIssueTopic, lane, contracts.RoleTopicPrefix + role}
	if !slices.Equal(answer.Topics, want) {
		t.Fatalf("answered topics = %v, want %v", answer.Topics, want)
	}
	for _, warning := range answer.Warnings {
		if strings.HasPrefix(warning, lane+" was not registered") {
			t.Fatalf("warnings = %q, want the lane of the role the session holds registered", answer.Warnings)
		}
	}
	stored, err := rig.deps.registry.Get(context.Background(), interestSession)
	if err != nil {
		t.Fatalf("read the stored interest: %v", err)
	}
	if !slices.Equal(stored.Topics, want) {
		t.Fatalf("stored topics = %v, want %v", stored.Topics, want)
	}
	if !slices.ContainsFunc(rig.deps.registry.Match("test-machine", lane), func(item store.Interest) bool { return item.SessionID == interestSession }) {
		t.Fatalf("Match(%s) misses %s: the stored lane must reach its controller", lane, interestSession)
	}
}

// A controller's registration is held to its own project and to that one lane: another project's
// controller notice lane, another session's agent subject, a failed-delivery lane and a wildcard
// over the family are left out of it with the warning each other session gets, since the stored
// topics are the filter of a consumer that would otherwise hand this controller another project's
// notices or another session's messages.
func TestInterestSubscribeLeavesAControllerEveryPrivateSubjectButItsOwnLane(t *testing.T) {
	t.Parallel()
	rig := newInterestRig(t)
	own, other := contracts.LegacyAgentSubject(interestSession), contracts.LegacyAgentSubject("ses_other")
	const (
		role = "legion-ACME-controller"
		lane = "notifications.legion.ACME.controller"
	)
	claimRoles(t, rig.deps.registry, interestSession, role)
	refused := []string{
		"notifications.legion.OTHER.controller",
		"notifications.legion.>",
		"notifications.legion.*.controller",
		other,
		bus.ExceptionTopicPrefix + own,
	}

	answer := subscribeInterest(t, rig.mux, append([]string{lane}, refused...))

	want := []string{own, lane, contracts.RoleTopicPrefix + role}
	if !slices.Equal(answer.Topics, want) {
		t.Fatalf("answered topics = %v, want %v", answer.Topics, want)
	}
	notRegistered := make([]string, 0, len(refused))
	for _, warning := range answer.Warnings {
		if topic, _, found := strings.Cut(warning, " was not registered"); found {
			notRegistered = append(notRegistered, topic)
		}
	}
	if !slices.Equal(notRegistered, refused) {
		t.Fatalf("warnings = %q, want exactly %v named as not registered", answer.Warnings, refused)
	}
	stored, err := rig.deps.registry.Get(context.Background(), interestSession)
	if err != nil {
		t.Fatalf("read the stored interest: %v", err)
	}
	if !slices.Equal(stored.Topics, want) {
		t.Fatalf("stored topics = %v, want %v", stored.Topics, want)
	}
	// The fan-out is asked for the literal subjects a message can be published on; the two
	// wildcards above are topics a registration names, never subjects.
	for _, subject := range []string{"notifications.legion.OTHER.controller", other, bus.ExceptionTopicPrefix + own} {
		if matched := rig.deps.registry.Match("test-machine", subject); len(matched) != 0 {
			t.Fatalf("Match(%s) = %v, want no session", subject, matched)
		}
	}
}

// A row an earlier build stored with topics reaching a private stream subject loses them at the
// session's next registration, not only the topics that registration names: after one heartbeat
// the row holds the session's own agent subject, the issue topic it followed and the topic it
// registers now, and the listener's fan-out (Registry.Match) stops handing it another session's
// failed-delivery lane and the Legion controller's notices.
func TestInterestSubscribeCleansAStoredRowOfTopicsReachingPrivateStreamSubjects(t *testing.T) {
	t.Parallel()
	const githubTopic = "notifications.github.acme.widgets.pr.7.>"
	own, other := contracts.LegacyAgentSubject(interestSession), contracts.LegacyAgentSubject("ses_other")
	lane := bus.ExceptionTopicPrefix + other
	controller := "notifications.legion.ACME.controller"
	rig := newInterestRig(t, bus.ExceptionTopicPrefix+">", controller, other, interestIssueTopic)
	for _, subject := range []string{lane, controller, other} {
		if !slices.ContainsFunc(rig.deps.registry.Match("test-machine", subject), func(item store.Interest) bool { return item.SessionID == interestSession }) {
			t.Fatalf("Match(%s) before the heartbeat misses %s: the seeded row must reach it", subject, interestSession)
		}
	}

	answer := subscribeInterest(t, rig.mux, []string{own, githubTopic})

	want := []string{own, interestIssueTopic, githubTopic}
	if !slices.Equal(answer.Topics, want) {
		t.Fatalf("answered topics = %v, want %v", answer.Topics, want)
	}
	stored, err := rig.deps.registry.Get(context.Background(), interestSession)
	if err != nil {
		t.Fatalf("read the stored interest: %v", err)
	}
	if !slices.Equal(stored.Topics, want) {
		t.Fatalf("stored topics = %v, want %v", stored.Topics, want)
	}
	for _, subject := range []string{lane, controller, other} {
		if matched := rig.deps.registry.Match("test-machine", subject); len(matched) != 0 {
			t.Fatalf("Match(%s) = %v, want no session after the heartbeat", subject, matched)
		}
	}
}

// sessionEntryRoute asks d's per-session route for sessionID, as a caller holding a session id and
// about to address it does.
func sessionEntryRoute(t *testing.T, d *listenerDeps, sessionID string) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	sessionEntryHandler(d).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/registry/"+sessionID, nil))
	return recorder
}

// decodeSessionInfo reads the route's or the list's view of one session.
func decodeSessionInfo(t *testing.T, recorder *httptest.ResponseRecorder) listenerwire.SessionInfo {
	t.Helper()
	var info listenerwire.SessionInfo
	if err := json.NewDecoder(recorder.Body).Decode(&info); err != nil {
		t.Fatalf("decode the session entry answer: %v", err)
	}
	return info
}

// A listener's session cache trails the session bucket, and refills from nothing after the bucket
// is recreated. A session the bucket holds and the cache has not caught up with is live, so the
// route reads the bucket itself and answers it: anything else tells a Dispatch mention, a broadcast
// or an issue claim that a working session is gone.
func TestSessionEntryRouteAnswersASessionTheCacheHasNotRefilled(t *testing.T) {
	t.Parallel()
	claimant, observer := trailingListeners(t)
	entry := session.SessionEntry{
		SelfSubscribed: true,
		MachineID:      "test-machine",
		Host:           "worker-7",
		Dir:            "/test/ses_unseen",
		Title:          "a session this cache has not seen",
		Capabilities:   []string{"aside", "btw"},
	}
	if err := claimant.sessions.Put("ses_unseen", entry); err != nil {
		t.Fatalf("register ses_unseen: %v", err)
	}
	if _, err := observer.sessions.Get("ses_unseen"); err == nil {
		t.Fatal("the observer's cache already holds ses_unseen, so its read-through is not under test")
	}

	answer := sessionEntryRoute(t, observer, "ses_unseen")
	if answer.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/ses_unseen on a listener whose cache has not refilled: status %d %s, want 200",
			answer.Code, answer.Body.String())
	}
	got := decodeSessionInfo(t, answer)
	if got.SessionID != "ses_unseen" || got.Title != entry.Title || got.Host != entry.Host ||
		strings.Join(got.Capabilities, ",") != "aside,btw" {
		t.Fatalf("answer = %#v, want the registered session's id, title, host and capabilities", got)
	}
}

// Only the session bucket's word that it holds no record for an id is "no live session", and that
// text is the contract: Dispatch classifies a delivery failure on the "no live session " prefix
// (internal/dispatch/api/comment_delivery.go). The body says more now - the state the refusal was
// decided on, and the last registration when one is known - and says it beside that error rather
// than inside it, so a Dispatch reading only the prefix is unaffected. A session that is
// registered answers itself.
func TestSessionEntryRouteAnswers404OnlyForAGoneRecord(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t, nil, []string{"ses_live"})
	state := &listenerDeps{registry: registry, sessions: sessions}

	gone := sessionEntryRoute(t, state, "ses_gone")
	if gone.Code != http.StatusNotFound {
		t.Fatalf("GET /v1/registry/ses_gone for a session that never registered: status %d %s, want 404",
			gone.Code, gone.Body.String())
	}
	// A session no record was ever held for has no last registration to name, so the body carries
	// the error and the state alone, and the error says that this listener cannot name the time
	// (noLiveSession) — after the prefix, which stays exact. The body is spelt out rather than
	// built from contracts.NoLiveSession, so a change to the constant, which changes the wire,
	// fails here.
	const want = `{"error":"no live session ses_gone; this listener does not know when it last registered","state":"gone"}`
	if body := strings.TrimSpace(gone.Body.String()); body != want {
		t.Fatalf("body = %s, want exactly %s, whose error Dispatch classifies a delivery failure on", body, want)
	}

	if live := sessionEntryRoute(t, state, "ses_live"); live.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/ses_live for a registered session: status %d %s, want 200",
			live.Code, live.Body.String())
	}
}

// A session bucket read that does not answer is the listener's failure, not a gone session: the
// route answers 503 with a reason and Retry-After once its bound has passed (roleHolderReadTimeout,
// well under the listener's 10 s HTTP write timeout), and never in the words a caller takes for a
// session that has ended. The route times the bound on its clock (listenerDeps.clock), a fake the
// test moves past the bound once the read is under way (pastStalledRead).
func TestSessionEntryRouteAnswersServiceUnavailableWhenTheStoreReadDoesNotAnswer(t *testing.T) {
	t.Parallel()
	claimant, observer := trailingListeners(t)
	if err := claimant.sessions.Put("ses_unread", session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true}); err != nil {
		t.Fatalf("register ses_unread: %v", err)
	}
	began := stallSessionReads(t, observer.consumers, observer.sessions)
	fake := clocktest.New(time.Now())
	observer.clock = fake
	answered := serveOnItsOwn(sessionEntryHandler(observer), httptest.NewRequest(http.MethodGet, "/v1/registry/ses_unread", nil))
	answer := pastStalledRead(t, fake, began, "ses_unread", directGet, answered, "GET /v1/registry/ses_unread")
	if answer.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /v1/registry/ses_unread while the session bucket cannot be read: status %d %s, want 503",
			answer.Code, answer.Body.String())
	}
	if retryAfter := answer.Header().Get("Retry-After"); retryAfter != "1" {
		t.Fatalf("Retry-After = %q, want \"1\"", retryAfter)
	}
	var body listenerwire.APIError
	if err := json.NewDecoder(answer.Body).Decode(&body); err != nil {
		t.Fatalf("decode the unavailable answer: %v", err)
	}
	if !strings.HasPrefix(body.Error, "envoy: the message bus did not answer") {
		t.Fatalf("error = %q, want it to begin with the bus's own unavailable wording", body.Error)
	}
	if strings.HasPrefix(body.Error, contracts.NoLiveSession+" ") {
		t.Fatalf("error = %q, which Dispatch classifies as a gone session; a read that did not answer is not one", body.Error)
	}
}

// The route and GET /v1/sessions answer one shape built one way, so a caller that reads one session
// sees exactly the row the list would have given it, joined interests and all.
func TestSessionEntryRouteAnswersTheSameBodyAsTheSessionsRow(t *testing.T) {
	t.Parallel()
	registry, sessions := setupSessionsTest(t,
		map[string][]string{"ses_listed": nil},
		[]string{"ses_listed"})
	claimRoles(t, registry, "ses_listed", "reviewer")
	state := &listenerDeps{registry: registry, sessions: sessions}

	list := httptest.NewRecorder()
	sessionsHandler(registry, sessions, nil).ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/v1/sessions", nil))
	if list.Code != http.StatusOK {
		t.Fatalf("GET /v1/sessions: status %d %s, want 200", list.Code, list.Body.String())
	}
	var rows []listenerwire.SessionInfo
	if err := json.NewDecoder(list.Body).Decode(&rows); err != nil {
		t.Fatalf("decode the session list: %v", err)
	}
	var row listenerwire.SessionInfo
	for _, candidate := range rows {
		if candidate.SessionID == "ses_listed" {
			row = candidate
		}
	}
	if row.SessionID == "" || len(row.Roles) == 0 {
		t.Fatalf("rows = %#v, want ses_listed's row carrying its joined roles", rows)
	}

	answer := sessionEntryRoute(t, state, "ses_listed")
	if answer.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/ses_listed: status %d %s, want 200", answer.Code, answer.Body.String())
	}
	if got := decodeSessionInfo(t, answer); !reflect.DeepEqual(got, row) {
		t.Fatalf("the route answered %#v, want the list's row %#v", got, row)
	}
}

// The route names the client process whose registration it answers, so a reader holding a session
// id can tell one client process's registration from its successor's under the same session id.
// The Legion daemon's clean stop of a dead role rests on that: a relaunch of the claim registers
// the same session id again with an instance id of its own, and a stop naming the session id alone
// would clear the live relaunch's registration. A session whose entry names no process - a client
// predating the field, or one that states no instance - leaves client_instance_id out of the body
// entirely, as GET /v1/roles/<role> leaves its own out, so a client reads an absent field as "this
// registration names no process" rather than as the empty string. That half is read off the raw
// body, because a decoded empty string cannot tell a field omitempty left out from one present and
// empty.
func TestSessionEntryRouteNamesTheClientInstanceThatRegistered(t *testing.T) {
	t.Parallel()
	const instance = "4f1c2a9e8b7d6c5a4f1c2a9e8b7d6c5a"
	registry, sessions := setupSessionsTest(t, nil, nil)
	state := &listenerDeps{registry: registry, sessions: sessions}
	registerInstance(t, sessions, "ses_instanced", instance)
	registerInstance(t, sessions, "ses_instanceless", "")

	named := sessionEntryRoute(t, state, "ses_instanced")
	if named.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/ses_instanced: status %d %s, want 200", named.Code, named.Body.String())
	}
	if got := decodeSessionInfo(t, named); got.ClientInstanceID != instance {
		t.Fatalf("client_instance_id = %q, want the registering client instance %q", got.ClientInstanceID, instance)
	}

	instanceless := sessionEntryRoute(t, state, "ses_instanceless")
	if instanceless.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/ses_instanceless: status %d %s, want 200", instanceless.Code, instanceless.Body.String())
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(instanceless.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode the answer for a session registered with no client instance: %v", err)
	}
	if raw, ok := body["client_instance_id"]; ok {
		t.Fatalf("client_instance_id = %s, want the field left out where the registration names no process", raw)
	}
}

// The route reads; every other method on it is the caller's mistake, answered as every other /v1
// handler answers one.
func TestSessionEntryRouteRefusesANonGETMethod(t *testing.T) {
	t.Parallel()
	recorder := httptest.NewRecorder()
	sessionEntryHandler(&listenerDeps{}).ServeHTTP(recorder,
		httptest.NewRequest(http.MethodDelete, "/v1/registry/ses_live", nil))
	if recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE /v1/registry/ses_live: status %d %s, want 405", recorder.Code, recorder.Body.String())
	}
	if body := strings.TrimSpace(recorder.Body.String()); body != `{"error":"method not allowed"}` {
		t.Fatalf("body = %s, want the file's own method refusal", body)
	}
}

// registrationViewRoute asks d's per-session route for sessionID under view=registration, as the
// Legion daemon's clean stop of a dead role's session asks it before it deletes that
// registration (ReadSessionRegistration, packages/daemon/internal/notify/notify.go). It states
// no include, since that selector decides nothing under this view.
func registrationViewRoute(t *testing.T, d *listenerDeps, sessionID string) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	sessionEntryHandler(d).ServeHTTP(recorder,
		httptest.NewRequest(http.MethodGet, "/v1/registry/"+sessionID+"?view=registration", nil))
	return recorder
}

// decodeRegistrationView reads the answer the registration view writes, which is a shape of its
// own (listenerwire.SessionRegistration) and not the full answer's row.
func decodeRegistrationView(t *testing.T, recorder *httptest.ResponseRecorder) listenerwire.SessionRegistration {
	t.Helper()
	var answer listenerwire.SessionRegistration
	if err := json.NewDecoder(recorder.Body).Decode(&answer); err != nil {
		t.Fatalf("decode the registration view's answer: %v", err)
	}
	return answer
}

// registrationViewDeps opens one listener's stores over the test bus, with both caches waited
// for, and answers its deps. The two tests below each break one of the reads the full answer
// makes and the registration view does not - the role claim view, and the session's interest
// record - so each needs a registry of its own to break and the bus client behind it to write
// the record with.
func registrationViewDeps(t *testing.T) *listenerDeps {
	t.Helper()
	client := setupPublishTestClient(t)
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1))
	if err != nil {
		t.Fatalf("open the interest registry: %v", err)
	}
	t.Cleanup(registry.StopWatch)
	waitForRegistry(t, registry)
	// Each row reads its session live on a clock that stands still, however long it takes.
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1), session.WithSessionClock(clocktest.New(time.Now()).Now))
	if err != nil {
		t.Fatalf("open the session registry: %v", err)
	}
	t.Cleanup(sessions.StopWatch)
	waitForSessions(t, sessions)
	return onStillClock(&listenerDeps{client: client, registry: registry, sessions: sessions}, clocktest.New(time.Now()))
}

// A listener whose role claim view has completed no scan refuses every read of it
// (store.ErrRoleViewNotReady: a start, a recreated bucket being refilled, a copy gone stale, a
// watcher that ended), and the full answer of GET /v1/registry/<session_id> is the
// bus-unavailable 503 for it, because it joins the session's roles (sessionInfoFor). The
// registration view joins nothing, so it answers the entry the session bucket holds all the
// same: its client instance, its last registration and its state. The daemon's clean stop of a
// dead role rests on that - a read it cannot make sends no delete at all, and the dead session
// then holds its role claim and its issue claims until the gone horizon takes them, which is the
// delay the stop exists to remove.
func TestSessionEntryRouteAnswersTheRegistrationViewWhileTheClaimsViewCannotAnswer(t *testing.T) {
	t.Parallel()
	const (
		sessionID = "ses_claims_view_refilling"
		instance  = "9a8b7c6d5e4f3a2b9a8b7c6d5e4f3a2b"
	)
	d := registrationViewDeps(t)
	registerInstance(t, d.sessions, sessionID, instance)
	stored, _ := d.sessions.Lookup(sessionID)
	refuseRoleClaimView(t, d.registry)

	full := sessionEntryRoute(t, d, sessionID)
	if full.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /v1/registry/%s while the claims view refuses: status %d %s, want the 503 that makes this view necessary",
			sessionID, full.Code, full.Body.String())
	}

	answer := registrationViewRoute(t, d, sessionID)
	if answer.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/%s?view=registration while the claims view refuses: status %d %s, want 200",
			sessionID, answer.Code, answer.Body.String())
	}
	got := decodeRegistrationView(t, answer)
	if got.SessionID != sessionID || got.ClientInstanceID != instance ||
		got.LastSeen != stored.UpdatedAt || got.UpdatedAt != stored.UpdatedAt || got.State != session.Live {
		t.Fatalf("the registration view answered %#v, want %s live, instance %q, last seen %d",
			got, sessionID, instance, stored.UpdatedAt)
	}
}

// A session's interest record that this build cannot decode is answered 500 by the full answer,
// which reads that record for the session's topics, and a 500 reaches the daemon as a read that
// failed, on which it sends no delete: such a session could never be clean-stopped. The
// registration view reads no interest record, so it answers the registration the stop needs.
func TestSessionEntryRouteAnswersTheRegistrationViewWhileTheInterestRecordCannotBeRead(t *testing.T) {
	t.Parallel()
	const (
		sessionID = "ses_unreadable_interest_registration"
		instance  = "3c2b1a0f9e8d7c6b3c2b1a0f9e8d7c6b"
	)
	d := registrationViewDeps(t)
	registerInstance(t, d.sessions, sessionID, instance)
	stored, _ := d.sessions.Lookup(sessionID)
	interests, err := d.client.JS().KeyValue(bus.InterestBucket)
	if err != nil {
		t.Fatalf("open the interest bucket: %v", err)
	}
	if _, err := interests.Put(sessionID, []byte("not a json interest record")); err != nil {
		t.Fatalf("write %s's unreadable interest record: %v", sessionID, err)
	}

	full := sessionEntryRoute(t, d, sessionID)
	if full.Code != http.StatusInternalServerError {
		t.Fatalf("GET /v1/registry/%s over an unreadable interest record: status %d %s, want the 500 that makes this view necessary",
			sessionID, full.Code, full.Body.String())
	}

	answer := registrationViewRoute(t, d, sessionID)
	if answer.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/%s?view=registration over an unreadable interest record: status %d %s, want 200",
			sessionID, answer.Code, answer.Body.String())
	}
	if got := decodeRegistrationView(t, answer); got.ClientInstanceID != instance || got.LastSeen != stored.UpdatedAt {
		t.Fatalf("the registration view answered %#v, want instance %q last seen %d", got, instance, stored.UpdatedAt)
	}
}

// The registration view reads the session bucket itself and never this listener's cache, because
// that cache trails the bucket and the entry it still holds can carry a client instance id the
// session has since replaced (bucketSessionEntry). The caller decides a delete on that id, so a
// replaced one would have the listener keep the stop as another instance's and leave the dead
// role's claims standing. The full answer reads the cache first, as it must for a session the
// cache has not caught up with, and is asked here first to show that the two really differ.
func TestSessionEntryRouteUnderTheRegistrationViewAnswersTheBucketsInstanceNotTheCachedOne(t *testing.T) {
	t.Parallel()
	const (
		sessionID = "ses_replaced_instance"
		cached    = "1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a"
		inBucket  = "2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b"
	)
	claimant, observer := trailingListeners(t)
	registerInstance(t, observer.sessions, sessionID, cached)
	registerInstance(t, claimant.sessions, sessionID, inBucket)
	if entry, _ := observer.sessions.Lookup(sessionID); entry.ClientInstanceID != cached {
		t.Fatalf("the observer's cache holds instance %q, so it is not the stale entry this test is about", entry.ClientInstanceID)
	}

	full := sessionEntryRoute(t, observer, sessionID)
	if full.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/%s: status %d %s, want 200", sessionID, full.Code, full.Body.String())
	}
	if got := decodeSessionInfo(t, full); got.ClientInstanceID != cached {
		t.Fatalf("the full answer named instance %q, want the cached %q: the cache does not trail the bucket here, so this test proves nothing",
			got.ClientInstanceID, cached)
	}

	answer := registrationViewRoute(t, observer, sessionID)
	if answer.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/%s?view=registration: status %d %s, want 200", sessionID, answer.Code, answer.Body.String())
	}
	if got := decodeRegistrationView(t, answer); got.ClientInstanceID != inBucket {
		t.Fatalf("the registration view named instance %q, want the bucket's %q", got.ClientInstanceID, inBucket)
	}
}

// No state filter applies under the registration view: every entry the session bucket holds is
// answered 200 with the state its own record puts it in, so a caller that states no include
// still reads a session past the live window and one past the gone horizon. That is what the
// stop needs - it runs exactly when the dead process has stopped registering - and a
// registration that exists is one the caller may remove whatever state it reads. Only the
// bucket's word that it holds no record is a 404, in the words the full answer uses for it.
func TestSessionEntryRouteUnderTheRegistrationViewAnswersEveryRecordTheBucketHolds(t *testing.T) {
	t.Parallel()
	const instance = "7e6d5c4b3a291807e6d5c4b3a2918070"
	d, now := stalledSessionsRig(t)
	stoppedAt := register(t, d, "ses_stopped", session.SessionEntry{
		MachineID: "test-machine", Dir: "/test/stopped", SelfSubscribed: true, ClientInstanceID: instance,
	})

	// Past the live window and inside the gone horizon: the full answer asked without include is
	// the 404 it has always been, and the registration view answers the record.
	now.advance(90 * time.Second)
	if refused := sessionEntryRoute(t, d, "ses_stopped"); refused.Code != http.StatusNotFound {
		t.Fatalf("GET /v1/registry/ses_stopped without include: status %d %s, want the 404 this view is asked instead of",
			refused.Code, refused.Body.String())
	}
	stalled := registrationViewRoute(t, d, "ses_stopped")
	if stalled.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/ses_stopped?view=registration past the live window: status %d %s, want 200",
			stalled.Code, stalled.Body.String())
	}
	if got := decodeRegistrationView(t, stalled); got.State != session.Unresponsive ||
		got.ClientInstanceID != instance || got.LastSeen != stoppedAt {
		t.Fatalf("the registration view answered %#v, want state unresponsive, instance %q, last seen %d",
			got, instance, stoppedAt)
	}

	// Past the gone horizon the record still stands in the bucket, and this view answers it: a
	// registration no state filter would show is exactly the one a stop is owed for.
	now.advance(2 * time.Minute)
	gone := registrationViewRoute(t, d, "ses_stopped")
	if gone.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/ses_stopped?view=registration past the gone horizon: status %d %s, want 200",
			gone.Code, gone.Body.String())
	}
	if got := decodeRegistrationView(t, gone); got.State != session.Gone ||
		got.ClientInstanceID != instance || got.LastSeen != stoppedAt {
		t.Fatalf("the registration view answered %#v, want state gone, instance %q, last seen %d",
			got, instance, stoppedAt)
	}

	missing := registrationViewRoute(t, d, "ses_never_registered")
	if missing.Code != http.StatusNotFound {
		t.Fatalf("GET /v1/registry/ses_never_registered?view=registration: status %d %s, want 404",
			missing.Code, missing.Body.String())
	}
	var refusal listenerwire.NoLiveSessionRefusal
	if err := json.Unmarshal(missing.Body.Bytes(), &refusal); err != nil {
		t.Fatalf("decode the refusal %s: %v", missing.Body.String(), err)
	}
	if !strings.HasPrefix(refusal.Error, contracts.NoLiveSession+" ses_never_registered") || refusal.State != session.Gone {
		t.Fatalf("the refusal = %+v, want the full answer's own wording and state gone", refusal)
	}
}

// A view value this build does not know is refused 400 naming the selector, as
// if_not_registered_after refuses a value it cannot read (deleteSessionHandler): a caller whose
// selector was dropped in silence would be handed the full answer it asked not to have, and
// would read that answer's 503 as its own session's.
func TestSessionEntryRouteRefusesAViewValueItDoesNotKnow(t *testing.T) {
	t.Parallel()
	recorder := httptest.NewRecorder()
	sessionEntryHandler(&listenerDeps{}).ServeHTTP(recorder,
		httptest.NewRequest(http.MethodGet, "/v1/registry/ses_live?view=rows", nil))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("GET /v1/registry/ses_live?view=rows: status %d %s, want 400", recorder.Code, recorder.Body.String())
	}
	var refusal listenerwire.APIError
	if err := json.Unmarshal(recorder.Body.Bytes(), &refusal); err != nil {
		t.Fatalf("decode the refusal %s: %v", recorder.Body.String(), err)
	}
	if !strings.Contains(refusal.Error, "view") || len(refusal.Expected) != 1 || refusal.Expected[0] != "view" {
		t.Fatalf("the refusal = %+v, want it naming the view selector", refusal)
	}
}

// Every role answer names the holder's state under one field, holder_state: the 404 of a lapsed
// holder named it already, and the 200 of a live one and the publish route's 200 now name it too
// (dispatch://INFRA-392, R1, which puts the role lookup and the role publish among the answers
// that carry the state). A client then reads one field from every role answer instead of
// inferring live from the status code.
func TestRoleAnswersNameALiveHoldersState(t *testing.T) {
	t.Parallel()
	harness := newListenerDeliveryHarness(t)
	const (
		role   = "state-on-the-200"
		holder = "ses_live_holder"
	)
	claimRoleFor(t, harness.registry, harness.sessions, holder, role, nil)
	startStandIn(t, testnats.URL(t), holder)
	d := harness.publishDeps(t)

	recorder := httptest.NewRecorder()
	roleGetHandler(d, logging.New("test")).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/roles/"+role, nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET /v1/roles/%s: status %d %s, want 200", role, recorder.Code, recorder.Body.String())
	}
	var lookup struct {
		Holder      string        `json:"holder"`
		HolderState session.State `json:"holder_state"`
		LastSeen    int64         `json:"last_seen"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &lookup); err != nil {
		t.Fatalf("decode the lookup's answer %s: %v", recorder.Body.String(), err)
	}
	if lookup.Holder != holder || lookup.HolderState != session.Live || lookup.LastSeen == 0 {
		t.Fatalf("the lookup's 200 = %+v, want %s live with its last registration", lookup, holder)
	}

	published, _ := publishThrough(d, `{"topic":"`+contracts.RoleTopicPrefix+role+`","message":"take this","idempotency_key":"state-1"}`)
	if published.Code != http.StatusOK {
		t.Fatalf("publish to %s: status %d %s, want 200", role, published.Code, published.Body.String())
	}
	var answer listenerwire.PublishResponse
	if err := json.Unmarshal(published.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the publish answer %s: %v", published.Body.String(), err)
	}
	if answer.Holder != holder || answer.HolderState != session.Live {
		t.Fatalf("the publish's 200 = %+v, want holder %s and holder_state live", answer, holder)
	}
}

// envoy_sends_unresponsive_total counts what its name and its help say: one per send accepted and
// stored for a recipient past the live window. A send the bus did not take stored nothing, and a
// duplicate the stream recognised stored nothing new, so neither is a message now waiting for a
// session that stopped answering and neither is counted. The count rose for both before this
// change, so a box's operator read the share of its traffic going to stalled sessions too high.
func TestSendsToAnUnresponsiveRecipientAreCountedOnlyWhenStored(t *testing.T) {
	t.Parallel()
	d, now := stalledSessionsRig(t)
	const target = "ses_counted_recipient"
	register(t, d, target, session.SessionEntry{MachineID: "test-machine", SelfSubscribed: true})
	now.advance(90 * time.Second)
	met := metrics.New()
	d.sendsToUnresponsive = met.NewCounter("envoy_sends_unresponsive_total", "Sends accepted and stored for a recipient past the live window")
	counted := func() string {
		t.Helper()
		scrape := httptest.NewRecorder()
		met.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		for line := range strings.SplitSeq(scrape.Body.String(), "\n") {
			if value, ok := strings.CutPrefix(line, "envoy_sends_unresponsive_total "); ok {
				return value
			}
		}
		return "0"
	}
	// source dispatch makes the key name an upstream event, which is what earns the publish a
	// Nats-Msg-Id and so lets the stream recognise the repeat below as the duplicate it is
	// (contracts.DedupeKeyNamesTheUpstreamEvent). Each send is Dispatch's, from its own verified
	// principal, the one caller whose send may carry that source, the last one too, through a
	// listener whose client is stopped, so that its refusal is the bus's and not the source's.
	useDispatchPrincipal(d, rigDispatchPrincipal)
	body := fmt.Sprintf(`{"target_session":%q,"source":"dispatch","source_session":"ses_sender","message":"stored for you","idempotency_key":"counted-1"}`, target)
	send := func(through *listenerDeps) *httptest.ResponseRecorder {
		t.Helper()
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(body))
		sendHandler(through, logging.New("test")).ServeHTTP(recorder, request.WithContext(withVerifiedPrincipal(request.Context(), rigDispatchPrincipal)))
		return recorder
	}

	stored := send(d)
	var answer listenerwire.SendResponse
	if err := json.Unmarshal(stored.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the send answer %s: %v", stored.Body.String(), err)
	}
	if stored.Code != http.StatusOK || answer.RecipientState != session.Unresponsive || answer.Duplicate {
		t.Fatalf("the first send: status %d %s, want 200 stored for an unresponsive recipient", stored.Code, stored.Body.String())
	}
	if got := counted(); got != "1" {
		t.Fatalf("envoy_sends_unresponsive_total = %s after one stored send, want 1", got)
	}

	repeat := send(d)
	if err := json.Unmarshal(repeat.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the repeat's answer %s: %v", repeat.Body.String(), err)
	}
	if repeat.Code != http.StatusOK || !answer.Duplicate {
		t.Fatalf("the repeat: status %d %s, want 200 naming the duplicate the stream dropped", repeat.Code, repeat.Body.String())
	}
	if got := counted(); got != "1" {
		t.Fatalf("envoy_sends_unresponsive_total = %s after a duplicate the stream stored nothing new for, want 1", got)
	}

	closed, err := bus.Connect([]string{testnats.URL(t)}, bus.WithName("closed-sender"))
	if err != nil {
		t.Fatalf("connect the sender that will be stopped: %v", err)
	}
	closed.Close()
	unsent := send(&listenerDeps{client: closed, registry: d.registry, sessions: d.sessions, sendsToUnresponsive: d.sendsToUnresponsive, dispatchPrincipal: d.dispatchPrincipal})
	var refusal listenerwire.APIError
	if err := json.Unmarshal(unsent.Body.Bytes(), &refusal); unsent.Code == http.StatusOK || err != nil || slices.Contains(refusal.Expected, "source") {
		t.Fatalf("the send through a stopped client: status %d %s, want the bus's refusal", unsent.Code, unsent.Body.String())
	}
	if got := counted(); got != "1" {
		t.Fatalf("envoy_sends_unresponsive_total = %s after a send the bus never took, want 1", got)
	}
}

// noInterestRecordFixture is packages/contracts/fixtures/envoy-session-no-interests.json: the row
// a live session with no interest record, no role claim and no capability has in GET /v1/sessions,
// before and after the change that made that row's topics the empty list. Each row is kept as raw
// JSON, key by key, because the spec's comparison rule reads the JSON itself: the same keys, no key
// more and no key less, and the same JSON type for each key, so a null and an empty list differ.
type noInterestRecordFixture struct {
	AfterThisChange  map[string]json.RawMessage `json:"after_this_change"`
	BeforeThisChange map[string]json.RawMessage `json:"before_this_change"`
}

// readNoInterestRecordFixture reads that fixture from the contracts package, the path every other
// fixture in this file is read by.
func readNoInterestRecordFixture(t *testing.T) noInterestRecordFixture {
	t.Helper()
	raw, err := os.ReadFile("../../../contracts/fixtures/envoy-session-no-interests.json")
	if err != nil {
		t.Fatalf("read the no-interest-record fixture: %v", err)
	}
	var fixture noInterestRecordFixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("decode the no-interest-record fixture: %v", err)
	}
	if len(fixture.AfterThisChange) == 0 || len(fixture.BeforeThisChange) == 0 {
		t.Fatalf("the fixture carries no rows to compare: %+v", fixture)
	}
	return fixture
}

// rowSessionID is the session_id a row names.
func rowSessionID(t *testing.T, row map[string]json.RawMessage) string {
	t.Helper()
	var sessionID string
	if err := json.Unmarshal(row["session_id"], &sessionID); err != nil {
		t.Fatalf("read a row's session_id: %v", err)
	}
	return sessionID
}

// seedNoInterestRecordSession registers the session the fixture's after row describes, and writes
// no interest record for it: a session with no record is the state under test, so the entry is
// written here rather than through setupSessionsTest's live list, which would give it that
// helper's own machine id and directory instead of the fixture's. Every field of the entry is
// seeded from the row, but not its state: the listener judges it when it answers, from the
// registration time Put stamps (session.StateOf), so a session written here is live.
func seedNoInterestRecordSession(t *testing.T, sessions *session.SessionRegistry, row map[string]json.RawMessage) string {
	t.Helper()
	var listed session.ListEntry
	raw, err := json.Marshal(row)
	if err != nil {
		t.Fatalf("re-encode the fixture row: %v", err)
	}
	if err := json.Unmarshal(raw, &listed); err != nil {
		t.Fatalf("read the fixture row's session entry fields: %v", err)
	}
	if err := sessions.Put(listed.SessionID, listed.SessionEntry); err != nil {
		t.Fatalf("register %s: %v", listed.SessionID, err)
	}
	return listed.SessionID
}

// noInterestRecordClockKeys are the two values the listener takes from the clock, so the fixture
// cannot state them: they are checked as integers equal to each other, never against the row.
var noInterestRecordClockKeys = map[string]bool{"updated_at": true, "last_seen": true}

// sameNoInterestRecordRowValues holds got to want key by key: the same keys, no key more and no
// key less, and for each key outside skip the same JSON bytes, so a null and an empty list are
// different answers. A skipped key must still be present on both sides; its value is the
// caller's to check. gotName and wantName name the two sides in every failure it reports.
func sameNoInterestRecordRowValues(t *testing.T, gotName, wantName string, got, want map[string]json.RawMessage, skip map[string]bool) {
	t.Helper()
	for key := range got {
		if _, ok := want[key]; !ok {
			t.Errorf("%s carries %q = %s, which %s does not state", gotName, key, got[key], wantName)
		}
	}
	for key, wantValue := range want {
		gotValue, ok := got[key]
		if !ok {
			t.Errorf("%s carries no %q; %s states %s", gotName, key, wantName, wantValue)
			continue
		}
		if skip[key] {
			continue
		}
		if gotCompact, wantCompact := compactNoInterestRecordJSON(t, gotValue), compactNoInterestRecordJSON(t, wantValue); gotCompact != wantCompact {
			t.Errorf("%s: %q = %s, want %s", gotName, key, gotCompact, wantCompact)
		}
	}
}

// compareNoInterestRecordRow holds got, the listener's row decoded key by key, to want, the
// fixture's row, by sameNoInterestRecordRowValues; the two clock keys are only required to be
// integers equal to each other.
func compareNoInterestRecordRow(t *testing.T, what string, got, want map[string]json.RawMessage) {
	t.Helper()
	sameNoInterestRecordRowValues(t, what+": the answer", "the fixture row", got, want, noInterestRecordClockKeys)
	var updatedAt, lastSeen int64
	if err := json.Unmarshal(got["updated_at"], &updatedAt); err != nil {
		t.Errorf("%s: updated_at = %s, want an integer: %v", what, got["updated_at"], err)
	}
	if err := json.Unmarshal(got["last_seen"], &lastSeen); err != nil {
		t.Errorf("%s: last_seen = %s, want an integer: %v", what, got["last_seen"], err)
	}
	if updatedAt != lastSeen {
		t.Errorf("%s: updated_at = %d and last_seen = %d, want the one moment the session was registered",
			what, updatedAt, lastSeen)
	}
}

// compactNoInterestRecordJSON is one value's bytes with its formatting removed, so two values are
// compared as JSON and not as whitespace.
func compactNoInterestRecordJSON(t *testing.T, value json.RawMessage) string {
	t.Helper()
	var buffer bytes.Buffer
	if err := json.Compact(&buffer, value); err != nil {
		t.Fatalf("compact %s: %v", value, err)
	}
	return buffer.String()
}

// A session that registered and subscribed to nothing has no interest record, and its row in GET
// /v1/sessions carries topics as the empty list, never null: a client that reads the row's topics
// as a list iterates it without a null check. The row is read key by key, never into a
// listenerwire.SessionInfo, which would drop a key listenerwire.SessionInfo does not name, so the
// row could not be held to the fixture's keys.
func TestSessionsListRowForASessionWithNoInterestRecordMatchesTheFixture(t *testing.T) {
	t.Parallel()
	fixture := readNoInterestRecordFixture(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	sessionID := seedNoInterestRecordSession(t, sessions, fixture.AfterThisChange)

	list := httptest.NewRecorder()
	sessionsHandler(registry, sessions, nil).ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/v1/sessions", nil))
	if list.Code != http.StatusOK {
		t.Fatalf("GET /v1/sessions: status %d %s, want 200", list.Code, list.Body.String())
	}
	var rows []map[string]json.RawMessage
	if err := json.Unmarshal(list.Body.Bytes(), &rows); err != nil {
		t.Fatalf("decode the session list: %v; body = %s", err, list.Body.String())
	}
	var row map[string]json.RawMessage
	for _, candidate := range rows {
		if rowSessionID(t, candidate) == sessionID {
			row = candidate
		}
	}
	if row == nil {
		t.Fatalf("the list carries no row for %s; body = %s", sessionID, list.Body.String())
	}
	compareNoInterestRecordRow(t, "GET /v1/sessions", row, fixture.AfterThisChange)
}

// The per-session route and the list answer one shape built one way, so a caller holding a session
// id reads the same row for a session with no interest record, its topics the empty list included.
func TestSessionEntryRouteForASessionWithNoInterestRecordMatchesTheFixture(t *testing.T) {
	t.Parallel()
	fixture := readNoInterestRecordFixture(t)
	registry, sessions := setupSessionsTest(t, nil, nil)
	sessionID := seedNoInterestRecordSession(t, sessions, fixture.AfterThisChange)

	answer := sessionEntryRoute(t, &listenerDeps{registry: registry, sessions: sessions}, sessionID)
	if answer.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/%s: status %d %s, want 200", sessionID, answer.Code, answer.Body.String())
	}
	var row map[string]json.RawMessage
	if err := json.Unmarshal(answer.Body.Bytes(), &row); err != nil {
		t.Fatalf("GET /v1/registry/%s: decode the answer as a JSON object: %v; body = %s",
			sessionID, err, answer.Body.String())
	}
	compareNoInterestRecordRow(t, "GET /v1/registry/"+sessionID, row, fixture.AfterThisChange)
}

// The fixture states a whole row, so it can only stay whole while it names every key
// listenerwire.SessionInfo always writes, and while the keys a fixture row may lack are the ones
// listenerwire.SessionInfo leaves out when they are empty. The fixture's session sits in no tmux
// pane, and its registration named no plugin, no plugin build and no client instance, so its row
// lacks exactly those keys. The keys are read from listenerwire.SessionInfo's own fields and json
// tags, never from a value of it: a field added to listenerwire.SessionInfo later fails this test,
// omitempty or not, as does a field that gains or loses omitempty, so neither the fixture nor the
// list of keys a fixture row may lack can fall behind the struct unnoticed. A value with every
// field set cannot hold that, since a field added after the value was written is left empty in it,
// and an omitempty one is then absent from its keys.
func TestSessionInfoKeysForASessionWithNoInterestRecordAreTheFixtureRowsKeys(t *testing.T) {
	t.Parallel()
	fixture := readNoInterestRecordFixture(t)
	alwaysWritten, leftOutWhenEmpty := map[string]bool{}, map[string]bool{}
	infoType := reflect.TypeOf(listenerwire.SessionInfo{})
	for i := range infoType.NumField() {
		field := infoType.Field(i)
		tag := field.Tag.Get("json")
		if !field.IsExported() || tag == "-" {
			continue
		}
		// An exported field with no name in its tag is written under its Go name, as encoding/json
		// writes it, so a field added without a tag is still a key this test sees.
		name, options, _ := strings.Cut(tag, ",")
		if name == "" {
			name = field.Name
		}
		if slices.Contains(strings.Split(options, ","), "omitempty") {
			leftOutWhenEmpty[name] = true
		} else {
			alwaysWritten[name] = true
		}
	}
	for key := range alwaysWritten {
		if _, ok := fixture.AfterThisChange[key]; !ok {
			t.Errorf("listenerwire.SessionInfo always writes %q, which the fixture row does not state; capture the fixture again", key)
		}
	}
	for key := range fixture.AfterThisChange {
		if !alwaysWritten[key] {
			t.Errorf("the fixture row states %q, which listenerwire.SessionInfo does not always write", key)
		}
	}
	mayLack := map[string]bool{"tmux_place": true, "plugin": true, "plugin_version": true, "client_instance_id": true}
	for key := range leftOutWhenEmpty {
		if !mayLack[key] {
			t.Errorf("listenerwire.SessionInfo leaves %q out when it is empty, which is not a key a fixture row may lack; capture the fixture again or name it here", key)
		}
	}
	for key := range mayLack {
		if !leftOutWhenEmpty[key] {
			t.Errorf("a fixture row may lack %q, which listenerwire.SessionInfo does not leave out when it is empty", key)
		}
	}
}

// The fixture's before row is what the listener used to write for this session. The after row is
// pinned to the listener itself by the two route tests above; no Go test pins the before row to a
// listener, so this test holds it to the after row's values and to the one difference, topics,
// which was null and is now the empty list.
func TestFixtureBeforeRowForASessionWithNoInterestRecordDiffersOnlyInTopics(t *testing.T) {
	t.Parallel()
	fixture := readNoInterestRecordFixture(t)
	before, after := fixture.BeforeThisChange, fixture.AfterThisChange
	sameNoInterestRecordRowValues(t, "the before row", "the after row", before, after, map[string]bool{"topics": true})
	if got := compactNoInterestRecordJSON(t, before["topics"]); got != "null" {
		t.Errorf("the before row's topics = %s, want null, the value the listener used to write", got)
	}
	if got := compactNoInterestRecordJSON(t, after["topics"]); got != "[]" {
		t.Errorf("the after row's topics = %s, want [], the value the listener writes now", got)
	}
}
