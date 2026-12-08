package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/legionagents"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/listenerwire"
)

const (
	// handoffAgent is the stopped implementer the hand-off tests address, under the Legion project
	// token infra (legionEntry).
	handoffAgent     = "ses-impl"
	handoffRoleToken = "legion-infra-infra-204-architect"
	handoffArchitect = "ses-arch"
)

// handoffRig is one listener's hand-off over its own connection, with the /v1 routes that write
// the registry and the project's answering record beside it, and the log both write (logs).
type handoffRig struct {
	*legionListener
	client   *bus.Client
	sessions *session.SessionRegistry
	agents   *legionagents.Store
	handoff  *legionHandoff
	logs     *lockedBuffer
}

// newHandoffRig builds a handoffRig. liveWindow is how long a registration counts as live, so a
// test can put a session that is unresponsive but not gone. Its interest and session registries
// and its Legion agent registry store take the time left to the shared give-up (untilGiveUp), and
// so do the JetStream requests and the start's hang guard of its bus client (answeredRequests,
// startGuardAtGiveUp), which keeps its own clock.
func newHandoffRig(t *testing.T, liveWindow time.Duration) *handoffRig {
	t.Helper()
	client, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t))
	if err != nil {
		t.Fatalf("connect the bus: %v", err)
	}
	t.Cleanup(client.Close)
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1), store.WithRequestWait(untilGiveUp(t)))
	if err != nil {
		t.Fatalf("open the interest registry: %v", err)
	}
	options := []session.SessionRegistryOption{session.WithSessionReplicas(1), session.WithSessionRequestWait(untilGiveUp(t))}
	if liveWindow > 0 {
		options = append(options, session.WithSessionLiveWindow(liveWindow), session.WithSessionGoneHorizon(time.Hour))
	}
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, options...)
	if err != nil {
		t.Fatalf("open the session registry: %v", err)
	}
	if err := sessions.WaitForCacheReady(testwait.Context(t)); err != nil {
		t.Fatalf("warm the session cache: %v", err)
	}
	agents, err := legionagents.Open(t.Context(), client.Conn, legionagents.WithReplicas(1), legionagents.WithOpenWait(untilGiveUp(t)), legionagents.WithReadWait(untilGiveUp(t)))
	if err != nil {
		t.Fatalf("open the legion agent registry: %v", err)
	}
	logs := &lockedBuffer{}
	logger := logging.NewWithWriter("handoff-test", logs)
	wrapped := newLegionAgentRegistry(agents)
	handoff := &legionHandoff{client: client, registry: registry, sessions: sessions, agents: wrapped, logger: logger}
	deps := &listenerDeps{client: client, registry: registry, sessions: sessions, legionAgents: wrapped, handoff: handoff}
	mux := http.NewServeMux()
	registerV1Routes(mux, deps, "handoff-test", logger)
	return &handoffRig{
		legionListener: &legionListener{deps: deps, mux: mux},
		client:         client, sessions: sessions, agents: agents, handoff: handoff, logs: logs,
	}
}

// register records a Legion agent of the project infra through the registry's route.
func (r *handoffRig) register(t *testing.T, sessionID, issue, role, started string) {
	t.Helper()
	r.want(t, http.StatusOK, http.MethodPut, "/v1/legion/agents/sessions/"+sessionID, legionEntry(sessionID, issue, role, started))
}

// beat writes the project infra's answering record through its route, as the daemon writes it.
func (r *handoffRig) beat(t *testing.T, answering bool, at time.Time) {
	t.Helper()
	r.want(t, http.StatusOK, http.MethodPut, "/v1/legion/projects/infra",
		fmt.Sprintf(`{"answering":%t,"updated_at":%q}`, answering, at.UTC().Format("2006-01-02T15:04:05.000Z07:00")))
}

// envelopeFor is the envelope a send or a publish would have carried to target.
func envelopeFor(topic, dedupeKey, source string) contracts.Envelope {
	return contracts.Envelope{
		EventID: dedupeKey, Source: source, SourceEventID: dedupeKey, Topic: topic,
		DedupeKey: dedupeKey, IssuedAt: time.Now().UnixMilli(),
		PayloadSummary: "can you answer this?", TraceID: dedupeKey,
	}
}

// handoffs is how many hand-offs the stream holds for sessionID, and the last one's bytes.
func handoffs(t *testing.T, client *bus.Client, sessionID string) (uint64, []byte) {
	t.Helper()
	subject := listenerwire.LegionHandoffSubject("infra", sessionID)
	info, err := client.JS().StreamInfo(bus.Stream, &nats.StreamInfoRequest{SubjectsFilter: subject})
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	count := info.State.Subjects[subject]
	if count == 0 {
		return 0, nil
	}
	last, err := client.JS().GetLastMsg(bus.Stream, subject)
	if err != nil {
		t.Fatalf("read the last hand-off on %s: %v", subject, err)
	}
	return count, last.Data
}

// wireHandoff is a hand-off as LegionAgentHandoffSchema (packages/contracts/src/legion-handoff.ts)
// reads it: exactly these five fields.
type wireHandoff struct {
	OriginalTopic string          `json:"original_topic"`
	TargetSession string          `json:"target_session"`
	RoleToken     string          `json:"role_token"`
	Project       string          `json:"project"`
	Envelope      json.RawMessage `json:"envelope"`
}

// decodeHandoff reads data strictly as a hand-off whose envelope is a valid wire envelope.
func decodeHandoff(t *testing.T, data []byte) wireHandoff {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var handoff wireHandoff
	if err := decoder.Decode(&handoff); err != nil {
		t.Fatalf("decode hand-off %s: %v", data, err)
	}
	if err := contracts.ValidateWire(handoff.Envelope); err != nil {
		t.Fatalf("the hand-off's envelope is not a wire envelope: %v\n%s", err, handoff.Envelope)
	}
	return handoff
}

// The project route stores the answering record and answers it; a path that is not a Legion
// project token, a body without answering or with an updated_at that is not RFC 3339 UTC, a body
// that is not JSON and a method other than PUT are refused and write nothing.
func TestLegionProjectRouteStoresTheAnsweringRecord(t *testing.T) {
	t.Parallel()
	rig := newHandoffRig(t, 0)
	body := rig.want(t, http.StatusOK, http.MethodPut, "/v1/legion/projects/infra",
		`{"answering":true,"updated_at":"2026-10-26T04:00:00Z"}`)
	if strings.TrimSpace(body) != `{"answering":true,"updated_at":"2026-10-26T04:00:00Z"}` {
		t.Fatalf("the route answered %s, want the record as stored", body)
	}
	record, found, err := rig.agents.Project(context.Background(), "infra")
	if err != nil || !found || !record.Answering || record.UpdatedAt != "2026-10-26T04:00:00Z" {
		t.Fatalf("the bucket holds %#v, %t, %v; want the record the route stored", record, found, err)
	}
	for _, tc := range []struct {
		name, method, target, body string
		status                     int
	}{
		{"an upper-case project", http.MethodPut, "/v1/legion/projects/Infra", `{"answering":true,"updated_at":"2026-10-26T04:00:00Z"}`, http.StatusBadRequest},
		{"no project", http.MethodPut, "/v1/legion/projects/", `{"answering":true,"updated_at":"2026-10-26T04:00:00Z"}`, http.StatusBadRequest},
		{"no answering", http.MethodPut, "/v1/legion/projects/infra", `{"updated_at":"2026-10-26T04:00:00Z"}`, http.StatusBadRequest},
		{"a local time", http.MethodPut, "/v1/legion/projects/infra", `{"answering":true,"updated_at":"2026-10-26T04:00:00+01:00"}`, http.StatusBadRequest},
		{"no json", http.MethodPut, "/v1/legion/projects/infra", `nope`, http.StatusBadRequest},
		{"a GET", http.MethodGet, "/v1/legion/projects/infra", ``, http.StatusMethodNotAllowed},
	} {
		rig.want(t, tc.status, tc.method, tc.target, tc.body)
	}
	after, _, err := rig.agents.Project(context.Background(), "infra")
	if err != nil || after != record {
		t.Fatalf("the refusals left %#v, %v; want the first record untouched", after, err)
	}
}

// A send to a stopped Legion agent whose project last said it answers, and a role publish with no
// live holder, are handed to that project's daemon on the retained subject, carrying the envelope
// whole. Two hand-offs of one envelope - the copies two listeners' durables make, and a send
// repeated under one idempotency key - collapse on their MsgId, so the stream stores one, and the
// second is answered duplicate.
func TestHandOffToLegionHandsAStoppedAgentToItsDaemon(t *testing.T) {
	t.Parallel()
	rig := newHandoffRig(t, 0)
	rig.register(t, handoffAgent, "INFRA-204", "implementer", "2026-10-26T03:00:00Z")
	rig.register(t, handoffArchitect, "INFRA-204", "architect", "2026-10-26T03:00:00Z")
	rig.beat(t, true, time.Now())

	item := envelopeFor(contracts.LegacyAgentSubject(handoffAgent), "agent."+handoffAgent+".k1", "agent")
	handed, err := rig.handoff.handOffToLegion(context.Background(), legionHandoffTarget{envelope: item, session: handoffAgent})
	if err != nil || handed == nil {
		t.Fatalf("a send to a stopped registered agent = %v, %v; want it handed off", handed, err)
	}
	if handed.TargetSession != handoffAgent || handed.Project != "infra" || handed.RoleToken != "legion-infra-infra-204-implementer" {
		t.Fatalf("handed off %#v, want the agent's own session, project and role token", *handed)
	}
	count, data := handoffs(t, rig.client, handoffAgent)
	if count != 1 {
		t.Fatalf("the stream holds %d hand-offs for %s, want 1", count, handoffAgent)
	}
	wire := decodeHandoff(t, data)
	if wire.OriginalTopic != item.Topic || wire.TargetSession != handoffAgent || wire.Project != "infra" {
		t.Fatalf("the stored hand-off is %#v, want the message's topic and the agent's session", wire)
	}
	if handed.ack.Duplicate {
		t.Fatal("the first hand-off of an envelope answered duplicate; the stream held nothing")
	}
	// The same envelope handed off again - another listener's durable, a repeated send - is one
	// stored message, because every listener derives the MsgId from the envelope's dedupe key, and
	// the repeat answers that the stream already held it.
	again, err := rig.handoff.handOffToLegion(context.Background(), legionHandoffTarget{envelope: item, session: handoffAgent})
	if err != nil || again == nil {
		t.Fatalf("the second hand-off of one envelope = %v, %v; want it handed off", again, err)
	}
	if !again.ack.Duplicate {
		t.Fatalf("the second hand-off of one envelope answered %+v, want duplicate: the stream already held it", *again)
	}
	if count, _ := handoffs(t, rig.client, handoffAgent); count != 1 {
		t.Fatalf("the stream holds %d copies of one hand-off, want 1", count)
	}

	// A role publish with no live holder resolves to the role token's newest session.
	role := envelopeFor(contracts.RoleTopicPrefix+handoffRoleToken, "publish.k2", "agent")
	handedRole, err := rig.handoff.handOffToLegion(context.Background(), legionHandoffTarget{envelope: role, roleToken: handoffRoleToken})
	if err != nil || handedRole == nil || handedRole.TargetSession != handoffArchitect || handedRole.ack.Duplicate {
		t.Fatalf("a role publish with no live holder = %v, %v; want it handed to %s, not a duplicate", handedRole, err, handoffArchitect)
	}
	if count, _ := handoffs(t, rig.client, handoffArchitect); count != 1 {
		t.Fatalf("the stream holds %d hand-offs for the architect, want 1", count)
	}
}

// A send repeated under one idempotency key to a stopped Legion agent, and a role publish repeated
// under one key to a finished Legion role, are each one hand-off on the stream, and the repeat is
// answered 200 with duplicate set, from the hand-off the stream holds (answerHandedOff), as a
// repeat of a message the stream stored for a session is answered from its stored copy
// (TestSendHandler_ReportsAJetStreamDuplicate). The send is Dispatch's, from its own verified
// principal, and names no Envoy-Reads header: the hand-off it repeats names no session, so it is
// whole only to its own request, and the repeat is answered the envelope it minted
// (requestSender.answer). The role publish is the same session's both times, so its repeat is
// answered the first hand-off's envelope
// (TestARepeatOfAHandOffIsAnsweredWithTheHandOffTheStreamHolds holds each answer to its rule). The
// controls are the first of each and a send under another key, which are hand-offs of their own
// and answer no duplicate.
func TestARepeatedHandOffIsAnsweredDuplicate(t *testing.T) {
	t.Parallel()
	rig := newHandoffRig(t, 0)
	useDispatchPrincipal(rig.deps, rigDispatchPrincipal)
	rig.register(t, handoffAgent, "INFRA-204", "implementer", "2026-10-26T03:00:00Z")
	rig.beat(t, true, time.Now())
	send := func(key string) listenerwire.SendResponse {
		t.Helper()
		request := httptest.NewRequest(http.MethodPost, "/v1/messages/send",
			strings.NewReader(fmt.Sprintf(`{"target_session":%q,"source":"dispatch","message":"can you answer this?","idempotency_key":%q}`, handoffAgent, key)))
		recorder := httptest.NewRecorder()
		rig.mux.ServeHTTP(recorder, request.WithContext(withVerifiedPrincipal(request.Context(), rigDispatchPrincipal)))
		var answer listenerwire.SendResponse
		if recorder.Code != http.StatusOK || json.Unmarshal(recorder.Body.Bytes(), &answer) != nil || answer.Recipient != handoffAgent {
			t.Fatalf("a send to the stopped agent %s under %s = %d %s, want 200 handed off to it", handoffAgent, key, recorder.Code, recorder.Body.String())
		}
		return answer
	}
	if first := send("message-1:steer"); first.Duplicate {
		t.Fatalf("the first send under its key answered %+v, want no duplicate: the stream held nothing", first)
	}
	repeat := send("message-1:steer")
	if !repeat.Duplicate || repeat.EventID == "" {
		t.Fatalf("the repeat under one idempotency key answered %+v, want duplicate, naming the envelope it minted", repeat)
	}
	if count, _ := handoffs(t, rig.client, handoffAgent); count != 1 {
		t.Fatalf("the stream holds %d hand-offs for %s after a send and its repeat, want 1", count, handoffAgent)
	}
	if other := send("message-2:steer"); other.Duplicate {
		t.Fatalf("a send under another key answered %+v, want no duplicate", other)
	}

	d, client := answeredKeptRoleDeps(t)
	withFinishedHandoff(t, d)
	publish := func() listenerwire.PublishResponse {
		t.Helper()
		recorder, _ := publishThrough(d, `{"topic":"`+contracts.RoleTopicPrefix+finishedLegionRole+
			`","source":"agent","source_session":"ses-architect","message":"what did the review find?","idempotency_key":"ask-1"}`)
		var answer listenerwire.PublishResponse
		if recorder.Code != http.StatusOK || json.Unmarshal(recorder.Body.Bytes(), &answer) != nil || answer.Recipient != finishedRoleSession {
			t.Fatalf("a publish to the finished role %s = %d %s, want 200 handed off to %s",
				finishedLegionRole, recorder.Code, recorder.Body.String(), finishedRoleSession)
		}
		return answer
	}
	if first := publish(); first.Duplicate {
		t.Fatalf("the first publish under its key answered %+v, want no duplicate: the stream held nothing", first)
	}
	if again := publish(); !again.Duplicate || again.EventID == "" {
		t.Fatalf("the publish repeated under one key answered %+v, want duplicate, naming the first hand-off's envelope", again)
	}
	if count, _ := handoffs(t, client, finishedRoleSession); count != 1 {
		t.Fatalf("the stream holds %d hand-offs for %s after a publish and its repeat, want 1", count, finishedRoleSession)
	}
}

// handedRepeatAnswer is the 200 of a send or a role publish that was handed off: the envelope it
// answers, the stopped agent it was handed to, whether that envelope is another request's copy,
// and the answer as it was written.
type handedRepeatAnswer struct {
	contracts.Envelope
	Recipient string `json:"recipient"`
	Duplicate bool   `json:"duplicate"`
	raw       string
}

// A repeat of a message handed off to a stopped Legion agent's daemon is answered with the
// hand-off the stream holds, read back on the hand-off's own subject at the sequence its duplicate
// verdict named (answerHandedOff), as a repeat of a message the stream stored for a session is
// answered with its stored copy (publishHeld). On the send route, and on a role publish to a
// finished Legion role, under one key:
//
//   - case: the sender's own repeat is answered the first hand-off's envelope whole - its
//     event_id, issued_at, trace_id and sender stamp, where the repeat minted new ones - with
//     duplicate;
//   - case: another session's repeat that reads the key-taken answer (listenerwire.ReadsKeyTaken)
//     learns only that the key is taken: the first hand-off's event_id and times, with duplicate,
//     and none of the first sender's words or name;
//   - control: another session's repeat that does not read it is answered the envelope it
//     minted, with duplicate, which an answer of every repeat's own envelope gives too;
//   - control: the first hand-off answers no duplicate, and the stream holds that one hand-off
//     after all four requests.
func TestARepeatOfAHandOffIsAnsweredWithTheHandOffTheStreamHolds(t *testing.T) {
	t.Parallel()
	const asker, bystander = "ses-asker", "ses-bystander"
	const asked, otherAsked = "can you answer this?", "and what about mine?"
	answerOf := func(t *testing.T, what string, recorder *httptest.ResponseRecorder, recipient string) handedRepeatAnswer {
		t.Helper()
		read := handedRepeatAnswer{raw: strings.TrimSpace(recorder.Body.String())}
		if recorder.Code != http.StatusOK || json.Unmarshal(recorder.Body.Bytes(), &read) != nil || read.Recipient != recipient {
			t.Fatalf("%s = %d %s, want 200 handed off to %s", what, recorder.Code, read.raw, recipient)
		}
		return read
	}
	requireRepeatsAnswered := func(t *testing.T, ask func(sender, message string, keyTaken bool) handedRepeatAnswer, stored func() uint64) {
		t.Helper()
		first := ask(asker, asked, false)
		if first.Duplicate {
			t.Fatalf("control: the first hand-off answered %s, want no duplicate: the stream held nothing", first.raw)
		}
		whole, _ := json.Marshal(first.Envelope)
		own := ask(asker, asked, false)
		if repeated, _ := json.Marshal(own.Envelope); !own.Duplicate || !bytes.Equal(repeated, whole) {
			t.Errorf("case: the sender's own repeat answered %s, want its first hand-off whole, %s, with duplicate", own.raw, whole)
		}
		taken := ask(bystander, otherAsked, true)
		if !taken.Duplicate || taken.EventID != first.EventID || taken.IssuedAt != first.IssuedAt || taken.DedupeKey != first.DedupeKey ||
			taken.Source != "" || taken.SourceSession != "" || taken.SourceEventID != "" || taken.TraceID != "" ||
			taken.PayloadSummary != "" || taken.Sender != nil || strings.Contains(taken.raw, asker) || strings.Contains(taken.raw, asked) {
			t.Errorf("case: another session's repeat that reads the key-taken answer answered %s, want only that the key is taken: event %s, with duplicate, naming nothing of %s's",
				taken.raw, first.EventID, asker)
		}
		minted := ask(bystander, otherAsked, false)
		if !minted.Duplicate || minted.EventID == first.EventID || minted.SourceSession != bystander || minted.PayloadSummary != otherAsked {
			t.Errorf("control: another session's repeat that does not read the key-taken answer answered %s, want the envelope it minted, with duplicate", minted.raw)
		}
		if count := stored(); count != 1 {
			t.Errorf("control: the stream holds %d hand-offs after a hand-off and its three repeats, want 1", count)
		}
	}

	t.Run("send", func(t *testing.T) {
		rig := newHandoffRig(t, 0)
		rig.register(t, handoffAgent, "INFRA-204", "implementer", "2026-10-26T03:00:00Z")
		rig.beat(t, true, time.Now())
		requireRepeatsAnswered(t, func(sender, message string, keyTaken bool) handedRepeatAnswer {
			t.Helper()
			request := httptest.NewRequest(http.MethodPost, "/v1/messages/send", strings.NewReader(fmt.Sprintf(
				`{"target_session":%q,"source":"agent","source_session":%q,"message":%q,"idempotency_key":"ask-1:steer"}`, handoffAgent, sender, message)))
			if keyTaken {
				readingKeyTaken(request)
			}
			recorder := httptest.NewRecorder()
			rig.mux.ServeHTTP(recorder, request)
			return answerOf(t, "a send from "+sender+" to the stopped agent "+handoffAgent, recorder, handoffAgent)
		}, func() uint64 {
			count, _ := handoffs(t, rig.client, handoffAgent)
			return count
		})
	})
	t.Run("role publish", func(t *testing.T) {
		d, client := answeredKeptRoleDeps(t)
		withFinishedHandoff(t, d)
		requireRepeatsAnswered(t, func(sender, message string, keyTaken bool) handedRepeatAnswer {
			t.Helper()
			request := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(fmt.Sprintf(
				`{"topic":%q,"source":"agent","source_session":%q,"message":%q,"idempotency_key":"ask-1"}`, contracts.RoleTopicPrefix+finishedLegionRole, sender, message)))
			request.Header.Set("Content-Type", "application/json")
			if keyTaken {
				readingKeyTaken(request)
			}
			recorder := httptest.NewRecorder()
			publishHandler(d, logging.New("test")).ServeHTTP(recorder, request)
			return answerOf(t, "a publish from "+sender+" to the finished role "+finishedLegionRole, recorder, finishedRoleSession)
		}, func() uint64 {
			count, _ := handoffs(t, client, finishedRoleSession)
			return count
		})
	})
}

// Spec v21, section 2.12: the hand-off keys on the project's last stated answering flag, never on
// its freshness. A daemon that stated answering: true and then stopped - its record minutes or
// hours old, and one dated ahead of this listener's clock - still has its agents' messages handed
// to it. A project that stated answering: false, and one that stated nothing at all, keep the
// refusal they had before hand-off.
func TestHandOffToLegionKeysOnTheLastStatedAnsweringFlag(t *testing.T) {
	t.Parallel()
	rig := newHandoffRig(t, 0)
	rig.register(t, handoffAgent, "INFRA-204", "implementer", "2026-10-26T03:00:00Z")

	hand := func(key string) *legionHandedOff {
		t.Helper()
		item := envelopeFor(contracts.LegacyAgentSubject(handoffAgent), "agent."+handoffAgent+"."+key, "agent")
		handed, err := rig.handoff.handOffToLegion(context.Background(), legionHandoffTarget{envelope: item, session: handoffAgent})
		if err != nil {
			t.Fatalf("hand off %s: %v", key, err)
		}
		return handed
	}

	// No record at all: today's refusal.
	if handed := hand("none"); handed != nil {
		t.Fatalf("a project that stated nothing handed off %#v, want the refusal it had before", *handed)
	}
	// answering: false: today's refusal, however fresh the record.
	rig.beat(t, false, time.Now())
	if handed := hand("false"); handed != nil {
		t.Fatalf("a project that stated answering: false handed off %#v, want today's 404", *handed)
	}
	// answering: true, stated a day ago by a daemon that has since stopped: handed off.
	rig.beat(t, true, time.Now().Add(-24*time.Hour))
	if handed := hand("stale"); handed == nil {
		t.Fatal("a stopped daemon that last stated answering: true did not get the hand-off; 2.12 drops the freshness rule")
	}
	// A record dated ahead of this listener's clock is the same statement.
	rig.beat(t, true, time.Now().Add(time.Hour))
	if handed := hand("ahead"); handed == nil {
		t.Fatal("a record dated ahead did not get the hand-off; only the flag counts")
	}
	// And back to false: the refusal returns at once.
	rig.beat(t, false, time.Now())
	if handed := hand("falseagain"); handed != nil {
		t.Fatalf("a project that stated answering: false again handed off %#v", *handed)
	}
}

// What the hand-off never takes, with the project answering and the agent registered throughout:
// a session the registry does not name, a role token that is no Legion workflow role's, a role
// token the registry holds no entry for - the role's first worker is coming and the message is
// kept for it (INFRA-514) - a source of envoy (the broker's wake sends and the listener's own
// exceptions), a body that carried "handoff": false (every publish the daemon makes), a session
// this listener holds live, and a session past the live window that is not gone - it keeps its
// claims and its stored messages and may answer in a moment, so the message stays the agent's -
// and a registry record that does not decode, which leaves one WARN line naming the session or the
// role token the read was for: a role-marked send's topic is its target session's agent subject,
// which names no role. A role token with an entry is handed off
// (TestHandOffToLegionHandsAStoppedAgentToItsDaemon), and so is one whose newest entry is an agent
// the daemon released when its pod was idle (TestReleasedRolesPublishIsHandedToItsDaemonAndRaisesNoWake).
func TestHandOffToLegionLeavesTheseAsTheyWere(t *testing.T) {
	t.Parallel()
	rig := newHandoffRig(t, time.Nanosecond)
	rig.register(t, handoffAgent, "INFRA-204", "implementer", "2026-10-26T03:00:00Z")
	rig.beat(t, true, time.Now())
	item := func(key string) contracts.Envelope {
		return envelopeFor(contracts.LegacyAgentSubject(handoffAgent), "agent."+handoffAgent+"."+key, "agent")
	}

	for _, tc := range []struct {
		name   string
		target legionHandoffTarget
	}{
		{"a session the registry does not name", legionHandoffTarget{envelope: item("a"), session: "ses-unknown"}},
		{"a session id the registry would not hold", legionHandoffTarget{envelope: item("b"), session: "ses bad/id"}},
		{"a role token that is no Legion role's", legionHandoffTarget{envelope: item("c"), roleToken: "reviewer"}},
		{"a role token no session holds", legionHandoffTarget{envelope: item("d"), roleToken: "legion-infra-infra-999-merger"}},
		{"a source of envoy", legionHandoffTarget{envelope: envelopeFor(contracts.LegacyAgentSubject(handoffAgent), "agent."+handoffAgent+".e", "envoy"), session: handoffAgent}},
		{"a body that opted out", legionHandoffTarget{envelope: item("f"), session: handoffAgent, optedOut: true}},
	} {
		handed, err := rig.handoff.handOffToLegion(context.Background(), tc.target)
		if err != nil || handed != nil {
			t.Errorf("%s = %v, %v; want it answered as before, with nothing handed off", tc.name, handed, err)
		}
	}

	// A session this listener holds a registration for, past the live window but inside the gone
	// horizon: unresponsive, not stopped. The registry's own `live` is false for it, and the
	// hand-off still refuses, because the agent keeps its claims and its stored messages.
	if err := rig.sessions.Put(handoffAgent, session.SessionEntry{
		SelfSubscribed: true, MachineID: "handoff-test", Title: "Legion implementer · INFRA-204",
	}); err != nil {
		t.Fatalf("register %s: %v", handoffAgent, err)
	}
	if _, state := rig.sessions.Lookup(handoffAgent); state != session.Unresponsive {
		t.Fatalf("the session reads %s, want unresponsive: the case below would prove nothing", state)
	}
	handed, err := rig.handoff.handOffToLegion(context.Background(), legionHandoffTarget{envelope: item("g"), session: handoffAgent})
	if err != nil || handed != nil {
		t.Fatalf("an unresponsive session that is not gone = %v, %v; want it answered as before", handed, err)
	}

	kv, err := rig.client.JS().KeyValue(bus.LegionAgentBucket)
	if err != nil {
		t.Fatalf("open the bucket: %v", err)
	}
	const unreadableSession, unreadableRole = "ses-unreadable", "legion-infra-infra-777-tester"
	for _, key := range []string{"session." + unreadableSession, "role." + unreadableRole + "." + unreadableSession} {
		if _, err := kv.Put(key, []byte(unreadableLegionRecord)); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	const unread = "listener legion hand-off could not read the registry; answering as without one"
	for _, tc := range []struct {
		name   string
		target legionHandoffTarget
		named  map[string]any
		absent string
	}{
		{"a send to a session whose entry does not decode", legionHandoffTarget{envelope: item("h"), session: unreadableSession},
			map[string]any{"session_id": unreadableSession}, "role_token"},
		{"a role-marked send to a role whose key does not decode", legionHandoffTarget{envelope: item("i"), roleToken: unreadableRole},
			map[string]any{"role_token": unreadableRole}, "session_id"},
	} {
		logged := rig.logs.Len()
		if handed, err := rig.handoff.handOffToLegion(context.Background(), tc.target); err != nil || handed != nil {
			t.Errorf("%s = %v, %v; want it answered as before, with nothing handed off", tc.name, handed, err)
			continue
		}
		after := rig.logs.String()[logged:]
		lines := linesIn(after, unread, tc.named)
		if len(lines) != 1 {
			t.Errorf("%s: %d lines say the hand-off could not read the registry and name %v, want one:\n%s", tc.name, len(lines), tc.named, after)
			continue
		}
		if lines[0]["level"] != "WARN" || lines[0]["event_id"] != tc.target.envelope.EventID {
			t.Errorf("%s: the line is %v, want a WARN naming event %s", tc.name, lines[0], tc.target.envelope.EventID)
		}
		if value, named := lines[0][tc.absent]; named {
			t.Errorf("%s: the line names %s %v, which the target does not carry: %v", tc.name, tc.absent, value, lines[0])
		}
	}

	if count, data := handoffs(t, rig.client, handoffAgent); count != 0 {
		t.Fatalf("the stream holds %d hand-offs, want none; the last: %s", count, data)
	}
}

// A role token names its project (legionagents.RoleTokenParts), and the hand-off of a role's
// message reads that project's flag alone (answeringAgent). The registry's scan of the token's
// keys checks only that each entry's key and role token agree, and any writer of the bucket can
// store any entry under any key. So the hand-off answers the token's newest entry only when that
// entry names the token's own project, with both projects answering. Only a raw write of the
// bucket stores an entry that names another project, so passing it over leaves one WARN line, as
// the store's own listing leaves for an entry it passes over:
//
//   - case: an entry a raw bucket write stored under role.<token of project infra>.<session>, whose
//     legion_project is other, is not handed off, on the subject of either project, and one WARN
//     line names the role token, the entry's session, the token's project and the entry's project,
//     with the message's topic and event_id, and no other field of the entry;
//   - control: the same raw write with legion_project infra is handed off on infra's subject, and
//     logs no such line.
func TestHandOffToLegionHandsARoleOnlyToItsTokensOwnProject(t *testing.T) {
	t.Parallel()
	const stray = "ses-stray"
	rig := newHandoffRig(t, 0)
	rig.beat(t, true, time.Now())
	rig.want(t, http.StatusOK, http.MethodPut, "/v1/legion/projects/other",
		fmt.Sprintf(`{"answering":true,"updated_at":%q}`, time.Now().UTC().Format(time.RFC3339)))
	kv, err := rig.client.JS().KeyValue(bus.LegionAgentBucket)
	if err != nil {
		t.Fatalf("open the bucket: %v", err)
	}
	key := "role." + handoffRoleToken + "." + stray
	storeUnder := func(project string) {
		t.Helper()
		entry := strings.Replace(legionEntry(stray, "INFRA-204", "architect", "2026-10-26T03:00:00Z"),
			`"legion_project":"infra"`, `"legion_project":"`+project+`"`, 1)
		if _, err := kv.Put(key, []byte(entry)); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	storedFor := func(project string) uint64 {
		t.Helper()
		subject := listenerwire.LegionHandoffSubject(project, stray)
		info, err := rig.client.JS().StreamInfo(bus.Stream, &nats.StreamInfoRequest{SubjectsFilter: subject})
		if err != nil {
			t.Fatalf("stream info: %v", err)
		}
		return info.State.Subjects[subject]
	}
	hand := func(dedupeKey string) (*legionHandedOff, error) {
		t.Helper()
		return rig.handoff.handOffToLegion(context.Background(), legionHandoffTarget{
			envelope: envelopeFor(contracts.RoleTopicPrefix+handoffRoleToken, dedupeKey, "agent"), roleToken: handoffRoleToken,
		})
	}

	const passedOver = "listener legion hand-off passed over a role's newest registry entry that names another project than its role token; answering as without one"
	storeUnder("other")
	if handed, err := hand("publish.other"); err != nil || handed != nil {
		t.Fatalf("case: a role publish whose newest entry under %s names the project other = %v, %v; want nothing handed off", key, handed, err)
	}
	for _, project := range []string{"other", "infra"} {
		if count := storedFor(project); count != 0 {
			t.Fatalf("case: the stream holds %d hand-offs for %s on project %s's subject, want none", count, stray, project)
		}
	}
	lines := linesIn(rig.logs.String(), passedOver, nil)
	if len(lines) != 1 {
		t.Fatalf("case: %d lines say the hand-off passed over the entry under %s, want one:\n%s", len(lines), key, rig.logs.String())
	}
	want := map[string]any{
		"level":         "WARN",
		"role_token":    handoffRoleToken,
		"session_id":    stray,
		"token_project": "infra",
		"entry_project": "other",
		"topic":         contracts.RoleTopicPrefix + handoffRoleToken,
		"event_id":      "publish.other",
	}
	for field, value := range lines[0] {
		switch field {
		case "time", "msg", "machine_id", "ts":
			continue
		}
		if wanted, named := want[field]; !named || value != wanted {
			t.Errorf("case: the line's %s is %v, want %v, and no field of the entry but its role token, session and project: %v", field, value, wanted, lines[0])
		}
	}
	for field, value := range want {
		if _, logged := lines[0][field]; !logged {
			t.Errorf("case: the line carries no %s, want %v: %v", field, value, lines[0])
		}
	}

	logged := rig.logs.Len()
	storeUnder("infra")
	handed, err := hand("publish.infra")
	if err != nil || handed == nil || handed.TargetSession != stray || handed.Project != "infra" {
		t.Fatalf("control: a role publish whose newest entry under %s names the project infra = %v, %v; want it handed to %s on infra", key, handed, err, stray)
	}
	if count := storedFor("infra"); count != 1 {
		t.Fatalf("control: the stream holds %d hand-offs for %s on infra's subject, want 1", count, stray)
	}
	if after := rig.logs.String()[logged:]; len(linesIn(after, passedOver, nil)) != 0 {
		t.Fatalf("control: an entry that names the token's own project logged that the hand-off passed it over:\n%s", after)
	}
}

// The counterpart of TestAMessageToAStoppedAgentWhoseInterestNamesThisListenerIsHandedToItsDaemon
// (stopped_agent_thread_reply_test.go): the same interest-path miss - a stored row naming this
// listener, no session entry behind it - for a session the Legion agent registry does not hold is
// answered exactly as it is with no hand-off: the decision on a message to a session with no
// record (decideNoRecordAgentMessage) offers the hand-off, which takes nothing, and then reports
// the agent wake (`listener agent wake reported`), with no delivery exception and no failed
// delivery. Every session that is not a Legion agent's is in this shape, which is why the hand-off
// is offered and not assumed: what it does not take keeps the answer it has without it. The
// hand-off's read contexts and its window (legionHandoff.clock,
// listenerDeliveryHandlerConfig.handoffGiveUpClock) run on clocks held to the give-up
// (heldToTheGiveUp), and the registry store opens with handoffRegistryOptions: its listings' scan
// idle bound on such a clock too, and the time left to the shared give-up as the JetStream MaxWait
// of the bucket's open and of each get and put it makes. The handler runs on the test goroutine,
// so a hand-off read the server never answers ends at the give-up, where the row fails by name.
func TestAnInterestPathMissForASessionTheLegionRegistryDoesNotHoldIsGivenUpAsWithoutTheHandoff(t *testing.T) {
	t.Parallel()
	harness := unplaceableHarness(t)
	ctx := testwait.Context(t)
	const sessionID = "ses-not-a-legion-agent"

	agents, err := legionagents.Open(t.Context(), harness.client.Conn, append(handoffRegistryOptions(t), legionagents.WithReplicas(1))...)
	if err != nil {
		t.Fatalf("open the legion agent registry: %v", err)
	}
	// The project answers, so the registry naming no session is the one condition the hand-off
	// fails on: what this test pins is that failing it answers as before.
	if _, err := agents.PutProject(ctx, "infra", legionagents.Project{
		Answering: true, UpdatedAt: time.Now().UTC().Format("2006-01-02T15:04:05Z"),
	}); err != nil {
		t.Fatalf("state that the project answers: %v", err)
	}

	cfg := harness.config
	cfg.handoff = &legionHandoff{
		client: cfg.client, registry: cfg.registry, sessions: cfg.sessions,
		agents: newLegionAgentRegistry(agents), logger: logging.NewWithWriter("test", harness.logs),
		clock: heldToTheGiveUp(t),
	}
	cfg.handoffGiveUpClock = heldToTheGiveUp(t)
	wakes := subscribeWakes(t, harness.client.Conn)
	handler := durableTestHandler(t, cfg)

	if _, err := harness.registry.Upsert(store.Interest{
		SessionID: sessionID, MachineID: cfg.machineID, Dir: "/legion/workspaces/infra-204",
	}, nil); err != nil {
		t.Fatalf("record the interest row the stopped session left: %v", err)
	}
	// No session entry is written: the delivery finds no record of the session, as it does for the
	// stopped Legion agent. The message is a core one, which nothing redelivers, so it takes no
	// wait and is decided on this first delivery.

	item := envelopeFor(contracts.AgentTopicPrefix+sessionID, "dispatch-17", "dispatch")
	probe, err := harness.client.Conn.SubscribeSync("notifications.envoy.exceptions." + item.Topic)
	if err != nil {
		t.Fatalf("subscribe the exception probe: %v", err)
	}
	t.Cleanup(func() { _ = probe.Unsubscribe() })

	handler(&nats.Msg{Data: marshalListenerEnvelope(t, item)})

	// The handler ran on this goroutine, so it has returned: an exception it published went out on
	// harness.client before the marker requireNoException publishes there.
	requireNoException(t, unplaceableDeliveryRun{harness: harness, item: item, exceptions: probe})
	if records := deliveryRecords(t, harness.logs.String(), "listener agent wake reported"); len(records) != 1 || records[0].SessionID != sessionID || records[0].EventID != item.EventID {
		t.Fatalf("%d lines report the wake, want one naming %s and event %s:\n%s", len(records), sessionID, item.EventID, harness.logs.String())
	}
	if got := counterValue(t, metricsBody(t, harness), deliveredSeries("failed")); got != -1 {
		t.Fatalf("%s = %d, want no series at all: a session with no record is woken, never failed, whatever its interest row names:\n%s", deliveredSeries("failed"), got, harness.logs.String())
	}
	// The decision stores its one wake report inline on harness.client (storeAgentWake), before the
	// handler returns, so that report is read first; a reporter over that client, which holds
	// nothing in flight, carries the marker, and a second report of the session would come before it.
	awaitWake(t, wakes, wakeKindAgent, sessionID)
	requireNoWake(t, newWakeReporter(t.Context(), harness.client), wakes, wakeKindAgent, sessionID)
	if count, data := handoffs(t, harness.client, sessionID); count != 0 {
		t.Fatalf("the stream holds %d hand-offs for %s, want none: the registry names no such agent; the last: %s", count, sessionID, data)
	}
}

// handoffRegistryOptions are the Legion agent registry store's options for t's hand-off rows: a
// listing's scan idle bound (legionagents.ReadTimeout) on a clock held to the give-up
// (heldToTheGiveUp), so a scan whose watch never delivers ends at the shared give-up, where the row
// fails by name, and the time left to the shared give-up (untilGiveUp) as the JetStream MaxWait of
// the bucket's open (legionagents.WithOpenWait) and of each get and put the store makes
// (legionagents.WithReadWait), where production's are 10 s and ReadTimeout.
func handoffRegistryOptions(t testing.TB) []legionagents.Option {
	return []legionagents.Option{legionagents.WithScanClock(heldToTheGiveUp(t)), legionagents.WithOpenWait(untilGiveUp(t)), legionagents.WithReadWait(untilGiveUp(t))}
}

// untilGiveUp is the time left to the shared give-up (testwait.GiveUpAt(t)), read on the clock the
// waits read (testwait.Now) when it is called: the request wait of a client a row needs answered,
// so a request the server answers late is not ended early, and one it never answers ends no sooner
// than the give-up and fails by name. Under -timeout 0, where there is no give-up, it is a span no
// wait reaches (1<<60 ns, about 36 years).
func untilGiveUp(t testing.TB) time.Duration {
	end, bounded := testwait.GiveUpAt(t)
	if !bounded {
		return time.Duration(1 << 60)
	}
	return end.Sub(testwait.Now())
}

// answeredRequests is bus.WithRequestWait(untilGiveUp(t)): the request wait of a bus client
// (bus.WithRequestWait's doc names each wait it bounds) whose answers a row needs, the time left
// to the shared give-up in place of the bus's own waits, which a loaded runner can pass, read once
// as the client connects. A request the server answers late is
// not ended early, and one it never answers ends no sooner than the give-up, where the row's own
// wait fails naming what it waited for. A helper that connects a client puts it before its
// caller's options, so a caller's own wait still wins: the options apply in order, each over the
// ones before it.
func answeredRequests(t testing.TB) bus.ConnectOption {
	return bus.WithRequestWait(untilGiveUp(t))
}

// startGuardAtGiveUp is bus.WithStartHangGuard(untilGiveUp(t)): the start's hang guard of a bus
// client a row needs answered, the time left to the shared give-up in place of the bus's 36 s
// (startHangGuard), a margin a loaded runner can pass. The guard bounds each step of a start that
// waits on the cluster: the client's ensure of the stream, the open of each bucket on its
// connection (bus.EnsureKeyValue) and each step of its keeper's passes. It runs on the client's
// own clock, which the client keeps, so a start whose server never answers ends at the give-up with
// the guard's error naming the request that drew no answer, and every other timer of the client
// runs as the row set it. The span is read once, as the client connects, so a step armed later on
// a clock that runs by itself can run past the give-up by that much, where the test binary's
// -timeout still ends it; on a clock held to the give-up (heldToTheGiveUp, heldClient's), the
// give-up's move ends it there.
func startGuardAtGiveUp(t testing.TB) bus.ConnectOption {
	return bus.WithStartHangGuard(untilGiveUp(t))
}

// answeredSessionStores is setupSessionsTest with nothing seeded, for a row of this issue's files:
// its interest and session registries take the time left to the shared give-up (untilGiveUp), and
// the bus client they are opened on (setupPublishTestClient) takes it as its JetStream request
// wait and as its start's hang guard (startGuardAtGiveUp), which the two buckets' opens arm.
func answeredSessionStores(t *testing.T) (*store.Registry, *session.SessionRegistry) {
	t.Helper()
	client := setupPublishTestClient(t, startGuardAtGiveUp(t))
	registry, err := store.Open(t.Context(), client.Conn, store.WithReplicas(1), store.WithRequestWait(untilGiveUp(t)))
	if err != nil {
		t.Fatalf("open the interest registry: %v", err)
	}
	waitForRegistry(t, registry)
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1), session.WithSessionRequestWait(untilGiveUp(t)))
	if err != nil {
		t.Fatalf("open the session registry: %v", err)
	}
	waitForSessions(t, sessions)
	return registry, sessions
}

// answeredKeptRoleDeps is keptRoleDeps for a row of this issue's files: its routes' bus client
// (setupPublishTestClient) and the one its stores are opened on (answeredSessionStores) each take
// the time left to the shared give-up as their start's hang guard (startGuardAtGiveUp).
func answeredKeptRoleDeps(t *testing.T) (*listenerDeps, *bus.Client) {
	t.Helper()
	client := setupPublishTestClient(t, startGuardAtGiveUp(t))
	registry, sessions := answeredSessionStores(t)
	return withPublishRoute(t, &listenerDeps{client: client, registry: registry, sessions: sessions}), client
}

// subscribeWakes subscribes to the wake topic the Legion daemons read, before anything that
// raises a wake runs.
func subscribeWakes(t *testing.T, conn *nats.Conn) *nats.Subscription {
	t.Helper()
	wakes, err := conn.SubscribeSync(bus.LegionWakeTopic)
	if err != nil {
		t.Fatalf("subscribe to %s: %v", bus.LegionWakeTopic, err)
	}
	t.Cleanup(func() { _ = wakes.Unsubscribe() })
	if err := conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the wake subscription: %v", err)
	}
	return wakes
}

// The subject a hand-off is published on is read back exactly: notifications.legion.<project>.
// agents.<session> and nothing else, so a listener's durable acknowledges a hand-off unread and
// treats no other retained message as one.
func TestIsLegionHandoffSubjectNamesTheHandOffSubjectAlone(t *testing.T) {
	t.Parallel()
	for subject, want := range map[string]bool{
		"notifications.legion.infra.agents.ses-impl":             true,
		listenerwire.LegionHandoffSubject("infra", handoffAgent): true,
		"notifications.legion.infra.agents":                      false,
		"notifications.legion.infra.agents.":                     false,
		"notifications.legion.infra.agents.a.b":                  false,
		"notifications.legion..agents.ses-impl":                  false,
		"notifications.legion.wake":                              false,
		"notifications.agent.ses-impl":                           false,
		"notifications.role.legion-infra-infra-204-tester":       false,
	} {
		if got := isLegionHandoffSubject(subject); got != want {
			t.Errorf("isLegionHandoffSubject(%q) = %t, want %t", subject, got, want)
		}
	}
}
