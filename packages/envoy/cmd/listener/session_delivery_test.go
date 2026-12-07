package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// sessionConsumerRig is a listener's /v1 routes and durable handler over the in-process server,
// with a session-consumer connection of its own as main opens one, and a second view of the
// session consumers the test reads them through.
type sessionConsumerRig struct {
	harness   listenerDeliveryHarness
	deps      *listenerDeps
	mux       *http.ServeMux
	consumers *bus.SessionConsumers
}

// newSessionConsumerRig is the rig on a server of its own, its session registry opened with
// sessionOptions beside the harness's own (newListenerDeliveryHarnessOn), and its listener's client
// waiting to the shared give-up for its JetStream requests (answeredRequests).
func newSessionConsumerRig(t *testing.T, sessionOptions ...session.SessionRegistryOption) *sessionConsumerRig {
	t.Helper()
	url := testnats.URL(t)
	client, err := bus.ConnectOwningStream([]string{url}, bus.WithReplicas(1), answeredRequests(t))
	if err != nil {
		t.Fatalf("connect the listener: %v", err)
	}
	t.Cleanup(client.Close)
	return newSessionConsumerRigOn(t, client, url, sessionOptions...)
}

func newSessionConsumerRigOn(t *testing.T, client *bus.Client, url string, sessionOptions ...session.SessionRegistryOption) *sessionConsumerRig {
	t.Helper()
	return newSessionConsumerRigWithConnections(t, client, url, url, nil, nil, sessionOptions...)
}

// newSessionConsumerRigWithConnections is newSessionConsumerRigOn with the session-consumer
// connection on deliveryURL and the test's view of the session consumers on observerURL, each with
// its options. Both connections' JetStream requests wait to the shared give-up (answeredRequests)
// unless their options set a wait of their own.
func newSessionConsumerRigWithConnections(t *testing.T, client *bus.Client, observerURL, deliveryURL string, observerOptions, deliveryOptions []bus.ConnectOption, sessionOptions ...session.SessionRegistryOption) *sessionConsumerRig {
	t.Helper()
	return newSessionConsumerRigOnHarness(t, newListenerDeliveryHarnessOn(t, client, sessionOptions...), observerURL, deliveryURL, observerOptions, deliveryOptions)
}

// newSessionConsumerRigOnHarness is newSessionConsumerRigWithConnections over harness, a delivery
// harness its caller opened (newListenerDeliveryHarnessWith), and that harness's client.
func newSessionConsumerRigOnHarness(t *testing.T, harness listenerDeliveryHarness, observerURL, deliveryURL string, observerOptions, deliveryOptions []bus.ConnectOption) *sessionConsumerRig {
	t.Helper()
	client := harness.client
	answered := answeredRequests(t)
	// The connection is opened with the threshold this listener's own windows derive, as main
	// opens it (inactiveThresholdFor), so every consumer the rig creates carries what a
	// deployment with these windows would give it.
	delivery, err := connectSessionDelivery([]string{deliveryURL},
		inactiveThresholdFor(harness.sessions, defaultSessionReapInterval, defaultSessionConsumerSweepInterval),
		client, harness.config.logger, append([]bus.ConnectOption{answered}, deliveryOptions...)...)
	if err != nil {
		t.Fatalf("the session-consumer connection did not open: %v", err)
	}
	t.Cleanup(delivery.close)
	observer, err := bus.ConnectSessionConsumers([]string{observerURL}, 0, nil, append([]bus.ConnectOption{answered}, observerOptions...)...)
	if err != nil {
		t.Fatalf("connect the test's view of the session consumers: %v", err)
	}
	t.Cleanup(observer.Close)
	delivery.relay = &recordingRelay{}
	// Registered after t.Cleanup(delivery.close) above, so it runs before that close.
	awaitConsumerDeletesAtEnd(t, delivery)
	deps := &listenerDeps{client: client, registry: harness.registry, sessions: harness.sessions, consumers: delivery, delivery: &harness.config}
	mux := http.NewServeMux()
	registerV1Routes(mux, deps, "test-machine", harness.config.logger)
	return &sessionConsumerRig{harness: harness, deps: deps, mux: mux, consumers: observer}
}

// subscribeAnswer is what a test reads of a registration's answer.
type subscribeAnswer struct {
	raw      string
	Warnings []string `json:"warnings"`
	Delivery *struct {
		Mode          string `json:"mode"`
		Subject       string `json:"subject"`
		StreamID      string `json:"stream_id"`
		Gap           *bool  `json:"gap"`
		ConsumerStart uint64 `json:"consumer_start"`
	} `json:"delivery"`
}

// subscribeRefusal is what a test reads of a registration the listener refused: its status and
// the body naming why (deliveryRefusal).
type subscribeRefusal struct {
	raw    string
	status int
	Error  string `json:"error"`
	Reason string `json:"reason"`
}

func (rig *sessionConsumerRig) post(t *testing.T, path, body string) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	rig.mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
	if recorder.Code != http.StatusOK {
		t.Fatalf("POST %s %s: status %d: %s", path, body, recorder.Code, recorder.Body.String())
	}
	return recorder.Body.String()
}

func (rig *sessionConsumerRig) subscribe(t *testing.T, body string) subscribeAnswer {
	t.Helper()
	answer := subscribeAnswer{raw: rig.post(t, "/v1/interests/subscribe", body)}
	if err := json.Unmarshal([]byte(answer.raw), &answer); err != nil {
		t.Fatalf("decode the registration's answer %s: %v", answer.raw, err)
	}
	return answer
}

// refusedSubscribe posts a registration the listener is expected to refuse and returns its answer;
// a registration it took fails the test.
func (rig *sessionConsumerRig) refusedSubscribe(t *testing.T, body string) subscribeRefusal {
	t.Helper()
	recorder := httptest.NewRecorder()
	rig.mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe", strings.NewReader(body)))
	refusal := subscribeRefusal{raw: recorder.Body.String(), status: recorder.Code}
	if recorder.Code == http.StatusOK {
		t.Fatalf("POST /v1/interests/subscribe %s was taken: %s", body, refusal.raw)
	}
	if err := json.Unmarshal([]byte(refusal.raw), &refusal); err != nil {
		t.Fatalf("decode the refusal %s: %v", refusal.raw, err)
	}
	return refusal
}

// requireRefused fails the test unless the refusal is status with reason.
func (r subscribeRefusal) requireRefused(t *testing.T, status int, reason string) {
	t.Helper()
	if r.status != status || r.Reason != reason {
		t.Fatalf("refusal %d %s, want %d with reason %s", r.status, r.raw, status, reason)
	}
	if r.Error == "" {
		t.Fatalf("refusal %s carries no error sentence", r.raw)
	}
}

// requireNothingWritten fails the test unless sessionID has neither an interest row nor a session
// entry: a refused registration writes neither.
func (rig *sessionConsumerRig) requireNothingWritten(t *testing.T, sessionID string) {
	t.Helper()
	if interest, err := rig.harness.registry.Get(context.Background(), sessionID); !errors.Is(err, natsgo.ErrKeyNotFound) {
		t.Fatalf("interest row of %s: %+v (%v), want none", sessionID, interest, err)
	}
	if entry, err := rig.harness.sessions.Get(sessionID); err == nil {
		t.Fatalf("session entry of %s: %+v, want none", sessionID, entry)
	}
}

func (rig *sessionConsumerRig) streamID(t *testing.T) string {
	t.Helper()
	id, err := rig.consumers.StreamID(context.Background())
	if err != nil {
		t.Fatalf("read the stream id: %v", err)
	}
	return id
}

// filters is the filter set of sessionID's consumer, sorted.
func (rig *sessionConsumerRig) filters(t *testing.T, sessionID string) []string {
	t.Helper()
	info, err := rig.consumers.Info(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("read the consumer of %s: %v", sessionID, err)
	}
	filters := slices.Clone(info.Config.FilterSubjects)
	if info.Config.FilterSubject != "" {
		filters = append(filters, info.Config.FilterSubject)
	}
	slices.Sort(filters)
	return filters
}

// startSeq is the stream sequence sessionID's consumer was created at.
func (rig *sessionConsumerRig) startSeq(t *testing.T, sessionID string) uint64 {
	t.Helper()
	info, err := rig.consumers.Info(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("read the consumer of %s: %v", sessionID, err)
	}
	return info.Config.OptStartSeq
}

// awaitPending waits until sessionID's consumer has want messages pending (awaitCount). Pending is
// what the consumer has not delivered yet (NumPending), not what it delivered and no one acked
// (NumAckPending): a message delivered into a pull is no longer pending, so the failure names both.
func (rig *sessionConsumerRig) awaitPending(t *testing.T, sessionID string, want uint64) {
	t.Helper()
	rig.awaitCount(t, sessionID, want, false)
}

// awaitHeld waits until sessionID's consumer holds want messages, pending or delivered and not
// acked (NumPending plus NumAckPending; awaitCount). A row that asks whether a message it stored
// is the consumer's to deliver reads this, not the pending count, when a pull of that consumer
// may still stand at the server: a relay restart answers with a pull whose request stands there
// until its expiry (30 s), and ending it with Stop only queues the unsubscribe on the
// session-consumer connection, so a message stored over another connection before that
// unsubscribe arrives is delivered into the request. Delivered there, it is still the consumer's;
// a message outside the consumer's filter is neither pending nor delivered, whatever pull stands.
func (rig *sessionConsumerRig) awaitHeld(t *testing.T, sessionID string, want uint64) {
	t.Helper()
	rig.awaitCount(t, sessionID, want, true)
}

// awaitCount waits for the consumer's pending count, plus the delivered and unacked count when
// withDelivered is set.
func (rig *sessionConsumerRig) awaitCount(t *testing.T, sessionID string, want uint64, withDelivered bool) {
	t.Helper()
	what := fmt.Sprintf("the consumer of %s to have %d pending", sessionID, want)
	if withDelivered {
		what += " or delivered and unacked"
	}
	ctx := testwait.Context(t)
	testwait.Until(t, what, func() (string, bool) {
		info, err := rig.consumers.Info(ctx, sessionID)
		if err != nil {
			return err.Error(), false
		}
		count := info.NumPending
		if withDelivered {
			count += uint64(info.NumAckPending)
		}
		return fmt.Sprintf("%d pending, %d delivered and unacked (start %d, delivered %d, filters %v)",
			info.NumPending, info.NumAckPending, info.Config.OptStartSeq, info.Delivered.Stream, info.Config.FilterSubjects), count == want
	})
}

// store stores an envelope on subject and returns its stream sequence.
func (rig *sessionConsumerRig) store(t *testing.T, subject string) uint64 {
	t.Helper()
	ack, err := rig.harness.client.JS().Publish(subject, marshalListenerEnvelope(t, listenerTestEnvelope(subject, "session-consumer-"+subject)))
	if err != nil {
		t.Fatalf("store a message on %s: %v", subject, err)
	}
	return ack.Sequence
}

func (rig *sessionConsumerRig) entry(t *testing.T, sessionID string) session.SessionEntry {
	t.Helper()
	entry, err := rig.harness.sessions.Get(sessionID)
	if err != nil {
		t.Fatalf("read the session entry of %s: %v", sessionID, err)
	}
	return entry
}

func TestSessionConsumerRegistrationAnswersConsumerModeAndFiltersOnStoredFollowedTopics(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const sessionID = "ses_consumer"

	answer := rig.subscribe(t, `{"session_id":"ses_consumer","self_subscribed":true,
		"topics":["notifications.dispatch.issue.A.>","notifications.team.deploy"],
		"delivery":{"consumer":true,"epoch":"epoch-1"}}`)

	if answer.Delivery == nil || answer.Delivery.Mode != "consumer" {
		t.Fatalf("answer %s, want delivery mode consumer", answer.raw)
	}
	if answer.Delivery.Subject != "notifications.envoy.deliver."+sessionID {
		t.Fatalf("relay subject %q, want notifications.envoy.deliver.%s", answer.Delivery.Subject, sessionID)
	}
	if answer.Delivery.StreamID == "" || answer.Delivery.StreamID != rig.streamID(t) {
		t.Fatalf("stream id %q, want the stream's %q", answer.Delivery.StreamID, rig.streamID(t))
	}
	if answer.Delivery.Gap == nil || *answer.Delivery.Gap {
		t.Fatalf("answer %s, want gap false", answer.raw)
	}
	want := []string{"notifications.agent.*." + sessionID, "notifications.agent." + sessionID, "notifications.dispatch.issue.A.>", "notifications.team.deploy"}
	if got := rig.filters(t, sessionID); !slices.Equal(got, want) {
		t.Fatalf("consumer filters %v, want %v (the stream stores a team topic, so the session's consumer carries it)", got, want)
	}
	if entry := rig.entry(t, sessionID); entry.Delivery != session.DeliveryConsumer || entry.Epoch != "epoch-1" {
		t.Fatalf("session entry %+v, want consumer delivery at epoch-1", entry)
	}
}

func TestSessionConsumerFollowAddedBySecondRegistrationIsInTheFilterWhenItAnswers(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const sessionID = "ses_follow"
	rig.subscribe(t, `{"session_id":"ses_follow","self_subscribed":true,"topics":[],"delivery":{"consumer":true,"epoch":"e"}}`)

	answer := rig.subscribe(t, `{"session_id":"ses_follow","self_subscribed":true,
		"topics":["notifications.dispatch.issue.B.>"],"delivery":{"consumer":true,"epoch":"e"}}`)
	rig.store(t, "notifications.dispatch.issue.B.comment")
	rig.store(t, "notifications.dispatch.issue.C.comment")

	if answer.Delivery == nil || answer.Delivery.Mode != "consumer" {
		t.Fatalf("answer %s, want delivery mode consumer", answer.raw)
	}
	rig.awaitPending(t, sessionID, 1)
}

// A Legion controller's notice lane (notifications.legion.<project>.controller, where a Legion
// daemon of an earlier release publishes its controller notices) reaches it through its own
// consumer: the registration of the session holding legion-<project>-controller carries the lane
// into the consumer's filter, so a notice published there while the controller was away between
// registrations, its role claim still standing, is pending for it when it comes back, and another
// project's lane is not. Until INFRA-771 that lane reached the session as a live core subscription
// alone, which handed it nothing published while it was gone.
func TestSessionConsumerFiltersOnTheControllerNoticeLaneOfTheRoleItHolds(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const (
		sessionID = "ses_controller"
		role      = "legion-ACME-controller"
		lane      = "notifications.legion.ACME.controller"
	)
	claimRoles(t, rig.harness.registry, sessionID, role)
	registration := `{"session_id":"ses_controller","self_subscribed":true,
		"topics":["notifications.legion.ACME.controller"],"delivery":{"consumer":true,"epoch":"e"}}`
	rig.subscribe(t, registration)

	want := []string{"notifications.agent.*." + sessionID, contracts.LegacyAgentSubject(sessionID), lane}
	if got := rig.filters(t, sessionID); !slices.Equal(got, want) {
		t.Fatalf("consumer filters %v, want %v: the lane the controller registered must be in them", got, want)
	}

	// The controller is away; a notice and another project's are published; it registers again.
	rig.store(t, lane)
	rig.store(t, "notifications.legion.OTHER.controller")
	answer := rig.subscribe(t, registration)
	if answer.Delivery == nil || answer.Delivery.Mode != "consumer" {
		t.Fatalf("answer %s, want delivery mode consumer", answer.raw)
	}
	rig.awaitPending(t, sessionID, 1)
}

// A heartbeat that leaves the lane out of its body keeps it in the consumer's filter and in the
// stored row alike: one read of the controller's claim record, made for the body's topics and the
// row's together, decides both (store.Registry.PlanInterest, UpsertPlanned). A plugin sends such a
// heartbeat whenever its registration carries only what the session subscribed to in this
// process, and the lane dropped from a filter takes every notice published after it with it.
func TestSessionConsumerKeepsTheControllerNoticeLaneAHeartbeatOmits(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const (
		sessionID = "ses_controller_heartbeat"
		role      = "legion-ACME-controller"
		lane      = "notifications.legion.ACME.controller"
	)
	claimRoles(t, rig.harness.registry, sessionID, role)
	rig.subscribe(t, `{"session_id":"ses_controller_heartbeat","self_subscribed":true,
		"topics":["notifications.legion.ACME.controller"],"delivery":{"consumer":true,"epoch":"e"}}`)

	rig.subscribe(t, `{"session_id":"ses_controller_heartbeat","self_subscribed":true,
		"topics":[],"delivery":{"consumer":true,"epoch":"e"}}`)

	stored, err := rig.harness.registry.Get(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("read the stored interest row: %v", err)
	}
	if !slices.Contains(stored.Topics, lane) {
		t.Fatalf("stored topics %v, want the lane %s the holder registered", stored.Topics, lane)
	}
	// The row holds the session's own agent subject, which sessionConsumerFilter names anyway,
	// and the consumer keeps each subject once, in every form (bus.SessionConsumerFilters).
	want := bus.SessionConsumerFilters(sessionConsumerFilter(sessionID, stored.Topics))
	if got := rig.filters(t, sessionID); !slices.Equal(got, want) {
		t.Fatalf("consumer filters %v, want %v: the filter and the stored row must name one set after a heartbeat that omits the lane", got, want)
	}
	// A notice published after that heartbeat is the consumer's to deliver.
	rig.store(t, lane)
	rig.awaitPending(t, sessionID, 1)
}

// A registration whose compare-and-swap loses to another registration of the same session
// filters the session's consumer again for the plan it stores, so the filter and the row still
// name one set (store.InterestPlan). The case is two registrations planned at one revision: the
// second (S) plans, filters on {T, C} and stores them while the first (H) is between its plan
// and its own consumer call, so H's filter call lands after S's and sets the filter back to
// {T}; H's write is then refused the revision S took, H plans again from the row S stored, and
// the route filters on that new plan before writing it. Without that second filter the
// registration S was answered 200 for leaves C out of the consumer until the session's next
// heartbeat, and every message published on C in that window is skipped.
func TestSessionConsumerFiltersAgainWhenItsWriteLosesTheCompareAndSwap(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const (
		sessionID = "ses_cas_refilter"
		followed  = "notifications.dispatch.issue.CAS-1.>"
		added     = "notifications.dispatch.issue.CAS-2.>"
	)
	heartbeat := `{"session_id":"` + sessionID + `","self_subscribed":true,
		"topics":["` + followed + `"],"delivery":{"consumer":true,"epoch":"e"}}`
	subscribe := `{"session_id":"` + sessionID + `","self_subscribed":true,
		"topics":["` + followed + `","` + added + `"],"delivery":{"consumer":true,"epoch":"e"}}`
	rig.subscribe(t, heartbeat)
	freezeRegistrationBudgets(rig.deps)

	// S runs whole inside H's window, between H's plan and H's own consumer call: it plans at the
	// revision H planned at, filters on {T, C} and stores them. Once only, so H's second pass
	// through the window runs against a settled row.
	// A plain flag, not sync.Once: the inner registration runs this hook too, and a Once whose
	// Do is re-entered from inside its own call never returns.
	fired := false
	rig.deps.consumers.beforeRegister = func() {
		if fired {
			return
		}
		fired = true
		rig.subscribe(t, subscribe)
	}
	rig.subscribe(t, heartbeat)
	rig.deps.consumers.beforeRegister = nil

	stored, err := rig.harness.registry.Get(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("read the stored interest row: %v", err)
	}
	if !slices.Contains(stored.Topics, added) {
		t.Fatalf("stored topics %v, want the topic %s the second registration was answered 200 for", stored.Topics, added)
	}
	want := bus.SessionConsumerFilters(sessionConsumerFilter(sessionID, stored.Topics))
	if got := rig.filters(t, sessionID); !slices.Equal(got, want) {
		t.Fatalf("consumer filters %v, want %v: a registration that re-plans after a lost compare-and-swap must filter on the plan it stores", got, want)
	}
	// A message on the topic the lost write would have left out of the filter is the consumer's.
	rig.store(t, "notifications.dispatch.issue.CAS-2.comment")
	rig.awaitPending(t, sessionID, 1)
}

// The gap a registration reports is the gap any pass of it found, and the pass that finds one is
// the pass that creates the consumer: a later pass finds that consumer and reports none
// (bus.SessionConsumers.Ensure). A session returning from a long absence, whose row another
// writer rewrites while it registers, is told by this answer and by nothing else that messages
// it would have been delivered are gone, so the flag has to survive the re-plan. The re-plan
// here is the refused compare-and-swap: the unsubscribe in the window removes a topic the plan
// merged, so the write at that plan's revision is refused and the route plans, filters and
// writes again.
func TestSessionConsumerCarriesTheGapAndTheUnsubscribeAcrossARefusedWrite(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const (
		sessionID = "ses_gap_carry"
		kept      = "notifications.dispatch.issue.GAP-1.>"
		dropped   = "notifications.dispatch.issue.GAP-2.>"
	)
	// A row the registration will merge, and no consumer yet: the first pass creates it.
	if _, err := rig.harness.registry.Upsert(store.Interest{SessionID: sessionID, MachineID: "test-machine"}, []string{kept, dropped}); err != nil {
		t.Fatalf("seed the session's interest row: %v", err)
	}
	// Two messages gone from the stream's head, as aged-out ones are, so a resume point below
	// its first sequence is a gap.
	gone := []uint64{rig.store(t, kept), rig.store(t, kept)}
	rig.store(t, kept)
	for _, seq := range gone {
		if err := rig.harness.client.JS().DeleteMsg(bus.Stream, seq); err != nil {
			t.Fatalf("delete the stored message at %d: %v", seq, err)
		}
	}
	registration := `{"session_id":"` + sessionID + `","self_subscribed":true,"topics":["` + kept + `"],
		"delivery":{"consumer":true,"epoch":"e","resume":{"stream_id":"` + rig.streamID(t) + `","seq":` + jsonUint(gone[0]) + `}}}`
	freezeRegistrationBudgets(rig.deps)

	// The unsubscribe lands between the first pass's plan and its write, which is what refuses
	// that write. Once: the second pass must run against a settled row.
	fired := false
	rig.deps.consumers.beforeRegister = func() {
		if fired {
			return
		}
		fired = true
		if _, err := rig.harness.registry.Remove(context.Background(), sessionID, []string{dropped}, store.RoleReleaseAuthority{}); err != nil {
			t.Errorf("unsubscribe from %s: %v", dropped, err)
		}
	}
	answer := rig.subscribe(t, registration)
	rig.deps.consumers.beforeRegister = nil

	if answer.Delivery == nil || answer.Delivery.Gap == nil || !*answer.Delivery.Gap {
		t.Fatalf("answer %s, want gap true: the pass that created the consumer found one, and the re-plan must not drop it", answer.raw)
	}
	stored, err := rig.harness.registry.Get(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("read the stored interest row: %v", err)
	}
	if slices.Contains(stored.Topics, dropped) {
		t.Fatalf("stored topics %v; the unsubscribe removed %s, so the registration must not write it back", stored.Topics, dropped)
	}
	want := bus.SessionConsumerFilters(sessionConsumerFilter(sessionID, stored.Topics))
	if got := rig.filters(t, sessionID); !slices.Equal(got, want) {
		t.Fatalf("consumer filters %v, want %v: the filter is the plan that was stored", got, want)
	}
}

// A registration whose row is rewritten under every plan it makes is answered the
// bus-unavailable 503 and writes nothing: the plugin's next heartbeat registers again, rather
// than this one spinning against a writer that keeps winning. The three plans are written out
// rather than read from registrationPlanAttempts, so that raising the bound is a decision this
// case makes someone take again.
func TestSessionConsumerRefusesARegistrationEveryPlanOfWhichIsOutrun(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const sessionID = "ses_plan_exhausted"
	freezeRegistrationBudgets(rig.deps)

	// Every pass's plan is outrun: the writer stores another topic between the plan and its
	// write, so that write is refused the revision its plan read.
	passes := 0
	rig.deps.consumers.beforeRegister = func() {
		passes++
		topic := fmt.Sprintf("notifications.dispatch.issue.OUTRUN-%d.>", passes)
		if _, err := rig.harness.registry.Upsert(store.Interest{SessionID: sessionID, MachineID: "test-machine"}, []string{topic}); err != nil {
			t.Errorf("store %s under the registration's plan: %v", topic, err)
		}
	}
	recorder := httptest.NewRecorder()
	rig.mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/interests/subscribe",
		strings.NewReader(`{"session_id":"`+sessionID+`","self_subscribed":true,"topics":["notifications.team.outrun"],"delivery":{"consumer":true,"epoch":"e"}}`)))
	rig.deps.consumers.beforeRegister = nil

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body = %s", recorder.Code, recorder.Body.String())
	}
	if passes != 3 {
		t.Fatalf("the registration made %d plans, want 3", passes)
	}
	stored, err := rig.harness.registry.Get(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("read the stored interest row: %v", err)
	}
	if slices.Contains(stored.Topics, "notifications.team.outrun") {
		t.Fatalf("stored topics %v, want none of the refused registration's own", stored.Topics)
	}
}

func TestSessionConsumerOverlappingFollowsAreAccepted(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const sessionID = "ses_overlap"

	answer := rig.subscribe(t, `{"session_id":"ses_overlap","self_subscribed":true,
		"topics":["notifications.dispatch.issue.A.>","notifications.dispatch.>"],"delivery":{"consumer":true,"epoch":"e"}}`)
	rig.store(t, "notifications.dispatch.issue.A.comment")

	if answer.Delivery == nil || answer.Delivery.Mode != "consumer" {
		t.Fatalf("answer %s, want delivery mode consumer", answer.raw)
	}
	want := []string{"notifications.agent.*." + sessionID, "notifications.agent." + sessionID, "notifications.dispatch.>"}
	if got := rig.filters(t, sessionID); !slices.Equal(got, want) {
		t.Fatalf("consumer filters %v, want %v", got, want)
	}
	rig.awaitPending(t, sessionID, 1)
}

func TestSessionConsumerResumePointOfTheCurrentStreamSeedsTheNewConsumer(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	// A message of another session's takes the first stream sequence, so the resume point below
	// names a positive sequence (a resume point at 0 has a test of its own).
	rig.store(t, contracts.LegacyAgentSubject("ses_bystander"))
	resumed := rig.store(t, contracts.LegacyAgentSubject("ses_resumed"))
	foreign := rig.store(t, contracts.LegacyAgentSubject("ses_foreign"))

	current := rig.subscribe(t, `{"session_id":"ses_resumed","self_subscribed":true,"topics":[],
		"delivery":{"consumer":true,"epoch":"e","resume":{"stream_id":"`+rig.streamID(t)+`","seq":`+jsonUint(resumed-1)+`}}}`)
	other := rig.subscribe(t, `{"session_id":"ses_foreign","self_subscribed":true,"topics":[],
		"delivery":{"consumer":true,"epoch":"e","resume":{"stream_id":"another-stream","seq":`+jsonUint(foreign-1)+`}}}`)

	if current.Delivery == nil || current.Delivery.Mode != "consumer" || other.Delivery == nil || other.Delivery.Mode != "consumer" {
		t.Fatalf("answers %s and %s, want delivery mode consumer", current.raw, other.raw)
	}
	// The earlier message to the resumed session is pending: its consumer starts after the resume
	// point. A resume point of another stream names no position of this one, so that session's
	// consumer starts at the first message this stream holds for it, which is pending too.
	if start := rig.startSeq(t, "ses_resumed"); start != resumed {
		t.Fatalf("the consumer of ses_resumed starts at %d, want %d, the sequence after its resume point", start, resumed)
	}
	if start := rig.startSeq(t, "ses_foreign"); start != foreign {
		t.Fatalf("the consumer of ses_foreign starts at %d, want %d, the first message stored for it", start, foreign)
	}
	rig.awaitPending(t, "ses_resumed", 1)
	rig.awaitPending(t, "ses_foreign", 1)
}

// A resume point at 0 of the current stream is a session that holds nothing of the stream, such
// as a cursor at 0 on a stream that was empty: its new consumer starts at sequence 1, and the
// session receives every message stored for it before it registered, from the first, once and in
// stream order.
func TestSessionConsumerResumePointAtZeroOfTheCurrentStreamDeliversFromTheFirstSequence(t *testing.T) {
	t.Parallel()
	rig := newRelayRig(t)
	const sessionID = "ses_resumed_at_zero"
	agent := contracts.LegacyAgentSubject(sessionID)
	var stored []contracts.Envelope
	for want := uint64(1); want <= 3; want++ {
		item, seq := rig.storeEvent(t, agent)
		if seq != want {
			t.Fatalf("the stream stored the session's message %d at sequence %d, want %d", want, seq, want)
		}
		stored = append(stored, item)
	}
	standIn := startSessionStandIn(t, rig.url, sessionID, answerDone)

	answer := rig.subscribe(t, `{"session_id":"`+sessionID+`","self_subscribed":true,"topics":[],
		"delivery":{"consumer":true,"epoch":"e","resume":{"stream_id":"`+rig.streamID(t)+`","seq":0}}}`)

	if answer.Delivery == nil || answer.Delivery.Mode != "consumer" || answer.Delivery.Gap == nil || *answer.Delivery.Gap {
		t.Fatalf("answer %s, want delivery mode consumer with gap false", answer.raw)
	}
	if start := rig.startSeq(t, sessionID); start != 1 {
		t.Fatalf("the consumer of %s starts at %d, want 1, the sequence after its resume point at 0", sessionID, start)
	}
	if start := rig.entry(t, sessionID).ConsumerStart; start != 1 {
		t.Fatalf("the session entry of %s records consumer start %d, want 1", sessionID, start)
	}
	frames := standIn.receive(t, len(stored))
	requireFrames(t, frames, stored...)
	if frames[0].seq != 1 {
		t.Fatalf("the first frame carries stream sequence %d, want 1: %v", frames[0].seq, frameEvents(frames))
	}
	rig.noneThroughMarker(t, standIn, sessionID)
}

// A registration with no resume point it can use creates the session's consumer at the first
// message the stream holds for the session itself, so a message stored for it before it
// registered is delivered rather than lost: one registration with no resume point, one whose
// resume point carries no seq, and one whose resume point at 0 names another stream. An agent
// subject is one session's alone, so that start is never older than the session
// (dispatch://INFRA-771, the half of sjawhar/legion#2720's sweep that the consumer carries now).
func TestSessionConsumerRegistrationWithoutAUsableResumePointStartsAtWhatIsStoredForTheSession(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	sessions := []struct{ sessionID, resume string }{
		{"ses_no_resume", ``},
		{"ses_resume_without_seq", `,"resume":{"stream_id":"` + rig.streamID(t) + `"}`},
		{"ses_resume_of_another_stream", `,"resume":{"stream_id":"another-stream","seq":0}`},
	}
	stored := map[string]uint64{}
	for _, registration := range sessions {
		stored[registration.sessionID] = rig.store(t, contracts.LegacyAgentSubject(registration.sessionID))
	}

	for _, registration := range sessions {
		answer := rig.subscribe(t, `{"session_id":"`+registration.sessionID+`","self_subscribed":true,"topics":[],
			"delivery":{"consumer":true,"epoch":"e"`+registration.resume+`}}`)
		if answer.Delivery == nil || answer.Delivery.Mode != "consumer" {
			t.Fatalf("answer %s, want delivery mode consumer", answer.raw)
		}
		if start := rig.startSeq(t, registration.sessionID); start != stored[registration.sessionID] {
			t.Fatalf("the consumer of %s starts at %d, want %d, the first message stored for it",
				registration.sessionID, start, stored[registration.sessionID])
		}
		rig.awaitPending(t, registration.sessionID, 1)
	}
}

// A registration with no usable resume point for a session the stream holds nothing of creates
// its consumer at the stream's end: there is nothing of that session's own to hand it, and the
// history of a topic it follows is older than the session and is not its to read.
func TestSessionConsumerRegistrationWithNothingStoredForTheSessionStartsAtTheStreamsEnd(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const sessionID, topic = "ses_nothing_stored", "notifications.team.deploy-squad"
	end := rig.store(t, topic)

	answer := rig.subscribe(t, `{"session_id":"`+sessionID+`","self_subscribed":true,"topics":["`+topic+`"],
		"delivery":{"consumer":true,"epoch":"e"}}`)
	if answer.Delivery == nil || answer.Delivery.Mode != "consumer" {
		t.Fatalf("answer %s, want delivery mode consumer", answer.raw)
	}
	if start := rig.startSeq(t, sessionID); start != end+1 {
		t.Fatalf("the consumer of %s starts at %d, want %d, the stream's end", sessionID, start, end+1)
	}
	rig.awaitPending(t, sessionID, 0)
}

// A brand-new session receives once what the stream holds for it from before its first
// registration: a message stored for its agent subject while no process of its own existed to
// persist a resume point, because its NATS connection was down when the message was published or
// because the send raced that first registration.
func TestSessionConsumerABrandNewSessionReceivesAMessageStoredForItBeforeItRegistered(t *testing.T) {
	t.Parallel()
	rig := newRelayRig(t)
	const sessionID = "ses_brand_new_sweep"
	agent := contracts.LegacyAgentSubject(sessionID)

	// Stored for the session before it ever registered, so no resume point names it.
	stored, _ := rig.storeEvent(t, agent)
	standIn := startSessionStandIn(t, rig.url, sessionID, answerDone)

	// A brand-new registration: consumer mode, no resume point.
	answer := rig.subscribe(t, consumerRegistration(sessionID, "e"))
	if answer.Delivery == nil || answer.Delivery.Mode != "consumer" {
		t.Fatalf("answer %s, want delivery mode consumer", answer.raw)
	}

	requireFrames(t, standIn.receive(t, 1), stored)
	rig.noneThroughMarker(t, standIn, sessionID)
}

func jsonUint(n uint64) string {
	encoded, _ := json.Marshal(n)
	return string(encoded)
}

// A session id no consumer can be named after is refused for good: no later registration of that
// id can be given one, so the refusal is 409 and nothing is written for it.
func TestSessionConsumerInvalidSessionIDIsRefused(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)

	refusal := rig.refusedSubscribe(t, `{"session_id":"ses.dotted","self_subscribed":true,"topics":[],"delivery":{"consumer":true,"epoch":"e"}}`)

	refusal.requireRefused(t, http.StatusConflict, "invalid_session_id")
	rig.requireNothingWritten(t, "ses.dotted")
}

// A registration carrying no delivery field asks for nothing this listener delivers. Nothing
// would deliver to it, so it is refused 409 and leaves no row, no entry and no consumer: the
// client learns it must ask for a consumer instead of waiting on a subscription of its own, and,
// since this body names no plugin either - every build before those fields - the refusal says so,
// nothing else in the answer saying which session process it was.
func TestSessionConsumerRegistrationWithoutDeliveryIsRefused(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)

	refusal := rig.refusedSubscribe(t, `{"session_id":"ses_plain","self_subscribed":true,"topics":["notifications.dispatch.issue.A.>"]}`)

	refusal.requireRefused(t, http.StatusConflict, "not_requested")
	if !strings.Contains(refusal.Error, "a client naming no plugin") {
		t.Fatalf("refusal %q does not say the client named no plugin", refusal.Error)
	}
	if _, err := rig.consumers.Info(context.Background(), "ses_plain"); !errors.Is(err, bus.ErrSessionConsumerNotFound) {
		t.Fatalf("consumer of ses_plain: %v, want none", err)
	}
	rig.requireNothingWritten(t, "ses_plain")
}

// A registration that carries delivery and asks for no consumer is refused the same way.
func TestSessionConsumerRegistrationAskingForNoConsumerIsRefused(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)

	refusal := rig.refusedSubscribe(t, `{"session_id":"ses_no_ask","self_subscribed":true,"topics":[],"delivery":{"consumer":false,"epoch":"e"}}`)

	refusal.requireRefused(t, http.StatusConflict, "not_requested")
	rig.requireNothingWritten(t, "ses_no_ask")
}

// The floor a client is dated against rises with each release that changes what a client must do,
// so the comparison has to hold for floors this repository has not reached yet. Comparing each
// part as text is the bug this table exists to catch: it calls "9" above "16" and "10" below "9",
// which dates a two-year-old build as current and a current one as too old. The cases below are
// the ones a refusal table pinned to the floor 14.1.0 cannot write.
func TestVersionAtLeastComparesEachPartAsANumber(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		version string
		floor   string
		want    bool
	}{
		// A minor of two digits is above a single-digit floor, which a comparison made as text
		// gets backwards.
		{version: "14.10.0", floor: "14.9.0", want: true},
		{version: "16.10.0", floor: "16.6.0", want: true},
		// As text "9" sorts above "16", so that comparison calls a two-year-old build current.
		{version: "9.0.0", floor: "16.6.0", want: false},
		// A prerelease of a release carries that release's behaviour: the suffix is cut off the
		// part rather than making the build undatable.
		{version: "14.1.0-rc.1", floor: "14.1.0", want: true},
		// A patch above the floor's does not make up for a minor below it.
		{version: "14.0.9", floor: "14.1.0", want: false},
		// A build that is no version at all cannot be dated, and the refusal then names the
		// upgrade.
		{version: "source", floor: "14.1.0", want: false},
		// A version missing its patch part is not one this listener can date either.
		{version: "14.1", floor: "14.1.0", want: false},
	} {
		t.Run(c.version+" against "+c.floor, func(t *testing.T) {
			if got := versionAtLeast(c.version, c.floor); got != c.want {
				t.Fatalf("versionAtLeast(%q, %q) = %t, want %t", c.version, c.floor, got, c.want)
			}
		})
	}
}

// A session that receives nothing reads why in its own transcript, from this refusal, so the
// refusal has to say what that session's own client must do. A pi-envoy older than consumer
// delivery, or one whose build this listener cannot date, is told the release to update to; any
// other client is told to send the field. Each answer names what the client registered as. A
// pi-envoy at or above that release is never refused for want of the field: it is given a consumer
// as if it had asked (TestANewOldPluginSessionRegistersAfterAFailedFirstPass).
func TestSessionConsumerRefusalSaysWhatTheClientMustDo(t *testing.T) {
	t.Parallel()
	const (
		update = "update @sjawhar/pi-envoy to 14.1.0 or later"
		field  = "update this client to a build that sends that field"
	)
	for _, c := range []struct {
		name      string
		sessionID string
		client    string
		want      []string
		unwanted  string
	}{
		{
			name:      "a pi-envoy older than consumer delivery",
			sessionID: "ses_old_plugin",
			client:    `"plugin":"@sjawhar/pi-envoy","plugin_version":"14.0.0"`,
			want:      []string{update, "@sjawhar/pi-envoy 14.0.0"},
			unwanted:  field,
		},
		{
			// 8 sorts above 14 as text, so a comparison made part by part as strings would call
			// this release current and give a session on a two-year-old plugin a consumer it
			// reads no frame of. The tag pi-envoy-v8.14.1 exists.
			name:      "a released pi-envoy whose major sorts above the floor as text",
			sessionID: "ses_text_sorted_plugin",
			client:    `"plugin":"@sjawhar/pi-envoy","plugin_version":"8.14.1"`,
			want:      []string{update, "@sjawhar/pi-envoy 8.14.1"},
			unwanted:  field,
		},
		{
			name:      "a pi-envoy whose build is no version at all",
			sessionID: "ses_unparsed_plugin",
			client:    `"plugin":"@sjawhar/pi-envoy","plugin_version":"source"`,
			want:      []string{update, "@sjawhar/pi-envoy source"},
			unwanted:  field,
		},
		{
			name:      "a client naming a package and no version",
			sessionID: "ses_no_version",
			client:    `"plugin":"@sjawhar/pi-envoy"`,
			want:      []string{update, "@sjawhar/pi-envoy, which names no version"},
			unwanted:  field,
		},
		{
			name:      "another plugin at a bundle commit",
			sessionID: "ses_other_plugin",
			client:    `"plugin":"@sjawhar/claude-envoy","plugin_version":"68de3e90c155"`,
			want:      []string{field, "@sjawhar/claude-envoy 68de3e90c155", "an Oh My Pi session needs @sjawhar/pi-envoy 14.1.0 or later"},
			unwanted:  update,
		},
		{
			name:      "a client naming a version and no package",
			sessionID: "ses_no_package",
			client:    `"plugin_version":"16.5.0"`,
			want:      []string{field, "a client naming version 16.5.0 and no package"},
			unwanted:  update,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			rig := newSessionConsumerRig(t)

			refusal := rig.refusedSubscribe(t, `{"session_id":"`+c.sessionID+`","self_subscribed":true,"topics":[],`+c.client+`}`)

			refusal.requireRefused(t, http.StatusConflict, "not_requested")
			for _, want := range c.want {
				if !strings.Contains(refusal.Error, want) {
					t.Fatalf("refusal %q names no %q", refusal.Error, want)
				}
			}
			if strings.Contains(refusal.Error, c.unwanted) {
				t.Fatalf("refusal %q names %q, which is another client's remedy", refusal.Error, c.unwanted)
			}
			rig.requireNothingWritten(t, c.sessionID)
		})
	}
}

func TestSessionConsumerUnsubscribeShrinksTheFilter(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const sessionID = "ses_shrink"
	rig.subscribe(t, `{"session_id":"ses_shrink","self_subscribed":true,
		"topics":["notifications.dispatch.issue.A.>","notifications.dispatch.issue.B.>"],"delivery":{"consumer":true,"epoch":"e"}}`)

	rig.post(t, "/v1/interests/unsubscribe", `{"session_id":"ses_shrink","topics":["notifications.dispatch.issue.B.>"]}`)

	want := []string{"notifications.agent.*." + sessionID, "notifications.agent." + sessionID, "notifications.dispatch.issue.A.>"}
	if got := rig.filters(t, sessionID); !slices.Equal(got, want) {
		t.Fatalf("consumer filters after the unsubscribe %v, want %v", got, want)
	}
}

func TestSessionConsumerRoleClaimKeepsConsumerDelivery(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	rig.subscribe(t, `{"session_id":"ses_claimant","topics":[],"delivery":{"consumer":true,"epoch":"epoch-7"}}`)

	rig.post(t, "/v1/roles/set", `{"session_id":"ses_claimant","role":"session-consumer-claim"}`)

	entry := rig.entry(t, "ses_claimant")
	if entry.Delivery != session.DeliveryConsumer || entry.Epoch != "epoch-7" || !entry.SelfSubscribed || entry.MachineID != "test-machine" {
		t.Fatalf("session entry after the role claim %+v, want consumer delivery at epoch-7, self-subscribed, on test-machine", entry)
	}
}

// A role claim's refresh over a session whose record the bucket no longer holds writes the
// machine, the self-subscription, the claim token's projects and a stamped UpdatedAt and nothing
// else (session.SessionRegistry.PutClearingGap), no delivery set. The claim route reads the claimant
// through the cache (session.SessionRegistry.Get), so it reaches that write when the bucket lost
// the record with no delete marker, as its maximum age removes one, while the cache still holds it.
// A message sent to the session meanwhile is held on its consumer, neither delivered elsewhere nor
// acknowledged away: the relay stops for a record that is not on consumer delivery
// (sessionRelays.wanted), and the session's next heartbeat writes its full record and the relay
// delivers the message then, once.
//
// Control: a relay that reads the bare record as final - it goes on relaying a record that names
// its machine whatever the record's delivery, and acknowledges undelivered each frame of a session
// whose record records no consumer delivery - takes the message off the consumer, and the session
// never receives it after the heartbeat.
func TestARoleClaimOverAMissingRecordHoldsAMessageUntilTheHeartbeat(t *testing.T) {
	t.Parallel()
	rig := newRelayRig(t)
	const sessionID = "ses_claim_over_missing"
	agent := contracts.LegacyAgentSubject(sessionID)
	standIn := startSessionStandIn(t, rig.url, sessionID, answerDone)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	// The relay is pulling: a message stored now reaches the session, which answers it.
	first, firstSeq := rig.storeEvent(t, agent)
	requireFrames(t, standIn.collect(t, 1, 5*time.Second), first)

	// The record leaves the bucket with no delete marker, as the bucket's maximum age removes one
	// (a purge of the key's subject on the bucket's stream, which a KV bucket's DenyDelete leaves
	// allowed), so the watcher hears nothing and the cache still holds it.
	if err := rig.harness.client.JS().PurgeStream("KV_"+bus.SessionBucket, &natsgo.StreamPurgeRequest{Subject: testnats.KVSubject(bus.SessionBucket, sessionID)}); err != nil {
		t.Fatalf("remove the record of %s from the bucket: %v", sessionID, err)
	}
	if entry := rig.entry(t, sessionID); entry.Delivery != session.DeliveryConsumer {
		t.Fatalf("precondition: the cache reads %s as %+v, want the registration on consumer delivery", sessionID, entry)
	}

	rig.post(t, "/v1/roles/set", `{"session_id":"`+sessionID+`","role":"claim-over-missing"}`)
	waitFor(t, "the cache to read the claim's bare record of "+sessionID, func() bool {
		entry, err := rig.harness.sessions.Get(sessionID)
		return err == nil && entry.Delivery == ""
	})
	bare := rig.entry(t, sessionID)
	if bare.MachineID != "test-machine" || !bare.SelfSubscribed || bare.Epoch != "" || bare.ConsumerStart != 0 || bare.Title != "" {
		t.Fatalf("the claim over the missing record wrote %+v, want test-machine, self-subscribed and no delivery set", bare)
	}
	// The relay stops for the bare record: its hand-over line is written once the run has returned.
	stopped, _ := relayHandOverLines(relayCancelNotOurs)
	if !testwait.Holds(5*time.Second, 20*time.Millisecond, func() bool {
		return len(linesIn(rig.harness.logs.String(), stopped, map[string]any{"session_id": sessionID, "reason": relayCancelNotOurs.String()})) > 0
	}) {
		t.Errorf("the relay of %s did not stop for the bare record within 5 s", sessionID)
	}

	sent, _ := rig.storeEvent(t, agent)
	standIn.none(t, time.Second)
	rig.awaitPending(t, sessionID, 1)

	// The heartbeat, carrying the resume point of the last frame the session received.
	rig.subscribe(t, `{"session_id":"`+sessionID+`","self_subscribed":true,"topics":[],
		"delivery":{"consumer":true,"epoch":"epoch-1","resume":{"stream_id":"`+rig.streamID(t)+`","seq":`+jsonUint(firstSeq)+`}}}`)
	if entry := rig.entry(t, sessionID); entry.Delivery != session.DeliveryConsumer {
		t.Fatalf("the heartbeat left the record %+v, want consumer delivery", entry)
	}
	requireFrames(t, standIn.collect(t, 1, 5*time.Second), sent)
	standIn.none(t, time.Second)
}

// recordingRelay records what the session-consumer manager tells the relay.
type recordingRelay struct {
	mu    sync.Mutex
	calls []string
}

func (r *recordingRelay) registered(sessionID string, epochChanged bool, _ uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	call := sessionID + " same epoch"
	if epochChanged {
		call = sessionID + " new epoch"
	}
	r.calls = append(r.calls, call)
}

func TestSessionConsumerRegistrationTellsTheRelayWhenTheEpochChanges(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	relay := &recordingRelay{}
	rig.deps.consumers.relay = relay
	body := func(epoch string) string {
		return `{"session_id":"ses_epoch","self_subscribed":true,"topics":[],"delivery":{"consumer":true,"epoch":"` + epoch + `"}}`
	}

	rig.subscribe(t, body("first"))
	rig.subscribe(t, body("first"))
	rig.subscribe(t, body("second"))
	// A registration the listener refuses tells the relay nothing: it holds no consumer to relay.
	rig.refusedSubscribe(t, `{"session_id":"ses_epoch_refused","self_subscribed":true,"topics":[]}`)

	want := []string{"ses_epoch new epoch", "ses_epoch same epoch", "ses_epoch new epoch"}
	relay.mu.Lock()
	defer relay.mu.Unlock()
	if !slices.Equal(relay.calls, want) {
		t.Fatalf("relay heard %v, want %v", relay.calls, want)
	}
}

// TestAHubRoleClaimSendsNoRelayResume: the resume a role claim's refresh sends is gated to the edge
// (sessionDelivery.resumeHeld, heldProjects). On a hub heldProjects is false, so a claim tells the
// relay nothing, and nothing is lost: a hub run ends for want of a consumer or a grant
// (restartFailed), which a claim cannot cure, and a session the claim moves here has no run, which
// apply starts on the entry's change. The edge side, where the resume does fire, is
// TestAnEdgeRoleClaimResumesARelayRunThatEndedForWantOfAnAdmission.
func TestAHubRoleClaimSendsNoRelayResume(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	relay := &recordingRelay{}
	rig.deps.consumers.relay = relay
	const sessionID = "ses_hub_claim"
	rig.subscribe(t, `{"session_id":"`+sessionID+`","self_subscribed":true,"topics":[],"delivery":{"consumer":true,"epoch":"first"}}`)
	// The registration told the relay; forget it, so the claim below is weighed alone.
	relay.mu.Lock()
	relay.calls = nil
	relay.mu.Unlock()
	rig.post(t, "/v1/roles/set", `{"session_id":"`+sessionID+`","role":"hub-claim-role"}`)
	relay.mu.Lock()
	defer relay.mu.Unlock()
	if len(relay.calls) != 0 {
		t.Fatalf("a hub role claim told the relay %v, want nothing (the resume is gated to the edge)", relay.calls)
	}
}

// lockUsers is how many callers hold or wait for sessionID's consumer lock.
func lockUsers(locks *sessionLocks, sessionID string) int {
	locks.mu.Lock()
	defer locks.mu.Unlock()
	if held := locks.locks[sessionID]; held != nil {
		return held.users
	}
	return 0
}

// awaitLockUsers waits for exactly n callers to hold or wait for sessionID's consumer lock.
func awaitLockUsers(t *testing.T, locks *sessionLocks, sessionID string, n int) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("%d callers to hold or wait for the consumer lock of %s", n, sessionID), func() (int, bool) {
		users := lockUsers(locks, sessionID)
		return users, users == n
	})
}

// followWhileLocked stores topic as sessionID's interest and sets its consumer's filter to it, as a
// registration following topic does under the session's consumer lock, which the caller holds.
func followWhileLocked(t *testing.T, rig *sessionConsumerRig, sessionID, topic string) {
	t.Helper()
	if _, err := rig.harness.registry.Upsert(store.Interest{SessionID: sessionID, MachineID: "test-machine"}, []string{topic}); err != nil {
		t.Fatalf("store %s's interest in %s: %v", sessionID, topic, err)
	}
	if err := rig.deps.consumers.consumers.UpdateFilter(context.Background(), sessionID, sessionConsumerFilter(sessionID, []string{topic})); err != nil {
		t.Fatalf("set the filter of %s's consumer: %v", sessionID, err)
	}
}

// requireFilters fails the test unless sessionID's consumer filters on its agent subject and
// topics, and nothing else, each in every form a reader takes it in (bus.SessionConsumerFilters):
// the stored topics as they stood when that filter was last written.
func requireFilters(t *testing.T, rig *sessionConsumerRig, sessionID string, topics ...string) {
	t.Helper()
	want := bus.SessionConsumerFilters(append([]string{contracts.LegacyAgentSubject(sessionID)}, topics...))
	if got := rig.filters(t, sessionID); !slices.Equal(got, want) {
		t.Fatalf("the consumer of %s filters on %v, want %v: the stored topics as they stood when its filter was last written", sessionID, got, want)
	}
}

// postAsync posts body to path on rig's routes on a goroutine of its own and returns the channel
// its status arrives on.
func postAsync(rig *sessionConsumerRig, path, body string) <-chan int {
	status := make(chan int, 1)
	go func() {
		recorder := httptest.NewRecorder()
		rig.mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
		status <- recorder.Code
	}()
	return status
}

// A registration sets its consumer's filter to the session's stored topics as they stand under the
// session's consumer lock, not as it stored them: a registration that waited for the lock while
// another call stored a newer topic set and wrote its filter does not put its older set back over
// it.
func TestSessionConsumerRegistrationWritesTheTopicsStoredWhenItHoldsTheLock(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const sessionID = "ses_register_stale"
	const followed = "notifications.dispatch.issue.REGISTERSTALE.>"
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	// Neither the route budget nor its consumer call budget runs down while the test holds
	// the lock to write a newer row and filter.
	freezeRegistrationBudgets(rig.deps)

	unlock := sync.OnceFunc(rig.deps.consumers.locks.lock(sessionID))
	defer unlock()
	answered := postAsync(rig, "/v1/interests/subscribe", consumerRegistration(sessionID, "epoch-1"))
	// The registration has stored its topics, none, and waits for the lock to write its filter.
	awaitLockUsers(t, &rig.deps.consumers.locks, sessionID, 2)
	followWhileLocked(t, rig, sessionID, followed)
	unlock()
	if status := testwait.Receive(t, "the registration waiting for the consumer lock to answer", answered); status != http.StatusOK {
		t.Fatalf("the registration answered %d, want 200", status)
	}

	requireFilters(t, rig, sessionID, followed)
}

// An unsubscribe sets the consumer's filter to the session's stored topics as they stand under the
// session's consumer lock, not as it read them before it took the lock: a registration that stored
// a topic and wrote its filter while the unsubscribe waited keeps that topic.
func TestSessionConsumerUnsubscribeWritesTheTopicsStoredWhenItHoldsTheLock(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	const sessionID = "ses_refollow_stale"
	const dropped = "notifications.dispatch.issue.REFOLLOWDROPPED.>"
	const followed = "notifications.dispatch.issue.REFOLLOWSTALE.>"
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1", dropped))
	freezeRegistrationBudgets(rig.deps)

	unlock := sync.OnceFunc(rig.deps.consumers.locks.lock(sessionID))
	defer unlock()
	answered := postAsync(rig, "/v1/interests/unsubscribe", `{"session_id":"`+sessionID+`","topics":["`+dropped+`"]}`)
	// The unsubscribe has removed its topic and waits for the lock to write the filter.
	awaitLockUsers(t, &rig.deps.consumers.locks, sessionID, 2)
	followWhileLocked(t, rig, sessionID, followed)
	unlock()
	if status := testwait.Receive(t, "the unsubscribe waiting for the consumer lock to answer", answered); status != http.StatusOK {
		t.Fatalf("the unsubscribe answered %d, want 200", status)
	}

	requireFilters(t, rig, sessionID, followed)
}

// A relay restart that begins while a registration is between its filter and its interest row
// waits for that row: the registration holds the session's consumer lock from the one to the other
// (registerPass), so the restart rebuilds the filter from the row the registration wrote and
// never from the row it was about to replace. Without the lock, a restart in that window sets the
// filter back to a row without the topic the registration is answered 200 for, and the
// registration's own repair after its entry (confirmRegistered, which registerPass calls before
// the registration answers) reads the newest row and sets the filter back to what that row
// builds; in this rig a message stored on the topic while the filter lacked it is still the
// consumer's once the filter holds the topic again. So the row passes while the lock or that
// repair holds: it fails on a fault of the lock only when the repair is gone too, and then at
// requireFilters, not at awaitHeld, which fails only on a message the consumer does not hold, such
// as one stored outside its filter.
func TestSessionConsumerRegistrationHoldsTheLockFromItsFilterToItsRow(t *testing.T) {
	t.Parallel()
	// Unowned: this task relays nothing, so the restart below is the session's only one and the
	// filter it leaves is the filter this case reads.
	rig := newRelayRigUnowned(t, relayPauseFirst, relayPauseMax)
	const sessionID = "ses_register_row_lock"
	const followed = "notifications.dispatch.issue.ROWLOCK.>"
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	freezeRegistrationBudgets(rig.deps)

	// The restart runs on a goroutine of its own because under the fix it waits for the lock this
	// hook is called under, which a call made here would wait for for ever.
	restarted := make(chan struct{})
	started := false
	rig.deps.consumers.afterRegisterFilter = func() {
		if started {
			return
		}
		started = true
		go func() {
			defer close(restarted)
			if _, pull, _ := rig.relays.restart(testwait.Context(t), &relayRun{sessionID: sessionID}); pull != nil {
				pull.Stop()
			}
		}()
		// The registration leaves this window only once the restart has reached it: waiting for
		// the lock (two callers) with the fix, and done with it without one, which is the drop
		// this case is about.
		awaitLockWaitOrDone(t, &rig.deps.consumers.locks, sessionID, restarted, "the relay restart")
	}
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1", followed))
	rig.deps.consumers.afterRegisterFilter = nil
	testwait.Receive(t, "the relay restart to finish", restarted)

	requireFilters(t, rig.sessionConsumerRig, sessionID, followed)
	// A message on the topic the restart would have dropped is the consumer's to deliver. The
	// restart's pull may still stand at the server and take it, so what is read is what the
	// consumer holds, pending or delivered (awaitHeld), not its pending count.
	rig.store(t, "notifications.dispatch.issue.ROWLOCK.comment")
	rig.awaitHeld(t, sessionID, 1)
}

func deliveredMetrics(t *testing.T, harness listenerDeliveryHarness) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	harness.metrics.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return recorder.Body.String()
}

// A consumer-delivery session's stored messages wait in its consumer, so the durable path
// acknowledges them with nothing pushed and nothing reported, on its agent subject and on a
// followed topic alike. On the agent subject the session's record alone decides: an entry the
// previous build left for a session on the core path, portless and on no consumer, is a record
// too, so its message is acknowledged the same way and reports nothing; the consumer the
// session's next registration starts delivers it. The probe's own control is an exception this
// test publishes on a lane it reads, so a silent probe is the listener's silence and not a deaf
// probe's.
func TestSessionConsumerMessageRaisesNoExceptionOnTheDurablePath(t *testing.T) {
	t.Parallel()
	rig := newSessionConsumerRig(t)
	exceptions := subscribeExceptionFrames(t, rig.harness.client, bus.ExceptionTopicPrefix+">")
	if err := rig.harness.sessions.Put("ses_core_only", session.SessionEntry{SelfSubscribed: true, MachineID: "test-machine"}); err != nil {
		t.Fatalf("write the entry of a session the previous build left on the core path: %v", err)
	}
	rig.harness.handler(&natsgo.Msg{Data: marshalListenerEnvelope(t, listenerTestEnvelope(contracts.LegacyAgentSubject("ses_core_only"), "core-only"))})

	rig.subscribe(t, `{"session_id":"ses_relayed","topics":["notifications.dispatch.issue.R.>"],"delivery":{"consumer":true,"epoch":"e"}}`)
	rig.harness.handler(&natsgo.Msg{Data: marshalListenerEnvelope(t, listenerTestEnvelope(contracts.LegacyAgentSubject("ses_relayed"), "relayed-agent"))})
	rig.harness.handler(&natsgo.Msg{Data: marshalListenerEnvelope(t, listenerTestEnvelope("notifications.dispatch.issue.R.comment", "relayed-topic"))})

	if got := exceptionFramesThroughMarker(t, rig.harness.client, exceptions, "notifications.dispatch.issue.R.control"); len(got) != 0 {
		t.Fatalf("the handler raised %d exceptions for consumer-delivery messages, want none: %+v", len(got), got)
	}
	if body := deliveredMetrics(t, rig.harness); !strings.Contains(body, `test_messages_delivered{delivery_status="skipped"} 3`) {
		t.Fatalf("delivery metrics %s, want three skipped", body)
	}
}

// listenerGrantBeforeSessionConsumers is the listener's grant as a hub carries it before session
// consumers (infra/core ListenerPermissions without their entries) for machine test-machine.
func listenerGrantBeforeSessionConsumers() []string {
	durable := bus.ListenerDurable("test-machine")
	allow := []string{
		bus.NotificationTopicPrefix + ">",
		"$JS.API.STREAM.INFO." + bus.Stream,
		"$JS.API.STREAM.CREATE." + bus.Stream,
		"$JS.API.STREAM.UPDATE." + bus.Stream,
		"$JS.API.STREAM.MSG.GET." + bus.Stream,
		"$JS.API.CONSUMER.INFO." + bus.Stream + "." + durable,
		"$JS.API.CONSUMER.CREATE." + bus.Stream + "." + durable,
		"$JS.ACK." + bus.Stream + "." + durable + ".>",
		"$JS.API.INFO",
	}
	for _, bucket := range []string{bus.InterestBucket, bus.RoleClaimBucket, bus.SessionBucket, bus.CIStateBucket} {
		allow = append(allow, bucketGrant(bucket)...)
	}
	return append(allow, "$JS.API.STREAM.PURGE.KV_"+bus.InterestBucket)
}

// On a hub whose grant predates session consumers, a registration that asks for one is refused
// 503 no_grant, logged once however many sessions ask, and writes nothing: no interest row and no
// session entry, so the listener neither fans a message out to a session it cannot reach nor
// reports one as live. The grant is the negative control: the same registration on a hub that
// carries session consumers is answered consumer (the tests above).
func TestSessionConsumerWithoutTheGrantIsRefusedAndWritesNothing(t *testing.T) {
	t.Parallel()
	seed, public := testnats.User(t)
	grant := testnats.StartNkeyGranted(t, public, listenerGrantBeforeSessionConsumers()...)
	credentials := []bus.ConnectOption{bus.WithEnvironment(testnats.SeedOnly(seed))}
	client, err := bus.ConnectOwningStream([]string{grant.URL}, bus.WithReplicas(1), credentials[0])
	if err != nil {
		t.Fatalf("connect the listener's user: %v", err)
	}
	t.Cleanup(client.Close)
	rig := newSessionConsumerRigWithConnections(t, client, grant.URL, grant.URL, credentials, credentials)

	first := rig.refusedSubscribe(t, `{"session_id":"ses_ungranted","self_subscribed":true,"topics":["notifications.dispatch.issue.U.>"],"delivery":{"consumer":true,"epoch":"e"}}`)
	second := rig.refusedSubscribe(t, `{"session_id":"ses_ungranted_too","self_subscribed":true,"topics":[],"delivery":{"consumer":true,"epoch":"e"}}`)

	for _, refusal := range []subscribeRefusal{first, second} {
		refusal.requireRefused(t, http.StatusServiceUnavailable, "no_grant")
	}
	if lines := strings.Count(rig.harness.logs.String(), "every registration is refused until the grant carries them"); lines != 1 {
		t.Fatalf("the missing grant was logged %d times, want once:\n%s", lines, rig.harness.logs.String())
	}
	// Every other path that meets the refusal belongs to the same episode: a consumer delete,
	// the deregistration's and the sweep's, writes no line of its own while the backoff stands
	// (sessionDelivery.deleteConsumer), where one per delete is what a hub whose user may not
	// manage session consumers at all would otherwise carry.
	if rig.deps.consumers.deleteConsumer(context.Background(), rig.deps, "ses_ungranted_gone", nil) {
		t.Fatal("the delete of ses_ungranted_gone's consumer reported the consumer gone; this user may make no session consumer call at all")
	}
	if lines := strings.Count(rig.harness.logs.String(), "every registration is refused until the grant carries them"); lines != 1 {
		t.Fatalf("the missing grant was logged %d times once a delete had met it too, want once:\n%s", lines, rig.harness.logs.String())
	}
	if lines := strings.Count(rig.harness.logs.String(), "session consumer delete failed"); lines != 0 {
		t.Fatalf("the delete wrote %d failure lines of its own, want none: the episode's one warning is the whole of it\n%s", lines, rig.harness.logs.String())
	}
	rig.requireNothingWritten(t, "ses_ungranted")
	rig.requireNothingWritten(t, "ses_ungranted_too")
}

// cappedNotificationStream creates the notifications stream on the server uri names, carrying its
// own subjects, the stream's identity and at most limit consumers, for a case that needs a stream
// the server refuses the next consumer create on.
//
// Nothing reconciles that stream afterwards: a start that owns it (bus.ConnectOwningStream) raises
// MaxConsumers to the cap the binary compiles, 24000, on every server at or above the floor the
// bus names (streamMaxConsumersFloor, nats-server v2.12.5, and this module's in-process server is
// v2.15.1), so the cap holds only while no owning client runs against it. A case that needs a
// capped stream therefore connects with bus.Connect, which owns and reconciles nothing, and the
// create below carries every setting such a start would have written that the case reads: the
// subjects, and the identity a consumer registration answers with and is refused without
// (bus.StreamIDMetadataKey, bus.SessionConsumers.StreamID). The cap is carried by the create
// rather than written after it because a create takes it on every nats-server, while an update
// that changes it needs that floor.
func cappedNotificationStream(t *testing.T, uri string, limit int) {
	t.Helper()
	conn := testnats.Connect(t, uri)
	defer conn.Close()
	js, err := conn.JetStream()
	if err != nil {
		t.Fatalf("open JetStream to create the capped stream: %v", err)
	}
	if _, err := js.AddStream(&natsgo.StreamConfig{
		Name:         bus.Stream,
		Subjects:     bus.StreamCarriedSubjects(),
		Retention:    natsgo.LimitsPolicy,
		Discard:      natsgo.DiscardNew,
		Storage:      natsgo.FileStorage,
		MaxConsumers: limit,
		Metadata:     map[string]string{bus.StreamIDMetadataKey: id.New()},
	}); err != nil {
		t.Fatalf("create %s holding at most %d consumers: %v", bus.Stream, limit, err)
	}
}

// fillConsumerLimit creates durable consumers on the stream until it holds limit of them, so the
// next create the server is sent is one it refuses at the cap.
func fillConsumerLimit(t *testing.T, client *bus.Client, limit int) {
	t.Helper()
	js := client.JS()
	for filler := 0; ; filler++ {
		info, err := js.StreamInfo(bus.Stream)
		if err != nil {
			t.Fatalf("read %s: %v", bus.Stream, err)
		}
		if info.State.Consumers >= limit {
			return
		}
		name := fmt.Sprintf("filler-%d", filler)
		if _, err := js.AddConsumer(bus.Stream, &natsgo.ConsumerConfig{Durable: name, AckPolicy: natsgo.AckExplicitPolicy}); err != nil {
			t.Fatalf("create the consumer %s that fills the stream to its cap: %v", name, err)
		}
	}
}

// A stream holding as many consumers as its max_consumers allows makes the server refuse the
// create of the next session's consumer, and a session receives only from its own consumer. So
// the registration is refused 503 consumer_limit, the refusal names the stream and the cap - the
// one thing an operator reading the session's transcript can change - and nothing is written: no
// interest row, no session entry, no consumer. The session whose consumer the stream already
// holds is answered consumer delivery after that refusal: the cap refuses creates alone, which is
// why this refusal takes no listener-wide backoff as no_grant does.
func TestSessionConsumerAtTheStreamsConsumerLimitIsRefusedAndWritesNothing(t *testing.T) {
	t.Parallel()
	const limit = 8
	url := testnats.URL(t)
	cappedNotificationStream(t, url, limit)
	// bus.Connect, not bus.ConnectOwningStream: an owning client's start raises the cap to the
	// 24000 the binary compiles, on a server at or above the floor as this one is, and the
	// server then refuses no create at all (cappedNotificationStream).
	client, err := bus.Connect([]string{url})
	if err != nil {
		t.Fatalf("connect the listener: %v", err)
	}
	t.Cleanup(client.Close)
	rig := newSessionConsumerRigOn(t, client, url)
	const held = `{"session_id":"ses_under_cap","self_subscribed":true,"topics":[],"delivery":{"consumer":true,"epoch":"e"}}`
	rig.subscribe(t, held)
	fillConsumerLimit(t, client, limit)

	refusal := rig.refusedSubscribe(t, `{"session_id":"ses_capped","self_subscribed":true,"topics":["notifications.dispatch.issue.CAP.>"],"delivery":{"consumer":true,"epoch":"e"}}`)

	refusal.requireRefused(t, http.StatusServiceUnavailable, "consumer_limit")
	for _, named := range []string{bus.Stream, "max_consumers", "ses_capped"} {
		if !strings.Contains(refusal.Error, named) {
			t.Fatalf("the refusal %q does not name %s", refusal.Error, named)
		}
	}
	if _, err := rig.consumers.Info(context.Background(), "ses_capped"); !errors.Is(err, bus.ErrSessionConsumerNotFound) {
		t.Fatalf("consumer of ses_capped: %v, want none", err)
	}
	rig.requireNothingWritten(t, "ses_capped")
	if answer := rig.subscribe(t, held); answer.Delivery == nil || answer.Delivery.Mode != deliveryModeConsumer {
		t.Fatalf("the registration of ses_under_cap, whose consumer the stream holds, was answered %s, want consumer delivery", answer.raw)
	}
}

// A portless session, which every Oh My Pi and Claude Code session is, is delivered its stored
// message by its relay and by nothing else: both frames arrive on the session's relay subject,
// and the durable path, reading the same copies off the stream, pushes nothing, raises no
// exception and acknowledges both as skipped.
func TestSessionConsumerPortlessSessionIsDeliveredByItsRelayAlone(t *testing.T) {
	t.Parallel()
	rig := newRelayRig(t)
	sessionID := "ses_portless_" + id.New()
	agentSubject := contracts.LegacyAgentSubject(sessionID)
	topic := "notifications.dispatch.issue.PORTLESS-" + id.New() + ".comment"
	standIn := startSessionStandIn(t, rig.url, sessionID, answerDone)
	exceptions := subscribeExceptionFrames(t, rig.harness.client, bus.ExceptionTopicPrefix+">")
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1", topic))
	// The rig's one client holds one subscription, so the durable of this test reads the agent
	// subject off the stream, bound before the message is stored as the listener's own durable
	// is, and the followed topic's copy is handed to the same handler below.
	durable := "listener-portless-" + id.New()
	bindTestDurable(t, rig, durable, agentSubject)

	agent, agentSeq := rig.storeEvent(t, agentSubject)
	followed, _ := rig.storeEvent(t, topic)
	rig.harness.handler(&natsgo.Msg{Subject: topic, Data: marshalListenerEnvelope(t, followed)})

	requireFrames(t, standIn.receive(t, 2), agent, followed)
	awaitSkipped(t, rig.harness, 2)
	// The skip metric can be visible before the durable finishes publishing an exception.
	// The server's ack floor proves the asynchronous handler has finished before the marker.
	awaitFanoutFinished(t, rig, durable, agentSeq)
	if got := exceptionFramesThroughMarker(t, rig.harness.client, exceptions, topic); len(got) != 0 {
		t.Fatalf("the durable path raised %d exceptions for a relayed session, want none: %+v", len(got), got)
	}
	rig.noneThroughMarker(t, standIn, sessionID)
}

// awaitSkipped waits for the durable path to count want messages as skipped.
func awaitSkipped(t *testing.T, harness listenerDeliveryHarness, want int) {
	t.Helper()
	line := fmt.Sprintf(`test_messages_delivered{delivery_status="skipped"} %d`, want)
	testwait.Until(t, "delivery metrics to contain "+line, func() (string, bool) {
		body := deliveredMetrics(t, harness)
		return body, strings.Contains(body, line)
	})
}

// The threshold the server removes an idle session consumer after is the deployment's own, not
// the compiled floor: the listener derives it from the windows its own session registry runs
// with and gives it to the session-consumer connection before that connection creates
// anything. On a deployment whose session bucket keeps a record far longer than its gone
// horizon, that record's life is what the sweep waits on, so the threshold must stand above
// the bucket's age plus a reaper pass and a sweep pass - a consumer the server removed first
// would take with it the only record of where that session's delivery stopped. Every consumer
// the listener creates carries the value, which is what the rig's own connection is opened
// with (newSessionConsumerRigOn, as main opens it).
//
// That the arithmetic above the three windows is right is bus.InactiveThresholdFor's own row
// (internal/bus), and that a connection hands its threshold to every consumer is
// bus.ConnectSessionConsumers's own row; what this row is about is the listener handing it its
// own windows.
func TestTheListenerDerivesItsInactiveThresholdFromItsOwnWindows(t *testing.T) {
	t.Parallel()
	// A bucket that keeps a record for well past the horizon, as a deployment that raised
	// ENVOY_SESSION_MAX_AGE has.
	const (
		bucketAge = 2 * time.Hour
		horizon   = time.Minute
	)
	rig := newSessionConsumerRig(t,
		session.WithSessionTTL(bucketAge),
		session.WithSessionLiveWindow(horizon),
		session.WithSessionGoneHorizon(horizon),
	)
	if ttl := rig.harness.sessions.TTL(); ttl != bucketAge {
		t.Fatalf("the rig's session bucket keeps a record for %s, want %s: this row needs an age above its gone horizon", ttl, bucketAge)
	}

	// The derivation the rig's connection was opened with, read from the same windows and the
	// same two intervals a deployment that sets neither runs.
	threshold := inactiveThresholdFor(rig.harness.sessions, defaultSessionReapInterval, defaultSessionConsumerSweepInterval)

	if bound := bucketAge + defaultSessionReapInterval + defaultSessionConsumerSweepInterval; threshold <= bound {
		t.Fatalf("the inactive threshold is %s, want it above this deployment's sweep bound %s: a record kept %s, the reaper's pass %s, the sweep's pass %s",
			threshold, bound, bucketAge, defaultSessionReapInterval, defaultSessionConsumerSweepInterval)
	}
	const sessionID = "ses_inactive_threshold"
	rig.subscribe(t, `{"session_id":"`+sessionID+`","self_subscribed":true,"topics":[],
		"delivery":{"consumer":true,"epoch":"e"}}`)
	info, err := rig.consumers.Info(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("read the consumer of %s: %v", sessionID, err)
	}
	if info.Config.InactiveThreshold != threshold {
		t.Fatalf("the consumer of %s carries an inactive threshold of %s, want the %s this listener's windows derive", sessionID, info.Config.InactiveThreshold, threshold)
	}
}
