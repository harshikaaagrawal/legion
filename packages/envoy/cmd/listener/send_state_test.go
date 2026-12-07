package main

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/kvwatch"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/listenerwire"
)

// sendStateSender is the session every send below names as its source, so no answer here turns on
// the sender's own record.
const sendStateSender = "ses_state_sender"

// knownSessionRig is a listener's /v1 routes over one NATS server with a session-consumer
// connection of its own (sessionConsumerRig), so a registration gets the consumer every
// registration needs, and with the known-session store open, as main wires the routes with every
// store open. clock is what that store stamps each record with and reads its 30-day retention and
// its refresh age against; a test moves it. The store's own goroutines read it too - its sweeper's
// marker pass, every kvchunk.MarkerGrace until the store stops - so it is a listenerClock, moved
// under a lock.
type knownSessionRig struct {
	*sessionConsumerRig
	known *session.KnownSessions
	url   string
	clock *listenerClock
}

// newKnownSessionRig is the rig on the test's account of the shared server, with options on the
// listener's client, whose JetStream requests wait to the shared give-up (answeredRequests) unless
// options set a wait of their own.
func newKnownSessionRig(t *testing.T, options ...bus.ConnectOption) *knownSessionRig {
	t.Helper()
	url := testnats.URL(t)
	client, err := bus.ConnectOwningStream([]string{url}, append([]bus.ConnectOption{bus.WithReplicas(1), answeredRequests(t)}, options...)...)
	if err != nil {
		t.Fatalf("connect the listener: %v", err)
	}
	t.Cleanup(client.Close)
	return newKnownSessionRigOn(t, client, url)
}

// newKnownSessionRigOn is newKnownSessionRig over a listener connected to a server the test chose,
// one whose grant it set among them. Its session registry (through newListenerDeliveryHarnessOn)
// and known-session store (session.WithKnownSessionServeWait) take the time left to the shared
// give-up, so no call its rows need answered ends at 10 s.
func newKnownSessionRigOn(t *testing.T, client *bus.Client, url string) *knownSessionRig {
	t.Helper()
	return newKnownSessionRigWith(t, client, url, nil)
}

// newKnownSessionRigWith is newKnownSessionRigOn with deliveryOptions on the rig's
// session-consumer connection (newSessionConsumerRigOnHarness), such as the bound on an
// acknowledgement of the resume record a stop's consumer delete writes over it
// (bus.SessionConsumers.Delete), and stores on the Open of its interest and role claim registry
// (newListenerDeliveryHarnessWith).
func newKnownSessionRigWith(t *testing.T, client *bus.Client, url string, deliveryOptions []bus.ConnectOption, stores ...store.OpenOption) *knownSessionRig {
	t.Helper()
	rig := &knownSessionRig{sessionConsumerRig: newSessionConsumerRigOnHarness(t, newListenerDeliveryHarnessWith(t, client, stores), url, url, nil, deliveryOptions), url: url, clock: &listenerClock{now: time.Now()}}
	rig.known = openKnownSessionsOn(t, client.Conn, rig.clock.Now, session.WithKnownSessionServeWait(untilGiveUp(t)))
	// The routes read the deps they were built over at each request, so the store set here is the
	// one every route below answers from. The confirmation record is the publish route's own, as
	// main wires it, for a role send.
	rig.deps.known = rig.known
	rig.deps.confirmed = newConfirmedRecord(t)
	return rig
}

// backgroundReadsHeld is how long a quiet rig's listener connection sends nothing of its own
// (newQuietKnownSessionRig): longer than any run of a row, which every lane that runs the package
// bounds by its -timeout (30m in envoy-go-race).
const backgroundReadsHeld = time.Hour

// newQuietKnownSessionRig is newKnownSessionRig on a listener connection that, once the rig is
// built, sends no request of its own within backgroundReadsHeld, so a row that counts what the
// connection sends (jetStreamAPIProbe) counts its route's requests alone, however long its window
// lasts. In production these reads come every few seconds, and a window longer than that, as a
// loaded machine makes 100 requests take, would count them against the route:
//
//   - each cache watcher on the connection (the interest registry's, its role claims', the session
//     registry's and the known-session store's) reads its bucket's stream every 2 s. Each is
//     replaced by one that reads the same bucket into the same cache (replaceWatcher) and arms its
//     stream probe backgroundReadsHeld after each read (kvwatch.WithStreamProbeInterval), which
//     spaces by as much the reads the gate on delivered records may send; the completed read's own
//     check is its last. The role claim watcher's scheduled read of its bucket, a minute after each
//     read, is left out.
//   - the bus client reads the event stream's info every 30 s (its keeper) and every 60 s (its read
//     of the deployed subjects), which bus.WithKeepInterval and bus.WithStreamSubjectsRefresh hold
//     off.
//
// Production's intervals are unchanged. One request no rig can hold: nats.go re-creates a
// watcher's ordered consumer (a CONSUMER.CREATE) when neither a record nor a heartbeat reached it
// for 10 s (kvwatch's streamConfirmMaxAge says when), which a client stalled that long sends and
// a row then names. The rig waits until every copy can be served, as the listener's start does,
// before any route reads a store. options are added to the listener connection's own, and its
// JetStream requests wait to the shared give-up (answeredRequests) unless options set a wait of
// their own.
func newQuietKnownSessionRig(t *testing.T, options ...bus.ConnectOption) *knownSessionRig {
	t.Helper()
	return newQuietKnownSessionRigWith(t, options, nil)
}

// newQuietKnownSessionRigWith is newQuietKnownSessionRig with deliveryOptions on the rig's
// session-consumer connection (newKnownSessionRigWith).
func newQuietKnownSessionRigWith(t *testing.T, options, deliveryOptions []bus.ConnectOption) *knownSessionRig {
	t.Helper()
	url := testnats.URL(t)
	client, err := bus.ConnectOwningStream([]string{url}, append([]bus.ConnectOption{bus.WithReplicas(1), answeredRequests(t),
		bus.WithKeepInterval(backgroundReadsHeld), bus.WithStreamSubjectsRefresh(backgroundReadsHeld)}, options...)...)
	if err != nil {
		t.Fatalf("connect the listener: %v", err)
	}
	t.Cleanup(client.Close)
	rig := newKnownSessionRigWith(t, client, url, deliveryOptions)
	held := kvwatch.WithStreamProbeInterval(backgroundReadsHeld)
	replaceWatcher(t, rig.harness.registry, "watcher", "interest registry", unwrappedKV, held)
	replaceWatcher(t, rig.harness.registry, "roleWatcher", "role claims", unwrappedKV, held)
	replaceWatcher(t, rig.harness.sessions, "watcher", "session registry", unwrappedKV, held)
	replaceWatcher(t, rig.known, "watcher", "known session store", unwrappedKV, held)
	testwait.Eventually(t, "every cache on the listener's connection to complete its first read", func() bool {
		return rig.harness.registry.Servable() == nil && rig.harness.registry.RoleViewErr() == nil &&
			rig.harness.sessions.Servable() == nil && rig.known.Opened()
	})
	return rig
}

// openKnownSessionsOn opens the known-session store on conn with clock, and waits until it answers
// (session.KnownSessions.Opened): its bucket open and its first read of the bucket whole. main's
// start waits for that read only where its first open of the bucket succeeded. A row waits for the
// open as well: under load the first open can give up on its own bound and leave a store that opens
// the bucket on a later attempt of its own, and a session the row registers before then is
// recorded with no principal, so the handover gate refuses every claim that names it. The store's
// open waits to the shared give-up for each attempt's request for the bucket
// (session.WithKnownSessionOpenWait(untilGiveUp(t))), in place of its 2 s, a margin a loaded
// runner can pass. options are added to the store's own, so a row that needs each call of the store
// answered passes session.WithKnownSessionServeWait(untilGiveUp(t)), and one that sets an open wait
// of its own wins over this one.
func openKnownSessionsOn(t *testing.T, conn *natsgo.Conn, clock func() time.Time, options ...session.KnownSessionsOption) *session.KnownSessions {
	t.Helper()
	known, err := session.OpenKnownSessions(t.Context(), conn, append([]session.KnownSessionsOption{
		session.WithKnownSessionReplicas(1),
		session.WithKnownSessionClock(clock),
		session.WithKnownSessionOpenWait(untilGiveUp(t)),
	}, options...)...)
	if err != nil {
		t.Fatalf("open the known-session store: %v", err)
	}
	t.Cleanup(known.StopWatch)
	testwait.Until(t, "the known-session store to open its bucket and complete its first read", func() (bool, bool) {
		opened := known.Opened()
		return opened, opened
	})
	return known
}

// register runs one registration of sessionID through the rig's own /v1 routes, as a plugin in
// consumer mode sends it: that writes the interest row, the session entry with consumer delivery,
// the session's consumer and the known-session record. fields overrides or adds to the
// registration's defaults, "capabilities", "topics" and "delivery" among them.
func (rig *sessionConsumerRig) register(t *testing.T, sessionID string, fields map[string]any) {
	t.Helper()
	body := map[string]any{
		"session_id":      sessionID,
		"self_subscribed": true,
		"title":           "a checked session",
		"topics":          []string{},
		"delivery":        map[string]any{"consumer": true, "epoch": "epoch-" + sessionID},
	}
	maps.Copy(body, fields)
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	rig.post(t, "/v1/interests/subscribe", string(encoded))
}

// deliveryModes is fields with the capabilities of a session whose conversation takes messages:
// the three delivery modes a plugin advertises once something writes into its conversation. A
// probed session that advertises none answers a plain send no_receiver (sendHandler), so a test
// that wants connected registers these.
func deliveryModes(fields map[string]any) map[string]any {
	registration := map[string]any{"capabilities": []string{"aside", "btw", "steer"}}
	maps.Copy(registration, fields)
	return registration
}

// stop ends sessionID the way a session that shuts down cleanly does, through the real route: its
// session entry goes, its consumer after it, and its known-session record stays, moved to the
// store's clock. The route answers before its delete of the consumer ends (deleteAfterAnswer runs
// it off the handler's goroutine), so stop waits for that delete within the shared give-up: the
// delete reads the session registry (deleteConsumer, repairRegistered), and a row that faults or
// swaps the registry's reads after the stop must not meet that read. A rig with no session
// consumers starts no delete.
func (rig *knownSessionRig) stop(t *testing.T, sessionID string) {
	t.Helper()
	stopSession(t, rig.mux, sessionID, "")
	if _, err := rig.deps.sessions.Get(sessionID); err == nil {
		t.Fatalf("%s still holds a session entry, so it did not stop", sessionID)
	}
	if delivery := rig.deps.consumers; delivery != nil && !delivery.deletes.wait(testwait.Context(t)) {
		t.Fatalf("the consumer delete of %s that its stop started did not end within the shared give-up", sessionID)
	}
}

// record is sessionID's known-session record, which must be there.
func (rig *knownSessionRig) record(t *testing.T, sessionID string) session.KnownSession {
	t.Helper()
	stored, known := rig.known.Get(sessionID)
	if !known {
		t.Fatalf("the known-session store holds no record of %s", sessionID)
	}
	return stored
}

// sendAnswer is one send's answer as these tests read it: the status, the raw body (what an older
// client's keys are asserted on), the fields the send answers - state and last_seen beside
// recipient and recipient_state - and how long the route took, which is what the probe's bound
// is asserted on.
type sendAnswer struct {
	status  int
	raw     string
	elapsed time.Duration

	EventID        string `json:"event_id"`
	Recipient      string `json:"recipient"`
	RecipientState string `json:"recipient_state"`
	State          string `json:"state"`
	LastSeen       int64  `json:"last_seen"`
	Error          string `json:"error"`
}

// sendRequest is one send of a message to target, as a listener's /v1 routes take it. fields
// overrides or adds to the request's defaults, "connected_only" and "payload" among them.
func sendRequest(t *testing.T, target string, fields map[string]any) *http.Request {
	t.Helper()
	body := map[string]any{
		"target_session": target,
		"source":         "agent",
		"source_session": sendStateSender,
		"message":        "are you there?",
	}
	maps.Copy(body, fields)
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return postJSON("/v1/messages/send", string(encoded))
}

// readSendAnswer decodes the answer a send's route wrote.
func readSendAnswer(t *testing.T, recorder *httptest.ResponseRecorder) sendAnswer {
	t.Helper()
	answer := sendAnswer{status: recorder.Code, raw: recorder.Body.String()}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the send answer %s: %v", answer.raw, err)
	}
	return answer
}

// sendThroughRoutes sends one message to target through a listener's own /v1 routes
// (sendRequest), and times the route (sendAnswer.elapsed).
func sendThroughRoutes(t *testing.T, mux *http.ServeMux, target string, fields map[string]any) sendAnswer {
	t.Helper()
	recorder := httptest.NewRecorder()
	request := sendRequest(t, target, fields)
	started := time.Now()
	mux.ServeHTTP(recorder, request)
	elapsed := time.Since(started)
	answer := readSendAnswer(t, recorder)
	answer.elapsed = elapsed
	return answer
}

func (rig *knownSessionRig) send(t *testing.T, target string, fields map[string]any) sendAnswer {
	t.Helper()
	return sendThroughRoutes(t, rig.mux, target, fields)
}

// sendInBackground sends one message to target through the rig's routes on a goroutine of its
// own, and answers the channel its recorder arrives on once the route has answered.
func (rig *knownSessionRig) sendInBackground(t *testing.T, target string, fields map[string]any) <-chan *httptest.ResponseRecorder {
	t.Helper()
	return serveInBackground(rig.mux, sendRequest(t, target, fields))
}

// serveInBackground serves request through handler on a goroutine of its own, and answers the
// channel its recorder arrives on once the handler has answered.
func serveInBackground(handler http.Handler, request *http.Request) <-chan *httptest.ResponseRecorder {
	answered := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		answered <- recorder
	}()
	return answered
}

// stillClock puts the rig's routes on a fake clock the row never moves (listenerDeps.clock), and
// a registration's consumer calls with them (sessionDelivery.clock), so no bound the routes arm
// on it - the probe's second, the sender stamp's, the send's budget, a registration's consumer
// calls' - can end: a send answered on it (sendOnStillClock) is answered by no wait of the route's
// own. It is called before the row's first request.
func (rig *knownSessionRig) stillClock() *clocktest.Fake {
	fake := clocktest.New(time.Now())
	rig.deps.clock = fake
	rig.deps.consumers.clock = fake
	return fake
}

// sendOnStillClock sends one message to target with the rig on its still clock (stillClock) and
// waits for the answer through the shared wait, so a route that waited on a bound of its own is
// named by that wait rather than read as slow.
func (rig *knownSessionRig) sendOnStillClock(t *testing.T, target string, fields map[string]any) sendAnswer {
	t.Helper()
	return readSendAnswer(t, testwait.Receive(t, "the send to "+target+" to answer with the routes' clock unmoved",
		rig.sendInBackground(t, target, fields)))
}

// requireAnswer fails the test unless answer is a 200 carrying state and recipientState.
func (a sendAnswer) requireAnswer(t *testing.T, what, state string, recipientState session.State) {
	t.Helper()
	if a.status != http.StatusOK || a.State != state || a.RecipientState != string(recipientState) {
		t.Fatalf("%s: status %d, body %s; want 200 state %s recipient_state %s",
			what, a.status, a.raw, state, recipientState)
	}
}

// registryRoute reads GET /v1/registry/<session_id>, with query appended as it stands ("" for no
// selector at all).
func (rig *knownSessionRig) registryRoute(t *testing.T, sessionID, query string) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	rig.mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/registry/"+sessionID+query, nil))
	return recorder
}

// storedOn is how many messages the stream holds on subject.
func (rig *knownSessionRig) storedOn(t *testing.T, subject string) uint64 {
	t.Helper()
	info, err := rig.harness.client.JS().StreamInfo(bus.Stream, &natsgo.StreamInfoRequest{SubjectsFilter: subject})
	if err != nil {
		t.Fatalf("read what the stream holds on %s: %v", subject, err)
	}
	return info.State.Subjects[subject]
}

// secondListenerBinary is the listener binary startSecondListener runs: this tree's, built once
// per test binary through cmdtest.BuildCommand's cache with only
// -ldflags "-X main.storeRequestWaitBuild=<processStoreRequestWait>", so its spent-proof bucket,
// session registry, known-session store, interest and role claim registry and Legion agent
// registry store wait past every guard that runs these rows rather than ending at 10 s while the
// row waits for it healthy.
func secondListenerBinary(t *testing.T) string {
	t.Helper()
	return cmdtest.BuildCommand(t, cmdtest.Command{
		Name:  "envoy-listener",
		Flags: []string{"-ldflags", "-X main.storeRequestWaitBuild=" + processStoreRequestWait.String()},
	})
}

// startSecondListener starts a second listener binary (secondListenerBinary) on the server uri
// names, as machine another-machine, and waits until it reports healthy: it holds every
// subscription a listener holds - its role lane, its relay reply inbox, its durable and its wake
// reports - so a probe that any of them answered would read connected for a session nothing of
// which subscribes its relay subject. env is added to its environment.
func startSecondListener(t *testing.T, uri string, env ...string) {
	t.Helper()
	second := startListenerProcess(t, secondListenerBinary(t), uri, "another-machine", env...)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the second listener's output:\n%s", second.Output.String())
		}
	})
	second.waitHealthy(t)
}

// awaitNoRelaySubscriber waits until the server uri names holds no subscription on sessionID's
// relay subject, read from the server's own list of subscriptions (testnats.AwaitNoSubscription),
// so a probe of the subject is answered no-responders from then on. A closed client connection
// leaves its subscriptions for the moment the server reads the close, so a test that closed one
// waits for this rather than for a fixed time.
func awaitNoRelaySubscriber(t *testing.T, uri, sessionID string) {
	t.Helper()
	conn := testnats.Connect(t, uri)
	defer conn.Close()
	testnats.AwaitNoSubscription(t, conn, bus.DeliverSubject(sessionID))
}

// Serial (listenerTestParallelism): it holds a wall-clock bound within a second or two of what it
// waits for: a send answered inside 1.5 s once the connection's close is seen.
//
// A session whose NATS connection closed with its entry still in place reads stopped, and reads
// it inside a second and a half of the request, with last_seen its entry's and recipient_state
// its entry's age: the probe wins over age.
//
// A second listener runs on the same server throughout, holding every subscription a listener
// holds, and the first send is the negative control: the same route, the same session and the
// same entry, with the plugin still subscribed, reads connected - so the stopped answer below
// can only come from the closed connection. The plugin's connection runs through a proxy, whose
// cut closes it as a network that ends it does.
func TestASendReadsASessionWhoseConnectionClosedAsStopped(t *testing.T) {
	// Not parallel: it requires the send to answer within 1.5 s of a session whose connection
	// closed, half a second past the probe's 1 s connectionProbeTimeout.
	// The routes keep the real clock: the row measures the probe's 1 s on it, and the route's budget,
	// the record's write and the holder reads stay margins in this row. The listener client's own timers and its bound on an acknowledgement are
	// held to the give-up (heldToTheGiveUp), so no bucket call or publish the row needs answered ends
	// at a bound of the bus's on the machine's clock.
	rig := newKnownSessionRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	budgetsUntilTheDeadline(t, rig.deps)
	startSecondListener(t, rig.url)

	const checked = "ses_cut_connection"
	proxy := testnats.StartProxy(t, rig.url)
	plugin := startSessionStandInOn(t, testnats.Connect(t, proxy.URL()), checked, answerDone)
	rig.register(t, checked, deliveryModes(nil))

	connected := rig.send(t, checked, nil)
	connected.requireAnswer(t, "a send to a session whose plugin holds its relay subject", sessionStateConnected, session.Live)
	if probed := plugin.probed.Load(); probed != 1 {
		t.Fatalf("the plugin was probed %d times, want once", probed)
	}
	entry := rig.entry(t, checked)

	proxy.Cut()
	awaitNoRelaySubscriber(t, rig.url, checked)
	stopped := rig.send(t, checked, nil)

	stopped.requireAnswer(t, "a send to a session whose connection closed", sessionStateStopped, session.Live)
	if stopped.LastSeen != entry.UpdatedAt {
		t.Fatalf("the stopped answer's last_seen = %d, want the entry's updated_at %d: %s",
			stopped.LastSeen, entry.UpdatedAt, stopped.raw)
	}
	if stopped.elapsed > 1500*time.Millisecond {
		t.Fatalf("the send answered stopped after %s, want within 1.5s", stopped.elapsed)
	}
	t.Logf("the send to a session whose connection closed answered stopped after %s", stopped.elapsed)
}

// Serial (listenerTestParallelism): it holds a wall-clock bound within a second or two of what it
// waits for: a send answered inside 1.5 s with no probe.
//
// A listener whose NATS user may not publish the probe answers connected, at once, and logs why.
// The denial is the server's own - the user may publish every subject but the relay subjects - so
// the probe comes back as bus.ErrPublishDenied from internal/bus's own detection and not from an
// error a seam injected. A listener that cannot ask must not call every session of its deployment
// stopped.
//
// The negative control is the plugin subscribed to its relay subject throughout: it is never
// probed, because the publish never leaves this listener, so connected here is the denial's
// answer and not a reply's.
func TestASendAnswersConnectedWhenTheListenerMayNotProbe(t *testing.T) {
	// Not parallel: it requires the send whose probe the server denies to answer within 1.5 s,
	// half a second past the probe's 1 s connectionProbeTimeout.
	_, uri := testnats.StartConfig(t, listenerGrant(bus.DeliverSubjectPrefix+">"), []string{"-js"}, false)
	uri = asListenerUser(t, uri)
	// The routes keep the real clock: the row measures the probe's 1 s on it, and the route's budget,
	// the record's write and the holder reads stay margins in this row. The listener client's own timers and its bound on an acknowledgement are
	// held to the give-up (heldToTheGiveUp), so no bucket call or publish the row needs answered ends
	// at a bound of the bus's on the machine's clock.
	client, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t),
		bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	if err != nil {
		t.Fatalf("connect the listener's user: %v", err)
	}
	t.Cleanup(client.Close)
	rig := newKnownSessionRigOn(t, client, uri)
	budgetsUntilTheDeadline(t, rig.deps)
	startSecondListener(t, uri)

	const denied = "ses_denied_probe"
	plugin := startSessionStandIn(t, uri, denied, answerDone)
	rig.register(t, denied, deliveryModes(nil))

	answer := rig.send(t, denied, nil)

	answer.requireAnswer(t, "a send whose probe the server denies", sessionStateConnected, session.Live)
	if answer.elapsed > 1500*time.Millisecond {
		t.Fatalf("the denied probe answered after %s, want within 1.5s", answer.elapsed)
	}
	if probed := plugin.probed.Load(); probed != 0 {
		t.Fatalf("the plugin was probed %d times, so the publish was not denied", probed)
	}
	if logs := rig.harness.logs.String(); !strings.Contains(logs, "listener connection probe did not complete; the session counts as connected") {
		t.Fatalf("the denial was not logged:\n%s", logs)
	}
	t.Logf("the send whose probe was denied answered connected after %s", answer.elapsed)
}

// An entry that records no consumer delivery - one a listener older than consumer delivery wrote,
// here written straight into the bucket - is not probed, and reads connected while it stands.
// Nothing subscribes its relay subject, so a probe would have read it stopped. The negative
// control is the same session registered in consumer mode, its entry now recording consumer
// delivery, with still nothing on its relay subject: that one is probed, and reads stopped.
func TestASendToAnEntryWithoutConsumerDeliveryIsNotProbed(t *testing.T) {
	// Not parallel: it requires the send to an entry it must not probe to answer within 900 ms,
	// just under the probe's 1 s connectionProbeTimeout.
	// The routes keep the real clock: the row measures the probe's 1 s on it, and the route's budget,
	// the record's write and the holder reads stay margins in this row. The listener client's own timers and its bound on an acknowledgement are
	// held to the give-up (heldToTheGiveUp), so no bucket call or publish the row needs answered ends
	// at a bound of the bus's on the machine's clock.
	rig := newKnownSessionRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	budgetsUntilTheDeadline(t, rig.deps)
	startSecondListener(t, rig.url)

	const older = "ses_older_entry"
	storeSessionHeartbeat(t, rig.harness.client, older, rig.harness.sessionClock.Now())
	if entry, err := rig.harness.sessions.Refresh(testwait.Context(t), older); err != nil || entry.Delivery != "" {
		t.Fatalf("the entry written straight into the bucket reads %+v (error %v), want one recording no delivery", entry, err)
	}

	answer := rig.send(t, older, nil)
	answer.requireAnswer(t, "a send to an entry without consumer delivery", sessionStateConnected, session.Live)
	if answer.elapsed > 900*time.Millisecond {
		t.Fatalf("the send answered after %s, so it waited on a probe", answer.elapsed)
	}

	rig.register(t, older, nil)
	if entry := rig.entry(t, older); entry.Delivery != session.DeliveryConsumer {
		t.Fatalf("the registration left the entry %+v, want consumer delivery", entry)
	}
	probed := rig.send(t, older, nil)
	probed.requireAnswer(t, "the same session in consumer mode, nothing on its relay subject", sessionStateStopped, session.Live)
}

// Serial (listenerTestParallelism): it holds a wall-clock bound within a second or two of what it
// waits for: an answer after the probe's 1 s of silence and inside the route's 3.5 s budget.
//
// A subscriber on the session's relay subject that never answers reads connected, after the
// probe's second of silence and inside the send's budget. The subscriber heard the probe as the
// probe is sent: the one header Envoy-Probe: 1, none of a relay frame's headers - which would have
// it decode as a frame and move the session's resume point - and no body.
func TestASilentRelaySubscriberReadsConnected(t *testing.T) {
	// Not parallel: it requires the send to answer within the 3.5 s sendRequestBudget after a
	// probe that waits out its 1 s connectionProbeTimeout.
	// The routes keep the real clock: the row measures the probe's 1 s on it, and the route's budget,
	// the record's write and the holder reads stay margins in this row. The listener client's own timers and its bound on an acknowledgement are
	// held to the give-up (heldToTheGiveUp), so no bucket call or publish the row needs answered ends
	// at a bound of the bus's on the machine's clock.
	rig := newKnownSessionRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	budgetsUntilTheDeadline(t, rig.deps)
	startSecondListener(t, rig.url)

	const quiet = "ses_silent_subscriber"
	rig.register(t, quiet, deliveryModes(nil))
	conn := testnats.Connect(t, rig.url)
	t.Cleanup(conn.Close)
	heard := make(chan *natsgo.Msg, 4)
	if _, err := conn.Subscribe(bus.DeliverSubject(quiet), func(msg *natsgo.Msg) { heard <- msg }); err != nil {
		t.Fatalf("subscribe the silent subscriber: %v", err)
	}
	if err := conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the silent subscriber: %v", err)
	}

	answer := rig.send(t, quiet, nil)

	answer.requireAnswer(t, "a send to a session whose relay subscriber never answers", sessionStateConnected, session.Live)
	if answer.elapsed < connectionProbeTimeout || answer.elapsed > sendRequestBudget {
		t.Fatalf("the send answered after %s, want after the probe's %s of silence and inside the %s budget",
			answer.elapsed, connectionProbeTimeout, sendRequestBudget)
	}
	// The send probed on the listener's connection before it answered, so a marker that
	// connection publishes on the relay subject now reaches the subscriber after every probe the
	// send made: one connection's messages reach a subscriber in the order it sent them. The
	// subscriber hears the one probe, then the marker.
	const markerHeader = "Envoy-Test-Marker"
	marker := natsgo.NewMsg(bus.DeliverSubject(quiet))
	marker.Header.Set(markerHeader, "1")
	if err := rig.harness.client.Conn.PublishMsg(marker); err != nil {
		t.Fatalf("publish the marker on %s's relay subject: %v", quiet, err)
	}
	msg := testwait.Receive(t, "the silent subscriber to hear the send's probe or the marker after it", heard)
	if msg.Header.Get(markerHeader) != "" {
		t.Fatal("the silent subscriber heard the marker first, so the send did not probe it")
	}
	if got := msg.Header.Get(bus.ConnectionProbeHeader); got != "1" {
		t.Fatalf("the probe carried %s: %q, want 1", bus.ConnectionProbeHeader, got)
	}
	if len(msg.Header) != 1 {
		t.Fatalf("the probe carried the headers %v, want %s alone", msg.Header, bus.ConnectionProbeHeader)
	}
	for _, frameHeader := range []string{relayHeaderSubject, relayHeaderStreamSeq, relayHeaderStreamID, relayHeaderDelivered, relayHeaderStoredAt} {
		if value := msg.Header.Get(frameHeader); value != "" {
			t.Fatalf("the probe carried the relay frame header %s: %q", frameHeader, value)
		}
	}
	if len(msg.Data) != 0 {
		t.Fatalf("the probe carried a body of %d bytes, want none", len(msg.Data))
	}
	if msg.Reply == "" {
		t.Fatal("the probe carried no reply subject, so nothing could answer it")
	}
	if next := testwait.Receive(t, "the silent subscriber to hear the marker sent after the answer", heard); next.Header.Get(markerHeader) == "" {
		t.Fatalf("the silent subscriber heard %v before the marker, after the probe: the send probed it more than once", next.Header)
	}
	t.Logf("the send to a silent relay subscriber answered connected after %s", answer.elapsed)
}

// A send to a session neither store knows is the 404 naming the id: Dispatch classifies a
// delivery failure on that prefix. A known-session record older than the 30-day retention is no
// record at all, so a session the store has aged out is that same 404 and not a stopped answer
// with a month-old last_seen.
func TestASendToASessionNeitherStoreKnowsIsTheNotFound(t *testing.T) {
	t.Parallel()
	// The listener client's own timers, its bound on an acknowledgement and the routes are held to
	// the give-up (heldToTheGiveUp), so no answer the row reads ends at a bound on the machine's clock.
	rig := newKnownSessionRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	budgetsUntilTheDeadline(t, rig.deps)
	rig.deps.clock = heldToTheGiveUp(t)

	unknown := rig.send(t, "ses_never_registered", nil)
	if unknown.status != http.StatusNotFound {
		t.Fatalf("a send to a session neither store knows: status %d, body %s; want 404", unknown.status, unknown.raw)
	}
	if !strings.HasPrefix(unknown.Error, contracts.NoLiveSession+" ses_never_registered") {
		t.Fatalf("the 404 reads %q, want it to open with the session it names", unknown.Error)
	}

	// The negative control for the aged-out case: while the record is young the same send is the
	// 200 that proves the rig can answer stopped at all.
	const aged = "ses_aged_out"
	rig.register(t, aged, nil)
	rig.stop(t, aged)
	young := rig.send(t, aged, nil)
	young.requireAnswer(t, "a send to a session with a fresh record", sessionStateStopped, session.Gone)

	rig.clock.Advance(session.KnownSessionRetention + time.Hour)
	if _, known := rig.known.Get(aged); known {
		t.Fatalf("the store still answers a record of %s past its retention, so the route's answer shows nothing", aged)
	}
	old := rig.send(t, aged, nil)
	if old.status != http.StatusNotFound {
		t.Fatalf("a send to a session whose record aged out: status %d, body %s; want 404", old.status, old.raw)
	}
	if !strings.HasPrefix(old.Error, contracts.NoLiveSession+" "+aged) {
		t.Fatalf("the 404 reads %q, want it to open with the session it names", old.Error)
	}
}

// A send to a session with no entry is judged by the capabilities its known-session record
// carries, which are the ones that session last registered with: a mode the record advertises is
// stored, one it does not is the 403 this route answers a live session that will not take the
// mode. A record carrying no capabilities at all - a plugin that declared none - is not a session
// that advertises nothing, so its send is accepted and the mode is left to the session to judge
// when it runs again.
func TestASendToAStoppedSessionIsJudgedByItsRecordsCapabilities(t *testing.T) {
	t.Parallel()
	// The listener client's own timers, its bound on an acknowledgement and the routes are held to
	// the give-up (heldToTheGiveUp), so no answer the row reads ends at a bound on the machine's clock.
	rig := newKnownSessionRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	budgetsUntilTheDeadline(t, rig.deps)
	rig.deps.clock = heldToTheGiveUp(t)
	const steerFrame = `{"event":{"id":0,"issue_key":"CORE-1"},"delivery":{"attempt":1,"mode":"steer"}}`

	for _, each := range []struct {
		name         string
		sessionID    string
		capabilities []string
		wantStatus   int
		wantError    string
	}{
		{"the record advertises the mode", "ses_record_steers", []string{"aside", "steer"}, http.StatusOK, ""},
		{"the record advertises another mode", "ses_record_btw", []string{"btw"}, http.StatusForbidden,
			"session ses_record_btw (a checked session) does not advertise steer"},
		{"the record carries no capabilities", "ses_record_silent", nil, http.StatusOK, ""},
	} {
		t.Run(each.name, func(t *testing.T) {
			fields := map[string]any{}
			if each.capabilities != nil {
				fields["capabilities"] = each.capabilities
			}
			rig.register(t, each.sessionID, fields)
			rig.stop(t, each.sessionID)

			answer := rig.send(t, each.sessionID, map[string]any{"payload": steerFrame})

			if answer.status != each.wantStatus {
				t.Fatalf("a steer send to %s: status %d, body %s; want %d",
					each.sessionID, answer.status, answer.raw, each.wantStatus)
			}
			if each.wantError != "" && answer.Error != each.wantError {
				t.Fatalf("the refusal reads %q, want %q", answer.Error, each.wantError)
			}
			if each.wantStatus == http.StatusOK && answer.State != sessionStateStopped {
				t.Fatalf("the accepted send answers state %q, want stopped: %s", answer.State, answer.raw)
			}
		})
	}
}

// connected_only is the flag Dispatch sets on every send of a model or thinking switch, and of a
// message whose agents-route request set it: applied at an unknown later time such a switch is
// worse than none, so a stopped target is answered 409 and nothing is stored for it, whichever way
// it is stopped - its entry stands and nothing holds its relay subject, or it stopped cleanly and
// only its record is left. A connected target is the ordinary 200, and a send with the flag absent
// stores for a stopped target.
func TestConnectedOnlyRefusesAStoppedTargetAndStoresNothing(t *testing.T) {
	t.Parallel()
	// The listener client's own timers, its bound on an acknowledgement and the routes are held to
	// the give-up (heldToTheGiveUp), so no answer the row reads ends at a bound on the machine's clock.
	// The probe's bound (connectionProbeTimeout) among them: the probe of the target nothing holds the
	// relay subject of reads the no-responders answer however late it comes, where a probe whose
	// bound ended first would read connected.
	rig := newKnownSessionRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	budgetsUntilTheDeadline(t, rig.deps)
	rig.deps.clock = heldToTheGiveUp(t)

	const cleanlyStopped = "ses_switch_stopped"
	rig.register(t, cleanlyStopped, nil)
	rig.stop(t, cleanlyStopped)
	const unheld = "ses_switch_unheld"
	rig.register(t, unheld, nil)

	for _, target := range []string{cleanlyStopped, unheld} {
		subject := contracts.LegacyAgentSubject(target)
		if held := rig.storedOn(t, subject); held != 0 {
			t.Fatalf("the stream already holds %d messages on %s", held, subject)
		}

		refused := rig.send(t, target, map[string]any{"connected_only": true})

		if refused.status != http.StatusConflict {
			t.Fatalf("a connected_only send to the stopped %s: status %d, body %s; want 409", target, refused.status, refused.raw)
		}
		if refused.raw != `{"error":"the session is stopped"}`+"\n" {
			t.Fatalf("the 409 reads %q, want {\"error\":\"the session is stopped\"}", refused.raw)
		}
		if held := rig.storedOn(t, subject); held != 0 {
			t.Fatalf("the refused send stored %d messages on %s, want none", held, subject)
		}
		// The negative control: the same session, the same route, the flag left off. It stores,
		// so the 409 above is the flag's doing and not the rig's.
		if stored := rig.send(t, target, nil); stored.status != http.StatusOK || stored.State != sessionStateStopped {
			t.Fatalf("the same send to %s without the flag: status %d, body %s; want 200 stopped", target, stored.status, stored.raw)
		}
		if held := rig.storedOn(t, subject); held != 1 {
			t.Fatalf("the stream holds %d messages on %s after the send without the flag, want 1", held, subject)
		}
	}

	const live = "ses_switch_connected"
	plugin := startSessionStandIn(t, rig.url, live, answerDone)
	rig.register(t, live, deliveryModes(nil))
	answer := rig.send(t, live, map[string]any{"connected_only": true})
	answer.requireAnswer(t, "a connected_only send to a connected session", sessionStateConnected, session.Live)
	if probed := plugin.probed.Load(); probed != 1 {
		t.Fatalf("the plugin was probed %d times, want once", probed)
	}
}

// awaitWake waits on wakes for the wake report of kind naming name (wakeNamed), skipping every
// other report but one a check of the running test forbade on wakes (forbidWake), on which it
// fails. It reads through the shared wait (testwait.Context), and fails naming the report it
// waited for when none has arrived by the time that wait gives up.
func awaitWake(t *testing.T, wakes *natsgo.Subscription, kind, name string) {
	t.Helper()
	ctx := testwait.Context(t)
	for {
		msg, err := wakes.NextMsgWithContext(ctx)
		if err != nil {
			t.Fatalf("no %s wake report named %s: %v", kind, name, err)
		}
		report := wakeReportIn(t, msg)
		if wakeNamed(report, kind, name) {
			return
		}
		requireNotForbidden(t, wakes, report)
	}
}

// awaitNoWakeInFlight waits until reporter holds no wake report in flight. A route raises its
// report (wakeReporter.report) before it answers, taking one of reporter's slots, and the report
// gives the slot back once its publish has returned, so after this wait every report raised so
// far has gone out, unless its publish gave up: on a bus that answers, none does.
func awaitNoWakeInFlight(t *testing.T, reporter *wakeReporter) {
	t.Helper()
	testwait.Until(t, "the wake reporter to hold no report in flight", func() (int, bool) {
		inFlight := len(reporter.slots)
		return inFlight, inFlight == 0
	})
}

// requireNoWake forbids a report of kind naming name on wakes for the rest of the test
// (forbidWake), and proves that none was raised so far by a later action rather than by a quiet
// window. Once reporter holds no report in flight (awaitNoWakeInFlight), it publishes an agent
// wake report naming a session of its own on bus.LegionWakeTopic over reporter's own client, and
// reads wakes up to that marker, failing on a forbidden report before it: every report reporter
// published went out before the marker on the same connection, and the server hands a subscriber
// one connection's messages in the order that connection sent them. A report the code under test
// stores inline on that client - an agent delivery's (storeAgentWake), stored before its handler
// returns - went out before the marker too, so a row whose code raises its reports through no
// wakeReporter passes one over the client they go out on, which holds none in flight. The
// forbiddance makes every later read of wakes in the test, the awaitWake of a control's report
// among them, fail on that report rather than skip it.
func requireNoWake(t *testing.T, reporter *wakeReporter, wakes *natsgo.Subscription, kind, name string) {
	t.Helper()
	forbidWake(t, wakes, kind, name)
	awaitNoWakeInFlight(t, reporter)
	marker, eventID := "ses_wake_marker_"+id.New(), id.New()
	item, ok := wakeReportEnvelope(logging.NewWithWriter("test", io.Discard), wakeReport{Kind: wakeKindAgent, Session: marker, At: contracts.NowMillis()}, eventID, "legion.wake."+eventID)
	if !ok {
		t.Fatalf("build the marker wake report naming %s", marker)
	}
	if err := reporter.client.PublishWithin(testwait.Context(t), item); err != nil {
		t.Fatalf("publish the marker wake report naming %s: %v", marker, err)
	}
	awaitWake(t, wakes, wakeKindAgent, marker)
}

// wakeTarget is a wake report's kind and the name it carries in the field that kind names
// (wakeNamed).
type wakeTarget struct{ kind, name string }

// forbiddenWakes is, for each wake subscription, the reports the running tests forbade on it.
var forbiddenWakes = struct {
	sync.Mutex
	on map[*natsgo.Subscription][]wakeTarget
}{on: map[*natsgo.Subscription][]wakeTarget{}}

// forbidWake makes a report of kind naming name on wakes fail every later read of wakes by
// awaitWake and requireNoWake until t ends: a subtest's forbiddance ends with the subtest, though
// its rig's subscription outlives it.
func forbidWake(t *testing.T, wakes *natsgo.Subscription, kind, name string) {
	t.Helper()
	target := wakeTarget{kind, name}
	forbiddenWakes.Lock()
	defer forbiddenWakes.Unlock()
	if slices.Contains(forbiddenWakes.on[wakes], target) {
		return
	}
	forbiddenWakes.on[wakes] = append(forbiddenWakes.on[wakes], target)
	t.Cleanup(func() {
		forbiddenWakes.Lock()
		defer forbiddenWakes.Unlock()
		left := slices.DeleteFunc(forbiddenWakes.on[wakes], func(each wakeTarget) bool { return each == target })
		if len(left) == 0 {
			delete(forbiddenWakes.on, wakes)
			return
		}
		forbiddenWakes.on[wakes] = left
	})
}

// requireNotForbidden fails the test when report is one a check forbade on wakes (forbidWake).
func requireNotForbidden(t *testing.T, wakes *natsgo.Subscription, report wakeReport) {
	t.Helper()
	forbiddenWakes.Lock()
	forbidden := slices.Clone(forbiddenWakes.on[wakes])
	forbiddenWakes.Unlock()
	for _, each := range forbidden {
		if wakeNamed(report, each.kind, each.name) {
			t.Fatalf("a %s wake report named %s, want none", each.kind, each.name)
		}
	}
}

// wakeReportIn is the wake report msg carries.
func wakeReportIn(t *testing.T, msg *natsgo.Msg) wakeReport {
	t.Helper()
	var item contracts.Envelope
	if err := json.Unmarshal(msg.Data, &item); err != nil {
		t.Fatalf("decode a wake report: %v", err)
	}
	var report wakeReport
	if err := json.Unmarshal([]byte(item.Payload), &report); err != nil {
		t.Fatalf("decode a wake report's payload %s: %v", item.Payload, err)
	}
	return report
}

// wakeNamed reports whether report is of kind and names name in the field that kind names: the
// session of an agent wake, and the role of a role wake. A report of any other kind names neither.
func wakeNamed(report wakeReport, kind, name string) bool {
	if report.Kind != kind {
		return false
	}
	switch kind {
	case wakeKindAgent:
		return report.Session == name
	case wakeKindRole:
		return report.Role == name
	}
	return false
}

// newRigWakeReporter is the wake reporter a rig's routes raise their reports through
// (listenerDeps.wakes), over a client of its own: a second connection, as the rig listener's user,
// to the server url names. It is a plain client (bus.Connect), which reads the deployed stream's
// subjects and leaves the stream to the rig's own client, so no keeper of its own puts back what a
// row changed on the stream. Each report's budget, its attempts' bounds and the waits between them
// (publishWakeReport), and that client's bound on the stream's acknowledgement of each attempt
// (bus.WithPublishAcknowledgementClock), are held to the give-up on one clock (heldToTheGiveUp),
// so a report is one attempt that ends when the stream answers it, however late: the stream stores
// it once, and a row that reads it and then forbids another of the same name (awaitWake, then
// requireNoWake) reads no second copy of it. The rig's own client is its caller's, with the clocks
// its caller gives it: the rows of sender_limit_test.go and send_state_test.go hold its bound on
// the stream's acknowledgement (heldToTheGiveUp, or the reconnect row's own fake) and, all but
// the reconnect row, whose client must reconnect, its own timers (bus.WithClock); a rig built with
// neither keeps the bus's bounds. requireNoWake publishes its marker over the reporter's client,
// so the reports and the marker go out on one connection. The reporter's lifetime, and with it
// every report still in flight, ends with t. The client's JetStream requests wait to the shared
// give-up (answeredRequests).
func newRigWakeReporter(t *testing.T, url string) *wakeReporter {
	t.Helper()
	held := heldToTheGiveUp(t)
	client, err := bus.Connect([]string{url}, answeredRequests(t), bus.WithPublishAcknowledgementClock(held))
	if err != nil {
		t.Fatalf("connect the wake reporter's client: %v", err)
	}
	t.Cleanup(client.Close)
	lifetime, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	reporter := newWakeReporter(lifetime, client)
	reporter.clock = held
	return reporter
}

// A send to a session with no entry within the gone horizon raises the wake report, on the 200
// stopped answer as on a 404, since a released Legion pod's sessions leave the session bucket with
// the pod and this send is the only sight of the message meant for them. Both ways of having no
// such entry are covered - a clean stop, and an entry past the gone horizon - and both answer
// state stopped, recipient_state gone and the record's last_seen. A session whose entry stands
// and whose probe met no responders raises none, as no lingering entry does, and answers stopped
// with its entry's age and last_seen. The routes raise their reports through the rigs' reporter
// (newRigWakeReporter).
//
// The routes are held to the give-up (heldToTheGiveUp), so the probe's bound
// (connectionProbeTimeout) never ends on its own and the probe-stopped send reads the
// no-responders answer however late it comes: a probe whose bound ended first would read
// connected. No other bound the routes arm on that clock needs to end for any answer here, the
// send route's budget (listenerSendRequestBudget) among them, so each answer is the route's own
// and no bound of the route's ends it. The listener client's own timers and its bound on an
// acknowledgement are held to the give-up too, so no bucket call, read or publish the routes make
// ends at a bound of the bus's on the machine's clock.
func TestASendRaisesTheWakeWhereTheEntryIsGoneAndNotForAProbeStoppedEntry(t *testing.T) {
	t.Parallel()
	rig := newKnownSessionRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	budgetsUntilTheDeadline(t, rig.deps)
	rig.deps.wakes = newRigWakeReporter(t, rig.url)
	rig.deps.clock = heldToTheGiveUp(t)
	conn := testnats.Connect(t, rig.url)
	t.Cleanup(conn.Close)
	wakes, err := conn.SubscribeSync(bus.LegionWakeTopic)
	if err != nil {
		t.Fatalf("subscribe to %s: %v", bus.LegionWakeTopic, err)
	}
	if err := conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the wake subscription: %v", err)
	}

	const unheld = "ses_wake_probe_stopped"
	rig.register(t, unheld, nil)
	entry := rig.entry(t, unheld)
	probeStopped := rig.send(t, unheld, nil)
	probeStopped.requireAnswer(t, "a send to an entry nothing holds the relay subject of", sessionStateStopped, session.Live)
	if probeStopped.LastSeen != entry.UpdatedAt {
		t.Fatalf("the probe-stopped answer's last_seen = %d, want the entry's %d: %s", probeStopped.LastSeen, entry.UpdatedAt, probeStopped.raw)
	}
	// A report is published off the route's path, so one naming the probe-stopped session could
	// arrive among the controls' reports below: from here on it fails every read of wakes.
	forbidWake(t, wakes, wakeKindAgent, unheld)

	const cleanlyStopped = "ses_wake_clean_stop"
	rig.register(t, cleanlyStopped, nil)
	rig.clock.Advance(time.Minute)
	rig.stop(t, cleanlyStopped)
	record := rig.record(t, cleanlyStopped)
	stopped := rig.send(t, cleanlyStopped, nil)
	stopped.requireAnswer(t, "a send to a session that stopped cleanly", sessionStateStopped, session.Gone)
	if stopped.LastSeen != record.LastSeen {
		t.Fatalf("the stopped answer's last_seen = %d, want the record's %d: %s", stopped.LastSeen, record.LastSeen, stopped.raw)
	}
	awaitWake(t, wakes, wakeKindAgent, cleanlyStopped)

	const pastHorizon = "ses_wake_past_horizon"
	storeSessionHeartbeat(t, rig.harness.client, pastHorizon, rig.harness.sessionClock.Now().Add(-(session.GoneHorizon + time.Minute)))
	if err := rig.known.RecordWithin(testwait.Context(t), session.KnownSession{SessionID: pastHorizon, Title: "a session past its horizon"}); err != nil {
		t.Fatalf("record %s: %v", pastHorizon, err)
	}
	horizonRecord := rig.record(t, pastHorizon)
	gone := rig.send(t, pastHorizon, nil)
	gone.requireAnswer(t, "a send to an entry past the gone horizon with a record", sessionStateStopped, session.Gone)
	if gone.LastSeen != horizonRecord.LastSeen {
		t.Fatalf("the past-horizon answer's last_seen = %d, want the record's %d: %s", gone.LastSeen, horizonRecord.LastSeen, gone.raw)
	}
	awaitWake(t, wakes, wakeKindAgent, pastHorizon)

	// The waits above fail on a report naming the probe-stopped session that came before the
	// controls' reports; this proof reads the wake lane up to a marker published once no report
	// is in flight, so it fails on one raised at any time before it.
	requireNoWake(t, rig.deps.wakes, wakes, wakeKindAgent, unheld)
}

// A send to a session that stopped cleanly answers from the caches it already holds and the bucket
// read a send to a missing entry makes. Over warm caches 100 of them, sent at once, send no
// JetStream API request on the consumer or stream-info subjects, and the probe of the API shows it
// is watching by seeing the one call the test makes itself (watchJetStreamAPI, which
// TestAHundredPublishesSendNoJetStreamAPIRequest uses too). The rig's connection sends nothing else
// in the window (newQuietKnownSessionRig), so what the probe counts is the send route's, however
// long the sends take.
func TestAHundredSendsToAStoppedSessionSendNoJetStreamAPIRequest(t *testing.T) {
	t.Parallel()
	// The listener client's own timers, its bound on an acknowledgement, the routes, the session
	// delivery's consumer calls and the session-consumer connection's bound on an acknowledgement
	// (the stop's resume record, bus.SessionConsumers.Delete) are held to the give-up
	// (heldToTheGiveUp), so no answer the row reads, and no consumer delete the stop starts, ends at
	// a bound on the machine's clock.
	rig := newQuietKnownSessionRigWith(t,
		[]bus.ConnectOption{startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t))},
		[]bus.ConnectOption{bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t))})
	budgetsUntilTheDeadline(t, rig.deps)
	rig.deps.clock = heldToTheGiveUp(t)
	rig.deps.consumers.clock = heldToTheGiveUp(t)
	const gone = "ses_stopped_api_free"
	rig.register(t, gone, nil)
	rig.stop(t, gone)
	rig.awaitNoConsumer(t, gone)
	// One send before the watch starts, so anything a first send would set up is already set up
	// and the window below holds the steady state.
	if warm := rig.send(t, gone, nil); warm.status != http.StatusOK || warm.State != sessionStateStopped {
		t.Fatalf("the warming send: status %d, body %s; want 200 stopped", warm.status, warm.raw)
	}

	watch := watchJetStreamAPI(t, rig.url, rig.harness.client.Conn, "$JS.API.CONSUMER.>", "$JS.API.STREAM.INFO.>")
	answers := make([]<-chan *httptest.ResponseRecorder, 100)
	for i := range answers {
		answers[i] = rig.sendInBackground(t, gone, map[string]any{"idempotency_key": "stopped-api-free-" + strconv.Itoa(i)})
	}
	for i, answered := range answers {
		if answer := readSendAnswer(t, testwait.Receive(t, "send "+strconv.Itoa(i)+" to answer", answered)); answer.status != http.StatusOK || answer.State != sessionStateStopped {
			t.Fatalf("send %d: status %d, body %s; want 200 stopped", i, answer.status, answer.raw)
		}
	}

	if calls := watch.callsBeforeControl(t, rig.harness.client.JS()); len(calls) > 0 {
		t.Fatalf("100 sends sent %d JetStream API requests: %v", len(calls), calls)
	}
}

// GET /v1/registry/<session_id> answers a stopped session only when its include list asks for
// one. Without stopped in the list the route answers the 404 for a session that stopped cleanly,
// and a live session's ordinary body, which is what the Agents page, issue_claim.go's holder
// liveness and every other reader of it read. With it, a stopped session is 200 with the record's
// own fields and no port and no host at all, a live session is its ordinary body, and a session
// neither store knows is still the 404.
func TestTheRegistryRouteAnswersAStoppedSessionOnlyWhenAsked(t *testing.T) {
	t.Parallel()
	// The listener client's own timers, its bound on an acknowledgement and the routes are held to
	// the give-up (heldToTheGiveUp), so no answer the row reads ends at a bound on the machine's clock.
	rig := newKnownSessionRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	budgetsUntilTheDeadline(t, rig.deps)
	rig.deps.clock = heldToTheGiveUp(t)
	const gone = "ses_registry_stopped"
	rig.register(t, gone, map[string]any{
		"title":        "the stopped one",
		"capabilities": []string{"aside", "btw"},
		"topics":       []string{"notifications.team.registry-state"},
	})
	stored := rig.record(t, gone)
	rig.stop(t, gone)

	for _, query := range []string{"", "?include=unresponsive"} {
		if plain := rig.registryRoute(t, gone, query); plain.Code != http.StatusNotFound {
			t.Fatalf("GET /v1/registry/%s%s: status %d, body %s; want 404", gone, query, plain.Code, plain.Body.String())
		}
	}

	for _, query := range []string{"?include=unresponsive,stopped", "?include=stopped"} {
		t.Run(query, func(t *testing.T) {
			answer := rig.registryRoute(t, gone, query)
			if answer.Code != http.StatusOK {
				t.Fatalf("GET /v1/registry/%s%s: status %d, body %s; want 200", gone, query, answer.Code, answer.Body.String())
			}
			var raw map[string]json.RawMessage
			if err := json.Unmarshal(answer.Body.Bytes(), &raw); err != nil {
				t.Fatalf("decode %s: %v", answer.Body.String(), err)
			}
			for _, key := range []string{"port", "host"} {
				if value, carried := raw[key]; carried {
					t.Fatalf("the stopped answer carries %s: %s; want the key left out entirely: %s",
						key, value, answer.Body.String())
				}
			}
			var info listenerwire.StoppedSessionInfo
			if err := json.Unmarshal(answer.Body.Bytes(), &info); err != nil {
				t.Fatalf("decode %s: %v", answer.Body.String(), err)
			}
			want := listenerwire.StoppedSessionInfo{
				SessionID:    gone,
				State:        sessionStateStopped,
				LastSeen:     stored.LastSeen,
				Title:        "the stopped one",
				Capabilities: []string{"aside", "btw"},
				Topics:       stored.Topics,
			}
			if !reflect.DeepEqual(info, want) {
				t.Fatalf("the stopped answer is %+v, want %+v: %s", info, want, answer.Body.String())
			}
		})
	}

	const live = "ses_registry_live"
	rig.register(t, live, nil)
	plainLive := rig.registryRoute(t, live, "?include=unresponsive")
	if plainLive.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/%s?include=unresponsive: status %d, body %s; want 200", live, plainLive.Code, plainLive.Body.String())
	}
	askedLive := rig.registryRoute(t, live, "?include=unresponsive,stopped")
	if askedLive.Code != http.StatusOK {
		t.Fatalf("GET /v1/registry/%s?include=unresponsive,stopped: status %d, body %s; want 200", live, askedLive.Code, askedLive.Body.String())
	}
	var plainInfo, liveInfo listenerwire.SessionInfo
	if err := json.Unmarshal(plainLive.Body.Bytes(), &plainInfo); err != nil {
		t.Fatalf("decode %s: %v", plainLive.Body.String(), err)
	}
	if err := json.Unmarshal(askedLive.Body.Bytes(), &liveInfo); err != nil {
		t.Fatalf("decode %s: %v", askedLive.Body.String(), err)
	}
	if liveInfo.State != session.Live || !reflect.DeepEqual(plainInfo, liveInfo) {
		t.Fatalf("a live session asked with stopped in the list answers %+v, want its ordinary live body %+v",
			liveInfo, plainInfo)
	}

	unknown := rig.registryRoute(t, "ses_registry_unknown", "?include=unresponsive,stopped")
	if unknown.Code != http.StatusNotFound {
		t.Fatalf("GET /v1/registry/ses_registry_unknown?include=unresponsive,stopped: status %d, body %s; want 404",
			unknown.Code, unknown.Body.String())
	}
}
