// The operator's limit on the messages each agent session sends through this listener: what the
// two settings read as, the start line, that a listener with no limit takes every message, and
// what each route answers, costs and logs for a message the limit counts.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/bus/bustest"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// senderLimitEnv is an environment holding values and nothing else, as os.Getenv reads one.
func senderLimitEnv(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

// requireSenderLimit holds limit to perMinute messages a minute and burst at once, read off the
// count itself: burst messages from one sender at one instant, then none until a minute divided
// by perMinute has passed.
func requireSenderLimit(t *testing.T, limit *senderLimit, perMinute, burst int) {
	t.Helper()
	if limit == nil {
		t.Fatalf("no limit, want %d messages a minute and %d at once", perMinute, burst)
	}
	if limit.perMinute != perMinute || limit.burst != burst {
		t.Fatalf("limit of %d messages a minute and %d at once, want %d and %d", limit.perMinute, limit.burst, perMinute, burst)
	}
	if limit.now == nil {
		t.Fatal("the limit reads no clock")
	}
	for i := range burst {
		if _, ok := limit.counts.TakeAt("ses_sender", senderLimitStart); !ok {
			t.Fatalf("message %d of a burst of %d was refused", i+1, burst)
		}
	}
	if _, ok := limit.counts.TakeAt("ses_sender", senderLimitStart); ok {
		t.Fatalf("message %d at the same instant was taken past a burst of %d", burst+1, burst)
	}
	if wait, want := limit.counts.WaitAt("ses_sender", senderLimitStart), time.Minute/time.Duration(perMinute); wait != want {
		t.Fatalf("after the burst the sender waits %s, want %s at %d messages a minute", wait, want, perMinute)
	}
}

// requireOneSenderAccepted publishes messages from one agent session to a team topic of its own
// through the publish route over deps, all at once, and holds each to a 200. Arriving together,
// they are a burst that any limit taking fewer at once would refuse part of. The time they
// took is logged and not held to a bound: with no limit no clock is read, so the time cannot
// change an answer, and a bound would fail a slow run (the race detector's) rather than a limit.
// It waits for the answers through the shared wait (testwait.Returns): its callers' routes and
// bus clients are held to the give-up (heldToTheGiveUp), so no bound of theirs ends a publish
// before the give-up, where this wait names what it waited for.
func requireOneSenderAccepted(t *testing.T, deps *listenerDeps, messages int) {
	t.Helper()
	handler := publishHandler(deps, logging.NewWithWriter("test", io.Discard))
	topic := "notifications.team.sender-limit-" + id.New()
	recorders := make([]*httptest.ResponseRecorder, messages)
	var sent sync.WaitGroup
	started := time.Now()
	for i := range recorders {
		body := fmt.Sprintf(`{"source":"agent","source_session":"ses_sender","topic":%q,"message":"message %d"}`, topic, i+1)
		request := postJSON("/v1/messages/publish", body)
		recorders[i] = httptest.NewRecorder()
		sent.Go(func() { handler.ServeHTTP(recorders[i], request) })
	}
	testwait.Returns(t, fmt.Sprintf("the %d messages from one sender to be answered", messages), sent.Wait)
	elapsed := time.Since(started)
	for i, recorder := range recorders {
		if recorder.Code != http.StatusOK {
			t.Fatalf("message %d of %d from one sender: status %d, want 200 (body: %s)", i+1, messages, recorder.Code, recorder.Body.String())
		}
	}
	t.Logf("%d messages from one sender, sent at once, all taken in %s", messages, elapsed)
}

// heldSessionStores is answeredSessionStores on a bus client whose own timers are held to the
// give-up (bus.WithClock(heldToTheGiveUp(t))): the interest and session registries' opens,
// their caches' first reads and every read a message makes of them end when the server answers,
// not at the bus's RequestTimeout on the machine's clock. Their requests wait to the shared
// give-up (untilGiveUp), as answeredSessionStores's do.
func heldSessionStores(t *testing.T) (*store.Registry, *session.SessionRegistry) {
	t.Helper()
	client := setupPublishTestClient(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)))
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

func TestSenderLimitSettings(t *testing.T) {
	t.Parallel()
	rate, burst := bus.SenderMessagesPerMinuteEnvVar, bus.SenderMessageBurstEnvVar

	for _, tc := range []struct {
		name string
		env  map[string]string
	}{
		{name: "no variable set is no limit"},
		{name: "both set blank is no limit", env: map[string]string{rate: "", burst: " \t"}},
		{name: "a rate of 0 is no limit", env: map[string]string{rate: "0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit, err := parseSenderLimit(senderLimitEnv(tc.env))
			if err != nil {
				t.Fatalf("refused: %v", err)
			}
			if limit != nil {
				t.Fatalf("a limit of %d messages a minute and %d at once, want none", limit.perMinute, limit.burst)
			}
		})
	}

	t.Run("a rate alone sets a burst equal to the rate", func(t *testing.T) {
		limit, err := parseSenderLimit(senderLimitEnv(map[string]string{rate: "4"}))
		if err != nil {
			t.Fatalf("refused: %v", err)
		}
		requireSenderLimit(t, limit, 4, 4)
	})

	t.Run("a rate and a burst", func(t *testing.T) {
		limit, err := parseSenderLimit(senderLimitEnv(map[string]string{rate: " 4 ", burst: "\t8\n"}))
		if err != nil {
			t.Fatalf("refused: %v", err)
		}
		requireSenderLimit(t, limit, 4, 8)
	})

	for _, tc := range []struct {
		name     string
		env      map[string]string
		variable string
	}{
		{name: "a rate above 60000 is refused naming the variable", env: map[string]string{rate: "60001"}, variable: rate},
		{name: "a negative rate is refused naming the variable", env: map[string]string{rate: "-1"}, variable: rate},
		{name: "a rate that is not a whole number is refused naming the variable", env: map[string]string{rate: "4.5"}, variable: rate},
		{name: "a burst of 0 is refused naming the variable", env: map[string]string{rate: "4", burst: "0"}, variable: burst},
		{name: "a burst with no rate is refused naming the variable", env: map[string]string{burst: "8"}, variable: burst},
		{name: "a burst with a rate of 0 is refused naming the variable", env: map[string]string{rate: "0", burst: "8"}, variable: burst},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit, err := parseSenderLimit(senderLimitEnv(tc.env))
			if err == nil {
				t.Fatalf("parsed %+v, want a refusal naming %s", limit, tc.variable)
			}
			if limit != nil {
				t.Fatalf("refused with a limit of %d messages a minute and %d at once, want none", limit.perMinute, limit.burst)
			}
			for _, want := range []string{tc.variable, strconv.Quote(tc.env[tc.variable])} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("refusal %q does not name %s", err, want)
				}
			}
		})
	}

	t.Run("start line for 4 messages a minute and 8 at once", func(t *testing.T) {
		limit, err := parseSenderLimit(senderLimitEnv(map[string]string{rate: "4", burst: "8"}))
		if err != nil {
			t.Fatalf("refused: %v", err)
		}
		const want = "listener sender limit: 4 messages a minute, 8 at once, for each agent session in this process"
		if got := describeSenderLimit(limit); got != want {
			t.Fatalf("start line %q, want %q", got, want)
		}
	})

	t.Run("start line for 1 message a minute and 1 at once", func(t *testing.T) {
		limit, err := parseSenderLimit(senderLimitEnv(map[string]string{rate: "1"}))
		if err != nil {
			t.Fatalf("refused: %v", err)
		}
		const want = "listener sender limit: 1 message a minute, 1 at once, for each agent session in this process"
		if got := describeSenderLimit(limit); got != want {
			t.Fatalf("start line %q, want %q", got, want)
		}
	})

	t.Run("start line for no limit", func(t *testing.T) {
		limit, err := parseSenderLimit(senderLimitEnv(nil))
		if err != nil {
			t.Fatalf("refused: %v", err)
		}
		const want = "listener sender limit: none"
		if got := describeSenderLimit(limit); got != want {
			t.Fatalf("start line %q, want %q", got, want)
		}
	})

	t.Run("a listener with no setting accepts 100 messages from one sender in one second", func(t *testing.T) {
		limit, err := parseSenderLimit(senderLimitEnv(nil))
		if err != nil {
			t.Fatalf("refused: %v", err)
		}
		// The routes, their client's own timers and its bound on an acknowledgement, and the stores'
		// client's own timers are held to the give-up (heldToTheGiveUp), so no publish of the burst
		// ends at a bound on the machine's clock.
		client := setupPublishTestClient(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		registry, sessions := heldSessionStores(t)
		requireOneSenderAccepted(t, &listenerDeps{client: client, registry: registry, sessions: sessions, senderLimit: limit, clock: heldToTheGiveUp(t)}, 100)
	})

	t.Run("listenerDeps with a zero senderLimit accepts 100 messages from one sender in one second", func(t *testing.T) {
		// The routes, their client's own timers and its bound on an acknowledgement, and the stores'
		// client's own timers are held to the give-up (heldToTheGiveUp), so no publish of the burst
		// ends at a bound on the machine's clock.
		client := setupPublishTestClient(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		registry, sessions := heldSessionStores(t)
		requireOneSenderAccepted(t, &listenerDeps{client: client, registry: registry, sessions: sessions, clock: heldToTheGiveUp(t)}, 100)
	})
}

// senderLimitStart is the instant each rig's limit is read at until a test moves the rig's clock.
// The limit reads the test's clock and not the wall's, so no answer below turns on how long a run
// takes.
var senderLimitStart = time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)

// countedMessage is the text of every message below that names none of its own.
const countedMessage = "a message the sender limit counts"

// senderLimitSentence is the 429's error with its values filled in: what a refused agent reads.
// A value of 1 takes its noun's singular, `1 message a minute` and `after 1 second`.
func senderLimitSentence(perMinute, burst, seconds int) string {
	messages, wait := fmt.Sprintf("%d messages", perMinute), fmt.Sprintf("%d seconds", seconds)
	if perMinute == 1 {
		messages = "1 message"
	}
	if seconds == 1 {
		wait = "1 second"
	}
	return fmt.Sprintf("Your sending is rate limited. This message was not sent. This listener lets one session send %s a minute and %d at once. You can send it again after %s.",
		messages, burst, wait)
}

// senderLimitRig is a listener's /v1 routes over one bus with every store open
// (knownSessionRig), the wake reports its routes raise (newRigWakeReporter) read where they arrive,
// as send_state_test.go reads them, and a sender limit read at the rig's own clock, now.
type senderLimitRig struct {
	*knownSessionRig
	now   time.Time
	wakes *natsgo.Subscription
}

// newSenderLimitRig is a senderLimitRig on the package's shared server, with options on the
// listener's client (setupPublishTestClient).
func newSenderLimitRig(t *testing.T, options ...bus.ConnectOption) *senderLimitRig {
	t.Helper()
	return newSenderLimitRigOn(t, setupPublishTestClient(t, options...), testnats.URL(t))
}

// newSenderLimitRigOnServer is a senderLimitRig on a server of its own, which the test can stop
// answering under live connections (testnats.Server.Freeze), or whose answers it can hold while
// the server goes on storing what it is sent (testnats.Server.FreezeReplies). options are added to
// the listener connection's own (bus.WithReplicas(1), and a JetStream request wait of the time
// left to the shared give-up, answeredRequests, which options may set again).
func newSenderLimitRigOnServer(t *testing.T, options ...bus.ConnectOption) (*senderLimitRig, *testnats.Server) {
	t.Helper()
	server, url := testnats.Start(t)
	client, err := bus.ConnectOwningStream([]string{url}, append([]bus.ConnectOption{bus.WithReplicas(1), answeredRequests(t)}, options...)...)
	if err != nil {
		t.Fatalf("connect the listener: %v", err)
	}
	t.Cleanup(client.Close)
	return newSenderLimitRigOn(t, client, url), server
}

// newSenderLimitRigOn is a senderLimitRig over client, a listener's connection to the server url
// names, with stores on the Open of its interest and role claim registry (newKnownSessionRigWith).
func newSenderLimitRigOn(t *testing.T, client *bus.Client, url string, stores ...store.OpenOption) *senderLimitRig {
	t.Helper()
	rig := &senderLimitRig{knownSessionRig: newKnownSessionRigWith(t, client, url, nil, stores...), now: senderLimitStart}
	rig.deps.wakes = newRigWakeReporter(t, url)
	conn := testnats.Connect(t, url)
	t.Cleanup(conn.Close)
	wakes, err := conn.SubscribeSync(bus.LegionWakeTopic)
	if err != nil {
		t.Fatalf("subscribe to %s: %v", bus.LegionWakeTopic, err)
	}
	if err := conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the wake subscription: %v", err)
	}
	rig.wakes = wakes
	return rig
}

// limit holds every sender to perMinute messages a minute and burst at once from here on, each
// sender's count full, read at the rig's clock.
func (rig *senderLimitRig) limit(perMinute, burst int) {
	rig.deps.senderLimit = newSenderLimit(perMinute, burst, func() time.Time { return rig.now })
}

// live gives sessionID a live entry advertising capabilities. The entry records no consumer
// delivery, so no probe judges it: a send to it is stored for it and answered connected.
func (rig *senderLimitRig) live(t *testing.T, sessionID string, capabilities []string) {
	t.Helper()
	if err := rig.deps.sessions.Put(sessionID, session.SessionEntry{
		MachineID: "test-machine", SelfSubscribed: true, Title: "a counted target", Capabilities: capabilities,
	}); err != nil {
		t.Fatalf("register %s: %v", sessionID, err)
	}
}

// recorded gives sessionID a known-session record advertising capabilities and no entry, as a
// session that stopped leaves behind: a send to it reports a wake before anything else is decided.
func (rig *senderLimitRig) recorded(t *testing.T, sessionID string, capabilities []string) {
	t.Helper()
	if err := rig.known.RecordWithin(testwait.Context(t), session.KnownSession{SessionID: sessionID, Title: "a stopped target", Capabilities: capabilities}); err != nil {
		t.Fatalf("record %s: %v", sessionID, err)
	}
	rig.record(t, sessionID)
}

// knownSender registers sender through the rig's routes and waits until this listener's caches
// hold its interest row and its session entry, so the sender stamp of a message it sends reads
// both from memory (senderStamp) and asks the bus nothing before the message's own publish.
func (rig *senderLimitRig) knownSender(t *testing.T, sender string) {
	t.Helper()
	rig.register(t, sender, nil)
	testwait.Eventually(t, "the listener's caches to hold "+sender+"'s interest row and session entry", func() bool {
		_, interest := rig.deps.registry.Cached(sender)
		_, err := rig.deps.sessions.Get(sender)
		return interest && err == nil
	})
}

// sendRequestFrom is a send of a message from sender to target through the rig's routes. fields
// override or add to the body's, and a nil value removes a field.
func (rig *senderLimitRig) sendRequestFrom(t *testing.T, sender, target string, fields map[string]any) *http.Request {
	t.Helper()
	body := map[string]any{"target_session": target, "source_session": sender, "message": countedMessage}
	return postJSON("/v1/messages/send", messageJSON(t, body, fields))
}

// publishRequestFrom is a publish of a message from sender to topic through the rig's routes,
// with fields as sendRequestFrom takes them.
func (rig *senderLimitRig) publishRequestFrom(t *testing.T, sender, topic string, fields map[string]any) *http.Request {
	t.Helper()
	body := map[string]any{"topic": topic, "source_session": sender, "message": countedMessage}
	return postJSON("/v1/messages/publish", messageJSON(t, body, fields))
}

// sendFrom sends a message from sender to target through the rig's routes (sendRequestFrom).
func (rig *senderLimitRig) sendFrom(t *testing.T, sender, target string, fields map[string]any) limitedAnswer {
	t.Helper()
	return serveLimited(t, rig.mux, rig.harness.logs.String, rig.sendRequestFrom(t, sender, target, fields))
}

// publishFrom publishes a message from sender to topic through the rig's routes
// (publishRequestFrom).
func (rig *senderLimitRig) publishFrom(t *testing.T, sender, topic string, fields map[string]any) limitedAnswer {
	t.Helper()
	return serveLimited(t, rig.mux, rig.harness.logs.String, rig.publishRequestFrom(t, sender, topic, fields))
}

// start serves request through the rig's routes on a goroutine of its own, so the row can act on
// what the request has done so far before it reads the answer (pendingAnswer.answer).
func (rig *senderLimitRig) start(request *http.Request) pendingAnswer {
	return startLimited(rig.mux, rig.harness.logs.String, request)
}

// endableRequest is a context for a request that ends, with context.DeadlineExceeded as a
// caller's deadline ends one, when the row calls end, and at no moment of the wall clock: its
// deadline is on a fake clock of the row's own, which end moves past it. A route derives its own
// budget from the request's context, so the request's end ends the route's work as the budget's
// end would. A row stands it in for a route budget (listenerSendRequestBudget, on the routes'
// clock) that nothing else ends in time where the row's verdict is the same wherever the request
// ends, or ends it only once the fact it reads is in.
func endableRequest(t *testing.T) (ctx context.Context, end func()) {
	t.Helper()
	clock := clocktest.New(senderLimitStart)
	ctx, cancel := clock.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx, func() { clock.Advance(time.Minute) }
}

// awaitServerStored waits until server itself, read beside its relay (testnats.Server.StoredOn),
// holds one message on subject: a message the listener sent while the relay held the server's
// answers (testnats.Server.FreezeReplies) has reached the stream, and its acknowledgement waits in
// the relay. It fails at once should pending answer first.
func (p pendingAnswer) awaitServerStored(t *testing.T, server *testnats.Server, subject string) {
	t.Helper()
	ctx := testwait.Context(t)
	what := "the server itself to store the message on " + subject + " whose acknowledgement its relay holds"
	testwait.Until(t, what, func() (uint64, bool) {
		p.requireUnanswered(t, what)
		stored := server.StoredOn(t, ctx, bus.Stream, subject)
		return stored, stored == 1
	})
}

// requireUnanswered fails the test when the request has answered already: the route ended before
// what, which the row waits for, and that wait would otherwise run on to its give-up.
func (p pendingAnswer) requireUnanswered(t *testing.T, what string) {
	t.Helper()
	select {
	case recorder := <-p.answered:
		t.Fatalf("%s %s answered %d before %s: %s", p.request.Method, p.request.URL.Path, recorder.Code, what, recorder.Body.String())
	default:
	}
}

// spend takes n messages of sender's count, each a publish to a team topic of its own that the
// route answers 200.
func (rig *senderLimitRig) spend(t *testing.T, sender string, n int) {
	t.Helper()
	topic := "notifications.team.sender-limit-spent-" + id.New()
	for i := range n {
		rig.publishFrom(t, sender, topic, nil).requireStatus(t, fmt.Sprintf("%s's message %d of its burst", sender, i+1), http.StatusOK)
	}
}

// requireCount reads sender's count with its next message, a publish to a team topic of its own:
// 200 where the count still holds a message (has), and 429 where it holds none. Each case below
// ends with it, so what a message cost is read off the count itself.
func (rig *senderLimitRig) requireCount(t *testing.T, sender string, has bool) {
	t.Helper()
	next := rig.publishFrom(t, sender, "notifications.team.sender-limit-next-"+id.New(), nil)
	if has {
		next.requireStatus(t, sender+"'s next message, its count still holding one", http.StatusOK)
	} else {
		next.requireStatus(t, sender+"'s next message, its count holding none", http.StatusTooManyRequests)
	}
	next.requireNamed(t, sender+"'s next message", sender)
}

// interceptForwards has every role forward the rig's routes make go through intercept, handed the
// forward's number among them, from 1, and the forward itself, which intercept makes or does not,
// and answers in its place. It answers the count of the forwards the routes made so far.
func (rig *senderLimitRig) interceptForwards(intercept func(n int, forward func() (func() (bus.StoredAck, error), error)) (func() (bus.StoredAck, error), error)) *int {
	return rig.interceptForwardWaits(func(n int, window time.Duration, forward func(time.Duration) (func() (bus.StoredAck, error), error)) (func() (bus.StoredAck, error), error) {
		return intercept(n, func() (func() (bus.StoredAck, error), error) { return forward(window) })
	})
}

// interceptForwardWaits is interceptForwards with the forward's wait for the stream's
// acknowledgement in intercept's hands: it is handed the wait the route gave the forward
// (forwardWindow), and makes the forward with whatever wait it passes.
func (rig *senderLimitRig) interceptForwardWaits(intercept func(n int, window time.Duration, forward func(time.Duration) (func() (bus.StoredAck, error), error)) (func() (bus.StoredAck, error), error)) *int {
	forwards := 0
	delivery := *rig.deps.delivery
	forwardRole := delivery.forwardRole
	delivery.forwardRole = func(subject string, item contracts.Envelope, msgID string, timeout time.Duration) (func() (bus.StoredAck, error), error) {
		forwards++
		return intercept(forwards, timeout, func(wait time.Duration) (func() (bus.StoredAck, error), error) {
			return forwardRole(subject, item, msgID, wait)
		})
	}
	rig.deps.delivery = &delivery
	return &forwards
}

// frozenForwardWait is the wait for the stream's acknowledgement a row gives a role forward it
// makes into a server that answers nothing (interceptForwardWaits), in place of the route's own
// (forwardWindow: the client's request wait, the time left to the shared give-up, where the rig's
// client sets one, else up to roleForwardTimeout). It ends the forward's own wait, nats.go's, which
// no module clock reaches, and no acknowledgement can come whatever its length, so the forward ends
// unacknowledged wherever the wait ends.
const frozenForwardWait = 50 * time.Millisecond

// loseFirstForwardAck has the stream store the first role forward the rig's routes make and its
// acknowledgement lost on the way back: once the stream stored it, then runs, and the forward's
// wait answers natsgo.ErrTimeout, as the wait for an acknowledgement that never arrives ends.
// Every later forward goes out as it would. It answers the count of the forwards made so far.
func (rig *senderLimitRig) loseFirstForwardAck(then func()) *int {
	return rig.interceptForwards(func(n int, forward func() (func() (bus.StoredAck, error), error)) (func() (bus.StoredAck, error), error) {
		if n > 1 {
			return forward()
		}
		// The first forward is stored, and its acknowledgement is lost on the way back.
		wait, err := forward()
		if err != nil {
			return nil, err
		}
		if _, err := wait(); err != nil {
			return nil, err
		}
		then()
		return func() (bus.StoredAck, error) { return bus.StoredAck{}, natsgo.ErrTimeout }, nil
	})
}

// messageJSON is body with fields over it, a nil value removing a field, as a request's JSON.
func messageJSON(t *testing.T, body, fields map[string]any) string {
	t.Helper()
	for key, value := range fields {
		if value == nil {
			delete(body, key)
			continue
		}
		body[key] = value
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

// limitedAnswer is one message's answer as these tests read it, with the one line the route wrote
// for it.
type limitedAnswer struct {
	status     int
	retryAfter string
	raw        string
	line       map[string]any

	Error             string `json:"error"`
	Reason            string `json:"reason"`
	RetryAfterSeconds int    `json:"retry_after_seconds"`
	MessagesPerMinute int    `json:"messages_per_minute"`
	Burst             int    `json:"burst"`
	EventID           string `json:"event_id"`
	Holder            string `json:"holder"`
	Kept              bool   `json:"kept"`
	Duplicate         bool   `json:"duplicate"`
}

// serveLimited serves request through handler and reads its answer, with the one record line the
// route wrote for it (readLimited) among those logs gained while it was served.
func serveLimited(t *testing.T, handler http.Handler, logs func() string, request *http.Request) limitedAnswer {
	t.Helper()
	before := len(logs())
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return readLimited(t, request, recorder, logs()[before:])
}

// pendingAnswer is a request a handler serves on a goroutine of its own (startLimited), whose
// answer the row reads once it has acted on what the request has done so far.
type pendingAnswer struct {
	request  *http.Request
	logs     func() string
	before   int
	answered <-chan *httptest.ResponseRecorder
}

// startLimited serves request through handler on a goroutine of its own.
func startLimited(handler http.Handler, logs func() string, request *http.Request) pendingAnswer {
	pending := pendingAnswer{request: request, logs: logs, before: len(logs())}
	pending.answered = serveInBackground(handler, request)
	return pending
}

// answer waits through the shared wait for the request's answer, and reads it as serveLimited
// does, with the one record line the route wrote among those logs gained since the request began.
func (p pendingAnswer) answer(t *testing.T) limitedAnswer {
	t.Helper()
	recorder := testwait.Receive(t, p.request.Method+" "+p.request.URL.Path+" to answer", p.answered)
	return readLimited(t, p.request, recorder, p.logs()[p.before:])
}

// readLimited reads the answer recorder holds for request, with the one record line the route
// wrote for it: the line of the route's name in written, the logs gained while it was served. A
// route writes that line as it answers, so it is there once ServeHTTP returns.
func readLimited(t *testing.T, request *http.Request, recorder *httptest.ResponseRecorder, written string) limitedAnswer {
	t.Helper()
	name := "listener publish"
	if request.URL.Path == "/v1/messages/send" {
		name = "listener send"
	}
	answer := limitedAnswer{status: recorder.Code, retryAfter: recorder.Header().Get("Retry-After"), raw: recorder.Body.String()}
	if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
		t.Fatalf("decode the answer %s: %v", answer.raw, err)
	}
	lines := linesIn(written, name, nil)
	if len(lines) != 1 {
		t.Fatalf("%s %s wrote %d %q lines, want one:\n%s", request.Method, request.URL.Path, len(lines), name, written)
	}
	answer.line = lines[0]
	return answer
}

// requireStatus fails unless the answer's status is status.
func (a limitedAnswer) requireStatus(t *testing.T, what string, status int) {
	t.Helper()
	if a.status != status {
		t.Fatalf("%s: status %d, want %d; body %s", what, a.status, status, a.raw)
	}
}

// requireOutcome fails unless the answer's line records outcome.
func (a limitedAnswer) requireOutcome(t *testing.T, what string, outcome requestOutcome) {
	t.Helper()
	if a.line["outcome"] != string(outcome) {
		t.Fatalf("%s: the line's outcome is %v, want %s; line %v", what, a.line["outcome"], outcome, a.line)
	}
}

// requireNamed fails unless the answer's line names sender in the field sender: the message cost
// sender one, or was refused for its rate.
func (a limitedAnswer) requireNamed(t *testing.T, what, sender string) {
	t.Helper()
	if got := a.line["sender"]; got != sender {
		t.Fatalf("%s: the line's sender is %v, want %s; line %v", what, got, sender, a.line)
	}
}

// requireUnnamed fails when the answer's line has the field sender: the message cost nothing and
// was not refused for its rate.
func (a limitedAnswer) requireUnnamed(t *testing.T, what string) {
	t.Helper()
	if got, named := a.line["sender"]; named {
		t.Fatalf("%s: the line names sender %v, want no sender field: the message cost nothing; line %v", what, got, a.line)
	}
}

// requireRefused fails unless the answer is the sender limit's 429 for a message past sender's
// count, at a limit of perMinute messages a minute and burst at once: Retry-After,
// retry_after_seconds and the sentence each name seconds, and the line records
// sender_rate_limited and names sender.
func (a limitedAnswer) requireRefused(t *testing.T, what, sender string, perMinute, burst, seconds int) {
	t.Helper()
	a.requireStatus(t, what, http.StatusTooManyRequests)
	if a.retryAfter != strconv.Itoa(seconds) {
		t.Fatalf("%s: Retry-After %q, want %d", what, a.retryAfter, seconds)
	}
	if a.Reason != "sender_rate_limited" || a.RetryAfterSeconds != seconds || a.MessagesPerMinute != perMinute || a.Burst != burst {
		t.Fatalf("%s: body %s, want reason sender_rate_limited, retry_after_seconds %d, messages_per_minute %d and burst %d",
			what, a.raw, seconds, perMinute, burst)
	}
	if want := senderLimitSentence(perMinute, burst, seconds); a.Error != want {
		t.Fatalf("%s: error %q, want %q", what, a.Error, want)
	}
	a.requireOutcome(t, what, outcomeSenderRateLimited)
	if a.line["status"] != float64(http.StatusTooManyRequests) {
		t.Fatalf("%s: the line's status is %v, want 429; line %v", what, a.line["status"], a.line)
	}
	a.requireNamed(t, what, sender)
}

// requireRoleSendLinesNameNoSender fails unless logs hold a role send's delivery line, and fails
// when any of those lines has the field sender: the request's own line is the one line of the
// listener that names it.
func requireRoleSendLinesNameNoSender(t *testing.T, logs string) {
	t.Helper()
	lines := linesIn(logs, "listener publish role send", nil)
	if len(lines) == 0 {
		t.Fatal("no role send wrote its delivery line, so nothing shows that line leaves out the sender")
	}
	for _, line := range lines {
		if got, named := line["sender"]; named {
			t.Fatalf("a role send's delivery line names sender %v, want the request's line alone to name it: %v", got, line)
		}
	}
}

// TestSenderLimitRoutes is check a-routes: a message past its sender's count is refused whole on
// both routes, with the 429 and a request line that alone names its sender, before it reaches the
// stream, a role's kept lane, a holder or the wake reports; and a send and a publish spend one
// count.
func TestSenderLimitRoutes(t *testing.T) {
	t.Parallel()
	// The listener client's own timers, its bound on an acknowledgement and the routes are held to
	// the give-up (heldToTheGiveUp), so no answer a row reads ends at a bound on the machine's clock.
	// The interest and role claim registry takes the routes' clock as its timer clock
	// (store.WithTimerClock), so a claim the claim route makes reads and arms its tries' deadline on
	// the clock that armed the route's budget.
	routes := heldToTheGiveUp(t)
	rig := newSenderLimitRigOn(t, setupPublishTestClient(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t))),
		testnats.URL(t), store.WithTimerClock(routes))
	budgetsUntilTheDeadline(t, rig.deps)
	rig.deps.clock = routes

	t.Run("send after the burst: 429, Retry-After, body, sentence, line naming the sender, nothing stored", func(t *testing.T) {
		rig.limit(4, 2)
		const sender, target = "ses_routes_send", "ses_routes_send_target"
		rig.live(t, target, nil)
		for i := range 2 {
			rig.sendFrom(t, sender, target, nil).requireStatus(t, fmt.Sprintf("send %d of the burst", i+1), http.StatusOK)
		}
		rig.sendFrom(t, sender, target, nil).requireRefused(t, "the send after the burst", sender, 4, 2, 15)
		if stored := rig.storedOn(t, contracts.LegacyAgentSubject(target)); stored != 2 {
			t.Fatalf("the stream holds %d messages for %s, want the burst's 2 and none of the refused send", stored, target)
		}
		rig.requireCount(t, sender, false)
	})

	t.Run("publish after the burst: 429, Retry-After, body, sentence, line naming the sender, nothing stored", func(t *testing.T) {
		rig.limit(4, 2)
		const sender = "ses_routes_publish"
		topic := "notifications.team.sender-limit-routes-" + id.New()
		for i := range 2 {
			rig.publishFrom(t, sender, topic, nil).requireStatus(t, fmt.Sprintf("publish %d of the burst", i+1), http.StatusOK)
		}
		rig.publishFrom(t, sender, topic, nil).requireRefused(t, "the publish after the burst", sender, 4, 2, 15)
		if stored := rig.storedOn(t, topic); stored != 2 {
			t.Fatalf("the stream holds %d messages on %s, want the burst's 2 and none of the refused publish", stored, topic)
		}
		rig.requireCount(t, sender, false)
	})

	t.Run("role message after the burst: not kept, no wake, and the session that claims the role next gets nothing of it", func(t *testing.T) {
		rig.limit(4, 2)
		const (
			sender   = "ses_routes_role"
			other    = "ses_routes_role_other"
			claimant = "ses_routes_role_claimant"
			role     = "routes-refused-role"
			refused  = "the role message after the burst"
			taken    = "the role message the claimant takes"
		)
		before := len(rig.harness.logs.String())
		rig.spend(t, sender, 2)
		rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, map[string]any{"message": refused}).
			requireRefused(t, "the role message after the burst", sender, 4, 2, 15)
		// Another sender's message to the role with keep false reports the wake and keeps nothing,
		// so the rig is shown to read the role's wake reports, and that one is the only one.
		unkept := rig.publishFrom(t, other, contracts.RoleTopicPrefix+role, map[string]any{"keep": false})
		unkept.requireStatus(t, "another sender's message with keep false", http.StatusNotFound)
		awaitWake(t, rig.wakes, wakeKindRole, role)
		requireNoWake(t, rig.deps.wakes, rig.wakes, wakeKindRole, role)
		assertNothingKept(t, rig.harness.client, role)

		rig.register(t, claimant, nil)
		rig.post(t, "/v1/roles/set", `{"session_id":"`+claimant+`","role":"`+role+`"}`)
		delivered := rig.publishFrom(t, other, contracts.RoleTopicPrefix+role, map[string]any{"message": taken})
		delivered.requireStatus(t, "another sender's message to the claimant", http.StatusOK)
		if delivered.Holder != claimant {
			t.Fatalf("the message after the claim went to %q, want %s; body %s", delivered.Holder, claimant, delivered.raw)
		}
		stored, err := readStored(testwait.Context(t), rig.harness.client, contracts.LegacyAgentSubject(claimant))
		if err != nil {
			t.Fatalf("read what the stream holds for %s: %v", claimant, err)
		}
		var summaries []string
		for _, message := range stored {
			var item contracts.Envelope
			if err := json.Unmarshal(message.Data, &item); err != nil {
				t.Fatalf("decode a message stored for %s: %v", claimant, err)
			}
			summaries = append(summaries, item.PayloadSummary)
		}
		if len(summaries) != 1 || summaries[0] != taken {
			t.Fatalf("the stream holds %q for %s, want only %q and nothing of %q", summaries, claimant, taken, refused)
		}
		requireRoleSendLinesNameNoSender(t, rig.harness.logs.String()[before:])
		rig.requireCount(t, sender, false)
	})

	t.Run("send after the burst to a session with no entry publishes no wake", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, other, gone = "ses_routes_unwoken", "ses_routes_unwoken_other", "ses_routes_unwoken_target"
		rig.spend(t, sender, 1)
		rig.sendFrom(t, sender, gone, nil).requireRefused(t, "the send after the burst", sender, 4, 1, 15)
		// Another sender's send to the same session is answered 404 with its wake reported, so the
		// rig is shown to read the session's wake reports, and that one is the only one.
		rig.sendFrom(t, other, gone, nil).requireStatus(t, "another sender's send", http.StatusNotFound)
		awaitWake(t, rig.wakes, wakeKindAgent, gone)
		requireNoWake(t, rig.deps.wakes, rig.wakes, wakeKindAgent, gone)
		rig.requireCount(t, sender, false)
	})

	t.Run("a send and a publish from one sender spend one count", func(t *testing.T) {
		rig.limit(4, 1)
		const sendFirst, publishFirst, target = "ses_routes_send_first", "ses_routes_publish_first", "ses_routes_both_target"
		rig.live(t, target, nil)
		topic := "notifications.team.sender-limit-both-" + id.New()
		rig.sendFrom(t, sendFirst, target, nil).requireStatus(t, "the send", http.StatusOK)
		rig.publishFrom(t, sendFirst, topic, nil).requireRefused(t, "the publish after the send", sendFirst, 4, 1, 15)
		rig.publishFrom(t, publishFirst, topic, nil).requireStatus(t, "the publish", http.StatusOK)
		rig.sendFrom(t, publishFirst, target, nil).requireRefused(t, "the send after the publish", publishFirst, 4, 1, 15)
		rig.requireCount(t, sendFirst, false)
		rig.requireCount(t, publishFirst, false)
	})

	t.Run("Retry-After is 10 when two-thirds of a message is missing at 4 a minute", func(t *testing.T) {
		rig.limit(4, 1)
		const sender = "ses_routes_two_thirds"
		rig.spend(t, sender, 1)
		// A message comes back every 15 s, so 5 s after the take a third of it is back.
		rig.now = rig.now.Add(5 * time.Second)
		rig.publishFrom(t, sender, "notifications.team.sender-limit-wait-"+id.New(), nil).
			requireRefused(t, "the message 5 s after the burst", sender, 4, 1, 10)
		rig.requireCount(t, sender, false)
	})

	t.Run("Retry-After is 1 when the wait is below a second at 60000 a minute", func(t *testing.T) {
		rig.limit(60000, 1)
		const sender = "ses_routes_millisecond"
		rig.spend(t, sender, 1)
		rig.publishFrom(t, sender, "notifications.team.sender-limit-wait-"+id.New(), nil).
			requireRefused(t, "the message after the burst", sender, 60000, 1, 1)
		rig.requireCount(t, sender, false)
	})

	t.Run("the sentence reads 1 message a minute and after 1 second at a rate of 1 and a wait below a second", func(t *testing.T) {
		rig.limit(1, 1)
		const sender = "ses_routes_singular"
		rig.spend(t, sender, 1)
		// A message comes back every 60 s, so 59.5 s after the take half a second is left.
		rig.now = rig.now.Add(59500 * time.Millisecond)
		refused := rig.publishFrom(t, sender, "notifications.team.sender-limit-wait-"+id.New(), nil)
		refused.requireRefused(t, "the message 59.5 s after the burst", sender, 1, 1, 1)
		for _, want := range []string{"send 1 message a minute and 1 at once", "after 1 second."} {
			if !strings.Contains(refused.Error, want) {
				t.Fatalf("the sentence %q does not read %q", refused.Error, want)
			}
		}
		rig.requireCount(t, sender, false)
	})

	t.Run("publish after the burst to a topic the stream does not store still answers 400", func(t *testing.T) {
		rig.limit(4, 1)
		const sender = "ses_routes_uncaptured"
		rig.spend(t, sender, 1)
		uncaptured := rig.publishFrom(t, sender, "notifications.teamx.sender-limit", nil)
		uncaptured.requireStatus(t, "the publish to an uncaptured topic", http.StatusBadRequest)
		uncaptured.requireOutcome(t, "the publish to an uncaptured topic", outcomeInvalidRequest)
		if !strings.Contains(uncaptured.Error, "no stream subject captures") {
			t.Fatalf("the 400 says %q, want the refusal of a topic no stream subject captures", uncaptured.Error)
		}
		uncaptured.requireUnnamed(t, "the publish to an uncaptured topic")
		rig.requireCount(t, sender, false)
	})
}

// TestSenderLimitCost is check a-cost: a message costs its sender one where the listener stores
// it, may have stored it or reports a wake for it, and nothing where it refuses it before both, or
// finds it a repeat or an echo. Each case reads what the message cost off the count with the
// sender's next message, and off the field sender on the message's own line.
func TestSenderLimitCost(t *testing.T) {
	t.Parallel()
	// The listener client's own timers, its bound on an acknowledgement, the routes and the delivery
	// configuration are held to the give-up (heldToTheGiveUp), so no answer a row reads ends at a
	// bound on the machine's clock: a keep's window (roleKeepPublishWindow) and its read of the
	// role's holder among them. A row on a rig of its own says which of those clocks it holds, moves
	// or keeps real.
	rig := newSenderLimitRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	budgetsUntilTheDeadline(t, rig.deps)
	rig.deps.clock = heldToTheGiveUp(t)
	rig.deps.delivery.clock = heldToTheGiveUp(t)
	logs := rig.harness.logs.String
	steer := map[string]any{"payload": `{"delivery":{"mode":"steer"}}`}

	// The send's read of its target is bounded on the routes' clock (sendSessionReadTimeout,
	// liveSessionEntry), so the row moves a fake past that bound once the read has armed it, and the
	// frozen bucket's silence ends the send there rather than a second later.
	t.Run("send while the bus is down before any wake report (503) costs nothing", func(t *testing.T) {
		// The freeze cuts no connection, so the listener client's own timers and its bound on an
		// acknowledgement are held to the give-up (heldToTheGiveUp): the sender's next message, after
		// the thaw, is answered when the stream answers it. The routes run on the row's own fake.
		frozen, server := newSenderLimitRigOnServer(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		frozen.limit(4, 1)
		routes := clocktest.New(senderLimitStart)
		frozen.deps.clock = routes
		const sender, target = "ses_cost_bus_down", "ses_cost_bus_down_target"
		thaw := server.Freeze(t)
		t.Cleanup(thaw)
		pending := frozen.start(frozen.sendRequestFrom(t, sender, target, nil))
		readEnds := routes.Now().Add(sendSessionReadTimeout)
		routes.AwaitArmedAt(t, "the send's read of its target from the frozen bucket", readEnds)
		routes.Set(readEnds)
		down := pending.answer(t)
		thaw()
		down.requireStatus(t, "the send while the bus is down", http.StatusServiceUnavailable)
		down.requireOutcome(t, "the send while the bus is down", outcomeBusUnavailable)
		down.requireUnnamed(t, "the send while the bus is down")
		requireNoWake(t, frozen.deps.wakes, frozen.wakes, wakeKindAgent, target)
		frozen.requireCount(t, sender, true)
	})

	// A publish that waits for NATS to reconnect sends nothing: the bus answers the route's
	// deadline before any send (bus.ErrUnacknowledged does not wrap it), so the stream cannot hold
	// the message and the 503 gives the take back. The sender's rows are in the listener's caches,
	// so the sender stamp asks the bus nothing and the publish reaches the bus's wait for the
	// connection, which arms the publish's acknowledgement bound on acks (a fake the row never
	// moves): once that is armed, the request ends. The client redials at once after the cut
	// (bus.WithPromptReconnect), so the row's wait for the reconnect after the restart is short.
	t.Run("topic publish while the listener waits for NATS to reconnect, sending nothing (503) costs nothing", func(t *testing.T) {
		acks := clocktest.New(senderLimitStart)
		down, server := newSenderLimitRigOnServer(t, startGuardAtGiveUp(t), bus.WithPromptReconnect(), bus.WithPublishAcknowledgementClock(acks), bus.WithBucketReadTimeout(untilGiveUp(t)))
		budgetsUntilTheDeadline(t, down.deps)
		// The routes are held to the give-up (heldToTheGiveUp), so the publish ends at the request's
		// end below and at no budget of the route's. The client keeps its own clock: the row stops and
		// starts its server, and the client must reconnect. So the bound the bus arms on that clock for
		// each bucket read it bounds itself (RequestTimeout) takes the time left to the give-up
		// instead (bus.WithBucketReadTimeout), and a read the server never answers ends there.
		down.deps.clock = heldToTheGiveUp(t)
		down.limit(4, 1)
		const sender = "ses_cost_reconnecting"
		down.knownSender(t, sender)
		client := down.harness.client
		server.Stop(t)
		testwait.Eventually(t, "the listener's connection to reconnect after its server stopped", func() bool {
			return !client.Connected() && client.Connection().IsReconnecting()
		})
		// The request's end stands in for the route's budget (listenerSendRequestBudget, on the
		// routes' clock, here held to the give-up): the same 503 that sent nothing wherever it lands.
		ctx, end := endableRequest(t)
		armed := len(acks.Armed())
		pending := down.start(down.publishRequestFrom(t, sender, "notifications.team.sender-limit-reconnecting-"+id.New(), nil).WithContext(ctx))
		acks.AwaitArmed(t, "the publish's acknowledgement bound, armed as the publish waits for the connection", armed+1)
		end()
		unsent := pending.answer(t)
		unsent.requireStatus(t, "the publish while NATS reconnects", http.StatusServiceUnavailable)
		unsent.requireOutcome(t, "the publish while NATS reconnects", outcomeBusUnavailable)
		unsent.requireUnnamed(t, "the publish while NATS reconnects")
		server.Start(t)
		testwait.Eventually(t, "the listener's bus to answer again after its server started", func() bool {
			if !client.Connected() {
				return false
			}
			_, err := client.JS().StreamInfo(bus.Stream)
			return err == nil
		})
		down.requireCount(t, sender, true)
	})

	t.Run("duplicate of a stored message (a send repeated under the transport's UUID key) costs nothing", func(t *testing.T) {
		rig.limit(4, 2)
		const sender, target = "ses_cost_send_repeat", "ses_cost_send_repeat_target"
		rig.live(t, target, nil)
		key := map[string]any{"idempotency_key": uuid.NewString()}
		first := rig.sendFrom(t, sender, target, key)
		first.requireStatus(t, "the first send", http.StatusOK)
		first.requireNamed(t, "the first send", sender)
		repeat := rig.sendFrom(t, sender, target, key)
		repeat.requireStatus(t, "the repeated send", http.StatusOK)
		if !repeat.Duplicate {
			t.Fatalf("the repeated send under one UUID key answered %s, want duplicate", repeat.raw)
		}
		repeat.requireUnnamed(t, "the repeated send")
		rig.requireCount(t, sender, true)
	})

	t.Run("duplicate of a stored message (a topic publish repeated under one idempotency key) costs nothing", func(t *testing.T) {
		rig.limit(4, 2)
		const sender = "ses_cost_publish_repeat"
		topic := "notifications.team.sender-limit-repeat-" + id.New()
		key := map[string]any{"idempotency_key": uuid.NewString()}
		first := rig.publishFrom(t, sender, topic, key)
		first.requireStatus(t, "the first publish", http.StatusOK)
		first.requireNamed(t, "the first publish", sender)
		repeat := rig.publishFrom(t, sender, topic, key)
		repeat.requireStatus(t, "the repeated publish", http.StatusOK)
		repeat.requireUnnamed(t, "the repeated publish")
		if stored := rig.storedOn(t, topic); stored != 1 {
			t.Fatalf("the stream holds %d messages on %s, want the one the repeat duplicates", stored, topic)
		}
		rig.requireCount(t, sender, true)
	})

	t.Run("duplicate after a wake report costs nothing", func(t *testing.T) {
		rig.limit(4, 2)
		const sender, target = "ses_cost_woken_repeat", "ses_cost_woken_repeat_target"
		rig.recorded(t, target, nil)
		key := map[string]any{"idempotency_key": uuid.NewString()}
		first := rig.sendFrom(t, sender, target, key)
		first.requireStatus(t, "the first send", http.StatusOK)
		first.requireNamed(t, "the first send", sender)
		awaitWake(t, rig.wakes, wakeKindAgent, target)
		repeat := rig.sendFrom(t, sender, target, key)
		repeat.requireStatus(t, "the repeated send", http.StatusOK)
		if !repeat.Duplicate {
			t.Fatalf("the repeated send under one UUID key answered %s, want duplicate", repeat.raw)
		}
		awaitWake(t, rig.wakes, wakeKindAgent, target)
		repeat.requireUnnamed(t, "the repeated send")
		rig.requireCount(t, sender, true)
	})

	t.Run("echo of the sender's own message costs nothing", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, role = "ses_cost_echo", "cost-echo"
		claimRoleFor(t, rig.deps.registry, rig.deps.sessions, sender, role, nil)
		before := len(logs())
		echo := rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, nil)
		echo.requireStatus(t, "the message to the sender's own role", http.StatusOK)
		if echo.Holder != sender {
			t.Fatalf("the echo answered holder %q, want the sender %s; body %s", echo.Holder, sender, echo.raw)
		}
		echo.requireUnnamed(t, "the echo")
		requireRoleSendLinesNameNoSender(t, logs()[before:])
		rig.requireCount(t, sender, true)
	})

	t.Run("repeat of a kept copy (202 after the wake) costs nothing", func(t *testing.T) {
		rig.limit(4, 2)
		const sender, role = "ses_cost_kept_repeat", "cost-kept-repeat"
		key := map[string]any{"idempotency_key": uuid.NewString()}
		before := len(logs())
		first := rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, key)
		first.requireStatus(t, "the first kept message", http.StatusAccepted)
		first.requireNamed(t, "the first kept message", sender)
		awaitWake(t, rig.wakes, wakeKindRole, role)
		repeat := rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, key)
		repeat.requireStatus(t, "the repeated kept message", http.StatusAccepted)
		if !repeat.Kept || repeat.EventID != first.EventID {
			t.Fatalf("the repeat answered %s, want kept with the first copy's event %s", repeat.raw, first.EventID)
		}
		awaitWake(t, rig.wakes, wakeKindRole, role)
		repeat.requireUnnamed(t, "the repeated kept message")
		requireRoleSendLinesNameNoSender(t, logs()[before:])
		rig.requireCount(t, sender, true)
	})

	t.Run("403 for a target with an entry costs nothing", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, target = "ses_cost_entry_403", "ses_cost_entry_403_target"
		rig.live(t, target, []string{"aside"})
		refused := rig.sendFrom(t, sender, target, steer)
		refused.requireStatus(t, "the steer to a target that takes aside alone", http.StatusForbidden)
		refused.requireOutcome(t, "the steer to a target that takes aside alone", outcomeCapabilityRefused)
		refused.requireUnnamed(t, "the steer to a target that takes aside alone")
		rig.requireCount(t, sender, true)
	})

	t.Run("409 for a target with an entry costs nothing", func(t *testing.T) {
		rig.limit(4, 1)
		// The routes are held to the give-up (heldToTheGiveUp), a fake of this row's own in place
		// of the rig's, so the probe's bound (connectionProbeTimeout) never ends on its own and the
		// send reads the no-responders answer however late it comes: a probe whose bound ended first
		// would read connected.
		routes := rig.deps.clock
		rig.deps.clock = heldToTheGiveUp(t)
		t.Cleanup(func() { rig.deps.clock = routes })
		const sender, target = "ses_cost_entry_409", "ses_cost_entry_409_target"
		// A registration in consumer mode that nothing holds the relay subject of: the probe meets
		// no responders, so the entry reads stopped and no wake is reported for it.
		rig.register(t, target, nil)
		stopped := rig.sendFrom(t, sender, target, map[string]any{"connected_only": true})
		stopped.requireStatus(t, "the connected_only send to a stopped entry", http.StatusConflict)
		stopped.requireOutcome(t, "the connected_only send to a stopped entry", outcomeSessionStopped)
		stopped.requireUnnamed(t, "the connected_only send to a stopped entry")
		requireNoWake(t, rig.deps.wakes, rig.wakes, wakeKindAgent, target)
		rig.requireCount(t, sender, true)
	})

	t.Run("role message its holder cannot take (403) costs nothing", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, holder, role = "ses_cost_role_403", "ses_cost_role_403_holder", "cost-role-refused"
		claimRoleFor(t, rig.deps.registry, rig.deps.sessions, holder, role, []string{"aside"})
		before := len(logs())
		refused := rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, steer)
		refused.requireStatus(t, "the steer to a holder that takes aside alone", http.StatusForbidden)
		refused.requireUnnamed(t, "the steer to a holder that takes aside alone")
		requireRoleSendLinesNameNoSender(t, logs()[before:])
		rig.requireCount(t, sender, true)
	})

	t.Run("role message repeated to the holder that has it costs nothing", func(t *testing.T) {
		rig.limit(4, 2)
		const sender, holder, role = "ses_cost_role_repeat", "ses_cost_role_repeat_holder", "cost-role-repeat"
		claimRoleFor(t, rig.deps.registry, rig.deps.sessions, holder, role, nil)
		key := map[string]any{"idempotency_key": uuid.NewString()}
		before := len(logs())
		first := rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, key)
		first.requireStatus(t, "the first role message", http.StatusOK)
		first.requireNamed(t, "the first role message", sender)
		repeat := rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, key)
		repeat.requireStatus(t, "the repeated role message", http.StatusOK)
		repeat.requireUnnamed(t, "the repeated role message")
		if stored := rig.storedOn(t, contracts.LegacyAgentSubject(holder)); stored != 1 {
			t.Fatalf("the stream holds %d forwards for %s, want the first message's one", stored, holder)
		}
		requireRoleSendLinesNameNoSender(t, logs()[before:])
		rig.requireCount(t, sender, true)
	})

	t.Run("200 that stores a message costs one", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, target = "ses_cost_stored", "ses_cost_stored_target"
		rig.live(t, target, nil)
		stored := rig.sendFrom(t, sender, target, nil)
		stored.requireStatus(t, "the send", http.StatusOK)
		stored.requireNamed(t, "the send", sender)
		rig.requireCount(t, sender, false)
	})

	t.Run("role message delivered to its live holder (200) costs one", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, holder, role = "ses_cost_role_delivered", "ses_cost_role_delivered_holder", "cost-role-delivered"
		claimRoleFor(t, rig.deps.registry, rig.deps.sessions, holder, role, nil)
		before := len(logs())
		delivered := rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, nil)
		delivered.requireStatus(t, "the role message", http.StatusOK)
		if delivered.Holder != holder {
			t.Fatalf("the role message went to %q, want %s; body %s", delivered.Holder, holder, delivered.raw)
		}
		delivered.requireNamed(t, "the role message", sender)
		requireRoleSendLinesNameNoSender(t, logs()[before:])
		rig.requireCount(t, sender, false)
	})

	t.Run("role message kept for a later holder (202) costs one", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, role = "ses_cost_kept", "cost-kept"
		before := len(logs())
		kept := rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, nil)
		kept.requireStatus(t, "the message to a role nobody holds", http.StatusAccepted)
		if !kept.Kept {
			t.Fatalf("the message to a role nobody holds answered %s, want kept", kept.raw)
		}
		kept.requireNamed(t, "the kept message", sender)
		awaitWake(t, rig.wakes, wakeKindRole, role)
		requireRoleSendLinesNameNoSender(t, logs()[before:])
		rig.requireCount(t, sender, false)
	})

	// A keep whose first send went out unanswered and whose resend the stream refused as in
	// process may have stored the copy itself, and here it did: the next send's duplicate names
	// the keep's own copy, which is no repeat (publishPastInProcess answers it Resent), so the
	// 202 costs one, as a copy the keep stored does, and the wake's mark is not forgiven.
	t.Run("role message kept after its own unanswered send stored the copy (202) costs one", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, role = "ses_cost_kept_own_send", "cost-kept-own-send"
		original := rig.deps.delivery
		t.Cleanup(func() { rig.deps.delivery = original })
		delivery := *original
		sends := 0
		delivery.keepPublish = func(ctx context.Context, subject string, item contracts.Envelope, msgID string) (bus.StoredAck, error) {
			sends++
			ack, err := original.keepPublish(ctx, subject, item, msgID)
			if sends == 1 && err == nil {
				return bus.StoredAck{}, fmt.Errorf("%w: %w", bus.ErrUnacknowledged,
					fmt.Errorf("%w: nats: duplicate message id is in process", bus.ErrDuplicateInProcess))
			}
			return ack, err
		}
		// The keep pauses inProcessPause after the stream's refusal before it sends again, on the
		// delivery configuration's clock, here a fake of the row's own that the row moves past the
		// pause once the keep has armed it. The keep's window (roleKeepPublishWindow) runs on the
		// same fake, armed before the pause and due after it, so the move ends the pause alone.
		pauses := clocktest.New(senderLimitStart)
		delivery.clock = pauses
		rig.deps.delivery = &delivery
		pending := rig.start(rig.publishRequestFrom(t, sender, contracts.RoleTopicPrefix+role, nil))
		pauseEnds := pauses.Now().Add(inProcessPause)
		pauses.AwaitArmedAt(t, "the keep's pause after the stream refused its first send as in process", pauseEnds)
		armed, moved := pauses.SetWhen(func(_ time.Time, armed []time.Time) (time.Time, bool) {
			for _, at := range armed {
				if at.Before(pauseEnds) {
					return pauseEnds, false
				}
			}
			return pauseEnds, true
		})
		if !moved {
			t.Fatalf("the keep's clock holds the deadlines %v, want none due before its pause ends at %s, which the move past the pause would end too", armed, pauseEnds)
		}
		kept := pending.answer(t)
		kept.requireStatus(t, "the kept message whose first send went unanswered", http.StatusAccepted)
		if !kept.Kept || sends != 2 {
			t.Fatalf("the message answered %s after %d keep sends, want kept after two", kept.raw, sends)
		}
		kept.requireNamed(t, "the kept message whose first send went unanswered", sender)
		awaitWake(t, rig.wakes, wakeKindRole, role)
		rig.requireCount(t, sender, false)
	})

	t.Run("role message with no holder and keep false (404 after a wake report) costs one", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, role = "ses_cost_unkept", "cost-unkept"
		before := len(logs())
		unkept := rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, map[string]any{"keep": false})
		unkept.requireStatus(t, "the message with keep false", http.StatusNotFound)
		unkept.requireOutcome(t, "the message with keep false", outcomeRoleUnclaimed)
		unkept.requireNamed(t, "the message with keep false", sender)
		awaitWake(t, rig.wakes, wakeKindRole, role)
		assertNothingKept(t, rig.harness.client, role)
		requireRoleSendLinesNameNoSender(t, logs()[before:])
		rig.requireCount(t, sender, false)
	})

	t.Run("send to a session with no entry (404 after a wake report) costs one", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, gone = "ses_cost_gone", "ses_cost_gone_target"
		missing := rig.sendFrom(t, sender, gone, nil)
		missing.requireStatus(t, "the send to a session nobody knows", http.StatusNotFound)
		missing.requireOutcome(t, "the send to a session nobody knows", outcomeNoLiveSession)
		missing.requireNamed(t, "the send to a session nobody knows", sender)
		awaitWake(t, rig.wakes, wakeKindAgent, gone)
		rig.requireCount(t, sender, false)
	})

	t.Run("403 after a wake report costs one", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, target = "ses_cost_record_403", "ses_cost_record_403_target"
		rig.recorded(t, target, []string{"aside"})
		refused := rig.sendFrom(t, sender, target, steer)
		refused.requireStatus(t, "the steer to a record that takes aside alone", http.StatusForbidden)
		refused.requireOutcome(t, "the steer to a record that takes aside alone", outcomeCapabilityRefused)
		refused.requireNamed(t, "the steer to a record that takes aside alone", sender)
		awaitWake(t, rig.wakes, wakeKindAgent, target)
		rig.requireCount(t, sender, false)
	})

	t.Run("409 after a wake report costs one", func(t *testing.T) {
		rig.limit(4, 1)
		const sender, target = "ses_cost_record_409", "ses_cost_record_409_target"
		rig.recorded(t, target, nil)
		stopped := rig.sendFrom(t, sender, target, map[string]any{"connected_only": true})
		stopped.requireStatus(t, "the connected_only send to a record", http.StatusConflict)
		stopped.requireOutcome(t, "the connected_only send to a record", outcomeSessionStopped)
		stopped.requireNamed(t, "the connected_only send to a record", sender)
		awaitWake(t, rig.wakes, wakeKindAgent, target)
		rig.requireCount(t, sender, false)
	})

	t.Run("send to a session with only a record while the stream is full (503 stream_full after the wake) costs one", func(t *testing.T) {
		// The listener client's own timers, its bound on an acknowledgement and the routes are held
		// to the give-up (heldToTheGiveUp): the 503 is the full stream's refusal, not a bound's end.
		client := setupPublishTestClient(t, bus.WithStreamMaxBytes(16<<10), startGuardAtGiveUp(t),
			bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		full := newSenderLimitRigOn(t, client, testnats.URL(t))
		full.deps.clock = heldToTheGiveUp(t)
		full.limit(4, 1)
		const sender, target = "ses_cost_full", "ses_cost_full_target"
		full.recorded(t, target, nil)
		bustest.FillStream(t, client)
		refused := full.sendFrom(t, sender, target, nil)
		refused.requireStatus(t, "the send to a full stream", http.StatusServiceUnavailable)
		refused.requireOutcome(t, "the send to a full stream", outcomeStreamFull)
		refused.requireNamed(t, "the send to a full stream", sender)
		awaitWake(t, full.wakes, wakeKindAgent, target)
		full.requireCount(t, sender, false)
	})

	// A publish whose acknowledgement does not arrive in time may have stored the message, so the
	// 503 costs one (bus.ErrUnacknowledged). The sender's rows are in the listener's caches, so the
	// publish route's one read, the sender stamp's, which only enriches the envelope, asks the bus
	// nothing, and the publish is the first thing the route sends. The server's answers stop
	// reaching the listener before it (testnats.Server.FreezeReplies): the server stores the
	// publish and its acknowledgement waits in the relay. The request ends once the server holds
	// the message, so it ends after the send however long the send took.
	t.Run("topic publish answered 503 after the listener sent it, its acknowledgement lost, costs one", func(t *testing.T) {
		// The listener client's own timers, its bound on an acknowledgement and the routes are held
		// to the give-up (heldToTheGiveUp): the hold of the server's answers cuts no connection, and
		// only the request's end below ends the publish.
		lost, server := newSenderLimitRigOnServer(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		budgetsUntilTheDeadline(t, lost.deps)
		lost.deps.clock = heldToTheGiveUp(t)
		lost.limit(4, 1)
		const sender = "ses_cost_publish_unacknowledged"
		lost.knownSender(t, sender)
		topic := "notifications.team.sender-limit-unacknowledged-" + id.New()
		thaw := server.FreezeReplies(t)
		t.Cleanup(thaw)
		// The request's end stands in for the route's budget (listenerSendRequestBudget, on the
		// routes' clock, here held to the give-up): the same 503 wherever it lands after the send.
		ctx, end := endableRequest(t)
		pending := lost.start(lost.publishRequestFrom(t, sender, topic, nil).WithContext(ctx))
		pending.awaitServerStored(t, server, topic)
		end()
		unacknowledged := pending.answer(t)
		thaw()
		unacknowledged.requireStatus(t, "the publish whose acknowledgement was lost", http.StatusServiceUnavailable)
		unacknowledged.requireOutcome(t, "the publish whose acknowledgement was lost", outcomeBusUnavailable)
		unacknowledged.requireNamed(t, "the publish whose acknowledgement was lost", sender)
		if stored := lost.storedOn(t, topic); stored != 1 {
			t.Fatalf("the stream holds %d messages on %s through the listener's connection, want the publish whose acknowledgement was lost", stored, topic)
		}
		lost.requireCount(t, sender, false)
	})

	// The same holds for a send to a target with an entry, which the send probes. The target is a
	// registration in consumer mode, and its entry and the sender's rows are in the listener's
	// caches, so nothing the send reads asks the bus before its probe and its publish. A stand-in
	// for the target's plugin hears the probe and answers nothing. The probe flushes its request
	// right after it publishes it, and waits for the answer to that flush on the wall clock before
	// its wait for a reply begins (bus.Client.RequestCore), so the stand-in flushes the listener's
	// connection too, whose flushes the server answers in order, and only once that flush is
	// answered holds the server's answers (testnats.Server.FreezeReplies). The probe writes its
	// flush in the same step as its request, and the stand-in writes its own only once that request
	// has crossed the server to it, so the probe's flush is answered first. A probe paused between
	// its publish and its flush for longer than that crossing would find its flush held, and the
	// row would then fail. The routes run on a fake clock, on which the probe armed its bound
	// (connectionProbeTimeout) before it sent the request the stand-in heard, and on which the route
	// arms its budget too, which is not due by the probe's bound. The row moves that clock past the
	// probe's bound, so the probe reads the silence as connected and the send publishes to the
	// server whose answers are held: the server stores the message and its acknowledgement waits in
	// the relay.
	t.Run("send to a live target answered 503 after the listener sent it, its acknowledgement lost, costs one", func(t *testing.T) {
		// The listener client's own timers and its bound on an acknowledgement are held to the
		// give-up (heldToTheGiveUp): the hold of the server's answers cuts no connection, and only the
		// request's end below ends the send. The routes run on the row's own fake, which it moves
		// past the probe's bound.
		lost, server := newSenderLimitRigOnServer(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		budgetsUntilTheDeadline(t, lost.deps)
		lost.limit(4, 1)
		routes := clocktest.New(senderLimitStart)
		lost.deps.clock = routes
		const sender, target = "ses_cost_send_unacknowledged", "ses_cost_send_unacknowledged_target"
		subject := contracts.LegacyAgentSubject(target)
		lost.register(t, target, nil)
		lost.knownSender(t, sender)
		testwait.Eventually(t, "the listener's session cache to hold "+target+"'s entry", func() bool {
			_, state := lost.deps.sessions.Lookup(target)
			return notGone(state)
		})
		// probeHeard is what the stand-in did on hearing the probe: the thaw of the server's answers
		// it holds, and its flush of the listener's connection before it held them.
		type probeHeard struct {
			thaw    func()
			flushed error
		}
		heard := make(chan probeHeard, 1)
		t.Cleanup(func() {
			select {
			case probe := <-heard:
				probe.thaw()
			default:
			}
		})
		var hold sync.Once
		plugin := testnats.Connect(t, lost.url)
		t.Cleanup(plugin.Close)
		// The probe's handler flushes on the subscription's goroutine, so its context is made here,
		// on the test's.
		flushContext := testnats.Context(t)
		if _, err := plugin.Subscribe(bus.DeliverSubject(target), func(msg *natsgo.Msg) {
			if msg.Header.Get(bus.ConnectionProbeHeader) == "" {
				return
			}
			hold.Do(func() {
				flushed := lost.harness.client.Connection().FlushWithContext(flushContext)
				heard <- probeHeard{thaw: server.FreezeReplies(t), flushed: flushed}
			})
		}); err != nil {
			t.Fatalf("subscribe %s's relay subject: %v", target, err)
		}
		if err := plugin.FlushWithContext(testnats.Context(t)); err != nil {
			t.Fatalf("flush the relay subscription: %v", err)
		}
		probeEnds := routes.Now().Add(connectionProbeTimeout)
		// The request's end stands in for the route's budget (listenerSendRequestBudget, armed on
		// routes and not due by probeEnds): the same 503 wherever it lands after the send.
		ctx, end := endableRequest(t)
		pending := lost.start(lost.sendRequestFrom(t, sender, target, nil).WithContext(ctx))
		probe := testwait.Until(t, "the stand-in for "+target+"'s plugin to hear the send's connection probe", func() (probeHeard, bool) {
			select {
			case probe := <-heard:
				return probe, true
			default:
			}
			select {
			case recorder := <-pending.answered:
				t.Fatalf("the send probed nothing, so its publish met no frozen server; body %s", recorder.Body.String())
			default:
			}
			return probeHeard{}, false
		})
		t.Cleanup(probe.thaw)
		if probe.flushed != nil {
			t.Fatalf("flush the listener's connection before holding the server's answers: %v", probe.flushed)
		}
		// Nothing has moved the routes' clock, so the probe's bound falls due at probeEnds, and the
		// move there fires it. No other timer on that clock may fall due by then, or the move would
		// end another of the route's waits with the probe's.
		armed, moved := routes.SetWhen(func(_ time.Time, armed []time.Time) (time.Time, bool) {
			due := 0
			for _, at := range armed {
				if !at.After(probeEnds) {
					due++
				}
			}
			return probeEnds, due == 0 || due == 1 && armed[0].Equal(probeEnds)
		})
		if !moved {
			t.Fatalf("the routes' clock holds the deadlines %v, want none due by the probe's bound at %s but that bound", armed, probeEnds)
		}
		pending.awaitServerStored(t, server, subject)
		end()
		unacknowledged := pending.answer(t)
		probe.thaw()
		unacknowledged.requireStatus(t, "the send whose acknowledgement was lost", http.StatusServiceUnavailable)
		unacknowledged.requireOutcome(t, "the send whose acknowledgement was lost", outcomeBusUnavailable)
		unacknowledged.requireNamed(t, "the send whose acknowledgement was lost", sender)
		if stored := lost.storedOn(t, subject); stored != 1 {
			t.Fatalf("the stream holds %d messages on %s through the listener's connection, want the send whose acknowledgement was lost", stored, subject)
		}
		lost.requireCount(t, sender, false)
	})

	// The holder answers no receipt: a forward is delivered once the stream acknowledges storing it
	// (startRoleForward). The server stops answering as the first forward goes out, after the send
	// resolved its holder live, so no acknowledgement arrives, and the next resolution waits on the
	// frozen server until the send's window ends, which the request's end stands in for.
	t.Run("role send whose receipt times out (504) costs one", func(t *testing.T) {
		// The listener client's own timers, its bound on an acknowledgement and the routes are held
		// to the give-up (heldToTheGiveUp): the freeze cuts no connection, the 504 is the send's
		// window's end, which the request's end stands in for, and the sender's next message after
		// the thaw is answered when the stream answers it.
		frozen, server := newSenderLimitRigOnServer(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		frozen.deps.clock = heldToTheGiveUp(t)
		frozen.limit(4, 1)
		const sender, holder, role = "ses_cost_timed_out", "ses_cost_timed_out_holder", "cost-timed-out"
		claimRoleFor(t, frozen.deps.registry, frozen.deps.sessions, holder, role, nil)
		thaws := make(chan func(), 1)
		t.Cleanup(func() {
			select {
			case thaw := <-thaws:
				thaw()
			default:
			}
		})
		frozen.interceptForwardWaits(func(n int, window time.Duration, forward func(time.Duration) (func() (bus.StoredAck, error), error)) (func() (bus.StoredAck, error), error) {
			if n > 1 {
				return forward(window)
			}
			thaw := server.Freeze(t)
			wait, err := forward(frozenForwardWait)
			thaws <- thaw
			return wait, err
		})
		before := len(frozen.harness.logs.String())
		// The request's end stands in for the send's window (publishDeliveryWindow, on the routes'
		// clock, here held to the give-up): the same 504 wherever it lands after the first forward.
		ctx, end := endableRequest(t)
		pending := frozen.start(frozen.publishRequestFrom(t, sender, contracts.RoleTopicPrefix+role, nil).WithContext(ctx))
		const forwarded = "the role send's first forward, made into the frozen server"
		thaw := testwait.Until(t, forwarded, func() (func(), bool) {
			select {
			case thaw := <-thaws:
				return thaw, true
			default:
				pending.requireUnanswered(t, forwarded)
				return nil, false
			}
		})
		t.Cleanup(thaw)
		end()
		timedOut := pending.answer(t)
		thaw()
		timedOut.requireStatus(t, "the role send whose window ended", http.StatusGatewayTimeout)
		timedOut.requireOutcome(t, "the role send whose window ended", outcomeDeliveryFailed)
		timedOut.requireNamed(t, "the role send whose window ended", sender)
		requireRoleSendLinesNameNoSender(t, frozen.harness.logs.String()[before:])
		frozen.requireCount(t, sender, false)
	})

	// A role send that forwarded once and did not hear the stream's acknowledgement may have
	// stored the message for that holder, so R3 has it cost one whatever the send answers next.
	// Here the stream did store it, and the role then moves to a holder that takes aside alone, so
	// the next pass answers the steer 403 (settledBeforeForward). The same holds for every answer
	// that pass can give after an attempt: an echo and a repeat as well as the 403.
	t.Run("role send answered 403 by a later holder after a forward the stream stored costs one", func(t *testing.T) {
		// The listener client's own timers, its bound on an acknowledgement and the routes are held
		// to the give-up (heldToTheGiveUp), so no answer the row reads ends at a bound on the
		// machine's clock.
		moved := newSenderLimitRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		moved.deps.clock = heldToTheGiveUp(t)
		moved.limit(4, 1)
		const sender, first, next, role = "ses_cost_moved", "ses_cost_moved_first", "ses_cost_moved_next", "cost-moved"
		claimRoleFor(t, moved.deps.registry, moved.deps.sessions, first, role, []string{"steer"})
		forwards := moved.loseFirstForwardAck(func() {
			claimRoleFor(t, moved.deps.registry, moved.deps.sessions, next, role, []string{"aside"})
		})
		answer := moved.publishFrom(t, sender, contracts.RoleTopicPrefix+role, steer)
		if *forwards != 1 {
			t.Fatalf("the role send forwarded %d times, want the first holder's one; body %s", *forwards, answer.raw)
		}
		if stored := moved.storedOn(t, contracts.LegacyAgentSubject(first)); stored != 1 {
			t.Fatalf("the stream holds %d forwards for %s, want the one whose acknowledgement was lost", stored, first)
		}
		answer.requireStatus(t, "the steer the next holder cannot take", http.StatusForbidden)
		answer.requireNamed(t, "the steer the stream stored for the first holder", sender)
		moved.requireCount(t, sender, false)
	})

	// A repeat the kept lane answers after such a forward costs one as well (roleSend.kept). Here
	// an earlier attempt of the message, under the same idempotency key and an event id of its own,
	// waits on the role's kept lane. The stream stores the first forward, its acknowledgement is
	// lost and the holder gives the role up, so the next pass finds the role unclaimed and answers
	// the earlier attempt's kept copy.
	t.Run("role send answered 202 for a repeat of a kept copy after a forward the stream stored costs one", func(t *testing.T) {
		// The listener client's own timers, its bound on an acknowledgement, the routes and the
		// delivery configuration are held to the give-up (heldToTheGiveUp), so no answer the row
		// reads ends at a bound on the machine's clock: the earlier attempt's keep
		// (roleKeepPublishWindow) among them. The configuration's clock is set before the row
		// copies it.
		released := newSenderLimitRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		released.deps.clock = heldToTheGiveUp(t)
		released.deps.delivery.clock = heldToTheGiveUp(t)
		released.limit(4, 1)
		const sender, holder, role = "ses_cost_released", "ses_cost_released_holder", "cost-released"
		idempotencyKey := uuid.NewString()
		earlier := listenerTestEnvelope(contracts.RoleTopicPrefix+role, bus.PublishDedupePrefix+idempotencyKey)
		earlier.SourceSession = sender
		if _, err := keepRoleMessage(*released.deps.delivery, role, earlier); err != nil {
			t.Fatalf("keep the earlier attempt; the listener log says why:\n%s", released.harness.logs.String())
		}
		claimRoleFor(t, released.deps.registry, released.deps.sessions, holder, role, nil)
		forwards := released.loseFirstForwardAck(func() {
			// The claim names no process, so the release is the forced one DELETE
			// /v1/interests/<session_id> makes (store.RoleReleaseAuthority.Force).
			if _, err := released.deps.registry.Remove(testwait.Context(t), holder, []string{contracts.RoleTopicPrefix + role}, store.RoleReleaseAuthority{Force: true}); err != nil {
				t.Fatalf("release %s's claim of %s: %v", holder, role, err)
			}
		})
		answer := released.publishFrom(t, sender, contracts.RoleTopicPrefix+role, map[string]any{"idempotency_key": idempotencyKey})
		if *forwards != 1 {
			t.Fatalf("the role send forwarded %d times, want the holder's one; body %s", *forwards, answer.raw)
		}
		if stored := released.storedOn(t, contracts.LegacyAgentSubject(holder)); stored != 1 {
			t.Fatalf("the stream holds %d forwards for %s, want the one whose acknowledgement was lost", stored, holder)
		}
		answer.requireStatus(t, "the role send that found the role unclaimed", http.StatusAccepted)
		if !answer.Kept || answer.EventID != earlier.EventID {
			t.Fatalf("the role send answered %s, want kept with the earlier attempt's event %s", answer.raw, earlier.EventID)
		}
		answer.requireNamed(t, "the role message the stream stored for the holder", sender)
		awaitWake(t, released.wakes, wakeKindRole, role)
		released.requireCount(t, sender, false)
	})
}

// TestSenderLimitSenders is check a-senders: the limit counts the session a secrets-broker token
// proves, else the request's source_session, and only for a message whose source is agent or
// absent. A message with no sender takes nothing, and so does one from Dispatch, a person (source
// human) or Envoy itself, with a secrets-broker token or without one. A session's token cannot
// publish under Dispatch's source at all: the publish route refuses source dispatch from every
// caller, Dispatch's own principal included, unless the publish carries Dispatch's post
// (publisherSourceRefusal), before the count is read, so the refusal takes nothing either.
func TestSenderLimitSenders(t *testing.T) {
	t.Parallel()
	t.Run("a sender a secrets-broker token proves is counted and named in the field sender", func(t *testing.T) {
		// The routes, their client's own timers and its bound on an acknowledgement are held to the
		// give-up (heldToTheGiveUp), so no answer the row reads ends at a bound on the machine's
		// clock.
		rig := newBrokerRigWith(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		rig.deps.clock = heldToTheGiveUp(t)
		const bound, token = "ses_senders_broker", "access-token-of-a-counted-session"
		rig.broker.Says(token, sessionAnswer(bound, "ada@example.com", rig.caller.JKT()))
		for _, tc := range []struct {
			name   string
			fields map[string]any
		}{
			{name: "source_session is the token's session", fields: map[string]any{"source_session": bound}},
			{name: "no source_session"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rig.deps.senderLimit = newSenderLimit(4, 1, func() time.Time { return senderLimitStart })
				topic := "notifications.team.sender-limit-broker-" + id.New()
				publish := func() limitedAnswer {
					t.Helper()
					body := messageJSON(t, map[string]any{"topic": topic, "message": countedMessage}, tc.fields)
					return serveLimited(t, rig.handler, rig.logs.String, brokerTokenRequest(t, rig.caller, http.MethodPost, "/v1/messages/publish", token, body))
				}
				first := publish()
				first.requireStatus(t, "the token's message", http.StatusOK)
				first.requireNamed(t, "the token's message", bound)
				publish().requireRefused(t, "the token's next message", bound, 4, 1, 15)
			})
		}
	})

	t.Run("a secrets-broker token does not make a message with another source count", func(t *testing.T) {
		// The routes, their client's own timers and its bound on an acknowledgement are held to the
		// give-up (heldToTheGiveUp), so no answer the row reads ends at a bound on the machine's
		// clock.
		rig := newBrokerRigWith(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		rig.deps.clock = heldToTheGiveUp(t)
		const bound, token = "ses_senders_broker_sources", "access-token-of-a-session-sending-another-source"
		rig.broker.Says(token, sessionAnswer(bound, "ada@example.com", rig.caller.JKT()))
		for _, source := range []string{"dispatch", "envoy", "human"} {
			t.Run("source "+source, func(t *testing.T) {
				rig.deps.senderLimit = newSenderLimit(4, 1, func() time.Time { return senderLimitStart })
				topic := "notifications.team.sender-limit-broker-" + source + "-" + id.New()
				publish := func(fields map[string]any) limitedAnswer {
					t.Helper()
					body := messageJSON(t, map[string]any{"topic": topic, "message": countedMessage}, fields)
					return serveLimited(t, rig.handler, rig.logs.String, brokerTokenRequest(t, rig.caller, http.MethodPost, "/v1/messages/publish", token, body))
				}
				// Two messages past a burst of 1, the first naming the token's session and the
				// second no session: each answers 200, or 400 naming source for source dispatch,
				// and its line names no sender.
				for i, fields := range []map[string]any{
					{"source": source, "source_session": bound},
					{"source": source},
				} {
					what := fmt.Sprintf("the token's %s message %d", source, i+1)
					message := publish(fields)
					if source == "dispatch" {
						requireRefusalNaming(t, what, message.status, message.raw, http.StatusBadRequest, "source")
					} else {
						message.requireStatus(t, what, http.StatusOK)
					}
					message.requireUnnamed(t, what)
				}
				// The count is still full: the token's next message, with no source, takes it.
				next := publish(nil)
				next.requireStatus(t, "the token's next message, with no source", http.StatusOK)
				next.requireNamed(t, "the token's next message, with no source", bound)
			})
		}
	})

	// The listener client's own timers, its bound on an acknowledgement and the routes are held to
	// the give-up (heldToTheGiveUp), so no answer a row reads ends at a bound on the machine's clock.
	rig := newSenderLimitRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	rig.deps.clock = heldToTheGiveUp(t)
	topic := func() string { return "notifications.team.sender-limit-senders-" + id.New() }

	t.Run("a sender named by source_session alone is counted", func(t *testing.T) {
		rig.limit(4, 1)
		const sender = "ses_senders_named"
		// The body names no source, which the route reads as agent.
		counted := rig.publishFrom(t, sender, topic(), nil)
		counted.requireStatus(t, "the message", http.StatusOK)
		counted.requireNamed(t, "the message", sender)
		rig.requireCount(t, sender, false)
	})

	// requireUncounted holds each of messages, sent past a burst of 1, to a 200 and then to a line
	// with no sender: the statuses first, so a limit that counted them fails on the message after
	// the burst being refused.
	requireUncounted := func(t *testing.T, what string, messages []limitedAnswer) {
		t.Helper()
		for i, message := range messages {
			message.requireStatus(t, fmt.Sprintf("%s %d", what, i+1), http.StatusOK)
		}
		for i, message := range messages {
			message.requireUnnamed(t, fmt.Sprintf("%s %d", what, i+1))
		}
	}

	t.Run("no source and no sender, as the Legion daemon's notices send, is not counted", func(t *testing.T) {
		rig.limit(4, 1)
		var notices []limitedAnswer
		for range 3 {
			notices = append(notices, rig.publishFrom(t, "", topic(), map[string]any{"source_session": nil}))
		}
		requireUncounted(t, "notice", notices)
	})

	for _, source := range []string{"envoy", "human"} {
		t.Run("source "+source+" with a source_session is not counted", func(t *testing.T) {
			rig.limit(4, 1)
			sender := "ses_senders_" + source
			var messages []limitedAnswer
			for range 2 {
				messages = append(messages, rig.publishFrom(t, sender, topic(), map[string]any{"source": source}))
			}
			requireUncounted(t, source+" message", messages)
			rig.requireCount(t, sender, true)
		})
	}

	// Dispatch's message under its own source, from its own verified principal, is a send: the
	// publish route takes source dispatch on Dispatch's delivery of a post alone, which names no
	// source session.
	t.Run("source dispatch from Dispatch's own principal with a source_session is not counted", func(t *testing.T) {
		rig.limit(4, 1)
		useDispatchPrincipal(rig.deps, rigDispatchPrincipal)
		const sender, target = "ses_senders_dispatch", "ses_senders_dispatch_target"
		rig.live(t, target, nil)
		var messages []limitedAnswer
		for range 2 {
			request := postJSON("/v1/messages/send", messageJSON(t, map[string]any{
				"target_session": target, "source": "dispatch", "source_session": sender, "message": countedMessage,
			}, nil))
			messages = append(messages, serveLimited(t, rig.mux, rig.harness.logs.String, request.WithContext(withVerifiedPrincipal(request.Context(), rigDispatchPrincipal))))
		}
		requireUncounted(t, "Dispatch's message", messages)
		rig.requireCount(t, sender, true)
	})
}
