package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The delivery harness names its counters test_messages_*; they are the listener's
// envoy_messages_delivered_total and envoy_messages_naked_total (main.go) under a test name, so the
// series below are those two counters' series.
const (
	deliveredCounter = "test_messages_delivered"
	nakedCounter     = "test_messages_naked"
)

// deliveryRecord is one line of the listener's delivery log, which logging.DeliveryLog writes as
// JSON: its level and message, the session, topic, event and delivery status every delivery line
// carries, and the error a line of a failure adds. A field the line does not carry decodes as its
// zero value.
type deliveryRecord struct {
	Level          string `json:"level"`
	Msg            string `json:"msg"`
	SessionID      string `json:"session_id"`
	Topic          string `json:"topic"`
	EventID        string `json:"event_id"`
	DeliveryStatus string `json:"delivery_status"`
	Error          string `json:"error"`
}

// deliveryRecords decodes every line the harness logged whose msg is message. Counting them is how
// the tests below assert "exactly one": a message settled once, however many times it was
// delivered.
func deliveryRecords(t *testing.T, logs, message string) []deliveryRecord {
	t.Helper()
	var found []deliveryRecord
	for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
		if line == "" {
			continue
		}
		var record deliveryRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line %q is not JSON: %v", line, err)
		}
		if record.Msg == message {
			found = append(found, record)
		}
	}
	return found
}

// metricsBody is the listener's /metrics as an operator reads it, from the harness's own registry.
func metricsBody(t *testing.T, harness listenerDeliveryHarness) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	harness.metrics.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("/metrics: status %d, body %s", recorder.Code, recorder.Body.String())
	}
	return recorder.Body.String()
}

// counterValue reads one counter series out of a metrics body: series is the metric's name with its
// label set, as /metrics renders it (`test_messages_delivered{delivery_status="delivered"}`), or a
// bare name for an unlabelled counter. It reports -1 when the body carries no such series, since a
// label set is written only once it has been incremented - so "never incremented" is the absence of
// the line, not a zero on it, and the HELP and TYPE lines, which begin with "# ", are never it.
func counterValue(t *testing.T, body, series string) int64 {
	t.Helper()
	for _, line := range strings.Split(body, "\n") {
		name, value, found := strings.Cut(line, " ")
		if !found || name != series {
			continue
		}
		var count int64
		if _, err := fmt.Sscanf(value, "%d", &count); err != nil {
			t.Fatalf("metrics line %q does not carry a count: %v", line, err)
		}
		return count
	}
	return -1
}

// deliveredSeries is the delivered counter's series for one delivery_status label.
func deliveredSeries(status string) string {
	return fmt.Sprintf(`%s{delivery_status=%q}`, deliveredCounter, status)
}

// agentWakeProbe subscribes, on the harness's own connection, to the subject the listener's wake
// reports are published on, so a test reads each report the moment the stream stores it
// (awaitWake).
func agentWakeProbe(t *testing.T, harness listenerDeliveryHarness) *natsgo.Subscription {
	t.Helper()
	wakes, err := harness.client.Conn.SubscribeSync(bus.LegionWakeTopic)
	if err != nil {
		t.Fatalf("subscribe to %s: %v", bus.LegionWakeTopic, err)
	}
	t.Cleanup(func() { _ = wakes.Unsubscribe() })
	if err := harness.client.Conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the wake subscription: %v", err)
	}
	return wakes
}

// A delivery to an agent subject reads its target from the session bucket itself when this
// listener's cache has not seen it, exactly as the send route does
// (TestSendReadsTheSessionStoreWhileTheCacheIsCold, send_route_acceptance_test.go): the cache
// follows the bucket through a watcher and so trails it, and a delivery that takes the cache's miss
// for an answer reports the wake of a session that is registered, whose own consumer holds the
// message all along. This drives the listener's own delivery handler with a session another
// listener registered a moment ago, through a listener whose cache was warm before that write and
// has followed nothing since, which is the same miss a cache still refilling after a reconnect has.
// The harness sets no agent wait, so a delivery that took the miss for an answer would report the
// wake at once. The handler reads the bucket on a clock held to the give-up (heldToTheGiveUp), so
// its read answers however long the bucket takes: a read its bound cut off would leave this
// delivery, which has no next delivery to decide it, to be decided as one with no record
// (unreadAgentDelivery), and its wake reported.
//
// The negative control is the Get below: if the cache held the target the delivery would prove
// nothing about reading through to the bucket, since every warm-cache delivery acknowledges it.
func TestAgentDeliveryReadsTheSessionStoreWhileTheCacheIsCold(t *testing.T) {
	t.Parallel()
	const target = "ses_cold_cache_delivery_target"
	harness := unplaceableHarness(t)

	// trailingListeners' arrangement (api_test.go), applied to the delivery harness: the
	// delivering listener's cache is warmed and its watcher stopped, and the target is registered
	// through a second registry on the same account, so the record reaches the bucket and never
	// reaches the cache.
	if err := harness.sessions.WaitForCacheReady(testwait.Context(t)); err != nil {
		t.Fatalf("warm the delivering listener's session cache: %v", err)
	}
	harness.sessions.StopWatch()
	registrar, err := session.OpenSessionRegistry(t.Context(), harness.client.Conn, session.WithSessionReplicas(1), session.WithSessionRequestWait(untilGiveUp(t)))
	if err != nil {
		t.Fatalf("open the registering listener's session registry: %v", err)
	}
	if err := registrar.Put(target, session.SessionEntry{
		SelfSubscribed: true, MachineID: "test-machine", Dir: "/test/" + target, Title: "cold target",
		Delivery: session.DeliveryConsumer, Epoch: "e",
	}); err != nil {
		t.Fatalf("register %s through the other listener: %v", target, err)
	}

	if entry, err := harness.sessions.Get(target); err == nil {
		t.Fatalf("the delivering listener's cache already holds %s (%+v): the delivery below would prove nothing about reading through to the bucket", target, entry)
	} else if !strings.Contains(err.Error(), natsgo.ErrKeyNotFound.Error()) {
		t.Fatalf("the delivering listener's cache answers %v for %s, want %v", err, target, natsgo.ErrKeyNotFound)
	}

	wakes := agentWakeProbe(t, harness)
	item := listenerTestEnvelope(contracts.LegacyAgentSubject(target), "cold-cache-agent-delivery")
	data := marshalListenerEnvelope(t, item)
	testwait.Returns(t, "the delivery to read "+target+"'s record from the bucket and settle", func() {
		harness.handler(&natsgo.Msg{Data: data})
	})

	// The record only the bucket holds is the session's, so the message is its own consumer's
	// to relay: an outcome counted skipped, with no wake. A delivery that took the cache's miss for
	// an answer would have found no record and reported the session's wake.
	body := metricsBody(t, harness)
	if got := counterValue(t, body, deliveredSeries("skipped")); got != 1 {
		t.Fatalf("%s = %d, want 1 - a delivery that read through to the bucket finds the session's record:\n%s", deliveredSeries("skipped"), got, body)
	}
	if got := counterValue(t, body, deliveredSeries("wake_reported")); got != -1 {
		t.Fatalf("%s = %d, want no series at all - the bucket holds the target's record:\n%s", deliveredSeries("wake_reported"), got, body)
	}
	if reports := deliveryRecords(t, harness.logs.String(), "listener agent wake reported"); len(reports) != 0 {
		t.Fatalf("%d wake lines, want none: the bucket holds the target's record:\n%s", len(reports), harness.logs.String())
	}
	// A report is stored on the harness's client before the handler returns, so a marker report
	// published over that client now is read on the probe behind any report the delivery made
	// (requireNoWake).
	requireNoWake(t, newWakeReporter(t.Context(), harness.client), wakes, wakeKindAgent, target)
}

// A delivery whose read of its target's session record did not answer within its bound
// (deliverySessionReadTimeout) is logged at WARN at that delivery (agentSubjectDelivery), naming
// the session, the event, the bound and the read's error, beside the line unreadAgentDelivery
// logs once for the message. A read that answered writes no line: a target the cache holds is
// read from the cache, here while every bucket read fails, and a target the bucket holds no record
// of is gone.
func TestAnAgentDeliveryLogsAtWarnASessionReadThatDidNotAnswer(t *testing.T) {
	t.Parallel()
	const (
		unreadLine = "listener agent delivery could not read the session's record within its bound"
		cached     = "ses_delivery_warn_cached"
		gone       = "ses_delivery_warn_gone"
		unread     = "ses_delivery_warn_unread"
	)
	harness := unplaceableHarness(t)
	if err := harness.sessions.Put(cached, session.SessionEntry{SelfSubscribed: true, MachineID: "test-machine", Dir: "/test/" + cached}); err != nil {
		t.Fatalf("register %s: %v", cached, err)
	}
	if _, state := harness.sessions.Lookup(cached); !notGone(state) {
		t.Fatalf("the session cache answers %s as %v: its delivery would read the bucket", cached, state)
	}
	// The cache follows nothing from here, so a target it does not hold is read from the bucket.
	harness.sessions.StopWatch()
	for _, target := range []string{gone, unread} {
		if _, err := harness.sessions.Get(target); !errors.Is(err, natsgo.ErrKeyNotFound) {
			t.Fatalf("the session cache answers %s with %v, want %v: its delivery would read no bucket", target, err, natsgo.ErrKeyNotFound)
		}
	}
	deliver := func(t *testing.T, target string) contracts.Envelope {
		t.Helper()
		item := listenerTestEnvelope(contracts.LegacyAgentSubject(target), target+"-warn")
		harness.handler(&natsgo.Msg{Data: marshalListenerEnvelope(t, item)})
		return item
	}
	unreadLines := func(target string) []map[string]any {
		return linesIn(harness.logs.String(), unreadLine, map[string]any{"session_id": target})
	}

	// Not parallel: the subtests are steps on the one harness, in order: the first reads the
	// bucket before swapSessionBucket makes every read of it fail, and the two after it read it
	// failing.
	t.Run("control: the bucket holds no record of the target", func(t *testing.T) {
		deliver(t, gone)
		if lines := unreadLines(gone); len(lines) != 0 {
			t.Fatalf("the delivery to %s logged %v, want no line: the bucket answered that it holds no record", gone, lines)
		}
	})

	failure := errors.New("the session bucket's read did not answer")
	swapSessionBucket(t, nil, harness.sessions, func(kv natsgo.KeyValue) natsgo.KeyValue {
		return bucketThatFails{KeyValue: kv, err: failure}
	})

	t.Run("control: the cache holds the target", func(t *testing.T) {
		deliver(t, cached)
		if lines := unreadLines(cached); len(lines) != 0 {
			t.Fatalf("the delivery to %s logged %v, want no line: the cache answered with no read", cached, lines)
		}
	})

	t.Run("case: the bucket does not answer the read", func(t *testing.T) {
		item := deliver(t, unread)
		lines := unreadLines(unread)
		if len(lines) != 1 {
			t.Fatalf("the delivery to %s logged %d lines %q, want 1:\n%s", unread, len(lines), unreadLine, harness.logs.String())
		}
		assertRecordFields(t, lines[0], map[string]any{
			"level":    "WARN",
			"event_id": item.EventID,
			"bound":    float64(deliverySessionReadTimeout),
		})
		assertRecordErrorCarries(t, lines[0], failure.Error())
	})
}

// unplaceableDeliveryRun is one envelope driven through the listener's own
// jetStreamDeliveryHandler over a real durable consumer. The package's other delivery tests hand
// the handler a synthetic &natsgo.Msg{Data: data}, which carries no JetStream metadata: the
// handler can bound its wait by nothing, so it reports at once, and nothing about the wait can be
// learned from it. Here the server holds the message and performs the redelivery the handler's
// NAK asks for, as it does in production.
type unplaceableDeliveryRun struct {
	harness listenerDeliveryHarness
	item    contracts.Envelope
	// exceptions reads the delivery exceptions published for the envelope's own topic.
	exceptions *natsgo.Subscription
	// consumer names the run's durable, for a test that reads back what the stream still holds.
	consumer string
	// seq is the stream sequence the envelope is stored at, which names it in each answer the
	// handler sends the server (ackWatch) and in the durable's ack floor (awaitDurableState).
	seq uint64
}

// unplaceableHarness is the listener the runs below and the Legion hand-off rows drive. Its
// client's own timers (bus.WithClock) and its bound on the stream's acknowledgement of a stored
// publish run on clocks held to the give-up (heldToTheGiveUp): the start's hang guard, the bound of
// each bucket read the bus arms itself (RequestTimeout) and the bound of a publish that names no
// deadline (publishBound: a run's control exception, startEnvelopeDeliveryThrough) among them, so
// none of them ends a call a row needs answered, and one the server never answers ends at the
// shared give-up, where the row fails by name. Its handler configuration and handler read the
// session's record and bound a wake report (storeAgentWake) on such a clock too, so a record read
// answers however long the bucket takes and a wake report or marker (requireNoWake) is answered
// once the stream acknowledges it, however late. Every other publish of a row here is
// acknowledged, or refused before anything is sent. The client's start's hang guard is
// startGuardAtGiveUp's.
func unplaceableHarness(t *testing.T) listenerDeliveryHarness {
	t.Helper()
	harness := newListenerDeliveryHarnessOn(t, setupPublishTestClient(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t))))
	harness.config.clock = heldToTheGiveUp(t)
	harness.config = wireTestRoleForwarder(t, harness.config)
	harness.handler = durableTestHandler(t, harness.config)
	return harness
}

// watchHarnessAcks starts an ackWatch on the account of the test's delivery harness
// (newListenerDeliveryHarness, unplaceableHarness): testnats.URL gives a test one account however
// often it asks, the harness's, whose consumers' answers the watch reads.
func watchHarnessAcks(t *testing.T) *ackWatch {
	t.Helper()
	return watchAcks(t, testnats.URL(t))
}

// startUnplaceableDelivery publishes one envelope for target and then runs a handler built from
// cfg over target's own durable consumer. It returns once the handler is bound; the deliveries
// happen on the subscription's goroutine. Several runs may share one harness: each has its own
// subject, consumer and exception probe, and they report into the one registry and the one log an
// operator would read. A cfg that carries no clock gets one held to the give-up (heldToTheGiveUp),
// so the handler's bounds on its read of the session's record and on its wake report's one attempt
// end at no moment before the give-up: a row reads the report the stream stored and the answer the
// handler sent however late the stream acknowledges the report. A cfg with a clock of its own
// keeps it.
//
// The subscription is made before the consumer is created, never after: the server pushes a
// pending message the instant the consumer exists, and a push to an inbox nobody is listening on
// is lost until AckWait, which would make the first delivery the handler sees its second.
func startUnplaceableDelivery(t *testing.T, harness listenerDeliveryHarness, cfg listenerDeliveryHandlerConfig, target string) unplaceableDeliveryRun {
	t.Helper()
	if cfg.clock == nil {
		cfg.clock = heldToTheGiveUp(t)
	}
	return startDeliveryThrough(t, harness, jetStreamDeliveryHandler(cfg), target)
}

// startDeliveryThrough is startUnplaceableDelivery with the subscription's handler given whole,
// for a run that must put something in front of the listener's own handler.
func startDeliveryThrough(t *testing.T, harness listenerDeliveryHarness, handler natsgo.MsgHandler, target string) unplaceableDeliveryRun {
	t.Helper()
	return startEnvelopeDeliveryThrough(t, harness, handler, target, listenerTestEnvelope(contracts.LegacyAgentSubject(target), "unplaceable-"+target))
}

// startEnvelopeDeliveryThrough is startDeliveryThrough with the envelope given whole, for a run
// whose envelope must carry something the default one does not; item.Topic is target's subject.
// Its exception probe's control: an exception published on the envelope's own lane before the
// run reaches the probe, so a run that reads none there reads the listener's silence.
func startEnvelopeDeliveryThrough(t *testing.T, harness listenerDeliveryHarness, handler natsgo.MsgHandler, target string, item contracts.Envelope) unplaceableDeliveryRun {
	t.Helper()
	subject := item.Topic
	exceptions, err := harness.client.Conn.SubscribeSync(bus.ExceptionTopicPrefix + subject)
	if err != nil {
		t.Fatalf("subscribe the exception probe for %s: %v", subject, err)
	}
	t.Cleanup(func() { _ = exceptions.Unsubscribe() })
	if err := harness.client.Conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the exception probe: %v", err)
	}
	if err := publishDeliveryException(harness.client, item, "delivery_failed", ""); err != nil {
		t.Fatalf("control: publish an exception on %s's lane: %v", subject, err)
	}
	if _, err := exceptions.NextMsgWithContext(testwait.Context(t)); err != nil {
		t.Fatalf("control: the exception probe for %s did not read the exception published on its lane: %v", subject, err)
	}
	ack, err := harness.client.PublishAckWithin(testwait.Context(t), item)
	if err != nil {
		t.Fatalf("publish %s to %s: %v", item.EventID, subject, err)
	}

	inbox := natsgo.NewInbox()
	subscription, err := harness.client.Conn.Subscribe(inbox, handler)
	if err != nil {
		t.Fatalf("subscribe the delivery handler on %s: %v", inbox, err)
	}
	t.Cleanup(func() { _ = subscription.Unsubscribe() })
	if err := harness.client.Conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the delivery subscription: %v", err)
	}

	consumer := "listener-" + strings.ReplaceAll(target, "_", "-")
	// The run takes the listener's own consumer policy (applyListenerConsumerPolicy) over this one
	// subject. Its ack wait is an hour, longer than any run of a test, so no row's verdict turns on
	// how long a delivery's work takes: every redelivery a row reads is one its handler asks for by
	// NAK, or one the row asks for itself (ackWatch.redeliverNow). An hour is past every guard that
	// runs these rows, today envoy-go-race's 30-minute -timeout for cmd/listener
	// (.github/workflows/ci-job-envoy-go-race.yaml), to which envoy-go's legs leave the package's
	// untagged tests; a guard raised to reach the value moves the value.
	config := natsgo.ConsumerConfig{Durable: consumer, DeliverSubject: inbox}
	applyListenerConsumerPolicy(&config, []string{subject})
	config.AckWait = time.Hour
	if _, err := harness.client.JS().AddConsumer(bus.Stream, &config); err != nil {
		t.Fatalf("create the durable %s over %s: %v", consumer, subject, err)
	}
	t.Cleanup(func() { _ = harness.client.JS().DeleteConsumer(bus.Stream, consumer) })
	return unplaceableDeliveryRun{harness: harness, item: item, exceptions: exceptions, consumer: consumer, seq: ack.Sequence}
}

// A released Legion role's session loses its record when it stops, while its interest row still
// names the listener it registered through until the reaper stops or deletes it 10 to 20 minutes
// later. A copy on its agent subject - a person's answer Dispatch routes to it, say - then takes
// the path of a session with no record: it waits once for the agent wait, and then this listener
// reports one wake, which brings the pod back. It is never acknowledged in silence, as a copy
// whose row names another listener is, and it is never NAKed as a failed delivery. An interest
// path that failed such a copy as delivery_failed on every redelivery would report no wake, so the
// pod would stay released and the message would never reach it (#4088).
//
// The negative control is the second subtest: the same interest row over a record, one that names
// no way of receiving, is acknowledged as a skip, with no wait and no wake. So the rig takes the
// row that names this listener, and the first subtest's wake is the missing record's doing.
func TestACopyForASessionWithNoRecordWaitsOnceAndWakesEvenWhenItsInterestNamesThisListener(t *testing.T) {
	t.Parallel()
	// start registers target's interest row naming the harness's own listener and, when entry is
	// not nil, its record, then drives one envelope on target's agent subject through the
	// listener's durable handler at an agent wait of capWait, which no row waits out: a row that
	// needs the delivery after the wait asks the server for it (ackWatch.redeliverNow) once it has
	// read what the first delivery did. It returns the run, a subscription to the wake reports and
	// a watch of the handler's answers to the server, both made before anything is delivered.
	start := func(t *testing.T, target string, entry *session.SessionEntry) (unplaceableDeliveryRun, *natsgo.Subscription, *ackWatch) {
		t.Helper()
		harness := unplaceableHarness(t)
		interest := store.Interest{SessionID: target, MachineID: harness.config.machineID}
		if _, err := harness.registry.Upsert(interest, []string{contracts.LegacyAgentSubject(target)}); err != nil {
			t.Fatalf("register %s's interest naming this listener: %v", target, err)
		}
		if entry != nil {
			if err := harness.sessions.Put(target, *entry); err != nil {
				t.Fatalf("register %s's record: %v", target, err)
			}
		}
		wakes := agentWakeProbe(t, harness)
		acks := watchHarnessAcks(t)
		cfg := harness.config
		cfg.unplaceableRetryWindow = capWait
		cfg.deferredUnplaceable = newUnplaceableDeferrals(capWait)
		return startUnplaceableDelivery(t, harness, cfg, target), wakes, acks
	}
	// settled fails the test unless the run's message was acknowledged with nothing pending, so
	// the server delivers it no more, with no line about it but the ones a message on an agent
	// subject takes (aloneEventLines), no failed delivery, no delivery exception, and no wake report
	// for target on wakes past the ones the row has read. The last two are read up to a marker the
	// test publishes over the handler's own client once the message is settled
	// (requireNoException, requireNoWake): one connection's messages arrive in the order it sent
	// them, and no later delivery can publish one.
	settled := func(t *testing.T, run unplaceableDeliveryRun, wakes *natsgo.Subscription, target string) {
		t.Helper()
		awaitDurableState(t, run.harness.client, run.consumer, 0, run.seq)
		requireEventLines(t, "the listener", run.harness.logs.String(), run.item.EventID, aloneEventLines...)
		if got := counterValue(t, metricsBody(t, run.harness), deliveredSeries("failed")); got != -1 {
			t.Errorf("%s = %d, want no series at all - the message was never failed", deliveredSeries("failed"), got)
		}
		requireNoException(t, run)
		requireNoWake(t, newWakeReporter(t.Context(), run.harness.client), wakes, wakeKindAgent, target)
	}

	t.Run("a session with no record waits once, then reports one wake", func(t *testing.T) {
		t.Parallel()
		const target = "ses_interest_no_record"
		run, wakes, acks := start(t, target, nil)
		harness := run.harness

		// The first delivery waits: it is sent back for the agent wait, with no line logged.
		first := acks.answer(t, run.consumer, run.seq, 1)
		if !first.waited(capWait) {
			t.Fatalf("the handler sent %s to the first delivery, want a NAK asking the server to wait the agent wait, %s", first, capWait)
		}
		if got := counterValue(t, metricsBody(t, harness), nakedCounter); got != 1 {
			t.Fatalf("%s = %d once the first delivery was sent back, want 1", nakedCounter, got)
		}
		if got := len(deliveryRecords(t, harness.logs.String(), "listener agent wake reported")); got != 0 {
			t.Fatalf("%d wake lines at the first delivery, want none - the message waits first, whatever its interest row names:\n%s", got, harness.logs.String())
		}
		// The redelivery, which the row asks for now, finds no record still, and reports the wake.
		acks.redeliverNow(t, first)
		if second := acks.answer(t, run.consumer, run.seq, 2); !second.acknowledged() {
			t.Fatalf("the handler sent %s to the redelivery, want the acknowledgement of a reported wake", second)
		}
		logs := harness.logs.String()
		reports := deliveryRecords(t, logs, "listener agent wake reported")
		if len(reports) != 1 || reports[0].Level != "INFO" || reports[0].SessionID != target || reports[0].EventID != run.item.EventID || reports[0].Topic != run.item.Topic {
			t.Fatalf("want one INFO wake line naming %s, event %s and topic %s, got %+v:\n%s", target, run.item.EventID, run.item.Topic, reports, logs)
		}
		body := metricsBody(t, harness)
		if got := counterValue(t, body, deliveredSeries("wake_reported")); got != 1 {
			t.Fatalf("%s = %d, want 1:\n%s", deliveredSeries("wake_reported"), got, body)
		}
		if got := counterValue(t, body, nakedCounter); got != 1 {
			t.Fatalf("%s = %d, want 1 - the one wait's NAK and no other:\n%s", nakedCounter, got, body)
		}
		// The one report, and none after it (settled).
		awaitWake(t, wakes, wakeKindAgent, target)
		settled(t, run, wakes, target)
	})

	t.Run("a record that names no way of receiving is acknowledged, with no wait and no wake", func(t *testing.T) {
		t.Parallel()
		const target = "ses_interest_no_way_to_receive"
		run, wakes, acks := start(t, target, &session.SessionEntry{MachineID: "test-machine"})
		harness := run.harness

		if answer := acks.answer(t, run.consumer, run.seq, 1); !answer.acknowledged() {
			t.Fatalf("the handler sent %s to the delivery, want an acknowledgement - a session with a record is not waited for", answer)
		}
		if got := counterValue(t, metricsBody(t, harness), deliveredSeries("skipped")); got != 1 {
			t.Fatalf("%s = %d, want 1 - the delivery is acknowledged as a skip", deliveredSeries("skipped"), got)
		}
		if got := len(deliveryRecords(t, harness.logs.String(), "listener agent wake reported")); got != 0 {
			t.Fatalf("%d wake lines, want none:\n%s", got, harness.logs.String())
		}
		if got := counterValue(t, metricsBody(t, harness), nakedCounter); got != -1 {
			t.Fatalf("%s = %d, want no series at all - a session with a record is not waited for", nakedCounter, got)
		}
		// No wake report - a session with a record is its consumer's - and no delivery left to
		// make one (settled).
		settled(t, run, wakes, target)
	})

	// The first row's path, with the stream's acknowledgement of the report the redelivery stores
	// coming late (lateAcknowledgement). The handler waits for it, so the redelivery is acknowledged
	// and the stream holds one report, however late the acknowledgement.
	t.Run("a session with no record reports one wake though the stream acknowledges it late", func(t *testing.T) {
		t.Parallel()
		harness, client, proxy, acks := lateAcknowledgementRig(t)
		cfg := harness.config
		cfg.unplaceableRetryWindow = capWait
		cfg.deferredUnplaceable = newUnplaceableDeferrals(capWait)
		run := startUnplaceableDelivery(t, harness, cfg, "ses_interest_no_record_late")
		first := acks.answer(t, run.consumer, run.seq, 1)
		if !first.waited(capWait) {
			t.Fatalf("the handler sent %s to the first delivery, want a NAK asking the server to wait the agent wait, %s", first, capWait)
		}
		proxy.FreezeServerReplies()
		acks.redeliverNow(t, first)
		lateAcknowledgement(t, client, proxy)
		if second := acks.answer(t, run.consumer, run.seq, 2); !second.acknowledged() {
			t.Fatalf("the handler sent %s to the redelivery, whose report the stream stored and acknowledged late, want the acknowledgement of a reported wake", second)
		}
		awaitDurableState(t, client, run.consumer, 0, run.seq)
		if got := storedWakeCount(t, client); got != 1 {
			t.Errorf("the stream holds %d wake reports, want the one the redelivery stored", got)
		}
	})

	// The failed series' control: a followed topic of a session with no record fails its one
	// delivery, so the series settled requires none of is the one a failed delivery writes.
	t.Run("control: a followed topic of a session with no record counts one failed delivery", func(t *testing.T) {
		t.Parallel()
		harness := unplaceableHarness(t)
		const target = "ses_interest_no_record_followed"
		item := listenerTestEnvelope("notifications.github.owner.repo.issue.1", "no-record-followed-topic")
		if _, err := harness.registry.Upsert(store.Interest{SessionID: target, MachineID: harness.config.machineID}, []string{item.Topic}); err != nil {
			t.Fatalf("register %s's interest in %s: %v", target, item.Topic, err)
		}
		harness.handler(&natsgo.Msg{Data: marshalListenerEnvelope(t, item)})
		if body := metricsBody(t, harness); counterValue(t, body, deliveredSeries("failed")) != 1 {
			t.Fatalf("%s is not 1 for a followed topic of a session with no record:\n%s", deliveredSeries("failed"), body)
		}
	})
}

// preloadDeferrals takes n slots of set for messages no test stream will ever number: sequences
// counted down from the top of the range, far above anything a stream these tests publish to
// assigns, so a release keyed on a real message's sequence can never give one of them back - only
// a release that is not keyed on the message can.
func preloadDeferrals(t *testing.T, set *unplaceableDeferrals, n int) {
	t.Helper()
	for i := range n {
		if !set.take(math.MaxUint64 - uint64(i)) {
			t.Fatalf("preloading slot %d of %d was refused: the set's cap is %d", i+1, n, unplaceableDeferralCap)
		}
	}
}

// capWait is an agent wait no test of this file waits out, an hour, longer than any run of a
// test. A message that waits it is plainly told from one that reports its wake at once, by the
// delay its NAK asks for (ackWatch), the handler's own record of the wait. A row that needs the
// delivery after the wait asks the server for it itself (ackWatch.redeliverNow) once it has read,
// or changed, what it reads or changes during the wait: a short wait the server timed would leave
// that order to the machine's speed.
const capWait = time.Hour

// The cap is what keeps this listener's waiting messages from taking the durable's whole pending
// budget: a message that waits is NAKed rather than ACKed, so it holds one of
// consumerMaxAckPending slots for the whole wait, and enough of them at once would stall this
// machine's durable for every topic. At the cap, a message every other bound would hold back
// reports its wake at once instead. The negative control is the sibling subtest: one slot short of
// the cap, the same message on the same rig waits, so the report above is the cap's doing and not
// the rig's.
func TestUnplaceableDeferralsStopAtTheirCap(t *testing.T) {
	t.Parallel()
	// start runs target's message at an agent wait of capWait over a set preloaded with preload
	// slots, and returns the run, the set, a subscription to the wake reports and a watch of the
	// handler's answers to the server, both made before anything is delivered.
	start := func(t *testing.T, target string, preload int) (unplaceableDeliveryRun, *unplaceableDeferrals, *natsgo.Subscription, *ackWatch) {
		t.Helper()
		harness := unplaceableHarness(t)
		cfg := harness.config
		cfg.unplaceableRetryWindow = capWait
		held := newUnplaceableDeferrals(capWait)
		preloadDeferrals(t, held, preload)
		cfg.deferredUnplaceable = held
		wakes := agentWakeProbe(t, harness)
		acks := watchHarnessAcks(t)
		return startUnplaceableDelivery(t, harness, cfg, target), held, wakes, acks
	}

	t.Run("a message that finds the cap reached reports its wake at once", func(t *testing.T) {
		t.Parallel()
		const target = "ses_cap_reached"
		run, held, wakes, acks := start(t, target, unplaceableDeferralCap)
		harness := run.harness

		if answer := acks.answer(t, run.consumer, run.seq, 1); !answer.acknowledged() {
			t.Fatalf("the handler sent %s to the delivery that found the cap reached, want the acknowledgement of a wake reported at once", answer)
		}
		awaitWake(t, wakes, wakeKindAgent, target)
		logs := harness.logs.String()
		reports := deliveryRecords(t, logs, "listener agent wake reported")
		if len(reports) != 1 || reports[0].Level != "INFO" || reports[0].SessionID != target || reports[0].EventID != run.item.EventID || reports[0].Topic != run.item.Topic {
			t.Fatalf("want one INFO wake line naming %s, event %s and topic %s, got %+v:\n%s", target, run.item.EventID, run.item.Topic, reports, logs)
		}
		if got := held.size(); got != unplaceableDeferralCap {
			t.Fatalf("the set holds %d slots after the report, want the %d it started with - a message that did not wait takes no slot", got, unplaceableDeferralCap)
		}
		body := metricsBody(t, harness)
		if got := counterValue(t, body, nakedCounter); got != -1 {
			t.Fatalf("%s = %d, want no series at all - a message that reports on its first delivery is never NAKed:\n%s", nakedCounter, got, body)
		}
		if got := counterValue(t, body, deliveredSeries("wake_reported")); got != 1 {
			t.Fatalf("%s = %d, want 1:\n%s", deliveredSeries("wake_reported"), got, body)
		}
		// The durable holds the message acknowledged with nothing pending, so its ack wait sends
		// no delivery again, and only then is the exception lane read up to the marker.
		awaitDurableState(t, harness.client, run.consumer, 0, run.seq)
		requireNoException(t, run)
	})

	t.Run("the last slot under the cap still waits", func(t *testing.T) {
		t.Parallel()
		run, held, _, acks := start(t, "ses_cap_last_slot", unplaceableDeferralCap-1)
		harness := run.harness

		if answer := acks.answer(t, run.consumer, run.seq, 1); !answer.waited(capWait) {
			t.Fatalf("the handler sent %s to the delivery in the last slot, want a NAK asking the server to wait the agent wait, %s", answer, capWait)
		}
		if got := counterValue(t, metricsBody(t, harness), nakedCounter); got != 1 {
			t.Fatalf("%s = %d once the delivery in the last slot was sent back, want 1", nakedCounter, got)
		}
		if got := held.size(); got != unplaceableDeferralCap {
			t.Fatalf("the set holds %d slots after the wait began, want the cap of %d - the wait takes the last slot", got, unplaceableDeferralCap)
		}
		logs := harness.logs.String()
		if got := len(deliveryRecords(t, logs, "listener agent wake reported")); got != 0 {
			t.Fatalf("%d wake lines one slot under the cap, want none - the message waits:\n%s", got, logs)
		}
		if got := counterValue(t, metricsBody(t, harness), deliveredSeries("wake_reported")); got != -1 {
			t.Fatalf("%s = %d while the message waits, want no series at all", deliveredSeries("wake_reported"), got)
		}
	})
}

// A redelivery gives its slot back. The set (unplaceableDeferrals) holds the messages this
// listener holds back for the agent wait right now, so a slot that is taken and never released is
// a slot gone until its expiry (unplaceableDeferralExpiry): after unplaceableDeferralCap waits
// inside that time the listener would hold back nothing more until the oldest expired, and every
// message to a session with no record would report its wake at once meanwhile, with nothing
// saying why. Nothing else pins it: the cap's own test preloads the set and reads it back after
// one decision, and every other test runs with the set nearly empty, far from the cap.
//
// Each run starts one slot under the cap, so the message holds the last slot while it waits, and
// the set is read at both ends: at the cap while the message waits, and back at the slot below it
// once the redelivery has settled the message. Without the release the message's slot outlives
// it. The redelivery is settled two ways: it reports the wake, or the durable acknowledges it
// before it decodes it, because the session registered during the wait. The wait is capWait, and
// the row asks the server for the redelivery itself (ackWatch.redeliverNow) once it has read the
// set during the wait and registered the session, so neither races the redelivery.
func TestARedeliveryGivesItsDeferralSlotBack(t *testing.T) {
	t.Parallel()
	// start runs target's message one slot under the cap and returns once its first delivery
	// waits, holding the last slot: the run, the set, the watch of the handler's answers to the
	// server and the NAK that began the wait, which the row ends with ackWatch.redeliverNow.
	start := func(t *testing.T, target string) (unplaceableDeliveryRun, *unplaceableDeferrals, *ackWatch, ackRecord) {
		t.Helper()
		harness := unplaceableHarness(t)
		cfg := harness.config
		cfg.unplaceableRetryWindow = capWait
		held := newUnplaceableDeferrals(capWait)
		preloadDeferrals(t, held, unplaceableDeferralCap-1)
		cfg.deferredUnplaceable = held
		acks := watchHarnessAcks(t)
		run := startUnplaceableDelivery(t, harness, cfg, target)
		first := acks.answer(t, run.consumer, run.seq, 1)
		if !first.waited(capWait) {
			t.Fatalf("the handler sent %s to the first delivery, want a NAK asking the server to wait the agent wait, %s", first, capWait)
		}
		if got := counterValue(t, metricsBody(t, harness), nakedCounter); got != 1 {
			t.Fatalf("%s = %d once the first delivery was sent back, want 1", nakedCounter, got)
		}
		if got := held.size(); got != unplaceableDeferralCap {
			t.Fatalf("the set holds %d slots while the message waits, want the cap of %d - the message holds exactly one slot", got, unplaceableDeferralCap)
		}
		return run, held, acks, first
	}

	t.Run("a redelivery that reports the wake", func(t *testing.T) {
		t.Parallel()
		run, held, acks, first := start(t, "ses_slot_released_by_report")
		acks.redeliverNow(t, first)
		if second := acks.answer(t, run.consumer, run.seq, 2); !second.acknowledged() {
			t.Fatalf("the handler sent %s to the redelivery, want the acknowledgement of a reported wake", second)
		}
		if got := len(deliveryRecords(t, run.harness.logs.String(), "listener agent wake reported")); got != 1 {
			t.Fatalf("%d wake lines once the redelivery was acknowledged, want its one:\n%s", got, run.harness.logs.String())
		}
		if got := held.size(); got != unplaceableDeferralCap-1 {
			t.Fatalf("the set holds %d slots after the report, want the %d the run started with - a message no longer held must leave no slot behind",
				got, unplaceableDeferralCap-1)
		}
	})

	t.Run("a redelivery the durable acknowledges before it decodes it", func(t *testing.T) {
		t.Parallel()
		const target = "ses_slot_released_by_registration"
		run, held, acks, first := start(t, target)
		harness := run.harness
		// The session registers during the wait, so the redelivery finds its record in this
		// listener's cache and is acknowledged unread (agentSubjectNeedsDelivery).
		if err := harness.sessions.Put(target, session.SessionEntry{
			SelfSubscribed: true, MachineID: "test-machine", Delivery: session.DeliveryConsumer, Epoch: "e",
		}); err != nil {
			t.Fatalf("register %s during the wait: %v", target, err)
		}
		if _, state := harness.sessions.Lookup(target); !notGone(state) {
			t.Fatalf("the session cache answers %s as %v once it registered: the redelivery would be decoded", target, state)
		}
		acks.redeliverNow(t, first)
		if second := acks.answer(t, run.consumer, run.seq, 2); !second.acknowledged() {
			t.Fatalf("the handler sent %s to the redelivery, want the acknowledgement of a session that registered", second)
		}
		if got := counterValue(t, metricsBody(t, harness), deliveredSeries("skipped")); got != 1 {
			t.Fatalf("%s = %d once the redelivery was acknowledged, want 1 - it is acknowledged as a skip", deliveredSeries("skipped"), got)
		}
		if got := held.size(); got != unplaceableDeferralCap-1 {
			t.Fatalf("the set holds %d slots after the durable acknowledged the redelivery, want the %d the run started with - an early acknowledgement must give the slot back too",
				got, unplaceableDeferralCap-1)
		}
		if got := len(deliveryRecords(t, harness.logs.String(), "listener agent wake reported")); got != 0 {
			t.Fatalf("%d wake lines for a session that registered during the wait, want none:\n%s", got, harness.logs.String())
		}
	})
}

// A redelivery this listener never held back gives no slot back. Only a message this listener
// held back holds a slot, so only that message's next delivery may return one: a redelivery an
// expired AckWait produced, or one another reader's NAK asked for, is no sign a slot was ever
// taken for it. A release on every redelivery gives back slots it never took, until the budget
// reads empty while the listener is holding its whole cap, and the cap bounds nothing.
//
// The NAK here is the run's own, put in front of the listener's handler: it takes the message's
// first delivery and asks for it again at once, so the handler's first sight of the message is
// delivery 2, a redelivery it never held back. A later delivery has spent its one wait, so it
// reports the wake at once and takes no slot, whether or not one is free. The set starts with
// other messages' slots: a release keyed on the message returns none of them, and the set reads
// what it started with after the report.
func TestARedeliveryThisListenerNeverDeferredGivesNoSlotBack(t *testing.T) {
	t.Parallel()
	// start runs target's message over a set preloaded with preload slots, with the run's own NAK
	// in front of the listener's handler, and returns the run, the set and a watch of the
	// answers to the server, made before anything is delivered.
	start := func(t *testing.T, target string, preload int) (unplaceableDeliveryRun, *unplaceableDeferrals, *ackWatch) {
		t.Helper()
		harness := unplaceableHarness(t)
		cfg := harness.config
		// A wait no subtest waits out, so a redelivery that waited would never report.
		cfg.unplaceableRetryWindow = capWait
		held := newUnplaceableDeferrals(capWait)
		preloadDeferrals(t, held, preload)
		cfg.deferredUnplaceable = held
		handler := jetStreamDeliveryHandler(cfg)
		acks := watchHarnessAcks(t)
		var firstTaken atomic.Bool
		run := startDeliveryThrough(t, harness, func(msg *natsgo.Msg) {
			if firstTaken.CompareAndSwap(false, true) {
				if err := msg.Nak(); err != nil {
					t.Errorf("NAK the first delivery of %s: %v", target, err)
				}
				return
			}
			handler(msg)
		}, target)
		return run, held, acks
	}

	for _, tc := range []struct {
		name    string
		target  string
		preload int
	}{
		{"at the cap, the redelivery reports its wake and every slot stays held", "ses_untaken_release_at_cap", unplaceableDeferralCap},
		{"one slot under the cap, the redelivery reports its wake and takes no slot", "ses_untaken_release_last_slot", unplaceableDeferralCap - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			run, held, acks := start(t, tc.target, tc.preload)
			harness := run.harness
			if second := acks.answer(t, run.consumer, run.seq, 2); !second.acknowledged() {
				t.Fatalf("the handler sent %s to the redelivery, want the acknowledgement of a wake reported at once - its one wait is spent", second)
			}
			if got := len(deliveryRecords(t, harness.logs.String(), "listener agent wake reported")); got != 1 {
				t.Fatalf("%d wake lines once the redelivery was acknowledged, want its one:\n%s", got, harness.logs.String())
			}
			if got := held.size(); got != tc.preload {
				t.Fatalf("the set holds %d slots after the redelivery, want the %d it started with - the redelivery gave back a slot it never took, or took one it does not wait for", got, tc.preload)
			}
			if got := counterValue(t, metricsBody(t, harness), nakedCounter); got != -1 {
				t.Fatalf("%s = %d, want no series at all - the handler NAKed a redelivery whose wait is spent", nakedCounter, got)
			}
		})
	}
}
