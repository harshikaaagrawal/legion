package main

import (
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/contracts"
	dispatchenvoy "github.com/sjawhar/envoy/internal/dispatch/envoy"
	"github.com/sjawhar/envoy/internal/legionagents"
	"github.com/sjawhar/envoy/internal/legionclaim"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The copy Dispatch queues itself for a session no store of the listener's holds
// (internal/dispatch/api's queueForUnknownSession) reaches the daemon of a stopped Legion agent
// through this listener's delivery: the session is gone, the Legion agent registry names it, and
// its project answers. The envelope is the one Dispatch publishes, built by the two
// calls its queuedEnvelope makes (dispatchenvoy.SendInput.EnvelopeMessage, then
// contracts.AgentSendEnvelope) from the input its listenerSendInput builds for a direct message,
// and it is published as Dispatch's NATS client publishes it (bus.Client's publish of an
// envelope on its own topic). Its first delivery waits once for the agent wait, here aloneWindow
// (ENVOY_UNPLACEABLE_RETRY_WINDOW), sent back with no line logged, and its next delivery, which
// still finds no record, is decided (decideNoRecordAgentMessage): it is handed off
// (offerAgentDeliveryToLegion) in place of its wake, the hand-off on the agent's daemon subject
// carries the queued copy whole, and nothing is woken. So the person's message is answered by the
// daemon about one wait after it was queued, rather than waiting for a run that never comes, and
// the delivery that handed it off acknowledges it, so the durable holds nothing pending. The
// hand-off's read contexts and its window (legionHandoff.clock,
// listenerDeliveryHandlerConfig.handoffGiveUpClock) run on clocks held to the give-up
// (heldToTheGiveUp), and the registry store opens with handoffRegistryOptions: its listings' scan
// idle bound on such a clock too, and the time left to the shared give-up as the JetStream MaxWait
// of each get and put it makes, so a hand-off read the server never answers ends at the give-up.
func TestDispatchsQueuedCopyForAStoppedLegionAgentIsHandedToItsDaemonAtTheGiveUp(t *testing.T) {
	t.Parallel()
	harness := unplaceableHarness(t)
	ctx := testwait.Context(t)
	const target = "ses_dispatch_queued_impl"

	agents, err := legionagents.Open(t.Context(), harness.client.Conn, append(handoffRegistryOptions(t), legionagents.WithReplicas(1))...)
	if err != nil {
		t.Fatalf("open the legion agent registry: %v", err)
	}
	entry := legionagents.Entry{
		SessionID: target, LegionProject: "infra", Issue: "INFRA-204", Role: "implementer",
		Harness: "omp", StartedAt: "2026-10-26T03:00:00Z",
	}
	entry.RoleToken, entry.Title = legionclaim.RoleToken("infra", entry.Issue, entry.Role), "Legion implementer · INFRA-204"
	if _, err := agents.Put(ctx, entry); err != nil {
		t.Fatalf("record the stopped implementer %s: %v", target, err)
	}
	if _, err := agents.PutProject(ctx, "infra", legionagents.Project{
		Answering: true, UpdatedAt: time.Now().UTC().Format("2006-01-02T15:04:05Z"),
	}); err != nil {
		t.Fatalf("state that the project answers: %v", err)
	}

	// Dispatch's queued copy of a person's steer to the session: the idempotency key is the
	// message's id and its mode, the frame is the attempt's, and a direct message invites a reply.
	const messageID, mode = "0193f2c1-7a7d-7c4e-9c1a-5b1d2e3f4a5b", "steer"
	frame := json.RawMessage(`{"delivery":{"message_id":"` + messageID + `","attempt":1,"mode":"` + mode + `"},"body":"Did the migration land?"}`)
	item := contracts.AgentSendEnvelope(target, messageID+":"+mode, dispatchenvoy.SendInput{
		TargetSession:  target,
		Message:        "Did the migration land?",
		Payload:        frame,
		IdempotencyKey: messageID + ":" + mode,
		ExpectsReply:   contracts.ExpectsReplyOptional,
	}.EnvelopeMessage())
	if err := item.Validate(); err != nil {
		t.Fatalf("Dispatch's queued copy does not validate: %v", err)
	}
	if item.Topic != contracts.LegacyAgentSubject(target) || item.Source != "dispatch" ||
		item.DedupeKey != contracts.AgentSendDedupeKey(target, messageID+":"+mode) {
		t.Fatalf("the queued copy = %#v, want Dispatch's send on %s's own subject under its send's key", item, target)
	}

	cfg := harness.config
	cfg.unplaceableRetryWindow = aloneWindow
	cfg.handoff = &legionHandoff{
		client: cfg.client, registry: cfg.registry, sessions: cfg.sessions,
		agents: newLegionAgentRegistry(agents), logger: logging.NewWithWriter("test", harness.logs),
		clock: heldToTheGiveUp(t),
	}
	cfg.handoffGiveUpClock = heldToTheGiveUp(t)
	wakes := subscribeWakes(t, harness.client.Conn)
	acks := watchHarnessAcks(t)
	// inFlight counts the deliveries the handler has taken and not yet returned from. The hand-off
	// is published inside the handler, so once the stream holds it and nothing is in flight, the
	// delivery that handed the copy off has returned.
	var inFlight atomic.Int64
	handler := jetStreamDeliveryHandler(cfg)
	run := startEnvelopeDeliveryThrough(t, harness, func(msg *natsgo.Msg) {
		inFlight.Add(1)
		defer inFlight.Add(-1)
		handler(msg)
	}, target, item)

	testwait.Until(t, "the queued copy to be handed to "+target+"'s daemon", func() (uint64, bool) {
		count, _ := handoffs(t, harness.client, target)
		return count, count == 1
	})
	testwait.Until(t, "the handler to return from the delivery that handed the queued copy off", func() (int64, bool) {
		held := inFlight.Load()
		return held, held == 0
	})
	_, data := handoffs(t, harness.client, target)
	wire := decodeHandoff(t, data)
	if wire.TargetSession != target || wire.OriginalTopic != item.Topic || wire.Project != "infra" || wire.RoleToken != entry.RoleToken {
		t.Fatalf("the stored hand-off is %+v, want the queued copy's topic handed to %s under the project infra", wire, target)
	}
	var handed contracts.Envelope
	if err := json.Unmarshal(wire.Envelope, &handed); err != nil {
		t.Fatalf("decode the handed-off envelope %s: %v", wire.Envelope, err)
	}
	if handed.EventID != item.EventID || handed.DedupeKey != item.DedupeKey || handed.Source != "dispatch" ||
		handed.PayloadSummary != item.PayloadSummary || handed.Payload != item.Payload {
		t.Fatalf("the handed-off envelope = %#v, want Dispatch's queued copy %#v whole", handed, item)
	}

	logs := harness.logs.String()
	if got := counterValue(t, metricsBody(t, harness), nakedCounter); got != 1 {
		t.Fatalf("%s = %d, want 1: the one wait's send-back before the hand-off, and no other:\n%s", nakedCounter, got, logs)
	}
	if handedOff := recordsFor(deliveryRecords(t, logs, "listener agent handed off to its legion daemon"), target); len(handedOff) != 1 || handedOff[0].EventID != item.EventID {
		t.Fatalf("want one hand-off line for the queued copy %s, got %#v:\n%s", item.EventID, handedOff, logs)
	}
	if reports := recordsFor(deliveryRecords(t, logs, "listener agent wake reported"), target); len(reports) != 0 {
		t.Fatalf("the queued copy's wake was reported as well as the copy handed off:\n%s", logs)
	}
	// The handler's answer to delivery 2, the one that handed the copy off, shows that the hand-off
	// acknowledged it, and the durable's state then shows that the server holds the message
	// acknowledged with nothing pending before the markers go out. The handler sends that
	// acknowledgement before it returns (deliveryMessage.finalize), so neither says the handler has
	// returned; the inFlight wait above says that, which the log and counter reads need.
	if second := acks.answer(t, run.consumer, run.seq, 2); !second.acknowledged() {
		t.Fatalf("the handler sent %s, want an acknowledgement: that delivery handed the queued copy off, and the delivery that hands the copy to the daemon must acknowledge it", second)
	}
	awaitDurableState(t, harness.client, run.consumer, 0, run.seq)
	requireNoException(t, run)
	// The delivery stores a wake report inline on harness.client (storeAgentWake), before the
	// handler returns, so a reporter over that client, which holds nothing in flight, carries the
	// marker, and a report the delivery that handed the copy off stored would come before it.
	requireNoWake(t, newWakeReporter(t.Context(), harness.client), wakes, wakeKindAgent, target)
}
