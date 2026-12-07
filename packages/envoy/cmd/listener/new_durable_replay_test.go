package main

// A listener whose durable is created new does not replay the stream. It reports no wake and
// forwards no role message for a message stored before it started, and a listener whose durable
// exists resumes from that durable's cursor.
//
// The rows name each log line by its text, and no row reads a clock. The listener takes the agent
// wait of check l1's listener processes (aloneProcessWindow): a row reads the wait from the delay
// the listener's NAK asks the server for, its own record of the wait, and then asks the server for
// the next delivery itself (ackWatch.redeliverNow). That something does not happen is read from the
// state that would make it happen, or from a later message's effect (a marker), never from a quiet
// span.

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

const (
	// replayMachine is the machine id the listener runs under. The rig's NATS server is the
	// test's own, so no durable of that machine exists before the first start.
	replayMachine = "l24-new"
	// replayRole is the role the rig's holder claims, and replayHolder that holder.
	replayRole   = "l24-role"
	replayHolder = "ses_l24_holder"
)

// replayRig is a processRig on a stream its publisher owns, with the listener binary aloneRig's
// rows run (aloneListenerBinary), which the rows start under replayMachine themselves (start).
type replayRig struct {
	processRig
	binary string
}

// startReplayRig starts the rig with no listener running. The publisher owns the stream, so a
// message can be stored before the first listener starts, and the answer reader starts before any
// listener does, so it reads every answer the listener's durable sends. The publisher's JetStream
// requests wait to the shared give-up (answeredRequests), and its own timers, its start's hang
// guard (startGuardAtGiveUp) among them, and its bound on an acknowledgement are held to the
// give-up (heldToTheGiveUp): its markers, its stored messages and its core publishes are answered
// when the server answers them, not at a bound of the bus's on the machine's clock. The routes and
// the delivery bounds of the listener the rows start run in that process, where no clock of the
// test reaches them.
func startReplayRig(t *testing.T) *replayRig {
	t.Helper()
	_, uri := testnats.Start(t)
	publisher, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t),
		bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	if err != nil {
		t.Fatalf("connect the publisher and create the stream: %v", err)
	}
	t.Cleanup(publisher.Close)
	rig := &replayRig{processRig: processRig{uri: uri, publisher: publisher, acks: watchAcks(t, uri), consumers: observeConsumers(t, uri)}, binary: aloneListenerBinary(t)}
	rig.readWakes(t)
	return rig
}

// start starts a listener under replayMachine with check l1's agent wait (aloneProcessWindow) and
// waits until it is healthy, which it is only once its durable is bound. name is what failures
// call it.
func (r *replayRig) start(t *testing.T, name string) *aloneListener {
	t.Helper()
	listener := startAloneListener(t, r.binary, r.uri, name, replayMachine)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("listener %s's output:\n%s", name, listener.Output.String())
		}
	})
	listener.waitHealthy(t)
	return listener
}

// replayRoleMessage is a message to replayRole from another session.
func replayRoleMessage(name string) contracts.Envelope {
	item := listenerTestEnvelope(contracts.RoleTopicPrefix+replayRole, "publish.l24-"+name+"-"+id.New())
	item.SourceSession = "ses_l24_sender"
	return item
}

// storeRoleForward stores item as the stream holds a role message: the copy a forward to
// replayHolder left on the holder's agent subject, under the forward's own key and message id,
// and returns the copy's stream sequence. No stream subject captures a role lane, and a start
// moves any subject that does off the stream, so this copy is the only form in which the stream
// holds a role message.
func (r *replayRig) storeRoleForward(t *testing.T, item contracts.Envelope) uint64 {
	t.Helper()
	forward := roleForward{item: item, sessionID: replayHolder}
	subject := contracts.LegacyAgentSubject(replayHolder)
	data, err := json.Marshal(forward.forwarded())
	if err != nil {
		t.Fatalf("encode the forward of %s: %v", item.EventID, err)
	}
	ack, err := r.publisher.JS().Publish(subject, data, natsgo.MsgId(forward.msgID(subject)))
	if err != nil {
		t.Fatalf("store the forward of %s on %s: %v", item.EventID, subject, err)
	}
	return ack.Sequence
}

// roleForwards counts the lines in which listener says it forwarded the role message eventID.
func roleForwards(listener *listenerProcess, eventID string) int {
	return countRecords(listener, "listener role forwarded", func(record map[string]any) bool {
		return record["event_id"] == eventID
	})
}

// keptForwards counts the lines of roleForwards that forward a kept copy of eventID: the kept
// lane's walk writes kept_at on its line (finishRoleForward), and no other forward does.
func keptForwards(listener *listenerProcess, eventID string) int {
	return countRecords(listener, "listener role forwarded", func(record map[string]any) bool {
		_, kept := record["kept_at"]
		return record["event_id"] == eventID && kept
	})
}

// relayHandovers counts the lines in which listener says its session relay copied the role
// message eventID, a frame of sessionID's own consumer, to the role's kept lane, because the
// role's claim named another session, or none, when the relay read the frame (takeOverFrame).
func relayHandovers(listener *listenerProcess, sessionID, eventID string) int {
	return countRecords(listener, "listener session relay copied a role message to the role's kept lane: another session holds the role, or none does", func(record map[string]any) bool {
		return record["session_id"] == sessionID && record["event_id"] == eventID
	})
}

// storedMessage is a message the stream holds: what failures call it, and its stream sequence.
type storedMessage struct {
	what string
	seq  uint64
}

// requireNoAnswers fails the test when listener's durable was answered for a delivery of any of
// messages. A row calls it once it has read listener's answer to a message stored after them: the
// durable delivers in stream order and the listener answers each delivery before it takes the
// next, so an answer to a delivery of one of messages is read before that one.
func (r *replayRig) requireNoAnswers(t *testing.T, listener *aloneListener, messages []storedMessage) {
	t.Helper()
	for _, message := range messages {
		if answers := r.acks.of(listener.durable, message.seq); len(answers) != 0 {
			t.Errorf("the durable of listener %s was answered for deliveries of %s, at stream sequence %d: %v; want none, since the durable was created after the stream stored it", listener.name, message.what, message.seq, answers)
		}
	}
}

// durableInfo reads the machine's durable.
func (r *replayRig) durableInfo(t *testing.T) *natsgo.ConsumerInfo {
	t.Helper()
	info, err := r.publisher.JS().ConsumerInfo(bus.Stream, bus.ListenerDurable(replayMachine))
	if err != nil {
		t.Fatalf("read the durable of %s: %v", replayMachine, err)
	}
	return info
}

// awaitAcknowledged waits until the machine's durable holds no message for an acknowledgement and
// has every message through floor acknowledged, as the server holds it: the answer reader reads a
// listener's acknowledgement as the server receives it, not once the server has applied it.
func (r *replayRig) awaitAcknowledged(t *testing.T, floor uint64) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("the durable of %s to hold no message for an acknowledgement, with everything through stream sequence %d acknowledged", replayMachine, floor), func() (string, bool) {
		info := r.durableInfo(t)
		return fmt.Sprintf("%d held for an acknowledgement, ack floor %d", info.NumAckPending, info.AckFloor.Stream), info.NumAckPending == 0 && info.AckFloor.Stream >= floor
	})
}

// deliverPolicyName is policy as the server's API writes it, such as "new" or "all".
func deliverPolicyName(policy natsgo.DeliverPolicy) string {
	name, err := policy.MarshalJSON()
	if err != nil {
		return err.Error()
	}
	return string(name)
}

// TestANewListenerDurableDoesNotReplayTheStream is check l24. Its rows run in order on one rig,
// each on what the row before it left, so a row runs only when the row before it passed: a row
// that failed can leave a message waiting out the agent wait's hour, which the next row's wait for
// the durable to hold nothing for an acknowledgement would never see end.
//
// Row a stores an agent message for a session with no record and a role message, and only then
// starts a listener under a machine id with no durable. The listener creates its durable, and the
// durable, read as soon as the listener is healthy, has delivered or holds no more messages than
// the stream stored after the two, though its filter takes both. The role message is stored on
// its holder's own subject, so the holder receives it through its own consumer, by one of two
// paths. The relay sends the frame when the claim it reads names the holder. When the claim names
// no session, the relay copies the frame to the role's kept lane in place of sending it, and the
// kept lane's walk forwards that copy to the holder (takeOverFrame), which stores it on the
// holder's subject again, at a later stream sequence. The row takes either path: it reads the
// holder's first frame, which must carry the role message; on the kept lane's path it waits for
// the walk's line, which says the lane's cursor is past the copy, so no walk after a pause and no
// sweep forwards it again; it waits until the holder's own consumer holds that frame and every
// message before it acknowledged, so neither the consumer's redelivery once its ack wait ends nor
// the relay's send again from the ack floor can come; and only then it stores a marker on the
// holder's subject and requires the marker as the next frame. The hand-over is at least once:
// the relay copies the frame and then acknowledges it, two steps, so a listener that stops
// between them, or an acknowledgement that fails, leaves the frame to be copied again, and the
// holder then receives a second frame of the same event, which this row, whose listener does
// neither, reads before the marker and fails on.
// The listener's durable delivers the marker too. It delivers in stream order, and the listener
// answers each delivery before it takes the next, having logged its "listener received" and
// stored any wake report of it first. So once the row has read the listener's answer to the
// marker, a durable that took either message stored before the start has been answered for it,
// and the row reads no such answer, no line of the listener's for the agent message and no wake
// report of its session. A durable that took the stored role message would write no line for it:
// its handler acknowledges a stored forward copy before it logs anything
// (listenerDeliveryHandler), so the durable's answers are what show it took neither message.
// Row b stores an agent message for another session with no record and sends a role message to
// the role's holder after the start: the listener sends the agent message back for the wait,
// reports the wake at the delivery after it and forwards the role message, as any listener does,
// and its handler's "listener received" lines for the agent message are there, which is row a's
// control. Row c stops the listener, stores an agent message while no listener runs, and starts
// a listener under the same machine id: it binds the durable it finds, which keeps its cursor and
// its start, reports the wake of that message at the delivery after the wait, and takes no
// message its durable had passed already.
func TestANewListenerDurableDoesNotReplayTheStream(t *testing.T) {
	t.Parallel()
	rig := startReplayRig(t)
	stale := "ses_l24_stale_" + id.New()
	staleItem, staleSeq := rig.store(t, stale)
	staleRole := replayRoleMessage("before")
	staleRoleSeq := rig.storeRoleForward(t, staleRole)
	storedBefore := []storedMessage{
		{what: "the agent message for " + stale, seq: staleSeq},
		{what: "the forward of the role message " + staleRole.EventID, seq: staleRoleSeq},
	}
	before, err := rig.publisher.JS().StreamInfo(bus.Stream)
	if err != nil {
		t.Fatalf("read the stream before the listener starts: %v", err)
	}

	listener := rig.start(t, "new")
	// The durable before the holder registers. One that replayed the stream has delivered the two
	// messages stored before the start, or holds them to deliver, beside what was stored since. One
	// created at deliver policy new has delivered or holds at most what was stored since, such as
	// the wake report of kind listener_ready the listener publishes once it is ready. The stream
	// is read after the durable, so it holds every message the durable could have taken.
	created := rig.durableInfo(t)
	after, err := rig.publisher.JS().StreamInfo(bus.Stream)
	if err != nil {
		t.Fatalf("read the stream once the listener is healthy: %v", err)
	}
	// The holder answers each frame done, as a plugin in consumer delivery does, so its relay
	// sends a frame once and the row reads what the holder received.
	holder := startSessionStandIn(t, rig.uri, replayHolder, answerDone)
	postListener(t, listener.port, "/v1/interests/subscribe", consumerRegistration(replayHolder, "epoch-1"))
	postListener(t, listener.port, "/v1/roles/set", `{"session_id":"`+replayHolder+`","role":"`+replayRole+`"}`)

	if !t.Run("a: a listener under a new machine id takes nothing stored before its start", func(t *testing.T) {
		if taken, since := created.Delivered.Consumer+created.NumPending, after.State.LastSeq-before.State.LastSeq; taken > since {
			t.Errorf("the durable the new listener created has delivered %d messages and holds %d to deliver, %d in all, where the stream stored %d after the two stored before its start; want no more than those",
				created.Delivered.Consumer, created.NumPending, taken, since)
		}
		// The holder's own consumer starts at the start of the holder's subject, so its relay
		// reads the forward stored there before this listener started, as it reads every message
		// stored for the session. A relay that reads that frame after the claim above lands sends
		// it to the holder. A relay that reads it before the claim lands copies it to the role's
		// kept lane in place of sending it, and logs the hand-over (takeOverFrame). The kept lane's
		// walk then forwards the copy to the role's holder, which is the same session, by storing
		// it on the holder's subject again, and the holder's relay sends that forward. That is the
		// session's own consumer at work: the kept lane forwards the message at most once, and only
		// a copy the holder's relay made. The stream sequence of the holder's frame says which.
		frame := holder.receive(t, 1)[0]
		if frame.item.EventID != staleRole.EventID {
			t.Fatalf("the holder's first frame carries event %s at stream sequence %d, want the role message stored before the listener's start, %s", frame.item.EventID, frame.seq, staleRole.EventID)
		}
		relayed := frame.seq == staleRoleSeq
		if !relayed {
			// The kept lane's walk logs its forward once the stream has stored it and the lane's
			// cursor has moved past the copy (walkKeptRole writes the line only once that confirm
			// landed), so the holder can receive the forward before the line is written, and once
			// the line is in, no later walk forwards the copy again: neither one after a failed
			// walk's pause nor the sweep's.
			testwait.Until(t, "the new listener's line that its kept lane forwarded "+staleRole.EventID, func() (int, bool) {
				kept := keptForwards(listener.listenerProcess, staleRole.EventID)
				return kept, kept > 0
			})
		}
		// The relay sends the holder's frames in stream order, so a second frame of the role
		// message stored before the marker reaches the holder before the marker's, and the
		// holder's consumer holds the role message and any forward of it acknowledged first, so
		// no copy the listener sends late on a timer comes after the marker's frame
		// (noneThroughMarkerOnceAcked).
		marker := rig.noneThroughMarkerOnceAcked(t, holder, replayHolder, frame.seq, "a marker after "+staleRole.EventID)
		// The listener's durable delivers the marker after any message stored before it that the
		// durable delivers at all, and the holder is live, so the listener acknowledges it at once.
		// Once that answer is read, so is any answer to a message stored before the start, and the
		// lines and wake reports the listener wrote for one are in (awaitOutput, storedWakes).
		rig.requireAcknowledged(t, listener, marker.seq, 1)
		rig.requireNoAnswers(t, listener, storedBefore)
		listener.awaitOutput(t)
		if got := countRecords(listener.listenerProcess, "listener agent wake reported", func(record map[string]any) bool {
			return record["session_id"] == stale
		}); got != 0 {
			t.Errorf("the new listener logged listener agent wake reported %d times for %s, whose message was stored before it started, want never", got, stale)
		}
		if wakes := rig.storedWakes(t, stale); len(wakes) != 0 {
			t.Errorf("the stream holds %d wake reports for %s, whose message was stored before the listener started, want none", len(wakes), stale)
		}
		if got := aloneReceived(listener.listenerProcess, staleItem.EventID); got != 0 {
			t.Errorf("the new listener's durable handed it the message stored before its start %d times, want never", got)
		}
		kept := keptForwards(listener.listenerProcess, staleRole.EventID)
		handed := relayHandovers(listener.listenerProcess, replayHolder, staleRole.EventID)
		switch {
		case relayed && (handed != 0 || kept != 0):
			t.Errorf("the holder's relay sent it the role message stored before the listener's start, at stream sequence %d, and also copied it to the kept lane %d times, which forwarded it %d times; want neither, or the holder receives it twice", frame.seq, handed, kept)
		case !relayed && (handed == 0 || kept != 1):
			t.Errorf("the holder received the role message stored before the listener's start at stream sequence %d, not at %d where it was stored, where the holder's relay copied it to the kept lane %d times and the kept lane forwarded it %d times; want once for a copy the relay made", frame.seq, staleRoleSeq, handed, kept)
		}
		t.Logf("the holder received the role message stored before the listener's start once before the marker, at stream sequence %d: the relay copied it to the kept lane %d time(s) and the kept lane forwarded it %d time(s)", frame.seq, handed, kept)
		if info := rig.durableInfo(t); info.Config.DeliverPolicy != natsgo.DeliverNewPolicy {
			t.Errorf("the durable the new listener created has deliver policy %s, want \"new\"", deliverPolicyName(info.Config.DeliverPolicy))
		}
	}) {
		return
	}

	fresh := "ses_l24_fresh_" + id.New()
	freshRole := replayRoleMessage("after")
	var freshItem contracts.Envelope
	var freshSeq uint64
	if !t.Run("b: a message stored after the start is woken or forwarded as today", func(t *testing.T) {
		freshItem, freshSeq = rig.store(t, fresh)
		first := rig.requireWaited(t, listener, freshSeq)
		requireWakes(t, rig.storedWakes(t, fresh), 0)
		rig.acks.redeliverNow(t, first)
		rig.requireAcknowledged(t, listener, freshSeq, 2)
		requireWakes(t, rig.storedWakes(t, fresh), 1)
		listener.awaitOutput(t)
		requireWakeAfterOneWait(t, listener, freshItem)
		requireOneWakeLine(t, listener, freshItem, fresh)
		if got := aloneReceived(listener.listenerProcess, freshItem.EventID); got < 1 {
			t.Errorf("control: the new listener's handler took the message stored after its start %d times, want at least once", got)
		}
		if info := rig.durableInfo(t); info.Delivered.Consumer == 0 {
			t.Errorf("control: the durable has delivered no message, though the listener reported the wake of one stored after its start")
		}

		publish(t, rig.publisher, freshRole)
		// The listener logs a forward once the stream has stored it.
		if forwards := testwait.Until(t, "the new listener's line that it forwarded the role message sent after its start, "+freshRole.EventID, func() (int, bool) {
			forwards := roleForwards(listener.listenerProcess, freshRole.EventID)
			return forwards, forwards > 0
		}); forwards != 1 {
			t.Errorf("the new listener logged %d forwards of the role message sent after its start, want one", forwards)
		}
		copied, err := rig.publisher.JS().GetLastMsg(bus.Stream, contracts.LegacyAgentSubject(replayHolder))
		if err != nil {
			t.Fatalf("read the forward stored for %s: %v", replayHolder, err)
		}
		var forwarded contracts.Envelope
		if err := json.Unmarshal(copied.Data, &forwarded); err != nil || forwarded.EventID != freshRole.EventID {
			t.Errorf("the stream's last message for %s is %s, want the forward of %s", replayHolder, copied.Data, freshRole.EventID)
		}
		rig.awaitAcknowledged(t, copied.Sequence)
	}) {
		return
	}

	t.Run("c: a listener whose durable exists resumes from its cursor", func(t *testing.T) {
		before := rig.durableInfo(t)
		// Every answer the durable was sent for row b's message. The last of them, the
		// acknowledgement of the delivery after the wait, is read, and the server delivers an
		// acknowledged message no more, so no answer to it comes after these.
		answered := rig.acks.of(listener.durable, freshSeq)
		listener.Terminate(t)
		listener.WaitExit(t, "SIGTERM")
		resumed := "ses_l24_resumed_" + id.New()
		item, seq := rig.store(t, resumed)

		restarted := rig.start(t, "restarted")
		// The durable the restarted listener bound, read before the row waits for a delivery: one
		// created again at deliver policy new would never deliver the message stored while no
		// listener ran.
		after := rig.durableInfo(t)
		if !after.Created.Equal(before.Created) {
			t.Fatalf("the durable was created again at %s, want the one created at %s", after.Created, before.Created)
		}
		if after.Config.DeliverPolicy != before.Config.DeliverPolicy {
			t.Errorf("the restart moved the durable's deliver policy from %s to %s, want it kept", deliverPolicyName(before.Config.DeliverPolicy), deliverPolicyName(after.Config.DeliverPolicy))
		}
		first := rig.requireWaited(t, restarted, seq)
		requireWakes(t, rig.storedWakes(t, resumed), 0)
		rig.acks.redeliverNow(t, first)
		rig.requireAcknowledged(t, restarted, seq, 2)
		if wakes := rig.storedWakes(t, resumed); len(wakes) != 1 {
			t.Errorf("the stream holds %d wake reports for %s, whose message was stored while the durable's listener was stopped, want one", len(wakes), resumed)
		}
		restarted.awaitOutput(t)
		requireOneWakeLine(t, restarted, item, resumed)
		requireWakeAfterOneWait(t, restarted, item)
		if got := aloneReceived(restarted.listenerProcess, item.EventID); got < 1 {
			t.Errorf("control: the restarted listener's handler took the message stored while it was stopped %d times, want at least once", got)
		}
		rig.awaitAcknowledged(t, seq)

		// A message below the durable's cursor delivered again would have reached the restarted
		// listener before the one stored while it was stopped, in stream order, so it was answered,
		// and its lines written, before the answer the row read above.
		rig.requireNoAnswers(t, restarted, storedBefore)
		if got := rig.acks.of(restarted.durable, freshSeq); !slices.Equal(got, answered) {
			t.Errorf("the durable was answered for deliveries of row b's message, at stream sequence %d, %v, want only the answers before the restart, %v: its listener took again a message the durable had acknowledged", freshSeq, got, answered)
		}
		for _, acknowledged := range []string{staleItem.EventID, freshItem.EventID} {
			if got := aloneReceived(restarted.listenerProcess, acknowledged); got != 0 {
				t.Errorf("the restarted listener took event %s %d times, which its durable had passed already, want never", acknowledged, got)
			}
		}
		if got := countRecords(restarted.listenerProcess, "listener agent wake reported", func(record map[string]any) bool {
			return record["session_id"] == fresh || record["session_id"] == stale
		}); got != 0 {
			t.Errorf("the restarted listener reported %d wakes for messages its durable had passed already, want none", got)
		}
	})
}
