package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/bus/bustest"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/listenerwire"
)

// notDeployedRig is a listener's /v1 routes over a stream a hub move's quiesce can narrow, with
// a sender limit of one message a minute and a burst of one (senderLimitRig), and a core
// subscriber of every notification topic on a connection of its own: it is handed a core publish
// of any notification topic, and the request of a JetStream publish of one too, so what it is
// handed tells a send that went nowhere from one that went out over core NATS. The listener's
// client reads the deployed subjects every 100 ms (newNotDeployedRig), or every refresh a row gives
// (newNotDeployedRigReading), beside the reads a judgement makes, on a ticker of its own and within
// a wait of nats.go's, neither of which a clock of the module reaches, and the rig waits for each
// such read it needs through the shared wait (awaitDeployedCapture). The client's JetStream
// requests and each read of the subjects wait to the shared give-up (answeredRequests); its own
// timers, its start's hang guard (startGuardAtGiveUp) among them, its bound on an acknowledgement
// and the rig's routes are held to the give-up (heldToTheGiveUp), and a row that keeps a role's
// message holds the delivery configuration's clock there too, so the keep's window
// (roleKeepPublishWindow) and its read of the role's holder end when the bus answers them. So no
// answer a row reads ends at a bound on the machine's clock but one: each 503 a row reads is the
// bus's refusal before it sends, or a keep whose publish went out and no JetStream answered
// (keepUnanswered), and the 504 the send's window's end (publishDeliveryWindow), on the wall clock.
// The window is armed on the routes' clock, which the 504's row sets back to the real clock, where
// it measures the window.
type notDeployedRig struct {
	*senderLimitRig
	js       natsgo.JetStreamContext
	received *natsgo.Subscription
	conn     *natsgo.Conn
}

func newNotDeployedRig(t *testing.T) *notDeployedRig {
	t.Helper()
	return newNotDeployedRigReading(t, 100*time.Millisecond)
}

// newNotDeployedRigReading is newNotDeployedRig whose listener's client reads the deployed subjects
// every refresh on its own, beside the reads a judgement makes.
func newNotDeployedRigReading(t *testing.T, refresh time.Duration) *notDeployedRig {
	t.Helper()
	url := testnats.URL(t)
	client, err := bus.ConnectOwningStream([]string{url}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t), bus.WithStreamSubjectsRefresh(refresh),
		bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	if err != nil {
		t.Fatalf("connect the listener: %v", err)
	}
	t.Cleanup(client.Close)
	rig := &notDeployedRig{senderLimitRig: newSenderLimitRigOn(t, client, url)}
	rig.deps.clock = heldToTheGiveUp(t)
	rig.limit(1, 1)
	rig.conn = testnats.Connect(t, url)
	t.Cleanup(rig.conn.Close)
	if rig.js, err = rig.conn.JetStream(testnats.MaxWait(t)); err != nil {
		t.Fatalf("open JetStream: %v", err)
	}
	return rig
}

// narrow narrows the stream as the quiesce does and waits until the listener's client has read
// it, judged on topic; it returns what the restore puts back.
func (rig *notDeployedRig) narrow(t *testing.T, topic string) natsgo.StreamConfig {
	t.Helper()
	original := bustest.NarrowStream(t, rig.js, nil)
	awaitDeployedCapture(t, rig.harness.client, topic, false)
	return original
}

// restore puts original's subjects back and waits until the listener's client has read them.
func (rig *notDeployedRig) restore(t *testing.T, original natsgo.StreamConfig, topic string) {
	t.Helper()
	bustest.RestoreStream(t, rig.js, original)
	awaitDeployedCapture(t, rig.harness.client, topic, true)
}

// awaitDeployedCapture waits until client's last read of the deployed stream's subjects answers
// captures for topic (bus.Client.DeployedStreamCaptures). It is the control that what a test does
// next is judged on the list it just deployed: a client that still holds the list before a
// narrowing publishes through JetStream, and a test of the refusal after a narrowing proves nothing
// until the client has read it. The client reads the subjects every 100 ms (newNotDeployedRig).
func awaitDeployedCapture(t *testing.T, client *bus.Client, topic string, captures bool) {
	t.Helper()
	testwait.Eventually(t, fmt.Sprintf("the listener's client to read a deployed list where %s is captured=%t", topic, captures), func() bool {
		return client.DeployedStreamCaptures(topic) == captures
	})
}

// narrowKeptLane narrows the stream as the quiesce does, but only the subjects that capture role's
// kept lane (bus.KeptRoleSubject, under notifications.envoy.kept.>), and waits until the listener's
// client has read it; it returns the kept lane's subject and what the restore puts back. Every
// other subject stays captured, the wake topic among them, so a wake a refused send raised would be
// stored and handed to the rig's core subscriber, which requireNothingSent reads.
func (rig *notDeployedRig) narrowKeptLane(t *testing.T, role string) (string, natsgo.StreamConfig) {
	t.Helper()
	kept := bus.KeptRoleSubject(role)
	original := bustest.NarrowStream(t, rig.js, func(subject string) bool { return !bus.SubjectContains(subject, kept) })
	awaitDeployedCapture(t, rig.harness.client, kept, false)
	if !rig.harness.client.DeployedStreamCaptures(bus.LegionWakeTopic) {
		t.Fatalf("the narrowed stream does not capture %s, so a wake the refused send raised would be refused too and the checks below could not see it", bus.LegionWakeTopic)
	}
	return kept, original
}

// narrowKeptLaneUnread narrows the stream as narrowKeptLane does, the subjects that capture role's
// kept lane alone, but waits for no read of it and returns the kept lane's subject. On a rig whose
// client reads the deployed subjects on its own only every hour (newNotDeployedRigReading), the
// subjects the client holds still capture the lane, so neither the question before the wake
// (keptLaneRefusal) nor the keep's publish (bus.Client.PublishStoredAck) asks for a read, and the
// publish goes through JetStream to a stream that does not take it. The narrowed stream still
// captures the wake topic, so the wake the send raises is stored.
func (rig *notDeployedRig) narrowKeptLaneUnread(t *testing.T, role string) string {
	t.Helper()
	kept := bus.KeptRoleSubject(role)
	bustest.NarrowStream(t, rig.js, func(subject string) bool { return !bus.SubjectContains(subject, kept) })
	info, err := rig.js.StreamInfo(bus.Stream)
	if err != nil {
		t.Fatalf("read the narrowed stream: %v", err)
	}
	if !slices.ContainsFunc(info.Config.Subjects, func(subject string) bool { return bus.SubjectContains(subject, bus.LegionWakeTopic) }) {
		t.Fatalf("the narrowed stream's subjects %v do not capture %s, so the wake the send raises would not be stored", info.Config.Subjects, bus.LegionWakeTopic)
	}
	if !rig.harness.client.DeployedStreamCaptures(kept) {
		t.Fatalf("UNKNOWN: the listener's client read the narrowed stream before the send, so a read made for the keep would confirm the narrowing")
	}
	return kept
}

// requireKeptOnce fails unless a is the 202 of a send kept for role's next holder, which cost
// sender one, the role's kept lane holds exactly one copy, and the role's wake was reported.
func (rig *notDeployedRig) requireKeptOnce(t *testing.T, what string, a limitedAnswer, sender, role string) {
	t.Helper()
	a.requireStatus(t, what, http.StatusAccepted)
	if !a.Kept {
		t.Fatalf("%s: body %s, want kept", what, a.raw)
	}
	a.requireNamed(t, what, sender)
	rig.requireStoredOnce(t, bus.KeptRoleSubject(role))
	awaitWake(t, rig.wakes, wakeKindRole, role)
}

// subscribe starts the core subscriber of every notification topic and returns the stream's last
// sequence after it, the baseline nothing may move.
func (rig *notDeployedRig) subscribe(t *testing.T) uint64 {
	t.Helper()
	received, err := rig.conn.SubscribeSync(bus.NotificationTopicPrefix + ">")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	t.Cleanup(func() { _ = received.Unsubscribe() })
	if err := rig.conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the subscription: %v", err)
	}
	rig.received = received
	return rig.lastSeq(t)
}

func (rig *notDeployedRig) lastSeq(t *testing.T) uint64 {
	t.Helper()
	info, err := rig.js.StreamInfo(bus.Stream)
	if err != nil {
		t.Fatalf("read the stream: %v", err)
	}
	return info.State.LastSeq
}

// requireNothingSent fails unless the core subscriber is handed nothing before a marker on each
// connection the rig sends on, and the stream's last sequence is still baseline. Each marker is a
// core publish of a notification topic no stream captures, made once the rig's wake reporter holds
// no report in flight (awaitNoWakeInFlight): one over the listener's own connection, which every
// send the routes make goes out on, and one over the wake reporter's connection
// (newRigWakeReporter), which every report it publishes off the route's path goes out on. The
// server hands the subscriber one connection's messages in the order that connection sent them, so
// a refused message, or a wake it raised, that went out reaches the subscriber before its
// connection's marker. The markers store nothing, so a last sequence past baseline is the refused
// message's or its wake's.
func (rig *notDeployedRig) requireNothingSent(t *testing.T, baseline uint64) {
	t.Helper()
	awaitNoWakeInFlight(t, rig.deps.wakes)
	markers := map[string]string{}
	for _, sender := range []struct {
		name string
		conn *natsgo.Conn
	}{
		{"the listener's connection", rig.harness.client.Connection()},
		{"the wake reporter's connection", rig.deps.wakes.client.Connection()},
	} {
		marker := bus.NotificationTopicPrefix + "not-deployed-marker." + id.New()
		if bus.StreamCaptures(marker) || rig.harness.client.DeployedStreamCaptures(marker) {
			t.Fatalf("a stream captures the marker %s, so its publish would move the stream's last sequence", marker)
		}
		if err := sender.conn.Publish(marker, nil); err != nil {
			t.Fatalf("publish the marker %s over %s: %v", marker, sender.name, err)
		}
		markers[marker] = sender.name
	}
	for len(markers) > 0 {
		msg, err := rig.received.NextMsgWithContext(testwait.Context(t))
		if err != nil {
			t.Fatalf("read the subscriber up to the markers %v: %v", markers, err)
		}
		if _, isMarker := markers[msg.Subject]; !isMarker {
			t.Fatalf("the subscriber was handed %s (reply %q) before the markers %v; a refused message sends nothing", msg.Subject, msg.Reply, markers)
		}
		delete(markers, msg.Subject)
	}
	if after := rig.lastSeq(t); after != baseline {
		t.Fatalf("the stream's last sequence moved from %d to %d; a refused message stores nothing", baseline, after)
	}
}

// requireStoredOnce fails unless the stream holds exactly one message on topic.
func (rig *notDeployedRig) requireStoredOnce(t *testing.T, topic string) {
	t.Helper()
	info, err := rig.js.StreamInfo(bus.Stream, &natsgo.StreamInfoRequest{SubjectsFilter: topic})
	if err != nil {
		t.Fatalf("read the stream: %v", err)
	}
	if got := info.State.Subjects[topic]; got != 1 {
		t.Fatalf("the stream holds %d messages on %s, want 1", got, topic)
	}
}

// requireNotDeployedAnswer fails unless a is the 503 of a refusal the bus made before it sent
// anything, because the deployed stream does not capture topic: Retry-After: 1, a body opening
// with contracts.MessageNotSentPrefix, never busUnansweredPrefix, since the bus was never asked,
// that holds the text of bus.ErrSubjectNotDeployed and names topic, no maybe_stored code, since
// nothing was stored, and one line recording subject_not_deployed with status 503.
func requireNotDeployedAnswer(t *testing.T, what string, a limitedAnswer, topic string) {
	t.Helper()
	a.requireStatus(t, what, http.StatusServiceUnavailable)
	if a.retryAfter != "1" {
		t.Fatalf("%s: Retry-After %q, want 1", what, a.retryAfter)
	}
	if !strings.HasPrefix(a.Error, contracts.MessageNotSentPrefix+": ") || !strings.Contains(a.Error, bus.ErrSubjectNotDeployed.Error()) || !strings.Contains(a.Error, topic) {
		t.Fatalf("%s: error %q, want it to open with %q and hold %q and %s", what, a.Error, contracts.MessageNotSentPrefix+": ", bus.ErrSubjectNotDeployed, topic)
	}
	if strings.Contains(a.raw, `"code"`) {
		t.Fatalf("%s: answer %s carries a code; a message nothing stored is no maybe_stored answer", what, a.raw)
	}
	a.requireOutcome(t, what, outcomeSubjectNotDeployed)
	if a.line["status"] != float64(http.StatusServiceUnavailable) {
		t.Fatalf("%s: the line's status is %v, want 503; line %v", what, a.line["status"], a.line)
	}
}

// A send to a registered session while a hub move's quiesce has narrowed the stream, so that it
// no longer captures the session's agent subject, is the 503 with Retry-After: 1 that says the
// message was not sent and may be sent again later, and nothing goes out: no core subscriber is
// handed the envelope and the stream stores nothing. The refused send costs its sender nothing, so
// the same send is answered 200, not 429, once the stream captures the subject again and the
// listener has read that. Before the refusal the send went out over core NATS and was answered
// 200: the six sends of a hub move that their recipients never received.
func TestASendWhileTheDeployedStreamLacksTheAgentSubjectAnswers503AndStoresNothing(t *testing.T) {
	t.Parallel()
	const (
		target = "ses_not_deployed_target"
		sender = "ses_not_deployed_sender"
	)
	agent := contracts.LegacyAgentSubject(target)
	rig := newNotDeployedRig(t)
	rig.live(t, target, nil)
	original := rig.narrow(t, agent)
	baseline := rig.subscribe(t)

	// Step 1: the refusal's answer and its one line.
	requireNotDeployedAnswer(t, "a send while the stream lacks the agent subject", rig.sendFrom(t, sender, target, nil), agent)

	// Step 2: nothing went out.
	rig.requireNothingSent(t, baseline)

	// Step 3: the same send, once the stream captures the subject again, is stored once, and the
	// refused one cost the sender nothing.
	rig.restore(t, original, agent)
	rig.sendFrom(t, sender, target, nil).requireStatus(t, "the same send after the restore", http.StatusOK)
	rig.requireStoredOnce(t, agent)
}

// A send to a stopped session, which the session store holds no entry of and the known-session
// store a record of, is refused the same way while the stream does not capture the session's agent
// subject, and raises no wake: the route asks the bus before it reports the wake
// (bus.Client.UndeployedRefusal), so a sender that sends again at Retry-After: 1 for a whole
// narrowing wakes no pod for a message nothing took. The refused send costs the sender nothing, so
// the same send after the restore is stored for the stopped session and answered 200, not 429, and
// raises the wake then. Charged for a wake, the refused send would leave a sender limited to one
// message a minute refused for the minute after the stream captures the subject again.
//
// The narrowing keeps the subject that captures the wake topic, so a wake the refused send raised
// would be stored and handed to the rig's wake subscriber: the wake the send after the restore
// raises is the control that the subscriber sees one.
func TestASendToAStoppedSessionWhileTheDeployedStreamLacksItsSubjectCostsNothing(t *testing.T) {
	t.Parallel()
	const (
		target = "ses_not_deployed_stopped"
		sender = "ses_not_deployed_stopped_sender"
	)
	agent := contracts.LegacyAgentSubject(target)
	rig := newNotDeployedRig(t)
	rig.recorded(t, target, nil)
	original := bustest.NarrowStream(t, rig.js, func(subject string) bool { return bus.SubjectContains(subject, bus.LegionWakeTopic) })
	awaitDeployedCapture(t, rig.harness.client, agent, false)
	if !rig.harness.client.DeployedStreamCaptures(bus.LegionWakeTopic) {
		t.Fatalf("the narrowed stream does not capture %s, so a wake would be refused and the check below could not see one", bus.LegionWakeTopic)
	}

	requireNotDeployedAnswer(t, "a send to a stopped session while the stream lacks its agent subject", rig.sendFrom(t, sender, target, nil), agent)
	requireNoWake(t, rig.deps.wakes, rig.wakes, wakeKindAgent, target)

	rig.restore(t, original, agent)
	rig.sendFrom(t, sender, target, nil).requireStatus(t, "the same send after the restore", http.StatusOK)
	rig.requireStoredOnce(t, agent)
	// The control: the wake the send after the restore raises reaches the wake subscriber.
	awaitWake(t, rig.wakes, wakeKindAgent, target)
}

// A send to a stopped Legion agent whose project last said it answers, while a hub move's quiesce
// has narrowed the stream so that it no longer captures the hand-off subject
// (notifications.legion.<project>.agents.<session>, under notifications.legion.>), is refused as
// a send whose own subject the stream does not capture is: the 503 with Retry-After: 1 that says
// the message was not sent and may be sent again later, recorded subject_not_deployed. The
// hand-off's publish (bus.Client.PublishRetained) is refused once a read of the deployed stream's
// subjects made for it agrees with the narrowed list the listener's client holds, as the route's
// own publish of the message is (bus.Client.PublishAckWithin), so nothing goes out: no core
// subscriber is handed the hand-off, and the stream stores nothing, on the hand-off subject or
// anywhere else. The refused send costs its sender nothing, so its line names no sender. The
// narrowing keeps every subject that does not capture the hand-off subject, the agent's own subject
// among them, so the refusal is the hand-off's alone.
//
// The control is the same send once the stream captures the hand-off subject again and the
// listener has read that: it is handed off, 200 with the agent as recipient and recipient_state
// gone, and the stream holds one hand-off for the agent. That send costs the sender one, and the
// limit of one message a minute with a burst of one would have refused it with a 429 had the
// refused send cost one too. Before, the hand-off's publish judged its subject by the subjects
// this build compiles and sent it over JetStream, where no stream stored or answered it: once the
// publish's wait for an acknowledgement ran out, the send was answered the 503 that says the bus
// did not answer and the stream may hold the message (maybe_stored), recorded bus_unavailable,
// which cost its sender one.
func TestASendToAStoppedLegionAgentWhileTheDeployedStreamLacksTheHandoffSubjectAnswers503AndStoresNothing(t *testing.T) {
	t.Parallel()
	const (
		agent  = "ses_not_deployed_handoff"
		sender = "ses_not_deployed_handoff_sender"
		what   = "a send to a stopped Legion agent while the stream lacks the hand-off subject"
	)
	handoff := listenerwire.LegionHandoffSubject("infra", agent)
	rig := newNotDeployedRig(t)
	withLegionAgent(t, rig.deps, legionAgentEntry(agent, "INFRA-204", "implementer"), handoffRegistryOptions(t)...)
	// The hand-off's read contexts (its leader read of the session, its registry reads) are held to
	// the give-up (heldToTheGiveUp), and the registry store opens with handoffRegistryOptions: its
	// listings' scan idle bound on such a clock too, and the time left to the shared give-up as
	// the JetStream MaxWait of each get and put it makes. withLegionAgent puts one hand-off on the
	// routes and the delivery both, so this sets the clock of that one.
	rig.deps.handoff.clock = heldToTheGiveUp(t)
	original := bustest.NarrowStream(t, rig.js, func(subject string) bool { return !bus.SubjectContains(subject, handoff) })
	awaitDeployedCapture(t, rig.harness.client, handoff, false)
	if own := contracts.LegacyAgentSubject(agent); !rig.harness.client.DeployedStreamCaptures(own) {
		t.Fatalf("the narrowed stream does not capture %s, so the refusal below could be the send's own subject's and not the hand-off's", own)
	}
	baseline := rig.subscribe(t)

	// Step 1: the refusal's answer and its one line, which names no sender, and nothing sent.
	refused := rig.sendFrom(t, sender, agent, nil)
	requireNotDeployedAnswer(t, what, refused, handoff)
	refused.requireUnnamed(t, what)
	rig.requireNothingSent(t, baseline)
	if count, data := handoffs(t, rig.harness.client, agent); count != 0 {
		t.Fatalf("%s: the stream holds %d hand-offs for %s, want none; the last: %s", what, count, agent, data)
	}

	// Step 2, the control: the same send, once the stream captures the hand-off subject again and
	// the listener has read that, is handed off once, and costs the sender the one message the
	// refused send left it.
	rig.restore(t, original, handoff)
	const again = "the same send after the restore"
	handed := rig.sendFrom(t, sender, agent, nil)
	handed.requireStatus(t, again, http.StatusOK)
	var answer listenerwire.SendResponse
	if err := json.Unmarshal([]byte(handed.raw), &answer); err != nil || answer.Recipient != agent || answer.RecipientState != session.Gone {
		t.Fatalf("%s: body %s (%v), want it handed off to %s with recipient_state %s", again, handed.raw, err, agent, session.Gone)
	}
	handed.requireNamed(t, again, sender)
	if count, data := handoffs(t, rig.harness.client, agent); count != 1 {
		t.Fatalf("%s: the stream holds %d hand-offs for %s, want 1; the last: %s", again, count, agent, data)
	}
}

// A role publish to a role nobody claims, whose copy the listener keeps for the role's next holder
// (roleSend.noHolder, keepForNextHolder), while a hub move's quiesce has narrowed the stream so that
// it no longer captures the role's kept lane (notifications.envoy.kept.role.<role>, under
// notifications.envoy.kept.>), is the 503 with Retry-After: 1 that says the message was not sent and
// may be sent again later, recorded subject_not_deployed. Before it reports the role's wake, the
// route asks the bus whether it would refuse the keep's publish (keptLaneRefusal,
// bus.Client.UndeployedRefusal, the judgement bus.Client.PublishStoredAck refuses by), which refuses
// once a read of the deployed stream's subjects made for it agrees, so nothing goes out: no wake
// report, no refusal exception, no kept copy, and no core subscriber is handed anything. The
// refused send costs its sender nothing, so its line names no sender. The narrowing keeps every
// subject that does not capture the kept lane, the wake topic among them, so a wake the refused
// send raised would be stored.
//
// The control is the same send once the stream captures the kept lane again and the listener has
// read that: it is kept, 202 with kept true, the lane holds its one copy, and the role's wake is
// reported. That send costs the sender one, and the limit of one message a minute with a burst of
// one would have refused it with a 429 had the refused send cost one too. Before, the route
// reported the wake, which the stream stored, and the keep's publish judged no capture: it went
// over JetStream to the narrowed lane, where the rig's core subscriber was handed its request and
// no stream stored or answered it, and once the keep's window (roleKeepPublishWindow) ran out the
// keep failed as one that may have stored the copy (bus.ErrUnacknowledged). The send was answered
// the 404 unclaimed that says nothing was kept, recorded role_unclaimed, and the wake cost its
// sender one.
func TestARoleSendKeptWhileTheDeployedStreamLacksTheKeptLaneAnswers503AndStoresNothing(t *testing.T) {
	t.Parallel()
	const (
		sender = "ses_not_deployed_kept_sender"
		role   = "not-deployed-kept"
		what   = "a role send kept while the stream lacks the role's kept lane"
	)
	rig := newNotDeployedRig(t)
	// The delivery configuration's clock is held to the give-up too (heldToTheGiveUp), so the
	// keep's window (roleKeepPublishWindow) and its read of the role's holder
	// (roleHolderReadTimeout) end when the bus answers them.
	rig.deps.delivery.clock = heldToTheGiveUp(t)
	kept, original := rig.narrowKeptLane(t, role)
	baseline := rig.subscribe(t)

	// Step 1: the refusal's answer and its one line, which names no sender, and nothing sent.
	refused := rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, nil)
	requireNotDeployedAnswer(t, what, refused, kept)
	refused.requireUnnamed(t, what)
	rig.requireNothingSent(t, baseline)

	// Step 2, the control: the same send, once the stream captures the kept lane again and the
	// listener has read that, is kept once, and costs the sender the one message the refused send
	// left it.
	rig.restore(t, original, kept)
	rig.requireKeptOnce(t, "the same send after the restore", rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, nil), sender, role)
}

// notDeployedDispatchPrincipal is the principal these tests name as Dispatch's
// (useDispatchPrincipal), the one whose sends may carry a role mark.
const notDeployedDispatchPrincipal = "system:serviceaccount:dispatch:dispatch"

// markedSendFrom is a send from sender to target marked with role, through rig's routes, under
// notDeployedDispatchPrincipal's verified identity. It names sender as its source session and no
// source, so the sender limit counts it as it counts an agent's message (senderLimit.take); a
// send Dispatch makes under source dispatch is counted by no limit.
func markedSendFrom(t *testing.T, rig *senderLimitRig, sender, target, role string) limitedAnswer {
	t.Helper()
	request := postJSON("/v1/messages/send", messageJSON(t, map[string]any{
		"target_session": target, "source_session": sender, "message": countedMessage, "role": role,
	}, nil))
	request = request.WithContext(withVerifiedPrincipal(request.Context(), notDeployedDispatchPrincipal))
	return serveLimited(t, rig.mux, rig.harness.logs.String, request)
}

// A send marked with a role nobody claims, which the listener keeps for the role's next holder
// (handOffOrKeepRoleSend, keepRoleSend), is refused the same way while the stream does not capture
// the role's kept lane: the not-sent 503 recorded subject_not_deployed, asked of the bus before the
// role's wake is reported (keptLaneRefusal), with nothing sent, nothing stored, and a line that
// names no sender. The send is counted by the sender limit (markedSendFrom), and the control reads
// that count: the same send once the stream captures the kept lane again and the listener has read
// that is 202 with kept true, one copy on the lane, the role's wake, and a cost of one, which the
// limit of one message a minute with a burst of one would have refused with a 429 had the refused
// send cost one too. Before, the route reported the wake and the keep failed as the role publish's
// above did, and the send was answered the 503 that says the bus did not answer and the stream may
// hold the message, recorded bus_unavailable, which cost its sender one.
func TestARoleMarkedSendKeptWhileTheDeployedStreamLacksTheKeptLaneAnswers503AndStoresNothing(t *testing.T) {
	t.Parallel()
	const (
		sender = "ses_not_deployed_marked_sender"
		target = "ses_not_deployed_marked_target"
		role   = "not-deployed-marked"
		what   = "a role-marked send kept while the stream lacks the role's kept lane"
	)
	rig := newNotDeployedRig(t)
	// The delivery configuration's clock is held to the give-up too (heldToTheGiveUp), so the keep's
	// window (roleKeepPublishWindow) and its read of the role's holder (roleHolderReadTimeout) end
	// when the bus answers them.
	rig.deps.delivery.clock = heldToTheGiveUp(t)
	useDispatchPrincipal(rig.deps, notDeployedDispatchPrincipal)
	rig.live(t, target, nil)
	kept, original := rig.narrowKeptLane(t, role)
	baseline := rig.subscribe(t)

	// Step 1: the refusal's answer and its one line, which names no sender, and nothing sent.
	refused := markedSendFrom(t, rig.senderLimitRig, sender, target, role)
	requireNotDeployedAnswer(t, what, refused, kept)
	refused.requireUnnamed(t, what)
	rig.requireNothingSent(t, baseline)

	// Step 2, the control: the same send after the restore is kept once and costs the sender one.
	rig.restore(t, original, kept)
	rig.requireKeptOnce(t, "the same send after the restore", markedSendFrom(t, rig.senderLimitRig, sender, target, role), sender, role)
}

// A keep that found the role's kept lane captured before the wake (keptLaneRefusal), and whose own
// publish the bus then refused before it sent anything (bus.ErrSubjectNotDeployed), as when the
// listener's client reads a narrowing between the two, is answered as the refusals above are: the
// not-sent 503 recorded subject_not_deployed, whose line names no sender, and which leaves the
// sender's count holding the message it had, so its next message is not refused for its rate. The
// role's wake was reported before the keep, and the refusal forgives it (senderCharge.keepFailed).
// That holds for the role publish's keep (roleSend.noHolder) and for a role-marked send's
// (keepRoleSend). The keep's publish is a stand-in that answers the error the bus answers, since
// no narrowing can be timed to land between the question and the publish; it is asked once, and
// the lane holds nothing.
func TestAKeepTheBusRefusesAfterTheWakeAnswers503AndCostsNothing(t *testing.T) {
	t.Parallel()
	for _, path := range []struct {
		name string
		send func(t *testing.T, rig *senderLimitRig, sender, role string) limitedAnswer
	}{
		{"the role publish's keep", func(t *testing.T, rig *senderLimitRig, sender, role string) limitedAnswer {
			return rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, nil)
		}},
		{"a role-marked send's keep", func(t *testing.T, rig *senderLimitRig, sender, role string) limitedAnswer {
			const target = "ses_not_deployed_late_target"
			useDispatchPrincipal(rig.deps, notDeployedDispatchPrincipal)
			rig.live(t, target, nil)
			return markedSendFrom(t, rig, sender, target, role)
		}},
	} {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			const (
				sender = "ses_not_deployed_late_sender"
				role   = "not-deployed-late"
			)
			kept := bus.KeptRoleSubject(role)
			// The listener client's own timers, its bound on an acknowledgement, the routes and the
			// delivery configuration are held to the give-up (heldToTheGiveUp), so no answer the row
			// reads ends at a bound on the machine's clock: the keep's read of the role's holder
			// (roleHolderReadTimeout) among them. The configuration's clock is set before the row
			// copies it.
			rig := newSenderLimitRig(t, startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
			rig.deps.clock = heldToTheGiveUp(t)
			rig.deps.delivery.clock = heldToTheGiveUp(t)
			rig.limit(1, 1)
			delivery := *rig.deps.delivery
			publishes := 0
			delivery.keepPublish = func(context.Context, string, contracts.Envelope, string) (bus.StoredAck, error) {
				publishes++
				// As internal/bus's subjectNotDeployed names it: the sentinel, the stream and the topic.
				return bus.StoredAck{}, fmt.Errorf("%w (stream %s, topic %s)", bus.ErrSubjectNotDeployed, bus.Stream, kept)
			}
			rig.deps.delivery = &delivery
			what := path.name + " that the bus refused after the wake"

			refused := path.send(t, rig, sender, role)
			requireNotDeployedAnswer(t, what, refused, kept)
			refused.requireUnnamed(t, what)
			if publishes != 1 {
				t.Fatalf("%s: the keep published %d times, want once", what, publishes)
			}
			awaitWake(t, rig.wakes, wakeKindRole, role)
			assertNothingKept(t, rig.harness.client, role)
			rig.requireCount(t, sender, true)
		})
	}
}

// A keep whose publish reaches JetStream, where no stream answers it (nats.ErrNoStreamResponse),
// stored nothing and was not refused for the role: the deployed stream does not capture the role's
// kept lane, as during a hub move's quiesce, no read of its subjects made for the request confirms
// that, so nothing refuses the publish, and the listener holds its NATS connection, so the publish
// goes through JetStream. It is answered the 503 with Retry-After: 1 that says the message bus did
// not answer, recorded bus_unavailable, never the not-sent text or the text of
// bus.ErrSubjectNotDeployed, since only such a read may say that no subject captures the lane, and
// with no maybe_stored code. It costs the sender nothing, the role's wake reported before the keep
// included, since neither send made a forward before its keep, so its line names no sender and its
// next message is not refused for its rate. The lane holds nothing, and no exception goes out on
// any exception lane. That holds for the role publish's keep (roleSend.noHolder) and for a
// role-marked send's (keepRoleSend). The publish is the real bus's (bus.Client.PublishStoredAck):
// the kept lane is narrowed behind the listener's back, and its client, which reads the deployed
// subjects on its own only every hour, still holds subjects that capture the lane
// (narrowKeptLaneUnread), so neither the question before the wake nor the keep's publish asks for
// a read.
func TestAKeepNoJetStreamAnswersDuringANarrowingNoFreshReadConfirmsAnswers503AndCostsNothing(t *testing.T) {
	t.Parallel()
	for _, path := range []struct {
		name string
		send func(t *testing.T, rig *senderLimitRig, sender, role string) limitedAnswer
	}{
		{"the role publish's keep", func(t *testing.T, rig *senderLimitRig, sender, role string) limitedAnswer {
			return rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, nil)
		}},
		{"a role-marked send's keep", func(t *testing.T, rig *senderLimitRig, sender, role string) limitedAnswer {
			const target = "ses_kept_unanswered_target"
			useDispatchPrincipal(rig.deps, notDeployedDispatchPrincipal)
			rig.live(t, target, nil)
			return markedSendFrom(t, rig, sender, target, role)
		}},
	} {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			const (
				sender = "ses_kept_unanswered_sender"
				role   = "kept-unanswered"
			)
			what := path.name + " that no JetStream answered"
			rig := newNotDeployedRigReading(t, time.Hour)
			// The delivery configuration's clock is held to the give-up too (heldToTheGiveUp), so the
			// keep's window (roleKeepPublishWindow) and its read of the role's holder
			// (roleHolderReadTimeout) end when the bus answers them.
			rig.deps.delivery.clock = heldToTheGiveUp(t)
			kept := rig.narrowKeptLaneUnread(t, role)
			exceptions := exceptionProbe(t, rig.harness.client)

			answer := path.send(t, rig.senderLimitRig, sender, role)
			if !rig.harness.client.DeployedStreamCaptures(kept) {
				t.Fatalf("UNKNOWN: the listener's client read the narrowed stream during the send (answer %d %s), so a read may have confirmed the narrowing", answer.status, answer.raw)
			}
			answer.requireStatus(t, what, http.StatusServiceUnavailable)
			if answer.retryAfter != "1" {
				t.Fatalf("%s: Retry-After %q, want 1", what, answer.retryAfter)
			}
			if !strings.HasPrefix(answer.Error, busUnansweredPrefix+": ") || !strings.Contains(answer.Error, natsgo.ErrNoStreamResponse.Error()) || strings.Contains(answer.Error, bus.ErrSubjectNotDeployed.Error()) {
				t.Fatalf("%s: error %q, want it to open with %q and hold %q, and not %q: no read confirmed that the stream does not capture %s",
					what, answer.Error, busUnansweredPrefix+": ", natsgo.ErrNoStreamResponse, bus.ErrSubjectNotDeployed, kept)
			}
			if strings.Contains(answer.raw, `"code"`) {
				t.Fatalf("%s: answer %s carries a code; a keep no JetStream answered stored nothing, so it is no maybe_stored answer", what, answer.raw)
			}
			answer.requireOutcome(t, what, outcomeBusUnavailable)
			answer.requireUnnamed(t, what)
			awaitWake(t, rig.wakes, wakeKindRole, role)
			assertNothingKept(t, rig.harness.client, role)
			noException(t, exceptions)
			rig.requireCount(t, sender, true)
		})
	}
}

// A publish to a team topic while a hub move's quiesce has narrowed the stream is the 503 with
// Retry-After: 1 that says the message was not sent and may be sent again later, not the 400 "no
// stream subject captures" that tells its sender to publish elsewhere, which no plugin sends again: a
// team topic is one this build stores. Nothing goes out, and the refused publish costs its sender
// nothing. A topic no stream captures, which this build does not store either, keeps its 400.
func TestAPublishWhileTheDeployedStreamLacksATeamTopicAnswers503AndStoresNothing(t *testing.T) {
	t.Parallel()
	const (
		topic  = "notifications.team.t"
		adhoc  = "notifications.lxspec.probe"
		sender = "ses_not_deployed_publisher"
	)
	rig := newNotDeployedRig(t)
	original := rig.narrow(t, topic)
	baseline := rig.subscribe(t)

	// Step 1: the refusal's answer, its one line, and nothing sent.
	requireNotDeployedAnswer(t, "a publish while the stream lacks the team topic", rig.publishFrom(t, sender, topic, nil), topic)
	rig.requireNothingSent(t, baseline)

	// Step 2, the control: a topic no stream captures and this build does not store keeps its 400.
	adhocAnswer := rig.publishFrom(t, sender, adhoc, nil)
	adhocAnswer.requireStatus(t, "a publish to a topic no stream captures", http.StatusBadRequest)
	if !strings.HasPrefix(adhocAnswer.Error, "no stream subject captures "+adhoc) {
		t.Fatalf("a publish to a topic no stream captures: error %q, want it to open with %q", adhocAnswer.Error, "no stream subject captures "+adhoc)
	}
	if adhocAnswer.retryAfter != "" {
		t.Fatalf("a publish to a topic no stream captures: Retry-After %q, want none", adhocAnswer.retryAfter)
	}

	// Step 3: the same publish, once the stream captures the topic again, is stored once, and the
	// refused one cost the sender nothing.
	rig.restore(t, original, topic)
	rig.publishFrom(t, sender, topic, nil).requireStatus(t, "the same publish after the restore", http.StatusOK)
	rig.requireStoredOnce(t, topic)
}

// A send to a role whose live holder's agent subject the deployed stream does not capture, as
// during a hub move's quiesce, is not the 503 that says the message was not sent. The publish
// route forwards a role message to its holder's agent subject (bus.Client.StartRequestStoredTo),
// a publish no capture check refuses before it is sent, so the stream acknowledges no forward,
// each forward is made again until the send's window (publishDeliveryWindow) ends, and the send is
// the 504 delivery_failed. That 504 costs its sender one, as every 504 does (roleSend.timedOut):
// the listener cannot say whether a forward stored the message, where the direct send's 503 above,
// which sent nothing, costs nothing. The stream stores nothing on the holder's agent subject, while
// it is narrowed or after the restore.
//
// It pins what the listener already does, which the hub move accepts: a change that refused the
// forward before it was sent, and answered the not-sent 503 that costs nothing, fails it at the
// status.
func TestARoleSendWhileTheDeployedStreamLacksItsHoldersAgentSubjectAnswers504AndCostsOne(t *testing.T) {
	t.Parallel()
	const (
		sender = "ses_not_deployed_role_sender"
		holder = "ses_not_deployed_role_holder"
		role   = "not-deployed-role"
		what   = "a role send while the stream lacks its holder's agent subject"
	)
	agent := contracts.LegacyAgentSubject(holder)
	rig := newNotDeployedRig(t)
	// The routes run on the real clock in this row, since the row measures the send's window
	// (publishDeliveryWindow, armed on the routes' clock) there: its verdict reads the wall clock.
	rig.deps.clock = clock.Real()
	claimRoleFor(t, rig.deps.registry, rig.deps.sessions, holder, role, nil)
	forwards := rig.interceptForwards(func(_ int, forward func() (func() (bus.StoredAck, error), error)) (func() (bus.StoredAck, error), error) {
		return forward()
	})
	original := rig.narrow(t, agent)
	baseline := rig.lastSeq(t)

	// Step 1: the 504 once the window has ended, after at least one forward, and its one line,
	// which names the sender because the send cost it one.
	started := time.Now()
	answer := rig.publishFrom(t, sender, contracts.RoleTopicPrefix+role, nil)
	elapsed := time.Since(started)
	answer.requireStatus(t, what, http.StatusGatewayTimeout)
	if elapsed < publishDeliveryWindow {
		t.Fatalf("%s: answered after %s, want the %s window to have ended first", what, elapsed, publishDeliveryWindow)
	}
	if answer.Reason != string(sendDeliveryFailed) || answer.Holder != holder {
		t.Fatalf("%s: body %s, want reason %s naming holder %s", what, answer.raw, sendDeliveryFailed, holder)
	}
	if *forwards == 0 {
		t.Fatalf("%s: the send made no forward, so its 504 says nothing of a forward the stream did not store", what)
	}
	answer.requireOutcome(t, what, outcomeDeliveryFailed)
	if answer.line["status"] != float64(http.StatusGatewayTimeout) {
		t.Fatalf("%s: the line's status is %v, want 504; line %v", what, answer.line["status"], answer.line)
	}
	answer.requireNamed(t, what, sender)

	// Step 2: the stream stored nothing, on the holder's agent subject or elsewhere.
	if got := rig.storedOn(t, agent); got != 0 {
		t.Fatalf("%s: the stream holds %d messages on %s, want none", what, got, agent)
	}
	if after := rig.lastSeq(t); after != baseline {
		t.Fatalf("%s: the stream's last sequence moved from %d to %d, want no message stored", what, baseline, after)
	}

	// Step 3: once the stream captures the subject again it still holds no late copy of the
	// forward, and the sender's next message is refused for its rate: the 504 cost it its one.
	rig.restore(t, original, agent)
	if got := rig.storedOn(t, agent); got != 0 {
		t.Fatalf("after the restore the stream holds %d messages on %s, want none", got, agent)
	}
	rig.requireCount(t, sender, false)
}

// A publish to a topic this build stores is refused as one the deployed stream does not capture
// (bus.ErrSubjectNotDeployed) only on a read of the stream's subjects made for it, never on the
// subjects the listener's client last read: during a roll the newer build's start gives the stream
// back a subject a narrowing took, and a refusal from a list up to a minute old rejects a message
// the stream stores. The client here holds a narrowed list, read by a judgement of an ad-hoc topic
// (bus.SubjectsAsk.Uncaptured), and reads the subjects on its own only every hour; the stream is
// then restored behind its back. The publish reads the subjects again
// (bus.Client.PublishAckOn), finds the topic captured, and is stored once and answered 200.
func TestAPublishTheHeldSubjectsWouldRefuseIsStoredOnceAFreshReadCapturesItsTopic(t *testing.T) {
	t.Parallel()
	const (
		topic  = "notifications.team.fresh"
		adhoc  = "notifications.lxspec.fresh-read"
		sender = "ses_fresh_read_publisher"
	)
	rig := newNotDeployedRigReading(t, time.Hour)
	client := rig.harness.client
	original := bustest.NarrowStream(t, rig.js, nil)
	if !client.AskDeployedSubjects().Uncaptured(t.Context(), adhoc) {
		t.Fatalf("UNKNOWN: the read made for %s found it captured; the client must hold the narrowed list", adhoc)
	}
	if client.DeployedStreamCaptures(topic) {
		t.Fatalf("UNKNOWN: the client's list captures %s after the read of the narrowed stream", topic)
	}
	bustest.RestoreStream(t, rig.js, original)
	if client.DeployedStreamCaptures(topic) {
		t.Fatalf("UNKNOWN: the client read the restored stream before the publish, so the publish judges nothing stale")
	}

	rig.publishFrom(t, sender, topic, nil).requireStatus(t, "a publish the client's held list does not capture", http.StatusOK)
	rig.requireStoredOnce(t, topic)
}
