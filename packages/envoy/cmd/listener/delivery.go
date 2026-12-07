package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dedupe"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/roles"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
)

// roleForwardDedupePrefix marks an envelope already sent from the role arbiter, or the publish
// route, to its selected agent subject (contracts.RoleForwardDedupePrefix). A role lane that takes
// one again (an operator re-publishing a received frame) does not re-enter the arbiter with it,
// and a session's dedupe reads it as a forward. The durable acknowledges the stored forward copy
// by its subject (listenerDeliveryHandler): every holder has the forward another way.
const roleForwardDedupePrefix = contracts.RoleForwardDedupePrefix

// roleForwardTimeout bounds one role forward's wait for the stream's acknowledgement that it
// stored the forward, which is the whole of its outcome: no holder answers a receipt
// (startRoleForward).
const roleForwardTimeout = 2 * time.Second

// roleForwardBound is the wait a kept lane's forward gives the stream's acknowledgement
// (bus.Client.StartRequestStoredTo, through listenerDeliveryHandlerConfig's forwardRole), and a
// role lane's unless a test build set laneForwardTimeoutBuild (listenerLaneForwardTimeout):
// roleForwardTimeout, or storeRequestWait in a test build that set storeRequestWaitBuild
// (storeRequestWaitOr), the wait that build gives each answer of the server, so a listener process
// a row starts does not end a forward the row needs answered at 2 s of a loaded machine. The
// publish route's forward waits the client's request wait instead (forwardWindow), which a test's
// own client sets too.
func roleForwardBound() time.Duration {
	return storeRequestWaitOr(roleForwardTimeout)
}

// laneForwardTimeoutBuild is a test build's window of a role lane forward, as time.ParseDuration
// reads it, which TestListenerSIGTERMIsAnOrderedShutdown sets with -ldflags
// "-X main.laneForwardTimeoutBuild=1000h" (heldWindowsListenerBinary), so the forward that test
// holds across the signal, and the role lane drain's wait for it, end when the test releases it
// and not 2 s into a step the test holds, however slowly a loaded machine runs the listener; no
// verdict reads the value. It is empty in every other build, and a build that set it to no
// positive duration stops at the start.
var laneForwardTimeoutBuild string

// listenerLaneForwardTimeout is the window of a role lane forward this binary runs with:
// laneForwardTimeoutBuild in a test build that set it, and otherwise roleForwardBound, which is
// roleForwardTimeout in every deployed build. It is the wait of the forward the role lane's
// forwarder starts (roleForwarder.publish), the wait the late-forward judgement of that forward
// names (lateForwardFailure) and the drain's wait for the forwards the lane handed over
// (roleLane.drain); a kept lane's forward takes roleForwardBound.
var listenerLaneForwardTimeout = listenerBuildDuration("laneForwardTimeoutBuild", laneForwardTimeoutBuild, roleForwardBound())

// exceptionPublishFailedLine is the line a delivery logs at ERROR when its delivery exception could
// not be published. The deployed publish-failure metric filter, which the deployment repository's
// listener infrastructure defines, matches it exactly, so every site that logs it uses this constant.
const exceptionPublishFailedLine = "listener exception publish failed"

func shouldNAKFanoutDelivery(sessionLive bool, err error) bool {
	return err != nil && sessionLive
}

type listenerDeliveryHandlerConfig struct {
	client *bus.Client
	// edge is the edge listener's own grant (edgeGrant, edge_nats.go), nil on every other
	// listener. The grant publishes no kept role lane (natsgrant.Edge), so an edge listener keeps
	// no role message for a role's next holder and hands no kept lane over (keepForNextHolder,
	// drainKeptRole, startKeptRoleSweep): the shared listeners' sweeps hand every lane over, a
	// role held at the edge among them. It publishes a delivery exception only on a lane the
	// grant holds (edgeGrant.publishesException). It publishes no agent or followed-topic wake
	// report, since the grant may not publish the wake topic (reportNoRecordWake, reportFollowedWakes).
	edge *edgeGrant
	// forwardRole publishes a role-lane envelope to the holder's agent subject under msgID, its
	// Nats-Msg-Id when not empty, and returns the wait for its outcome; main.go wires
	// startRoleForward(client, clock.Real()). The forward counts as delivered once the stream acknowledges
	// storing it, which is what its wait returns the acknowledgement for: the sequence of the copy
	// the stream holds under msgID, and Duplicate where an earlier forward stored it. The wait's
	// error wraps errEarlierAttemptInProcess (earlierAttemptInProcess) when the stream refused a
	// send of the forward as still in process under an earlier forward under msgID and timeout
	// ended, or a later send failed, before an answer named that forward's copy: a forward under
	// msgID reached the stream and may yet be stored, whether or not the error also wraps
	// bus.ErrForwardNotStored. Otherwise the wait's bus.ErrForwardNotStored means the stream did
	// not acknowledge storing it inside timeout, and any other error, returned by the publish (a
	// raw nats.ErrTimeout from its flush included) or by the wait, means the forward is not known
	// to have left this process.
	forwardRole func(subject string, item contracts.Envelope, msgID string, timeout time.Duration) (wait func() (bus.StoredAck, error), err error)
	// roleForwards runs the role lane's forwards off its handler (roleForwarder); every delivery
	// path hands its forwards to it, so it is always set: wireRoleForwarder builds it from the
	// configuration it reports through, once that configuration is otherwise built, and main.go
	// and every test alike wire it there.
	roleForwards *roleForwarder
	registry     *store.Registry
	sessions     *session.SessionRegistry
	// followedWakes is shared by this listener's handlers, including a durable rebind.
	followedWakes *followedWakeMemo
	// known is the known-session store a handover pass reads both sessions' last registrations
	// from (handoverStands), the store listenerDeps.known is; nil on a listener with no store,
	// whose handover passes copy nothing and end at their first judge, as on a store whose bucket
	// is not open, and in a test config that runs no handover record.
	known             *session.KnownSessions
	machineID         string
	dedupeCache       *dedupe.Cache
	attemptCache      *dedupe.Cache
	logger            *logging.Logger
	messagesReceived  *metrics.Counter
	messagesDelivered *metrics.Counter
	messagesNAKed     *metrics.Counter
	// fanoutUnresponsiveSkips counts the topic fan-outs this listener skipped because the session
	// that registered the interest is past the live window (fanoutDelivery): the message is stored
	// for that session all the same. It is not a failed delivery: the count says how much of a
	// box's traffic is going to sessions that have stalled, every message of it kept for the
	// session to read when it answers again.
	fanoutUnresponsiveSkips *metrics.Counter
	deliveryDuration        *metrics.Histogram
	// roleKeptExpired counts the kept role copies a walk dropped at the end of their hour
	// (envoy_role_kept_expired_total, keptRoleDroppedReport), whether or not a session held the
	// role, under two labels: kept_by, listener or dispatch_outbox for a copy Dispatch's outbox
	// kept (bus.KeptCopyOutbox), and stale, true for a copy no walk had claimed whose hour ended more
	// than an hour before the walk that dropped it (roleKeepStaleAge). A listener copy dropped
	// with stale false is one whose sender is sent a dead letter when its publish named one, or
	// Dispatch an expiry notice for a copy of its delivery of a post (bus.KeptCopyDispatchDelivery), so
	// a reading that climbs says messages kept for roles go unread by any holder in their hour.
	roleKeptExpired *metrics.Counter
	// roleKeptExpiredUnaccounted counts the kept role copies a walk ended telling no one
	// (envoy_role_kept_expired_unaccounted_total): a copy the listener kept whose publish named no
	// source session (bus.KeptCopyUnanswered), owed no dead letter or expiry notice. The walk
	// logs at ERROR when the copy ends at its hour, on a delivery-mode refusal, or at a
	// terminal key conflict. An hour-end drop also increments roleKeptExpired.
	roleKeptExpiredUnaccounted *metrics.Counter
	// roleDeadLetters counts the dead letters a walk sent the sender of a kept copy it dropped
	// (envoy_role_dead_letters_total, endKeptCopyWithDeadLetter), under the label result: stored
	// for one the stream took, refused for one it refused for good, which is not sent again.
	roleDeadLetters *metrics.Counter
	// roleKeptExpiryNotices counts the expiry notices a walk sent Dispatch for a copy Dispatch
	// answers for that it dropped (envoy_role_kept_expiry_notices_total,
	// endKeptCopyWithExpiryNotice): a copy Dispatch's outbox kept and a copy of Dispatch's delivery
	// of a post, each at the end of its hour or when the role's live holder does not take its
	// delivery mode. It counts under the label result: stored for one the stream
	// took, refused for one it refused for good, which is not sent again.
	roleKeptExpiryNotices *metrics.Counter
	// roleKeptUndecodable counts the kept copies a walk ended because no read can decode them
	// (envoy_role_kept_undecodable_total, judgeKeptRoleCopy).
	roleKeptUndecodable *metrics.Counter
	// roleKeptSweepWalked counts the kept copies the kept-role sweep's walks read
	// (envoy_role_kept_sweep_walked_total, walkKeptCopies), one stream read each. Each walk reads
	// from where the last completed pass left off through the newest kept copy at walk start.
	// A large increase each pass means the walk starts far behind the newest kept copy.
	roleKeptSweepWalked *metrics.Counter
	// roleKeptSweepHoldAge is the age, in seconds, of the kept copy the sweep's next walk starts at
	// because a lane the sweep cannot say is finished holds it there
	// (envoy_role_kept_sweep_hold_age_seconds, keptRoleSweep.advance), 0 when no copy holds the walk;
	// a pass sets it once it has completed. A copy waiting inside its hour holds it for up to that
	// hour and one interval, so a reading past two hours is a lane no handover ends.
	roleKeptSweepHoldAge *metrics.Gauge
	// takeoverFaults holds the takeover copy's test seams (takeoverFaultSet), shared by every copy
	// of this configuration - its routes, relays and sweep - and nil in main.go, which forces no
	// fault.
	takeoverFaults *takeoverFaultHooks
	// consumerGrant answers whether this listener's NATS user holds the session consumers' calls,
	// which decides whether it runs takeover passes (passRecords). It is required, but it is refused
	// only when first asked, not when a handler is built: a configuration without it panics at its
	// first claim handover or sweep pass (holdsConsumerGrant). main.go makes it inside this
	// configuration's literal and sets its answer to its session delivery's holdsConsumerGrant once
	// that is open, so every copy of the configuration reads that one answer. A test rig sets an
	// answer of its own, and may set it again over an earlier one.
	consumerGrant *consumerGrantAnswer
	// keepPublish is the stored publish a keep (keepRoleMessage) and a takeover's copy
	// (keepTakenRoleFrame) make onto a role's kept lane: main.go sets it to
	// client.PublishStoredAck, and so does every test that builds a config, while a test that
	// answers that publish itself replaces it on its copy.
	keepPublish keptRolePublish
	// publishDeadLetter stores a dead letter, item, on subject - the agent subject of the session
	// whose kept copy a walk dropped - under the Nats-Msg-Id msgID, and returns the stream's
	// refusal or failure; a duplicate the stream drops is no error (endKeptCopyWithDeadLetter).
	// main.go sets it to client.PublishStoredAs, and so does every test that builds a config,
	// while a test that must fail a dead letter's publish alone, with the cursor's writes going
	// through, replaces it on its copy.
	publishDeadLetter func(ctx context.Context, subject string, item contracts.Envelope, msgID string) error
	// publishExpiryNotice stores notice, the expiry notice of a copy Dispatch answers for that a
	// walk dropped (an outbox copy, or a copy of Dispatch's delivery of a post), on its role's
	// expiry subject under the copy's own message id, and returns the stream's refusal or
	// failure; a duplicate the stream drops is no error (endKeptCopyWithExpiryNotice). main.go
	// sets it to client.PublishKeptCopyExpiry, and so does every test that builds a config, while
	// a test that stops a walk at the notice - before it, or after it and before the confirm -
	// replaces it on its copy.
	publishExpiryNotice func(ctx context.Context, notice bus.KeptCopyExpiry) error
	// unplaceableRetryWindow is the one wait a message on the agent subject of a session with no
	// record takes before this listener decides it (noRecordAgentDelivery,
	// decideNoRecordAgentMessage): hands it to a stopped Legion agent's daemon, or reports the
	// session's wake. It is also the wait a message takes before it comes back after a read of the
	// record that did not answer, or after a wake report the stream did not store. main.go reads it
	// from ENVOY_UNPLACEABLE_RETRY_WINDOW, defaulting to defaultUnplaceableRetryWindow. A window at
	// or below zero - what a caller that does not set this field asks for - is no wait: the message
	// is decided at the first delivery (agentWait).
	unplaceableRetryWindow time.Duration
	// deferredUnplaceable is the set of agent messages this listener holds back for that wait
	// right now, the budget unplaceableDeferralCap bounds. It is required: main.go makes one and
	// sets it once, in its deliveryConfig, so every handler built from that config - the role
	// lane's core handler, the durable's, and the one the self-health rebind builds after a NATS
	// flap - draws on the one budget. listenerDeliveryHandler refuses a config without one rather
	// than drawing a private set, since a set per handler is a second budget beside the first on
	// the very rebind the set must survive. A test that builds a config sets its own.
	deferredUnplaceable *unplaceableDeferrals
	// roleKeepDrains holds one guard per role, so two drains of one role inside this listener do
	// not walk that role's kept lane together and read the same copy twice (drainKeptRole).
	// Across listeners the guard is the kept lane's cursor: each drain claims a copy by advancing
	// the cursor under a compare-and-swap before it forwards it, and the loser of that claim stops
	// (bus.ErrCursorMoved, roleKeepLaneCursor.write). It is required, as deferredUnplaceable is:
	// main.go makes one and sets it once, so every handler and every route built from that config
	// guards one set of roles. A test that builds a config sets its own.
	roleKeepDrains *roleKeepGuards
	// handoff hands an agent-subject message with no session record to the stopped Legion agent's
	// daemon in place of its wake (decideNoRecordAgentMessage); nil hands nothing off.
	handoff *legionHandoff
	// handoffGiveUpWindow bounds one hand-off that decision makes (offerAgentDeliveryToLegion):
	// its registry reads and its publish, retries of an id still in process included. A test that
	// runs a give-up out to its window shortens it on its copy; at or below zero it is
	// legionHandoffGiveUpWindow (handoffWindow), the bound main.go and the tests' delivery harness
	// (newListenerDeliveryHarnessOn) set.
	handoffGiveUpWindow time.Duration
	// handoffGiveUpClock sets the clock for that window. Nil uses the real clock.
	handoffGiveUpClock clock.Timeouts
	// now is the listener's clock, which a kept copy's age and the end of its hour are measured
	// by, against the time the stream stored the copy: the keep's answer (storeKeptRoleCopy), the
	// handovers the claim route, the keep, a registration that makes a holder live again,
	// the session relay (sessionRelays.takeOverFrame) and a takeover pass (runTakeoverPass)
	// start (runKeptRoleDrain, and runTakenRoleDrain for a claim that lands) and the sweep's
	// (sweepKeptRoleLanes), and the sweep's repeated wake report, which it dates and names the
	// interval of (raiseKeptRoleWake). It is required: main.go sets it to time.Now, and so does
	// every test whose config reaches a read of it; a config a test builds only for a call that
	// takes its clock as an argument (judgeKeptRoleCopy) or reads none (handOverDirectFrame) leaves
	// it unset. A test that must cross a copy's hour moves this clock, or hands a clock of its own
	// to the call it makes (drainKeptRole, handOverKeptRole, walkKeptRole, judgeKeptRoleCopy),
	// rather than waiting the hour out, since the store time is the stream's own and no caller
	// chooses it.
	now func() time.Time
	// clock is what the delivery paths' own bounds and pauses are measured on: the role
	// holder's read bounds (listenerClaimReadTimeout for a claim read, roleHolderReadTimeout for
	// a session read) of each claim and session read the role lane, the kept lane and the
	// takeover passes make, the agent delivery's session read (deliverySessionReadTimeout), the
	// one attempt (wakeReportAttemptBound) of the agent delivery's wake report (storeAgentWake,
	// reportNoRecordWake) and of the sweep's repeated role wake report (publishSweptRoleWake,
	// raiseKeptRoleWake), the pauses a kept-lane handover waits between its walks
	// (roleKeepDrainBackoff, bus.KeptRoleClaimWindow), the pause before a publish is made again
	// under a message id the stream refused as still in process (inProcessPause,
	// publishPastInProcess) for the keep's publish (storeKeptRoleCopy), a handover's copy to the
	// successor (handOverDirectFrame) and a takeover's copy and withdrawal mark
	// (keepTakenRoleFrame, withdrawLateForward), the window of a keep and of the session relay's
	// copy of a frame (roleKeepPublishWindow: keepRoleMessage, relayCopyFrame), and the kept-role
	// sweep's loop, which reads the time and waits for each pass on it (startKeptRoleSweep,
	// startSweep). It is nil in main.go
	// and in every test that does not drive time, and clk reads it as clock.Real then. A test
	// that asserts one of those bounds or pauses sets a clocktest.Fake here before it wires the
	// role forwarder (wireRoleForwarder copies the configuration), waits for the deadline armed
	// on it (clocktest.Fake.AwaitArmedAt) and moves the fake past it, rather than waiting it out
	// on the machine's clock. Every other bound, pause and loop on this list then waits on that
	// fake too, and ends only where the test moves it. A copy's age is measured on now, not on
	// this clock. The one attempt (wakeReportAttempt) of the agent delivery's wake report
	// (storeAgentWake) runs on it too.
	clock clock.Clock
	// keptScanMax is how many copies one walk of a role's kept lane reads (walkKeptRole), one
	// takeover pass reads from the previous holder's agent subject (runTakeoverPass), and the
	// sweep's read for a copy that wakes a role reads (raiseKeptRoleWake). At or below zero it
	// is roleKeepScanMax (keptScanBound), which main.go and every configuration that does not
	// set it hold. A test that must walk past the bound sets a few here rather than storing
	// hundreds of copies.
	keptScanMax int
	// keptDrainMax is how many kept copies one walk forwards (walkKeptRole). At or below zero it
	// is roleKeepDrainMax (keptDrainBound). A test that must hand over a lane longer than one
	// walk sets a few here.
	keptDrainMax int
}

// clk is the clock cfg's own bounds and pauses are measured on: the one a test set, and
// clock.Real for a configuration built without one, which main.go's and every test's that does
// not drive time is.
func (cfg listenerDeliveryHandlerConfig) clk() clock.Clock {
	if cfg.clock == nil {
		return clock.Real()
	}
	return cfg.clock
}

// keptScanBound is how many copies one read of a kept lane or a takeover pass reads under cfg:
// keptScanMax where a test set one, and roleKeepScanMax otherwise.
func (cfg listenerDeliveryHandlerConfig) keptScanBound() int {
	if cfg.keptScanMax > 0 {
		return cfg.keptScanMax
	}
	return roleKeepScanMax
}

// keptDrainBound is how many kept copies one walk forwards under cfg: keptDrainMax where a test
// set one, and roleKeepDrainMax otherwise.
func (cfg listenerDeliveryHandlerConfig) keptDrainBound() int {
	if cfg.keptDrainMax > 0 {
		return cfg.keptDrainMax
	}
	return roleKeepDrainMax
}

// wireRoleForwarder builds the role forwarder every delivery path hands its forwards to and
// returns cfg carrying it. The forwarder keeps the configuration it is built from by value, so a
// caller wires it last, once every seam of cfg is set: a seam set after this is one the forwarder
// does not have. It has no loop to stop; the role lane's drain waits for the forwards it holds
// (roleLane.drain).
func wireRoleForwarder(cfg listenerDeliveryHandlerConfig) listenerDeliveryHandlerConfig {
	cfg.roleForwards = newRoleForwarder(cfg)
	return cfg
}

// holdsConsumerGrant is cfg.consumerGrant's answer (passRecords). A configuration without one is
// refused, since no answer a listener makes up for itself is the one main.go wires.
func (cfg listenerDeliveryHandlerConfig) holdsConsumerGrant(ctx context.Context) bool {
	if cfg.consumerGrant == nil {
		panic("listener configuration without its consumer-grant answer (consumerGrant)")
	}
	return cfg.consumerGrant.holds(ctx)
}

// consumerGrantAnswer is where every copy of a listener's configuration reads whether its NATS
// user holds the session consumers' calls (listenerDeliveryHandlerConfig.consumerGrant). main.go
// makes it inside the configuration's literal, which its role forwarder copies at once, and sets
// the answer once the session delivery it reads from is open, before /v1 opens and before the
// sweep starts, which are the two callers (passRecords). A later set replaces the answer for every
// copy; a test rig uses that to put its own session delivery's answer over the harness's.
type consumerGrantAnswer struct {
	answer atomic.Pointer[func(context.Context) bool]
}

// set makes holds the answer.
func (a *consumerGrantAnswer) set(holds func(context.Context) bool) { a.answer.Store(&holds) }

// holds is the answer. One asked before any is set is refused: a listener that answered no would
// run no takeover pass anywhere and say nothing, and one that answered yes would run passes its
// user may be refused, so a lost set in main.go fails at the first claim or sweep that asks.
func (a *consumerGrantAnswer) holds(ctx context.Context) bool {
	holds := a.answer.Load()
	if holds == nil {
		panic("listener consumer-grant answer asked before main.go set it (consumerGrantAnswer.set)")
	}
	return (*holds)(ctx)
}

type deliveryMode uint8

const (
	coreDelivery deliveryMode = iota
	durableDelivery
)

// durableRetryDelay is how long the server waits to deliver again a durable message whose
// delivery asked for a retry: a topic fan-out to a live session that failed (fanoutDelivery). A
// message on an agent subject never asks for it; it waits agentWait at most.
const durableRetryDelay = 30 * time.Second

type deliveryMessage struct {
	data []byte
	mode deliveryMode
	// msg is the NATS message: set for durableDelivery, which acknowledges it and reads its
	// subject.
	msg *nats.Msg
	// metadata is a durable message's JetStream metadata, read once by its handler: its stream
	// sequence, which says which session consumers hold it (storedSeq) and keys the slot that a
	// message held back for the agent wait takes, and its delivery count, which says whether that
	// wait is spent and whether this is the stream's last delivery. It is nil for a core message,
	// and for a durable one whose metadata will not parse: such a message has nothing that bounds
	// a wait, so an agent message reports its wake at once (noRecordAgentDelivery), and it is in
	// no consumer's window as far as this listener can tell (storedSeq 0).
	metadata *nats.MsgMetadata
}

// storedSeq is the stream sequence of a durable message, which decides whether a session's
// consumer holds it (session.SessionEntry.ConsumerHoldsStored): 0 for a core message, and for a
// durable one whose metadata will not parse, so such a message is delivered rather than left to a
// consumer that may not hold it.
func (message deliveryMessage) storedSeq() uint64 {
	if message.metadata == nil {
		return 0
	}
	return message.metadata.Sequence.Stream
}

// finalize makes core delivery's loss-on-failure semantics explicit: only a
// durable JetStream message receives an acknowledgement or retry request. A role-lane message is
// core NATS, sent once to whoever was subscribed, so nothing acknowledges or retries it.
// A retry takes the standard delay; a path that needs its own asks for it through finalizeAfter.
func (message deliveryMessage) finalize(retry bool) {
	if message.mode != durableDelivery {
		return
	}
	if retry {
		_ = message.msg.NakWithDelay(durableRetryDelay)
		return
	}
	_ = message.msg.Ack()
}

// finalizeAfter asks the stream to redeliver this message after delay, for a path whose own
// bound sets the pace of its retries rather than finalize's standard one. Like finalize, it
// does nothing to a core message: nothing redelivers one, so there is no request to make.
func (message deliveryMessage) finalizeAfter(delay time.Duration) {
	if message.mode != durableDelivery {
		return
	}
	_ = message.msg.NakWithDelay(delay)
}

// jetStreamDeliveryHandler is the durable's handler. It reads the message's JetStream metadata
// once, for the paths that bound themselves by its delivery count and for the stream sequence that
// says which session consumers hold it. A message no session needs from the durable
// (durableNeedsDelivery) is acknowledged before it is decoded, each session that takes it another
// way counted as a skipped delivery, as the delivery paths count it.
//
// Right after the metadata is read, every delivery gives back the slot its message took when this
// listener held it back for the agent wait, before any path decides the message or takes a slot:
// the delivery itself is what freed the slot, not what this delivery decides to do with the
// message. So a session that registered during the wait, whose message is acknowledged here, does
// not leave its slot taken until it expires. The release is keyed on the message, so a delivery
// this listener never held back - a first one, or a redelivery an expired AckWait produced -
// gives nothing back.
func jetStreamDeliveryHandler(cfg listenerDeliveryHandlerConfig) nats.MsgHandler {
	handler := listenerDeliveryHandler(cfg)
	return func(msg *nats.Msg) {
		// A hand-off (notifications.legion.<project>.agents.<session>) is the Legion daemon's to
		// read, and holds no envelope, so every listener's durable acknowledges it unread.
		if isLegionHandoffSubject(msg.Subject) {
			_ = msg.Ack()
			return
		}
		message := deliveryMessage{data: msg.Data, mode: durableDelivery, msg: msg}
		if metadata, err := msg.Metadata(); err == nil {
			message.metadata = metadata
			cfg.deferredUnplaceable.release(metadata.Sequence.Stream)
		}
		needed, skipped := durableNeedsDelivery(cfg, msg.Subject, message.storedSeq())
		if !needed {
			for range skipped {
				cfg.messagesDelivered.Inc([2]string{"delivery_status", "skipped"})
			}
			_ = msg.Ack()
			return
		}
		handler(message)
	}
}

func coreNATSDeliveryHandler(cfg listenerDeliveryHandlerConfig) nats.MsgHandler {
	handler := listenerDeliveryHandler(cfg)
	return func(msg *nats.Msg) {
		handler(deliveryMessage{data: msg.Data, mode: coreDelivery})
	}
}

type deliveryExceptionPayload struct {
	OriginalTopic    string `json:"original_topic"`
	EventID          string `json:"event_id"`
	Reason           string `json:"reason"`
	RecipientSession string `json:"recipient_session,omitempty"`
	PayloadSummary   string `json:"payload_summary"`
	Payload          string `json:"payload"`
	DedupeKey        string `json:"dedupe_key"`
	Source           string `json:"source"`
	SourceSession    string `json:"source_session"`
}

func isControlTopic(topic string) bool {
	return strings.HasPrefix(topic, contracts.RoleTopicPrefix)
}

func isExceptionsTopic(topic string) bool {
	return strings.HasPrefix(topic, bus.ExceptionTopicPrefix)
}

// deliveryExceptionEnvelope builds one exception envelope keyed to the original topic
// (ExceptionTopicPrefix+item.Topic). It is the one place the shape the Legion daemon's consumer
// decodes (packages/daemon/internal/daemon/notice_exceptions.go, roleLaneException) is written, so
// the delivery path (publishDeliveryException) and the publish route's unheld-role refusal
// (publishRefusalException, role_lane_refusal.go) cannot drift apart.
//
// Each exception is an event of its own: a new event id (id.New), and the dedupe key
// envoy.exception.<that id>. So no exception is named after the message it reports. Its
// SourceEventID, and its payload's event_id and dedupe_key, name that message.
//
// The exception carries the original machine payload, so a large original would make an envelope
// past the server's max payload, which NATS refuses whole (bus.ErrTooLarge). The delivery path has
// always carried it and keeps doing so; a caller that must not fail that way passes a bound, and a
// payload past it is left out rather than carried (payload_summary still names the message).
// bound 0 carries the payload whatever its size.
func deliveryExceptionEnvelope(item contracts.Envelope, reason, recipientSession string, bound int) (contracts.Envelope, error) {
	carried := item.Payload
	if bound > 0 && len(carried) > bound {
		carried = ""
	}
	payload, err := json.Marshal(deliveryExceptionPayload{
		OriginalTopic:    item.Topic,
		EventID:          item.EventID,
		Reason:           reason,
		RecipientSession: recipientSession,
		PayloadSummary:   item.PayloadSummary,
		Payload:          carried,
		DedupeKey:        item.DedupeKey,
		Source:           item.Source,
		SourceSession:    item.SourceSession,
	})
	if err != nil {
		return contracts.Envelope{}, fmt.Errorf("marshal delivery exception: %w", err)
	}
	exceptionID := id.New()
	exception := contracts.Envelope{
		EventID:        exceptionID,
		Source:         "envoy",
		SourceEventID:  item.EventID,
		Topic:          bus.ExceptionTopicPrefix + item.Topic,
		DedupeKey:      "envoy.exception." + exceptionID,
		IssuedAt:       contracts.NowMillis(),
		PayloadSummary: "delivery exception: " + reason,
		Payload:        string(payload),
		TraceID:        id.New(),
	}
	if err := exception.Validate(); err != nil {
		return contracts.Envelope{}, fmt.Errorf("validate delivery exception: %w", err)
	}
	return exception, nil
}

// publishDeliveryException publishes item's delivery exception for reason, on the transport its
// own lane takes (bus.Client.Publish, bus.Client.UsesCoreTransport): the stream stores the lane
// of a team topic, and a role lane's exception keeps core NATS, since no stream subject captures
// it. Every fanout refusal took core NATS until team topics were stored, which keeps nothing: the
// report of a team message reached only a reader subscribed at that moment, where the stream's
// copy reaches a session's consumer whenever that session comes back. No message on an agent
// subject raises one: the session's own consumer delivers it (agentSubjectDelivery).
//
// It runs inside a delivery handler, which has no request deadline of its own, so it keeps the
// publish's own bound and carries the original payload whatever its size.
func publishDeliveryException(client *bus.Client, item contracts.Envelope, reason, recipientSession string) error {
	exception, err := deliveryExceptionEnvelope(item, reason, recipientSession, 0)
	if err != nil {
		return err
	}
	if err := client.Publish(exception); err != nil {
		return fmt.Errorf("publish delivery exception: %w", err)
	}
	return nil
}

// deliveryOutcome bundles one delivery attempt's bookkeeping: the metrics
// label to record, the log line to emit, whether to publish a delivery
// exception (and how an exception-publish failure should be treated), and
// which cache entries to update. Each branch of the three delivery paths
// below produces one of these; applyDeliveryOutcome performs the mechanical
// side effects so they happen in exactly one place.
type deliveryOutcome struct {
	// sessionID keys the attempt/dedupe cache updates below; "" when this
	// outcome has none (e.g. a role that was never assigned a holder).
	sessionID string
	// metricStatus is the messagesDelivered "delivery_status" label; ""
	// skips the increment entirely.
	metricStatus string
	// duration, when non-nil, is observed against cfg.deliveryDuration under
	// metricStatus (only the direct-agent and fanout paths time attempts).
	duration *metrics.Timer
	// log renders this outcome's operator-facing line; nil emits nothing.
	log func(logger *logging.Logger)

	// exceptionReason, when non-empty, publishes a delivery exception via
	// publishDeliveryException for control topics. fanoutRefusal publishes one for this terminal
	// fanout outcome on any topic, each on the transport its own lane takes. An edge listener
	// withholds one whose lane its grant does not publish (edgeGrant.publishesException), and the
	// outcome is otherwise applied as it would be had the exception gone out.
	exceptionReason string
	fanoutRefusal   bool
	// exceptionFailureClearsAttempt: an exception-publish failure clears the
	// attempt-cache entry, independent of (and possibly in addition to)
	// clearAttempt below.
	exceptionFailureClearsAttempt bool

	// recordAttempt records the attempt-cache entry, before the exception below so that a failure
	// to publish it can clear the record again (exceptionFailureClearsAttempt).
	recordAttempt bool
	// clearAttempt unconditionally rolls back the attempt-cache record.
	clearAttempt bool
	// recordDedupe marks the dedupe-cache entry as sent.
	recordDedupe bool
	// retry is whether this outcome asks for the attempt to be retried
	// (NAKed).
	retry bool
}

// applyDeliveryOutcome performs the bookkeeping every delivery attempt
// shares — metrics, duration, logging, exception publication, and
// attempt/dedupe cache updates — and reports whether the attempt should be
// retried (NAKed).
func applyDeliveryOutcome(cfg listenerDeliveryHandlerConfig, item contracts.Envelope, outcome deliveryOutcome) bool {
	if outcome.recordAttempt {
		cfg.attemptCache.Record(item.DedupeKey, outcome.sessionID)
	}
	if outcome.metricStatus != "" {
		cfg.messagesDelivered.Inc([2]string{"delivery_status", outcome.metricStatus})
		if outcome.duration != nil {
			outcome.duration.ObserveDuration(cfg.deliveryDuration, [2]string{"delivery_status", outcome.metricStatus})
		}
	}
	if outcome.log != nil {
		outcome.log(cfg.logger)
	}
	if outcome.exceptionReason != "" && !isExceptionsTopic(item.Topic) && (isControlTopic(item.Topic) || outcome.fanoutRefusal) {
		if !cfg.edge.publishesException(item) {
			cfg.edge.withhold(cfg.logger, item, outcome.exceptionReason)
		} else if err := publishDeliveryException(cfg.client, item, outcome.exceptionReason, outcome.sessionID); err != nil {
			cfg.logger.Error(exceptionPublishFailedLine, slog.String("error", err.Error()), slog.String("topic", item.Topic))
			if outcome.exceptionFailureClearsAttempt {
				cfg.attemptCache.Clear(item.DedupeKey, outcome.sessionID)
			}
		}
	}
	if outcome.clearAttempt {
		cfg.attemptCache.Clear(item.DedupeKey, outcome.sessionID)
	}
	if outcome.recordDedupe {
		cfg.dedupeCache.Record(item.DedupeKey, outcome.sessionID)
	}
	return outcome.retry
}

// listenerDeliveryHandler decodes and validates the envelope (decodeStoredEnvelope, the rules the
// relay of a session's consumer reads a stored message under too), then routes it to exactly one
// of the three delivery paths based on its topic: a role lane (arbitrated to whichever session
// currently holds the role), a direct agent subject, or the general interest fanout.
//
// cfg arrives by value, so every handler built from one config shares the set of agent messages
// held back for the agent wait, the guards one role's drains take, and the memo of the
// followed-topic wakes the stream stored (followedWakeMemo), only because each field is a
// pointer; a config without any of them is a programming error, refused here at construction
// rather than at the first wait, the first drain or the first followed-topic wake.
func listenerDeliveryHandler(cfg listenerDeliveryHandlerConfig) func(deliveryMessage) {
	if cfg.deferredUnplaceable == nil {
		panic("listener delivery handler built without its deferral set (deferredUnplaceable)")
	}
	if cfg.roleKeepDrains == nil {
		panic("listener delivery handler built without its kept-lane drain guards (roleKeepDrains)")
	}
	if cfg.followedWakes == nil {
		panic("listener delivery handler built without its followed-topic wake memo (followedWakes)")
	}
	return func(message deliveryMessage) {
		var item contracts.Envelope
		if err := decodeStoredEnvelope(message.data, &item); err != nil {
			cfg.logger.Error("listener decode failed", slog.String("error", err.Error()))
			message.finalize(false)
			return
		}
		// The stream captures every agent subject, so it also stores each forward a sender made to
		// a session's agent subject while keeping the envelope's own topic: a role message the
		// lane or the publish route forwarded to its holder. The stored copy is the holder's
		// own, delivered by the relay of its session consumer, and not a message for this
		// listener to deliver again.
		if message.mode == durableDelivery && strings.HasPrefix(message.msg.Subject, contracts.AgentTopicPrefix) && item.Topic != message.msg.Subject {
			cfg.logger.DeliveryLog(slog.LevelDebug, "listener acknowledged a stored forward copy", agentSubjectSession(message.msg.Subject), item.Topic, item.EventID, "forward_copy", slog.String("subject", message.msg.Subject))
			message.finalize(false)
			return
		}
		cfg.messagesReceived.Inc([2]string{"source", item.Source}, [2]string{"topic_prefix", metrics.TopicPrefix(item.Topic)})
		cfg.logger.Info("listener received", slog.String("source", item.Source), slog.String("source_session", item.SourceSession), slog.String("topic", item.Topic), slog.String("event_id", item.EventID), slog.String("payload_summary", item.PayloadSummary))
		switch {
		case strings.HasPrefix(item.Topic, contracts.RoleTopicPrefix):
			roleTopicDelivery(cfg, message, item)
		case strings.HasPrefix(item.Topic, contracts.AgentTopicPrefix):
			agentSubjectDelivery(cfg, message, item)
		default:
			fanoutDelivery(cfg, message, item)
		}
	}
}

// roleLaneClaims is the claim side of the role lane's resolution (roles.ClaimStore): the claim
// reads of claims, direct gets of the role bucket, each bounded by listenerClaimReadTimeout on its
// own, timed on clock. The lane resolves under no deadline of its own (resolveCoreRoleHolder), so
// a bound on the claim read alone leaves the holder's session read the whole of its own bound
// (roleHolderSessions.Holder), where one bound around the resolution would leave the session read
// only what the claim read had not spent: a claim read answering late would fail a session read
// that would have answered in time, which the lane reports delivery_failed with the message
// neither forwarded nor kept.
type roleLaneClaims struct {
	claims roles.ClaimStore
	clock  clock.Timeouts
}

// RoleClaim reads role's claim within ctx and listenerClaimReadTimeout (roleHolderReadTimeout in
// every deployed build), whichever ends first.
func (c roleLaneClaims) RoleClaim(ctx context.Context, role string) (store.RoleClaim, error) {
	readCtx, cancel := clock.WithShownTimeout(c.clock, ctx, listenerClaimReadTimeout)
	defer cancel()
	return c.claims.RoleClaim(readCtx, role)
}

// resolveCoreRoleHolder resolves the current live holder for a role-lane delivery
// (roles.ResolveHolder, which reads the role's claim record from the role bucket), applying the
// terminal outcome itself and reporting ok=false when there is nobody to deliver to. A resolution
// that found no live holder keeps the message for the role's next live holder first
// (keepRoleLaneMessage), in one decision for both give-up branches: roleKeptReason says which
// states a copy is kept for and under which reason - a role nobody claims, under
// roleKeptUnclaimed, and a claim whose holder is not live, under roleKeptLapsed with that holder
// named on the kept line - and a copy that was kept publishes no delivery exception, since the
// message is not lost.
//
// A claim read that did not answer forwards nothing and keeps the message too, under
// roleClaimUnread: a read that failed is no evidence that the role has no holder, nor that it has
// whichever holder a copy of the bucket names, and the lane is a core subscription with no
// redelivery, so a kept copy is how the message waits for a read that answers. Every kept copy
// goes only to a live holder: the handover the keep starts resolves the holder again and forwards
// the copy where that holder is live, and the kept-role sweep hands every lane over again each
// pass (sweepKeptRoleLanes). A handover that finds no live holder, the holder lapsed among the
// cases, forwards nothing (handOverKeptRole), so the copy then waits on the lane, with no delivery
// exception published for it, until a handover - a claim's, a keep's, the sweep's, that of the
// registration that makes a holder live again (subscribeHandler), or that of the claim route's
// refresh of a claimant that was not live (roleSetHandler) - finds a live holder: the holder
// answering again, or a successor that claimed the role. The walk that handover makes forwards
// the copy while it is inside its hour (roleKeepWindow); once it is older, the first walk that
// reads it drops it with a WARN, with a holder or without one, and sends its sender a dead letter
// (judgeKeptRoleCopy).
//
// Every other case leaves its branch as it was before the kept lane: an unclaimed role whose keep
// failed is no_holder; a lapsed holder whose keep failed, a holder whose session read failed and a
// failed claim read whose keep failed are delivery_failed, each under a log line that names which
// it was. A holder that is not answering keeps its claim through all of them, kept copy or not:
// the lane takes nothing from it. Role delivery answers no caller, so it resolves under
// context.Background(), and each of its two reads is bounded on its own: the claim read by
// roleLaneClaims (listenerClaimReadTimeout) and the holder's session read by
// roleHolderSessions.Holder (roleHolderReadTimeout).
func resolveCoreRoleHolder(cfg listenerDeliveryHandlerConfig, item contracts.Envelope, role string) (string, session.SessionEntry, bool) {
	resolved, err := roles.ResolveHolder(context.Background(), roleLaneClaims{cfg.registry, cfg.clk()}, roleHolderSessions{cfg.sessions, cfg.clk()}, role)
	sessionID := resolved.Holder
	// Every error the resolution returns is a *roles.ReadError naming the read that failed.
	// One that is not would still be a read that failed, so it is logged as the claim read with
	// its own error rather than left without a step to branch on.
	var failure *roles.ReadError
	if err != nil && !errors.As(err, &failure) {
		failure = &roles.ReadError{Step: roles.ClaimRead, Err: err}
	}
	if err == nil {
		if resolved.State == roles.Live {
			return sessionID, resolved.Entry, true
		}
		if reason, keepable := roleKeptReason(resolved); keepable && keepRoleLaneMessage(cfg, role, item, reason, sessionID) {
			return "", session.SessionEntry{}, false
		}
		if resolved.State == roles.Unclaimed {
			applyDeliveryOutcome(cfg, item, deliveryOutcome{
				metricStatus: "skipped",
				log: func(logger *logging.Logger) {
					logger.DeliveryLog(slog.LevelWarn, "listener role has no holder", "", item.Topic, item.EventID, "skipped")
				},
				exceptionReason: "no_holder",
			})
			return "", session.SessionEntry{}, false
		}
		applyDeliveryOutcome(cfg, item, deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "failed",
			log: func(logger *logging.Logger) {
				logger.DeliveryLog(slog.LevelWarn, "listener role holder is not live", sessionID, item.Topic, item.EventID, "failed")
			},
			exceptionReason: "delivery_failed",
		})
		return "", session.SessionEntry{}, false
	}
	switch failure.Step {
	case roles.ClaimRead:
		if keepRoleLaneMessage(cfg, role, item, roleClaimUnread, "") {
			cfg.logger.Warn("listener role holder lookup failed, so the message was kept until a claim read answers",
				slog.String("role", role),
				slog.String("event_id", item.EventID),
				slog.String("error", failure.Err.Error()))
			return "", session.SessionEntry{}, false
		}
		applyDeliveryOutcome(cfg, item, deliveryOutcome{
			metricStatus: "failed",
			log: func(logger *logging.Logger) {
				logger.Error("listener role holder lookup failed", slog.String("role", role), slog.String("error", failure.Err.Error()))
			},
			exceptionReason: "delivery_failed",
		})
	case roles.SessionRead:
		// The holder's record could not be read, so nothing is known about its state and nothing
		// is taken from it.
		applyDeliveryOutcome(cfg, item, deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "failed",
			log: func(logger *logging.Logger) {
				logger.Error("listener role holder session lookup failed", slog.String("role", role), slog.String("session_id", sessionID), slog.String("error", failure.Err.Error()))
			},
			exceptionReason: "delivery_failed",
		})
	}
	return "", session.SessionEntry{}, false
}

// roleTopicDelivery arbitrates a role-lane envelope to whichever session
// currently holds the role, forwarding it to the holder's agent subject,
// where the stream stores it for the holder's session consumer. Before
// forwarding it judges the message by beforeForward, the rules the publish
// route applies too, with the dedupe and attempt caches as its record of
// what the holder already took: an echo of the holder's own message and a
// duplicate of an envelope already forwarded (or already being forwarded)
// are disposed of with no forward and no exception, and a holder that does
// not advertise the envelope's own targeted delivery mode, or whose mode
// cannot be read unambiguously, is refused like a stale holder. Role
// forwarding needs that guard of its own because it never goes through
// /v1/messages/send. Every branch ACKs: role lanes have no durable transit
// to retry against, so a failed forward is reported via a delivery exception
// instead of a NAK. The forward itself is handed to the role forwarder
// (roleForwarder.enqueue) and its outcome reported when it ends
// (finishRoleForward), so the role lane's handler returns without waiting
// for the stream.
func roleTopicDelivery(cfg listenerDeliveryHandlerConfig, message deliveryMessage, item contracts.Envelope) {
	// An envelope the arbiter, or the publish route, already sent to its holder's agent subject
	// (roleForwardDedupePrefix) is not arbitrated again: the holder has it, and a lane that takes
	// the frame once more - an operator re-publishing it - disposes of it here.
	if strings.HasPrefix(item.DedupeKey, roleForwardDedupePrefix) {
		message.finalize(false)
		return
	}
	// A message the lane takes is a send its publisher made on NATS: one whose topic names a valid
	// role in the old form is counted here, once, as the lane takes it (store.Registry.ReadRole),
	// and not again where a retried resolution, the session relay or a takeover pass reads the
	// same topic (roleOfLaneTopic). No caller waits on the lane for an answer to warn.
	if lane, ok := strings.CutPrefix(item.Topic, contracts.RoleTopicPrefix); ok {
		cfg.registry.ReadRole(lane, roles.Valid)
	}
	if forward, ok := resolveRoleForward(cfg, item); ok {
		cfg.roleForwards.enqueue(forward)
	}
	message.finalize(false)
}

// resolveRoleForward resolves the holder of item's role, judges the forward to it by the lane's
// rules (resolveCoreRoleHolder, beforeForward) with the dedupe and attempt caches as the record of
// what the holder already took, reports a refusal with the lane's own lines, and returns the
// forward to make, stamped with when its resolution started (roleForward.resolvedAt), and whether
// to make one. The lane names its role in either form; the claim it resolves is the one that name
// is keyed by (roleOfLaneTopic, store.RoleClaimKeyOf): the bare name, or <project>.<role> for a
// free-form role under a project. A Legion role named under a project it does not work for
// reaches no holder (roleLaneProjectError): its claim is keyed on the bare name, so the lane of
// another project naming it would hand that project's message to the role's own project's holder.
// Such a message is reported as every role message that reaches no holder is, skipped with the
// delivery exception no_holder, so a publisher watching the lane's exceptions is told.
func resolveRoleForward(cfg listenerDeliveryHandlerConfig, item contracts.Envelope) (roleForward, bool) {
	lane := strings.TrimPrefix(item.Topic, contracts.RoleTopicPrefix)
	if err := roleLaneProjectError(lane); err != nil {
		applyDeliveryOutcome(cfg, item, deliveryOutcome{
			metricStatus: "skipped",
			log: func(logger *logging.Logger) {
				logger.Warn("listener role lane refused a role named under a project it does not work for; no holder is sent it",
					slog.String("topic", item.Topic), slog.String("event_id", item.EventID), slog.String("error", err.Error()))
			},
			exceptionReason: "no_holder",
		})
		return roleForward{}, false
	}
	role, _ := roleOfLaneTopic(item.Topic)
	resolvedAt := cfg.now()
	sessionID, holder, ok := resolveCoreRoleHolder(cfg, item, role)
	if !ok {
		return roleForward{}, false
	}
	verdict := beforeForward(item, sessionID, holder, func(key, recipient string) bool {
		return cfg.dedupeCache.Seen(key, recipient) || cfg.attemptCache.Seen(key, recipient)
	})
	if verdict.kind != forwardAllowed {
		applyDeliveryOutcome(cfg, item, refusedRoleForwardOutcome(verdict, item, sessionID, roleLaneRefusalLines, slog.LevelWarn))
		return roleForward{}, false
	}
	cfg.attemptCache.Record(item.DedupeKey, sessionID)
	return roleForward{item: item, sessionID: sessionID, resolvedAt: resolvedAt}, true
}

// roleLaneProjectError is why a role lane named in the form that names a project
// (notifications.role.<KEY>.<role>) reaches no holder, or nil: a Legion role works for the
// project its own name gives (contracts.RoleClaimOf), and its claim is keyed on the bare name, so
// a lane of another project naming it, or of no project, would reach the holder of the role's own
// project. The role lane drops such a message and the publish route refuses it, as POST
// /v1/roles/set refuses the claim. A lane in the old form (the role alone) and a free-form role
// under any project key have none.
func roleLaneProjectError(lane string) error {
	_, err := contracts.RoleClaimOf(lane)
	return err
}

// roleForwardRefusalLines are one forward path's lines for each refusal beforeForward can return.
// The role lane and the kept lane's drain each have their own wording - a copy the drain passed
// over is not the message the lane just took - and nothing else about a refusal differs between
// them, so each passes its lines to the one judgement both make (refusedRoleForwardOutcome).
type roleForwardRefusalLines struct {
	echo             string
	repeat           string
	modeUnreadable   string
	modeUnadvertised string
}

// roleLaneRefusalLines are the role lane's lines for a forward beforeForward refused.
var roleLaneRefusalLines = roleForwardRefusalLines{
	echo:             "listener skip role echo",
	repeat:           "listener role dedupe skip",
	modeUnreadable:   "listener role delivery mode cannot be read unambiguously",
	modeUnadvertised: "listener role holder does not advertise delivery mode",
}

// refusedRoleForwardOutcome is what a forward to a role's holder that beforeForward refused is
// owed, for either path that makes one: the role lane (roleTopicDelivery) and the kept lane's
// drain (keptRoleRefusalReport). An echo of the holder's own message is skipped and a copy it
// already took is a dedupe, each counted and logged at INFO and neither reported to its sender; a
// payload its delivery modes do not take, and one whose mode cannot be read, are failed, counted,
// logged at failedLevel and answered with the delivery_failed a stale holder is answered with: the
// lane logs them at WARN, and the drain at ERROR for a copy whose end tells no one
// (keptRoleRefusalReport). extra is what the path adds to every line of its own, the drain's role
// among them.
func refusedRoleForwardOutcome(verdict forwardVerdict, item contracts.Envelope, sessionID string, lines roleForwardRefusalLines, failedLevel slog.Level, extra ...slog.Attr) deliveryOutcome {
	outcome := deliveryOutcome{sessionID: sessionID}
	line, level, attrs := "", failedLevel, extra
	switch verdict.kind {
	case forwardEcho:
		line, level, outcome.metricStatus = lines.echo, slog.LevelInfo, "skipped"
	case forwardRepeat:
		line, level, outcome.metricStatus = lines.repeat, slog.LevelInfo, "dedupe"
		attrs = append(attrs, slog.String("dedupe_key", item.DedupeKey))
	case forwardModeUnreadable:
		line, outcome.metricStatus, outcome.exceptionReason = lines.modeUnreadable, "failed", "delivery_failed"
	case forwardModeUnadvertised:
		line, outcome.metricStatus, outcome.exceptionReason = lines.modeUnadvertised, "failed", "delivery_failed"
		attrs = append(attrs, slog.String("mode", verdict.mode))
	}
	status := outcome.metricStatus
	outcome.log = func(logger *logging.Logger) {
		logger.DeliveryLog(level, line, sessionID, item.Topic, item.EventID, status, attrs...)
	}
	return outcome
}

// finishRoleForward reports a role forward's outcome, err from its publish or its wait, with attrs
// on its line: the kept lane's drain names the role and the time it kept the copy there, where the
// role lane's own forward adds nothing. A forward the stream acknowledged storing inside
// roleForwardTimeout is delivered, which is the whole of a forward's outcome: no holder answers a
// receipt (startRoleForward). One the stream did not acknowledge storing
// (bus.ErrForwardNotStored), or not known to have left this process -- the flush timed out or
// failed, the publish failed -- is delivery_failed like a stale holder or an
// unadvertised/unreadable delivery mode; no claim is no_holder. A failure clears the attempt, so
// a re-send is forwarded again; a delivered forward records the dedupe entry. A failure whose
// window ended before the forward was published (bus.ErrWindowEndedBeforePublish) says so on its
// line, "window_ended_before_publish":true: the window ran out before this process made the
// publish, so nothing reached the holder's subject, where a flush or an acknowledgement that ran
// out of it may follow a forward the holder receives.
func finishRoleForward(cfg listenerDeliveryHandlerConfig, forward roleForward, err error, attrs ...slog.Attr) {
	item, sessionID := forward.item, forward.sessionID
	switch {
	case err == nil:
		applyDeliveryOutcome(cfg, item, deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "delivered",
			log: func(logger *logging.Logger) {
				logger.DeliveryLog(slog.LevelInfo, "listener role forwarded", sessionID, item.Topic, item.EventID, "delivered", attrs...)
			},
			recordDedupe: true,
		})
	default:
		applyDeliveryOutcome(cfg, item, deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "failed",
			log: func(logger *logging.Logger) {
				failed := append(attrs, slog.String("error", err.Error()))
				if errors.Is(err, bus.ErrWindowEndedBeforePublish) {
					failed = append(failed, slog.Bool("window_ended_before_publish", true))
				}
				logger.DeliveryLog(slog.LevelError, "listener role forward failed", sessionID, item.Topic, item.EventID, "failed", failed...)
			},
			exceptionReason: "delivery_failed",
			clearAttempt:    true,
		})
	}
}

// deliverySessionReadTimeout is delivery's own bound on its read of the target session from the
// bucket. It is the role paths' bound (roleHolderReadTimeout, role_holder.go) today without being
// tied to it, and it can be looser than the send route's (sendSessionReadTimeout) because no HTTP
// caller is waiting on this read: the cost of waiting is a message held, not a request kept open,
// and the alternative - taking the cache's miss for an answer - ACKs the message away.
const deliverySessionReadTimeout = 2 * time.Second

// deliverySessionReadBound is the bound agentSubjectDelivery gives its read of the target
// session: deliverySessionReadTimeout, or storeRequestWait in a test build that set
// storeRequestWaitBuild (storeRequestWaitOr), so a listener process a row starts does not end a
// read the row needs answered at 2 s of a loaded machine.
func deliverySessionReadBound() time.Duration {
	return storeRequestWaitOr(deliverySessionReadTimeout)
}

// agentSubjectDelivery decides a message on the agent subject of a session, in either form
// (notifications.agent.<session> or notifications.agent.<PROJECT or _>.<session>,
// agentSubjectSession). The session's own consumer delivers every such message, relayed
// by the listener that owns the session, so this path delivers nothing: it reads the session's
// interest row and record, and it acts on what session.HandleAgentMessage answers. A session
// another listener's row names is that listener's to decide, so this one acknowledges the message
// silently. A session with a record is acknowledged as a skip. A session with no record waits
// once and is then decided (noRecordAgentDelivery, decideNoRecordAgentMessage): a stopped Legion
// agent the Legion agent registry names, whose project answers, has the message handed to its
// daemon with no wake, and any other session gets one wake report. That holds also when the
// session's row names this listener, as a released Legion role's row does until the reaper
// stops or deletes it. A stopped row names no listener and leaves the decision to the record.
// A read of the record that did not answer sends the message back for the wait, and the stream's
// last delivery decides it as one with no record (unreadAgentDelivery).
func agentSubjectDelivery(cfg listenerDeliveryHandlerConfig, message deliveryMessage, item contracts.Envelope) {
	sessionID := agentSubjectSession(item.Topic)
	if cfg.dedupeCache.Seen(item.DedupeKey, sessionID) {
		applyDeliveryOutcome(cfg, item, deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "dedupe",
			log: func(logger *logging.Logger) {
				logger.DeliveryLog(slog.LevelInfo, "listener dedupe skip", sessionID, item.Topic, item.EventID, "dedupe", slog.String("dedupe_key", item.DedupeKey))
			},
		})
		message.finalize(false)
		return
	}
	if cfg.attemptCache.Seen(item.DedupeKey, sessionID) {
		applyDeliveryOutcome(cfg, item, deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "dedupe",
			log: func(logger *logging.Logger) {
				logger.DeliveryLog(slog.LevelInfo, "listener attempt-dedupe skip", sessionID, item.Topic, item.EventID, "skipped", slog.String("dedupe_key", item.DedupeKey))
			},
		})
		message.finalize(false)
		return
	}
	interest, err := cfg.registry.Get(context.Background(), sessionID)
	var interestPtr *store.Interest
	if err == nil {
		interestPtr = &interest
	}
	// The session record is read from the session bucket itself, as the send route reads it:
	// this listener's cache trails the bucket it follows, and is still being refilled after its
	// bus connection came back, so a session registered a moment ago, or one this listener has
	// not read again since the reconnect, is in the bucket before it is in the cache.
	// nats.ErrKeyNotFound is the bucket's own word that no record exists, and the answer for a
	// record past the gone horizon (notGone). Any other error is a read that did not answer: it
	// says nothing about the session, so it is neither a record nor the lack of one.
	readBound := deliverySessionReadBound()
	_, _, readErr := liveSessionEntry(context.Background(), cfg.clk(), cfg.sessions, sessionID, readBound, notGone, cfg.sessions.Refresh)
	// A read that did not answer is logged here at WARN, at each delivery that made it, with the
	// bound it was given and its error: the message's own line of it (unreadAgentDelivery) is
	// logged once however many deliveries the failing read spans, and a message another
	// listener's row names writes none. The cache answers a session it holds with no read and a
	// session the bucket holds no record of is no record, so the line is a read that did not
	// answer within its bound, never one a healthy bus writes per message.
	if readErr != nil && !errors.Is(readErr, nats.ErrKeyNotFound) {
		cfg.logger.Warn("listener agent delivery could not read the session's record within its bound",
			slog.String("session_id", sessionID),
			slog.String("event_id", item.EventID),
			slog.Duration("bound", readBound),
			slog.String("error", readErr.Error()))
	}
	cfg.attemptCache.Record(item.DedupeKey, sessionID)
	deliveryTimer := metrics.NewTimer()
	switch session.HandleAgentMessage(cfg.machineID, interestPtr, readErr) {
	case session.AgentOwnedElsewhere:
		// Every listener on the bus reads each inbox message from its own durable, and the
		// listener the row names decides it from its copy: a wake reported here would be one
		// more report for each listener that does not own the session.
		cfg.logger.DeliveryLog(slog.LevelDebug, "listener agent session owned by another listener", sessionID, item.Topic, item.EventID, "owned_elsewhere")
		message.finalize(false)
	case session.AgentHasRecord:
		// The session's own consumer holds this message, or the consumer its next registration
		// starts will. The attempt recorded above is rolled back and no dedupe key is written:
		// this path handed the message to nobody, and a record of it would have the next copy of
		// the same event, or a redelivery of this one, skipped as already taken or already on
		// its way.
		applyDeliveryOutcome(cfg, item, deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "skipped",
			duration:     &deliveryTimer,
			clearAttempt: true,
		})
		message.finalize(false)
	case session.AgentNoRecord:
		noRecordAgentDelivery(cfg, message, item, sessionID)
	default:
		unreadAgentDelivery(cfg, message, item, sessionID, readErr)
	}
}

// followedTopicRules is what a message on a topic a session follows is judged against
// (judgeFollowedTopic): the session entries, the dedupe cache of what each session already took,
// and the attempt cache of what is already on its way to it.
type followedTopicRules struct {
	sessions     *session.SessionRegistry
	dedupeCache  *dedupe.Cache
	attemptCache *dedupe.Cache
}

func (cfg listenerDeliveryHandlerConfig) followedTopicRules() followedTopicRules {
	return followedTopicRules{sessions: cfg.sessions, dedupeCache: cfg.dedupeCache, attemptCache: cfg.attemptCache}
}

// followedTopicVerdict is what a delivery path does with a message on a topic a session follows.
type followedTopicVerdict uint8

const (
	// takeFollowedTopic: deliver the message to the session.
	takeFollowedTopic followedTopicVerdict = iota
	// followedTopicDeduped: a copy under this dedupe key already reached the session.
	followedTopicDeduped
	// followedTopicAttempted: a copy under this dedupe key is already on its way to it.
	followedTopicAttempted
	// followedTopicEcho: the session published the message itself.
	followedTopicEcho
	// followedTopicModeUnreadable: the envelope's targeted delivery mode cannot be read
	// unambiguously, so no session can be shown to advertise it.
	followedTopicModeUnreadable
	// followedTopicModeNotAdvertised: the session's live entry does not advertise the mode.
	followedTopicModeNotAdvertised
)

// judgeFollowedTopic is the durable path fan-out's (fanoutDelivery) judgement of a message on a
// topic sessionID follows: the verdict the session's own state earns the message -- a copy it
// already took, an echo of its own message, a delivery mode it does not advertise or one that
// cannot be read, or the message it is given -- and then the attempt cache, which the fan-out
// alone reads as a refusal. A copy the session already took is refused by the dedupe cache, and
// one already on its way to it by the attempt cache; both are keyed on the envelope's dedupe key,
// so one upstream event published on several of a session's topics (contracts/normalize.go)
// reaches it once.
//
// The refusals are ranked, each outranking the ones below it. The dedupe cache's outranks every
// other: the session has the message already, so nothing else about this copy is worth weighing,
// and it is the one verdict an attempt record does not override. The attempt record comes next,
// which is why it is read after the verdict the session's own state earns and replaces it: a copy
// read while a delivery of the same event, or an exception for it, is in flight is one
// attempt-dedupe skip rather than a second delivery or a second exception. An echo of the
// session's own message outranks the two mode refusals, being refused whether or not an entry was
// read at all. A mode that cannot be read unambiguously outranks a mode the entry does not
// advertise, since a mode nobody can name cannot be matched against any entry.
//
// mode is the delivery mode the envelope targets, "" when it targets none, and modeErr the failure
// of reading it (payloadDeliveryMode): both are read once per message rather than once per
// recipient.
//
// It returns the session's live entry whenever one was read, for every verdict and not only the
// ones judged against it: a caller that delivers through the entry does not read it again, and
// the fan-out decides from it whether the session's own consumer relays this message, which it
// must know for a refusal as much as for a delivery (fanoutDelivery). It returns the error behind
// a mode refusal too, for the caller to report.
func judgeFollowedTopic(rules followedTopicRules, sessionID string, item contracts.Envelope, mode string, modeErr error) (followedTopicVerdict, *session.SessionEntry, error) {
	var target *session.SessionEntry
	if entry, err := rules.sessions.Get(sessionID); err == nil {
		target = &entry
	}
	verdict := takeFollowedTopic
	var err error
	switch {
	case rules.dedupeCache.Seen(item.DedupeKey, sessionID):
		verdict = followedTopicDeduped
	case item.SourceSession != "" && item.SourceSession == sessionID:
		verdict = followedTopicEcho
	case modeErr != nil:
		verdict, err = followedTopicModeUnreadable, modeErr
	// No entry is no refusal: the delivery path decides what to do with a session it cannot
	// read, and a mode nobody advertises cannot be judged against an entry there is none of, so
	// the mode test below is reached only for a session whose entry was read.
	case target != nil && mode != "" && !hasCapability(target.Capabilities, mode):
		verdict, err = followedTopicModeNotAdvertised, errors.New("the session does not advertise delivery mode "+mode)
	}
	if verdict != followedTopicDeduped && rules.attemptCache.Seen(item.DedupeKey, sessionID) {
		return followedTopicAttempted, target, nil
	}
	return verdict, target, err
}

// fanoutRefusalOutcome is how the fan-out reports a refusal judgeFollowedTopic returned, each
// under the line and the metric status it has always had. recorded says whether an attempt record
// of this refusal is one to leave behind: a mode refusal of a session this path resolved and
// delivers to itself records the attempt, so an identical redelivery inside the attempt window is
// the attempt-dedupe skip above rather than a second exception, and so does one of a session
// whose entry this path read and nothing reaches, the recipient this path alone reports. A
// refusal whose resolution found no entry at all, and one of a session whose own consumer relays
// the message, records nothing and gives that dedupe up. A record of a refusal is written only
// together with the exception that reports it. A refusal the caches themselves made records
// nothing either way.
func fanoutRefusalOutcome(sessionID string, item contracts.Envelope, verdict followedTopicVerdict, mode string, recorded bool) deliveryOutcome {
	switch verdict {
	case followedTopicDeduped:
		return deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "dedupe",
			log: func(logger *logging.Logger) {
				logger.DeliveryLog(slog.LevelInfo, "listener dedupe skip", sessionID, item.Topic, item.EventID, "dedupe", slog.String("dedupe_key", item.DedupeKey))
			},
		}
	case followedTopicAttempted:
		return deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "dedupe",
			log: func(logger *logging.Logger) {
				logger.DeliveryLog(slog.LevelInfo, "listener attempt-dedupe skip", sessionID, item.Topic, item.EventID, "skipped", slog.String("dedupe_key", item.DedupeKey))
			},
		}
	case followedTopicEcho:
		return deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "skipped",
			log: func(logger *logging.Logger) {
				logger.DeliveryLog(slog.LevelInfo, "listener skip echo", sessionID, item.Topic, item.EventID, "skipped")
			},
		}
	case followedTopicModeUnreadable:
		return deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "failed",
			log: func(logger *logging.Logger) {
				logger.DeliveryLog(slog.LevelWarn, "listener delivery mode cannot be read unambiguously", sessionID, item.Topic, item.EventID, "failed")
			},
			exceptionReason:               "delivery_failed",
			fanoutRefusal:                 true,
			recordAttempt:                 recorded,
			exceptionFailureClearsAttempt: recorded,
		}
	default:
		return deliveryOutcome{
			sessionID:    sessionID,
			metricStatus: "failed",
			log: func(logger *logging.Logger) {
				logger.DeliveryLog(slog.LevelWarn, "listener subscriber does not advertise delivery mode", sessionID, item.Topic, item.EventID, "failed", slog.String("mode", mode))
			},
			exceptionReason:               "delivery_failed",
			fanoutRefusal:                 true,
			recordAttempt:                 recorded,
			exceptionFailureClearsAttempt: recorded,
		}
	}
}

// fanoutDelivery delivers a general-topic envelope to every session that
// registered interest in it (registry.Match), aggregating per-recipient
// failures into a single NAK/ACK decision for the underlying message. A session whose row matches
// the topic only through a topic its consumer filter leaves out, an earlier build's row, is no
// recipient and is skipped with its WARN line (skipLeftOutInterest), where it would otherwise be
// read as a session whose own consumer relays the message.
// Before settling the message it waits for any followed-topic wake reports to be stored.
func fanoutDelivery(cfg listenerDeliveryHandlerConfig, message deliveryMessage, item contracts.Envelope) {
	items := cfg.registry.Match(cfg.machineID, item.Topic)
	if reportFollowedWakes(cfg, message, item, items) {
		cfg.messagesNAKed.Inc()
		message.finalize(true)
		return
	}
	if len(items) == 0 {
		// No interests is no failure: listenerDeliveryHandler routes every role and agent topic
		// elsewhere, so a fanout topic is never a control topic and owes no delivery exception,
		// and the message is ACKed with nothing to retry.
		cfg.logger.Info("listener no matching interests", slog.String("topic", item.Topic))
		message.finalize(false)
		return
	}
	mode, modeErr := payloadDeliveryMode(item.Payload)

	var failed bool
	var deadDeliveries int
	for _, interest := range items {
		if skipLeftOutInterest(cfg.logger, interest, item.Topic) {
			continue
		}
		verdict, target, _ := judgeFollowedTopic(cfg.followedTopicRules(), interest.SessionID, item, mode, modeErr)
		// The caches, the echo rule and an unreadable delivery mode judge the message before the
		// session's own state does, as they always have; what is left is a message this path
		// would push, or refuse on the session's entry. A session past the live window is
		// answering nothing, and a session receives what its own consumer holds and nothing else,
		// so this path had nothing to hand it in any case. Either way nothing here failed - the
		// message stays in the stream, its own consumer still holds the copy its relay pushes
		// when it answers again, and its record, its claims and its interests all stand - so this
		// is a skip with a status of its own and not a delivery failure, which would publish an
		// exception and NAK the message for a session that is simply slow. The state is the
		// session record's own age (session.SessionRegistry.Lookup) and never this cache's
		// membership, which is also why it is read here rather than taken from the entry the
		// judgement returned.
		if verdict == takeFollowedTopic || verdict == followedTopicModeNotAdvertised {
			if targetEntry, targetState := cfg.sessions.Lookup(interest.SessionID); targetState == session.Unresponsive {
				cfg.fanoutUnresponsiveSkips.Inc()
				applyDeliveryOutcome(cfg, item, deliveryOutcome{
					sessionID:    interest.SessionID,
					metricStatus: "unresponsive",
					log: func(logger *logging.Logger) {
						logger.DeliveryLog(slog.LevelInfo, "listener skip unresponsive session", interest.SessionID, item.Topic, item.EventID, "unresponsive", slog.Int64("last_seen", targetEntry.UpdatedAt))
					},
				})
				continue
			}
		}
		deliveryTimer := metrics.NewTimer()
		// One resolution per recipient decides every outcome below: it reads the entry the
		// judgement above returned for every verdict, its refusals among them, and makes no call
		// of its own. The capture is the deployed stream's as the listener's client last read it,
		// so a topic only a newer build's subjects capture is one the session's consumer relays;
		// that consumer's filter holds every topic of the session's row whatever the deployed
		// stream captures (sessionConsumerFilter). A read of a narrowing that falls between the
		// message's publish and this resolution judges the stored copy uncaptured, so this path
		// logs listener delivery failed and NAKs it for a session whose entry it holds, while the
		// session's consumer still hands the session the message once.
		err := session.Resolve(item, interest.SessionID, target, message.storedSeq(), cfg.client.DeployedStreamCaptures(item.Topic))
		relayed := err == nil
		// Refusals are decided before the take case, since the session whose own consumer relays
		// the message is one this path still reports a refusal of: that relay judges nothing it
		// publishes, and the plugin drops a frame whose delivery mode it cannot read without a
		// word.
		if verdict != takeFollowedTopic {
			// The attempt is recorded only where this path is the one report of the refusal: a
			// session whose entry it read and nothing reaches, since a session receives what
			// its own consumer delivers and nothing else. A refusal whose resolution found no
			// entry at all records nothing -- the record would name a delivery this path never
			// made -- and one of a session whose own consumer holds the message records nothing
			// either: the relay of that consumer carries it, not this path.
			recorded := target != nil && !relayed
			applyDeliveryOutcome(cfg, item, fanoutRefusalOutcome(interest.SessionID, item, verdict, mode, recorded))
			continue
		}
		if relayed {
			// The session's own consumer holds the message and the relay of that consumer
			// delivers it: this path delivers nothing and records nothing for it, its refusals
			// included. A dedupe key written here would have the next copy of the same event
			// skipped as one the session already has, on the word of a path that handed it to
			// nobody (session.SessionEntry.ConsumerRelaysStored).
			applyDeliveryOutcome(cfg, item, deliveryOutcome{
				sessionID:    interest.SessionID,
				metricStatus: "skipped",
				duration:     &deliveryTimer,
			})
			continue
		}
		// Every resolution that did not relay failed: a session receives what its own consumer
		// delivers and nothing else, so session.Resolve answers either that relay or an error
		// (session.ErrNoSessionRecord), and this path has no third outcome to deliver.
		retryable := shouldNAKFanoutDelivery(target != nil, err)
		if !retryable {
			deadDeliveries++
		}
		if applyDeliveryOutcome(cfg, item, deliveryOutcome{
			sessionID:    interest.SessionID,
			metricStatus: "failed",
			duration:     &deliveryTimer,
			log: func(logger *logging.Logger) {
				logger.DeliveryLog(slog.LevelError, "listener delivery failed", interest.SessionID, item.Topic, item.EventID, "failed", slog.String("error", err.Error()))
			},
			// A resolution that failed records no attempt, so there is none to clear for the
			// session whose entry is still to come; the field stands for the retry this outcome
			// asks for.
			clearAttempt: retryable,
			retry:        retryable,
		}) {
			failed = true
		}
	}
	if deadDeliveries > 0 {
		cfg.logger.Info("listener skipped dead session deliveries", slog.String("topic", item.Topic), slog.Int("count", deadDeliveries))
	}
	if failed {
		cfg.messagesNAKed.Inc()
		message.finalize(true)
	} else {
		message.finalize(false)
	}
}
