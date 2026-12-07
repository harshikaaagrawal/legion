package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nuid"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/natsgrant"
)

// The headers of a relay frame, the core message the listener publishes on a session's relay
// subject (bus.DeliverSubject) for each message of its consumer. The frame's data is the stored
// message's bytes, unchanged.
const (
	// relayHeaderSubject is the subject the stream stored the message on.
	relayHeaderSubject = "Envoy-Subject"
	// relayHeaderStreamSeq is the message's stream sequence, in decimal.
	relayHeaderStreamSeq = "Envoy-Stream-Seq"
	// relayHeaderStreamID is the stream's identity (bus.StreamIDMetadataKey).
	relayHeaderStreamID = "Envoy-Stream-Id"
	// relayHeaderDelivered is how many times the consumer has delivered the message, 1 the first.
	relayHeaderDelivered = "Envoy-Delivered"
	// relayHeaderStoredAt is when the stream stored the message, RFC 3339 with nanoseconds, UTC.
	relayHeaderStoredAt = "Envoy-Stored-At"
	// relayHeaderGap is "true" on the first frame after a restart of the consumer that started below
	// the stream's first sequence: messages the session had not taken are gone. An edge listener
	// sets it too on the first frame after GitHub events it withheld while it could read no fresh
	// repository answer for the session's projects, and names that gap in relayHeaderGapReason.
	relayHeaderGap = "Envoy-Gap"
	// relayHeaderGapReason names a gap that is not the stream's own loss, beside relayHeaderGap:
	// relayGapRepositoryWithheld for the edge's withheld GitHub events (sessionRelays.edgeWithholds).
	// A gap mark with no reason is the stream's retention gap.
	relayHeaderGapReason = "Envoy-Gap-Reason"
	// relayGapRepositoryWithheld is relayHeaderGapReason's value for a gap of GitHub events the
	// edge withheld because no fresh repository answer could say they were the session's.
	relayGapRepositoryWithheld = "repository_withheld"
)

// The replies a session sends on a frame's reply subject, each exactly one ASCII word.
const (
	// relayReplyReceived: the frame decoded, before any host work. The receipt.
	relayReplyReceived = "received"
	// relayReplyProgress: the frame is held unwritten; its ack wait starts again.
	relayReplyProgress = "progress"
	// relayReplyDone: the frame is written (or skipped); the message is acked. Also a receipt.
	relayReplyDone = "done"
	// relayReplyNak: the session cannot take the frame; the server delivers it again after the
	// delay the message's own delivery count earns (relayNakDelayFor).
	relayReplyNak = "nak"
)

const (
	// relayReceiptWait is how long the oldest frame a session has not answered may wait before the
	// relay takes the session for unreachable and pauses: it sends nothing more until it probes the
	// session again after relayPauseFirst, or until a registration of the session heard after that
	// frame went out ends the pause (relayRun.waitPause).
	relayReceiptWait = 3 * time.Second
	// relayPauseFirst and relayPauseMax bound the wait before a paused relay restarts at the ack
	// floor and sends the session its unanswered messages again; it doubles from the first to the
	// max while the session answers none of them, and a frame the session answers puts it back to
	// the first (sessionRelays.relay).
	//
	// The first wait is a little under the receipt wait, so a session that was merely slow -- on the
	// 2-CPU load-test box a receipt took 2.1 s at the 99th percentile, late but alive -- has its
	// messages again about 5 s after the frame it missed, and a session that is truly gone costs one
	// restart of its consumer every 5 s at first. The max is relayRetryMax, so a relay's longest
	// idle wait is the same whatever stopped it, and it is three times under the 90 s heartbeat
	// whose registration used to be the only resume: a session that comes back has its messages
	// within 33 s of the probe that found it silent, against 85 s measured before (the waits run
	// 2, 4, 8, 16, then 30 s, each after a 3 s receipt wait, so the fifth probe is 42 s in). A
	// registration of the session does not wait for the backoff: one heard after the frame the
	// relay paused on went out ends that pause at once, and one heard while a probe waits for its
	// receipt ends the pause after that probe (relayRun.waitPause), so a session that registers once
	// its relay subject is open has its messages within a receipt wait of that registration.
	relayPauseFirst = 2 * time.Second
	relayPauseMax   = 30 * time.Second
	// relayNakDelay is how long the server waits to deliver a message a session refused (nak)
	// again on that message's first delivery. The wait doubles with the message's delivery count
	// and stops at relayNakDelayMax, so one frame the session goes on refusing comes back 1, 2, 4,
	// 8, 16 s and then 30 s apart (relayNakDelayFor), while a session that is merely busy sees its
	// first retry a second after it refused, as before.
	//
	// The ladder is the whole bound on a frame nobody can take -- a host that is gone, a frame the
	// session refuses every time: the session consumer carries MaxDeliver -1
	// (internal/bus/session_consumers.go, applySettings), so the server delivers such a frame for
	// as long as the stream holds it, and over the stream's 72-hour retention the ladder leaves
	// room for at most 8,644 relays of it to one consumer, about two a minute, against the 259,201
	// a flat second costs (TestARefusedFrameIsRelayedAtMost8644TimesOverTheStreamsRetention). A
	// relay restart recreates a consumer whose frame still awaits an ack, so the frame comes back
	// as delivery 1 and the ladder climbs again: each restart adds the five relays of its first
	// rungs.
	relayNakDelay = time.Second
	// relayNakDelayMax is the ladder's ceiling. In production it applies from a message's sixth
	// delivery on. It is separate from the pause backoff ceiling, relayPauseMax.
	relayNakDelayMax = 30 * time.Second
	// relayRetryFirst and relayRetryMax bound the wait before a relay whose consumer call or pull
	// failed restarts at the ack floor; it doubles from the first to the max.
	relayRetryFirst = time.Second
	relayRetryMax   = 30 * time.Second
	// relayPruneInterval is how often the relay drops lapsed session entries from the cache
	// (session.SessionRegistry.PruneLapsed), so a session that stopped registering stops being
	// relayed: a lapse has no watch event.
	relayPruneInterval = 30 * time.Second
	// relayRestartLimit is how many relays of one listener may restart their consumer at once
	// (sessionRelays.restart); the others wait their turn. A listener that starts relays every
	// session it owns at once, and a thousand restarts sent together made the server answer none
	// within the call timeout: on the 2-CPU load-test box most of the 1,000 timed out on their info
	// or delete. Restarting 1,000 consumers on the in-process server of that box, each by a delete
	// and a create (a message awaiting an ack; a restart with none sends neither), 1,000 at once took
	// 4.6 s with every call waiting 3.7 s at the median and 4.5 s at worst; 8 at a time took 4.6 s
	// too, at 33 ms a restart; 32 took 4.0 s, the most restarts a second (250), at 126 ms a restart
	// (190 ms p99); 64 took 4.2 s at 257 ms. So the server's throughput is reached from about 8 on,
	// and more only lengthens each call's wait at the server, which a registration's consumer calls
	// wait behind too. 32 keeps that wait near 200 ms on a saturated server, 25 times under
	// sessionConsumerCallTimeout, and leaves room for a hub across the network, where a restart is
	// about ten round trips and the round trip, not the server, bounds a restart: 32 at once still
	// restart 1,000 sessions in about 10 s at a 30 ms round trip, where 8 would take 40 s.
	relayRestartLimit = 32
	// relayRefusedReplyLogEvery is how often the relay writes its line for a reply that names
	// another session than its frame's (sessionRelays.onReply): the first such reply, then at most
	// one a minute, each saying how many it held back since the line before. Any publisher on the
	// listener's reply inbox can send such a reply. A session on its own grant (natsgrant.Session)
	// publishes bus.SessionReplies alone, so its reply names that session, and is refused only for
	// a token of another session's frame, which the session cannot read. A holder of the shared
	// session user or of a host user can send any. The line names the frame's session and the
	// session the reply names, never the sender, which the relay cannot see. A sender can send such
	// replies as fast as it likes, so the line must not grow with them; one a minute still tells an
	// operator it is going on, as admissionWarnEvery does for the listener's shared-token admissions.
	relayRefusedReplyLogEvery = time.Minute
)

// relayEvent is what the relay loop is told about a session; the flags of the events it has not
// handled yet merge.
type relayEvent uint8

const (
	// relayCheck: the session's entry changed; start or stop its relay to match it.
	relayCheck relayEvent = 0
	// relayResume: the session registered, or at the edge claimed a role through this listener; a
	// relay that ended starts again, and one that waits to retry, or paused on a frame sent before
	// the registration, starts again at once (relayRun.wake).
	relayResume relayEvent = 1 << iota
	// relayRestart: the session registered with a new epoch; its relay restarts at the ack floor.
	relayRestart
)

// relayNotice is what the relay loop has been told about a session since it last took its events:
// their flags; heard, the highest mark (sessionDelivery.mark) of the registrations with a new epoch
// among them, which decides a restart (relayRun.restartedBefore); and woke, the highest mark of
// every registration and role claim among them, which the wake of a running relay carries
// (relayRun.wake).
type relayNotice struct {
	event relayEvent
	heard uint64
	woke  uint64
}

// relayOutcome tells the relay whether to stop or how to wait before restarting at the ack floor.
type relayOutcome uint8

const (
	// relayEnded: the relay was stopped, or it may start again only at the session's next
	// registration, or, at the edge, a role claim.
	relayEnded relayOutcome = iota
	// relayRetry: a consumer call or the pull failed; the relay restarts at the ack floor after a
	// wait while it is still this listener's. A run whose pull itself failed (pullEnded) keeps
	// that pull and its frames, as one whose pull ended with relayReconnected does
	// (relayRun.lost), and a restart that failed keeps those of a pull that ended before it. A
	// relayRetry because the stream's identity was unread, a frame could not be published, or a
	// message too large to relay could not be acknowledged forgets the frames and stops the pull
	// (relayNATS).
	relayRetry
	// relayReconnected: the pull's request was lost with its connection
	// (bus.ErrSessionPullReconnected), or a consumer call of the restart before it was
	// (bus.ErrRequestLostWithConnection), which is no failure of the session's or of its
	// consumer's. The relay restarts at the ack floor at once, with no wait, and its retry backoff
	// starts again from relayRetryFirst: the failures before this reconnect say nothing about the
	// calls and the pull the new connection makes (sessionRelays.relay). A run whose pull ended so
	// keeps that pull and its frames until a restart starts its next pull or the run returns
	// (relayRun.lost), so a run that loses its session meanwhile still hands them over.
	relayReconnected
	// relayPaused: the session answered no frame within relayReceiptWait; the relay restarts at the
	// ack floor after the pause backoff, or at a registration of the session, or, at the edge, a
	// role claim, heard after the frame it paused on went out (relayRun.waitPause), whichever is
	// first.
	relayPaused
)

// sessionRelays relays the session consumers this listener owns (sessionRelays.wanted): one relay
// per session, which restarts the session's consumer at its ack floor whenever it starts, then pulls
// it and hands each message on in stream order, as a core frame on the session's relay subject,
// answered on a reply subject of its own under the listener's one reply inbox, which names the
// session the frame was sent to (bus.SessionReplySubject).
//
// Among the tasks of one machine id, only the one holding the machine's durable binding relays
// (setOwned), so a rolling deploy's second task relays nothing until the first lets go. The relay
// set follows the watched session cache (session.SessionRegistry.OnChange), so a session that
// moves to another machine id stops being relayed here at once, and a listener that starts relays
// every session the cache holds for it with no registration. A relay cancelled that way returns
// every message it still holds to the server before its run ends (sessionRelays.release), so the
// listener the session moved to is delivered them at once rather than after the consumer's ack
// wait, and writes one line saying it has.
//
// The relay judges no frame by the listener's caches, with one exception: a frame that is a role
// message is read against the role's claim, and one whose role another session holds, or none
// does, is copied to the role's kept lane and acknowledged rather than delivered (takeOverFrame).
// Every other frame it pulls is published whatever the caches hold.
//
// One loop goroutine owns the set of relays (relays) and applies the events it is sent in order;
// each relay runs on a goroutine of its own.
type sessionRelays struct {
	delivery *sessionDelivery
	// cfg is the delivery configuration a role message whose role another session holds is
	// copied through (takeOverFrame): the role's claim read, the copy to its kept lane and the
	// handover after it.
	cfg      listenerDeliveryHandlerConfig
	registry *store.Registry
	// sessions is the session cache this relay reads its entries from; it is the same registry
	// the durable path's fan-out judges a followed topic against (judgeFollowedTopic).
	sessions  *session.SessionRegistry
	machineID string
	logger    *logging.Logger
	// inbox is the listener's reply inbox, or an edge listener's receipt subject under its
	// machine's family (natsgrant.EdgeRelayReplyPrefix; startSessionRelays), and replyPrefix it and
	// a dot: a frame's reply subject is replyPrefix<session id>.<token> (bus.SessionReplySubject),
	// and one subscription to the inbox's wildcard hears every reply.
	inbox       string
	replyPrefix string
	// pauseFirst and pauseMax bound a paused relay's backoff; receiptWait bounds how long its
	// oldest unanswered frame may wait before it pauses. Set before the first relay starts
	// and read-only after.
	pauseFirst  time.Duration
	pauseMax    time.Duration
	receiptWait time.Duration
	// clock times the consumer list and restart budgets, retry and pause waits, frame receipts,
	// gap-mark writes and refused-reply log throttle; nil is the wall clock.
	// nakDelay is the first rung of the nak ladder.
	// Set before use and read-only after.
	clock    clock.Clock
	nakDelay time.Duration
	// repositories is the edge listener's repository reader (edge_repositories.go), which holds
	// each GitHub frame to its session's projects (relayNATS); nil on every listener but an edge
	// one, which relays every frame as it always has. Set before the first relay starts and
	// read-only after.
	repositories *edgeRepositories
	// repositoryGapsMu guards repositoryGaps: each session owed the gap mark of GitHub events
	// the edge withheld while no fresh repository answer stood (relayNATS), as this process noted
	// it, with the mark this process wrote on the session's entry (noteRepositoryGap). It is kept
	// across the session's relay runs, so a run that restarts before the session's next frame - a
	// new delivery epoch, a pull or a frame-publish error, a receipt pause - still marks that
	// frame, and the session's entry carries the same mark for the next listener to relay it
	// (session.SessionEntry.RepositoryGap). It is cleared once a frame carrying the mark is
	// published (repositoryGapSent), or once the session is no longer this listener's to relay
	// (forgetRepositoryGap), which leaves the entry's mark to the next owner.
	repositoryGapsMu sync.Mutex
	repositoryGaps   map[string]string
	// givenBack counts, for each session whose entry could not record the gap mark of a withheld
	// GitHub event, the events given back since (giveBackWithheld), until a mark write of the
	// session lands (noteRepositoryGap), a GitHub event of the session is decided by a fresh
	// repository answer (endGiveBacks), or the session is no longer this listener's to relay
	// (apply): a run of give-backs is logged when it starts and when it ends, however often the
	// server delivers an event again meanwhile. repositoryGapsMu guards it too.
	givenBack map[string]int
	// reMark re-marks a session whose nak'd frame carried a gap mark, off the receipt callback
	// (onReply, reMarkWithheldGap). startSessionRelays sets it; onReply runs it in a goroutine so
	// the KV read and write it makes never stalls the receipts the one callback carries. A test
	// sets it to hold the write, so it can show onReply does not wait on it.
	reMark func(sessionID string)
	// reMarkMu guards reMarking and reMarkAgain, which hold one re-mark in flight per session:
	// onReply runs each nak'd gap-marked frame's re-mark off its callback (scheduleReMark), and a
	// re-mark asked while one runs for the session is folded into a single further run after it, so
	// two naks cannot run noteRepositoryGap's read and write at once and leave the in-memory mark
	// and the entry's mark diverged, which would send the session one redundant gap notice.
	reMarkMu    sync.Mutex
	reMarking   map[string]bool
	reMarkAgain map[string]bool

	ctx    context.Context
	cancel context.CancelCauseFunc
	owned  atomic.Bool
	// stopChange unregisters the session cache's change callback.
	stopChange func()
	// runs counts the relay goroutines; loopDone is closed once the loop has returned.
	runs     inflight
	loopDone chan struct{}

	// eventsMu guards events and ownershipChanged, which the loop takes each time wake fires.
	eventsMu         sync.Mutex
	events           map[string]relayNotice
	ownershipChanged bool
	wake             chan struct{}

	// relays is each session's current relay; only the loop reads or writes it.
	relays map[string]*relayRun
	// listed holds, by session id, the consumers listed for the relays that gaining the durable
	// binding starts together (listConsumers), until each relay's start takes its own; nil
	// otherwise. listedAt is the mark taken before that list. listRefusedLogged is set once a list
	// refused for want of the grant is logged. Only the loop reads or writes them.
	listed            map[string]*jetstream.ConsumerInfo
	listedAt          uint64
	listRefusedLogged bool

	// restarts holds a token for each relay restarting its consumer, relayRestartLimit at most.
	restarts chan struct{}

	// framesMu guards frames, each relay's outstanding and unanswered frames, and refusedLoggedAt
	// and refusedHeld: when onReply last wrote its line for a reply naming another session than
	// its frame's, and how many such replies it has held back since (relayRefusedReplyLogEvery).
	framesMu sync.Mutex
	// frames maps the token of every frame awaiting done or nak to it: the random last token of
	// its reply subject, 128 random bits (publishFrame, bus.SessionReplySubject), so a session that
	// reads its own frames learns nothing of another frame's. Among sessions on per-session
	// credentials (the NATS auth service's grant, which subscribes a session's own relay subject
	// alone) only the session the frame was sent to can read that subject. A holder of the shared
	// session user or of a host user reads every session's relay subject, frames' reply subjects
	// with them, and may publish to each, so neither the token nor onReply's check of the session
	// the subject names stops it.
	frames          map[string]*relayFrame
	refusedLoggedAt time.Time
	refusedHeld     int

	// passed is the stored messages each relay acknowledged without a frame because the frame was
	// too large to relay (passTooLarge), which each get one WARN (relayPassedSet).
	passed relayPassedSet
}

// relayPassedSet is the stored messages the relays acknowledged without a frame, because the frame
// was too large to relay (sessionRelays.passTooLarge), by session, then by stream and sequence.
// The WARN for such a message is written once per listener process, also when a restart at the
// ack floor hands it back: the relay acknowledges it out of order, so while an earlier frame is
// unanswered it is above the floor, and a restart there delivers it again. The session is the
// first key because one stored message on a followed topic reaches the consumer of each session
// that follows it, and each such session gets its own WARN.
//
// Each start of a session's relay drops the entries its consumer can no longer hand back
// (prune): those at or below the ack floor the start read, and those of another stream. So the
// set holds, for each session, only the messages above the floor its relay last started from,
// and the ones passed since. A session whose relay never starts here again keeps its few
// entries. Such messages are rare: only a stored message within the frame's few hundred header
// bytes of the server's max payload is one.
type relayPassedSet struct {
	mu        sync.Mutex
	bySession map[string]map[relayPassed]struct{}
}

// relayPassed names, within one session's entries of relayPassedSet, a stored message a relay
// acknowledged without a frame: the stream's identity and the message's stream sequence.
type relayPassed struct {
	streamID string
	seq      uint64
}

// first records that sessionID's relay passed the message at seq on the stream streamID, and
// reports whether it was not recorded yet, which is when the caller writes the WARN.
func (s *relayPassedSet) first(sessionID, streamID string, seq uint64) bool {
	key := relayPassed{streamID: streamID, seq: seq}
	s.mu.Lock()
	defer s.mu.Unlock()
	passed, ok := s.bySession[sessionID]
	if !ok {
		if s.bySession == nil {
			s.bySession = map[string]map[relayPassed]struct{}{}
		}
		passed = map[relayPassed]struct{}{}
		s.bySession[sessionID] = passed
	}
	if _, logged := passed[key]; logged {
		return false
	}
	passed[key] = struct{}{}
	return true
}

// prune drops sessionID's entries that its consumer, started at start, can no longer hand back:
// those of another stream than start.StreamID, and those at or below start.AckFloor, which the
// consumer has every message acknowledged through.
func (s *relayPassedSet) prune(sessionID string, start bus.SessionConsumerStart) {
	s.mu.Lock()
	defer s.mu.Unlock()
	passed := s.bySession[sessionID]
	for key := range passed {
		if key.streamID != start.StreamID || key.seq <= start.AckFloor {
			delete(passed, key)
		}
	}
	if len(passed) == 0 {
		delete(s.bySession, sessionID)
	}
}

// relayCancelReason is why the loop cancelled a run. It is the cause the cancellation carries
// (context.WithCancelCause), which sets it atomically with the cancellation and propagates the
// set's own cause to every run under it, so the run's goroutine reads the reason from its context
// once it has returned, the line it writes then names it, and a person reading that line needs no
// source to hand. A run that finds its session no longer this listener's before the loop cancels
// it takes the reason from that lookup instead (sessionRelays.wanted, sessionRelays.relay). It is
// an unsigned integer over named constants rather than a distinct error per reason because this
// file already names its small sets that way (relayEvent, relayOutcome) and the zero value is a
// constant of the set.
type relayCancelReason uint32

const (
	// relayCancelUnknown: the context carries no cause of this set, which no cancellation of a
	// run or of the set leaves behind; the word keeps the log field readable rather than empty.
	relayCancelUnknown relayCancelReason = iota
	// relayCancelNotOurs: the session is no longer this listener's to relay, because it
	// registered again through another listener or its entry left consumer delivery. Its record
	// stands and so does its consumer, so the messages the run gives back go to that consumer's
	// next pull at once rather than after its ack wait.
	relayCancelNotOurs
	// relayCancelSessionGone: the session has no record in the cache, so no listener relays it
	// (sessionRelays.wanted). A clean stop (sessionDelivery.deleteAfterAnswer,
	// session_consumer_delete.go) and the session reaper (session.SessionReaper.DeleteConsumer)
	// each delete the session's consumer with the record they delete, which is where most relays
	// end, a clean stop being where most sessions end; the messages the run gives back are naked
	// into a consumer the server no longer holds, which drops them, and nothing reports that, a
	// nak being a publish the server answers nothing to. A record that lapsed out of the bucket
	// instead leaves the consumer standing with those messages on it for as long as it stands:
	// the reaper judges the records the cache holds, and a record whose bucket age is under the
	// gone horizon leaves that cache before a pass of it judges the session gone. A bucket this
	// listener creates keeps a record for 2 hours (session.BucketMaxAge), past the default
	// horizon (session.GoneHorizon), but one an older build created keeps a record five minutes
	// until ENVOY_SESSION_MAX_AGE raises it.
	// The sweep is what ends such a consumer, one pass after the record left the bucket
	// (sessionConsumerSweep), and the stream's inactive threshold
	// (bus.SessionConsumerInactiveThreshold) is the backstop behind the sweep; until one of them
	// takes it, the session is delivered those messages when it registers again, which is what a
	// laptop that slept through its heartbeats does. The cache reports a record deleted and one
	// lapsed the same way, so the hand-over line names both (relayHandOverLines).
	relayCancelSessionGone
	// relayCancelNewEpoch: the session registered with a new epoch, so a run starting at the ack
	// floor replaced this one.
	relayCancelNewEpoch
	// relayCancelListenerStopping: this listener is stopping, so every relay stops with it.
	relayCancelListenerStopping
	// relayCancelBindingLost: this task lost its machine's durable binding, so it relays nothing
	// until it holds the binding again.
	relayCancelBindingLost
)

// String is the word the log line carries for the reason.
func (r relayCancelReason) String() string {
	switch r {
	case relayCancelNotOurs:
		return "session_not_ours"
	case relayCancelSessionGone:
		return "session_gone"
	case relayCancelNewEpoch:
		return "new_epoch"
	case relayCancelListenerStopping:
		return "listener_stopping"
	case relayCancelBindingLost:
		return "binding_lost"
	default:
		return "unknown"
	}
}

// Error is the same word as String, so a reason is usable as the cause of a cancellation
// (context.WithCancelCause), which takes an error.
func (r relayCancelReason) Error() string { return r.String() }

// relayHandOverLines is what the one hand-over line of a run that lost its session says for the
// reason it lost it (relayCancelReason): whole once it has given the server back every message it
// held, failed when a nak of one of them, or the drain of its pull, did not reach the server
// (sessionRelays.release, bus.SessionPull.Release).
//
// A session whose record is gone gets lines of its own because no listener relays it
// (sessionRelays.wanted), so the messages the run gives back wait on its consumer instead of
// going to a next owner. What becomes of them turns on how the record went: a stop or a reap
// took the consumer with the record and the server drops the naks, while a record that lapsed
// leaves the consumer standing and the session is delivered those messages when it registers
// again (relayCancelSessionGone). The line names both, since the run has nothing to tell the
// two apart by and a sleeping laptop's line reads as loss otherwise. The other reasons leave
// the session's record and its consumer where they are, so the naks have the server deliver
// those messages to that consumer's next pull at once.
func relayHandOverLines(reason relayCancelReason) (whole, failed string) {
	if reason == relayCancelSessionGone {
		return "session relay stopped; the session has no record, so nothing relays it; the messages it held stand on the session's consumer, which delivers them when the session registers again, and nobody is delivered them where a stop or a reap deleted that consumer with the record",
			"session relay stopped; it could not give the server back every message it held, and the session has no record, so nothing relays it; the messages it held stand on the session's consumer, those it could not give back only once their ack wait passes, and nobody is delivered them where a stop or a reap deleted that consumer with the record"
	}
	return "session relay stopped; it gave the server back the messages it held, so they are delivered again at once rather than after the consumer's ack wait",
		"session relay stopped; it could not give the server back every message it held, and each one it did not is delivered again only after the consumer's ack wait"
}

// relayCancelledFor is why the run on ctx was cancelled, as the line a stopped run writes names
// it. A stop cancels the whole set's context (sessionRelays.stop), whose cause every run's
// context carries, so a run that returned before the loop reached stopAll still says that the
// listener is stopping.
func relayCancelledFor(ctx context.Context) relayCancelReason {
	reason, ok := context.Cause(ctx).(relayCancelReason)
	if !ok {
		return relayCancelUnknown
	}
	return reason
}

// relayRun is one start of a session's relay: it runs until it is stopped or replaced. A run whose
// session stops answering pauses (relayPaused) and goes on probing it.
type relayRun struct {
	sessionID string
	cancel    context.CancelCauseFunc
	// done is closed once the run's goroutine has returned.
	done chan struct{}
	// restartedAt is the mark (sessionDelivery.mark) the run's last successful restart at the ack
	// floor took before it read the session's topics and consumer, 0 before the first one
	// (relayRun.restartedBefore).
	restartedAt atomic.Uint64
	// resume carries, at most one at a time, the wakes the loop sent for the session's registrations
	// and edge role claims, as the highest of their marks (sessionDelivery.mark) not taken yet
	// (relayRun.wake): a run waiting to retry takes any instead of waiting its backoff out, and a
	// paused run one above the mark of the frame it paused on (sessionRelays.apply,
	// relayRun.waitRetry, relayRun.waitPause).
	resume chan uint64
	// pausedOn is the mark (relayFrame.sentMark) of the frame the run last paused on: the oldest
	// one the session had not answered when its receipt wait passed (relayNATS). Only the run's own
	// goroutine reads or writes it.
	pausedOn uint64
	// answered is set whenever the session answers a frame of the run and cleared each time the run
	// pauses, so the pause reads whether the session answered anything since the last one: the
	// backoff starts again from the first wait and the pause is logged as a new episode.
	answered atomic.Bool
	// listed is the session's consumer as the burst that started the run listed it
	// (sessionRelays.listed), which its first restart keeps without a call when it can
	// (bus.SessionConsumers.KeepListed); nil for a run started alone, and after that first restart.
	// listedAt is the mark taken before that list.
	listed   *jetstream.ConsumerInfo
	listedAt uint64
	// outstanding holds the run's frames awaiting done or nak, by token; unanswered holds, in the
	// order they were sent, its frames the session may not have answered yet. Both under
	// sessionRelays.framesMu.
	outstanding map[string]*relayFrame
	unanswered  []*relayFrame
	// lost is the last pull the run started, once that pull itself ended (pullEnded), lost with
	// its connection (relayReconnected) or failed (relayRetry): kept with the run's frames until
	// the run's next restart starts a pull, which forgets those frames and stops it (relayNATS),
	// or until the run returns, which hands them over when the run lost its session
	// (sessionRelays.relay, sessionRelays.handOver); nil otherwise. It is detached at once where
	// its connection is connected, and otherwise by the run's next restart once that connection
	// is back, before the restart reads the consumer (sessionRelays.restart), or by a hand-over.
	// Only the run's own goroutine reads or writes it.
	lost *bus.SessionPull
	// sentSeq orders this run's sends and is guarded by sessionRelays.framesMu.
	sentSeq uint64
	// exitMu orders the run's return against the loop's wakes. exiting is set under it once the
	// run returns, and a wake the loop sends after that is refused (relayRun.wake), so the loop starts
	// a run in its place; a wake sent before it is taken by the exit (relayRun.exit), which asks the
	// loop for that run. A registration heard while the run was returning is never lost.
	exitMu  sync.Mutex
	exiting bool
}

// wake has a run waiting to retry, or one paused on a frame sent before heard, restart at once: the
// session registered, or at the edge claimed a role, at heard, that registration's or claim's mark
// (sessionDelivery.mark). The run holds the highest mark of the wakes it has not taken yet
// (relayRun.resume), and its pause takes a wake only for a registration heard after the frame it
// paused on went out (waitPause), so a wake sent while the run relays ends the next pause only
// when the frame that pause is about went out before it. A wake sent before a restart that starts
// the run's pull is dropped (dropWake); one sent after that restart is kept, and ends the retry
// wait of a failure after it at once (waitRetry). It reports false, sending nothing, once the run
// is returning: the caller then starts a run in its place.
func (r *relayRun) wake(heard uint64) bool {
	r.exitMu.Lock()
	defer r.exitMu.Unlock()
	if r.exiting {
		return false
	}
	select {
	case waiting := <-r.resume:
		heard = max(heard, waiting)
	default:
	}
	// wake alone sends on resume, and only under exitMu, so once the waiting mark is taken the
	// buffer has room for the higher of the two.
	r.resume <- heard
	return true
}

// exit marks the run as returning, and reports the wake waiting for it, by its mark, if one is: a
// registration, or at the edge a role claim, the loop heard since the run last took a wake or its
// last restart started its pull (dropWake), for which no run would start otherwise.
func (r *relayRun) exit() (uint64, bool) {
	r.exitMu.Lock()
	defer r.exitMu.Unlock()
	r.exiting = true
	select {
	case heard := <-r.resume:
		return heard, true
	default:
		return 0, false
	}
}

// restartedBefore reports whether the run's last restart at the ack floor took its mark before
// heard, a registration's (sessionDelivery.mark), so the registration's new epoch restarts it: that
// restart may have read the session's topics and consumer, and the run sent frames, before the
// plugin subscribed the connection the registration names. A run that has not restarted yet reads
// both after, and so does one whose restart took its mark after heard, which every run that
// registration's own entry write started does: the loop can hear the registration only after such
// a run has restarted and sent frames, and a second restart would send the session every unacked
// message again and forget the frames it is answering.
func (r *relayRun) restartedBefore(heard uint64) bool {
	at := r.restartedAt.Load()
	return at != 0 && at < heard
}

// dropWake drops a wake that is waiting for the run, if one is. Its callers are the two pull
// restarts (sessionRelays.restart), each of which states why the wake it drops is owed nothing.
// A pause drops no wake as it begins: it weighs each wake by its mark (waitPause).
func (r *relayRun) dropWake() {
	select {
	case <-r.resume:
	default:
	}
}

// waitPause waits out a paused run's backoff, d, a wake whose mark is above from, the mark of the
// frame the run paused on (relayRun.pausedOn), or the end of the run. It reports whether the run
// goes on, and whether a wake ended the wait.
//
// A wake above from ends the pause at once, whether the loop sent it before the pause began, while
// the probe that paused waited for its receipt, or during the pause: the registration, or at the
// edge the role claim, came after that frame went out, which may have been before the session
// opened the relay subject the registration holds. A wake at or below from is taken and dropped:
// its registration came before the frame went out, so the frame went to the relay subject that
// registration holds and the session left it unanswered. That registration has had its probe, and a
// session that registers and never answers costs no restart of its consumer every receipt wait.
func (r *relayRun) waitPause(ctx context.Context, c clock.Clock, d time.Duration, from uint64) (goesOn, woken bool) {
	timer := c.NewTimer(d)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return false, false
		case heard := <-r.resume:
			if heard > from {
				return true, true
			}
		case <-timer.C():
			return true, false
		}
	}
}

// waitRetry waits out a run's retry backoff after a failed call or pull, d, a wake, or the end of
// the run, and reports whether the run goes on. It takes any wake sent since the run's last restart
// started its pull, one sent before the wait began included: a registration, or at the edge a role
// claim, heard while the failed call or pull ran restarts the run at once. A wake from before that
// restart is gone (dropWake), so it costs the run no step of its backoff. A pause takes only a wake
// heard after the frame it paused on (waitPause).
func (r *relayRun) waitRetry(ctx context.Context, c clock.Clock, d time.Duration) bool {
	timer := c.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-r.resume:
	case <-timer.C():
	}
	return true
}

// ended reports whether the run's goroutine has returned: it was stopped, or it may start again
// only at the session's next registration, or at the edge a role claim it makes through this listener.
func (r *relayRun) ended() bool {
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

// relayFrame is a frame a NATS relay sent and the session has not answered with done or nak.
type relayFrame struct {
	run    *relayRun
	acker  bus.SessionAcker
	sentAt time.Time
	// sentSeq orders frames of the run stamped with the same sentAt.
	sentSeq uint64
	// sentMark is the mark (sessionDelivery.mark) the frame took just before it was published
	// (publishFrame). A registration whose mark is above it may have opened the session's relay
	// subject only after the frame went out, so a pause on this frame ends at that registration's
	// wake (relayRun.waitPause).
	sentMark uint64
	// delivered is the message's delivery count, 1 the first, as the consumer reported it to the
	// pull that published the frame (bus.SessionMessage.Delivered, relayHeaderDelivered). The
	// count is the message's and not the reply's, so the frame carries it from publishFrame to
	// the nak onReply sends (relayNakDelayFor).
	delivered uint64
	// answered is set once the session sent any reply for the frame, or once NATS refused the
	// frame as too large to relay (publishFrame), under framesMu.
	answered bool
	// gapMark is the repository gap mark the frame carried (the owed mark publishFrame was given),
	// "" for a frame that carried none and for a stream retention gap. The relay clears the mark
	// when it publishes the frame; a nak means the session did not take it (a slow consumer, or the
	// socket withholding it on a replica with no fresh answer), so onReply re-marks the session by
	// this, and the mark is not lost to a frame that never reached the client.
	gapMark string
}

// relayEdgeInFlight is how many of a session's frames an edge listener's relay holds in flight,
// awaiting done or nak: its session consumers' MaxAckPending (bus.SessionConsumers.SetMaxAckPending),
// in place of bus.SessionConsumerMaxAckPending. A relay socket buffers what a client has not read
// yet (relaySocketPendingMsgs, relaySocketPendingBytes), so a restart at the ack floor sends a
// prompt client no more than its socket holds, however large the session's backlog.
const relayEdgeInFlight = 16

// startSessionRelays starts the relay of delivery's session consumers and makes it delivery's
// relay (sessionDelivery.relay). It relays nothing until setOwned(true).
//
// An edge listener's relay (cfg.edge set) takes its receipts under its own machine's receipt
// family (natsgrant.EdgeRelayReplyPrefix) and a nuid of its own rather than under a reply inbox:
// the session of an edge listener answers its frames over its relay socket, whose replica may be
// another machine's, and the edge's grant publishes every machine's receipts and subscribes only
// its own machine's, and no reply inbox (natsgrant.Edge). So the replica serving the socket
// publishes the client's receipt on the owner's subject, which the owner alone reads. Its
// consumers hold at most relayEdgeInFlight frames in flight; it is started before /v1 opens, so
// before any consumer is created.
func startSessionRelays(delivery *sessionDelivery, cfg listenerDeliveryHandlerConfig) (*sessionRelays, error) {
	inbox := delivery.consumers.NewInbox()
	if cfg.edge != nil {
		inbox = natsgrant.EdgeRelayReplyPrefix(cfg.machineID) + "." + nuid.Next()
		delivery.consumers.SetMaxAckPending(relayEdgeInFlight)
	}
	m := &sessionRelays{
		delivery:    delivery,
		cfg:         cfg,
		registry:    cfg.registry,
		sessions:    cfg.sessions,
		machineID:   cfg.machineID,
		logger:      cfg.logger,
		inbox:       inbox,
		replyPrefix: inbox + ".",
		pauseFirst:  relayPauseFirst,
		nakDelay:    relayNakDelay,
		pauseMax:    relayPauseMax,
		receiptWait: relayReceiptWait,
		loopDone:    make(chan struct{}),
		events:      map[string]relayNotice{},
		wake:        make(chan struct{}, 1),
		relays:      map[string]*relayRun{},
		restarts:    make(chan struct{}, relayRestartLimit),
		frames:      map[string]*relayFrame{},
	}
	m.reMark = m.reMarkWithheldGap
	if err := delivery.consumers.SubscribeReplies(inbox+".>", m.onReply); err != nil {
		return nil, err
	}
	m.ctx, m.cancel = context.WithCancelCause(context.Background())
	m.stopChange = cfg.sessions.OnChange(m.onChange)
	delivery.relay = m
	go m.loop()
	return m, nil
}

// clk returns the relay's clock, or the wall clock if none was set.
func (m *sessionRelays) clk() clock.Clock {
	if m.clock == nil {
		return clock.Real()
	}
	return m.clock
}

// setOwned records whether this task holds its machine's durable binding. Gaining it starts the
// relay of every session the cache holds for this machine, each restarted at its ack floor; losing
// it stops every relay.
func (m *sessionRelays) setOwned(owned bool) {
	if m == nil || m.owned.Swap(owned) == owned {
		return
	}
	m.logger.Info("session relays follow the durable binding", slog.Bool("relaying", owned))
	m.eventsMu.Lock()
	m.ownershipChanged = true
	m.eventsMu.Unlock()
	m.signal()
}

// registered implements sessionRelay: the session registered, or at the edge claimed a role through
// this listener, at heard, that registration's or claim's mark (sessionDelivery.mark). A relay that
// ended starts again; one that waits to retry, or paused on a frame sent before heard, starts again
// at once (relayRun.wake); and a new epoch restarts it at the ack floor, unless it restarted after
// heard (relayRun.restartedBefore).
func (m *sessionRelays) registered(sessionID string, epochChanged bool, heard uint64) {
	event := relayResume
	if epochChanged {
		event |= relayRestart
	}
	m.enqueue(sessionID, event, heard)
}

// onChange hears every change to a session's cached entry.
func (m *sessionRelays) onChange(sessionID string) {
	if m.owned.Load() {
		m.enqueue(sessionID, relayCheck, 0)
	}
}

// enqueue tells the loop event about sessionID, with heard, the mark of the registration or role
// claim it is for, or 0. The flags merge with those the loop has not taken yet, and the highest mark
// stays: a resume's as woke, a restart's as heard (relayNotice).
func (m *sessionRelays) enqueue(sessionID string, event relayEvent, heard uint64) {
	m.eventsMu.Lock()
	if m.events == nil {
		m.eventsMu.Unlock()
		return
	}
	notice := m.events[sessionID]
	notice.event |= event
	if event&relayResume != 0 {
		notice.woke = max(notice.woke, heard)
	}
	if event&relayRestart != 0 {
		notice.heard = max(notice.heard, heard)
	}
	m.events[sessionID] = notice
	m.eventsMu.Unlock()
	m.signal()
}

func (m *sessionRelays) signal() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// stop stops every relay and waits, within ctx, for the relay loop and every run to return; a run
// stopped while it pulls returns the messages it holds with a nak before it ends (release). When
// ctx ends first, stop warns and returns while that work still runs, so a run still going may
// then publish a frame, have one acked on the session's done reply (onReply) or nak what it
// holds. The session-consumer connection is drained after it (sessionDelivery.drain).
func (m *sessionRelays) stop(ctx context.Context) {
	if m == nil {
		return
	}
	m.stopChange()
	m.eventsMu.Lock()
	m.events = nil
	m.eventsMu.Unlock()
	m.cancel(relayCancelListenerStopping)
	if !closedWithin(ctx, m.loopDone) {
		m.logger.Warn("session relay loop still running at shutdown")
		return
	}
	if !m.runs.wait(ctx) {
		m.logger.Warn("session relays still running at shutdown")
	}
}

// loop applies the relay's events in order until the relay stops, and prunes the lapsed entries of
// the session cache every relayPruneInterval.
func (m *sessionRelays) loop() {
	defer close(m.loopDone)
	prune := time.NewTicker(relayPruneInterval)
	defer prune.Stop()
	for {
		select {
		case <-m.ctx.Done():
			m.stopAll(relayCancelListenerStopping)
			return
		case now := <-prune.C:
			// Each lapse it finds is a change, which onChange hears.
			m.sessions.PruneLapsed()
			m.pruneAdmissions(now)
			continue
		case <-m.wake:
		}
		m.eventsMu.Lock()
		events, ownershipChanged := m.events, m.ownershipChanged
		m.ownershipChanged = false
		if events == nil {
			// stop has begun; the cancellation it makes next ends the loop.
			m.eventsMu.Unlock()
			continue
		}
		m.events = map[string]relayNotice{}
		m.eventsMu.Unlock()
		if ownershipChanged {
			if !m.owned.Load() {
				m.stopAll(relayCancelBindingLost)
				continue
			}
			entries, err := m.sessions.List()
			if err != nil {
				m.logger.Warn("session relays could not list the session cache", slog.String("error", err.Error()))
			}
			// A session whose entry is not on consumer delivery and that has no relay to stop needs
			// nothing (wanted).
			for _, entry := range entries {
				if _, ok := events[entry.SessionID]; !ok && (entry.Delivery == session.DeliveryConsumer || m.relays[entry.SessionID] != nil) {
					events[entry.SessionID] = relayNotice{}
				}
			}
			m.listedAt = m.delivery.mark()
			m.listed = m.listConsumers()
		}
		for sessionID, notice := range events {
			m.apply(sessionID, notice)
		}
		m.listed = nil
	}
}

// apply makes sessionID's relay match its entry and notice: started when the session is this
// listener's to relay, stopped when it is not, started again when it registered or, at the edge, claimed a role
// here and the run ended or is returning on its own (relayRun.wake), restarted at the ack floor on
// a new epoch registered after the run's last restart (relayRun.restartedBefore), and otherwise
// woken with the mark of that registration or claim (relayNotice.woke), which restarts at once a
// run waiting out a retry, or a pause on a frame sent before that mark (relayRun.waitPause).
func (m *sessionRelays) apply(sessionID string, notice relayNotice) {
	event := notice.event
	run := m.relays[sessionID]
	if ours, why := m.wanted(sessionID); !ours {
		if run != nil {
			run.cancel(why)
			delete(m.relays, sessionID)
		}
		m.forgetRepositoryGap(sessionID)
		// A run of give-backs of a session that leaves ends unlogged: no mark write of it lands here.
		m.repositoryGapsMu.Lock()
		delete(m.givenBack, sessionID)
		m.repositoryGapsMu.Unlock()
		return
	}
	switch {
	case run == nil:
		m.start(sessionID, nil)
	case run.ended():
		if event&relayResume != 0 {
			m.start(sessionID, run.done)
		}
	case event&relayRestart != 0 && run.restartedBefore(notice.heard):
		run.cancel(relayCancelNewEpoch)
		m.start(sessionID, run.done)
	case event&relayResume != 0:
		if !run.wake(notice.woke) {
			// The run is returning on its own: a run in its place takes the registration.
			m.start(sessionID, run.done)
		}
	}
}

// pruneAdmissions forgets, as of now, the admission of each session the cache holds no entry of
// (session.SessionRegistry.Get) that this replica admitted more than edgeAdmissionGrace ago
// (edgeAdmissions.prune): a session that deregistered, or whose entry lapsed, keeps no list here.
// Every listener that is no edge records no admission, and this forgets nothing there.
func (m *sessionRelays) pruneAdmissions(now time.Time) {
	m.delivery.admissions.prune(now.Add(-edgeAdmissionGrace), func(sessionID string) bool {
		_, err := m.sessions.Get(sessionID)
		return err != nil
	})
}

// stopAll stops every relay, each cancelled for reason: the listener is stopping, or the machine's
// durable binding went. Each caller names its own, so the line a stopped run writes says which
// happened.
func (m *sessionRelays) stopAll(reason relayCancelReason) {
	for sessionID, run := range m.relays {
		run.cancel(reason)
		delete(m.relays, sessionID)
	}
}

// wanted reports whether this listener relays sessionID: it holds its machine's durable binding,
// and the session's entry records consumer delivery and names this machine. The reason it
// answers beside that is why the relay of a session it does not want is cancelled, taken from
// the very lookup that decided it rather than from a second one, which the session could have
// changed under; it is relayCancelUnknown for a session this listener does relay.
func (m *sessionRelays) wanted(sessionID string) (bool, relayCancelReason) {
	if !m.owned.Load() {
		return false, relayCancelBindingLost
	}
	// Get answers nats.ErrKeyNotFound and nothing else: the cache holds no record of the
	// session, or holds one the bucket's maximum age has passed (session.SessionRegistry.Get).
	entry, err := m.sessions.Get(sessionID)
	if err != nil {
		return false, relayCancelSessionGone
	}
	if entry.Delivery != session.DeliveryConsumer || entry.MachineID != m.machineID {
		return false, relayCancelNotOurs
	}
	return true, relayCancelUnknown
}

// listConsumers reads every session consumer at once (bus.SessionConsumers.ListSessionConsumers)
// for the relays that gaining the durable binding starts together, so a relay whose consumer a
// restart would keep unchanged starts pulling with no call of its own (sessionRelays.restart). It
// returns nil when the list fails, and each relay then reads its own consumer; a list the NATS
// user may not make is logged once.
func (m *sessionRelays) listConsumers() map[string]*jetstream.ConsumerInfo {
	ctx, cancel := m.clk().WithTimeout(m.ctx, sessionConsumerCallTimeout)
	defer cancel()
	listed, err := m.delivery.consumers.ListSessionConsumers(ctx)
	switch {
	case err == nil:
		// The list is one of the session consumers' calls, which only a listener that gives
		// consumer delivery may make, so its answer says this one does (the task relay waits on it).
		m.delivery.markConsumerGrantHeld()
		return listed
	case consumerGrantRefused(err):
		if !m.listRefusedLogged {
			m.listRefusedLogged = true
			m.logger.Warn("the NATS user may not list session consumers; each relay reads its own consumer at the listener's start", slog.String("error", err.Error()))
		}
	default:
		m.logger.Warn("session relays could not list the session consumers; each relay reads its own", slog.String("error", err.Error()))
	}
	return nil
}

// start starts a run of sessionID's relay, once the run it replaces, previous, has returned. A run
// started by the burst of gaining the durable binding takes the session's listed consumer.
func (m *sessionRelays) start(sessionID string, previous <-chan struct{}) {
	ctx, cancel := context.WithCancelCause(m.ctx)
	run := &relayRun{sessionID: sessionID, cancel: cancel, done: make(chan struct{}), resume: make(chan uint64, 1), listed: m.listed[sessionID], listedAt: m.listedAt}
	delete(m.listed, sessionID)
	m.relays[sessionID] = run
	m.runs.Go(func() {
		defer close(run.done)
		// A run replaced is always stopped first, so it returns promptly; the wait keeps two pulls
		// of one consumer from overlapping.
		if previous != nil {
			<-previous
		}
		m.relay(ctx, run)
		if heard, woken := run.exit(); woken && ctx.Err() == nil {
			// The loop heard a registration while the run returned on its own.
			m.enqueue(sessionID, relayResume, heard)
		}
	})
}

// relay runs one session's relay until it stops or loses ownership. It restarts at the ack
// floor after a failed call or pull, with a wait that doubles from relayRetryFirst to relayRetryMax.
// A registration or an edge role claim through this listener can cut that wait short.
// After a pause, the wait doubles from pauseFirst to pauseMax. Only a registration or claim heard
// after the frame it paused on went out can cut that wait short (relayRun.waitPause).
//
// A pull the connection's reconnect ended, or a restart's call lost with its connection
// (relayReconnected: pullEnded, restartFailed), waits for neither: the relay restarts at the
// session's ack floor at once, and the wait a run's earlier failures had raised starts again from
// relayRetryFirst, since a request lost with its connection says nothing about the session or its
// consumer. Without that, a run that had met a handful of failures would cost its session
// relayRetryMax, 30 s, at every later reconnect.
//
// A run that returns holding a pull that itself ended, lost with its connection or failed, with
// its frames (relayRun.lost), hands them over when it lost its session, as a run that loses its
// session while it pulls does (relayNATS, handOver): it was cancelled, or it found the session no
// longer this listener's. Any other return forgets the frames and stops the pull, which leaves
// their messages to their ack wait, as a pull that ends for a reason of the run's own does
// (forget).
//
// The pause is logged once an episode: the line is written for the first pause since the session
// last answered a frame, not for each probe that found it silent again. A pause a registration
// cut short is logged once an episode too, with the backoff it cut short.
func (m *sessionRelays) relay(ctx context.Context, run *relayRun) {
	defer func() {
		if run.lost == nil {
			return
		}
		if ctx.Err() != nil {
			m.handOver(run, run.lost, relayCancelledFor(ctx))
		} else {
			m.forget(run)
			run.lost.Stop()
		}
		run.lost = nil
	}()
	retry, pause, paused, resumed := relayRetryFirst, m.pauseFirst, false, false
	for {
		outcome := m.relayNATS(ctx, run)
		switch outcome {
		case relayEnded:
			return
		case relayReconnected:
			retry = relayRetryFirst
		case relayPaused:
			if run.answered.Swap(false) {
				// The session answered a frame since the last pause: this one is a new episode.
				pause, paused, resumed = m.pauseFirst, false, false
			}
			if !paused {
				paused = true
				m.logger.Info("session relay paused: the session answered no frame within the receipt wait; it sends again after the pause backoff, or at once at a registration of the session, or at the edge a role claim, heard after the frame it paused on went out",
					slog.String("session_id", run.sessionID),
					slog.String("receipt_wait", m.receiptWait.String()),
					slog.String("backoff", pause.String()))
			}
			goesOn, woken := run.waitPause(ctx, m.clk(), pause, run.pausedOn)
			if !goesOn {
				return
			}
			if woken && !resumed {
				resumed = true
				m.logger.Info("session relay resumed: the session registered, or at the edge claimed a role, after the frame the relay paused on went out, so it sends again at once rather than after the pause backoff",
					slog.String("session_id", run.sessionID),
					slog.String("backoff", pause.String()))
			}
			pause = min(pause*2, m.pauseMax)
		case relayRetry:
			if !run.waitRetry(ctx, m.clk(), retry) {
				return
			}
			retry = min(retry*2, relayRetryMax)
		}
		if ours, why := m.wanted(run.sessionID); !ours {
			// A run that holds a lost pull here has lost its session as surely as a cancelled
			// one: the loop cancels it for the same reason a moment later (apply, stopAll), and a
			// run that returned with no hand-over would leave every message it holds to its ack
			// wait. So it hands them over now, naming the reason the lookup gave.
			if run.lost != nil && ctx.Err() == nil {
				m.handOver(run, run.lost, why)
				run.lost = nil
			}
			return
		}
	}
}

// restart restarts the session's consumer at its ack floor with its current filter and starts
// pulling it. A pull of nil comes with the outcome to return: relayEnded when the relay was stopped
// or pauses (the session has no consumer, which its next registration creates, or the grant does
// not carry session consumers), relayRetry otherwise.
//
// A restart that read the floor and then failed, its delete or its create, leaves the consumer's
// start pending (bus.SessionConsumers.RestartAtFloor): the retry creates a consumer it finds
// missing at that start rather than pausing, and so does a registration's create meanwhile, so no
// restart loses the session's position. Only a consumer missing with no start pending (never
// created, or removed after its inactive threshold) pauses the relay until the next registration.
//
// The restart reads the session's stored topics from the bucket under the session's lock, as an
// unsubscribe reads them before it writes the filter, and a registration holds that lock from the
// filter it sets, on the plan it is about to store, through that plan's write (registerPass): so
// the restart never reads the row between a registration's filter and that registration's write,
// and the filter it writes is the row as the bucket held it when it read it under that lock. The
// lock orders only this listener's calls, so the write is fenced on the row it was built from
// against a registration made on another listener (storedFilter, settleFilter). The restart takes
// its mark (sessionDelivery.mark) first, under the lock, and records it once it succeeds
// (relayRun.restartedAt).
// Each branch starts its call budget (relayRestartCallBudget) on the relay's clock after taking
// the session's lock.
//
// The first restart of a run the burst of gaining the durable binding started has the session's
// consumer as that burst listed it (relayRun.listed): when the restart would keep it unchanged
// (bus.SessionConsumers.KeepListed), the relay takes no turn and sends no call before it pulls,
// and its mark is the one taken before that list (relayRun.listedAt).
func (m *sessionRelays) restart(ctx context.Context, run *relayRun) (bus.SessionConsumerStart, *bus.SessionPull, relayOutcome) {
	sessionID := run.sessionID
	if listed := run.listed; listed != nil {
		run.listed = nil
		unlock := m.delivery.locks.lock(sessionID)
		callCtx, cancel := m.clk().WithTimeout(ctx, relayRestartCallBudget())
		defer cancel()
		filter, _, ok := m.storedFilter(callCtx, sessionID)
		if !ok {
			unlock()
			return bus.SessionConsumerStart{}, nil, relayRetry
		}
		// A keep sends no call at all (bus.SessionConsumers.KeepListed): nothing of this filter
		// lands on the server, so there is nothing for a fence to hold. A restart the row moved
		// under is the one below.
		start, kept, err := m.delivery.consumers.KeepListed(callCtx, sessionID, filter, listed)
		unlock()
		if err == nil && kept {
			run.restartedAt.Store(run.listedAt)
			var pull *bus.SessionPull
			if pull, err = m.delivery.consumers.Pull(callCtx, sessionID); err == nil {
				// Once the pull has started, an earlier registration is already reflected: it
				// wrote its row before this restart read the session's stored topics under the
				// session's lock, or made its own consumer calls under that lock after the
				// restart's. So its wake is dropped, and a retry after a later failure has nothing
				// to start at once for: kept, it ended the next failure's retry wait at once, and
				// the failure after that waited the doubled backoff in full.
				run.dropWake()
				return start, pull, relayRetry
			}
		}
		if err != nil {
			return m.restartFailed(ctx, sessionID, err)
		}
	}
	// The restart takes a turn (relayRestartLimit) first and its session's lock second, and only
	// then starts its calls' timeout, so the time it waited in line times nothing out. A
	// registration takes no turn, only the lock, so its consumer calls never wait behind the
	// restarts waiting for one.
	select {
	case m.restarts <- struct{}{}:
	case <-ctx.Done():
		return bus.SessionConsumerStart{}, nil, relayEnded
	}
	defer func() { <-m.restarts }()
	unlock := m.delivery.locks.lock(sessionID)
	at := m.delivery.mark()
	callCtx, cancel := m.clk().WithTimeout(ctx, relayRestartCallBudget())
	defer cancel()
	filter, revision, ok := m.storedFilter(callCtx, sessionID)
	if !ok {
		unlock()
		return bus.SessionConsumerStart{}, nil, relayRetry
	}
	// A pull of the run that itself ended and that the run keeps (relayRun.lost) is detached
	// here, on its connection once that is connected, before RestartAtFloor reads the consumer.
	// A reconnect subscribes the kept pull's inbox again on the new connection, so a pull request
	// of it the server still holds can take a message again. Detached before the read, a message
	// it took is queued in the pull and awaits an ack at the server when the restart reads the
	// consumer, so the restart sees it in NumAckPending and creates the consumer again at its
	// floor, which delivers it again at once; taken after the read, where the restart keeps the
	// consumer, it would be dropped by the Stop that gives the kept pull up (relayNATS) and wait
	// out its ack wait. The wait for the connection is the one RestartAtFloor's read makes anyway,
	// within the same callCtx. One that ends first detaches nothing: the read then fails on the
	// same ctx, and the run keeps the pull for a later restart or a hand-over. A pull whose
	// connection was closed is not detached either: no reconnect subscribes its inbox again. The
	// detach's error is not read here: a hand-over's Release answers it. The keep of a listed
	// consumer above needs none of this: it is the run's first restart, before any pull of it ended.
	if run.lost != nil && run.lost.WaitConnected(callCtx) {
		_ = run.lost.Detach()
	}
	start, err := m.delivery.consumers.RestartAtFloor(callCtx, sessionID, filter)
	// A restart the server answered with a refusal left no filter of this row on the consumer; a
	// restart whose answer did not come back may have created it on that filter, so it is settled
	// against the bucket's newest row like one that answered (consumerCallAnswered).
	if err == nil || !consumerCallAnswered(err) {
		m.settleFilter(callCtx, sessionID, revision)
	}
	unlock()
	if err == nil {
		run.restartedAt.Store(at)
		var pull *bus.SessionPull
		if pull, err = m.delivery.consumers.Pull(callCtx, sessionID); err == nil {
			// Once the pull has started, an earlier registration is already reflected, as after
			// the keep above, so its wake is dropped.
			run.dropWake()
			return start, pull, relayRetry
		}
	}
	return m.restartFailed(ctx, sessionID, err)
}

// relayRestartCallBudget bounds a relay restart's consumer calls: sessionConsumerCallTimeout, or
// storeRequestWait in a test build that set storeRequestWaitBuild (storeRequestWaitOr), the wait
// that build gives a registration's own consumer call too.
func relayRestartCallBudget() time.Duration {
	return storeRequestWaitOr(sessionConsumerCallTimeout)
}

// storedFilter is the filter of sessionID's consumer for its stored interest topics, with the KV
// revision of the interest row it was built from, read within ctx under the session's lock, which
// the caller holds; false, logged, when they cannot be read.
//
// The row is read from the bucket and not from the watched cache (storedTopics): a registration
// on another listener may have added a topic this listener's watch has not delivered
// yet, and a restart filtering on the cached row would drop a topic that registration was
// answered 200 for while keeping the consumer's position, at the cost fenceFilterWrite's doc
// states. The revision is what the write of this filter is fenced on (settleFilter).
//
// The read waits within ctx for a reconnecting main connection (bus.BoundedOn, through
// storedTopics' RefreshAt): the session-consumer connection reconnects on its own, so the restart
// its reconnect starts can come while the main connection is still reconnecting.
func (m *sessionRelays) storedFilter(ctx context.Context, sessionID string) ([]string, uint64, bool) {
	topics, revision, err := storedTopics(ctx, m.registry, sessionID)
	if err != nil {
		m.logger.Warn("session relay could not read the session's interests; retrying", slog.String("session_id", sessionID), slog.String("error", err.Error()))
		return nil, 0, false
	}
	if m.delivery.afterStoredRowRead != nil {
		m.delivery.afterStoredRowRead()
	}
	filtered, err := m.delivery.storedRowFilter(ctx, m.registry, sessionID, topics)
	if err != nil {
		m.logger.Warn("session relay could not filter the session's stored interests; retrying", slog.String("session_id", sessionID), slog.String("error", err.Error()))
		return nil, 0, false
	}
	return filtered, revision, true
}

// settleFilter holds a restart's filter write to the interest row it was built from: wrote is the
// KV revision of that row, and while the bucket answers a higher one the consumer's filter is set
// again from the newest row (fenceFilterWrite), since the restart's write may be an older row's
// filter over the one a registration on another listener set. The correction is a filter update
// and no second restart: the consumer the restart left keeps the position it has, which is where
// the restart put it.
//
// The caller holds the session's lock, as it does for the restart's own call, so the corrections
// are ordered with every other consumer call this listener makes for the session, and each one
// is the step every writer of the stored row's filter takes (storedFilterStep): a consumer gone
// by the time a correction is sent is left to the session's next registration, as the restart
// itself leaves it. A restart whose answer did not come back is settled here too, since it may
// have created the consumer on the filter it carried (restart, consumerCallAnswered).
func (m *sessionRelays) settleFilter(ctx context.Context, sessionID string, wrote uint64) {
	// The restart's own write is this fence's first pass: it is made, or may have been made,
	// before the fence runs, so that pass answers it as the write it is (filterWriteLanded) and
	// sends nothing, and the passes after it correct it from the bucket's newest row.
	restart := true
	fenceFilterWrite(ctx, m.logger, m.registry, sessionID, filterAfterRestart, func() (uint64, filterWriteOutcome) {
		if restart {
			restart = false
			return wrote, filterWriteLanded
		}
		// Each failure is logged where it is met; a relay restart has no client to answer.
		revision, outcome, _ := m.delivery.storedFilterStep(ctx, m.registry, sessionID, filterAfterRestart)
		return revision, outcome
	})
}

// restartFailed is the outcome of a restart (sessionRelays.restart) whose call or pull failed
// with err. A call lost with its connection (bus.ErrRequestLostWithConnection) restarts at once,
// as a pull lost that way does (pullEnded): the call is sent again on the connection that came
// back, and the backoff a failure of the session's own would earn says nothing about it.
func (m *sessionRelays) restartFailed(ctx context.Context, sessionID string, err error) (bus.SessionConsumerStart, *bus.SessionPull, relayOutcome) {
	switch {
	case ctx.Err() != nil:
		return bus.SessionConsumerStart{}, nil, relayEnded
	case errors.Is(err, bus.ErrSessionConsumerNotFound) || errors.Is(err, bus.ErrNoSessionConsumerName):
		m.logger.Info("session relay paused: the session has no consumer; its next registration creates one", slog.String("session_id", sessionID))
		return bus.SessionConsumerStart{}, nil, relayEnded
	case errors.Is(err, bus.ErrRequestLostWithConnection):
		m.logger.Info("session relay restart lost a call with its connection; restarting at the ack floor at once", slog.String("session_id", sessionID), slog.String("error", err.Error()))
		return bus.SessionConsumerStart{}, nil, relayReconnected
	case consumerGrantRefused(err):
		m.delivery.refused(sessionID, err)
		return bus.SessionConsumerStart{}, nil, relayEnded
	default:
		m.logger.Warn("session relay could not restart the session's consumer; retrying", slog.String("session_id", sessionID), slog.String("error", err.Error()))
		return bus.SessionConsumerStart{}, nil, relayRetry
	}
}

// relayNATS restarts a NATS session's consumer at its ack floor and publishes each message it pulls
// as a frame on the session's relay subject, in stream order, with up to the consumer's
// MaxAckPending in flight. It pauses, sending nothing more, once the oldest frame the session has
// not answered has waited the receipt wait (receiptWait), and records that frame's mark as the one
// the run paused on (relayRun.pausedOn): the frames in flight are left to their ack wait, and the
// relay starts again at the ack floor after its pause backoff, or at a registration of the session
// heard after that frame went out, whichever comes first (sessionRelays.relay, relayRun.waitPause),
// so the messages it was sending reach a session that was only slow without waiting for a
// registration.
//
// A pull lost with its connection (bus.ErrSessionPullReconnected) ends at that connection event,
// without waiting for a pull stall, and returns relayReconnected (pullEnded).
//
// A frame NATS refuses as past the server's max payload (bus.ErrTooLarge) is refused again at
// every send: the frame adds its headers to a stored message that fits the limit alone. The
// relay acknowledges that message, logs one WARN and goes on to the next message, which carries
// the Envoy-Gap header, and the Envoy-Gap-Reason header, the refused frame carried, if any
// (passTooLarge). A restart at the ack floor would only meet the same refusal and hold back every
// later message of the session. Any other failed publish restarts at the ack floor.
func (m *sessionRelays) relayNATS(ctx context.Context, run *relayRun) relayOutcome {
	sessionID := run.sessionID
	// An edge listener relays a session only on the projects of the token it admitted the
	// session's registration or role claim on, which it holds in memory (edgeAdmissions) and never
	// reads back from the session's record. A session no registration or claim of reached this
	// listener since it started - one this replica's restart forgot, one whose record names this
	// machine and was written by neither here, or one whose admission was forgotten after its entry
	// left the cache (pruneAdmissions) - is relayed nothing, and its messages wait in its consumer
	// until it registers or claims a role through this listener, which records the admission and
	// starts the relay again (apply).
	if m.repositories != nil {
		if _, admitted := m.delivery.admissions.of(sessionID); !admitted {
			m.logger.Info("edge relay holds the session's messages in its consumer until the session registers or claims a role through this listener",
				slog.String("session_id", sessionID))
			return relayEnded
		}
	}
	start, pull, outcome := m.restart(ctx, run)
	if pull == nil {
		return outcome
	}
	// A pull that itself ended (relayRun.lost) is given up once a restart has started this one:
	// this pull has published nothing yet, so every frame the run holds is the ended pull's, and
	// the restart at the ack floor delivers their messages again. A restart that failed, and the
	// retry wait after it, kept them, so a run that lost its session meanwhile handed them over
	// (sessionRelays.relay).
	if run.lost != nil {
		m.forget(run)
		run.lost.Stop()
		run.lost = nil
	}
	// A run whose context was cancelled lost its session: the session was deregistered or
	// reaped, it moved to another listener, the machine's durable binding was lost, the listener
	// is stopping, or a new epoch replaced the run. Such a run returns everything it holds
	// (handOver). One whose pull itself ended (endedByPull), lost with its connection or failed,
	// keeps the pull and its frames, since the run can still lose its session before its next
	// restart starts a pull (relayRun.lost, sessionRelays.relay); one that ended for any other
	// reason of its own - a pause, the session having answered no frame within the receipt wait,
	// the stream's identity unread, a frame it could not publish, a message too large to relay
	// that it could not acknowledge - leaves them where they are.
	endedByPull := false
	defer func() {
		if ctx.Err() == nil {
			if endedByPull {
				// A kept pull whose connection is connected is detached at once
				// (bus.SessionPull.Detach), which takes its interest away as Stop would and keeps
				// what nats.go held unread for a hand-over. A pull request of this pull the server
				// still holds could otherwise take a message stored while the restart keeps the
				// consumer, and that message would wait out its ack wait once the restart stops
				// this pull: a reconnect in place subscribes the pull's inbox again on the new
				// connection, and a pull that stalled can still have its request standing at the
				// server. The detach's error is not read here: a hand-over's Release answers it.
				//
				// A pull whose connection is not connected - its next pull request refused while
				// nats.go reconnects, a stall, or a connection event that left the connection
				// down - is kept subscribed instead. nats.go sends no unsubscribe while it
				// reconnects and keeps the subscription, which the reconnect subscribes again on
				// the new connection, and the drain then ends on the client alone (nats.go v1.55.0
				// nats.go:5626-5637, 6179-6212, 5539-5542). Detached there, the pull would leave
				// the server a subscription on an inbox nobody reads until that connection dropped
				// again, and a reconnect longer than the wait Detach gives the drain would fail
				// the detach, a failure Detach keeps, so a run that then lost its session would
				// write the failed hand-over line although it gave every message back. Kept
				// subscribed, the pull is detached on the connection that came back by the next
				// restart, before that restart reads the consumer (sessionRelays.restart), so a
				// message a pull request of it the server still holds took on that connection
				// awaits an ack at the read and is delivered again at once; or it is detached
				// there by a hand-over.
				// The restart that starts the next pull then stops it (run.lost.Stop above).
				if pull.Connected() {
					_ = pull.Detach()
				}
				run.lost = pull
				return
			}
			m.forget(run)
			pull.Stop()
			return
		}
		m.handOver(run, pull, relayCancelledFor(ctx))
	}()
	if start.StreamID == "" {
		m.logger.Warn("session relay could not read the stream's identity; retrying", slog.String("session_id", sessionID), slog.String("error", bus.ErrNoStreamID.Error()))
		return relayRetry
	}
	// gapReason names the gap the next frame marks, "" for the stream's retention gap
	// (relayHeaderGapReason). owed is the mark the next frame carries for GitHub events withheld
	// with no frame sent after them, which the frame clears once it is published
	// (repositoryGapSent), "" for none: the events are acknowledged, so the stream's start says
	// nothing of them. It is the mark this run noted for an event it withheld, and before each
	// frame that owes none, the mark this listener's copy of the session's entry carries
	// (owedRepositoryGap): one an earlier run of the session wrote and sent no frame after, or one
	// another relay of the session wrote while this run is live, as two relays of one session run
	// while it moves, which rides the first frame after the copy shows it. carried is the last
	// mark a frame of this run carried, which the run does not take from the copy again: the copy
	// can trail the clear, and the session would be sent the same gap notice twice.
	streamID, gap, gapReason, owed, carried := start.StreamID, start.Gap, "", "", ""
	// The start read the consumer's ack floor, so the passed messages the consumer cannot hand
	// back any more leave the set here (relayPassedSet.prune).
	m.passed.prune(sessionID, start)
	for {
		next := ctx
		cancelNext := context.CancelFunc(func() {})
		if deadline, sent, waiting := m.receiptDeadline(run); waiting {
			c := m.clk()
			if !c.Now().Before(deadline) {
				run.pausedOn = sent
				return relayPaused
			}
			next, cancelNext = c.WithDeadline(ctx, deadline)
		}
		msg, err := pull.Next(next)
		cancelNext()
		if err != nil {
			if ctx.Err() != nil {
				return relayEnded
			}
			if errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			endedByPull = true
			return m.pullEnded(sessionID, err)
		}
		// At the edge a GitHub event reaches the session only while a fresh answer of its
		// token's projects names the repository the event itself names (relayVerdict). One that
		// does not is acknowledged undelivered and counted, and while no such answer can be read
		// the session's next frame carries the gap mark, since the events withheld then are ones
		// the session may have been owed, with the reason repository_withheld; a retention gap
		// the same frame already marks keeps no reason, since it lost more. Such an event is
		// acknowledged only once the session's entry carries the mark (noteRepositoryGap): an
		// entry that could not be marked has the event given back to the server, as takeOverFrame
		// gives back a frame whose copy did not store, so a redelivery marks the entry and a move
		// or a restart before the session's next frame still sends the mark.
		verdict := m.edgeWithholds(sessionID, msg)
		switch verdict.action {
		case frameHold:
			// A frame of a session this replica admitted no registration of is left
			// unacknowledged, for the consumer to deliver it again once the session registers
			// here; never acknowledged away.
			continue
		case frameAnswerUnknown:
			mark, err := m.noteRepositoryGap(ctx, sessionID)
			if err != nil {
				m.giveBackWithheld(sessionID, msg, err)
				continue
			}
			if !gap {
				gapReason = relayGapRepositoryWithheld
			}
			gap, owed = true, mark
			m.acknowledgeWithheld(sessionID, msg, verdict.reason)
			continue
		case frameDrop:
			m.endGiveBacks(sessionID, verdict)
			m.acknowledgeWithheld(sessionID, msg, verdict.reason)
			continue
		}
		// A role message whose role another session holds, or none does, is copied to the role's
		// kept lane rather than sent (takeOverFrame); a gap the restart named stays on the next
		// frame this run sends.
		if m.takeOverFrame(ctx, sessionID, msg) {
			continue
		}
		if owed == "" {
			if mark := m.owedRepositoryGap(sessionID); mark != "" && mark != carried {
				owed = mark
				if !gap {
					gap, gapReason = true, relayGapRepositoryWithheld
				}
			}
		}
		m.endGiveBacks(sessionID, verdict)
		if err := m.publishFrame(ctx, run, msg, streamID, gap, gapReason, owed); err != nil {
			// A frame too large to relay is passed even when the run is ending, so its message is
			// acknowledged and not left unsettled.
			if errors.Is(err, bus.ErrTooLarge) {
				if !m.passTooLarge(run, msg, streamID, err) {
					return relayRetry
				}
				// No frame went out, so the gap, if any, goes on the next one, with its reason
				// and the repository gap mark it owes.
				continue
			}
			if ctx.Err() != nil {
				return relayEnded
			}
			m.logger.Warn("session relay could not publish a frame; restarting at the ack floor", slog.String("session_id", sessionID), slog.String("error", err.Error()))
			return relayRetry
		}
		if owed != "" {
			// owed is set only together with gap (the frameAnswerUnknown case and the
			// owedRepositoryGap adoption above), so a frame carrying a gap mark clears that mark as
			// sent and becomes the one carried onto the next frame that owes none.
			m.repositoryGapSent(ctx, sessionID, owed)
			carried = owed
		}
		gap, gapReason, owed = false, "", ""
	}
}

// handOver gives back to the server every message run holds, the frames it published and what
// pull holds that it had not read, once run lost its session for reason, and writes the run's one
// hand-over line, which names reason and says whether every message reached the server
// (relayHandOverLines). pull is the run's current pull (relayNATS) or the one that itself ended
// (relayRun.lost).
func (m *sessionRelays) handOver(run *relayRun, pull *bus.SessionPull, reason relayCancelReason) {
	// The pull is detached before anything is naked. A pull the run gives up can still have a
	// pull request standing at the server, so a nak sent while that pull is subscribed can be
	// delivered straight back into the pull this run is giving up; its drain queues the message
	// and the Release below naks it again, so the next owner gets it once more, as a further
	// delivery and behind messages of higher sequences. Detached, the pull has no interest left
	// and the frames reach the session's next owner, where it has one, in the order they are
	// naked. TestSessionConsumerRelayLosingItsSessionReturnsEveryMessageItHoldsInStreamOrder
	// holds that order. The detach's error is not read here: Release calls Detach again, which
	// answers the same result, and joins it into the error it returns.
	_ = pull.Detach()
	// Every frame the run published was read from the pull's queue before anything still in it,
	// so the frames are naked first and the queue after, each in the order it was sent or queued.
	returned, err := m.release(run)
	fromPull, pullErr := pull.Release()
	returned += fromPull
	// What the line says depends on the reason, because a session with no record is delivered
	// these messages only when it registers again, and not at all where the delete that took the
	// record took its consumer: the line for every other reason promises the delivery of a next
	// pull that neither case makes (relayHandOverLines).
	whole, failed := relayHandOverLines(reason)
	// The run writes its hand-over line itself rather than the loop that cancels it: only once
	// the run's goroutine has given the messages back is it true that this listener relays the
	// session no more, so a reader, and a test waiting for the hand-over, can order on it. One
	// line per run that lost its session while it held a pull, the one it pulled or one that
	// itself ended (relayRun.lost), so a listener that stops writes one for each session it held a
	// pull for; a run that lost its session before its first pull opened, or while it waited out
	// a pause, or a retry with no ended pull, held nothing and writes none.
	//
	// The logger stamps every line with the machine id of the process it runs in; the
	// relay_machine_id field is the relay set's own, which a test rig names apart from its logger,
	// and a second machine_id key in one record would leave a reader to guess which won.
	if err := errors.Join(err, pullErr); err != nil {
		m.logger.Warn(failed,
			slog.String("session_id", run.sessionID),
			slog.String("relay_machine_id", m.machineID),
			slog.String("reason", reason.String()),
			slog.Int("returned", returned),
			slog.String("error", err.Error()))
		return
	}
	m.logger.Info(whole,
		slog.String("session_id", run.sessionID),
		slog.String("relay_machine_id", m.machineID),
		slog.String("reason", reason.String()),
		slog.Int("returned", returned))
}

// noteRepositoryGap records that sessionID is owed the gap mark of a GitHub event the edge
// withholds while no fresh repository answer stands, until a frame carrying a gap mark is
// published (repositoryGapSent), and answers the mark: on the session's entry first, which the
// next listener to relay the session reads after a move or a restart
// (session.SessionEntry.RepositoryGap), then in this process. The mark is a new id for
// every withheld event, so the clear after a frame removes the mark that frame carried alone: a
// mark written since, by this relay or by another relay of the session, as two relays of one
// session run while it moves, stays on the entry for a later frame. A relay that adopted the
// entry's mark (owedRepositoryGap) and clears it after its frame therefore never clears the mark
// of an event another relay withheld later. The entry is read from the bucket for the write, within
// repositoryGapWriteTimeout of ctx (session.SessionRegistry.SetRepositoryGap), not judged from
// this listener's copy, which can trail a clear another listener made. A write that
// failed or did not answer in time, and an entry the bucket does not hold, are the error, and
// nothing is noted: the caller gives the event back (giveBackWithheld), since a mark this process
// alone kept would be lost with a move.
func (m *sessionRelays) noteRepositoryGap(ctx context.Context, sessionID string) (string, error) {
	mark := id.New()
	writeCtx, cancel := m.clk().WithTimeout(ctx, repositoryGapWriteTimeout)
	defer cancel()
	if err := m.sessions.SetRepositoryGap(writeCtx, sessionID, mark); err != nil {
		return "", err
	}
	m.repositoryGapsMu.Lock()
	given := m.givenBack[sessionID]
	delete(m.givenBack, sessionID)
	if m.repositoryGaps == nil {
		m.repositoryGaps = map[string]string{}
	}
	m.repositoryGaps[sessionID] = mark
	m.repositoryGapsMu.Unlock()
	if given > 0 {
		m.logger.Info("edge listener recorded a gap mark on the session's entry again, after giving back the GitHub events it withheld while the entry could not record one",
			slog.String("session_id", sessionID), slog.Int("given_back", given))
	}
	return mark, nil
}

// repositoryGapWriteTimeout bounds each write on the relay's clock: the mark
// (noteRepositoryGap) and the clear after a frame (repositoryGapSent): a read and a write of the
// session's entry, each of which answers in milliseconds on a bus that answers at all. The relay
// run's own context has no deadline, and the session's frames wait behind the write, so a bucket
// that stops answering holds them this long at most: the event is then given back, or the clear
// logged and the mark sent again by the session's next run.
const repositoryGapWriteTimeout = 2 * time.Second

// owedRepositoryGap is the mark sessionID is owed, "" for none: the one this process noted, else
// the one the session's entry carries (noteRepositoryGap).
func (m *sessionRelays) owedRepositoryGap(sessionID string) string {
	m.repositoryGapsMu.Lock()
	mark, noted := m.repositoryGaps[sessionID]
	m.repositoryGapsMu.Unlock()
	if noted {
		return mark
	}
	entry, _ := m.sessions.Lookup(sessionID)
	return entry.RepositoryGap
}

// repositoryGapSent clears mark, the one sessionID was owed, a frame carrying a gap mark having
// been published: in this process, and on the session's entry while the entry carries that mark
// (session.SessionRegistry.ClearRepositoryGap), within repositoryGapWriteTimeout of ctx. A mark
// written since, for an event withheld later, is a later frame's to clear. A write of the entry
// that fails or does not answer in time is logged; the entry then keeps the mark, and the
// session's next relay run sends it once more.
// mark is never empty: relayNATS calls this only for a frame that owed a mark (owed != "").
func (m *sessionRelays) repositoryGapSent(ctx context.Context, sessionID, mark string) {
	m.repositoryGapsMu.Lock()
	if m.repositoryGaps[sessionID] == mark {
		delete(m.repositoryGaps, sessionID)
	}
	m.repositoryGapsMu.Unlock()
	if entry, _ := m.sessions.Lookup(sessionID); entry.RepositoryGap == "" {
		return
	}
	writeCtx, cancel := m.clk().WithTimeout(ctx, repositoryGapWriteTimeout)
	defer cancel()
	if err := m.sessions.ClearRepositoryGap(writeCtx, sessionID, mark); err != nil {
		m.logger.Warn("edge listener could not clear the session's repository gap on its entry; its next relay run sends the mark again",
			slog.String("session_id", sessionID), slog.String("error", err.Error()))
	}
}

// forgetRepositoryGap clears what this process noted for sessionID and leaves the session's entry
// as it is: the session is no longer this listener's to relay, and the next listener that relays
// it reads the mark there.
func (m *sessionRelays) forgetRepositoryGap(sessionID string) {
	m.repositoryGapsMu.Lock()
	defer m.repositoryGapsMu.Unlock()
	delete(m.repositoryGaps, sessionID)
}

// edgeWithholds reports whether an edge listener withholds msg from sessionID, and why: a frame
// reaches the session only for a project of the token it was admitted on, as its own message, or
// as a GitHub event whose own repository a fresh answer of its token's projects names
// (edgeFrameVerdict). The projects are the token's this replica admitted the session's
// registration on (edgeAdmissions), never the session's stored record, so no record the bus can
// forge widens them; a session this replica admitted no registration of withholds every frame
// unacknowledged (withheldNotAdmitted). Every other listener withholds nothing. A withheld message
// is acknowledged (acknowledgeWithheld) or given back (giveBackWithheld) by the relay loop, which
// decides which.
func (m *sessionRelays) edgeWithholds(sessionID string, msg bus.SessionMessage) frameVerdict {
	if m.repositories == nil {
		return framePasses()
	}
	projects, admitted := m.delivery.admissions.of(sessionID)
	if !admitted {
		return frameHolds()
	}
	return edgeFrameVerdict(m.repositories, sessionID, projects, msg.Subject, msg.Data)
}

// acknowledgeWithheld acknowledges msg, a frame the edge withholds from sessionID for
// reason, undelivered, counts it and logs it: the consumer holds it no longer, and nothing else is
// ever sent for it.
func (m *sessionRelays) acknowledgeWithheld(sessionID string, msg bus.SessionMessage, reason string) {
	m.repositories.withheld.Inc([2]string{"reason", reason})
	if err := msg.Ack(); err != nil {
		m.logger.Warn("edge listener could not acknowledge a frame it withholds; the consumer delivers it again",
			slog.String("session_id", sessionID), slog.String("subject", msg.Subject), slog.String("error", err.Error()))
		return
	}
	m.logger.Info("edge listener withheld a frame from a session",
		slog.String("session_id", sessionID), slog.String("subject", msg.Subject), slog.String("reason", reason))
}

// giveBackWithheld hands msg, a GitHub event the edge withholds from sessionID while no fresh
// repository answer stands, back to the server with the delay its deliveries earn
// (relayNakDelayFor), neither acknowledged nor counted: the session's entry could not be given
// the gap mark the event owes (err, noteRepositoryGap), so the event stays the consumer's until a
// redelivery marks the entry. Only the first give-back of a run logs err (givenBack): the server
// delivers the event again within seconds, and each delivery is given back while the entry takes
// no mark, so a line at each would fill the log for as long as the bucket refuses the write. A nak
// that fails is logged at every give-back: the server then holds the event for the consumer's ack
// wait rather than the nak's delay, which is no repeat of the mark's failure.
func (m *sessionRelays) giveBackWithheld(sessionID string, msg bus.SessionMessage, err error) {
	nakErr := msg.NakWithDelay(relayNakDelayFor(m.nakDelay, msg.Delivered))
	m.repositoryGapsMu.Lock()
	if m.givenBack == nil {
		m.givenBack = map[string]int{}
	}
	m.givenBack[sessionID]++
	first := m.givenBack[sessionID] == 1
	m.repositoryGapsMu.Unlock()
	if first {
		m.logger.Warn("edge listener gave a withheld GitHub event back to the server: the session's entry could not record its gap mark; the server delivers it again, and each withheld event of the session is given back unlogged until a mark write of the session lands or a fresh repository answer decides its GitHub events, which is logged",
			slog.String("session_id", sessionID),
			slog.String("subject", msg.Subject),
			slog.Uint64("stream_seq", msg.StreamSeq),
			slog.String("error", err.Error()))
	}
	if nakErr != nil {
		m.logger.Warn("edge listener could not give a withheld GitHub event back to the server: its nak failed, so the consumer delivers it again once its ack wait has passed",
			slog.String("session_id", sessionID),
			slog.String("subject", msg.Subject),
			slog.Uint64("stream_seq", msg.StreamSeq),
			slog.String("error", nakErr.Error()))
	}
}

// endGiveBacks ends sessionID's run of give-backs (givenBack) once a fresh repository answer decides
// a GitHub event of the session, verdict being the edge's decision on the event: an answer that
// relays it or drops it (frameVerdict.answered) means the session's GitHub events are no longer
// withheld for want of an answer, and a give-back in a later outage starts a run of its own and logs
// it. Any other verdict says nothing of the answer and ends no run: a frame that is no GitHub event,
// and a drop of an event that names no repository or whose envelope is no GitHub event's. A
// listener that is no edge gives nothing back and decides nothing so.
func (m *sessionRelays) endGiveBacks(sessionID string, verdict frameVerdict) {
	if !verdict.answered {
		return
	}
	m.repositoryGapsMu.Lock()
	given := m.givenBack[sessionID]
	delete(m.givenBack, sessionID)
	m.repositoryGapsMu.Unlock()
	if given > 0 {
		m.logger.Info("edge listener decides the session's GitHub events by a fresh repository answer again, after giving back the events it withheld while the session's entry could not record a gap mark",
			slog.String("session_id", sessionID), slog.Int("given_back", given))
	}
}

// pullEnded is what a relay does when its pull ended with err while the relay itself goes on: a
// pull lost with its connection starts again at the ack floor at once (relayReconnected), since
// the failures before the reconnect say nothing about the pull the new connection makes, and any
// other end is retried after the relay's backoff (relayRetry). It logs the line that matches.
// Either way the run keeps the pull and its frames until its next restart starts a pull or the
// run returns (relayNATS, relayRun.lost).
func (m *sessionRelays) pullEnded(sessionID string, err error) relayOutcome {
	if errors.Is(err, bus.ErrSessionPullReconnected) {
		m.logger.Info("session relay pull lost with its connection; restarting at the ack floor at once", slog.String("session_id", sessionID))
		return relayReconnected
	}
	m.logger.Warn("session relay pull ended; restarting at the ack floor", slog.String("session_id", sessionID), slog.String("error", err.Error()))
	return relayRetry
}

// publishFrame publishes msg as a frame on the session's relay subject. Its reply subject is one
// of its own under the listener's reply inbox, or an edge listener's receipt family
// (startSessionRelays), that names the session and ends in a token of 128 random bits from
// crypto/rand (bus.SessionReplySubject: crypto/rand.Text, 26 base32 characters, one NATS subject
// token). A token tells nothing of any other frame's token, so a session that reads only its own
// frames cannot name the reply subject of another session's frame (onReply). gap marks the frame
// as the first after a gap, and gapReason names that gap when it is not the stream's retention
// gap. owed is the repository gap mark the frame carries (relayFrame.gapMark), "" for none. The
// frame takes its mark (relayFrame.sentMark) before it is published, so a registration heard after
// the publish always holds a higher one.
//
// A frame NATS refuses as past the server's max payload (bus.ErrTooLarge) never went out, so no
// reply can name it: it is dropped from the frames the relay awaits and marked answered, so the
// receipt wait passes over it (receiptDeadline), and the error is returned for the caller to
// acknowledge the message (passTooLarge).
func (m *sessionRelays) publishFrame(ctx context.Context, run *relayRun, msg bus.SessionMessage, streamID string, gap bool, gapReason, owed string) error {
	reply := bus.SessionReplySubject(m.inbox, run.sessionID)
	token := reply[strings.LastIndexByte(reply, '.')+1:]
	frame := &relayFrame{run: run, acker: msg.SessionAcker, sentAt: m.clk().Now(), sentMark: m.delivery.mark(), delivered: msg.Delivered, gapMark: owed}
	m.framesMu.Lock()
	run.sentSeq++
	frame.sentSeq = run.sentSeq
	if run.outstanding == nil {
		run.outstanding = map[string]*relayFrame{}
	}
	run.outstanding[token] = frame
	run.unanswered = append(run.unanswered, frame)
	m.frames[token] = frame
	m.framesMu.Unlock()
	header := nats.Header{}
	header.Set(relayHeaderSubject, msg.Subject)
	header.Set(relayHeaderStreamSeq, strconv.FormatUint(msg.StreamSeq, 10))
	header.Set(relayHeaderStreamID, streamID)
	header.Set(relayHeaderDelivered, strconv.FormatUint(msg.Delivered, 10))
	header.Set(relayHeaderStoredAt, msg.StoredAt.UTC().Format(time.RFC3339Nano))
	if gap {
		header.Set(relayHeaderGap, "true")
		if gapReason != "" {
			header.Set(relayHeaderGapReason, gapReason)
		}
	}
	err := m.delivery.consumers.Publish(ctx, &nats.Msg{
		Subject: bus.DeliverSubject(run.sessionID),
		Reply:   reply,
		Header:  header,
		Data:    msg.Data,
	})
	if errors.Is(err, bus.ErrTooLarge) {
		m.framesMu.Lock()
		frame.answered = true
		delete(m.frames, token)
		delete(run.outstanding, token)
		m.framesMu.Unlock()
	}
	return err
}

// passTooLarge acknowledges msg, whose frame NATS refused as past the server's max payload
// (refusal, bus.ErrTooLarge), so the relay goes on to the session's next message. It writes one
// WARN for the message and the session in this listener process (sessionRelays.passed). The
// session does not receive the message, and nothing tells it: no delivery_failed notice is
// published. The WARN names the event by the stored message's event_id field alone, and by an
// empty event_id when that field does not decode.
//
// It reports false when the acknowledgement could not be sent, which it logs: the caller then
// restarts at the ack floor, which hands the message back, and the next pass writes the WARN.
func (m *sessionRelays) passTooLarge(run *relayRun, msg bus.SessionMessage, streamID string, refusal error) bool {
	if err := msg.Ack(); err != nil {
		m.logger.Warn("session relay could not acknowledge a message too large to relay; restarting at the ack floor",
			slog.String("session_id", run.sessionID),
			slog.Uint64("stream_seq", msg.StreamSeq),
			slog.String("error", err.Error()))
		return false
	}
	if !m.passed.first(run.sessionID, streamID, msg.StreamSeq) {
		return true
	}
	var stored struct {
		EventID string `json:"event_id"`
	}
	if json.Unmarshal(msg.Data, &stored) != nil {
		stored.EventID = ""
	}
	m.logger.Warn("session relay acknowledged a message too large to relay; the session does not receive it",
		slog.String("session_id", run.sessionID),
		slog.String("event_id", stored.EventID),
		slog.String("subject", msg.Subject),
		slog.Uint64("stream_seq", msg.StreamSeq),
		slog.Int("size", len(msg.Data)),
		slog.String("error", refusal.Error()))
	return true
}

// publishTaskFrame publishes a frame of the task relay (taskRelay.publish), header and data as
// that relay built them, on sessionID's relay subject, on the session-consumer connection the
// session's own frames go out on (publishFrame). The frame carries no reply subject, since the
// task relay asks nothing of the session. A client that does not know task frames (an envoy-client
// release older than them) answers done to a frame without the session relay's headers when the
// frame has a reply: under the listener's reply inbox that answer would go where a session's grant
// admits no publish (natsgrant.Session admits replies only under bus.SessionReplies), and the
// server would refuse it as a permissions violation.
func (m *sessionRelays) publishTaskFrame(ctx context.Context, sessionID string, header nats.Header, data []byte) error {
	return m.delivery.consumers.Publish(ctx, &nats.Msg{
		Subject: bus.DeliverSubject(sessionID),
		Header:  header,
		Data:    data,
	})
}

// receiptDeadline is when the oldest frame of run the session has not answered reaches the
// receipt wait (receiptWait), the mark that frame took before it was sent (relayFrame.sentMark),
// and whether there is one.
func (m *sessionRelays) receiptDeadline(run *relayRun) (time.Time, uint64, bool) {
	m.framesMu.Lock()
	defer m.framesMu.Unlock()
	for len(run.unanswered) > 0 && run.unanswered[0].answered {
		run.unanswered[0] = nil
		run.unanswered = run.unanswered[1:]
	}
	if len(run.unanswered) == 0 {
		return time.Time{}, 0, false
	}
	oldest := run.unanswered[0]
	return oldest.sentAt.Add(m.receiptWait), oldest.sentMark, true
}

// forget drops every frame of run still awaiting an answer and returns them by their tokens: a
// reply to one is ignored from here on. It answers nothing to the server, so each dropped frame's
// message is delivered again only once its ack wait has passed, or at the next restart at the ack
// floor. That is right for a pull that ended for a reason of the run's own (relayNATS), for the
// frames of a pull that itself ended, lost with its connection or failed, once a restart has
// started the next pull, or once the run returns still holding the session (relayRun.lost,
// sessionRelays.relay), and wrong for a run that lost its session, which hands its frames over
// through release instead (handOver).
//
// It hands back the run's own map rather than a copy of it, since the map is the run's no longer:
// the common caller throws the result away, and framesMu, the one lock every session's replies
// wait on, is held over no allocation.
func (m *sessionRelays) forget(run *relayRun) map[string]*relayFrame {
	m.framesMu.Lock()
	defer m.framesMu.Unlock()
	dropped := run.outstanding
	for token := range dropped {
		delete(m.frames, token)
	}
	run.outstanding = nil
	run.unanswered = nil
	return dropped
}

// release forgets run and returns the message of every frame it dropped to the server, so the
// session's next owner is delivered them at once rather than after their ack wait
// (bus.SessionConsumerAckWait). A session whose record is gone has no owner at all, since no
// listener relays a session with no record: the naks of such a hand-over reach the consumer a
// lapsed record leaves standing, which holds those messages for the session's next
// registration, and are publishes the server drops where a stop or a reap took the consumer
// with the record; the run's line says both (relayCancelSessionGone, relayHandOverLines). A nak
// is safe to repeat as far as the server goes, since the session consumer sets MaxDeliver = -1
// (internal/bus/session_consumers.go, applySettings): a message returned here spends no server
// redelivery budget. Each delivery still raises the message's delivery count, which the nak
// ladder climbs by (relayNakDelayFor), so a message handed over is naked a rung higher the next
// time the session refuses it. It returns how many messages it returned, and the naks that failed
// as one error, so that the run's one hand-over line can say whether the hand-over was whole
// rather than claiming it was.
func (m *sessionRelays) release(run *relayRun) (int, error) {
	dropped := slices.Collect(maps.Values(m.forget(run)))
	// The frames are naked in the order they were sent, which is stream order except for a
	// message the session naked and the relay sent again. The sequence breaks ties when the
	// clock has not moved. No nak is sent under framesMu: it is a publish, and the lock answers
	// every session's replies.
	slices.SortFunc(dropped, func(a, b *relayFrame) int {
		if order := a.sentAt.Compare(b.sentAt); order != 0 {
			return order
		}
		return cmp.Compare(a.sentSeq, b.sentSeq)
	})
	held := make([]bus.SessionAcker, 0, len(dropped))
	for _, frame := range dropped {
		held = append(held, frame.acker)
	}
	return bus.ReturnMessages("the relay of session "+run.sessionID, held)
}

// relayNakDelayFor is how long the server waits before it delivers a frame the session refused
// (nak) again: first for a message on its first delivery, doubled for every delivery it
// has had before this one, up to relayNakDelayMax. With the production first rung, a frame
// the session goes on refusing comes back 1, 2, 4, 8, 16 s and then 30 s apart.
//
// delivered is the message's own delivery count, which the frame carried from the pull that
// published it (relayFrame.delivered); a pulled message is on its first delivery at 1. An
// unknown count (0) or a missing positive first rung takes the ceiling.
func relayNakDelayFor(first time.Duration, delivered uint64) time.Duration {
	if delivered == 0 || first <= 0 {
		return relayNakDelayMax
	}
	shift := delivered - 1
	// Compare against the ceiling shifted down, not the first rung shifted up: a large
	// shift makes the bound zero rather than overflowing the duration.
	if first > relayNakDelayMax>>shift {
		return relayNakDelayMax
	}
	return first << shift
}

// onReply hears a session's reply to a frame: received marks the frame answered, progress restarts
// its ack wait, done acks it and nak has the server deliver it again after the delay the message's
// delivery count earns (relayNakDelayFor); done and nak end the frame. Any of them is the session
// answering, which puts the run's pause backoff back to its first wait. A reply to a token no
// frame awaits, or with any other body, is ignored.
//
// A reply names its frame only by the token of its subject, looked up exactly: NATS gives the
// handler no sender to check, so the token is the proof that the reply comes from a reader of
// that frame. That is why each token is random (publishFrame).
//
// A reply moves only the frame of the session its subject names, the session the frame was sent
// to: one whose subject names another session moves nothing, so a session that learned another's
// token cannot acknowledge that session's message away under its own reply prefix, the one its
// grant lets it publish to (natsgrant.Session publishes bus.SessionReplies in place of every
// _INBOX. subject). The first such reply is logged at WARN, then at most one every
// relayRefusedReplyLogEvery, each line counting the replies held back before it.
func (m *sessionRelays) onReply(msg *nats.Msg) {
	rest, ok := strings.CutPrefix(msg.Subject, m.replyPrefix)
	if !ok {
		return
	}
	// A session id holds no dot (bus.SessionConsumerName), so the session is the first token and
	// the token the rest; a rest with a dot of its own is a token no frame holds.
	sessionID, token, ok := strings.Cut(rest, ".")
	if !ok {
		return
	}
	reply := string(bytes.TrimSpace(msg.Data))
	switch reply {
	case relayReplyReceived, relayReplyProgress, relayReplyDone, relayReplyNak:
	default:
		return
	}
	m.framesMu.Lock()
	frame := m.frames[token]
	if frame == nil {
		m.framesMu.Unlock()
		return
	}
	if frame.run.sessionID != sessionID {
		now := m.clk().Now()
		logLine := m.refusedLoggedAt.IsZero() || now.Sub(m.refusedLoggedAt) >= relayRefusedReplyLogEvery
		held := m.refusedHeld
		if logLine {
			m.refusedLoggedAt, m.refusedHeld = now, 0
		} else {
			m.refusedHeld++
		}
		m.framesMu.Unlock()
		if logLine {
			m.logger.Warn("session relay refused a reply naming another session than the one its frame was sent to; the frame is unchanged",
				slog.String("session_id", frame.run.sessionID), slog.String("reply_session_id", sessionID), slog.String("reply", reply),
				slog.Int("held", held))
		}
		return
	}
	frame.answered = true
	if reply == relayReplyDone || reply == relayReplyNak {
		delete(m.frames, token)
		delete(frame.run.outstanding, token)
	}
	frame.run.answered.Store(true)
	m.framesMu.Unlock()
	var err error
	switch reply {
	case relayReplyProgress:
		err = frame.acker.InProgress()
	case relayReplyDone:
		err = frame.acker.Ack()
	case relayReplyNak:
		err = frame.acker.NakWithDelay(relayNakDelayFor(m.nakDelay, frame.delivered))
		if frame.gapMark != "" {
			// onReply is the one callback for every session's receipts on this connection's core
			// subscription, run one at a time (nats.go), so the re-mark's KV read and write
			// (noteRepositoryGap, up to sendRequestBudget) runs off the callback: a slow write
			// stalls no other session's receipt. It runs with one re-mark in flight per session
			// (scheduleReMark), so two naks of one session cannot interleave that read and write.
			// The owed mark is on the frame already (gapMark), so the relay loop needs nothing back
			// from the write; a write that fails is logged, and the session's next relay run sends
			// the mark (owedRepositoryGap).
			m.scheduleReMark(frame.run.sessionID)
		}
	}
	if err != nil {
		m.logger.Warn("session relay could not answer the consumer for a frame", slog.String("session_id", frame.run.sessionID), slog.String("reply", reply), slog.String("error", err.Error()))
	}
}

// reMarkWithheldGap re-marks sessionID's entry with a fresh repository gap mark, a frame that carried
// a mark having been answered nak (onReply): the frame did not reach the client, so the mark is not
// lost to it. It writes a fresh id, never the frame's own mark, since noteRepositoryGap mints a new
// id for every mark, so the relay loop's clear of that mark as sent (repositoryGapSent) can never
// take the re-mark's. The worst case is then one redundant notice at a later run, never a lost one.
// While its write is in flight the mark this process noted, if any, stands, and the relay loop's
// owedRepositoryGap reads it rather than this listener's copy of the entry, which can trail the
// write: a mark noteRepositoryGap noted is on the entry too, since it writes the entry before it
// notes the mark, while one a failed re-mark noted (below) is in this process alone. It runs off
// onReply's callback, in its own goroutine, within sendRequestBudget, since the write is a KV read
// and write that must not stall the other sessions' receipts that one callback carries. A write
// that fails notes a fresh id in this process alone (the loop may have cleared the frame's own mark
// as sent, and noteRepositoryGap notes nothing when its write fails), so this listener's next relay
// run still sends it (owedRepositoryGap); a move to another listener before that run loses it,
// since the entry carries no mark.
func (m *sessionRelays) reMarkWithheldGap(sessionID string) {
	ctx, cancel := context.WithTimeout(context.Background(), listenerSendRequestBudget)
	defer cancel()
	if _, err := m.noteRepositoryGap(ctx, sessionID); err != nil {
		// noteRepositoryGap notes nothing when its write fails, so this notes the fresh id itself,
		// as noteRepositoryGap's own tail does: the lazy-map create and the store.
		m.repositoryGapsMu.Lock()
		if m.repositoryGaps == nil {
			m.repositoryGaps = map[string]string{}
		}
		m.repositoryGaps[sessionID] = id.New()
		m.repositoryGapsMu.Unlock()
		m.logger.Warn("session relay could not re-mark a withheld gap frame's session; its next run sends a fresh mark it noted",
			slog.String("session_id", sessionID), slog.String("error", err.Error()))
	}
}

// scheduleReMark runs sessionID's withheld-gap re-mark off onReply's callback (reMarkWithheldGap)
// with one in flight per session: a re-mark asked while one runs for the session is folded into a
// single further run after it. onReply's own goroutine let two naks of one session re-mark at once,
// so noteRepositoryGap's read and write could interleave and leave the in-memory mark and the
// entry's mark different, sending the session one redundant gap notice; holding one in flight keeps
// the re-marks of one session serialized against each other. Against the relay loop's own
// noteRepositoryGap they are not serialized, but a re-mark writes a fresh id (reMarkWithheldGap), so
// the worst their overlap can do is leave one redundant gap notice for a later run, never lose one.
func (m *sessionRelays) scheduleReMark(sessionID string) {
	m.reMarkMu.Lock()
	if m.reMarking == nil {
		m.reMarking, m.reMarkAgain = map[string]bool{}, map[string]bool{}
	}
	if m.reMarking[sessionID] {
		m.reMarkAgain[sessionID] = true
		m.reMarkMu.Unlock()
		return
	}
	m.reMarking[sessionID] = true
	m.reMarkMu.Unlock()
	go func() {
		for {
			m.reMark(sessionID)
			m.reMarkMu.Lock()
			if m.reMarkAgain[sessionID] {
				delete(m.reMarkAgain, sessionID)
				m.reMarkMu.Unlock()
				continue
			}
			delete(m.reMarking, sessionID)
			m.reMarkMu.Unlock()
			return
		}
	}()
}

// decodeStoredEnvelope decodes a stored message into item under the durable path's rules
// (listenerDeliveryHandler): JSON, the wire rules, then the envelope's own.
func decodeStoredEnvelope(data []byte, item *contracts.Envelope) error {
	if err := json.Unmarshal(data, item); err != nil {
		return err
	}
	if err := contracts.ValidateWire(data); err != nil {
		return err
	}
	return item.Validate()
}
