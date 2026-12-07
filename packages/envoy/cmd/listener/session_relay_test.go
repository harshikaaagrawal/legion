package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/config"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// relayRig is a listener's /v1 routes over the in-process server, its session consumers relayed as
// main relays them, by a listener holding its machine's durable binding (relays, which a test that
// orders the paths itself hands the binding to when it chooses).
type relayRig struct {
	*sessionConsumerRig
	relays *sessionRelays
	url    string
}

func newRelayRig(t *testing.T) *relayRig {
	t.Helper()
	rig := newRelayRigUnowned(t, relayPauseFirst, relayPauseMax)
	rig.relays.setOwned(true)
	return rig
}

// newRelayRigReceipt is newRelayRig with the backoff a paused relay waits before it sends the
// session's unanswered messages again bounded by first and max, and the receipt wait set to
// receipt: how long the oldest frame a session has not answered may wait before the relay pauses.
// A row that must not pause while it holds its frames names a wait longer than the row.
func newRelayRigReceipt(t *testing.T, first, max, receipt time.Duration) *relayRig {
	t.Helper()
	rig := newRelayRigUnowned(t, first, max)
	rig.relays.receiptWait = receipt
	rig.relays.setOwned(true)
	return rig
}

// newRelayRigOnFakeClock keeps the relay's production durations without waiting
// for the wall clock. Only the test advances the clock.
func newRelayRigOnFakeClock(t *testing.T) (*relayRig, *clocktest.Fake) {
	t.Helper()
	rig := newRelayRigUnowned(t, relayPauseFirst, relayPauseMax)
	fake := clocktest.New(time.Unix(0, 0))
	rig.relays.clock = fake
	rig.relays.setOwned(true)
	return rig, fake
}

// newRelayRigUnowned bounds the same backoff, for a task that does not hold its machine's durable
// binding yet: it relays nothing, and no relay starts, until the test calls
// rig.relays.setOwned(true). A test can set the relay's clock and first nak delay before that call.
// A test that must run the durable path before any relay orders them this way rather than by timing.
func newRelayRigUnowned(t *testing.T, first, max time.Duration, sessionOptions ...session.SessionRegistryOption) *relayRig {
	t.Helper()
	return newRelayRigUnownedAs(t, first, max, nil, sessionOptions...)
}

// newRelayRigUnownedWith is newRelayRigUnowned with options on the listener's client
// (newRelayRigUnownedAsWith).
func newRelayRigUnownedWith(t *testing.T, first, max time.Duration, options ...bus.ConnectOption) *relayRig {
	t.Helper()
	return newRelayRigUnownedAsWith(t, first, max, nil, options...)
}

// newRelayRigUnownedAs is newRelayRigUnowned whose relay is an edge listener's when edge is set,
// as main starts it in edge mode (listenerDeliveryHandlerConfig.edge): its receipts arrive under
// its machine's receipt family (natsgrant.EdgeRelayReplyPrefix, under bus.RelayReplyPrefix).
func newRelayRigUnownedAs(t *testing.T, first, max time.Duration, edge *edgeGrant, sessionOptions ...session.SessionRegistryOption) *relayRig {
	t.Helper()
	url := testnats.URL(t)
	return newRelayRigUnownedOnAs(t, relayRigClient(t, url), url, first, max, edge, sessionOptions...)
}

// newRelayRigUnownedAsWith is newRelayRigUnownedAs with options on the listener's client
// (relayRigClient).
func newRelayRigUnownedAsWith(t *testing.T, first, max time.Duration, edge *edgeGrant, options ...bus.ConnectOption) *relayRig {
	t.Helper()
	url := testnats.URL(t)
	return newRelayRigUnownedOnAs(t, relayRigClient(t, url, options...), url, first, max, edge)
}

// relayRigClient is a relay rig's listener client of the server at url, closed with t, with
// options on it: its JetStream requests wait to the shared give-up (answeredRequests) unless
// options set a wait of their own.
func relayRigClient(t *testing.T, url string, options ...bus.ConnectOption) *bus.Client {
	t.Helper()
	client, err := bus.ConnectOwningStream([]string{url}, append([]bus.ConnectOption{bus.WithReplicas(1), answeredRequests(t)}, options...)...)
	if err != nil {
		t.Fatalf("connect the listener: %v", err)
	}
	t.Cleanup(client.Close)
	return client
}

// newRelayRigUnownedOn is newRelayRigUnowned over client, the listener's main connection, which
// the test opened to the server at url, or to a proxy of it, while the session-consumer
// connection goes to url itself: a test that takes the main connection off NATS while the
// session-consumer connection stays opens client through a testnats.Proxy.
func newRelayRigUnownedOn(t *testing.T, client *bus.Client, url string, first, max time.Duration) *relayRig {
	t.Helper()
	return newRelayRigUnownedOnAs(t, client, url, first, max, nil)
}

// newRelayRigUnownedOnAs is newRelayRigUnownedOn whose relay is an edge listener's when edge is
// set (newRelayRigUnownedAs).
func newRelayRigUnownedOnAs(t *testing.T, client *bus.Client, url string, first, max time.Duration, edge *edgeGrant, sessionOptions ...session.SessionRegistryOption) *relayRig {
	t.Helper()
	return relayRigOver(t, newSessionConsumerRigOn(t, client, url, sessionOptions...), url, first, max, edge)
}

// relayRigOver is the relay rig over rig, whose session-consumer connection goes to url: a test
// that opens that connection itself (newSessionConsumerRigWithConnections) starts the relays over
// it here.
func relayRigOver(t *testing.T, rig *sessionConsumerRig, url string, first, max time.Duration, edge *edgeGrant) *relayRig {
	t.Helper()
	relay := startUnownedRelayRig(t, rig, url, edge)
	// Set before gaining the binding, which starts the first relay.
	relay.relays.pauseFirst, relay.relays.pauseMax = first, max
	return relay
}

// startUnownedRelayRig starts the relay manager for a rig without giving it the durable binding.
func startUnownedRelayRig(t *testing.T, rig *sessionConsumerRig, url string, edge *edgeGrant) *relayRig {
	t.Helper()
	config := rig.harness.config
	config.edge = edge
	relays, err := startSessionRelays(rig.deps.consumers, config)
	if err != nil {
		t.Fatalf("start the session relays: %v", err)
	}
	t.Cleanup(func() { testwait.Returns(t, "the session relays to stop", func() { relays.stop(testwait.Context(t)) }) })
	return &relayRig{sessionConsumerRig: rig, relays: relays, url: url}
}

// consumerRegistration is the registration body of a session in consumer mode at epoch, following
// topics, as the plugin sends it on every heartbeat.
func consumerRegistration(sessionID, epoch string, topics ...string) string {
	body, err := json.Marshal(map[string]any{
		"session_id":      sessionID,
		"self_subscribed": true,
		"topics":          append([]string{}, topics...),
		"delivery":        map[string]any{"consumer": true, "epoch": epoch},
	})
	if err != nil {
		panic(err)
	}
	return string(body)
}

// storeEvent stores a new envelope on subject and returns it with its stream sequence.
func (rig *relayRig) storeEvent(t *testing.T, subject string) (contracts.Envelope, uint64) {
	t.Helper()
	item := listenerTestEnvelope(subject, "relay-test-"+id.New())
	ack, err := rig.harness.client.JS().Publish(subject, marshalListenerEnvelope(t, item))
	if err != nil {
		t.Fatalf("store a message on %s: %v", subject, err)
	}
	return item, ack.Sequence
}

// relayedFrame is a frame a session stand-in received on its relay subject.
type relayedFrame struct {
	msg  *natsgo.Msg
	item contracts.Envelope
	seq  uint64
}

// listener is the reply inbox the frame is to be answered on, which names the listener that relayed
// it: the frame's reply subject without the session id and the token after it
// (bus.SessionReplySubject).
func (f relayedFrame) listener() string {
	session := f.msg.Reply[:strings.LastIndex(f.msg.Reply, ".")]
	return session[:strings.LastIndex(session, ".")]
}

// sessionStandIn takes a session's relay frames on a NATS connection of its own, as a plugin in
// consumer mode does, and answers each at once with the replies answer names for it, unless it is
// silent. A message carrying the connection probe's header (bus.ConnectionProbeHeader) is no frame:
// it is answered done before anything is decoded, as the plugins' shared consumer delivery
// answers it, unless the stand-in is silent, and counted in probed rather than collected; the last
// probe's reply subject is kept in probeReply. Once it is closed (close), by its test's cleanup or
// by a test that stops the session early, it reports no answer the closed connection cut short: a
// frame the listener delivers just as the test ends meets that close, and its reply has no session
// left to reach (closedUnder). Its flushes, its subscription's and each reply's, wait for the
// server's answer up to the shared give-up (flushes, testnats.Context), made once on the test's
// goroutine since the replies run on the subscription's.
type sessionStandIn struct {
	t          *testing.T
	conn       *natsgo.Conn
	flushes    context.Context
	frames     chan relayedFrame
	silent     atomic.Bool
	closed     atomic.Bool
	probed     atomic.Int32
	probeReply atomic.Pointer[string]
}

// answerDone answers a frame received and done at once: the session wrote it.
func answerDone(relayedFrame) []string { return []string{relayReplyReceived, relayReplyDone} }

func startSessionStandIn(t *testing.T, url, sessionID string, answer func(relayedFrame) []string) *sessionStandIn {
	t.Helper()
	return startSessionStandInOn(t, testnats.Connect(t, url), sessionID, answer)
}

// startSessionStandInOn is startSessionStandIn on a connection the test opened itself: one through
// a proxy it can cut, or one a server whose users are granted authenticates.
func startSessionStandInOn(t *testing.T, conn *natsgo.Conn, sessionID string, answer func(relayedFrame) []string) *sessionStandIn {
	t.Helper()
	standIn := &sessionStandIn{t: t, conn: conn, flushes: testnats.Context(t), frames: make(chan relayedFrame, 256)}
	t.Cleanup(standIn.close)
	if _, err := standIn.conn.Subscribe(bus.DeliverSubject(sessionID), func(msg *natsgo.Msg) {
		if msg.Header.Get(bus.ConnectionProbeHeader) == "1" {
			standIn.probeReply.Store(&msg.Reply)
			standIn.probed.Add(1)
			if !standIn.silent.Load() {
				if err := msg.Respond([]byte(relayReplyDone)); err != nil && !standIn.closedUnder(err) {
					t.Errorf("answer the connection probe of %s: %v", sessionID, err)
				}
			}
			return
		}
		frame := relayedFrame{msg: msg}
		if err := json.Unmarshal(msg.Data, &frame.item); err != nil {
			t.Errorf("decode a frame for %s: %v", sessionID, err)
			return
		}
		seq, err := strconv.ParseUint(msg.Header.Get(relayHeaderStreamSeq), 10, 64)
		if err != nil {
			t.Errorf("frame for %s carries stream sequence %q: %v", sessionID, msg.Header.Get(relayHeaderStreamSeq), err)
		}
		frame.seq = seq
		if !standIn.silent.Load() && answer != nil {
			for _, reply := range answer(frame) {
				standIn.reply(frame, reply)
			}
		}
		standIn.frames <- frame
	}); err != nil {
		t.Fatalf("subscribe the stand-in of %s to its relay subject: %v", sessionID, err)
	}
	if err := standIn.conn.FlushWithContext(standIn.flushes); err != nil {
		t.Fatalf("flush the stand-in's subscription: %v", err)
	}
	return standIn
}

// close marks the stand-in closed and closes its connection, as its test's cleanup does and as a
// test does that stops the session's plugin early. Marked first, so a reply the close cuts short
// finds it marked.
func (s *sessionStandIn) close() {
	s.closed.Store(true)
	s.conn.Close()
}

// closedUnder reports whether err is the closed connection of a stand-in that was closed (close):
// its test is over, or stopped the session, and the answer has no session left to reach. Any
// other failure to answer is the test's.
func (s *sessionStandIn) closedUnder(err error) bool {
	return s.closed.Load() && errors.Is(err, natsgo.ErrConnectionClosed)
}

// reply sends word as the answer to frame, and fails the test when it cannot, unless the stand-in
// was closed under it (closedUnder).
func (s *sessionStandIn) reply(frame relayedFrame, word string) {
	if err := s.conn.Publish(frame.msg.Reply, []byte(word)); err != nil && !s.closedUnder(err) {
		s.t.Errorf("reply %s to a frame: %v", word, err)
	}
	if err := s.conn.FlushWithContext(s.flushes); err != nil && !s.closedUnder(err) {
		s.t.Errorf("flush the reply %s: %v", word, err)
	}
}

// collect returns the next n frames, failing the test when they do not all arrive within the bound.
func (s *sessionStandIn) collect(t *testing.T, n int, within time.Duration) []relayedFrame {
	t.Helper()
	deadline := time.After(within)
	frames := make([]relayedFrame, 0, n)
	for len(frames) < n {
		select {
		case frame := <-s.frames:
			frames = append(frames, frame)
		case <-deadline:
			t.Fatalf("the session received %d of %d frames within %s: %v", len(frames), n, within, frameEvents(frames))
		}
	}
	return frames
}

// none fails the test when a frame arrives within the window.
func (s *sessionStandIn) none(t *testing.T, window time.Duration) {
	t.Helper()
	select {
	case frame := <-s.frames:
		t.Fatalf("the session received another frame within %s, want none: seq %d event %s", window, frame.seq, frame.item.EventID)
	case <-time.After(window):
	}
}

// receive waits for the next n frames, bounded only by the shared test wait.
func (s *sessionStandIn) receive(t *testing.T, n int) []relayedFrame {
	t.Helper()
	frames := make([]relayedFrame, 0, n)
	for len(frames) < n {
		what := fmt.Sprintf("frame %d of %d for the session (received so far: %v)", len(frames)+1, n, frameEvents(frames))
		frames = append(frames, testwait.Receive(t, what, s.frames))
	}
	return frames
}

// noneBefore proves the session receives no further frame before marker, and returns the
// marker's frame. The test stores marker on a subject the consumer captures, after the last
// message whose frame the session must not receive. The relay sends frames in stream order
// (relayNATS), but a restart sends again from the ack floor. The marker rules out later delivery
// of earlier frames only if the session acknowledged them all before the relay sent the marker,
// or if nothing can restart the relay after it sends the marker. For example, the test can freeze
// the relay clock and make no further registrations.
// A silent stand-in or paused relay does not send the marker, so such a row needs another proof.
func (s *sessionStandIn) noneBefore(t *testing.T, marker contracts.Envelope) relayedFrame {
	t.Helper()
	frame := testwait.Receive(t, fmt.Sprintf("marker frame for event %q", marker.EventID), s.frames)
	if frame.item.EventID != marker.EventID {
		t.Fatalf("the session received another frame before marker event %q: seq %d event %q on topic %q", marker.EventID, frame.seq, frame.item.EventID, frame.item.Topic)
	}
	return frame
}

// noneThroughMarker stores a marker on the session's own agent subject, which every consumer
// of the session captures (bus.SessionConsumerFilters), and checks that it is the next frame.
// The stand-in answers the marker with its answer, as for any frame, so a row that later reads
// the consumer's ack state counts the marker.
func (rig *relayRig) noneThroughMarker(t *testing.T, standIn *sessionStandIn, sessionID string) relayedFrame {
	t.Helper()
	marker, _ := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))
	return standIn.noneBefore(t, marker)
}

// noneThroughPublishedMarker checks that a marker published on the session's agent subject is
// the next frame from the listener process.
func (s *sessionStandIn) noneThroughPublishedMarker(t *testing.T, publisher *bus.Client, agent, summary string) relayedFrame {
	t.Helper()
	marker := newEnvelope("agent", agent, summary)
	publish(t, publisher, marker)
	return s.noneBefore(t, marker)
}

func frameEvents(frames []relayedFrame) []string {
	events := make([]string, len(frames))
	for i, frame := range frames {
		events[i] = fmt.Sprintf("%d:%s", frame.seq, frame.item.EventID)
	}
	return events
}

// requireFrames fails the test unless frames carry the events want, in that order and in stream
// order.
func requireFrames(t *testing.T, frames []relayedFrame, want ...contracts.Envelope) {
	t.Helper()
	got := make([]string, len(frames))
	for i, frame := range frames {
		got[i] = frame.item.EventID
		if i > 0 && frame.seq <= frames[i-1].seq {
			t.Fatalf("frames out of stream order: %v", frameEvents(frames))
		}
	}
	wantIDs := make([]string, len(want))
	for i, item := range want {
		wantIDs[i] = item.EventID
	}
	if !slices.Equal(got, wantIDs) {
		t.Fatalf("frames carry %v, want %v", frameEvents(frames), wantIDs)
	}
}

// requireEventuallyDelivered returns the frame carrying want once it reaches the stand-in within
// the bound. A frame carrying one of allowRedelivered's events is a legitimate at-least-once
// redelivery - a relay handoff gives the server back the frames the old relay held unacked, which
// the new relay then delivers again, and the client dedupes - so it is passed over; any other event
// fails the test, since it is a frame the session must never see.
func requireEventuallyDelivered(t *testing.T, s *sessionStandIn, want contracts.Envelope, within time.Duration, allowRedelivered ...contracts.Envelope) relayedFrame {
	t.Helper()
	allowed := map[string]bool{}
	for _, item := range allowRedelivered {
		allowed[item.EventID] = true
	}
	deadline := time.After(within)
	for {
		select {
		case frame := <-s.frames:
			switch {
			case frame.item.EventID == want.EventID:
				return frame
			case allowed[frame.item.EventID]:
				continue
			default:
				t.Fatalf("the session received %s on %s, want the %s frame; only a redelivery of an earlier frame is allowed", frame.item.EventID, frame.item.Topic, want.EventID)
			}
		case <-deadline:
			t.Fatalf("the %s frame did not reach the session within %s", want.EventID, within)
		}
	}
}

// A session away during publishes (its connection gone) receives each on its return, when it
// registers with a new epoch, once and in stream order, from its consumer: nothing it receives
// comes from a subscription of its own.
func TestSessionConsumerAwaySessionReceivesEachMessageOnceOnReturn(t *testing.T) {
	t.Parallel()
	rig := newRelayRig(t)
	const sessionID = "ses_away"
	agent := contracts.LegacyAgentSubject(sessionID)
	first := startSessionStandIn(t, rig.url, sessionID, answerDone)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	before, beforeSeq := rig.storeEvent(t, agent)
	requireFrames(t, first.receive(t, 1), before)
	awaitAcked(t, rig.consumers, sessionID, beforeSeq)

	first.close()
	var away []contracts.Envelope
	for range 3 {
		item, _ := rig.storeEvent(t, agent)
		away = append(away, item)
	}
	// The registration below restarts the relay at the ack floor, which deletes the consumer
	// holding those three unanswered and creates it again.
	awaitAckState(t, rig.consumers, sessionID, len(away), beforeSeq)
	awaitSessionConsumerStored(t, rig.harness.client.Conn, sessionID)

	second := startSessionStandIn(t, rig.url, sessionID, answerDone)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-2"))
	requireFrames(t, second.receive(t, 3), away...)
	rig.noneThroughMarker(t, second, sessionID)
}

// Each reconnect ends an idle pull without waiting for the pull to stall
// (bus.ErrSessionPullReconnected). Each next pull starts at once, waiting out no retry delay, and
// delivers the frame still awaiting an ack.
func TestASessionRelayRestartsAtTheAckFloorWhenItsConsumerConnectionReconnects(t *testing.T) {
	t.Parallel()
	_, url := testnats.Start(t)
	proxy := testnats.StartProxy(t, url)
	client, err := bus.ConnectOwningStream([]string{url}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect the listener: %v", err)
	}
	t.Cleanup(client.Close)
	// Prompt reconnect shortens nats.go's own retry timer for this connection alone.
	// The test waits for the reconnect and never reads how long it took
	// (dispatch://INFRA-3149/comment/769de508-777d-4a13-99c6-e857f3c9c9f5).
	consumerRig := newSessionConsumerRigWithConnections(t, client, url, proxy.URL(), nil, []bus.ConnectOption{bus.WithPromptReconnect()})
	const sessionID = "ses_pull_reconnect"
	agent := contracts.LegacyAgentSubject(sessionID)
	standIn := startSessionStandIn(t, url, sessionID, nil)
	// Register before starting the relays. A registration heard by a running relay
	// can cut short its next retry wait.
	consumerRig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))

	rig := startUnownedRelayRig(t, consumerRig, url, nil)
	fake := clocktest.New(time.Unix(0, 0))
	rig.relays.clock = fake
	rig.relays.setOwned(true)

	before, floor := rig.storeEvent(t, agent)
	first := standIn.receive(t, 1)
	requireFrames(t, first, before)
	standIn.reply(first[0], relayReplyDone)
	awaitAcked(t, rig.consumers, sessionID, floor)

	const pullLost = "session relay pull lost with its connection; restarting at the ack floor at once"
	for attempt := 1; attempt <= 2; attempt++ {
		held, _ := rig.storeEvent(t, agent)
		pending := standIn.receive(t, 1)
		requireFrames(t, pending, held)
		standIn.reply(pending[0], relayReplyReceived)
		awaitAckState(t, rig.consumers, sessionID, 1, floor)
		awaitSessionConsumerStored(t, rig.harness.client.Conn, sessionID)
		awaitPulled(t, rig.consumers, []string{sessionID})

		// Cut the connection without stopping the server, which could end the
		// pull itself by answering with a shutdown status.
		proxy.Cut()
		proxy.Restore()
		// A stall would end the pull with a line of its own ("session relay pull ended"), and the
		// relay's retry waits are on its fake clock, which never moves. Only a new line naming the
		// lost pull proves that the reconnect ended this pull and the next one started at once.
		testwait.Until(t, fmt.Sprintf("the relay to log after reconnect %d: %s", attempt, pullLost), func() (int, bool) {
			lost := len(linesIn(rig.harness.logs.String(), pullLost, map[string]any{"session_id": sessionID}))
			return lost, lost == attempt
		})

		// The restart at the ack floor delivers the held frame again, and the next pull the one
		// stored after the reconnect. A restart at the stream's end instead of the ack floor would
		// skip the held one.
		after, seq := rig.storeEvent(t, agent)
		frames := standIn.receive(t, 2)
		requireFrames(t, frames, held, after)
		for _, frame := range frames {
			standIn.reply(frame, relayReplyDone)
		}
		awaitAcked(t, rig.consumers, sessionID, seq)

		info, err := rig.consumers.Info(testwait.Context(t), sessionID)
		if err != nil {
			t.Fatalf("read the session consumer after reconnect %d: %v", attempt, err)
		}
		if info.Config.OptStartSeq != floor+1 {
			t.Fatalf("after reconnect %d the relay restarted at sequence %d, want %d just after the old ack floor", attempt, info.Config.OptStartSeq, floor+1)
		}
		floor = seq
	}
}

// A frame is acked only once the session answers done: after received alone the consumer still
// holds the message for an ack, and after done it holds nothing. The frame carries the contract's
// headers.
// The stand-in answers received before the marker, so the first frame no longer counts
// toward the receipt wait. The relay's fake clock never moves, so neither the first frame
// nor the marker can time out and start a pause that resends the first frame. The only
// other timer that can send it again is the server's 60 s ack wait, which done ends.
func TestSessionConsumerAcksAFrameOnlyOnDone(t *testing.T) {
	t.Parallel()
	rig, fake := newRelayRigOnFakeClock(t)
	const sessionID = "ses_ack_on_done"
	standIn := startSessionStandIn(t, rig.url, sessionID, nil)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	stored, seq := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))

	frame := standIn.receive(t, 1)[0]
	requireFrames(t, []relayedFrame{frame}, stored)
	header := frame.msg.Header
	if got := header.Get(relayHeaderSubject); got != contracts.LegacyAgentSubject(sessionID) {
		t.Errorf("%s = %q, want the stored subject", relayHeaderSubject, got)
	}
	if got := header.Get(relayHeaderStreamID); got != rig.streamID(t) {
		t.Errorf("%s = %q, want the stream's identity %q", relayHeaderStreamID, got, rig.streamID(t))
	}
	if got := header.Get(relayHeaderDelivered); got != "1" {
		t.Errorf("%s = %q, want 1", relayHeaderDelivered, got)
	}
	raw, err := rig.harness.client.JS().GetMsg(bus.Stream, seq)
	if err != nil {
		t.Fatalf("read the stored message at seq %d: %v", seq, err)
	}
	storedAt, err := time.Parse(time.RFC3339Nano, header.Get(relayHeaderStoredAt))
	if err != nil || !strings.HasSuffix(header.Get(relayHeaderStoredAt), "Z") || !storedAt.Equal(raw.Time) {
		t.Errorf("%s = %q, want the stream's stored time %s in RFC 3339 with nanoseconds, UTC: %v",
			relayHeaderStoredAt, header.Get(relayHeaderStoredAt), raw.Time.UTC().Format(time.RFC3339Nano), err)
	}
	if got := header.Get(relayHeaderGap); got != "" {
		t.Errorf("%s = %q on a restart that lost nothing", relayHeaderGap, got)
	}

	awaitAckState(t, rig.consumers, sessionID, 1, 0)
	standIn.reply(frame, relayReplyReceived)
	testwait.Eventually(t, "the relay to process the first frame's received reply", func() bool {
		var answered bool
		withHeldRelayFrame(t, rig, frame, func(held *relayFrame) { answered = held.answered })
		return answered
	})
	markerFrame := rig.noneThroughMarker(t, standIn, sessionID)
	fake.AwaitArmedAt(t, "the marker's receipt deadline", fake.Now().Add(relayReceiptWait))
	readConsumer := func() *jetstream.ConsumerInfo {
		info, err := rig.consumers.Info(context.Background(), sessionID)
		if err != nil {
			t.Fatalf("read the consumer: %v", err)
		}
		return info
	}
	testwait.Until(t, "the consumer to hold both frames pending", func() (int, bool) {
		info := readConsumer()
		if info.AckFloor.Stream >= seq {
			t.Fatalf("after received alone the ack floor reached %d; want the first frame (seq %d) pending", info.AckFloor.Stream, seq)
		}
		return info.NumAckPending, info.NumAckPending == 2
	})
	// Replies on one inbox run in order. The marker's done follows received even if
	// the server has not yet processed a wrong ack for the first frame.
	standIn.reply(markerFrame, relayReplyDone)
	info := testwait.Until(t, "the consumer to process the marker's done", func() (*jetstream.ConsumerInfo, bool) {
		info := readConsumer()
		return info, info.NumAckPending <= 1
	})
	if info.NumAckPending != 1 || info.AckFloor.Stream >= seq {
		t.Fatalf("after received alone the consumer has %d pending ack, ack floor %d; want the message (seq %d) pending", info.NumAckPending, info.AckFloor.Stream, seq)
	}

	standIn.reply(frame, relayReplyDone)
	awaitAcked(t, rig.consumers, sessionID, markerFrame.seq)
}

// awaitAcked waits for sessionID's consumer to hold nothing for an ack with every message through
// seq acked (awaitAckState).
func awaitAcked(t *testing.T, consumers *bus.SessionConsumers, sessionID string, seq uint64) {
	t.Helper()
	awaitAckState(t, consumers, sessionID, 0, seq)
}

// awaitAckState waits for the pending count and ack floor. A restart deletes the consumer
// before creating it again, so a missing consumer does not end the wait.
func awaitAckState(t *testing.T, consumers *bus.SessionConsumers, sessionID string, pending int, floor uint64) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("the consumer of %s to hold %d pending ack with everything through %d acked", sessionID, pending, floor), func() (string, bool) {
		info, err := consumers.Info(context.Background(), sessionID)
		if errors.Is(err, bus.ErrSessionConsumerNotFound) {
			return "no consumer yet", false
		}
		if err != nil {
			t.Fatalf("read the consumer of %s: %v", sessionID, err)
		}
		return fmt.Sprintf("%d pending ack, ack floor %d", info.NumAckPending, info.AckFloor.Stream), info.NumAckPending == pending && info.AckFloor.Stream >= floor
	})
}

// A frame the session holds unwritten (received and progress, no done, as a side question held
// over a turn) does not delay the receipt of the frames after it, which are written and done. When
// the session restarts mid-hold and registers with a new epoch, the relay restarts at the ack floor
// and sends the held frame and those after it again, in stream order, and the session, deduping by
// event id as a plugin's ledger does, shows each event once.
// The relay clock stays frozen, so no receipt deadline, pause or retry can free a relay that
// waits for the held frame to finish before sending the later frames.
func TestSessionConsumerHeldFrameDoesNotDelayLaterReceiptsAndSurvivesARestart(t *testing.T) {
	t.Parallel()
	rig, _ := newRelayRigOnFakeClock(t)
	const sessionID = "ses_held"
	agent := contracts.LegacyAgentSubject(sessionID)
	var ledgerMu sync.Mutex
	var shown []string
	ledger := map[string]bool{}
	held := ""
	show := func(frame relayedFrame) []string {
		ledgerMu.Lock()
		defer ledgerMu.Unlock()
		if frame.item.EventID == held {
			return []string{relayReplyReceived, relayReplyProgress}
		}
		if !ledger[frame.item.EventID] {
			ledger[frame.item.EventID] = true
			shown = append(shown, frame.item.EventID)
		}
		return []string{relayReplyReceived, relayReplyDone}
	}
	first := startSessionStandIn(t, rig.url, sessionID, show)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	e0, e0Seq := rig.storeEvent(t, agent)
	requireFrames(t, first.receive(t, 1), e0)

	e1 := listenerTestEnvelope(agent, "relay-test-held")
	ledgerMu.Lock()
	held = e1.EventID
	ledgerMu.Unlock()
	if _, err := rig.harness.client.JS().Publish(agent, marshalListenerEnvelope(t, e1)); err != nil {
		t.Fatalf("store the held message: %v", err)
	}
	e2, _ := rig.storeEvent(t, agent)
	e3, _ := rig.storeEvent(t, agent)
	// Receive both later frames while the first is still held, before anything can finish it.
	requireFrames(t, first.receive(t, 3), e1, e2, e3)
	// Everything but the held frame is written and acked; the held one waits, in progress.
	awaitAckState(t, rig.consumers, sessionID, 1, e0Seq)

	first.close()
	ledgerMu.Lock()
	held = ""
	ledgerMu.Unlock()
	awaitSessionConsumerStored(t, rig.harness.client.Conn, sessionID)
	second := startSessionStandIn(t, rig.url, sessionID, show)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-2"))
	requireFrames(t, second.receive(t, 3), e1, e2, e3)

	ledgerMu.Lock()
	got := slices.Clone(shown)
	ledgerMu.Unlock()
	want := []string{e0.EventID, e2.EventID, e3.EventID, e1.EventID}
	if !slices.Equal(got, want) {
		t.Fatalf("the session showed %v, want each event once: %v", got, want)
	}
	rig.noneThroughMarker(t, second, sessionID)
}

// A registration's new epoch that the relay loop hears only after a run that restarted after the
// registration took its mark restarts nothing: that run read the session's topics and consumer
// after the plugin subscribed, so every frame it sent went to the connection the registration
// names. A run the registration's own entry write starts is such a run, and the loop hears the
// registration after that run restarted whenever it takes the write's change alone (on CI
// TestSessionConsumerAcksAFrameOnlyOnDone failed so: the second restart sent the message again and
// forgot the frame its done answered). A second restart would send the session every message it
// has not acked again and drop its answers to the frames it holds. A registration with a new epoch
// after the run's restart still restarts it at the ack floor.
func TestSessionConsumerNewEpochHeardAfterTheRunRestartedRestartsNothing(t *testing.T) {
	t.Parallel()
	rig, _ := newRelayRigOnFakeClock(t)
	const sessionID = "ses_epoch_heard_late"
	agent := contracts.LegacyAgentSubject(sessionID)
	standIn := startSessionStandIn(t, rig.url, sessionID, func(relayedFrame) []string { return []string{relayReplyReceived} })
	// A mark taken before the session's relay starts, as a registration takes its own before its
	// entry write starts the relay.
	heard := rig.deps.consumers.mark()
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	held, _ := rig.storeEvent(t, agent)
	first := standIn.receive(t, 1)[0]
	requireFrames(t, []relayedFrame{first}, held)
	var run *relayRun
	withHeldRelayFrame(t, rig, first, func(held *relayFrame) { run = held.run })
	// Observe a newer wake on this run first so the registration that opened it
	// cannot be mistaken for the late notification below.
	barrier := rig.deps.consumers.mark()
	rig.relays.registered(sessionID, false, barrier)
	awaitRelayWake(t, run, barrier)

	// The run has restarted and sent a frame; the loop hears the registration only now.
	rig.relays.registered(sessionID, true, heard)
	awaitRelayWake(t, run, heard)
	marker := rig.noneThroughMarker(t, standIn, sessionID)

	awaitSessionConsumerStored(t, rig.harness.client.Conn, sessionID)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-2"))
	frames := standIn.receive(t, 2)
	requireFrames(t, frames, held, marker.item)
	for _, frame := range frames {
		standIn.reply(frame, relayReplyDone)
	}
	awaitAcked(t, rig.consumers, sessionID, marker.seq)
	rig.noneThroughMarker(t, standIn, sessionID)
}

// awaitRelayWake proves that the relay loop applied a notice to this run rather than replacing it.
func awaitRelayWake(t *testing.T, run *relayRun, mark uint64) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("the original run to receive wake %d", mark), func() (string, bool) {
		select {
		case <-run.done:
			t.Fatal("the relay replaced the original run instead of waking it")
		case got := <-run.resume:
			return fmt.Sprintf("wake %d", got), got == mark
		default:
		}
		return "no wake pending", false
	})
}

// A relay restart sets the consumer's filter to the session's stored topics as they stand under
// the session's consumer lock, not as it read them before it took the lock: a registration that
// stored a topic and wrote its filter while the restart waited keeps that topic, and a message on
// it reaches the session.
func TestSessionConsumerRestartWritesTheTopicsStoredWhenItHoldsTheLock(t *testing.T) {
	t.Parallel()
	rig := newRelayRig(t)
	const sessionID = "ses_restart_stale"
	const followed = "notifications.dispatch.issue.RESTARTSTALE.>"
	agent := contracts.LegacyAgentSubject(sessionID)
	standIn := startSessionStandIn(t, rig.url, sessionID, answerDone)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	before, beforeSeq := rig.storeEvent(t, agent)
	requireFrames(t, standIn.receive(t, 1), before)
	awaitAcked(t, rig.consumers, sessionID, beforeSeq)

	unlock := rig.deps.consumers.locks.lock(sessionID)
	// A new epoch registered after the run's restart replaces the run, whose restart waits for
	// the lock.
	rig.relays.registered(sessionID, true, rig.deps.consumers.mark())
	awaitLockUsers(t, &rig.deps.consumers.locks, sessionID, 2)
	followWhileLocked(t, rig.sessionConsumerRig, sessionID, followed)
	unlock()
	// The restart has written its filter.
	awaitLockUsers(t, &rig.deps.consumers.locks, sessionID, 0)

	item, _ := rig.storeEvent(t, "notifications.dispatch.issue.RESTARTSTALE.comment")
	requireFrames(t, standIn.receive(t, 1), item)
	requireFilters(t, rig.sessionConsumerRig, sessionID, followed)
}

// A registration the loop hears while a run returns on its own is never lost: a wake sent before the
// run's exit is taken by the exit, which asks the loop for a run in its place, and one sent after it
// is refused, so the loop starts that run itself (sessionRelays.apply). A run that decided to return
// (its entry lapsed while it waited to retry) before the registration renewed the entry would
// otherwise end with the registration's wake unread, and nothing would relay the session until its
// next registration.
func TestRelayRunExitTakesOrRefusesEveryWake(t *testing.T) {
	t.Parallel()
	wokenFirst := &relayRun{resume: make(chan uint64, 1)}
	if !wokenFirst.wake(7) {
		t.Fatal("a run that is not returning refused a wake")
	}
	if heard, woken := wokenFirst.exit(); !woken || heard != 7 {
		t.Fatalf("the run's exit took a wake %t of mark %d, want the wake sent before it, of mark 7", woken, heard)
	}

	exitedFirst := &relayRun{resume: make(chan uint64, 1)}
	if _, woken := exitedFirst.exit(); woken {
		t.Fatal("the run's exit found a wake nobody sent")
	}
	if exitedFirst.wake(7) {
		t.Fatal("a returning run took a wake, which nothing would act on")
	}
}

// A run waiting to retry after a failed call or pull restarts at once when the session registers,
// a registration heard while the failed call ran included, rather than waiting its backoff out.
func TestRelayRunRetryWaitEndsOnAWake(t *testing.T) {
	t.Parallel()
	run := &relayRun{resume: make(chan uint64, 1)}
	run.wake(1)
	fake := clocktest.New(time.Unix(0, 0))
	goesOn := make(chan bool, 1)
	go func() { goesOn <- run.waitRetry(t.Context(), fake, relayRetryFirst) }()
	if !testwait.Receive(t, "the retry wait to end on the wake sent before it", goesOn) {
		t.Fatal("the retry wait reported the run stopped")
	}
}

// newRestartableRun registers a session in consumer mode on a relay rig that does not hold its
// machine's durable binding, so no relay of the rig's own pulls the session's consumer, and
// returns a run of that session's relay for the test to drive itself.
func newRestartableRun(t *testing.T, prefix string) (*relayRig, *relayRun) {
	t.Helper()
	rig := newRelayRigUnowned(t, relayPauseFirst, relayPauseMax)
	sessionID := prefix + id.New()
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	return rig, &relayRun{sessionID: sessionID, resume: make(chan uint64, 1)}
}

// restartRun restarts run's consumer at its ack floor as the relay does (sessionRelays.restart)
// and stops the pull it starts, as a pull that fails at once leaves it; a restart that starts no
// pull fails the test.
func (rig *relayRig) restartRun(t *testing.T, run *relayRun) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, pull, outcome := rig.relays.restart(ctx, run)
	if pull == nil {
		t.Fatalf("the restart started no pull (outcome %d):\n%s", outcome, rig.harness.logs.String())
	}
	pull.Stop()
}

// A wake the loop sent while a run relayed, before a restart of the run that started its pull,
// costs the run no step of its retry backoff: that restart read the session's stored topics after
// the registration, so the retry wait of a failure after it runs in full (relayRun.dropWake).
// Kept, the wake ended that wait at once, the restart after it met the same failure, and the
// session waited the doubled backoff.
func TestRelayRunWakeFromBeforeARestartCostsNoRetryStep(t *testing.T) {
	t.Parallel()
	rig, run := newRestartableRun(t, "ses_wake_before_restart_")
	if !run.wake(rig.relays.delivery.mark()) {
		t.Fatal("a run that is not returning refused a wake")
	}
	rig.restartRun(t, run)
	const backoff = 300 * time.Millisecond
	started := time.Now()
	if !run.waitRetry(context.Background(), clock.Real(), backoff) {
		t.Fatal("the retry wait reported the run stopped")
	}
	if waited := time.Since(started); waited < backoff {
		t.Fatalf("the retry wait after a restart that started its pull ended after %s, want its whole %s backoff: the wake sent before that restart cut it short", waited.Round(time.Millisecond), backoff)
	}
}

// A wake sent after a run's restart started its pull is a registration that restart did not
// read, and it still ends the retry wait of a failure after the restart at once: the restart
// drops only the wake waiting when its pull starts (relayRun.dropWake), not every wake.
func TestRelayRunWakeAfterARestartEndsTheRetryWaitAtOnce(t *testing.T) {
	t.Parallel()
	rig, run := newRestartableRun(t, "ses_wake_after_restart_")
	rig.restartRun(t, run)
	if !run.wake(rig.relays.delivery.mark()) {
		t.Fatal("a run that is not returning refused a wake")
	}
	goesOn := make(chan bool, 1)
	go func() { goesOn <- run.waitRetry(context.Background(), clock.Real(), time.Hour) }()
	select {
	case ok := <-goesOn:
		if !ok {
			t.Fatal("the retry wait reported the run stopped")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the retry wait did not end on the wake sent after the restart that started the run's pull")
	}
}

// A paused run waits its whole pause backoff out when the wake sent before the pause began is for
// a registration heard before the frame it paused on went out (relayRun.waitPause takes that wake
// and drops it), so such a registration costs the session no step of its backoff, and only one
// heard after that frame ends it. The pause below is 300 ms and must last at least that long with
// such a wake sent before it; an hour-long pause, with such a wake sent before it too, must still
// be running 300 ms in and end within 5 s of the wakes sent during it, each heard after the frame.
// Kept, the wake sent before ended each pause at once.
func TestRelayRunPauseOutlastsAWakeHeardBeforeItsFrame(t *testing.T) {
	t.Parallel()
	// from is the mark of the frame the run paused on: a wake at or below it was heard before
	// that frame went out, one above it after.
	const from = 5
	run := &relayRun{resume: make(chan uint64, 1)}
	if !run.wake(from) {
		t.Fatal("a run that is not returning refused a wake")
	}
	const pause = 300 * time.Millisecond
	started := time.Now()
	if goesOn, woken := run.waitPause(context.Background(), clock.Real(), pause, from); !goesOn || woken {
		t.Fatalf("the pause reported goesOn %t, woken %t, want the run going on, its backoff waited out", goesOn, woken)
	}
	if waited := time.Since(started); waited < pause {
		t.Fatalf("the pause ended after %s, want its whole %s: the wake sent before it began cut it short", waited.Round(time.Millisecond), pause)
	}

	if !run.wake(from) {
		t.Fatal("a run that is not returning refused a wake")
	}
	goesOn := make(chan bool, 1)
	go func() {
		ok, _ := run.waitPause(context.Background(), clock.Real(), time.Hour, from)
		goesOn <- ok
	}()
	select {
	case <-goesOn:
		t.Fatalf("an hour-long pause ended within %s on the wake sent before it began", pause)
	case <-time.After(pause):
	}
	// Woken again and again, so a wake lands after the pause has begun whenever it began.
	ended := time.After(5 * time.Second)
	for {
		run.wake(from + 1)
		select {
		case ok := <-goesOn:
			if !ok {
				t.Fatal("the pause reported the run stopped")
			}
			return
		case <-ended:
			t.Fatal("the pause did not end on the wakes sent during it")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// A session that stops answering is taken for unreachable: within the receipt wait of the oldest
// frame it has not answered the relay sends nothing more, and it logs that once. It resumes on its
// own, with no registration: after its pause backoff it restarts at the ack floor and sends the
// unanswered frame and the one stored during the pause, in stream order, which a session that is
// answering again takes once.
func TestSessionConsumerUnreachableSessionPausesAndSendsAgainAfterItsBackoff(t *testing.T) {
	t.Parallel()
	rig, fake := newRelayRigOnFakeClock(t)
	const sessionID = "ses_unreachable"
	standIn, e1, e2, deadline := pauseSessionRelay(t, rig, fake, sessionID)

	fake.Set(deadline.Add(-time.Nanosecond))
	requireRelayStillPaused(t, fake, deadline, standIn)
	standIn.silent.Store(false)
	fake.Set(deadline)
	requireFrames(t, standIn.receive(t, 2), e1, e2)
	rig.noneThroughMarker(t, standIn, sessionID)
	requireOnePause(t, rig, sessionID)
}

// A registration resumes a paused relay at once, long before its backoff would send again.
func TestSessionConsumerUnreachableSessionResumesAtOnceWhenItRegisters(t *testing.T) {
	t.Parallel()
	rig, fake := newRelayRigOnFakeClock(t)
	const sessionID = "ses_unreachable_registers"
	standIn, e1, e2, deadline := pauseSessionRelay(t, rig, fake, sessionID)

	requireRelayStillPaused(t, fake, deadline, standIn)
	standIn.silent.Store(false)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	requireFrames(t, standIn.receive(t, 2), e1, e2)
	rig.noneThroughMarker(t, standIn, sessionID)
	requireOnePause(t, rig, sessionID)
}

// pauseSessionRelay drives the receipt deadline until waitPause arms the production backoff.
// It stores another message only after that timer proves the relay stopped pulling.
func pauseSessionRelay(t *testing.T, rig *relayRig, fake *clocktest.Fake, sessionID string) (*sessionStandIn, contracts.Envelope, contracts.Envelope, time.Time) {
	t.Helper()
	agent := contracts.LegacyAgentSubject(sessionID)
	standIn := startSessionStandIn(t, rig.url, sessionID, answerDone)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	before, beforeSeq := rig.storeEvent(t, agent)
	requireFrames(t, standIn.receive(t, 1), before)
	awaitAcked(t, rig.consumers, sessionID, beforeSeq)

	standIn.silent.Store(true)
	unanswered, _ := rig.storeEvent(t, agent)
	requireFrames(t, standIn.receive(t, 1), unanswered)
	awaitSessionConsumerStored(t, rig.harness.client.Conn, sessionID)
	expireReceiptWait(t, fake)
	deadline := fake.Now().Add(relayPauseFirst)
	fake.AwaitArmedAt(t, "the relay's pause backoff in waitPause", deadline)
	duringPause, _ := rig.storeEvent(t, agent)
	return standIn, unanswered, duringPause, deadline
}

// requireRelayStillPaused checks the timer and frames without advancing the clock.
func requireRelayStillPaused(t *testing.T, fake *clocktest.Fake, deadline time.Time, standIn *sessionStandIn) {
	t.Helper()
	armed := fake.Armed()
	if !slices.ContainsFunc(armed, deadline.Equal) {
		t.Fatalf("the relay's pause timer at %s is not armed before resume: %v", deadline, armed)
	}
	select {
	case frame := <-standIn.frames:
		t.Fatalf("the session received seq %d event %s before the pause ended", frame.seq, frame.item.EventID)
	default:
	}
}

func requireOnePause(t *testing.T, rig *relayRig, sessionID string) {
	t.Helper()
	logs := rig.harness.logs.String()
	if lines := len(edgeSessionLogLines(logs, "INFO", relayPausedPrefix, sessionID)); lines != 1 {
		t.Fatalf("the pause for %s was logged %d times, want once for the episode:\n%s", sessionID, lines, logs)
	}
}

// A topic the session follows from a registration on reaches it through its consumer.
func TestSessionConsumerEventPublishedJustAfterAFollowIsRelayed(t *testing.T) {
	t.Parallel()
	rig := newRelayRig(t)
	const sessionID = "ses_follow"
	const topic = "notifications.dispatch.issue.FOLLOW.>"
	standIn := startSessionStandIn(t, rig.url, sessionID, answerDone)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	before, _ := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))
	requireFrames(t, standIn.receive(t, 1), before)

	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1", topic))
	followed, _ := rig.storeEvent(t, "notifications.dispatch.issue.FOLLOW.comment")
	requireFrames(t, standIn.receive(t, 1), followed)
}

// A relay frame travels over core NATS only: after frames are relayed, the stream holds nothing on
// the relay subject.
func TestSessionConsumerRelaySubjectIsNotStored(t *testing.T) {
	t.Parallel()
	rig := newRelayRig(t)
	const sessionID = "ses_not_stored"
	standIn := startSessionStandIn(t, rig.url, sessionID, answerDone)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	first, _ := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))
	second, _ := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))
	requireFrames(t, standIn.receive(t, 2), first, second)

	info, err := rig.harness.client.JS().StreamInfo(bus.Stream, &natsgo.StreamInfoRequest{SubjectsFilter: bus.DeliverSubjectPrefix + ">"})
	if err != nil {
		t.Fatalf("read the stream: %v", err)
	}
	if len(info.State.Subjects) != 0 {
		t.Fatalf("the stream holds messages on relay subjects: %v", info.State.Subjects)
	}
	if _, err := rig.harness.client.JS().GetLastMsg(bus.Stream, bus.DeliverSubject(sessionID)); !errors.Is(err, natsgo.ErrMsgNotFound) {
		t.Fatalf("the stream's last message on %s: %v, want none", bus.DeliverSubject(sessionID), err)
	}
}

// A listener killed while it relays a session (SIGKILL, no shutdown) relays the frames stored while
// it was down, from its watched session cache, with no new registration.
func TestSessionConsumerFramesStoredWhileTheOwnerWasDownArriveAfterItsRestart(t *testing.T) {
	t.Parallel()
	binary := cmdtest.Build(t, "envoy-listener")
	uri := testnats.URL(t)
	const machineID = "relay-owner"
	listener := startListenerProcess(t, binary, uri, machineID)
	listener.waitHealthy(t)
	sessionID := "ses_owner_killed_" + id.New()
	agent := contracts.LegacyAgentSubject(sessionID)
	midFlight := newEnvelope("agent", agent, "in flight when the listener died")
	var midFlightSeen atomic.Bool
	standIn := startSessionStandIn(t, uri, sessionID, func(frame relayedFrame) []string {
		if frame.item.EventID == midFlight.EventID && !midFlightSeen.Swap(true) {
			// The session is still writing it when the listener dies; its done reaches nobody.
			return []string{relayReplyReceived}
		}
		return answerDone(frame)
	})
	consumers := observeConsumers(t, uri)
	postListener(t, listener.port, "/v1/interests/subscribe", consumerRegistration(sessionID, "epoch-1"))
	publisher := connectPublisher(t, uri)
	before := newEnvelope("agent", agent, "before the kill")
	publish(t, publisher, before)
	requireFrames(t, standIn.receive(t, 1), before)
	info, err := consumers.Info(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("read the session's consumer: %v", err)
	}
	awaitAcked(t, consumers, sessionID, info.Delivered.Stream)
	publish(t, publisher, midFlight)
	requireFrames(t, standIn.receive(t, 1), midFlight)

	if err := listener.Cmd.Process.Kill(); err != nil {
		t.Fatalf("kill the listener: %v", err)
	}
	testwait.Receive(t, "the killed listener to exit", listener.Exited)
	var down []contracts.Envelope
	for i := range 3 {
		item := newEnvelope("agent", agent, fmt.Sprintf("while the listener was down %d", i))
		publish(t, publisher, item)
		down = append(down, item)
	}

	// The restarted listener restarts the session's relay at the ack floor, which deletes the
	// consumer holding the frame the session never finished and creates it again.
	awaitSessionConsumerStored(t, publisher.Conn, sessionID)
	restarted := startListenerProcess(t, binary, uri, machineID)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the restarted listener's output:\n%s", restarted.Output.String())
		}
	})
	frames := standIn.receive(t, 4)
	requireFrames(t, frames, append([]contracts.Envelope{midFlight}, down...)...)
	marker := standIn.noneThroughPublishedMarker(t, publisher, agent, "after the restarted listener caught up")
	awaitAcked(t, consumers, sessionID, marker.seq)
}

// A relay that loses its session returns the message it holds at once: the listener that takes the
// session over is delivered it straight away, rather than the session waiting out
// bus.SessionConsumerAckWait (60 s, internal/bus/session_consumers.go) for the server to deliver
// the message again.
func TestSessionConsumerRelayLosingItsSessionReturnsTheMessageItHolds(t *testing.T) {
	t.Parallel()
	// Freeze the receipt clock so the frame stays held until ownership is lost.
	rig, _ := newRelayRigOnFakeClock(t)
	sessionID := "ses_relay_lost_" + id.New()
	// A nil answer leaves the stand-in silent, so the frame stays outstanding and its message
	// stays delivered and unacked.
	standIn := startSessionStandIn(t, rig.url, sessionID, nil)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	stored, seq := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))
	frames := standIn.receive(t, 1)
	requireFrames(t, frames, stored)
	delays := recordRelayNaks(t, rig, frames)
	awaitAckState(t, rig.consumers, sessionID, 1, 0)

	// Losing the machine's durable binding cancels the run that holds the message
	// (sessionRelays.stopAll). A session moving to another listener cancels it through
	// sessionRelays.apply instead; both end in the run's one deferred release, which is what this
	// row exercises. The cancelled run returns the frame it holds, so the session's next owner --
	// this pull, which stands in for the listener the session moved to -- is delivered that
	// message again at once.
	rig.relays.setOwned(false)
	requireWholeRelayHandOver(t, rig, sessionID, 1)
	requireImmediateRelayNaks(t, delays, len(frames))
	ctx := testwait.Context(t)
	pull, err := rig.consumers.Pull(ctx, sessionID)
	if err != nil {
		t.Fatalf("pull the session's consumer as its next owner: %v", err)
	}
	defer pull.Stop()
	msg, err := pull.Next(ctx)
	if err != nil || msg.StreamSeq != seq || msg.Delivered != 2 {
		t.Fatalf("the session's next owner was delivered seq %d (delivery %d), %v; want the message the cancelled relay held, seq %d, as delivery 2 rather than after bus.SessionConsumerAckWait (%s)",
			msg.StreamSeq, msg.Delivered, err, seq, bus.SessionConsumerAckWait)
	}
}

// A hand-over that could not reach the server says so: its line names the error and counts
// nothing returned, rather than reporting a whole hand-over. A reader told the messages were
// given back expects the session's next owner to be delivered them at once, while in truth every
// one of them waits out bus.SessionConsumerAckWait (60 s). The row holds the level the line is
// written at and both halves of the error it carries, not only which of the two lines is
// written, because the level and the error are what a reader and an alert key on.
func TestSessionConsumerRelayHandOverThatReachesNoServerSaysSo(t *testing.T) {
	t.Parallel()
	// Freeze the receipt clock so the frame stays held until ownership is lost.
	rig, _ := newRelayRigOnFakeClock(t)
	sessionID := "ses_relay_handover_lost_" + id.New()
	// A nil answer leaves the stand-in silent, so the frame stays outstanding and its message
	// stays delivered and unacked.
	standIn := startSessionStandIn(t, rig.url, sessionID, nil)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	stored, _ := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))
	requireFrames(t, standIn.receive(t, 1), stored)
	awaitAckState(t, rig.consumers, sessionID, 1, 0)

	// Closing the listener's own session-consumer connection leaves the hand-over nothing to
	// reach the server with, as a listener whose connection is gone when it loses the session
	// has: the nak of the frame the run holds and the drain of its pull both fail on it. The
	// test reads the consumers through a connection of its own, which this leaves open.
	rig.deps.consumers.close()
	rig.relays.setOwned(false)

	const failed = "session relay stopped; it could not give the server back every message it held, and each one it did not is delivered again only after the consumer's ack wait"
	const whole = "session relay stopped; it gave the server back the messages it held, so they are delivered again at once rather than after the consumer's ack wait"
	awaitLogLine(t, rig, failed)
	// The log is read once the hand-over line is in it: before that the run has written neither
	// line, and a missing line of a whole hand-over would say nothing.
	logs := rig.harness.logs.String()
	// warnLinesNaming answers every WARN record naming the session, and a relay whose connection
	// is closed writes others, so the hand-over's own line is picked out by its message.
	var reports []map[string]any
	for _, record := range warnLinesNaming(logs, sessionID) {
		if record["msg"] == failed {
			reports = append(reports, record)
		}
	}
	if len(reports) != 1 {
		t.Fatalf("%d WARN records report a failed hand-over of session %s, want exactly 1:\n%s", len(reports), sessionID, logs)
	}
	report := reports[0]
	// A number of a log record decodes from JSON as a float64, so the count reads as one here.
	if returned, ok := report["returned"].(float64); !ok || returned != 0 {
		t.Fatalf("the hand-over line of session %s counts returned %#v, want the number 0: it reached the server with nothing at all:\n%v", sessionID, report["returned"], report)
	}
	// The two halves of the hand-over are held apart, so that a failure says which of them the
	// line left out: the relay's own naks, and the drain of its pull.
	failure, _ := report["error"].(string)
	if !strings.Contains(failure, "the relay of session") {
		t.Fatalf("the hand-over line of session %s names error %q, want it naming the relay's own naks, which failed:\n%v", sessionID, failure, report)
	}
	if !strings.Contains(failure, "could not be drained") {
		t.Fatalf("the hand-over line of session %s names error %q, want it naming the drain of its pull, which failed:\n%v", sessionID, failure, report)
	}
	if strings.Contains(logs, whole) {
		t.Fatalf("the run reported a whole hand-over as well, having reached the server with nothing at all:\n%s", logs)
	}
}

// A relay whose pull the close of its connection ended before it lost its session still says its
// hand-over failed. The close is a connection event, which ends the pull
// (bus.ErrSessionPullReconnected), so the run keeps that pull and the frame it holds
// (relayRun.lost) while its restart fails on the closed connection and it waits out its retry;
// losing the session then hands them over, and the hand-over writes the failed line with returned
// 0 and both halves of the error. The row above takes the session away right after the close, so
// the pull's end and the loss of the session can come in either order there; this row waits for
// the relay's line that the pull was lost before it takes the session away, so every run of it
// holds the order in which the pull ends first. A run that forgot the lost pull's frame when the
// pull ended held nothing once the session went: it wrote no hand-over line, and nothing said that
// the message waited out bus.SessionConsumerAckWait (60 s).
func TestARelayWhosePullTheCloseEndedBeforeItLostTheSessionStillSaysItsHandOverFailed(t *testing.T) {
	t.Parallel()
	// The receipt wait is longer than the row, so the relay cannot pause, and so forget the frame
	// it holds, before the row takes the session away.
	rig := newRelayRigReceipt(t, relayPauseFirst, relayPauseMax, 30*time.Second)
	sessionID := "ses_relay_lost_pull_handover_" + id.New()
	// A nil answer leaves the stand-in silent, so the frame stays outstanding and its message
	// stays delivered and unacked.
	standIn := startSessionStandIn(t, rig.url, sessionID, nil)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	stored, _ := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))
	requireFrames(t, standIn.collect(t, 1, 5*time.Second), stored)
	awaitAckState(t, rig.consumers, sessionID, 1, 0)

	// Closing the listener's own session-consumer connection ends the relay's pull, and leaves
	// the hand-over nothing to reach the server with, as in the row above. The relay logs the
	// pull's end before it restarts, so the session is taken away only once that line names it.
	rig.deps.consumers.close()
	const pullLost = "session relay pull lost with its connection; restarting at the ack floor at once"
	testwait.Eventually(t, "the relay of session "+sessionID+" to log "+pullLost, func() bool {
		return len(linesIn(rig.harness.logs.String(), pullLost, map[string]any{"session_id": sessionID})) > 0
	})
	rig.relays.setOwned(false)

	const failed = "session relay stopped; it could not give the server back every message it held, and each one it did not is delivered again only after the consumer's ack wait"
	const whole = "session relay stopped; it gave the server back the messages it held, so they are delivered again at once rather than after the consumer's ack wait"
	awaitLogLine(t, rig, failed)
	// The log is read once the hand-over line is in it: before that the run has written neither
	// line, and a missing line of a whole hand-over would say nothing.
	logs := rig.harness.logs.String()
	// warnLinesNaming answers every WARN record naming the session, and a relay whose connection
	// is closed writes others, so the hand-over's own line is picked out by its message.
	var reports []map[string]any
	for _, record := range warnLinesNaming(logs, sessionID) {
		if record["msg"] == failed {
			reports = append(reports, record)
		}
	}
	if len(reports) != 1 {
		t.Fatalf("%d WARN records report a failed hand-over of session %s, want exactly 1:\n%s", len(reports), sessionID, logs)
	}
	report := reports[0]
	// A number of a log record decodes from JSON as a float64, so the count reads as one here.
	if returned, ok := report["returned"].(float64); !ok || returned != 0 {
		t.Fatalf("the hand-over line of session %s counts returned %#v, want the number 0: it reached the server with nothing at all:\n%v", sessionID, report["returned"], report)
	}
	// The two halves of the hand-over are held apart, so that a failure says which of them the
	// line left out: the relay's own naks of the lost pull's frame, and the drain of that pull.
	failure, _ := report["error"].(string)
	if !strings.Contains(failure, "the relay of session") {
		t.Fatalf("the hand-over line of session %s names error %q, want it naming the relay's own naks, which failed:\n%v", sessionID, failure, report)
	}
	if !strings.Contains(failure, "could not be drained") {
		t.Fatalf("the hand-over line of session %s names error %q, want it naming the drain of its pull, which failed:\n%v", sessionID, failure, report)
	}
	if strings.Contains(logs, whole) {
		t.Fatalf("the run reported a whole hand-over as well, having reached the server with nothing at all:\n%s", logs)
	}
}

// A relay whose pull failed before it lost its session still says its hand-over failed. A close
// fails the pull, rather than ending it with its connection event (bus.ErrSessionPullReconnected),
// when it comes while the pull request in flight has delivered every message it asked for: the
// relay's next call of the pull then publishes the next request before it waits for a message
// (bus.SessionPull.Next), and that publish fails on the closed connection. A pull request asks for
// the consumer's MaxAckPending, bus.SessionConsumerMaxAckPending, so the row stores that many
// messages, the last a role message, before the relay starts, and holds the relay in its claim
// read of that last one (takeoverFaultSet.relayClaimRead) while it closes the listener's
// session-consumer connection. Let go, the relay gives the role message back and pulls again, the
// pull ends with relayRetry, and the relay logs that before it waits out its retry; the row takes
// the session away only once that line names it. The run keeps the failed pull and the frames it
// holds (relayRun.lost), so losing the session hands them over, and the hand-over writes the
// failed line with returned 0 and both halves of the error, as in the rows above. A run that
// forgot the frames when the pull failed held nothing once the session went: it wrote no
// hand-over line, and nothing said that the messages waited out bus.SessionConsumerAckWait (60 s).
func TestARelayWhosePullFailedBeforeItLostTheSessionStillSaysItsHandOverFailed(t *testing.T) {
	t.Parallel()
	// The relay starts only once every message is stored (setOwned below), so its first pull
	// request is delivered every one of them at once, before the request's expiry could end it.
	rig := newRelayRigUnowned(t, relayPauseFirst, relayPauseMax)
	// The receipt wait is longer than the row, so the relay cannot pause, and so forget the
	// frames it holds, before the row takes the session away. It is set before the relay starts.
	rig.relays.receiptWait = 10 * time.Minute
	sessionID := "ses_relay_failed_pull_handover_" + id.New()
	// No stand-in reads the session's relay subject, so every frame stays outstanding and its
	// message stays delivered and unacked.
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	agent := contracts.LegacyAgentSubject(sessionID)
	// The consumer delivers at most bus.SessionConsumerMaxAckPending messages unacked, the count
	// the relay's pull request asks for, so that request delivers each of these and nothing else.
	// The relay sends every one but the last as a frame.
	for range bus.SessionConsumerMaxAckPending - 1 {
		rig.storeEvent(t, agent)
	}
	// The role mark makes the last message a role message, whose role's claim the relay reads
	// before it sends it (takeOverFrame); the row holds the relay in that read.
	last := listenerTestEnvelope(agent, "relay-test-"+id.New())
	last.Role = "relay-failed-pull"
	if _, err := rig.harness.client.JS().Publish(agent, marshalListenerEnvelope(t, last)); err != nil {
		t.Fatalf("store the role message on %s: %v", agent, err)
	}
	reached := make(chan struct{}, 1)
	release := make(chan struct{})
	var released sync.Once
	letGo := func() { released.Do(func() { close(release) }) }
	// A row that fails while it holds the relay lets it go, so the relay's stop at cleanup does
	// not wait on the row.
	t.Cleanup(letGo)
	refused := errors.New("the row held the relay in its claim read and refused the read")
	setTakeoverFaults(t, rig.harness.config, takeoverFaultSet{
		relayClaimRead: func(string) error {
			select {
			case reached <- struct{}{}:
			default:
			}
			<-release
			return refused
		},
	})
	rig.relays.setOwned(true)
	select {
	case <-reached:
	case <-time.After(time.Minute):
		t.Fatalf("the relay of session %s did not reach the role message, the last of the %d messages its pull request asks for, within 1m", sessionID, bus.SessionConsumerMaxAckPending)
	}

	// The relay has taken the last message its pull request may deliver, so its next call of the
	// pull publishes a request first. Closing the listener's own session-consumer connection now
	// fails that publish, and leaves the hand-over nothing to reach the server with, as in the
	// rows above. The refused claim read has the relay give the role message back, which fails on
	// the closed connection too, and pull again.
	rig.deps.consumers.close()
	letGo()
	const pullFailed = "session relay pull ended; restarting at the ack floor"
	var ended []map[string]any
	testwait.Eventually(t, "the relay of session "+sessionID+" to log "+pullFailed, func() bool {
		ended = linesIn(rig.harness.logs.String(), pullFailed, map[string]any{"session_id": sessionID})
		return len(ended) > 0
	})
	if failure, _ := ended[0]["error"].(string); !strings.Contains(failure, natsgo.ErrConnectionClosed.Error()) {
		t.Fatalf("the pull of session %s ended with error %q, want the publish of its next pull request failing on the closed connection (%q):\n%v", sessionID, failure, natsgo.ErrConnectionClosed, ended[0])
	}
	rig.relays.setOwned(false)

	const failed = "session relay stopped; it could not give the server back every message it held, and each one it did not is delivered again only after the consumer's ack wait"
	const whole = "session relay stopped; it gave the server back the messages it held, so they are delivered again at once rather than after the consumer's ack wait"
	awaitLogLine(t, rig, failed)
	// The log is read once the hand-over line is in it: before that the run has written neither
	// line, and a missing line of a whole hand-over would say nothing.
	logs := rig.harness.logs.String()
	// warnLinesNaming answers every WARN record naming the session, and a relay whose connection
	// is closed writes others, so the hand-over's own line is picked out by its message.
	var reports []map[string]any
	for _, record := range warnLinesNaming(logs, sessionID) {
		if record["msg"] == failed {
			reports = append(reports, record)
		}
	}
	if len(reports) != 1 {
		t.Fatalf("%d WARN records report a failed hand-over of session %s, want exactly 1:\n%s", len(reports), sessionID, logs)
	}
	report := reports[0]
	// A number of a log record decodes from JSON as a float64, so the count reads as one here.
	if returned, ok := report["returned"].(float64); !ok || returned != 0 {
		t.Fatalf("the hand-over line of session %s counts returned %#v, want the number 0: it reached the server with nothing at all:\n%v", sessionID, report["returned"], report)
	}
	// The two halves of the hand-over are held apart, so that a failure says which of them the
	// line left out: the relay's own naks of the failed pull's frames, and the drain of that pull.
	failure, _ := report["error"].(string)
	if !strings.Contains(failure, "the relay of session") {
		t.Fatalf("the hand-over line of session %s names error %q, want it naming the relay's own naks, which failed:\n%v", sessionID, failure, report)
	}
	if !strings.Contains(failure, "could not be drained") {
		t.Fatalf("the hand-over line of session %s names error %q, want it naming the drain of its pull, which failed:\n%v", sessionID, failure, report)
	}
	if strings.Contains(logs, whole) {
		t.Fatalf("the run reported a whole hand-over as well, having reached the server with nothing at all:\n%s", logs)
	}
}

// A relay whose pull the close of its connection ended still says its hand-over when the run then
// finds its session gone before the loop cancels it, naming the lookup's reason. The close is a
// connection event, which ends the pull (bus.ErrSessionPullReconnected), so the run keeps that
// pull and the frame it holds while its restart fails on the closed connection and it waits out
// its retry. The session's record then lapses out of the cache: the registry judges it at a clock
// the row moves past the record's age, which fires no watch event, so the loop's prune interval is
// the only thing that would cancel the run and it does not reach it while the row runs. The run's
// own lookup reads the session gone while its context is still live and hands the kept pull's frame
// over at once, naming session_gone. A run that handed the kept pull nothing there wrote no
// hand-over line, and nothing said that the message waited out bus.SessionConsumerAckWait (60 s).
func TestARelayWhosePullFailedBeforeItFoundItsSessionGoneStillSaysItsHandOver(t *testing.T) {
	t.Parallel()
	// The registry judges the session's record at a clock the row moves, so the record lapses out
	// of the cache without the row waiting its age out. The maximum age is far longer than the
	// row, so the expiry timer, armed on that clock at the registration, does not fire while the
	// row runs; only moving the clock past the age makes the lookup read the record gone.
	clock := &stateClock{}
	rig := newRelayRigUnowned(t, relayPauseFirst, relayPauseMax,
		session.WithSessionTTL(2*session.GoneHorizon), session.WithSessionClock(clock.Now))
	// The receipt wait is longer than the row, so the relay cannot pause, and so forget the frame
	// it holds, before the row takes the session away. It is set before the relay starts.
	rig.relays.receiptWait = 30 * time.Second
	rig.relays.setOwned(true)
	sessionID := "ses_relay_failed_pull_gone_" + id.New()
	// A nil answer leaves the stand-in silent, so the frame stays outstanding and its message
	// stays delivered and unacked.
	standIn := startSessionStandIn(t, rig.url, sessionID, nil)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	stored, _ := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))
	requireFrames(t, standIn.collect(t, 1, 5*time.Second), stored)
	awaitAckState(t, rig.consumers, sessionID, 1, 0)

	// Closing the listener's own session-consumer connection ends the relay's pull, and leaves the
	// hand-over nothing to reach the server with. The relay logs the pull's end before it
	// restarts, so the record is lapsed only once that line names it; the restart then fails on the
	// closed connection and the run keeps the pull and its frame.
	rig.deps.consumers.close()
	const pullLost = "session relay pull lost with its connection; restarting at the ack floor at once"
	testwait.Eventually(t, "the relay of session "+sessionID+" to log "+pullLost, func() bool {
		return len(linesIn(rig.harness.logs.String(), pullLost, map[string]any{"session_id": sessionID})) > 0
	})
	// Moving the clock past the record's age lapses it out of the cache with no watch event, so the
	// run's own lookup reads the session gone while its context is still live and the loop has not
	// cancelled it.
	clock.advance(3 * session.GoneHorizon)

	const failed = "session relay stopped; it could not give the server back every message it held, and the session has no record, so nothing relays it; the messages it held stand on the session's consumer, those it could not give back only once their ack wait passes, and nobody is delivered them where a stop or a reap deleted that consumer with the record"
	awaitLogLine(t, rig, failed)
	logs := rig.harness.logs.String()
	// warnLinesNaming answers every WARN record naming the session, and a relay whose connection is
	// closed writes others, so the hand-over's own line is picked out by its message.
	var reports []map[string]any
	for _, record := range warnLinesNaming(logs, sessionID) {
		if record["msg"] == failed {
			reports = append(reports, record)
		}
	}
	if len(reports) != 1 {
		t.Fatalf("%d WARN records report the session-gone hand-over of session %s, want exactly 1: the run's lookup read the session gone and handed the kept pull's frame over:\n%s", len(reports), sessionID, logs)
	}
	report := reports[0]
	// The line names the reason the lookup gave, not the one a cancellation would carry.
	if report["reason"] != "session_gone" {
		t.Fatalf("the hand-over line of session %s names reason %#v, want session_gone:\n%v", sessionID, report["reason"], report)
	}
	// A number of a log record decodes from JSON as a float64, so the count reads as one here.
	if returned, ok := report["returned"].(float64); !ok || returned != 0 {
		t.Fatalf("the hand-over line of session %s counts returned %#v, want the number 0: it reached the server with nothing at all:\n%v", sessionID, report["returned"], report)
	}
}

// A relay whose pull ended and then restarted hands over only what the new pull held, not the frame
// the first pull held, which the restart forgot and stopped. A reconnect of the session-consumer
// connection ends the pull (bus.ErrSessionPullReconnected) and the run keeps it; the relay restarts
// at the ack floor on the connection that came back, which starts the next pull and forgets and
// stops the kept one, and that pull delivers the held message again. Losing the session then hands
// the new pull over alone: one hand-over line, which gives the message back once rather than a
// second time. A run that kept the first pull across the restart handed it over as well, writing a
// second hand-over line and naking its frame again.
func TestARelayWhosePullEndedThenRestartedHandsOverOnlyWhatTheNewPullHeld(t *testing.T) {
	t.Parallel()
	// The receipt wait is longer than the row, so the relay cannot pause, and so forget the frame
	// it holds, before the row takes the session away.
	rig := newRelayRigReceipt(t, relayPauseFirst, relayPauseMax, 30*time.Second)
	sessionID := "ses_relay_restart_handover_" + id.New()
	// A nil answer leaves the stand-in silent, so the frame stays outstanding and its message
	// stays delivered and unacked.
	standIn := startSessionStandIn(t, rig.url, sessionID, nil)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	stored, _ := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))
	requireFrames(t, standIn.collect(t, 1, 5*time.Second), stored)
	awaitAckState(t, rig.consumers, sessionID, 1, 0)

	// Reconnecting the session-consumer connection in place ends the relay's pull, which the run
	// keeps, and the relay restarts at the ack floor on the connection that came back: the restart
	// starts the next pull and forgets and stops the kept one, and the new pull delivers the held
	// message again. The row waits for the pull's end to be logged and for that redelivery, so the
	// new pull is the one the run holds when it loses its session.
	if err := rig.deps.consumers.consumers.ForceReconnect(); err != nil {
		t.Fatalf("reconnect the session-consumer connection in place: %v", err)
	}
	const pullLost = "session relay pull lost with its connection; restarting at the ack floor at once"
	testwait.Eventually(t, "the relay of session "+sessionID+" to log "+pullLost, func() bool {
		return len(linesIn(rig.harness.logs.String(), pullLost, map[string]any{"session_id": sessionID})) > 0
	})
	requireFrames(t, standIn.collect(t, 1, 30*time.Second), stored)
	awaitAckState(t, rig.consumers, sessionID, 1, 0)

	// The machine's durable binding being lost cancels the run, which hands over the pull it
	// holds, the new one.
	rig.relays.setOwned(false)

	const whole = "session relay stopped; it gave the server back the messages it held, so they are delivered again at once rather than after the consumer's ack wait"
	awaitLogLine(t, rig, whole)
	logs := rig.harness.logs.String()
	reports := linesIn(logs, whole, map[string]any{"session_id": sessionID})
	if len(reports) != 1 {
		t.Fatalf("%d records report a hand-over of session %s, want exactly 1: the restart forgot the first pull's frame, so only the new pull is handed over:\n%s", len(reports), sessionID, logs)
	}
	// A number of a log record decodes from JSON as a float64, so the count reads as one here. Only
	// the message the new pull held is given back; the first pull's frame is not naked a second time.
	if returned, ok := reports[0]["returned"].(float64); !ok || returned != 1 {
		t.Fatalf("the hand-over line of session %s counts returned %#v, want the number 1:\n%v", sessionID, reports[0]["returned"], reports[0])
	}
}

// A relay whose pull ended while its session-consumer connection was down, and which loses its
// session once that connection is back and before a restart starts its next pull, says its
// hand-over was whole. The row stores the consumer's MaxAckPending
// (bus.SessionConsumerMaxAckPending) messages, the count the relay's pull request asks for, the
// first of which the session's stand-in leaves unanswered and the last a role message, and holds
// the relay in its claim read of that last one (takeoverFaultSet.relayClaimRead) while it takes the
// listener's main connection and then its session-consumer connection off NATS through their
// proxies. Let go, the relay gives the role message back and pulls again, and nats.go refuses the
// publish of its next pull request while it reconnects (bus.ErrReconnecting): the pull ends with
// relayRetry, and the run keeps it and the unanswered frame (relayRun.lost). The restart that
// follows waits for the main connection to read the session's stored topics, so it starts no pull.
// The row lets the session-consumer connection back only once that restart holds its turn, which it
// takes only after the run has dealt with the ended pull, and takes the session away once that
// connection answers again. A run that detached the kept pull while its connection was down waited
// out the drain's 1 s (bus.SessionPull.Detach) and kept that failure, so its hand-over after the
// reconnect wrote the failed line, naming a drain that never finished, although it gave the frame
// back.
func TestARelayWhosePullEndedWhileItsConnectionWasDownHandsOverWholeAfterTheReconnect(t *testing.T) {
	t.Parallel()
	url := testnats.URL(t)
	// The main connection and the session-consumer connection each go through a proxy of their
	// own, so the row takes them off NATS and lets them back apart. The session's stand-in reaches
	// the server directly, so it stays connected throughout.
	hub := testnats.StartProxy(t, url)
	link := testnats.StartProxy(t, url)
	client, err := bus.ConnectOwningStream([]string{hub.URL()}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect the listener's main connection through its proxy: %v", err)
	}
	t.Cleanup(client.Close)
	// The relay starts only once every message is stored (setOwned below), so its first pull
	// request is delivered every one of them at once, before the request's expiry could end it.
	rig := newRelayRigUnownedOn(t, client, link.URL(), relayPauseFirst, relayPauseMax)
	t.Cleanup(func() {
		hub.Restore()
		link.Restore()
	})
	// The receipt wait is longer than the row, so the relay cannot pause, and so forget the frame
	// it holds, before the row takes the session away. It is set before the relay starts.
	rig.relays.receiptWait = 10 * time.Minute
	sessionID := "ses_relay_pull_down_handover_" + id.New()
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	agent := contracts.LegacyAgentSubject(sessionID)
	// The consumer delivers at most bus.SessionConsumerMaxAckPending messages unacked, the count
	// the relay's pull request asks for, so that request delivers each of these and nothing else.
	// The relay sends every one but the last as a frame.
	_, heldSeq := rig.storeEvent(t, agent)
	for range bus.SessionConsumerMaxAckPending - 2 {
		rig.storeEvent(t, agent)
	}
	// The role mark makes the last message a role message, whose role's claim the relay reads
	// before it sends it (takeOverFrame); the row holds the relay in that read.
	last := listenerTestEnvelope(agent, "relay-test-"+id.New())
	last.Role = "relay-pull-down"
	if _, err := rig.harness.client.JS().Publish(agent, marshalListenerEnvelope(t, last)); err != nil {
		t.Fatalf("store the role message on %s: %v", agent, err)
	}
	// The stand-in answers every frame done but the first, so the relay holds that one frame alone
	// and its message stays delivered and unacked.
	standIn := startSessionStandIn(t, url, sessionID, func(frame relayedFrame) []string {
		if frame.seq == heldSeq {
			return nil
		}
		return answerDone(frame)
	})
	reached := make(chan struct{}, 1)
	release := make(chan struct{})
	var released sync.Once
	letGo := func() { released.Do(func() { close(release) }) }
	// A row that fails while it holds the relay lets it go, so the relay's stop at cleanup does
	// not wait on the row.
	t.Cleanup(letGo)
	refused := errors.New("the row held the relay in its claim read and refused the read")
	setTakeoverFaults(t, rig.harness.config, takeoverFaultSet{
		relayClaimRead: func(string) error {
			select {
			case reached <- struct{}{}:
			default:
			}
			<-release
			return refused
		},
	})
	rig.relays.setOwned(true)
	// Every frame is collected, since the stand-in answers a frame only once the one before it has
	// a place in its queue.
	frames := standIn.collect(t, bus.SessionConsumerMaxAckPending-1, time.Minute)
	if frames[0].seq != heldSeq {
		t.Fatalf("the first frame of session %s carries seq %d, want %d, the message the stand-in leaves unanswered", sessionID, frames[0].seq, heldSeq)
	}
	select {
	case <-reached:
	case <-time.After(time.Minute):
		t.Fatalf("the relay of session %s did not reach the role message, the last of the %d messages its pull request asks for, within 1m", sessionID, bus.SessionConsumerMaxAckPending)
	}
	// The relay has forgotten every answered frame once its acks reached the server: what awaits
	// an ack is the unanswered frame's message and the role message it holds in the claim read.
	awaitAckState(t, rig.consumers, sessionID, 2, 0)

	// consumerCall makes one call on the listener's own session-consumer connection, the one the
	// relay pulls, answers and hands back on: it fails as bus.ErrReconnecting while nats.go
	// reconnects that connection, and succeeds once the connection is back.
	consumerCall := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := rig.deps.consumers.consumers.Info(ctx, sessionID)
		return err
	}
	// The main connection goes first and stays off NATS to the end, so no restart can read the
	// session's stored topics and start the next pull.
	hub.Cut()
	waitFor(t, "the listener's main connection to be down", func() bool { return !client.Connected() })
	// The relay has taken the last message its pull request may deliver, so its next call of the
	// pull publishes a request first, which nats.go refuses once it is reconnecting the
	// session-consumer connection.
	link.Cut()
	waitFor(t, "the listener's session-consumer connection to start reconnecting", func() bool {
		return errors.Is(consumerCall(), bus.ErrReconnecting)
	})
	letGo()
	const pullEnded = "session relay pull ended; restarting at the ack floor"
	var ended []map[string]any
	testwait.Eventually(t, "the relay of session "+sessionID+" to log "+pullEnded, func() bool {
		ended = linesIn(rig.harness.logs.String(), pullEnded, map[string]any{"session_id": sessionID})
		return len(ended) > 0
	})
	if failure, _ := ended[0]["error"].(string); !strings.Contains(failure, bus.ErrReconnecting.Error()) {
		t.Fatalf("the pull of session %s ended with error %q, want the publish of its next pull request refused while its connection reconnects (%q):\n%v", sessionID, failure, bus.ErrReconnecting, ended[0])
	}
	// The restart holds its turn (relayRestartLimit) while it waits for the main connection, and
	// takes it only once relayNATS has returned: the run has dealt with the ended pull, a detach of
	// it included, while the session-consumer connection was still down.
	waitFor(t, "the relay's restart to be under way", func() bool { return len(rig.relays.restarts) == 1 })

	link.Restore()
	waitFor(t, "the listener's session-consumer connection to reconnect", func() bool { return consumerCall() == nil })
	if client.Connected() {
		t.Fatal("the main connection is back while its proxy is cut, so a restart could have started the next pull")
	}
	// The machine's durable binding being lost cancels the run, which hands over the pull it kept
	// and the frame it holds.
	rig.relays.setOwned(false)

	const whole = "session relay stopped; it gave the server back the messages it held, so they are delivered again at once rather than after the consumer's ack wait"
	const failed = "session relay stopped; it could not give the server back every message it held, and each one it did not is delivered again only after the consumer's ack wait"
	var logs string
	testwait.Eventually(t, "the relay of session "+sessionID+" to write its hand-over line", func() bool {
		logs = rig.harness.logs.String()
		return len(linesIn(logs, whole, map[string]any{"session_id": sessionID}))+len(linesIn(logs, failed, map[string]any{"session_id": sessionID})) > 0
	})
	// warnLinesNaming answers every WARN record naming the session, and a relay whose connections
	// are cut writes others, so the hand-over's own line is picked out by its message.
	for _, record := range warnLinesNaming(logs, sessionID) {
		if record["msg"] == failed {
			t.Fatalf("the run of session %s wrote the failed hand-over line, want the whole one: it gave its frame back on the connection that came back:\n%v", sessionID, record)
		}
	}
	reports := linesIn(logs, whole, map[string]any{"session_id": sessionID})
	if len(reports) != 1 {
		t.Fatalf("%d records report a whole hand-over of session %s, want exactly 1:\n%s", len(reports), sessionID, logs)
	}
	// A number of a log record decodes from JSON as a float64, so the count reads as one here.
	if returned, ok := reports[0]["returned"].(float64); !ok || returned != 1 {
		t.Fatalf("the hand-over line of session %s counts returned %#v, want the number 1, the frame the stand-in left unanswered:\n%v", sessionID, reports[0]["returned"], reports[0])
	}
}

// A relay whose pull was lost with its connection while that connection was still down leaves no
// message to the consumer's ack wait (bus.SessionConsumerAckWait, 60 s) once the connection is
// back. The run keeps such a pull subscribed (relayNATS), and the reconnect subscribes its inbox
// again, so the pull request the server still holds for it can take a message again until the
// restart that follows gives the pull up; that restart detaches it on the connection that came
// back before it reads the consumer (sessionRelays.restart).
//
// The row forces the order in which that matters. It holds the disconnect callback of the
// listener's session-consumer connection, cuts that connection's proxy and has nats.go try a
// reconnect at once, which the cut proxy accepts and closes, so the connection's reconnect count
// moves while it is still down (nats.go v1.55.0 nats.go:3578). Let go, the callback wakes the pull,
// which reads its request lost (bus.ErrSessionPullReconnected) with the connection down. The row
// lets the connection back once the restart that follows holds its turn. Nothing awaits an ack
// when the restart reads the consumer, so it keeps the consumer
// (bus.SessionConsumers.RestartAtFloor); at that read (SetInfoFault) the row freezes the replies of
// the main connection, which holds the restart in its settle of the filter, a read of the
// session's interest row, before it starts the next pull. Once that read reaches the server, the
// row stores a message and waits for the server to settle it: delivered on the old request where
// the kept pull still has interest, else left for the next pull. A restart that read the consumer
// with the kept pull still subscribed had that message delivered into the pull it then stopped,
// and the session was sent it only once the ack wait had passed.
//
// The row holds the client's order, and the server's order holds only within a bound. The server
// drops a waiting pull request whose reply subject has no interest when it next runs its waiting
// requests (nats-server v2.15.1 consumer.go:5144-5159): at that request's heartbeat tick, 15 s
// after it was sent or after its last delivery (bus's sessionPullHeartbeat; consumer.go:5163-5168,
// 5530), or at its expiry, 30 s after it was sent. Nothing else runs them on this consumer while
// the session-consumer connection is cut. A tick inside the cut would drop the old request, the
// message would wait for the next pull, and a control that keeps the pull subscribed would pass.
// The pull request was sent after the session's registration, so no tick comes sooner than 15 s
// after it. The row therefore stores the message only within 15 s of the registration: a run that
// took longer fails as one that did not hold the order, rather than passing a control.
func TestARelayWhosePullLostWhileItsConnectionWasDownLeavesNoMessageToTheAckWait(t *testing.T) {
	// Not parallel: the restart holds its calls to sessionConsumerCallTimeout (5 s) and the server
	// holds the old pull request for the 30 s a pull request lasts, both across the row's waits, and
	// the row must store its second message within 15 s of the registration.
	url := testnats.URL(t)
	// The main connection and the session-consumer connection each go through a proxy of their
	// own. The session's stand-in, the row's view of the consumers and the row's own stores reach
	// the server directly, so they work while either proxy holds its connection.
	hub := testnats.StartProxy(t, url)
	link := testnats.StartProxy(t, url)
	client, err := bus.ConnectOwningStream([]string{hub.URL()}, bus.WithReplicas(1))
	if err != nil {
		t.Fatalf("connect the listener's main connection through its proxy: %v", err)
	}
	t.Cleanup(client.Close)
	// The client of the session-consumer connection, through which the row reads that
	// connection's reconnect count and holds its disconnect callback.
	var consumersClient *bus.Client
	dial := []bus.ConnectOption{bus.WithStartCheck(func(c *bus.Client) error {
		consumersClient = c
		return nil
	})}
	rig := relayRigOver(t, newSessionConsumerRigWithConnections(t, client, link.URL(), link.URL(), nil, dial), link.URL(), relayPauseFirst, relayPauseMax, nil)
	t.Cleanup(func() {
		hub.Restore()
		link.Restore()
	})
	observer, err := bus.ConnectSessionConsumers([]string{url}, 0, nil)
	if err != nil {
		t.Fatalf("connect the row's view of the session consumers: %v", err)
	}
	t.Cleanup(observer.Close)
	direct := testnats.Connect(t, url)
	js, err := direct.JetStream()
	if err != nil {
		t.Fatalf("open JetStream on the row's connection: %v", err)
	}
	rig.relays.setOwned(true)
	sessionID := "ses_relay_pull_lost_down_" + id.New()
	agent := contracts.LegacyAgentSubject(sessionID)
	standIn := startSessionStandIn(t, url, sessionID, answerDone)
	registered := time.Now()
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	first, firstSeq := rig.storeEvent(t, agent)
	requireFrames(t, standIn.collect(t, 1, 10*time.Second), first)
	// The session wrote the first message, so nothing awaits an ack and the restart below keeps
	// the consumer, whose pull request, sent as the relay started, stands at the server.
	awaitAcked(t, observer, sessionID, firstSeq)
	kept, err := observer.Info(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("read the consumer of %s: %v", sessionID, err)
	}

	// The first consumer read after this is the restart's (RestartAtFloor). At it the row watches
	// for the main connection's next read of the session's interest row, the restart's settle of
	// the filter after that consumer read, and freezes that connection's replies, so the settle
	// waits until the row lets them go.
	rowReads := "$JS.API.DIRECT.GET.KV_" + bus.InterestBucket + ".$KV." + bus.InterestBucket + "." + sessionID
	reads := make(chan *natsgo.Subscription, 1)
	var faulted sync.Once
	rig.deps.consumers.consumers.SetInfoFault(func(string) error {
		faulted.Do(func() {
			sub, err := direct.SubscribeSync(rowReads)
			if err == nil {
				err = direct.Flush()
			}
			if err != nil {
				t.Errorf("watch the reads of the interest row of %s: %v", sessionID, err)
				sub = nil
			}
			hub.FreezeServerReplies()
			reads <- sub
		})
		return nil
	})
	t.Cleanup(func() { rig.deps.consumers.consumers.SetInfoFault(nil) })

	// The disconnect callback is what wakes the pull at a disconnect (bus.Client.ConnectionChanged).
	// Held, it lets the pull read the connection only once nats.go has dialled the cut proxy.
	conn := consumersClient.Connection()
	onDisconnect := conn.DisconnectErrHandler()
	held := make(chan struct{})
	var heldOnce sync.Once
	letDisconnectGo := func() { heldOnce.Do(func() { close(held) }) }
	t.Cleanup(letDisconnectGo)
	conn.SetDisconnectErrHandler(func(nc *natsgo.Conn, err error) {
		<-held
		onDisconnect(nc, err)
	})
	reconnects := conn.Stats().Reconnects
	link.Cut()
	if err := rig.deps.consumers.consumers.ForceReconnect(); err != nil {
		t.Fatalf("have nats.go reconnect the session-consumer connection: %v", err)
	}
	waitFor(t, "the session-consumer connection's reconnect count to move while its proxy is cut", func() bool {
		return conn.Stats().Reconnects > reconnects
	})
	if conn.IsConnected() {
		t.Fatal("the session-consumer connection is connected while its proxy is cut")
	}
	letDisconnectGo()
	const pullLost = "session relay pull lost with its connection; restarting at the ack floor at once"
	testwait.Eventually(t, "the relay of session "+sessionID+" to log "+pullLost, func() bool {
		return len(linesIn(rig.harness.logs.String(), pullLost, map[string]any{"session_id": sessionID})) > 0
	})
	// The restart holds its turn (relayRestartLimit) while it waits for the session-consumer
	// connection, and takes it only once relayNATS has returned: the run kept the lost pull while
	// that connection was still down.
	waitFor(t, "the relay's restart to be under way", func() bool { return len(rig.relays.restarts) == 1 })
	link.Restore()
	if err := rig.deps.consumers.consumers.ForceReconnect(); err != nil {
		t.Fatalf("have nats.go reconnect the session-consumer connection: %v", err)
	}

	var sub *natsgo.Subscription
	select {
	case sub = <-reads:
	case <-time.After(30 * time.Second):
		t.Fatalf("the restart of session %s did not read its consumer within 30s of the reconnect", sessionID)
	}
	if sub == nil {
		t.FailNow()
	}
	if _, err := sub.NextMsg(30 * time.Second); err != nil {
		t.Fatalf("the restart of session %s did not read its interest row after it read the consumer: %v", sessionID, err)
	}
	// The restart has read the consumer and waits for the bucket's answer; the next pull is not
	// started, so the only pull request the server can deliver the message on is the old one, and
	// the server has run no heartbeat tick of it since the registration (the doc above).
	if took := time.Since(registered); took >= 15*time.Second {
		t.Fatalf("the row reached the store of the second message %s after the registration of session %s, at or past the 15 s heartbeat tick of its pull request: the server may have dropped that request during the cut, so this run cannot show the order it is about", took.Round(time.Millisecond), sessionID)
	}
	second := listenerTestEnvelope(agent, "relay-test-"+id.New())
	if _, err := js.Publish(agent, marshalListenerEnvelope(t, second)); err != nil {
		t.Fatalf("store a message on %s: %v", agent, err)
	}
	waitFor(t, "the server to deliver the message on the old pull request or leave it for the next pull", func() bool {
		info, err := observer.Info(context.Background(), sessionID)
		return err == nil && (info.NumAckPending == 1 || (info.NumWaiting == 0 && info.NumPending == 1))
	})
	// The consumer is the one the row read before the cut: the restart kept it rather than
	// creating it again at its floor, which would have delivered the message again at once.
	now, err := observer.Info(context.Background(), sessionID)
	if err != nil {
		t.Fatalf("read the consumer of %s: %v", sessionID, err)
	}
	if !now.Created.Equal(kept.Created) {
		t.Fatalf("the consumer of %s was created at %v, after the one the row read before the cut (%v): the restart did not keep it, so the row did not force the order it is about", sessionID, now.Created, kept.Created)
	}
	hub.Restore()

	select {
	case frame := <-standIn.frames:
		requireFrames(t, []relayedFrame{frame}, second)
	case <-time.After(15 * time.Second):
		t.Fatalf("session %s was not sent the message stored after the restart read its consumer within 15s: the restart had it delivered into the lost pull it then stopped, so it waits out bus.SessionConsumerAckWait (%s)", sessionID, bus.SessionConsumerAckWait)
	}
}

// A relay that loses its session while it holds many messages gives every one of them back: the
// listener the session moves to is delivered all 200, each exactly once, each as a second
// delivery, and in stream order, rather than waiting out bus.SessionConsumerAckWait (60 s) for
// any of them.
//
// What the row holds is the order of the hand-over: the cancelled run detaches its pull before it
// naks the frames it published. Naking them while that pull was still subscribed delivered some
// of them straight back into the pull being given up, which naked them again, so they reached the
// next owner as a third delivery and out of stream order; with the detach removed, ten runs of ten
// of this row fail that way. The row above, which holds one message, cannot show it:
// the message the server happens to deliver first is the only one there is.
func TestSessionConsumerRelayLosingItsSessionReturnsEveryMessageItHoldsInStreamOrder(t *testing.T) {
	t.Parallel()
	// Freeze the receipt clock so the frames stay held until ownership is lost.
	rig, _ := newRelayRigOnFakeClock(t)
	sessionID := "ses_relay_lost_many_" + id.New()
	// A nil answer leaves the stand-in silent, so every frame stays outstanding and every one of
	// its messages stays delivered and unacked.
	standIn := startSessionStandIn(t, rig.url, sessionID, nil)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	// held is under the consumer's MaxAckPending (bus.SessionConsumerMaxAckPending, 1024), so the
	// server delivers every one of them and the relay holds every one as a frame.
	const held = 200
	agent := contracts.LegacyAgentSubject(sessionID)
	items := make([]contracts.Envelope, 0, held)
	stored := make([]uint64, 0, held)
	for range held {
		item, seq := rig.storeEvent(t, agent)
		items = append(items, item)
		stored = append(stored, seq)
	}
	frames := standIn.receive(t, held)
	requireFrames(t, frames, items...)
	delays := recordRelayNaks(t, rig, frames)
	awaitAckState(t, rig.consumers, sessionID, held, 0)

	// The next owner's pull is open before the hand-over, as the second listener's already is
	// when a session moves to it. That pull request is what the server delivers the naked
	// messages into, and what the cancelled run's own pull request, left subscribed, used to
	// take some of them away from.
	ctx := testwait.Context(t)
	pull, err := rig.consumers.Pull(ctx, sessionID)
	if err != nil {
		t.Fatalf("pull the session's consumer as its next owner: %v", err)
	}
	defer pull.Stop()
	// Losing the machine's durable binding cancels the run that holds the frames
	// (sessionRelays.stopAll), as a session moving to another listener does through
	// sessionRelays.apply; both end in the run's one deferred hand-over, which is what this row
	// exercises.
	rig.relays.setOwned(false)

	requireWholeRelayHandOver(t, rig, sessionID, held)
	requireImmediateRelayNaks(t, delays, len(frames))
	back := make([]uint64, 0, held)
	seen := make(map[uint64]bool, held)
	for range held {
		msg, err := pull.Next(ctx)
		if err != nil {
			t.Fatalf("the session's next owner was delivered %d of the %d messages the cancelled relay held, then: %v; the rest were left to wait out bus.SessionConsumerAckWait (%s)",
				len(back), held, err, bus.SessionConsumerAckWait)
		}
		if msg.Delivered != 2 {
			t.Fatalf("seq %d came back as delivery %d, want its second: a third delivery is the relay naking it into the pull it was giving up, whose release naked it once more",
				msg.StreamSeq, msg.Delivered)
		}
		if seen[msg.StreamSeq] {
			t.Fatalf("seq %d came back twice, want each of the %d messages the relay held exactly once", msg.StreamSeq, held)
		}
		seen[msg.StreamSeq] = true
		back = append(back, msg.StreamSeq)
	}
	if !slices.Equal(back, stored) {
		at := 0
		for at < len(back) && back[at] == stored[at] {
			at++
		}
		t.Fatalf("the messages came back out of stream order: number %d was seq %d, want %d; the whole order was %v",
			at, back[at], stored[at], back)
	}
}

// requireWholeRelayHandOver checks that the relay sent every nak before the next
// pull reads the redeliveries. The server's ack timer alone cannot satisfy this check.
func requireWholeRelayHandOver(t *testing.T, rig *relayRig, sessionID string, count int) {
	t.Helper()
	awaitLogLine(t, rig, "session relay stopped;")
	record := handOverLineNaming(t, rig.harness.logs.String(), sessionID)
	if record["level"] != "INFO" || record["returned"] != float64(count) {
		t.Fatalf("the relay did not give back all %d held messages at hand-over: %v", count, record)
	}
}

// Hand-over returns frames stamped at the same instant in the order the relay sent them, not
// the order their tokens happen to come out of the run's map. An open pull on the same consumer
// sees the order of the naks; a restart at the ack floor would restore stream order itself.
func TestAHandOverReturnsFramesSentAtTheSameInstantInStreamOrder(t *testing.T) {
	t.Parallel()
	rig, fake := newRelayRigOnFakeClock(t)
	now := fake.Now()

	sessionID := "ses_relay_tied_" + id.New()
	standIn := startSessionStandIn(t, rig.url, sessionID, nil)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	const held = 16
	items := make([]contracts.Envelope, 0, held)
	stored := make([]uint64, 0, held)
	for range held {
		item, seq := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))
		items = append(items, item)
		stored = append(stored, seq)
	}
	frames := standIn.receive(t, held)
	requireFrames(t, frames, items...)
	for _, sent := range frames {
		withHeldRelayFrame(t, rig, sent, func(frame *relayFrame) {
			if !frame.sentAt.Equal(now) {
				t.Fatalf("seq %d was stamped %s, want the same fake time as every frame: %s", sent.seq, frame.sentAt, now)
			}
		})
	}
	fake.AwaitArmedAt(t, "the pull's receipt deadline", now.Add(relayReceiptWait))

	ctx := testwait.Context(t)
	pull, err := rig.consumers.Pull(ctx, sessionID)
	if err != nil {
		t.Fatalf("pull the session's consumer as its next owner: %v", err)
	}
	defer pull.Stop()
	rig.relays.setOwned(false)
	for i, want := range stored {
		msg, err := pull.Next(ctx)
		if err != nil {
			t.Fatalf("pull returned %d of %d frames after hand-over: %v", i, held, err)
		}
		if msg.StreamSeq != want {
			t.Fatalf("frames stamped at the same instant came back out of stream order: frame %d was seq %d, want %d", i+1, msg.StreamSeq, want)
		}
		if msg.Delivered != 2 {
			t.Fatalf("seq %d came back as delivery %d, want its second delivery", msg.StreamSeq, msg.Delivered)
		}
	}
}

// A session that re-registers through another listener moves to it: the first stops relaying it at
// once and the second relays it, so each frame comes from exactly one listener, the one the session
// last registered through. What orders the row is the first listener's own hand-over line, which
// the cancelled run writes only once it has given the server back the messages it held: the row
// publishes its second batch after that line, so the first listener has demonstrably stopped
// relaying this session, rather than after its session-list cache alone has caught up, which says
// only where the session now lives and nothing about the run that was relaying it.
func TestSessionConsumerOwnershipMovesWithTheSessionToOneRelayer(t *testing.T) {
	t.Parallel()
	binary := cmdtest.Build(t, "envoy-listener")
	uri := testnats.URL(t)
	first := startListenerProcess(t, binary, uri, "relay-first")
	second := startListenerProcess(t, binary, uri, "relay-second")
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the first listener's output:\n%s\nthe second listener's output:\n%s", first.Output.String(), second.Output.String())
		}
	})
	first.waitHealthy(t)
	second.waitHealthy(t)
	sessionID := "ses_moved_relay_" + id.New()
	agent := contracts.LegacyAgentSubject(sessionID)
	standIn := startSessionStandIn(t, uri, sessionID, answerDone)
	consumers := observeConsumers(t, uri)
	publisher := connectPublisher(t, uri)
	publishEach := func(label string) []contracts.Envelope {
		var items []contracts.Envelope
		for i := range 3 {
			item := newEnvelope("agent", agent, fmt.Sprintf("%s %d", label, i))
			publish(t, publisher, item)
			items = append(items, item)
		}
		return items
	}

	postListener(t, first.port, "/v1/interests/subscribe", consumerRegistration(sessionID, "epoch-1"))
	before := publishEach("through the first")
	beforeFrames := standIn.receive(t, 3)
	requireFrames(t, beforeFrames, before...)
	// The session wrote all three, so the second listener's restart at the ack floor sends none
	// again.
	awaitAcked(t, consumers, sessionID, beforeFrames[2].seq)

	postListener(t, second.port, "/v1/interests/subscribe", consumerRegistration(sessionID, "epoch-1"))
	first.awaitSessionMachine(t, sessionID, "relay-second")
	// This is the ordering the row rests on: the first listener has stopped relaying this session
	// and has given the messages it held back to the server. WaitForOutput looks for each string
	// anywhere in the captured output rather than on one line, and these three pin the hand-over
	// because the row registers exactly one session: relay_machine_id is written by the hand-over
	// line alone, so the first listener can have written it only for this session, and the
	// wording is there so a reworded line fails here rather than leaving the row ordered on
	// nothing. WaitForOutput waits for the lines or for the first listener to exit.
	first.WaitForOutput(t,
		`"msg":"session relay stopped; it gave the server back the messages it held, so they are delivered again at once rather than after the consumer's ack wait"`,
		`"relay_machine_id":"relay-first"`,
		`"session_id":"`+sessionID+`"`)
	after := publishEach("through the second")
	afterFrames := standIn.receive(t, 3)
	requireFrames(t, afterFrames, after...)
	marker := standIn.noneThroughPublishedMarker(t, publisher, agent, "after the hand-over")
	if got := marker.listener(); got != afterFrames[0].listener() {
		t.Fatalf("the marker came from %s, want the second listener %s", got, afterFrames[0].listener())
	}

	byListener := map[string][]string{}
	for _, frame := range append(beforeFrames, afterFrames...) {
		byListener[frame.listener()] = append(byListener[frame.listener()], frame.item.PayloadSummary)
	}
	firstInbox, secondInbox := beforeFrames[0].listener(), afterFrames[0].listener()
	if firstInbox == secondInbox || len(byListener) != 2 || len(byListener[firstInbox]) != 3 || len(byListener[secondInbox]) != 3 {
		t.Fatalf("frames per relaying listener %v, want three from the first and the next three from the second", byListener)
	}
}

// observeConsumers opens the test's own view of the session consumers on uri, whose JetStream
// requests wait to the shared give-up (answeredRequests).
func observeConsumers(t *testing.T, uri string) *bus.SessionConsumers {
	t.Helper()
	consumers, err := bus.ConnectSessionConsumers([]string{uri}, 0, nil, answeredRequests(t))
	if err != nil {
		t.Fatalf("connect the test's view of the session consumers: %v", err)
	}
	t.Cleanup(consumers.Close)
	return consumers
}

// bindTestDurable binds a durable of this test's own, filtered on subject, to the listener's
// durable handler: the package's NATS server is shared, so a test binds the one subject whose
// messages its durable path must read.
func bindTestDurable(t *testing.T, rig *relayRig, name, subject string) {
	t.Helper()
	config := natsgo.ConsumerConfig{
		Durable:        name,
		DeliverSubject: natsgo.NewInbox(),
		FilterSubject:  subject,
		AckPolicy:      natsgo.AckExplicitPolicy,
		AckWait:        consumerAckWait,
		MaxAckPending:  consumerMaxAckPending,
		MaxDeliver:     consumerMaxDeliver,
	}
	if _, err := rig.harness.client.JS().AddConsumer(bus.Stream, &config); err != nil {
		t.Fatalf("create the listener's durable: %v", err)
	}
	subscription, err := rig.harness.client.Subscribe(subject, jetStreamDeliveryHandler(rig.harness.config), natsgo.Bind(bus.Stream, name), natsgo.ManualAck())
	if err != nil {
		t.Fatalf("bind the listener's durable: %v", err)
	}
	t.Cleanup(func() { _ = subscription.Unsubscribe() })
}

// keepTheDurableReading gives topic a second recipient whose interest outlives its session entry,
// and returns its session id. A stored message held by the own consumer of every session whose
// interest matches its topic is acknowledged by the durable path before it is decoded
// (durableNeedsDelivery), so the fan-out never judges it. An interest the fan-out can match
// whose entry it cannot read is the ordinary state of a session whose entry has lapsed -- an
// entry lives about five minutes (session.registry) and an interest about fifteen -- and it is
// what keeps the durable path reading a topic for a test whose subject is what the fan-out does
// with the recipient beside it.
func keepTheDurableReading(t *testing.T, rig *relayRig, topic string) string {
	t.Helper()
	sessionID := "ses_durable_reader_" + id.New()
	if _, err := rig.harness.registry.Upsert(store.Interest{SessionID: sessionID, MachineID: "test-machine"}, []string{topic}); err != nil {
		t.Fatalf("register the interest of %s: %v", sessionID, err)
	}
	return sessionID
}

// awaitFanoutFinished waits for the durable the test bound to have acknowledged the message
// stored at seq with nothing left pending, which the fan-out leaves it once it has decided every
// interest of that message (fanoutDelivery). A test that then starts a relay orders the two
// paths rather than racing them.
func awaitFanoutFinished(t *testing.T, rig *relayRig, durable string, seq uint64) {
	t.Helper()
	ctx := testwait.Context(t)
	testwait.Until(t, fmt.Sprintf("the durable %s to have acked through %d with no pending acks", durable, seq), func() (string, bool) {
		info, err := rig.harness.client.JS().ConsumerInfo(bus.Stream, durable, natsgo.Context(ctx))
		if err != nil {
			t.Fatalf("read the durable %s: %v", durable, err)
		}
		return fmt.Sprintf("%d pending ack, ack floor %d", info.NumAckPending, info.AckFloor.Stream), info.NumAckPending == 0 && info.AckFloor.Stream >= seq
	})
}

// deliveryExceptionsFor returns the reasons already published for sessionID. Call it
// after awaitFanoutFinished: fanoutDelivery publishes through applyDeliveryOutcome
// before it acks the durable on the same connection (deliveryMessage.finalize).
func deliveryExceptionsFor(t *testing.T, client *bus.Client, exceptions <-chan *natsgo.Msg, topic, sessionID string) []string {
	t.Helper()
	var reasons []string
	for _, envelope := range exceptionFramesThroughMarker(t, client, exceptions, topic) {
		var payload deliveryExceptionPayload
		if err := json.Unmarshal([]byte(envelope.Payload), &payload); err != nil {
			t.Fatalf("decode the exception payload on %s: %v", envelope.Topic, err)
		}
		if payload.RecipientSession == sessionID {
			reasons = append(reasons, payload.Reason)
		}
	}
	return reasons
}

// awaitLogLine waits for the listener to log line and reports the last line if it does not.
func awaitLogLine(t *testing.T, rig *relayRig, line string) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("the listener to log %q", line), func() (string, bool) {
		logs := strings.TrimRight(rig.harness.logs.String(), "\n")
		if logs == "" {
			return "no lines logged", false
		}
		last := logs[strings.LastIndexByte(logs, '\n')+1:]
		return fmt.Sprintf("%d lines logged, last: %s", strings.Count(logs, "\n")+1, last), strings.Contains(logs, line)
	})
}

// grantConfigBeforeSessionConsumers is the configuration of a server whose one user, the nkey user
// public, may publish only on the listener grant a hub carries before session consumers.
func grantConfigBeforeSessionConsumers(public string) string {
	quoted := make([]string, 0, len(listenerGrantBeforeSessionConsumers()))
	for _, subject := range listenerGrantBeforeSessionConsumers() {
		quoted = append(quoted, strconv.Quote(subject))
	}
	return fmt.Sprintf("jetstream {}\nauthorization {\n  users = [ { nkey: %q, permissions: { publish: { allow: [%s] } } } ]\n}\n",
		public, strings.Join(quoted, ", "))
}

// On a hub whose grant predates session consumers, the first refused consumer call refuses every
// registration for ten minutes without another call: the server sees one consumer call refused
// however many sessions register in that time, and one more after it, at the next registration,
// which probes the grant again. The refusal is logged once. Without the backoff every heartbeat
// of every session would call the server and log a permissions violation there and here.
func TestSessionConsumerWithoutTheGrantProbesItOncePerTenMinutes(t *testing.T) {
	t.Parallel()
	seed, public := testnats.User(t)
	server, uri := testnats.StartConfig(t, grantConfigBeforeSessionConsumers(public), []string{"-DV", "-js"}, false)
	credential := bus.WithEnvironment(testnats.SeedOnly(seed))
	client, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1), credential)
	if err != nil {
		t.Fatalf("connect the listener's user: %v", err)
	}
	t.Cleanup(client.Close)
	opts := []bus.ConnectOption{credential}
	rig := newSessionConsumerRigWithConnections(t, client, uri, uri, opts, opts)
	delivery := rig.deps.consumers
	fake := clocktest.New(time.Unix(0, 0))
	delivery.now = fake.Now
	register := func(i int) {
		refusal := rig.refusedSubscribe(t, consumerRegistration(fmt.Sprintf("ses_no_grant_%d", i), "e"))
		refusal.requireRefused(t, http.StatusServiceUnavailable, "no_grant")
	}
	requireRefusedCalls := func(want int) {
		t.Helper()
		// NATS processes publishes on a connection in order. When the server logs this
		// marker's denial it has logged every earlier consumer call on that connection.
		marker := "relay-test-denied." + id.New()
		if err := delivery.consumers.Publish(testwait.Context(t), &natsgo.Msg{Subject: marker}); err != nil {
			t.Fatalf("publish the denied marker: %v", err)
		}
		logs := testwait.Until(t, "the server to deny the marker on "+marker, func() (string, bool) {
			logs := server.Log()
			return logs, strings.Contains(logs, `Publish Violation - Subject "`+marker+`"`)
		})
		var got int
		for line := range strings.SplitSeq(logs, "\n") {
			if strings.Contains(line, "Publish Violation") && strings.Contains(line, "$JS.API.CONSUMER.") {
				got++
			}
		}
		if got != want {
			t.Fatalf("the server refused %d consumer calls, want %d:\n%s", got, want, logs)
		}
	}

	for i := range 5 {
		register(i)
		fake.Advance(time.Minute)
	}
	requireRefusedCalls(1)

	fake.Advance(6 * time.Minute)
	register(5)
	register(6)
	requireRefusedCalls(2)
	if lines := strings.Count(rig.harness.logs.String(), "every registration is refused until the grant carries them"); lines != 1 {
		t.Fatalf("the missing grant was logged %d times, want once:\n%s", lines, rig.harness.logs.String())
	}
}

// The main client and role lane fill the account's two connection slots. On the held
// clock, the session-consumer step logs the failure, closes the main connection,
// and calls the exit callback once with status 1 after ten waits.
func TestAListenerThatCannotOpenItsSessionConsumersEndsItsStart(t *testing.T) {
	t.Parallel()
	serverConfig := `jetstream {}
accounts {
  LISTENER: {
    jetstream: enabled
    users: [ { user: listener, password: listener } ]
    limits: { max_connections: 2 }
  }
}
`
	_, uri := testnats.StartConfig(t, serverConfig, []string{"-js"}, false)
	uri = asListenerUser(t, uri)

	start, clock := heldStart(t, "")
	cfg := config.Service{MachineID: "session-consumers-refused", NATSURLs: []string{uri}, NATSReplicas: 1}
	logs := &cmdtest.LockedBuffer{}
	logger := logging.NewWithWriter("test", logs)
	type outcome struct {
		err          error
		exitCodes    []int
		closedAtExit bool
	}
	returned := make(chan outcome, 1)
	clock.goStart(func() {
		client, err := connectListenerBus(cfg, nil, listenerTryInstance, start)
		if err != nil {
			returned <- outcome{err: fmt.Errorf("open the main client: %w", err)}
			return
		}
		defer client.Close()
		lane, err := startRoleLane(cfg, nil, func(*natsgo.Msg) {}, nil, metrics.New(), logger, start)
		if err != nil {
			returned <- outcome{err: fmt.Errorf("open the role lane: %w", err)}
			return
		}
		defer lane.client.Close()
		defer lane.stopWatch()
		mainConn := client.Connection()
		var got outcome
		exit := func(code int) {
			got.exitCodes = append(got.exitCodes, code)
			got.closedAtExit = mainConn.IsClosed()
		}
		delivery, err := openSessionDelivery(cfg, bus.SessionConsumerInactiveThreshold, client, logger, nil, start, testnats.SeedOnly(""), exit)
		if err == nil {
			delivery.close()
		}
		got.err = err
		returned <- got
	})
	got, waits := heldFinish(t, clock, returned, "the session-consumer start step", 10*time.Second)
	err := got.err
	if err == nil {
		t.Fatal("the session-consumer start step succeeded, want an error at the account's connection limit")
	}
	wantWaits := slices.Repeat([]time.Duration{time.Second}, 10)
	if !slices.Equal(waits, wantWaits) {
		t.Fatalf("the session-consumer start step waited %v, want ten waits of 1s: %v", waits, err)
	}
	if !slices.Equal(got.exitCodes, []int{1}) {
		t.Fatalf("the session-consumer start step called exit with %v, want exactly one call with 1", got.exitCodes)
	}
	if !got.closedAtExit {
		t.Fatal("the session-consumer start step left the main client connection open at exit")
	}
	const message = "session consumer connection failed: every session is delivered through a consumer of its own"
	for line := range strings.SplitSeq(logs.String(), "\n") {
		var record map[string]any
		if json.Unmarshal([]byte(line), &record) == nil &&
			record["level"] == "ERROR" && record["msg"] == message && record["error"] == err.Error() {
			return
		}
	}
	t.Fatalf("no ERROR record with message %q and error %q:\n%s", message, err.Error(), logs.String())
}

// nakLadderAcker is the acker of a frame whose naks are read rather than sent: it records the
// delay the relay asked the server for each time, as the stand-in rows read what the session was
// sent. Nothing it answers fails, so the relay logs nothing.
type nakLadderAcker struct {
	mu     sync.Mutex
	delays []time.Duration
}

func (a *nakLadderAcker) Ack() error        { return nil }
func (a *nakLadderAcker) InProgress() error { return nil }

func (a *nakLadderAcker) NakWithDelay(delay time.Duration) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.delays = append(a.delays, delay)
	return nil
}

// last is the delay of the nak the relay asked for last, or -1 when it asked for none.
func (a *nakLadderAcker) last() time.Duration {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.delays) == 0 {
		return -1
	}
	return a.delays[len(a.delays)-1]
}

// A frame the session refuses is naked with a delay that climbs with the message's own delivery
// count -- 1, 2, 4, 8, 16 s and then 30 s a lap (relayNakDelayMax) -- so a frame nobody can take
// is relayed to one consumer at most 8,644 times over the stream's 72-hour retention instead of
// the 259,201 a flat second costs (TestARefusedFrameIsRelayedAtMost8644TimesOverTheStreamsRetention). A count
// the relay has none of (0), and one past the ladder, take the ceiling: never a delay under the
// rung before it, and never one the shift overflowed.
func TestTheNakDelayClimbsWithTheMessagesDeliveryCount(t *testing.T) {
	t.Parallel()
	relays := &sessionRelays{nakDelay: relayNakDelay, replyPrefix: "relay.reply.", frames: map[string]*relayFrame{}, logger: logging.New("test")}
	run := &relayRun{sessionID: "ses_nak_ladder", outstanding: map[string]*relayFrame{}}
	acker := &nakLadderAcker{}
	// nakAt refuses one frame of delivery count delivered, as a session that cannot take it
	// does, and answers the delay the relay asked the server for.
	nakAt := func(delivered uint64) time.Duration {
		t.Helper()
		token := strconv.FormatUint(delivered, 10)
		frame := &relayFrame{run: run, acker: acker, delivered: delivered}
		relays.framesMu.Lock()
		relays.frames[token] = frame
		run.outstanding[token] = frame
		relays.framesMu.Unlock()
		relays.onReply(&natsgo.Msg{Subject: relays.replyPrefix + run.sessionID + "." + token, Data: []byte(relayReplyNak)})
		return acker.last()
	}

	ladder := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	// The negative control the rungs stand on: a relay that naks flat answers relayNakDelay to
	// every one of them, which is the first rung alone.
	if !slices.ContainsFunc(ladder[1:], func(d time.Duration) bool { return d != relayNakDelay }) {
		t.Fatalf("every rung this row drives is relayNakDelay (%s), so a flat delay would pass it", relayNakDelay)
	}
	for rung, want := range ladder {
		delivered := uint64(rung + 1)
		if got := nakAt(delivered); got != want {
			t.Errorf("the nak of delivery %d asked the server for %s, want %s", delivered, got, want)
		}
	}
	for _, delivered := range []uint64{0, 7, 1000, math.MaxUint64} {
		if got := nakAt(delivered); got != relayNakDelayMax {
			t.Errorf("the nak of delivery %d asked the server for %s, want the ceiling %s", delivered, got, relayNakDelayMax)
		}
	}

	t.Run("short first rung", func(t *testing.T) {
		const ms = time.Millisecond
		short := []time.Duration{50 * ms, 100 * ms, 200 * ms, 400 * ms, 800 * ms,
			1600 * ms, 3200 * ms, 6400 * ms, 12800 * ms, 25600 * ms, 30 * time.Second, 30 * time.Second}
		for i, want := range short {
			delivered := uint64(i + 1)
			if got := relayNakDelayFor(50*ms, delivered); got != want {
				t.Errorf("with a 50 ms first rung, the nak of delivery %d asked for %s, want %s", delivered, got, want)
			}
		}
		for _, delivered := range []uint64{0, 1<<63 - 1, 1 << 63, 1<<63 + 1, math.MaxUint64} {
			if got := relayNakDelayFor(50*ms, delivered); got != relayNakDelayMax {
				t.Errorf("with a 50 ms first rung, the nak of delivery %d asked for %s, want the ceiling %s", delivered, got, relayNakDelayMax)
			}
		}
		if got := relayNakDelayFor(time.Duration(math.MaxInt64), math.MaxUint64); got != relayNakDelayMax {
			t.Errorf("with the largest first rung and delivery count, the nak asked for %s, want the ceiling %s", got, relayNakDelayMax)
		}
	})
}

// The nak ladder is the whole bound on how often a frame nobody can take is relayed: the session
// consumer carries MaxDeliver -1 (bus.SessionConsumers, applySettings), so the server delivers
// such a frame again for as long as the stream holds it, which is the stream's 72-hour retention
// (its MaxAge, contracts.DeliveryDuplicateWindow by way of bus streamCfg). Summed over that
// retention, the ladder's delays -- 1, 2, 4, 8, 16 s, then relayNakDelayMax, 30 s, a lap -- leave
// room for at most 8,644 deliveries of one frame to one consumer, the first included, about two a
// minute, where a flat relayNakDelay leaves room for 259,201; the round trip each delivery costs
// only lowers the count, and a relay restart, which recreates the consumer at delivery 1, adds the
// five relays of the first rungs again. The figure is pinned here, so a change to the ladder or
// its ceiling says what it does to it.
func TestARefusedFrameIsRelayedAtMost8644TimesOverTheStreamsRetention(t *testing.T) {
	t.Parallel()
	const retention = 72 * time.Hour
	if contracts.DeliveryDuplicateWindow != retention {
		t.Fatalf("the stream's retention is %s, want the %s this row sums the ladder over", contracts.DeliveryDuplicateWindow, retention)
	}
	// relays counts the deliveries of one frame the session refuses every time that fall inside
	// the retention: the first at 0, and each later one the nak delay its predecessor's delivery
	// count earns after it.
	relays := func(delay func(delivered uint64) time.Duration) uint64 {
		var at time.Duration
		delivered := uint64(1)
		for at+delay(delivered) <= retention {
			at += delay(delivered)
			delivered++
		}
		return delivered
	}
	// The control the count stands on: at a flat relayNakDelay it is one delivery a second and the
	// first, 72 * 3,600 + 1.
	if flat := relays(func(uint64) time.Duration { return relayNakDelay }); flat != 259_201 {
		t.Fatalf("a flat %s delay counts %d deliveries over %s, want 259,201", relayNakDelay, flat, retention)
	}
	if got := relays(func(delivered uint64) time.Duration { return relayNakDelayFor(relayNakDelay, delivered) }); got != 8_644 {
		t.Errorf("the nak ladder relays a refused frame %d times over the stream's %s retention, want 8,644: 6 deliveries in the first 31 s, then one every %s", got, retention, relayNakDelayMax)
	}
}

// withHeldRelayFrame inspects or instruments the frame the live relay is waiting to hear about.
func withHeldRelayFrame(t *testing.T, rig *relayRig, frame relayedFrame, use func(*relayFrame)) {
	t.Helper()
	token := frame.msg.Reply[strings.LastIndexByte(frame.msg.Reply, '.')+1:]
	rig.relays.framesMu.Lock()
	defer rig.relays.framesMu.Unlock()
	held := rig.relays.frames[token]
	if held == nil {
		t.Fatalf("seq %d is not held by the relay", frame.seq)
	}
	use(held)
}

// recordingNak records the requested delay and forwards the nak to the real consumer.
type recordingNak struct {
	bus.SessionAcker
	delays chan<- time.Duration
}

func (a recordingNak) NakWithDelay(delay time.Duration) error {
	// Hand-over may return a still-held frame during cleanup. Never block it.
	select {
	case a.delays <- delay:
	default:
	}
	return a.SessionAcker.NakWithDelay(delay)
}

func recordRelayNaks(t *testing.T, rig *relayRig, frames []relayedFrame) <-chan time.Duration {
	t.Helper()
	delays := make(chan time.Duration, len(frames))
	for _, frame := range frames {
		withHeldRelayFrame(t, rig, frame, func(held *relayFrame) {
			held.acker = recordingNak{SessionAcker: held.acker, delays: delays}
		})
	}
	return delays
}

// requireImmediateRelayNaks reads the completed hand-over's requests, not the wall clock.
func requireImmediateRelayNaks(t *testing.T, delays <-chan time.Duration, count int) {
	t.Helper()
	for i := range count {
		select {
		case got := <-delays:
			if got != 0 {
				t.Fatalf("hand-over nak %d asked for delay %s, want immediate redelivery", i+1, got)
			}
		default:
			t.Fatalf("hand-over sent %d of %d naks, want them all sent before it returned", i, count)
		}
	}
}

// Read the NAKs that reach NATS to check that the delay doubles with each delivery of the
// refused frame, without timing the redeliveries. This test checks that startSessionRelays
// gives the ladder production's first rung before the test shortens it.
// TestTheNakDelayClimbsWithTheMessagesDeliveryCount checks the full ladder at production durations.
func TestARefusedFrameComesBackOnTheLadderRatherThanEverySecond(t *testing.T) {
	t.Parallel()
	const firstDelay = 20 * time.Millisecond
	rig := newRelayRigUnowned(t, relayPauseFirst, relayPauseMax)
	if rig.relays.nakDelay != relayNakDelay {
		t.Fatalf("the started relay set must carry production's first rung: nakDelay = %s, want relayNakDelay = %s", rig.relays.nakDelay, relayNakDelay)
	}
	rig.relays.nakDelay = firstDelay
	rig.relays.setOwned(true)
	const sessionID = "ses_nak_relay_ladder"
	name, ok := bus.SessionConsumerName(sessionID)
	if !ok {
		t.Fatalf("no consumer name for %s", sessionID)
	}
	conn := rig.harness.client.Conn
	acks := make(chan *natsgo.Msg, 16)
	sub, err := conn.ChanSubscribe("$JS.ACK."+bus.Stream+"."+name+".>", acks)
	if err != nil {
		t.Fatalf("watch %s's consumer acknowledgments: %v", sessionID, err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("start watching %s's consumer acknowledgments: %v", sessionID, err)
	}

	standIn := startSessionStandIn(t, rig.url, sessionID, nil)
	rig.subscribe(t, consumerRegistration(sessionID, "epoch-1"))
	stored, seq := rig.storeEvent(t, contracts.LegacyAgentSubject(sessionID))

	for i := range 3 {
		frames := standIn.receive(t, 1)
		frame := frames[0]
		if frame.item.EventID != stored.EventID || frame.seq != seq {
			t.Fatalf("frame %d carries %d:%s, want the one refused frame %d:%s", i+1, frame.seq, frame.item.EventID, seq, stored.EventID)
		}
		if got := frame.msg.Header.Get(relayHeaderDelivered); got != strconv.Itoa(i+1) {
			t.Fatalf("frame %d carries %s = %q, want %d", i+1, relayHeaderDelivered, got, i+1)
		}
		standIn.reply(frame, relayReplyReceived)
		standIn.reply(frame, relayReplyNak)
		for {
			msg := testwait.Receive(t, "the NAK sent to NATS", acks)
			kind, body, hasBody := bytes.Cut(msg.Data, []byte(" "))
			if string(kind) != "-NAK" {
				continue
			}
			ack := *msg
			ack.Reply = msg.Subject // Metadata reads the delivery's reply address.
			meta, err := ack.Metadata()
			if err != nil {
				t.Fatalf("read the delivery named by NAK %q: %v", msg.Subject, err)
			}
			if meta.NumDelivered != uint64(i+1) || meta.Sequence.Stream != seq {
				t.Fatalf("NAK names delivery %d of stream sequence %d, want delivery %d of %d", meta.NumDelivered, meta.Sequence.Stream, i+1, seq)
			}
			var payload struct {
				Delay time.Duration `json:"delay"`
			}
			// A bare -NAK requests immediate redelivery.
			if hasBody {
				if err := json.Unmarshal(body, &payload); err != nil {
					t.Fatalf("decode the NAK body for delivery %d: %v", i+1, err)
				}
			}
			if want := firstDelay << i; payload.Delay != want {
				t.Fatalf("the NAK of delivery %d asked the server for %s, want %s", i+1, payload.Delay, want)
			}
			break
		}
	}
}
