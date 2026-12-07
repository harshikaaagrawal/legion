package bus_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// reconnectWaitFixture is a client that reaches NATS through a proxy the test can cut, a subscriber
// on topic connected to NATS directly, and the envelope to publish there. onTick is what the
// client's reconnect wait runs at each of its passes, its ticks (bus.WithReconnectWaitTick); nil
// runs nothing. The client waits shortReconnectWait between its rounds of reconnect attempts: the
// proxy closes every dial while refuse is set, and refuse stays set until the test lets the link
// forward again, so the client reconnects no sooner than the test allows. The rows publish on a
// role lane, so over core NATS (PublishCoreContext), whose bound (publishBound) runs on the
// client's clock (WithClock), a fake whose Now stands still until the test's give-up
// (bus.MovedAtTheGiveUp), so the timer the publish arms from it does not end before the give-up,
// however long the row's own work takes on the wall clock: no verdict reads it, and its end on the
// real clock would fail a publish that a loaded runner had only slowed. The reconnect wait's
// recheck (reconnectRecheck) runs on that clock too and so never fires before the give-up: the
// wait ends on its context or on the reconnect's report (ConnectionChanged), which no callback of
// the fixture holds back.
type reconnectWaitFixture struct {
	proxy    *relayProxy
	client   *bus.Client
	received *nats.Subscription
	envelope contracts.Envelope
	onTick   atomic.Pointer[func()]
}

func newReconnectWaitFixture(t *testing.T, name string) *reconnectWaitFixture {
	t.Helper()
	uri := testnats.URL(t)
	f := &reconnectWaitFixture{proxy: startRelayProxy(t, uri)}
	client, err := bus.ConnectOwningStream([]string{f.proxy.url()}, bus.Answered(t, bus.WithReconnectWait(shortReconnectWait), bus.WithClock(bus.MovedAtTheGiveUp(t, clocktest.New(time.Now()))), bus.WithReconnectWaitTick(func() {
		if tick := f.onTick.Load(); tick != nil {
			(*tick)()
		}
	}))...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)
	f.client = client
	topic := contracts.RoleTopicPrefix + name
	subscriber := testnats.Connect(t, uri)
	t.Cleanup(subscriber.Close)
	f.received, err = subscriber.SubscribeSync(topic)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := subscriber.Flush(); err != nil {
		t.Fatalf("flush the subscription: %v", err)
	}
	f.envelope = contracts.Envelope{
		EventID:        "evt-" + name,
		Source:         "agent",
		SourceEventID:  "source-" + name,
		Topic:          topic,
		DedupeKey:      "publish." + name,
		IssuedAt:       contracts.NowMillis(),
		PayloadSummary: "published for a caller that left during the reconnect",
		TraceID:        "trace-" + name,
	}
	return f
}

// startPublishWhileReconnecting cuts the link so the client is reconnecting, sets onTick as what
// the reconnect wait runs after each tick, and starts the publish under ctx, returning where its
// answer arrives. onTick runs on the publish's goroutine, so it must not fail the test itself.
func (f *reconnectWaitFixture) startPublishWhileReconnecting(t *testing.T, ctx context.Context, onTick func()) <-chan error {
	t.Helper()
	f.proxy.refuse.Store(true)
	f.proxy.drop()
	waitFor(t, "the client to start reconnecting", f.client.Conn.IsReconnecting)
	f.onTick.Store(&onTick)
	answer := make(chan error, 1)
	go func() { answer <- f.client.PublishWithin(ctx, f.envelope) }()
	return answer
}

// awaitAnswer returns the publish's answer and clears onTick, failing the test if the publish never
// answers: the wait is bounded only by the test binary's deadline (testwait.Receive).
func (f *reconnectWaitFixture) awaitAnswer(t *testing.T, answer <-chan error) error {
	t.Helper()
	defer f.onTick.Store(nil)
	return testwait.Receive(t, "the publish to return", answer)
}

// requireNothingReceived fails the test if the subscriber receives anything from the publisher
// before a marker the test publishes once the publish under test has returned. The publisher's
// connection is flushed, and the marker is then published on that connection to the envelope's
// topic. What one connection publishes reaches a subscriber in the order it was published, so a
// message the publish under test sent comes before the marker, and the subscriber's next message
// is the marker only when that publish sent nothing.
func (f *reconnectWaitFixture) requireNothingReceived(t *testing.T, what string, publishErr error) {
	t.Helper()
	if err := f.client.Conn.Flush(); err != nil {
		t.Fatalf("flush the publisher's connection: %v", err)
	}
	marker := "the marker published after " + what
	if err := f.client.Conn.Publish(f.envelope.Topic, []byte(marker)); err != nil {
		t.Fatalf("publish the marker: %v", err)
	}
	// No span of its own: the marker can come late on a loaded machine with nothing wrong.
	message, err := f.received.NextMsgWithContext(testwait.Context(t))
	if err != nil {
		t.Fatalf("the subscriber received nothing, not even the marker published after %s: %v", what, err)
	}
	if string(message.Data) != marker {
		t.Fatalf("the subscriber received %s from %s before the marker (publish answered %v)", string(message.Data), what, publishErr)
	}
}

// A core publish whose context is cancelled while it waits for NATS to reconnect, with its
// deadline still ahead, sends nothing even when the reconnect lands right after the cancel. What
// answers it here is ensureConnWithContext's wait, whose select consults the context while it
// waits and so returns the cancellation while the connection is still down; publishConfirmed's
// read of the context immediately before the publish is the backstop, pinned on its own by
// TestAPublishCancelledAsTheReconnectCompletesSendsNothing.
//
// The cancel lands only once the publish is inside the wait: the wait's first tick closes waiting,
// and the test cancels once waiting is closed, then lets the link forward again so the reconnect
// follows.
//
// The control is the same publish under a live context, blocked in the same wait and released by
// the same reconnect: it must be received, so the cancelled case's silence is the cancel's doing
// and not a publish that never reached the wait.
func TestAPublishCancelledWhileWaitingForAReconnectSendsNothing(t *testing.T) {
	t.Parallel()
	f := newReconnectWaitFixture(t, "cancel-while-reconnecting")

	// publishDuringReconnect starts the publish under ctx while the client is reconnecting, calls
	// release once the publish is inside the reconnect wait, then lets the link forward again and
	// returns the publish's answer once the client has reconnected.
	publishDuringReconnect := func(ctx context.Context, release func()) error {
		t.Helper()
		waiting := make(chan struct{})
		var once sync.Once
		answer := f.startPublishWhileReconnecting(t, ctx, func() { once.Do(func() { close(waiting) }) })
		select {
		case <-waiting:
		case err := <-answer:
			t.Fatalf("the publish answered %v without entering the reconnect wait", err)
		case <-testwait.Context(t).Done():
			t.Fatal("the publish had not entered the reconnect wait by the test's deadline")
		}
		release()
		f.proxy.refuse.Store(false)
		err := f.awaitAnswer(t, answer)
		waitFor(t, "the client to reconnect", f.client.Conn.IsConnected)
		return err
	}

	// The deadline is the test binary's less testwait's margin, far out, and publishBound runs on the
	// fixture's clock, a fake whose Now stands still until the test's give-up
	// (bus.MovedAtTheGiveUp), so the timer the publish arms from it does not end before the give-up,
	// however long the row's own work takes on the wall clock, and the deadline PublishCoreContext
	// keeps is still ahead when the cancel lands one tick into the wait and when the reconnect
	// follows, a round of the client's reconnect attempts (shortReconnectWait and nats.go's jitter)
	// later.
	ctx, cancel := context.WithCancel(testwait.Context(t))
	defer cancel()
	publishErr := publishDuringReconnect(ctx, cancel)
	f.requireNothingReceived(t, "a publish cancelled during the reconnect wait", publishErr)
	if !errors.Is(publishErr, context.Canceled) {
		t.Fatalf("publish cancelled during the reconnect wait = %v, want an error naming %v", publishErr, context.Canceled)
	}

	// No span of its own: an answer can come late on a loaded machine with nothing wrong.
	if err := publishDuringReconnect(testwait.Context(t), func() {}); err != nil {
		t.Fatalf("publish under a live context released by the reconnect: %v", err)
	}
	// No span of its own: the delivery can come late on a loaded machine with nothing wrong.
	if _, err := f.received.NextMsgWithContext(testwait.Context(t)); err != nil {
		t.Fatalf("the subscriber received nothing from the live publish released by the reconnect: %v", err)
	}
}

// A core publish whose context is cancelled at the moment its wait for a reconnect ends, after the
// wait's last look at the context and with the connection already back, sends nothing.
// ensureConnWithContext then returns nil, since a usable connection is all it checks once its wait
// has ended; publishConfirmed's read of the context immediately before the publish is the only
// thing that can refuse it. Without that read the message goes out to a caller that had been told
// nothing and had gone.
//
// The wait's first tick is where it happens: the tick lets the link forward again, waits until the
// client has reconnected and reported the reconnect (ConnectionChanged), and then cancels. The wait
// takes that report as a change of the connection, so it reads the connection again rather than
// its context, finds it connected and returns.
// The control is the same publish with the same tick and no cancel: it must be received, so the
// cancelled case's silence is the cancel's doing and not a publish that never got past the wait.
func TestAPublishCancelledAsTheReconnectCompletesSendsNothing(t *testing.T) {
	t.Parallel()
	f := newReconnectWaitFixture(t, "cancel-as-reconnected")

	// publishAsTheReconnectCompletes publishes under ctx while the client is reconnecting; the
	// wait's first tick reconnects the client and then calls release. It fails the test unless the
	// tick ran and saw the client reconnected, since a publish that answered without that is not the
	// case this test is about.
	publishAsTheReconnectCompletes := func(ctx context.Context, release func()) error {
		t.Helper()
		var once sync.Once
		var tickErr error // the tick's own, read once ticked is closed
		ticked := make(chan struct{})
		answer := f.startPublishWhileReconnecting(t, ctx, func() {
			once.Do(func() {
				defer close(ticked)
				// Taken before the link forwards again, so the client's report of the reconnect
				// closes it, unless an earlier event already has: either way the channel the wait
				// took before this tick is closed by the time this one is.
				changed := f.client.ConnectionChanged()
				f.proxy.refuse.Store(false)
				// The tick runs on the publish's goroutine, which has no t, so it waits through the
				// shared wait's helper form and hands its give-up to the test.
				tickErr = testwait.InHelper("bus", "the client to reconnect and report the reconnect", func() bool {
					select {
					case <-changed:
						return f.client.Conn.IsConnected()
					default:
						return false
					}
				})
				release()
			})
		})
		err := f.awaitAnswer(t, answer)
		select {
		case <-ticked:
		default:
			t.Fatalf("the publish answered %v without entering the reconnect wait", err)
		}
		if tickErr != nil {
			t.Fatalf("the client did not reconnect within the wait's tick: %v (publish answered %v)", tickErr, err)
		}
		return err
	}

	// The deadline is the test binary's less testwait's margin, far out, and publishBound runs on the
	// fixture's clock, a fake whose Now stands still until the test's give-up
	// (bus.MovedAtTheGiveUp), so the timer the publish arms from it does not end before the give-up,
	// however long the row's own work takes on the wall clock, and the deadline PublishCoreContext
	// keeps is still ahead when the reconnect completes, a round of the client's reconnect attempts
	// (shortReconnectWait and nats.go's jitter) into the wait.
	ctx, cancel := context.WithCancel(testwait.Context(t))
	defer cancel()
	publishErr := publishAsTheReconnectCompletes(ctx, cancel)
	f.requireNothingReceived(t, "a publish cancelled as the reconnect completed", publishErr)
	if !errors.Is(publishErr, context.Canceled) {
		t.Fatalf("publish cancelled as the reconnect completed = %v, want an error naming %v", publishErr, context.Canceled)
	}

	// No span of its own: an answer can come late on a loaded machine with nothing wrong.
	if err := publishAsTheReconnectCompletes(testwait.Context(t), func() {}); err != nil {
		t.Fatalf("publish under a live context as the reconnect completed: %v", err)
	}
	// No span of its own: the delivery can come late on a loaded machine with nothing wrong.
	if _, err := f.received.NextMsgWithContext(testwait.Context(t)); err != nil {
		t.Fatalf("the subscriber received nothing from the live publish as the reconnect completed: %v", err)
	}
}
