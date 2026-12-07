package bus_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// connectWithHandler connects a client with opts, whose JetStream requests wait to the test's
// give-up (bus.Answered) unless opts set a wait of their own, subscribes a core handler on its
// connection, and publishes one delivery to it, returning once the delivery has reached the
// handler. The handler holds the delivery until release is called, and finished is closed once the
// handler has returned. The test's cleanup calls release too, so a failed test never leaves the
// handler blocked; a test whose handler holds nothing calls release at once.
func connectWithHandler(t *testing.T, opts ...bus.ConnectOption) (client *bus.Client, release func(), finished <-chan struct{}) {
	t.Helper()
	_, uri := startNATS(t)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t, opts...)...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)
	held := make(chan struct{})
	release = sync.OnceFunc(func() { close(held) })
	t.Cleanup(release)
	started := make(chan struct{})
	returned := make(chan struct{})
	if _, err := client.Conn.Subscribe("drain.in-flight", func(*natsgo.Msg) {
		close(started)
		<-held
		close(returned)
	}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := client.Conn.Publish("drain.in-flight", nil); err != nil {
		t.Fatalf("publish: %v", err)
	}
	testwait.Receive(t, "the delivery to reach its handler", started)
	return client, release, returned
}

// A drain lets a delivery already in its handler finish before the connection closes. nats.go's
// Drain only starts the drain, so returning when it returns, or once a flush after it, would close
// under the handler. The handler holds its delivery until the test releases it. Drain's deadline
// runs on the client's clock (WithClock), a fake nothing moves before the test's give-up
// (bus.MovedAtTheGiveUp), and Drain arms it only once nats.go's Drain has returned: with it armed,
// only the connection's close, which the held delivery stops, or the fake can end Drain's wait, so
// a Drain that has returned by then did not wait for the close.
func TestDrainLetsAnInFlightDeliveryFinish(t *testing.T) {
	t.Parallel()
	start := time.Now()
	fake := bus.MovedAtTheGiveUp(t, clocktest.New(start))
	client, release, finished := connectWithHandler(t, bus.WithClock(fake))
	const timeout = 5 * time.Second
	drained := make(chan error, 1)
	go func() { drained <- client.Drain(timeout) }()
	// The handler's subscription is the connection's, not one the client holds, so the client's
	// deliveries drain at once, on a timer due before the deadline. The client has no drain hook,
	// so runDrainHooks arms nothing and the timer due at the deadline is the one Drain arms after
	// nats.go's Drain; a drain hook would arm one due at the same moment before it.
	fake.AwaitArmedAt(t, "the timer of Drain's wait for the close", start.Add(timeout))
	select {
	case err := <-drained:
		t.Fatalf("Drain returned (err %v) while the delivery was still in its handler, before the connection's close", err)
	default:
	}
	release()
	if err := testwait.Receive(t, "Drain to return once the delivery finished", drained); err != nil {
		t.Fatalf("drain: %v", err)
	}
	select {
	case <-finished:
	default:
		t.Fatal("Drain returned while a delivery was still in its handler")
	}
	if !client.Conn.IsClosed() {
		t.Fatal("Drain returned with the connection still open")
	}
}

// A drain that cannot finish closes the connection at its deadline, so a handler that never
// returns cannot keep a shutting-down process alive. The deadline runs on the client's clock
// (WithClock), a fake the test stands just before the deadline once Drain has armed it there,
// where Drain must still be waiting, and then moves to the deadline. The handler holds its
// delivery until Drain has returned, so a Drain that waited for it would never return, and the
// wait for Drain fails.
func TestDrainClosesTheConnectionAtItsDeadline(t *testing.T) {
	t.Parallel()
	start := time.Now()
	fake := bus.MovedAtTheGiveUp(t, clocktest.New(start))
	client, release, _ := connectWithHandler(t, bus.WithClock(fake))
	const timeout = 200 * time.Millisecond
	drained := make(chan error, 1)
	go func() { drained <- client.Drain(timeout) }()
	// The handler's subscription is the connection's, not one the client holds, so the client's
	// deliveries drain at once and Drain waits on the connection's own drain, until its deadline.
	err := bus.EndsOnlyAt(t, fake, start.Add(timeout), "the drain of the connection the handler holds", drained)
	release()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain error = %v, want deadline exceeded", err)
	}
	if !client.Conn.IsClosed() {
		t.Fatal("Drain returned at its deadline with the connection still open")
	}
}

// The drain's close is a shutdown, not a lost connection: the client does not reconnect and
// re-subscribe afterwards, which would hand deliveries to a process that is about to exit. The
// close starts a recovery as every close does (onClosed), and Drain stopped the client before it
// closed the connection, so that recovery ends at its first look. Once it has logged its end
// nothing is left that dials: nats.go never reconnects a closed connection. Drain's deadline and
// its deliveries' share of it run on the client's clock (WithClock), a fake whose Now stands still
// until the test's give-up (bus.MovedAtTheGiveUp), so the timers Drain arms from it do not end
// before the give-up, however long the row's own work takes on the wall clock: no verdict reads
// them, and their end on the real clock would fail a drain that a loaded runner had only slowed.
// The shared wait bounds Drain itself (testwait.Returns).
func TestDrainDoesNotReconnect(t *testing.T) {
	t.Parallel()
	clientLogs := captureBusLogs()
	const name = "drain-does-not-reconnect"
	client, release, _ := connectWithHandler(t, bus.WithName(name), bus.WithLogger(clientLogs.logger), bus.WithClock(bus.MovedAtTheGiveUp(t, clocktest.New(time.Now()))))
	release()
	if _, err := client.SubscribeCore("notifications.role.>", func(*natsgo.Msg) {}, "drain-test"); err != nil {
		t.Fatalf("subscribe role lane: %v", err)
	}
	var err error
	testwait.Returns(t, "Drain to return once the connection drained", func() { err = client.Drain(5 * time.Second) })
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	// Each of these lines is the last a recovery writes as it returns (recoverUntilHealthy): the
	// stopped one logs its cancellation, and one that reconnected logs its success.
	waitFor(t, "the recovery the drain's close started to end", func() bool {
		return clientLogs.count(name, "envoy nats recovery cancelled") > 0 ||
			clientLogs.count(name, "envoy nats recovery successful") > 0 ||
			clientLogs.count(name, "envoy nats recovery: already healthy") > 0
	})
	if client.Connected() {
		t.Fatal("the client reconnected after Drain closed its connection")
	}
	if !client.Conn.IsClosed() {
		t.Fatal("the connection Drain closed is open again")
	}
}

// A drain lets a role-lane delivery finish its forward. The listener's role handler forwards each
// message to the holder with StartRequestStoredTo, which opens a reply subscription per forward;
// a connection that is already draining refuses new subscriptions, so the delivery subscriptions
// drain first, while the connection still accepts them. Each handler waits until Drain is draining
// its subscription before it forwards, so both forwards are published after the drain has begun;
// both are stored on the holder's agent subject, which the stream captures and acknowledges as a
// forward needs. The row needs both forwards acknowledged, so each forward's window is the time
// left to the test's give-up (testwait.UntilGiveUp): a fixed window a loaded machine can outlast
// would fail a drain that did nothing wrong. For the same reason Drain's deadline and its
// deliveries' share of it run on the client's clock (WithClock), a fake whose Now stands still
// until the test's give-up (bus.MovedAtTheGiveUp), so the timers Drain arms from it do not end
// before the give-up, however long the row's own work takes on the wall clock, and neither ends
// the drain before the forwards do: on the real clock the deliveries' 3.5 s share of the 5 s
// (drainHookReserve) would cut off a forward slower than that. Drain reads its deadline from the
// clock as it begins and arms its last wait from it after the forwards, so on a clock whose Now
// followed the wall clock that wait would end at once after forwards slower than 5 s. Only the
// forwards' end lets Drain return, and the shared wait bounds Drain itself (testwait.Returns).
func TestDrainLetsARoleForwardInItsHandlerFinish(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	publisher := testnats.Connect(t, uri)
	t.Cleanup(publisher.Close)
	holderSubject := contracts.LegacyAgentSubject("drain-holder")

	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t, bus.WithClock(bus.MovedAtTheGiveUp(t, clocktest.New(time.Now()))))...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)
	forwards := make(chan error, 2)
	started := make(chan struct{}, 2)
	if _, err := client.SubscribeCore("notifications.role.drain-test", func(message *natsgo.Msg) {
		started <- struct{}{}
		// Drain drains the delivery subscriptions before the connection, which reads draining only
		// once this handler has returned, so the handler waits for its own subscription's drain.
		if err := testwait.InHelper("bus", "Drain to drain the role subscription", message.Sub.IsDraining); err != nil {
			forwards <- err
			return
		}
		forward, err := client.StartRequestStoredTo(holderSubject, contracts.Envelope{
			EventID:       "evt-" + string(message.Data),
			Source:        "agent",
			SourceEventID: "source-" + string(message.Data),
			Topic:         "notifications.role.drain-test",
			DedupeKey:     "drain-" + string(message.Data),
			IssuedAt:      contracts.NowMillis(),
		}, bus.ForwardMsgID("drain-"+string(message.Data), holderSubject), testwait.UntilGiveUp(t))
		if err != nil {
			forwards <- err
			return
		}
		_, err = forward.Wait()
		forwards <- err
	}, "drain-test"); err != nil {
		t.Fatalf("role subscribe: %v", err)
	}
	if err := client.Conn.Flush(); err != nil {
		t.Fatalf("flush role subscription: %v", err)
	}
	for _, body := range []string{"first", "second"} {
		if err := publisher.Publish("notifications.role.drain-test", []byte(body)); err != nil {
			t.Fatalf("publish %s: %v", body, err)
		}
	}
	if err := publisher.Flush(); err != nil {
		t.Fatalf("flush publishes: %v", err)
	}
	testwait.Receive(t, "the first role message to reach its handler", started)

	testwait.Returns(t, "Drain to return once both forwards ended", func() { err = client.Drain(5 * time.Second) })
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	for index := range 2 {
		select {
		case err := <-forwards:
			if err != nil {
				t.Fatalf("forward %d failed during the drain: %v", index+1, err)
			}
		default:
			t.Fatalf("Drain returned with forward %d not finished", index+1)
		}
	}
}

// After a drain the client stays down: a publish from a request still in flight at shutdown gets
// an error rather than dialling a new connection nothing will drain. Drain's deadline and the
// publish's bound (publishBound) run on the client's clock (WithClock), a fake whose Now stands
// still until the test's give-up (bus.MovedAtTheGiveUp), so the timers Drain and the publish arm
// from it do not end before the give-up, however long the row's own work takes on the wall clock:
// no verdict reads either, and the end of Drain's on the real clock would fail a drain that a
// loaded runner had only slowed. The shared wait bounds each call (testwait.Returns).
func TestAPublishAfterDrainDoesNotReconnect(t *testing.T) {
	t.Parallel()
	client, release, _ := connectWithHandler(t, bus.WithClock(bus.MovedAtTheGiveUp(t, clocktest.New(time.Now()))))
	release()
	var err error
	testwait.Returns(t, "Drain to return once the connection drained", func() { err = client.Drain(5 * time.Second) })
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	testwait.Returns(t, "the publish after Drain to return", func() {
		err = client.Publish(contracts.Envelope{
			EventID:       "evt-after-drain",
			Source:        "agent",
			SourceEventID: "source-after-drain",
			Topic:         "notifications.role.after-drain",
			DedupeKey:     "after-drain",
			IssuedAt:      contracts.NowMillis(),
		})
	})
	if err == nil {
		t.Fatal("a publish after Drain succeeded")
	}
	if client.Connected() {
		t.Fatal("a publish after Drain reconnected the client")
	}
}

// A delivery subscription whose handler outlasts the deadline does not hold the drain: Drain waits
// for the subscriptions it drains only until the end of their share of the deadline, then closes
// the connection. The deadline and the deliveries' share of it run on the client's clock
// (WithClock), a fake the test stands just before the end of that share once Drain has armed it
// there, where Drain must still be waiting, and then moves to that end. The handler holds its
// delivery until Drain has returned, so a Drain that waited for it would never return, and the
// wait for Drain fails.
func TestDrainClosesAtItsDeadlineWhileADeliverySubscriptionDrains(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	start := time.Now()
	fake := bus.MovedAtTheGiveUp(t, clocktest.New(start))
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t, bus.WithClock(fake))...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)
	release := make(chan struct{})
	releaseHandler := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseHandler)
	started := make(chan struct{}, 1)
	if _, err := client.SubscribeCore("notifications.role.drain-deadline", func(*natsgo.Msg) {
		started <- struct{}{}
		<-release
	}, "drain-deadline"); err != nil {
		t.Fatalf("role subscribe: %v", err)
	}
	if err := client.Conn.Publish("notifications.role.drain-deadline", nil); err != nil {
		t.Fatalf("publish: %v", err)
	}
	testwait.Receive(t, "the delivery to reach its handler", started)
	const timeout = 300 * time.Millisecond
	drained := make(chan error, 1)
	go func() { drained <- client.Drain(timeout) }()
	// A drain shorter than 10 s keeps 30% of its timeout from its deliveries for the hooks
	// (drainHookReserve), so the deliveries' share, which the held handler outlasts, ends at 70%.
	err = bus.EndsOnlyAt(t, fake, start.Add(timeout-timeout*3/10), "the deliveries' share of the drain", drained)
	releaseHandler()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain error = %v, want deadline exceeded", err)
	}
	if !client.Conn.IsClosed() {
		t.Fatal("Drain returned at its deadline with the connection still open")
	}
}

// A drain that starts while the connection is reconnecting closes it at once: nothing sent while
// reconnecting reaches the server, so a drained subscription would keep its server-side SUB (a
// reconnect re-sends it) and the drain would only run out its deadline. Drain's deadline runs on
// the client's clock (WithClock), a fake whose Now stands still until the test's give-up
// (bus.MovedAtTheGiveUp), so the timer Drain arms from it does not end before the give-up, however
// long the row's own work takes on the wall clock, and a drain that ran it out would not return
// before the shared wait fails it. The role subscription reports each drain begun of it, so a
// drain that drained it rather than closing at once fails too, though nats.go's own flush timeout
// (10 s) would end that drain first.
func TestDrainWhileReconnectingClosesAtOnce(t *testing.T) {
	t.Parallel()
	srv, uri := testnats.Start(t)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t, bus.WithClock(bus.MovedAtTheGiveUp(t, clocktest.New(time.Now()))))...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)
	sub, err := client.SubscribeCore("notifications.role.drain-reconnecting", func(*natsgo.Msg) {}, "drain-reconnecting")
	if err != nil {
		t.Fatalf("role subscribe: %v", err)
	}
	draining := sub.StatusChanged(natsgo.SubscriptionDraining)
	srv.Stop(t)
	waitFor(t, "the client to start reconnecting", func() bool { return client.Conn.IsReconnecting() })

	testwait.Returns(t, "Drain to close the reconnecting connection", func() { err = client.Drain(5 * time.Second) })
	if !errors.Is(err, natsgo.ErrConnectionReconnecting) {
		t.Fatalf("Drain while reconnecting = %v, want %v", err, natsgo.ErrConnectionReconnecting)
	}
	if !client.Conn.IsClosed() {
		t.Fatal("Drain returned with the reconnecting connection still open")
	}
	// The channel is closed, with nothing sent, once the subscription is gone with the connection.
	select {
	case _, began := <-draining:
		if began {
			t.Fatal("Drain drained the role subscription of a reconnecting connection rather than closing it at once")
		}
	default:
	}
}

// A drain that starts while the connection is reconnecting still runs its hooks, before it closes
// the connection, on a context that has already ended with ErrConnectionLost: each hook then ends
// what it holds and says what it left to the server (kvwatch.Watcher.End), where a drain that ran
// none left the listener's KV watchers unended and said nothing of them. The hooks' deadline is
// Drain's, on the client's clock (WithClock), a fake whose Now stands still until the test's
// give-up (bus.MovedAtTheGiveUp); the deadline context built from it arms nothing on that clock,
// since its parent has already ended when it is built, and no verdict reads that deadline. The fake
// client clock is what makes this row the regression test of the order in runDrainHooks, which ends
// the hooks' base context for a lost connection before it builds their deadline contexts on it:
// with that order reversed, on a fake clock, the hook can read its context still live, since the
// shown deadline (clock.WithShownDeadline) wraps the deadline context in a context.WithDeadline,
// and Go passes a custom parent's end to such a child only on a goroutine. The shared wait bounds
// Drain itself (testwait.Returns).
func TestADrainWhileReconnectingRunsItsHooksOnAnEndedContext(t *testing.T) {
	t.Parallel()
	srv, uri := testnats.Start(t)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t, bus.WithClock(bus.MovedAtTheGiveUp(t, clocktest.New(time.Now()))))...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)
	ran := make(chan error, 1)
	client.AddDrainHook(func(ctx context.Context) {
		select {
		case <-ctx.Done():
			ran <- context.Cause(ctx)
		default:
			ran <- errors.New("the hook's context was still live")
		}
	})
	srv.Stop(t)
	waitFor(t, "the client to start reconnecting", func() bool { return client.Conn.IsReconnecting() })

	testwait.Returns(t, "Drain to close the reconnecting connection", func() { err = client.Drain(5 * time.Second) })
	if !errors.Is(err, natsgo.ErrConnectionReconnecting) {
		t.Fatalf("Drain while reconnecting = %v, want %v", err, natsgo.ErrConnectionReconnecting)
	}
	select {
	case cause := <-ran:
		if !errors.Is(cause, bus.ErrConnectionLost) {
			t.Fatalf("the hook ran with %v, want a context ended with %v", cause, bus.ErrConnectionLost)
		}
	default:
		t.Fatal("Drain ran no hook on a connection that was reconnecting")
	}
	if !client.Conn.IsClosed() {
		t.Fatal("Drain returned with the reconnecting connection still open")
	}
}

// Drain does not wait for a bind in flight. A reconnect can lose a bind's request, which the
// listener's client, setting no request wait, then waits out for the bus's 10 s (RequestTimeout),
// so a shutdown that lands meanwhile, with the listener's 10 s drain budget, would spend it on a
// subscription that delivers nothing yet. Drain returns once the connection has drained, and the
// close ends the bind, which binds nothing: nats.go ends a request still waiting at a close with
// ErrConnectionClosed, where the lost lookup left to itself ends with its context's
// DeadlineExceeded once its wait has passed. The client waits shortReconnectWait between its
// rounds of reconnect attempts, and its JetStream requests, the bind's lookup among them, wait to
// the test's give-up (bus.Answered), past every wait of the row, so the lost lookup still holds
// the bind in flight at the drain however late a loaded runner reaches it. Drain's deadline and its
// deliveries' share of it run on the client's clock (WithClock), a fake whose Now stands still
// until the test's give-up (bus.MovedAtTheGiveUp), so the timers Drain arms from it do not end
// before the give-up, however long the row's own work takes on the wall clock: no verdict reads
// them, and their end on the real clock would fail a drain that a loaded runner had only slowed. A
// Drain that waited for the bind is failed by the shared wait (testwait.Returns).
func TestDrainDoesNotWaitForABindInFlight(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	proxy := startRelayProxy(t, uri)
	client, err := bus.ConnectOwningStream([]string{proxy.url()}, bus.Answered(t, bus.WithReconnectWait(shortReconnectWait), bus.WithClock(bus.MovedAtTheGiveUp(t, clocktest.New(time.Now()))))...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()
	const consumer = "drain-bind-in-flight"
	if _, err := client.JS().AddConsumer(bus.Stream, &natsgo.ConsumerConfig{
		Durable:        consumer,
		DeliverSubject: natsgo.NewInbox(),
		AckPolicy:      natsgo.AckExplicitPolicy,
		FilterSubjects: bus.StreamSubjects(),
	}); err != nil {
		t.Fatalf("add the durable: %v", err)
	}
	bound := make(chan error, 1)
	proxy.arm("$JS.API.CONSUMER.INFO.")
	go func() {
		_, err := client.Subscribe("", func(msg *natsgo.Msg) { _ = msg.Ack() }, natsgo.Bind(bus.Stream, consumer), natsgo.ManualAck())
		bound <- err
	}()
	waitFor(t, "the bind's consumer lookup to reach the link", func() bool {
		failIfReturned(t, "the bind", "its consumer lookup reached the link", bound)
		select {
		case <-proxy.swallowed:
			return true
		default:
			return false
		}
	})
	proxy.drop()
	waitFor(t, "the connection to reconnect in place", func() bool {
		return client.Connected() && client.Conn.Stats().Reconnects > 0
	})
	select {
	case err := <-bound:
		t.Fatalf("the bind returned before the drain (%v), so nothing was in flight", err)
	default:
	}

	testwait.Returns(t, "Drain to return with the bind in flight", func() { err = client.Drain(5 * time.Second) })
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	// The bind was in flight as Drain began (above), so a bind that ends with the close's error was
	// in flight still at the close, and Drain returned without waiting for it.
	if err := testwait.Receive(t, "the bind in flight to end once Drain closed the connection", bound); !errors.Is(err, natsgo.ErrConnectionClosed) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the bind in flight at the drain ended with %v, want %v from the close, not a lookup that waited out its time", err, natsgo.ErrConnectionClosed)
	}
	if client.SubOK() {
		t.Fatal("SubOK reports the durable bound after the drain")
	}
}

// A reconnect that came before Drain leaves the connection to the drain, even when nats.go runs its
// callback only once the drain is under way, as a loaded process can: the drain still lets a
// delivery in its handler finish, and returns once the connection has drained. Closing the
// connection there would end Drain at once on the CLOSED event and cut the delivery off. Drain's
// deadline runs on the client's clock (WithClock), a fake whose Now stands still until the test's
// give-up (bus.MovedAtTheGiveUp), so the timer Drain arms from it does not end before the give-up,
// however long the row's own work takes on the wall clock: no verdict reads it, and its end on the
// real clock, while the delivery is still held, would fail a drain that a loaded runner had only
// slowed.
func TestDrainKeepsAConnectionThatReconnectedBeforeIt(t *testing.T) {
	t.Parallel()
	client, err := bus.ConnectOwningStream([]string{testnats.URL(t)}, bus.Answered(t, bus.WithClock(bus.MovedAtTheGiveUp(t, clocktest.New(time.Now()))))...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()
	conn := client.Conn
	// nats.go runs a connection's callbacks one at a time, in order, so a disconnect callback that
	// waits holds back the reconnect callback queued behind it.
	release := make(chan struct{})
	releaseCallbacks := sync.OnceFunc(func() { close(release) })
	defer releaseCallbacks()
	conn.SetDisconnectErrHandler(func(*natsgo.Conn, error) { <-release })
	onReconnect := conn.ReconnectHandler()
	reconnectRan := make(chan struct{})
	conn.SetReconnectHandler(func(nc *natsgo.Conn) {
		onReconnect(nc)
		close(reconnectRan)
	})

	inHandler := make(chan struct{})
	finish := make(chan struct{})
	finishHandler := sync.OnceFunc(func() { close(finish) })
	defer finishHandler()
	finished := &atomic.Bool{}
	if _, err := conn.Subscribe("drain.reconnected-before", func(*natsgo.Msg) {
		close(inHandler)
		<-finish
		finished.Store(true)
	}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := conn.Publish("drain.reconnected-before", nil); err != nil {
		t.Fatalf("publish: %v", err)
	}
	testwait.Receive(t, "the delivery to reach its handler", inHandler)

	if err := conn.ForceReconnect(); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	waitFor(t, "the connection to reconnect in place", func() bool {
		return conn.Status() == natsgo.CONNECTED && conn.Stats().Reconnects == 1
	})
	drained := make(chan error, 1)
	go func() { drained <- client.Drain(5 * time.Second) }()
	waitFor(t, "Drain to drain the connection", func() bool {
		failIfReturned(t, "Drain", "it drained the connection", drained)
		return conn.IsDraining()
	})

	// nats.go's close() sends the CLOSED event synchronously, so a callback that closed the
	// connection has sent it by the time the callback returns.
	closed := conn.StatusChanged(natsgo.CLOSED)
	defer conn.RemoveStatusListener(closed)
	releaseCallbacks()
	testwait.Receive(t, "the reconnect callback to run", reconnectRan)
	// The work of that reconnect runs on a goroutine of the client's, not on nats.go's callback
	// goroutine (bus.Client's queueReconnect), so the row waits for it before it reads what that
	// work left the connection.
	waitFor(t, "the client to work through the late reconnect", client.ReconnectWorkDone)
	select {
	case <-closed:
		t.Fatal("the late reconnect callback closed the connection with the delivery still in its handler")
	default:
	}
	finishHandler()
	// Drain's deadline does not pass before the test's give-up on the client's clock, a fake whose
	// Now stands still until then (bus.MovedAtTheGiveUp), so a Drain that waited for anything past
	// the connection's close does not return before the wait for it fails.
	if err := testwait.Receive(t, "Drain to return once the delivery finished", drained); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if !finished.Load() {
		t.Fatal("Drain returned before the delivery in its handler finished")
	}
	if !conn.IsClosed() {
		t.Fatal("Drain returned with the connection still open")
	}
}

// A connection closed while nats.go drains it, as nats.go closes a connection whose server goes
// away during the drain, ends the drain at once. nats.go v1.55.0 keeps the connection closed rather
// than returning it to a draining state, so the CLOSED-event wait returns without a stale-state
// poll. bus.Connect ensures no stream, unlike ConnectOwningStream: its one JetStream request is its
// start's read of the deployed stream's subjects (readDeployedSubjects), which waits its own
// firstStreamSubjectsRead and is over by the time Connect returns, so nats.go's request
// subscription holds no request in flight to drain. The test repeats the close/drain overlap and
// requires each drain to return without an error. Drain's deadline runs on the client's clock
// (WithClock), a fake whose Now stands still until the test's give-up (bus.MovedAtTheGiveUp), so
// the timer Drain arms from it does not end before the give-up, however long the row's own work
// takes on the wall clock, and a drain still waiting on a state the close left stale does not
// return before the wait for it fails: no verdict reads the deadline, and its end on the real
// clock would fail a drain that a loaded runner had only slowed.
func TestDrainEndsWhenTheConnectionClosesWhileNATSDrainsIt(t *testing.T) {
	t.Parallel()
	uri := testnats.URL(t)
	for attempt := 1; attempt <= 10; attempt++ {
		client, err := bus.Connect([]string{uri}, bus.Answered(t, bus.WithClock(bus.MovedAtTheGiveUp(t, clocktest.New(time.Now()))))...)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		t.Cleanup(client.Close)
		conn := client.Conn
		inHandler := make(chan struct{})
		release := make(chan struct{})
		releaseHandler := sync.OnceFunc(func() { close(release) })
		t.Cleanup(releaseHandler)
		if _, err := conn.Subscribe("drain.closed-while-draining", func(*natsgo.Msg) {
			close(inHandler)
			<-release
		}); err != nil {
			t.Fatalf("subscribe: %v", err)
		}
		if err := conn.Publish("drain.closed-while-draining", nil); err != nil {
			t.Fatalf("publish: %v", err)
		}
		testwait.Receive(t, "the delivery to reach its handler", inHandler)
		drained := make(chan error, 1)
		go func() { drained <- client.Drain(5 * time.Second) }()
		// The delivery in its handler holds nats.go's drain of the connection's subscriptions.
		waitFor(t, "Drain to drain the connection", func() bool {
			failIfReturned(t, "Drain", "it drained the connection", drained)
			return conn.IsDraining()
		})
		conn.Close()
		releaseHandler()
		if err := testwait.Receive(t, "Drain to return once the connection closed while nats.go drained it", drained); err != nil {
			t.Fatalf("attempt %d: drain: %v", attempt, err)
		}
	}
}
