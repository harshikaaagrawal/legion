package delivery

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/goroutinetest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// stopRow is one intake delivery subscribed through a handshake hold (testnats.HandshakeHold) on a
// NATS server of the row's own, whose monitoring endpoint counts the subscribers on its deliver
// subject.
type stopRow struct {
	server *testnats.Server
	// uri is the server's own client URL, which reaches it outside the hold.
	uri    string
	hold   *testnats.HandshakeHold
	client *bus.Client
	// conn is the client's connection, read before any hold, so the row reads nats.go's state on
	// it directly rather than through the client.
	conn    *natsgo.Conn
	durable *heldDurable
	// clock is the durable's own clock (heldDurable.clock), a fake only the row moves: the stop's wait
	// for its drain (awaitDrain) runs on it.
	clock *clocktest.Fake
	// callClock is the clock each call's wait for NATS runs on (intakeTuning.callClock): the row's
	// fake when the row set one before it started (fakeCallClock), which it moves past a call's wait
	// once the call has armed it, so a call NATS does not answer is waited for until then; nil, and
	// the real clock, for a row that asserts no give-up.
	callClock *clocktest.Fake
	sub       *natsgo.Subscription
	subject   string
	// reconnected takes one value per reconnect of the client.
	reconnected chan struct{}
	// decided takes one value each time a given-up handler's hand-back has returned
	// (startGivenUpRow), whether it published or withheld.
	decided chan struct{}
}

// startStopRow subscribes a delivery keyed by key and handled by handle at the durable's deliver
// subject, creating the durable first when createDurable says so, and waits until the server counts
// its subscriber. The row's client redials at once after its link drops (bus.WithPromptReconnect),
// where a bus client otherwise waits a second (ReconnectWait), so a subtest that drops the link
// through the hold reaches the attempt the hold holds without waiting out that second. The durable
// runs on a fake clock of the row's (stopRow.clock), and its calls wait for NATS on the clock the
// row's tuning names (stopRow.callClock): a fake of the row's own for a row that asserts the
// give-up, which set it first (fakeCallClock), and which only that row moves (stopPassingWaits,
// passCallWait).
func startStopRow(t *testing.T, key func(*natsgo.Msg) (string, *contracts.Envelope, bool), handle func(*intakeDelivery, intakeMessage), createDurable bool) *stopRow {
	t.Helper()
	server, uri := testnats.Start(t)
	hold := testnats.StartHandshakeHold(t, uri)
	client := reconnectTestClient(t, hold.URL(), bus.WithPromptReconnect())
	// Registered after the client's close, so they run before it: nats.go's Close waits for its
	// connection lock, which a held handshake or a held write holds.
	t.Cleanup(hold.Restore)
	t.Cleanup(hold.Release)
	reconnected := make(chan struct{}, 8)
	client.AddReconnectHook(func(context.Context, *natsgo.Conn) error {
		select {
		case reconnected <- struct{}{}:
		default:
		}
		return nil
	})
	wanted := deliveryConsumerConfig(tuningFor(t))
	if createDurable {
		if _, err := client.JS().AddConsumer(bus.Stream, &wanted); err != nil {
			t.Fatalf("create the delivery durable: %v", err)
		}
	}
	durable := newHeldDurable(tuningFor(t), client, nil, func(*intakeTuning) natsgo.ConsumerConfig { return wanted }, key, handle)
	clock := fakeIntakeClock()
	durable.clock = clock
	sub, err := durable.subscribe(wanted.DeliverSubject)
	if err != nil {
		t.Fatalf("subscribe at %s: %v", wanted.DeliverSubject, err)
	}
	row := &stopRow{server: server, uri: uri, hold: hold, client: client, conn: client.Connection(), durable: &durable, clock: clock, sub: sub, subject: wanted.DeliverSubject, reconnected: reconnected}
	row.callClock, _ = tuningFor(t).callClock.(*clocktest.Fake)
	waitFor(t, func() bool { return row.subscribers(t) == 1 }, func() string {
		return fmt.Sprintf("control: the server reports %d subscriber(s) on the deliver subject before the hold, want 1", row.subscribers(t))
	})
	return row
}

// subscribers is how many subscribers the server counts on the row's deliver subject.
func (r *stopRow) subscribers(t *testing.T) int {
	return deliverSubjectSubscribers(t, r.server, r.subject)
}

// delivery is the subscription the row's durable delivers on.
func (r *stopRow) delivery() *intakeDelivery {
	r.durable.mu.Lock()
	defer r.durable.mu.Unlock()
	return r.durable.delivering
}

// publishPullRequestSeven publishes two envelopes of one pull request, which the intake keys alike,
// so the second waits behind the first.
func (r *stopRow) publishPullRequestSeven(t *testing.T) {
	t.Helper()
	for range 2 {
		publishPullRequestEnvelope(t, r.client, "acme", "widgets", 7, map[string]string{
			"kind": "pr", "action": "opened", "repo": "acme/widgets", "number": "7", "author": "octocat",
		})
	}
}

// stopUnder starts a StopDelivering of the row's durable under ctx, and returns a call that waits
// for it to return, for AnswersWithinAttempt or answersWhileWriteHeld.
func (r *stopRow) stopUnder(ctx context.Context) func() error {
	return returned(r.startStop(ctx))
}

// returned is a call that waits for stopped, the channel of a stop the row started (startStop,
// startTracedStop), to close, for AnswersWithinAttempt or answersWhileWriteHeld.
func returned(stopped <-chan struct{}) func() error {
	return func() error {
		<-stopped
		return nil
	}
}

// stopPassingWaits starts a StopDelivering of the row's durable under ctx, and returns a call that
// waits for it to return while it moves the row's fakes past each wait the stop arms there within
// the intake's callWait (passNextWait): a call's wait for NATS on the row's call clock (callNATS,
// fakeCallClock, which the row set before it started) and the drain's next read of the connection
// on the durable's own (awaitDrain). A row calls it only while a held handshake or a held write
// keeps NATS from answering, so no move comes ahead of an answer. The call waits through the shared
// wait's form for a helper, since it runs on a goroutine of its own (testnats.Answers), and answers
// that wait's give-up, which the row fails on (requireAnswered).
func (r *stopRow) stopPassingWaits(ctx context.Context) func() error {
	if r.callClock == nil {
		return func() error {
			return errors.New("stopRow.stopPassingWaits: the row's calls wait for NATS on the real clock, so it has no wait to move; the row sets its own call clock (fakeCallClock) before it starts")
		}
	}
	stopped := r.startStop(ctx)
	return func() error {
		return testwait.InHelper("stopRow.stopPassingWaits", "the stop to return, its clocks moved past each wait for NATS it armed", func() bool {
			if closedChannel(stopped) {
				return true
			}
			wait := time.Duration(r.durable.tuning.callWait.Load())
			passNextWait(r.callClock, wait)
			passNextWait(r.clock, wait)
			return false
		})
	}
}

// startStop starts a StopDelivering of the row's durable under ctx, and returns a channel closed
// once it has returned.
func (r *stopRow) startStop(ctx context.Context) <-chan struct{} {
	stopped := make(chan struct{})
	go func() {
		r.durable.StopDelivering(ctx)
		close(stopped)
	}()
	return stopped
}

// startTracedStop starts a StopDelivering of the row's durable under ctx, as startStop does, and
// returns with its channel the id of the goroutine that calls it (goroutinetest.ID). The stop runs
// on that goroutine: StopDelivering calls the delivery's stop inline, and the first stop's once runs
// its drain and its wait for the drain there (awaitDrain), so each call that stop makes to NATS runs
// on a goroutine callNATS starts from it (parkedCall).
func (r *stopRow) startTracedStop(t *testing.T, ctx context.Context) (stopped <-chan struct{}, stopping uint64) {
	t.Helper()
	ids := make(chan uint64, 1)
	done := make(chan struct{})
	go func() {
		ids <- goroutinetest.ID()
		r.durable.StopDelivering(ctx)
		close(done)
	}()
	return done, testwait.Receive(t, "the stop's goroutine to start (control)", ids)
}

// callWait is the intake's callWait (callNATS) for the intakes t builds.
func callWait(t *testing.T) time.Duration {
	return time.Duration(tuningFor(t).callWait.Load())
}

// cancelled is a context that has already ended: a stop under it gives its handlers up at once.
func cancelled() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// answersWhileWriteHeld waits for each call to answer and fails the test unless all have, each with
// no error, while a write still holds nats.go's lock on conn (requireAnswered, RequireLockHeld). The
// held write never ends on its own, so a call that waits for the lock never answers, and the wait,
// the shared one (testnats.Answers), is only a guard.
func answersWhileWriteHeld(t *testing.T, conn *natsgo.Conn, what string, calls ...func() error) {
	t.Helper()
	requireAnswered(t, what, testnats.Answers(t, what, calls...))
	testnats.RequireLockHeld(t, conn)
}

// requireAnswered fails the test, naming what and the place of each, when any of answers, the
// answers of calls the row waited for (testnats.Answers, HandshakeHold.AnswersWithinAttempt), is an
// error. A call made by stopPassingWaits answers its wait's give-up when the stop never returned,
// and a row that dropped that answer passed with the stop still running.
func requireAnswered(t *testing.T, what string, answers []error) {
	t.Helper()
	failed := false
	for i, err := range answers {
		if err != nil {
			t.Errorf("%s %d of %d did not answer: %v", what, i+1, len(answers), err)
			failed = true
		}
	}
	if failed {
		t.FailNow()
	}
}

// watchHandBacks counts the negative acknowledgements the server is sent, on a connection of the
// test's own to uri, outside the hold. The count it returns is read after a Barrier of that
// connection, so every callback the server routed to it before the barrier has run.
func watchHandBacks(t *testing.T, uri string) func() int64 {
	t.Helper()
	var naks atomic.Int64
	observer := testnats.Connect(t, uri)
	t.Cleanup(observer.Close)
	if _, err := observer.Subscribe("$JS.ACK.>", func(msg *natsgo.Msg) {
		if strings.HasPrefix(string(msg.Data), "-NAK") {
			naks.Add(1)
		}
	}); err != nil {
		t.Fatalf("subscribe to the stream's acknowledgements: %v", err)
	}
	if err := observer.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the acknowledgement watch: %v", err)
	}
	return func() int64 {
		if err := observer.FlushWithContext(testnats.Context(t)); err != nil {
			t.Fatalf("flush the acknowledgement watch: %v", err)
		}
		done := make(chan struct{})
		if err := observer.Barrier(func() { close(done) }); err != nil {
			t.Fatalf("barrier the acknowledgement watch: %v", err)
		}
		testwait.Receive(t, "the acknowledgement watch's barrier to run", done)
		return naks.Load()
	}
}

// startGivenUpRow starts a row whose handler does what Intake.deliver does with a message whose
// handling the stop gave up -- it waits for the give-up and hands the message back (handBack) --
// and publishes two messages of one pull request, so the first is in its handler and the second
// waits behind its key, held by the stop.
func startGivenUpRow(t *testing.T) *stopRow {
	t.Helper()
	handling := make(chan struct{}, 2)
	decided := make(chan struct{}, 2)
	row := startStopRow(t, intakeKeyWithoutWindow, func(delivery *intakeDelivery, message intakeMessage) {
		handling <- struct{}{}
		<-delivery.handling.Done()
		delivery.handBack(message.msg)
		select {
		case decided <- struct{}{}:
		default:
		}
	}, true)
	row.decided = decided
	row.publishPullRequestSeven(t)
	testwait.Receive(t, "the first message to reach its handler (control)", handling)
	waitFor(t, func() bool { return queuedBehindKeys(row.delivery()) == 1 }, func() string {
		return fmt.Sprintf("control: %d message(s) wait behind their key's handler, want the second message", queuedBehindKeys(row.delivery()))
	})
	return row
}

// requireNoHandBack fails the test when the server was sent a hand-back of a message of delivery.
// It reads that once the client's link is back and moving: once every hand-back publish delivery
// left running has returned (handBacksLanded), the client's flush has put whatever it had queued on
// the server, and the watch's Barrier has run every callback the server routed to it.
func (r *stopRow) requireNoHandBack(t *testing.T, delivery *intakeDelivery, naks func() int64) {
	t.Helper()
	testwait.Receive(t, "every hand-back publish the delivery left running to return once the link came back", delivery.handBacksLanded())
	if err := r.conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the intake's client once its link was back: %v", err)
	}
	if n := naks(); n != 0 {
		t.Fatalf("the server was sent %d hand-back(s) of the messages the stop withheld, want none", n)
	}
}

// reconnect restores the row's link should the row have cut it, releases the row's hold, and waits
// until the client has reconnected through it.
func (r *stopRow) reconnect(t *testing.T) {
	t.Helper()
	for len(r.reconnected) > 0 {
		<-r.reconnected
	}
	r.hold.Restore()
	r.hold.Release()
	testwait.Receive(t, "the client to reconnect through the released hold (control)", r.reconnected)
}

// An intake's stop does not wait for nats.go's connection lock, which a reconnect's handshake and a
// write to a link that does not move hold. The stop ran its drain, its hand-backs and the
// unsubscribe that ends a slow drain inside its once with no bound, and waited for its handlers,
// whose answers waited for that lock too, so it gave no answer until the lock was let go, and a
// second StopDelivering waited for it on the once.
//
// Every subtest decides by events, never by how long a call took. One that holds a handshake has
// every StopDelivering it makes answer within the attempt held when it waits for them
// (HandshakeHold.AnswersWithinAttempt): no later attempt has reached the hold, and nats.go's lock is
// still held. A held attempt ends only when the row ends it, since the row holds it under a connect
// timeout of the test's own (HoldReconnectUntilEnded), and the row's client redials at once after its
// link drops (startStopRow). One that holds a write has them answer while the write is still held;
// the write never ends on its own. Each stop's context has already ended, or never ends, so no stop
// answers by its own deadline. Each call the stop waits for waits for NATS at most the intake's
// callWait on the clock of the intake's calls (callNATS, intakeTuning.callClock), a fake each
// subtest whose stop meets the held lock sets before it starts (fakeCallClock) and nothing but that
// subtest moves: it waits until the fake reports the first such call's wait armed, moves the fake
// there (passCallWait), and moves it past each wait the stop arms after while it waits for the
// stop's answer (stopPassingWaits), and fails by name when a stop never answers (requireAnswered).
// The stop's wait for its drain is on the durable's own clock, a fake of the row's too (startStopRow):
// its deadline (drainWait) and its reads of the connection, drainCheckEvery apart (awaitDrain). The
// call's wait has a clock of its own so that no move made for one timer gives up a call in flight
// (intakeTuning.callClock):
//
//   - a drain NATS has not taken: two calls at once during a held handshake, under contexts that
//     never end; once the hold is released the subscription is drained all the same: the server
//     counts no subscriber on its deliver subject and the handle is no longer valid;
//   - a given-up handler during a held handshake: the handler hands its message back as
//     Intake.deliver does, and the stop holds a second message behind it; the server is sent no
//     hand-back of either, even once the hold is released and the link moves;
//   - a stop between reconnect attempts: the same, begun once the row has cut the held attempt's
//     link, while nats.go waits between attempts with its lock free, so the drain answers at once on
//     a link that is down; the link then comes back, and the stops' context ends once the next
//     attempt is held;
//   - a drain on a link that is down: once the row has cut the held attempt's link, the stop's drain
//     answers at once between attempts, the link then comes back, and only then is the handler given
//     up: the server is sent no hand-back of either message, since nothing says the server had the
//     subscription's interest gone;
//   - an acknowledgement, a head-write hand-back and a job acknowledgement begun before the stop:
//     a handler begins its answer during a held handshake, and the stop begins once it has;
//   - an unsubscribe while a write holds the lock: the stop drained on a moving link and its drain
//     did not end, and the unsubscribe that ends it, once the stop's context ends, meets the lock.
//     The row moves the call clock past the wait of the drain wait's read of the connection only
//     once that read waits for nats.go's lock (passDrainReadWait), and past the unsubscribe's only
//     once the unsubscribe waits for it (passCallWaitOnceParked); the drain's deadline (drainWait) is
//     an hour on the durable's clock, further than the row moves it, so it ends nothing;
//   - a hand-back while a write holds the lock: the connected read before the first hand-back the
//     rule lets through answers, and a write then takes nats.go's lock before that hand-back's
//     publish, from inside the hand-back (beforeHandBackPublish);
//   - a drain the lock holds: the stop drained on a moving link and waits for its drain to end, with
//     a message still buffered, under a context that never ends; a write then holds nats.go's lock,
//     under which nats.go ends no drain, and the stop and a second StopDelivering, begun while the
//     first waits, return while it is held. The row moves the durable's clock to the drain's next
//     read of the connection until that read waits for nats.go's lock, and only then the call clock
//     past that read's wait for NATS (passDrainReadWait), and past the unsubscribe's once the
//     unsubscribe waits for the lock (passCallWaitOnceParked); the drain's deadline (drainWait), an
//     hour on, is never reached, so it ends nothing;
//   - a given-up handler woken as the give-up is armed: as the second, with one stop, whose
//     give-up runs at once under its ended context; the stop waits, once its give-up is armed
//     (intakeTuning.stopArmed), for the handler it woke to decide its hand-back, and the server is sent
//     no hand-back of either message;
//   - a drain wait the reconnect callback holds: a handler the row holds runs, and a second message
//     stays buffered. The link drops and the client reconnects in place while the row holds the
//     client's disconnect callback, behind which nats.go queues its reconnect callback. The stop
//     then drains on the reconnected link, under a context that never ends, and waits for the
//     handler; the drain's watch reads that session live at the client's late report of the
//     disconnect, and waits for nats.go's lock at its report of the reconnect, so the drain goes
//     on. The row keeps the reconnect callback at its start, ahead of the bus's handler
//     (SetReconnectHandler), until a write holds nats.go's lock; the bus's handler then waits for it
//     at the connection's payload limit (bus.Client.noteConnection, nats.Conn.MaxPayload), which it
//     reads before it reports the reconnect, so the client's lock is free and a call that takes it
//     (bus.Client.Connection) answers meanwhile. A call of the client's then takes the client's
//     lock and keeps it while it waits for nats.go's, as it reads the connection's status
//     (bus.Client.ResendRefusedCore). Once
//     the handler returns, the stop's wait for its drain reads the connection within callNATS, where
//     the read waits for the client's lock, and the stop returns once the row moves the call clock
//     past that read's wait and then, once the unsubscribe waits for nats.go's lock
//     (passCallWaitOnceParked), the unsubscribe's, while the write still holds nats.go's lock.
//     The row reads the goroutines it watches by their own ids (goroutineTrace, parkedCall), so no
//     other test's goroutine reads as one of them.
//
// The negative control is the stop as it was (DrainSubscription, the hand-backs and Unsubscribe
// inside the once with no bound): no StopDelivering answers within the attempt or while the write is
// held. So is a hand-back that skips the stop's rule (handBack), the given-up handler's in the second
// and third subtests; a stop that withholds only when its drain did not answer, in the fourth; an
// answer begun before the stop with no bound, in the fifth to seventh; a hand-back published inline,
// in the ninth; a wait for the drain that reads nothing of the connection, in the tenth; a drain
// wait whose read of the connection is the client's flag (bus.Client.Connected), which waits on no
// lock, in the tenth and the eighth; a stop that sets stopping only after its give-up is armed, in
// the eleventh, whose woken handler publishes the hand-back the stop withholds; and in the twelfth
// a drain wait that takes the channel of the client's next connection event outside callNATS
// (bus.Client.ConnectionChanged), where the stop's own goroutine waits for the client's lock, which
// ResendRefusedCore holds until the write is let go, and the row fails by name with that
// goroutine's trace. The reconnect count read with the
// client's lock held is internal/bus's row, TestACountedConnectionEventReadsTheReconnectCountWithTheClientsLockFree:
// the bus's handler waits for nats.go's lock at the connection's payload limit first, so no row
// here reaches that read while a write holds the lock. A callNATS that waits on the real clock
// (time.NewTimer) arms no wait on the fake, and fails each subtest that waits for one
// (passCallWait) by name; one that waits for its call's answer once its wait has fired never
// returns while the lock is held, and fails each subtest whose stop meets the lock by name
// (requireAnswered).
func TestAnIntakesStopDoesNotWaitOutAHeldHandshake(t *testing.T) {
	t.Parallel()
	t.Run("a drain NATS has not taken", func(t *testing.T) {
		fakeCallClock(t)
		row := startStopRow(t, intakeKeyWithoutWindow, func(*intakeDelivery, intakeMessage) {}, false)
		row.hold.HoldReconnectUntilEnded(t, row.conn)
		first, second := row.stopPassingWaits(context.Background()), row.stopPassingWaits(context.Background())
		passCallWait(t, row.callClock, callWait(t), "the stop's drain")
		requireAnswered(t, "StopDelivering", row.hold.AnswersWithinAttempt(t, row.conn, "StopDelivering", first, second))
		row.reconnect(t)
		waitFor(t, func() bool { return !row.sub.IsValid() && row.subscribers(t) == 0 }, func() string {
			return fmt.Sprintf("after the reconnect the stopped subscription is still valid = %t and the server reports %d subscriber(s) on its deliver subject, want neither: the stop left it subscribed",
				row.sub.IsValid(), row.subscribers(t))
		})
	})

	t.Run("a given-up handler during a held handshake", func(t *testing.T) {
		fakeCallClock(t)
		row := startGivenUpRow(t)
		naks := watchHandBacks(t, row.uri)
		delivery := row.delivery()
		row.hold.HoldReconnectUntilEnded(t, row.conn)
		first, second := row.stopPassingWaits(cancelled()), row.stopPassingWaits(cancelled())
		passCallWait(t, row.callClock, callWait(t), "the stop's drain")
		requireAnswered(t, "StopDelivering", row.hold.AnswersWithinAttempt(t, row.conn, "StopDelivering", first, second))
		row.reconnect(t)
		row.requireNoHandBack(t, delivery, naks)
	})

	t.Run("a stop between reconnect attempts", func(t *testing.T) {
		row := startGivenUpRow(t)
		naks := watchHandBacks(t, row.uri)
		delivery := row.delivery()
		row.hold.HoldReconnectUntilEnded(t, row.conn)
		// The row ends the held attempt: Cut drops its connection and ends each attempt at once until
		// Restore, and nats.go waits between attempts with its lock free.
		row.hold.Cut()
		testnats.AwaitLockFree(t, row.conn)
		between := row.hold.Attempts()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		first, second := row.stopUnder(ctx), row.stopUnder(ctx)
		waitFor(t, func() bool { return !row.sub.IsValid() }, func() string {
			return "control: the stops' drain did not end the subscription on the down link between attempts"
		})
		// The link comes back and the hold holds the next attempt; the handler is given up, and
		// hands its message back, once that attempt is held (AwaitAttempt).
		row.hold.Restore()
		row.hold.AwaitAttempt(t, row.conn, between)
		cancel()
		requireAnswered(t, "StopDelivering", row.hold.AnswersWithinAttempt(t, row.conn, "StopDelivering", first, second))
		row.reconnect(t)
		row.requireNoHandBack(t, delivery, naks)
	})

	t.Run("a drain on a link that is down", func(t *testing.T) {
		row := startGivenUpRow(t)
		naks := watchHandBacks(t, row.uri)
		delivery := row.delivery()
		row.hold.HoldReconnectUntilEnded(t, row.conn)
		// The row cuts the held attempt's link: the link is down and nats.go's lock is free between
		// attempts, so the drain answers at once: DrainSubscription reads the link down and
		// unsubscribes on the client alone.
		row.hold.Cut()
		testnats.AwaitLockFree(t, row.conn)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stopped := row.stopUnder(ctx)
		waitFor(t, func() bool { return !row.sub.IsValid() }, func() string {
			return "control: the stop's drain did not end the subscription on the down link between attempts"
		})
		row.reconnect(t)
		// The link is back: the handler is given up only now, and the stop hands back what it held.
		cancel()
		requireAnswered(t, "StopDelivering", testnats.Answers(t, "StopDelivering", stopped))
		row.requireNoHandBack(t, delivery, naks)
	})

	for _, answer := range []struct {
		name string
		make func(*intakeDelivery, intakeMessage)
	}{
		{"an acknowledgement begun before the stop", func(d *intakeDelivery, m intakeMessage) { d.acknowledge(m.msg) }},
		{"a head-write hand-back begun before the stop", func(d *intakeDelivery, m intakeMessage) { d.handBackOwn(m.msg, headWriteRedeliverAfter) }},
		{"a job acknowledgement begun before the stop", func(d *intakeDelivery, m intakeMessage) {
			(&JobIntake{ctx: context.Background()}).deliver(d, m)
		}},
	} {
		t.Run(answer.name, func(t *testing.T) {
			entered := make(chan struct{}, 2)
			answering := make(chan struct{}, 2)
			proceed := make(chan struct{})
			var proceeding sync.Once
			goOn := func() { proceeding.Do(func() { close(proceed) }) }
			t.Cleanup(goOn)
			// The handler makes its answer to NATS once the row lets it, as Intake.deliver and
			// JobIntake.deliver do when their handling is done.
			fakeCallClock(t)
			row := startStopRow(t, intakeKeyWithoutWindow, func(d *intakeDelivery, m intakeMessage) {
				entered <- struct{}{}
				<-proceed
				answering <- struct{}{}
				answer.make(d, m)
			}, true)
			row.publishPullRequestSeven(t)
			testwait.Receive(t, "the first message to reach its handler (control)", entered)
			row.hold.HoldReconnectUntilEnded(t, row.conn)
			goOn()
			testwait.Receive(t, "the handler to begin its answer (control)", answering)
			first, second := row.stopPassingWaits(cancelled()), row.stopPassingWaits(cancelled())
			passCallWait(t, row.callClock, callWait(t), "the handler's answer or the stop's drain")
			requireAnswered(t, "StopDelivering", row.hold.AnswersWithinAttempt(t, row.conn, "StopDelivering", first, second))
		})
	}

	t.Run("an unsubscribe while a write holds the lock", func(t *testing.T) {
		fakeCallClock(t)
		// The drain's deadline (drainWait) is an hour on the durable's clock, further than the row
		// moves it (passDrainReadWait), so only the stop's context, or a read of the connection NATS
		// does not answer, ends the drain's wait.
		tuningFor(t).drainWait.Store(int64(time.Hour))
		row, release := startBufferedDrainRow(t)
		defer release()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stopped, stopping := row.startTracedStop(t, ctx)
		awaitDrainWait(t, row)
		row.hold.HoldWriteLock(t, row.conn)
		cancel()
		row.passDrainReadWait(t, stopping)
		passCallWaitOnceParked(t, row.callClock, stopping, "the unsubscribe that ends the drain wait", drainUnsubscribe...)
		answersWhileWriteHeld(t, row.conn, "StopDelivering", returned(stopped))
	})

	t.Run("a hand-back while a write holds the lock", func(t *testing.T) {
		fakeCallClock(t)
		row := startGivenUpRow(t)
		var holding sync.Once
		// The hook runs on the stop's goroutine, where no method of t that ends the test may run:
		// it takes the write lock with no t (TakeWriteLock) and hands the take's error to the
		// subtest's goroutine, which fails the row on it. The release is a cleanup from the hook
		// itself, so a write the hook takes is let go at the subtest's end.
		taken := make(chan error, 1)
		hook := func() {
			holding.Do(func() {
				release, err := row.hold.TakeWriteLock(row.conn)
				if err == nil {
					t.Cleanup(release)
				}
				taken <- err
			})
		}
		row.delivery().beforeHandBackPublish.Store(&hook)
		// The stop gives the handler up at its start, and the handler hands its message back.
		stopped := row.stopPassingWaits(cancelled())
		if err := testwait.Receive(t, "a hand-back to reach its publish (control)", taken); err != nil {
			t.Fatalf("the hook could not hold the write before the hand-back's publish: %v", err)
		}
		passCallWait(t, row.callClock, callWait(t), "the hand-back's publish")
		answersWhileWriteHeld(t, row.conn, "StopDelivering", stopped)
	})

	t.Run("a drain the lock holds", func(t *testing.T) {
		fakeCallClock(t)
		// The drain's wait reads the connection drainCheckEvery on the durable's clock (awaitDrain),
		// each read waiting for NATS on the row's call clock, and its deadline (drainWait), an hour on,
		// is further on the durable's clock than the row moves it (passDrainReadWait), so nothing but
		// the drain's end, a read of the connection or the stop's context ends that wait.
		tuningFor(t).drainWait.Store(int64(time.Hour))
		row, release := startBufferedDrainRow(t)
		defer release()
		stopped, stopping := row.startTracedStop(t, context.Background())
		awaitDrainWait(t, row)
		delivery := row.delivery()
		delivery.mu.Lock()
		taken := delivery.handBackAllowed
		delivery.mu.Unlock()
		if !taken {
			t.Fatal("control: the stop's drain was not taken on a moving link")
		}
		row.hold.HoldWriteLock(t, row.conn)
		// The second StopDelivering begins while the first still waits for its drain, which only the
		// row's moves below let go on, and waits for the first on the stop's once.
		second := row.stopUnder(context.Background())
		row.passDrainReadWait(t, stopping)
		passCallWaitOnceParked(t, row.callClock, stopping, "the unsubscribe that ends the drain wait", drainUnsubscribe...)
		answersWhileWriteHeld(t, row.conn, "StopDelivering", returned(stopped), second)
	})

	t.Run("a given-up handler woken as the give-up is armed", func(t *testing.T) {
		fakeCallClock(t)
		row := startGivenUpRow(t)
		naks := watchHandBacks(t, row.uri)
		delivery := row.delivery()
		// The stop waits in its hook until the subtest has seen the woken handler decide. Every
		// wait and every failure is on the subtest's goroutine, not the stop's: a failure the hook
		// reported could land after the subtest had ended. ended, closed by a cleanup that runs
		// before the row's own, lets a stop still held there go on when the subtest ends early.
		reached := make(chan struct{})
		proceed := make(chan struct{})
		ended := make(chan struct{})
		t.Cleanup(func() { close(ended) })
		var arming sync.Once
		armed := func() {
			arming.Do(func() { close(reached) })
			select {
			case <-proceed:
			case <-ended:
			}
		}
		tuning := tuningFor(t)
		tuning.stopArmed.Store(&armed)
		row.hold.HoldReconnectUntilEnded(t, row.conn)
		stopped := row.stopPassingWaits(cancelled())
		testwait.Receive(t, "the stop to arm its give-up (control)", reached)
		testwait.Receive(t, "the given-up handler to decide its hand-back once the give-up ran (control)", row.decided)
		close(proceed)
		passCallWait(t, row.callClock, callWait(t), "the stop's drain")
		requireAnswered(t, "StopDelivering", row.hold.AnswersWithinAttempt(t, row.conn, "StopDelivering", stopped))
		tuning.stopArmed.Store(nil)
		row.reconnect(t)
		row.requireNoHandBack(t, delivery, naks)
	})

	t.Run("a drain wait the reconnect callback holds", func(t *testing.T) {
		fakeCallClock(t)
		// The client's reconnect callback (the bus's ReconnectedCB) reads the connection's payload
		// limit (bus.Client.noteConnection, nats.Conn.MaxPayload) and then the server's URL
		// (nats.Conn.ConnectedUrl), each under nats.go's lock, and then reports the reconnect, and
		// it writes its line (envoy nats reconnected) on a goroutine of the line writer's own,
		// after it returns.
		// The row holds the callback at its start, ahead of the bus's handler, until it lets it go
		// on (SetReconnectHandler).
		reconnecting := make(chan uint64, 1)
		goOnReconnecting := make(chan struct{})
		var parking, goingOn sync.Once
		letReconnectGoOn := func() { goingOn.Do(func() { close(goOnReconnecting) }) }
		// The first message's handler runs until the row lets it return, so the stop waits for it
		// once it has drained; the second stays in the subscription's callback while it is keyed, so
		// the drain cannot end.
		handling := make(chan struct{}, 1)
		keyed := make(chan struct{}, 1)
		finish, keyHeld := make(chan struct{}), make(chan struct{})
		var finishing, keying sync.Once
		finishHandler := func() { finishing.Do(func() { close(finish) }) }
		releaseKey := func() { keying.Do(func() { close(keyHeld) }) }
		t.Cleanup(releaseKey)
		t.Cleanup(finishHandler)
		var keyings atomic.Int64
		row := startStopRow(t, func(msg *natsgo.Msg) (string, *contracts.Envelope, bool) {
			if keyings.Add(1) == 2 {
				keyed <- struct{}{}
				<-keyHeld
			}
			return intakeKeyWithoutWindow(msg)
		}, func(*intakeDelivery, intakeMessage) {
			select {
			case handling <- struct{}{}:
			default:
			}
			<-finish
		}, true)
		// Registered after the client's close, so it runs before it: the callback the row keeps
		// holds nats.go's callback goroutine, which runs the close's own callback after it.
		t.Cleanup(letReconnectGoOn)
		// nats.go runs a connection's callbacks one at a time, in order, on one goroutine. The row
		// holds the disconnect's, the bus's (bus.Client.onDisconnect), so the reconnect's waits
		// behind it, and the client reports no connection event until the row lets it go on. The
		// cleanup that lets it go runs before the client's close too, whose own callback, which the
		// close waits for, runs after the disconnect's. The row holds the reconnect's at its start the
		// same way, ahead of the bus's handler.
		disconnected := make(chan struct{}, 1)
		goOnDisconnected := make(chan struct{})
		var holding, reporting sync.Once
		letDisconnectGoOn := func() { reporting.Do(func() { close(goOnDisconnected) }) }
		t.Cleanup(letDisconnectGoOn)
		busDisconnected := row.conn.DisconnectErrHandler()
		row.conn.SetDisconnectErrHandler(func(nc *natsgo.Conn, err error) {
			holding.Do(func() {
				disconnected <- struct{}{}
				<-goOnDisconnected
			})
			if busDisconnected != nil {
				busDisconnected(nc, err)
			}
		})
		busReconnected := row.conn.ReconnectHandler()
		row.conn.SetReconnectHandler(func(nc *natsgo.Conn) {
			parking.Do(func() {
				reconnecting <- goroutinetest.ID()
				<-goOnReconnecting
			})
			if busReconnected != nil {
				busReconnected(nc)
			}
		})
		row.publishPullRequestSeven(t)
		testwait.Receive(t, "the first message to reach its handler (control)", handling)
		testwait.Receive(t, "the second message to stay in the subscription's callback (control)", keyed)
		// The link drops and takes connections again at once, and the client reconnects in place
		// (startStopRow) while the row holds its disconnect's callback.
		before := row.conn.Stats().Reconnects
		row.hold.Cut()
		row.hold.Restore()
		testwait.Receive(t, "nats.go to call the client's disconnect callback (control)", disconnected)
		// nats.go v1.55.0 counts a redial in Stats().Reconnects once its TCP connect succeeds, before
		// the handshake (doReconnect, nats.go:3578), and dials again when that handshake fails: a redial
		// that reaches the hold between Cut and Restore, which takes a connection and closes it, counts
		// too. So the count can pass one for the one reconnect in place the row waits for. The row holds
		// nats.go's one callback goroutine here, so no reconnect callback can report the reconnect
		// either: a count past the one before the cut, on a connection connected again, is that fact.
		waitFor(t, func() bool { return row.conn.Stats().Reconnects > before && row.conn.IsConnected() }, func() string {
			return fmt.Sprintf("control: the client's connection did not reconnect in place: reconnects %d, from %d before the cut; the connection reads %s",
				row.conn.Stats().Reconnects, before, row.conn.Status())
		})
		// The stop drains on the reconnected session, before the client has reported the disconnect
		// or the reconnect, and waits for the handler. The drain's watch, which gives a drain up once
		// its session has ended (bus.Client.DrainSubscription), reads that session still live at the
		// disconnect's report, and waits for nats.go's lock at the reconnect's, which comes once a
		// write holds that lock, so the drain goes on.
		stopped, stopping := row.startTracedStop(t, context.Background())
		delivery := row.delivery()
		waitFor(t, func() bool {
			delivery.mu.Lock()
			defer delivery.mu.Unlock()
			return delivery.handBackAllowed
		}, func() string { return "control: the stop's drain was not taken on a moving link" })
		// The disconnect's callback goes on, and then the reconnect's, which the row keeps at its
		// start until a write holds nats.go's lock.
		letDisconnectGoOn()
		callback := testwait.Receive(t, "the client's reconnect callback to start (control)", reconnecting)
		// The client's ResendRefusedCore, which the row starts once its Connection has answered,
		// holds the client's lock until nats.go lets it read the connection's status. Registered
		// before the write's hold, this runs after the write's release and before the client's
		// close, and waits for ResendRefusedCore to return.
		var resent chan error
		t.Cleanup(func() {
			if resent == nil {
				return
			}
			if err := testwait.Receive(t, "the client's ResendRefusedCore to return once the write was let go", resent); err != nil {
				t.Errorf("the client's ResendRefusedCore: %v", err)
			}
		})
		row.hold.HoldWriteLock(t, row.conn)
		letReconnectGoOn()
		testwait.Until(t, "the reconnect callback to wait for nats.go's lock in the bus's handler at the connection's payload limit, which it reads before it reports the reconnect (bus.Client.noteConnection, nats.Conn.MaxPayload, control)", func() (string, bool) {
			trace := goroutineTrace(callback)
			return trace, parkedOnALock(trace) && strings.Contains(trace, ".(*Conn).MaxPayload(") && strings.Contains(trace, "envoy/internal/bus.(*Client).noteConnection(")
		})
		// The callback waits for nats.go's lock with the client's lock free: it waits at the
		// connection's payload limit, which it reads before it reports the reconnect, so a call that
		// takes the client's lock answers while the callback waits for nats.go's.
		testwait.Returns(t, "the client's Connection to answer while its reconnect callback waits for nats.go's lock (bus.Client.Connection): a callback that waits for nats.go's lock with the client's lock held keeps every call that takes the client's lock waiting until the write is let go", func() {
			row.client.Connection()
		})
		if !row.sub.IsValid() {
			t.Fatal("control: the stop's drain ended before its wait for it began: the drain's watch gave it up at the client's reports of the disconnect and the reconnect")
		}
		// A call of the client's takes the client's lock now, and keeps it while it waits for
		// nats.go's, which the write holds: ResendRefusedCore reads the connection's status with the
		// client's lock held. It starts only now, since the client's Connection above takes that lock.
		resent = make(chan error, 1)
		resendIDs := make(chan uint64, 1)
		go func() {
			resendIDs <- goroutinetest.ID()
			resent <- row.client.ResendRefusedCore()
		}()
		resending := testwait.Receive(t, "the client's ResendRefusedCore to start (control)", resendIDs)
		testwait.Until(t, "the client's ResendRefusedCore to wait for nats.go's lock with the client's lock held, as it reads the connection's status (bus.Client.ResendRefusedCore, nats.Conn.Status, control)", func() (string, bool) {
			trace := goroutineTrace(resending)
			return trace, parkedOnALock(trace) && strings.Contains(trace, ".(*Conn).Status(") && strings.Contains(trace, "envoy/internal/bus.(*Client).ResendRefusedCore(")
		})
		// The handler returns, so the stop goes on to its wait for its drain, whose first read of the
		// connection waits for the client's lock, which ResendRefusedCore holds, inside callNATS,
		// which arms its wait on the call clock. A read that took the client's lock outside callNATS
		// (bus.Client.ConnectionChanged) would park the stop's own goroutine on it, with no bound,
		// until the write is let go.
		finishHandler()
		readAt := row.callClock.Now().Add(callWait(t))
		testwait.Until(t, "the stop's wait for its drain to read the connection within callNATS, its wait armed on the clock of the intake's calls", func() (string, bool) {
			if slices.ContainsFunc(row.callClock.Armed(), readAt.Equal) {
				return "armed", true
			}
			trace := goroutineTrace(stopping)
			if trace == "" {
				t.Fatal("control: the stop returned before its wait for its drain read the connection")
			}
			if parkedOnALock(trace) && strings.Contains(trace, "envoy/internal/bus.(*Client).") {
				t.Fatalf("the stop's wait for its drain waits outside callNATS for the client's lock, which the client's ResendRefusedCore holds while it waits for nats.go's: the stop has no bound and waits until the write is let go. The stop's goroutine:\n%s", trace)
			}
			return trace, false
		})
		passCallWait(t, row.callClock, callWait(t), "the drain wait's read of the connection")
		passCallWaitOnceParked(t, row.callClock, stopping, "the unsubscribe that ends the drain wait", drainUnsubscribe...)
		testwait.Returns(t, "the stop to return once the call clock passed its drain wait's read and unsubscribe", func() { <-stopped })
		testnats.RequireLockHeld(t, row.conn)
	})
}

// A hand-back outside any stop is sent and reaches the server, even while a write holds nats.go's
// lock past the intake's callWait. The handler waits until the write is held, then calls handBack.
// The connected read that follows the hand-back rule runs only during a stop (mayHandBack), so it
// never blocks the hand-back here, and the publish is left running: the row moves the clock of the
// intake's calls, a fake of its own (fakeCallClock), past the publish's wait once it is armed
// (callNATS, passCallWait). Once the lock is released
// the hand-back reaches the server. The negative control is a mayHandBack that makes the connected
// read outside any stop.
func TestAHandBackOutsideAStopReachesTheServerWhileAWriteHoldsTheLock(t *testing.T) {
	t.Parallel()
	handlerReady := make(chan struct{}, 1)
	fakeCallClock(t)
	writeHeld := make(chan struct{})
	row := startStopRow(t, intakeKeyWithoutWindow, func(delivery *intakeDelivery, message intakeMessage) {
		select {
		case handlerReady <- struct{}{}:
		default:
		}
		<-writeHeld
		delivery.handBack(message.msg)
	}, true)
	nakCount := watchHandBacks(t, row.uri)
	publishPullRequestEnvelope(t, row.client, "acme", "widgets", 7, map[string]string{
		"kind": "pr", "action": "opened", "repo": "acme/widgets", "number": "7", "author": "octocat",
	})
	testwait.Receive(t, "the handler to reach its wait (control)", handlerReady)
	releaseWrite := row.hold.HoldWriteLock(t, row.conn)
	close(writeHeld)
	delivery := row.delivery()
	waitFor(t, func() bool { return delivery.handedBack() }, func() string {
		return "the hand-back was withheld while a write held nats.go's lock: a connected read outside any stop blocked it"
	})
	passCallWait(t, row.callClock, callWait(t), "the hand-back's publish")
	testnats.RequireLockHeld(t, row.conn)
	releaseWrite()
	testwait.Receive(t, "the hand-back to land once the lock was let go", delivery.handBacksLanded())
	if err := row.conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the intake's client: %v", err)
	}
	if n := nakCount(); n == 0 {
		t.Fatal("the hand-back outside any stop did not reach the server after the lock was released: a connected read outside any stop withheld it")
	}
}

// A hand-back outside any stop on a reconnecting link logs at INFO, not ERROR. The bus sets
// ReconnectBufSize -1 (internal/bus/connect.go, options), which disables the reconnect buffer:
// nats.go returns ErrReconnectBufExceeded at once for every publish during a reconnect. The
// message stays outstanding for its ack wait. The negative control is a callNATS without the INFO
// case for ErrReconnectBufExceeded.
func TestAHandBackOnAReconnectingLinkLogsAtInfo(t *testing.T) {
	t.Parallel()
	logs := captureIntakeLogs(t)
	handlerReady := make(chan struct{}, 1)
	linkCut := make(chan struct{})
	row := startStopRow(t, intakeKeyWithoutWindow, func(delivery *intakeDelivery, message intakeMessage) {
		select {
		case handlerReady <- struct{}{}:
		default:
		}
		<-linkCut
		delivery.handBack(message.msg)
	}, true)
	publishPullRequestEnvelope(t, row.client, "acme", "widgets", 7, map[string]string{
		"kind": "pr", "action": "opened", "repo": "acme/widgets", "number": "7", "author": "octocat",
	})
	testwait.Receive(t, "the handler to reach its wait (control)", handlerReady)
	row.hold.Cut()
	testwait.Until(t, "the connection to read RECONNECTING once its link is cut (control)", func() (natsgo.Status, bool) {
		status := row.conn.Status()
		return status, status == natsgo.RECONNECTING
	})
	close(linkCut)
	delivery := row.delivery()
	// handBacksLanded answers an already closed channel until the hand-back is admitted and counted,
	// so the row first waits for the handler's hand-back to be published (handedBack), and only then
	// for that publish to return.
	waitFor(t, func() bool { return delivery.handedBack() }, func() string {
		return "the handler's hand-back on the reconnecting link was never published"
	})
	testwait.Receive(t, "the hand-back to land on the reconnecting link", delivery.handBacksLanded())
	// The error is logged on callNATS's call goroutine, after the deferred that closes published
	// runs. Wait for the INFO record itself, through the shared wait.
	waitFor(t, func() bool {
		for _, record := range logs() {
			msg, _ := record["msg"].(string)
			if strings.Contains(msg, "hand a message back for redelivery") {
				return true
			}
		}
		return false
	}, func() string {
		return fmt.Sprintf("no log record for the hand-back on a reconnecting link; logged: %v", loggedMessages(logs()))
	})
	for _, record := range logs() {
		msg, _ := record["msg"].(string)
		if !strings.Contains(msg, "hand a message back for redelivery") {
			continue
		}
		level, _ := record["level"].(string)
		if level == "ERROR" {
			t.Fatalf("the hand-back on a reconnecting link logged at ERROR: %v; want INFO for ErrReconnectBufExceeded", record)
		}
		if level != "INFO" {
			t.Fatalf("the hand-back on a reconnecting link logged at %s: %v; want INFO", level, record)
		}
	}
}

// A hand-back's publish count returns to zero even when every callNATS outlives its wait. A
// callNATS that runs its call inside bus.Bounded skips the call when its context has already
// ended; the decrement inside the call never runs, handBacksLanded never closes, and the
// finalizer waits forever. With the intake's callWait set to 0, callNATS's timer is ready at once, so
// a call may outlive its wait (select picks between the timer and a fast answer), and the row checks
// that handBacksLanded closes either way. The wait runs on a fake call clock of the row's
// (intakeTuning.callClock), which nothing moves: a wait of 0 fires as it is armed there, as on the
// real clock, and no real timer is left in the row. The negative control is such a callNATS
// (bus.Bounded with a context.WithTimeout of the intake's callWait).
func TestACallNATSThatOutlivesItsWaitStillCompletesItsBookkeeping(t *testing.T) {
	t.Parallel()
	var first sync.Once
	tuningFor(t).callClock = fakeIntakeClock()
	row := startStopRow(t, intakeKeyWithoutWindow, func(delivery *intakeDelivery, message intakeMessage) {
		// Only the first delivery is handed back: a hand-back with no delay is redelivered at once,
		// and handing each redelivery back would loop until teardown.
		first.Do(func() { delivery.handBack(message.msg) })
	}, true)
	// Registered after startStopRow, so the wait is restored before the row's teardown runs.
	tuning := tuningFor(t)
	saved := tuning.callWait.Swap(0)
	t.Cleanup(func() { tuning.callWait.Store(saved) })
	publishPullRequestEnvelope(t, row.client, "acme", "widgets", 7, map[string]string{
		"kind": "pr", "action": "opened", "repo": "acme/widgets", "number": "7", "author": "octocat",
	})
	delivery := row.delivery()
	waitFor(t, func() bool { return delivery.handedBack() }, func() string {
		return "the hand-back was never published"
	})
	testwait.Receive(t, "handBacksLanded to close: a lost publish count means callNATS skipped the call", delivery.handBacksLanded())
}

// startBufferedDrainRow starts a row whose subscription's callback holds the first message of a
// pull request while keying it, so the second stays in the subscription's buffer and a drain cannot
// end. release lets the callback go.
func startBufferedDrainRow(t *testing.T) (*stopRow, func()) {
	t.Helper()
	keyed := make(chan struct{}, 2)
	hold := make(chan struct{})
	var released sync.Once
	release := func() { released.Do(func() { close(hold) }) }
	t.Cleanup(release)
	row := startStopRow(t, func(msg *natsgo.Msg) (string, *contracts.Envelope, bool) {
		select {
		case keyed <- struct{}{}:
		default:
		}
		<-hold
		return intakeKeyWithoutWindow(msg)
	}, func(*intakeDelivery, intakeMessage) {}, true)
	row.publishPullRequestSeven(t)
	testwait.Receive(t, "the first message to reach the subscription's callback (control)", keyed)
	return row, release
}

// awaitDrainWait waits until the row's stop has dealt with the messages it held, so it is past its
// hand-backs, waiting for its drain to end.
func awaitDrainWait(t *testing.T, row *stopRow) {
	t.Helper()
	waitFor(t, func() bool { return stopReleased(row.delivery()) }, func() string {
		return "control: the stop never reached its wait for the drain to end"
	})
}

// queuedBehindKeys is how many messages of delivery wait behind their key's handler.
func queuedBehindKeys(delivery *intakeDelivery) int {
	delivery.keys.mu.Lock()
	defer delivery.keys.mu.Unlock()
	queued := 0
	for _, items := range delivery.keys.queued {
		queued += len(items)
	}
	return queued
}

// keysIdle reports whether delivery's keyed runner holds no key, read under the runner's lock
// (keyedRunner.queued): a key keeps its entry while its goroutine has a message in its handler or
// one waiting behind it, so no key is no handler of delivery running and none waiting.
func keysIdle(delivery *intakeDelivery) bool {
	delivery.keys.mu.Lock()
	defer delivery.keys.mu.Unlock()
	return len(delivery.keys.queued) == 0
}

// stopReleased reports whether delivery's stop has dealt with the messages it held, so it is past
// its hand-backs, waiting for its drain to end.
func stopReleased(delivery *intakeDelivery) bool {
	delivery.mu.Lock()
	defer delivery.mu.Unlock()
	return delivery.released
}

// goroutineTrace is the trace of the goroutine whose id goroutinetest.ID gave, from one dump of
// every goroutine (goroutinetest.Traces), or "" once that goroutine has returned. A row reads the
// goroutines it watches by their ids, which the runtime gives no other goroutine, so another
// test's goroutines, parked wherever they are, never read as the row's.
func goroutineTrace(id uint64) string {
	header := fmt.Sprintf("goroutine %d ", id)
	for _, trace := range goroutinetest.Traces() {
		if strings.HasPrefix(trace, header) {
			return trace
		}
	}
	return ""
}

// parkedOnALock reports whether trace, a goroutine's (goroutineTrace), is parked waiting for a
// sync.Mutex or a sync.RWMutex, by the state its header names.
func parkedOnALock(trace string) bool {
	header, _, _ := strings.Cut(trace, "\n")
	return strings.Contains(header, "[sync.Mutex.Lock") || strings.Contains(header, "[sync.RWMutex.")
}

// drainRead, drainUnsubscribe, handBackPublish and mayHandBackRead name, in the trace of the
// goroutine callNATS runs each on (parkedCall), the calls a stop makes to NATS: the drain wait's
// read of the connection (awaitDrain, natsConnected, nats.Conn.IsConnected), the unsubscribe that
// ends a drain the wait gave up (awaitDrain, nats.Subscription.Unsubscribe), a hand-back's publish
// (publishHandBack) and the connected read before a hand-back during a stop (mayHandBack,
// natsConnected, nats.Conn.IsConnected).
var (
	drainRead        = []string{"(*intakeDelivery).awaitDrain.", "(*intakeDelivery).natsConnected(", ".(*Conn).IsConnected("}
	drainUnsubscribe = []string{"(*intakeDelivery).awaitDrain.", ".(*Subscription).Unsubscribe("}
	handBackPublish  = []string{"(*intakeDelivery).publishHandBack."}
	mayHandBackRead  = []string{"(*intakeDelivery).mayHandBack.", "(*intakeDelivery).natsConnected(", ".(*Conn).IsConnected("}
)

// parkedCall reads one dump of every goroutine (goroutinetest.Traces) for the call to NATS that
// goroutine caller made through callNATS and whose trace holds each of frames, and reports whether
// that call is parked on a lock (parkedOnALock), with its trace. callNATS runs each call on a
// goroutine it starts, whose trace ends with the line that names callNATS as its creator and caller
// as the goroutine it was created in ("created by ...callNATS[...] in goroutine <id>"): the call is
// found by that id, matched whole, so no other test's call, parked wherever it is, reads as the
// row's, and by its frames, so no other call of caller's does either, a call callNATS gave up among
// them, whose goroutine stays parked until the lock is let go. With no such call parked, the
// reading is caller's own trace and that of each call it made that still runs.
func parkedCall(caller uint64, frames ...string) (string, bool) {
	header := fmt.Sprintf("goroutine %d ", caller)
	createdBy := fmt.Sprintf("\ncreated by github.com/sjawhar/envoy/internal/dispatch/delivery.callNATS[...] in goroutine %d\n", caller)
	var reading []string
	for _, trace := range goroutinetest.Traces() {
		switch {
		case strings.HasPrefix(trace, header):
			reading = append(reading, trace)
		case strings.Contains(trace, createdBy):
			named := !slices.ContainsFunc(frames, func(frame string) bool { return !strings.Contains(trace, frame) })
			if named && parkedOnALock(trace) {
				return trace, true
			}
			reading = append(reading, trace)
		}
	}
	if len(reading) == 0 {
		return fmt.Sprintf("goroutine %d has returned, and no call to NATS it made still runs", caller), false
	}
	return strings.Join(reading, "\n\n"), false
}

// passCallWaitOnceParked moves c, the clock of the intake's calls (fakeCallClock), past the wait of
// the call to NATS that goroutine caller made, the one whose trace holds each of frames, only once
// that call is parked on a lock (parkedCall) and has armed its wait there (passCallWait): the call
// then goes on without NATS's answer. A call that waits on no lock, such as a read of the client's
// flag (bus.Client.Connected), or that answers at once, is never found parked, and the wait gives up
// naming what, the call, with the traces parkedCall read.
func passCallWaitOnceParked(t *testing.T, c *clocktest.Fake, caller uint64, what string, frames ...string) {
	t.Helper()
	testwait.Until(t, what+" to wait for a lock on the goroutine callNATS started for it", func() (string, bool) {
		return parkedCall(caller, frames...)
	})
	passCallWait(t, c, callWait(t), what)
}

// passDrainReadWait moves the row's call clock past the wait of the read of the connection that the
// stop on goroutine stopping (startTracedStop) makes in its wait for its drain, once that read waits
// for nats.go's lock (passCallWaitOnceParked). The read made before a write took the lock may have
// answered, and the drain's wait then waits for its next read on the durable's clock: the row moves
// that clock at most once, to the earliest moment armed there within callWait (passNextWait), that
// next read, drainCheckEvery on. The read that follows runs with the write already held, so one move
// reaches it, and no move can ever step the durable's clock on to drainWait.
func (r *stopRow) passDrainReadWait(t *testing.T, stopping uint64) {
	t.Helper()
	const what = "the drain wait's read of the connection"
	start := r.clock.Now()
	advanced := false
	testwait.Until(t, what+" to wait for nats.go's lock (natsConnected, nats.Conn.IsConnected) on the goroutine callNATS started for it", func() (string, bool) {
		trace, parked := parkedCall(stopping, drainRead...)
		if !parked && !advanced {
			passNextWait(r.clock, callWait(t))
			advanced = !r.clock.Now().Equal(start)
		}
		return trace, parked
	})
	passCallWait(t, r.callClock, callWait(t), what)
}
