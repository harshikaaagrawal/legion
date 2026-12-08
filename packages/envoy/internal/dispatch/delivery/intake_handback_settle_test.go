package delivery

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// A hand-back that a subscription callback begins as the stop ends never reaches the durable a
// standby recreates.
//
// When the stop's context ends while its drain waits, the stop unsubscribes, and an unsubscribe does
// not wait for a callback that is still running. Such a callback can be handing back a message the
// client had buffered (giveBack): past the hand-back rule, and not yet published. The stop seals the
// delivery before it decides to release its hold, and a hand-back is admitted and counted in one step
// with reading the seal (intakeDelivery.seal, admitHandBack), so that hand-back is either counted,
// and the release waits for it, or never published. Counted only once its publish began, it could be
// missed: the stop released its hold, the standby recreated the durable and started the message, and
// the callback's -NAK made the standby's consumer deliver the message a second time.
//
// The row's holder takes the hold and the durable by hand, with a callback that holds the one
// message in its keying. Its stop begins, hands back what it held and waits for its drain, which the
// held callback keeps from ending. The callback is then let go: its message's key has stopped, so it
// hands the message back, and the row holds that hand-back at beforeHandBackPublish, which runs once
// the rule has let it through and before it is admitted. The standby's handler holds every message
// it fetches, so a -NAK that reached its consumer would have it delivered again. Two subtests:
//   - a callback's hand-back that lands before the stop's context ends: the row lets it go before it
//     ends the context, and the hand-back reaches the server before the standby creates the durable.
//   - a callback's hand-back held as the stop's context ends: the stop returns. If its hold is live,
//     the stop counted the hand-back: the row lets it go at once, and it reaches the server before
//     the standby creates the durable. If the hold is gone, the row lets the hand-back go only once
//     the standby has started the message, and waits until the hand-back reaches the server or the
//     holder logs it withheld (handBackSealed). A -NAK after the standby's creation fails the row,
//     naming how many times the standby's consumer delivered the message; a withheld hand-back
//     leaves the message to the standby alone.
//
// Each subtest ends once the standby has acknowledged the message, by requiring that no -NAK reached
// the server after the standby created the durable and that its consumer delivered the message once
// (requireNoHandBackAfterCreation). No step waits on a time: each waits for an event, through the
// shared wait (testwait), whose bound guards against one that never comes. The stop's calls wait
// for NATS with no bound (callWait, which the tests' tuning holds at no bound: tuningFor), so a
// loaded machine cannot have the stop withhold the hand-back, and the standby tries for the hold only
// where the row moves its hold clock (holdTries). The holder's hold runs on a fake only the row
// moves, as the other hand-back rows'
// holders' do (startHolderAndStandby): it renews nothing, so the row keeps the hold's row live on the
// database's clock as the renewals would (keepHoldRowLive), and a release that waits for a flush to
// confirm the hand-back flushes again only where the row moves that clock a tick on (moveTicks,
// finalizeHandBacks), until the hold's row is gone (holdReleased). The negative controls: the code
// before the seal, where the hand-back was counted after beforeHandBackPublish, and a stop that does
// not seal, each fail the second subtest with the standby's consumer delivering the message twice.
func TestACallbacksHandBackAsTheStopEndsLandsBeforeTheStandbyTakesOver(t *testing.T) {
	t.Parallel()
	t.Run("a callback's hand-back that lands before the stop's context ends", func(t *testing.T) {
		callbackHandBackAsTheStopEnds(t, false)
	})
	t.Run("a callback's hand-back held as the stop's context ends", func(t *testing.T) {
		callbackHandBackAsTheStopEnds(t, true)
	})
}

// callbackHandBackAsTheStopEnds is one subtest of the row above: heldPastTheStop holds the callback's
// hand-back until the stop has returned.
func callbackHandBackAsTheStopEnds(t *testing.T, heldPastTheStop bool) {
	logs := captureIntakeLogs(t)
	pool, ctx := deliveryTestPool(t)
	seedDeliverySettings(t, ctx, pool)
	natsURL := testnats.URL(t)
	client := intakeTestClient(t)
	recorded := watchDurableEvents(t, natsURL)

	const number = 100
	keying := make(chan struct{})
	var entered sync.Once
	letKeyingGo := make(chan struct{})
	releaseKeying := sync.OnceFunc(func() { close(letKeyingGo) })
	t.Cleanup(releaseKeying)
	tuning := tuningFor(t)
	wanted := deliveryConsumerConfig(tuning)
	durable := newHeldDurable(tuning, client, deliveryTestLeases(t, pool), func(*intakeTuning) natsgo.ConsumerConfig { return wanted },
		func(msg *natsgo.Msg) (string, *contracts.Envelope, bool) {
			entered.Do(func() { close(keying) })
			<-letKeyingGo
			return intakeKeyWithoutWindow(msg)
		}, func(*intakeDelivery, intakeMessage) {})
	holdClock := fakeIntakeClock()
	durable.holdClock = holdClock
	if !durable.takeHold(ctx) {
		t.Fatal("control: the holder did not take the delivery durable's hold")
	}
	keepHoldRowLive(t, pool, durable.holder)
	if _, err := durable.subscribe(wanted.DeliverSubject); err != nil {
		t.Fatalf("subscribe the holder at %s: %v", wanted.DeliverSubject, err)
	}
	if _, err := client.JS().AddConsumer(bus.Stream, &wanted); err != nil {
		t.Fatalf("create the delivery durable: %v", err)
	}
	token := intakeHoldToken{subject: wanted.DeliverSubject}
	if err := durable.hold.SetToken(ctx, token.String()); err != nil {
		t.Fatalf("record the holder's deliver subject: %v", err)
	}
	durable.recorded, durable.subject = token, wanted.DeliverSubject
	delivery := durable.delivering
	// Registered before the hand-back's release, so that release runs first: a finalizer waits for
	// the hand-back to land, and then flushes once each intakeFlushWait tick of the hold's clock,
	// which this moves until the finalizer has returned.
	t.Cleanup(func() {
		finalized := make(chan struct{})
		go func() {
			defer close(finalized)
			durable.waitFinalizers()
		}()
		moveTicks(t, holdClock, intakeFlushWait, func() bool { return closedChannel(finalized) }, func() string {
			return fmt.Sprintf("the holder's finalizer has not returned; its hold clock stands at %s, with %v armed", holdClock.Now(), holdClock.Armed())
		})
	})
	t.Cleanup(func() { durable.stop(cancelled()) })

	tries := newHoldTries()
	standby := startIntakeProcessWith(t, pool, natsURL, func(int) bool { return true }, tries.on)
	tries.standBy(t, "the standby, while the holder held the durable", 0)
	from := recorded.count()
	sequences := []uint64{publishMergedPullRequest(t, client, number)}
	testwait.Receive(t, "the holder's callback to begin keying the message (control)", keying)

	atPublish := make(chan struct{})
	var reached sync.Once
	letPublishGo := make(chan struct{})
	releasePublish := sync.OnceFunc(func() { close(letPublishGo) })
	t.Cleanup(releasePublish)
	hook := func() {
		reached.Do(func() { close(atPublish) })
		<-letPublishGo
	}
	delivery.beforeHandBackPublish.Store(&hook)
	// admitted closes once the hand-back is admitted (afterHandBackAdmitted): counted, so
	// handBacksLanded reads it. Read before then, handBacksLanded answers that no hand-back waits,
	// and a row that ended the stop's context on that answer would end it before the hand-back's
	// publish began.
	admitted := make(chan struct{})
	var admitting sync.Once
	afterAdmitted := func() { admitting.Do(func() { close(admitted) }) }
	delivery.afterHandBackAdmitted.Store(&afterAdmitted)

	// The stop's hand-backs go out only once its drain has answered, and the callback's only while
	// its connected read answers: each of the stop's calls waits for NATS with no bound, the tests'
	// tuning's callWait (tuningFor).
	stopping, endStop := context.WithCancel(context.Background())
	defer endStop()
	stopped := make(chan struct{})
	go func() {
		durable.stop(stopping)
		close(stopped)
	}()
	waitFor(t, func() bool { return stopReleased(delivery) }, func() string {
		return "control: the holder's stop never reached its wait for the drain to end"
	})
	releaseKeying()
	testwait.Receive(t, "the callback's hand-back to reach its publish (control: the rule withheld it if it never does)", atPublish)
	if !heldPastTheStop {
		releasePublish()
		testwait.Receive(t, "the callback's hand-back to be admitted once released (control: a sealed delivery withholds it)", admitted)
		testwait.Receive(t, "the callback's hand-back to land once released (control)", delivery.handBacksLanded())
	}
	endStop()
	testwait.Receive(t, "the holder's stop to return once its context ended", stopped)

	if heldPastTheStop && !holdLive(t, pool, durable.holder) {
		// The stop released its hold with the callback's hand-back still to be decided: the standby
		// takes the durable over and starts the message, and only then does the hand-back go on.
		tries.untilDelivering(t, "the standby to take over the hold the holder released")
		waitFor(t, func() bool { return standby.fetches(number) == 1 }, func() string {
			return "control: the standby did not start the message the holder left: " + consumerState(client)
		})
		releasePublish()
		recorded.waitFor(t, func() bool {
			return handBackAfterCreation(recorded.since(from)) || loggedMessage(logs(), handBackSealed)
		}, func() string {
			return fmt.Sprintf("the callback's hand-back neither reached the server nor was withheld once released: %q; logged %q", recorded.since(from), loggedMessages(logs()))
		})
		if handBackAfterCreation(recorded.since(from)) {
			// The -NAK reached the standby's consumer, whose handler holds the message, so the
			// consumer delivers it a second time; the wait names the count it read should it not.
			delivered := uint64(0)
			waitFor(t, func() bool {
				if info, err := client.JS().ConsumerInfo(bus.Stream, bus.DispatchDeliveryDurable); err == nil {
					delivered = info.Delivered.Consumer
				}
				return delivered >= 2
			}, func() string {
				return fmt.Sprintf("the stop released its hold before the callback's hand-back was decided, and the hand-back went on: the -NAK reached the server after the standby created the durable, and the standby's consumer has delivered the one message %d time(s); events %q",
					delivered, recorded.since(from))
			})
			t.Fatalf("the stop released its hold before the callback's hand-back was decided, and the hand-back went on: the -NAK reached the server after the standby created the durable, and the standby's consumer delivered the one message %d time(s); events %q",
				delivered, recorded.since(from))
		}
		standby.release()
		requireNoHandBackAfterCreation(t, recorded, from, client, sequences)
		return
	}
	releasePublish()
	// The holder releases its hold once the hand-back has landed and a flush has confirmed it: in its
	// stop, or in the finalizer the stop left, whose flushes tick on the hold's clock.
	moveTicks(t, holdClock, intakeFlushWait, func() bool { return holdReleased(t, pool) }, func() string {
		return fmt.Sprintf("the holder has not released its hold once its hand-back was let go; its hold clock stands at %s, with %v armed", holdClock.Now(), holdClock.Armed())
	})
	tries.untilDelivering(t, "the standby to take over the hold the holder released once the hand-back landed")
	waitFor(t, func() bool { return standby.fetches(number) >= 1 }, func() string {
		return fmt.Sprintf("the standby did not start the message the holder left: %s; events %q", consumerState(client), recorded.since(from))
	})
	standby.release()
	requireHandBackBeforeCreation(t, recorded, from, client, sequences)
}

// A hand-back still pending when the holder's hold is lost never reaches the durable a standby
// recreates.
//
// A stop whose hand-back is pending at its deadline returns with the hold renewing on a goroutine of
// its own until that hand-back lands (heldDurable.finalizeHandBacks). A hold whose renewals then
// fail, as when the database is out of reach, is lost intakeHoldMargin before its row lapses, and
// the standby takes the durable over once it has. The hand-back, waiting behind a write that holds
// nats.go's lock, would go out once that write ends, onto the standby's consumer; so the lost hold
// severs the connection that carries it, which ends the write and drops the hand-back
// (heldDurable.severHandBacks, bus.Client.Sever).
//
// Both subtests hold a write on the holder's link from inside its stop's hand-back
// (stopWithAHeldHandBack), move the holder's stop clock to the stop's deadline (passStop), and
// require the stop returned with the hand-back pending and the hold live. Two subtests:
//   - a hand-back pending while the hold renews (the control): the row moves the hold's clock to
//     its next renewal and reads it land (renewHoldOnItsClock), the link moves, the holder releases
//     its hold, and the hand-back reaches the server before the standby creates the durable.
//   - a hand-back pending when the hold's renewals fail: the row refuses the holder's every database
//     statement (cuttableLeases), moves the hold's clock to the loss deadline and past the wait the
//     loss watcher arms for a flush's answer there, until the sever has reset the holder's sockets
//     (loseHoldUntilSevered, with bus.AfterSeverResetForTest), and requires the holder logged the
//     sever's line. The reset is the one fact of the sever the row can read: the row holds nats.go's
//     connection lock itself (HandshakeHold.HoldWriteLock), so the close that follows the reset waits
//     for that lock and no state of the connection can be read, and the line comes before the sever
//     begins (heldDurable.severHandBacks), so a row that went on at the line could lapse the hold's
//     row, have the standby recreate the durable and let the link move before the reset, and the
//     hand-back would go out on a socket nothing had reset yet. Only once the reset has come does the
//     row lapse the hold's row on the database's clock (lapseHoldRow), so the standby takes the
//     durable over. Once the standby has created it, the row lets the link move. It then waits until
//     the hand-back's publish has returned, flushes the holder's connection unless it has closed, so
//     the server has handled whatever that connection sent, and takes a barrier of its watch
//     (durableEvents.barrier), so the watch has recorded it. No -NAK reached the server after the
//     creation; a hand-back dropped with the severed connection never reaches it, which is allowed
//     (requireNoHandBackAfterCreation). The standby acknowledges the message as soon as it is
//     delivered, so a late -NAK usually finds it acknowledged and changes no count; the order is what
//     shows it.
//
// Each ends by requiring that the standby's consumer delivered each message the holder left once.
// No step waits on a time: the stop's deadline, the hold's renewal and loss deadline, the loss
// watcher's wait and the flushes' bounds are on the holder's two fake clocks, the hold's row lapses
// by the row's own statement, and the standby tries for the hold only where the row moves its own
// fake; every wait is testwait's, which only guards against an event that never comes. The negative
// control is the finalizer before the sever, which returned at the lost hold and left the hand-back
// pending: the second subtest fails there, since no sever comes and the wait for its reset gives up.
// A sever whose line is logged well before its reset (a sleep between the two) fails the row as it
// was, which went on at the line, with a -NAK after the creation, and passes this one.
func TestAHandBackPendingWhenTheHoldIsLostNeverReachesTheStandbysDurable(t *testing.T) {
	// Not parallel: the second subtest reads the process's sever hook (bus.AfterSeverResetForTest),
	// which every Sever in the test binary calls, so the row runs in the serial phase, where no
	// other test runs to sever while it reads the hook. Its two subtests run beside each other: the
	// first severs nothing, its hold being released with its hand-back confirmed.
	for _, tc := range []struct {
		name string
		lose bool
	}{
		{name: "a hand-back pending while the hold renews"},
		{name: "a hand-back pending when the hold's renewals fail", lose: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			logs := captureIntakeLogs(t)
			row := stopWithAHeldHandBack(t)
			row.passStop(t)
			if !row.handBackPending() {
				t.Fatal("control: the stop's hand-back reached NATS while the write was held")
			}
			if !holdLive(t, row.pool, row.holder.intake.holder) {
				t.Fatal("control: the stop released its hold with its hand-back pending")
			}
			if !tc.lose {
				row.renewHoldOnItsClock(t)
				row.thaw()
				row.standbyTakesOverOnceReleased(t)
				requireHandBackBeforeCreation(t, row.recorded, row.from, row.publisher, row.sequences)
				return
			}
			// The hook marks the first sever from here on, which no other test makes (the row is
			// serial) and the first subtest does not make: the holder's.
			reset := make(chan struct{})
			var resetOnce sync.Once
			t.Cleanup(bus.AfterSeverResetForTest(func() { resetOnce.Do(func() { close(reset) }) }))
			row.holder.leases.cut.Store(true)
			loseHoldUntilSevered(t, row.holdClock, row.holder.intake,
				"the lost hold's sever to reset the sockets of the connection that carries the pending hand-back (a finalizer that returns at the loss severs nothing)",
				func() (string, bool) {
					select {
					case <-reset:
						return "a sever has reset the holder's sockets", true
					default:
						return fmt.Sprintf("no sever has reset the holder's sockets; the holder logged %q", loggedMessages(logs())), false
					}
				})
			if !loggedMessage(logs(), intakeHandBacksSevered) {
				t.Fatalf("a sever reset the holder's sockets, and the holder did not log the sever's line %q: it logged %q", intakeHandBacksSevered, loggedMessages(logs()))
			}
			lapseHoldRow(t, row.pool, row.holder.intake.holder)
			row.standby.untilDelivering(t, "the standby to take over the hold the holder lost")
			row.recorded.waitFor(t, func() bool { return slices.Contains(row.recorded.since(row.from), durableCreated) }, func() string {
				return fmt.Sprintf("the standby did not take over the lapsed hold and create the durable: %q; %s", row.recorded.since(row.from), consumerState(row.publisher))
			})
			row.thaw()
			testwait.Receive(t, "the hand-back's publish to return once the link moved", row.delivery.handBacksLanded())
			if err := row.conn.FlushWithContext(testnats.Context(t)); err != nil && !errors.Is(err, natsgo.ErrConnectionClosed) {
				t.Fatalf("flush the holder's connection once its link moved: %v", err)
			}
			row.recorded.barrier(t)
			requireNoHandBackAfterCreation(t, row.recorded, row.from, row.publisher, row.sequences)
		})
	}
}

// A stop under a context that has already ended holds the message waiting behind its key, and
// hands it back once its drain has answered, rather than letting it start its handler under the
// cancelled context.
//
// The stop's give-up cancels the handlers' context, and under an ended context it runs at once. The
// stop took the messages waiting behind their keys only after it had armed the give-up: a stop
// descheduled between the two let the given-up handler return and the keyed runner start the
// message behind it under the cancelled context. That handler's hand-back, like the first's, came
// before the drain had answered, so the stop's rule withheld both, and the stop held nothing and
// handed nothing back: the message waited for the take-over or the ack wait (intakeDelivery.stop).
//
// The row's handler does what Intake.deliver does with a given-up message: it waits for its context
// to end and hands the message back. Two messages of one pull request are published, so the first is
// in its handler and the second waits behind its key, on a link that moves. One stop runs under an
// ended context, and once its give-up is armed (intakeTuning.stopArmed) it waits until the key has no
// handler goroutine left: the first handler has returned, and the runner has either started the
// second or found its queue taken. Then the row requires that one handler started, and, once every
// hand-back has landed and the client has flushed, that the server was sent one hand-back: the
// second message's, since the first's came before the drain answered. The negative control is the
// stop that takes the queue after arming the give-up: two handlers start and the server is sent no
// hand-back.
//
// The stop's drain and its connected read wait for NATS with no bound (callWait, which the tests'
// tuning holds at no bound: tuningFor): the second message's hand-back needs the drain answered,
// which a loaded machine could otherwise delay past the 100 ms production gives it and have the stop
// withhold it.
func TestAStopUnderAnEndedContextHoldsTheMessageWaitingBehindItsKey(t *testing.T) {
	t.Parallel()
	var started atomic.Int32
	row := startStopRow(t, intakeKeyWithoutWindow, func(delivery *intakeDelivery, message intakeMessage) {
		started.Add(1)
		<-delivery.handling.Done()
		delivery.handBack(message.msg)
	}, true)
	naks := watchHandBacks(t, row.uri)
	delivery := row.delivery()
	row.publishPullRequestSeven(t)
	waitFor(t, func() bool { return started.Load() == 1 && queuedBehindKeys(delivery) == 1 }, func() string {
		return fmt.Sprintf("control: %d handler(s) started and %d message(s) wait behind their key, want the first in its handler and the second behind it", started.Load(), queuedBehindKeys(delivery))
	})

	// Every failure is on the row's goroutine: the hook waits through the shared wait's helper form
	// and reports a give-up by leaving idle open, which the row's own wait then names. ended lets a
	// stop still held in the hook go on when the row ends early.
	idle := make(chan struct{})
	ended := make(chan struct{})
	t.Cleanup(func() { close(ended) })
	var waiting sync.Once
	armed := func() {
		waiting.Do(func() {
			var rowEnded bool
			if err := testwait.InHelper("intakeTuning.stopArmed", "the given-up handler's key to have no handler goroutine left", func() bool {
				select {
				case <-ended:
					rowEnded = true
					return true
				default:
				}
				return keysIdle(delivery)
			}); err != nil || rowEnded {
				return
			}
			close(idle)
		})
	}
	delivery.tuning.stopArmed.Store(&armed)
	stopped := row.stopUnder(cancelled())
	testwait.Receive(t, "the given-up handler's key to have no handler goroutine left once the give-up was armed (control)", idle)
	requireAnswered(t, "StopDelivering", testnats.Answers(t, "StopDelivering", stopped))
	delivery.tuning.stopArmed.Store(nil)
	if n := started.Load(); n != 1 {
		t.Fatalf("%d handlers started: the message waiting behind its key started its handler under the stop's ended context, rather than being held by the stop", n)
	}
	testwait.Receive(t, "every hand-back publish to have reached NATS once the stop returned", delivery.handBacksLanded())
	if err := row.conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the intake's client: %v", err)
	}
	if n := naks(); n != 1 {
		t.Fatalf("the server was sent %d hand-back(s), want 1: the second message's, which the stop held and handed back once its drain answered", n)
	}
}
