package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
)

// intakeDelivery is one subscription of an intake's: the client it subscribed on, the
// subscription, the keyed runner its callback (receive) hands messages to, the hold it delivers
// under, and the context every handler of it runs under. Each subscribe makes one of its own, so
// stopping one ends that subscription and nothing a later subscribe starts.
type intakeDelivery struct {
	nats *bus.Client
	sub  *natsgo.Subscription
	keys *keyedRunner[intakeMessage]
	// key reads whether this delivery wants a message at all and the key its handler runs under
	// (heldDurable.key).
	key func(*natsgo.Msg) (string, *contracts.Envelope, bool)
	// hold is the hold the subscription delivers under: once its loss deadline has passed, every
	// message is handed back rather than handled, since this intake may no longer act on the
	// durable's messages.
	hold *duty.Hold
	// holdClock is the clock hold is read on (heldDurable.holdClock), which holdCovers reads.
	holdClock clock.Clock
	// subject is the deliver subject this subscription was bound to: the subject the hold's
	// token records while this delivery is the one the durable delivers to
	// (heldDurable.finishTakeOver), and the one every message of it was fetched on.
	subject string
	// handling is the parent of every handler's context (deliver), and abandon cancels it: the stop
	// gives up the handlers still running when its context ends.
	handling context.Context
	abandon  context.CancelFunc
	// clock is the intake's own (heldDurable.clock), which the stop's wait for its drain reads.
	clock    intakeClock
	stopping atomic.Bool
	stopped  sync.Once

	mu sync.Mutex
	// held is what the stop hands back to NATS once no handler of this delivery is running: the
	// messages that were waiting behind their keys, and those the callback was handed since.
	held []*natsgo.Msg
	// released is set once held has been handed back; the callback then hands a message back at
	// once (giveBack).
	released bool
	// handBackAllowed is false at the start and set once from the drain result: true when the
	// drain answered with a handle. A failed connected read during a stop clears it; the drain
	// cannot undo that read because no read runs while the flag is false. The stop withholds its
	// hand-backs while it is false (mayHandBack).
	handBackAllowed bool
	// publishing counts the hand-back publishes NATS has not answered yet (publishHandBack), and
	// published is closed each time that count falls to zero. It is made again each time the
	// count rises from zero, and once made is never set back to nil, so handedBack reads it. The
	// hold's release waits for them (heldDurable.handBacksReached).
	publishing int
	published  chan struct{}
	// sealed is set once no hand-back of this delivery may begin any more: at the end of its stop,
	// and when its hold is lost (seal). A hand-back is admitted and counted in publishing in one step
	// with reading it (admitHandBack), so every hand-back is either counted before the seal, and the
	// hold's release waits for it, or never published. sealedSignal is closed as sealed is set, for
	// the delivery's loss watcher (heldDurable.watchLoss).
	sealed       bool
	sealedSignal chan struct{}
	// settled is the settlement of the hold this delivery delivers under, which every delivery made
	// under that hold shares (heldDurable.settled): set once the hold is released with every hand-back
	// the connection carries confirmed (markSettled). It is nil for a delivery made under no hold.
	settled *atomic.Bool

	// beforeHandBackPublish, when set, runs before each hand-back is admitted and published, once
	// the rule has let it through (publishHandBack). It is nil outside tests: a test sets it to take
	// nats.go's connection lock in that moment, or to hold the hand-back there while a stop seals.
	beforeHandBackPublish atomic.Pointer[func()]
	afterHandBackAdmitted atomic.Pointer[func()]
	// tuning is the intake's own (heldDurable.tuning): its stop's waits, its calls' wait and the
	// steps a test hooks.
	tuning *intakeTuning
}

// intakeMessage is one message on its way to its key's handler, with its envelope when keying
// decoded it, so the handler does not decode it again, and the key it runs under. Keying decodes
// every message it wants, a pull request's, a workflow run's and a push's alike, so the envelope
// is absent only when that decode failed and deliver reports the failure.
//
// It is instead work that is not a message when work is set (HeldDurable.Queue): the key's
// goroutine runs it in its turn, under the delivery's handling context, and the item holds no
// message.
type intakeMessage struct {
	msg      *natsgo.Msg
	envelope *contracts.Envelope
	key      string
	work     func(context.Context)
}

// subscribe subscribes the intake's handling to its durable's push deliveries at deliverSubject
// (subscribeDurable), for a caller that creates the durable with it right after (takeOver). The
// subscription's callback only routes each message (receive); its handler runs on the goroutine of
// the message's key (keyedRunner) and acknowledges it there. StopDelivering stops the subscription
// this made last, so a caller subscribing again stops the one before first. The owner's callback
// for a new subscription (subscribing) runs before the subscription is sent, so before the server
// can deliver it any message. A subscribe that fails gives up its handling and the registration
// the client kept of it (bus.Client.ReleaseFailed): a reconnect would bind that registration
// otherwise, and its callback, its handling given up, would hand back every message until the
// intake's next subscribe replaced it.
func (d *heldDurable) subscribe(deliverSubject string) (*natsgo.Subscription, error) {
	handling, abandon := context.WithCancel(context.Background())
	delivery := &intakeDelivery{
		nats: d.nats, key: d.key, hold: d.hold, holdClock: d.holdClock, settled: d.settled, subject: deliverSubject,
		handling: handling, abandon: abandon, clock: d.clock, sealedSignal: make(chan struct{}), tuning: d.tuning,
	}
	delivery.keys = newKeyedRunner(func(message intakeMessage) {
		if message.work != nil {
			message.work(delivery.handling)
			return
		}
		d.handle(delivery, message)
	})
	wanted := d.config(d.tuning)
	if d.subscribing != nil {
		d.subscribing()
	}
	sub, err := subscribeDurable(d.nats, wanted, deliverSubject, delivery.receive)
	if err != nil {
		abandon()
		d.nats.ReleaseFailed(wanted.FilterSubject)
		return nil, err
	}
	delivery.sub = sub
	d.mu.Lock()
	d.delivering = delivery
	d.mu.Unlock()
	if delivery.hold != nil {
		d.lossWatchers.Add(1)
		go d.watchLoss(delivery, delivery.hold)
	}
	return sub, nil
}

// markSettled records that the hold this delivery delivers under is being released with every
// hand-back the connection carries confirmed (heldDurable.stop, finalizeHandBacks), so the release,
// which closes the hold's Lost as a loss does, is taken for one by the loss watcher of no delivery
// made under that hold (heldDurable.watchLoss): neither the latest's nor an earlier one's still
// flushing for its own hand-back, which would otherwise flush again and sever the connection when
// that flush took over intakeFlushWait. A nil delivery, or one made under no hold, is nothing to mark.
func (d *intakeDelivery) markSettled() {
	if d == nil || d.settled == nil {
		return
	}
	d.settled.Store(true)
}

func (d *intakeDelivery) settledBeforeRelease() bool {
	return d.settled != nil && d.settled.Load()
}

// subscribeDurable subscribes deliver to wanted's durable through client.Subscribe at
// deliverSubject, acknowledging by hand. Bind with DeliverSubject and SkipConsumerLookup
// subscribes without looking the durable up, so the durable need not exist yet: nats.go sends
// the SUB and creates nothing (js.go, the SkipConsumerLookup branch of subscribe with Bind). It
// is for a caller that creates the durable with that deliver subject right after, under its
// consumer lease (takeOver).
func subscribeDurable(client *bus.Client, wanted natsgo.ConsumerConfig, deliverSubject string, deliver natsgo.MsgHandler) (*natsgo.Subscription, error) {
	options := []natsgo.SubOpt{
		natsgo.Bind(bus.Stream, wanted.Durable),
		natsgo.ManualAck(),
		natsgo.DeliverSubject(deliverSubject),
		natsgo.SkipConsumerLookup(),
	}
	// The subject must be the consumer's own filter subject: nats.go checks a bound
	// subscription's subject against it, and refuses an empty one ("subject does not match
	// consumer").
	return client.Subscribe(wanted.FilterSubject, deliver, options...)
}

// intakeStopBudget is the one deadline of an intake's stop, counted from the moment Run's ctx ends
// (stopContext): the messages in their handlers have until then to finish and be acknowledged
// before the stop gives them up (StopDelivering), the drain's wait ends by then, and a take-over
// under way as ctx ended ends by then too (takeOverFinishWithin, 10 s), so one that binds after
// ctx ended is stopped under the same deadline rather than one of its own. In cmd/dispatch that
// ctx is the signal context, so the stop begins at SIGTERM and runs beside the HTTP drain and the
// document shutdown, which take up to stopGrace (30 s) less a 5 s reserve: httpDrainBeforeDocuments
// then documentShutdownTimeout (cmd/dispatch/shutdown.go); StartIntakes' stop, which the shutdown
// waits for, adds no deadline of its own. The shutdown waits for the intakes after the document
// service and before it deregisters this process and closes the database pool, so that a handler's
// writes never meet a closed pool. 15 s leaves 10 s before the document budget's latest end for
// what follows the deadline -- the handlers given up returning, which they do as soon as their
// context is cancelled, the negative acknowledgements and the unsubscribe, each waiting for NATS at
// most bus.ConnLockWait, the drain's end, which the given-up handlers' cancelled context cuts short,
// and the clients closing. The flush that confirms the hand-backs (up to intakeFlushWait, 1 s)
// and the hold's release (up to intakeHoldRenew, 5 s) run before the close. Only a pending
// hand-back's finalizer, with its release, follows the close: Client.Close waits for nats.go's
// connection lock, which a write can hold until its write deadline (IntakeWriteDeadline, 5 s); a
// kubelet kill then ends the client and renewal. It is also well past what a handler GitHub answers
// needs, a pull request and its commit pages with a page GitHub answered 502 asked again (after 1 s, then 2 s: githubPageRetryWait), so
// an ordinary handler finishes and is acknowledged rather than redone. A call GitHub does not
// answer holds one attempt for up to githubapp.RequestTimeout (20 s), and is then asked again,
// which no budget inside stopGrace could wait out. It is the default of the intake's own
// stopBudget (intakeTuning), and runs on the intake's clock (heldDurable.clock), so a test moves a
// fake past it rather than waiting it out.
const intakeStopBudget = 15 * time.Second

// stopContext returns the stop deadline of an intake whose Run runs until ctx ends: a context,
// stopping, that ends budget (the intake's stopBudget) on c, the intake's clock, after arm is first
// called, so everything of the stop -- a take-over under way at that moment, the handler wait, the
// drain's wait -- runs under one deadline counted from it. arm arms that deadline once (a
// sync.OnceFunc): ctx's end calls it (context.AfterFunc), and so does run as its stop begins, so the
// deadline is armed before the stop, whichever comes first, and never twice. The context package
// closes ctx's Done before it starts that callback, so a Run that sees Done and stops at once would
// otherwise stop under no deadline. Run's ctx ending and run's read of it lie a moment apart, so the
// deadline is the budget from ctx's end, give or take that moment. release frees what is left, for
// run to defer: it stops the callback when it has not started, and ends stopping. It leaves a
// deadline already armed to fire: a Run whose stop ends before its deadline leaves that timer, which
// then calls a cancel that has already run.
func stopContext(ctx context.Context, c intakeClock, budget time.Duration) (stopping context.Context, arm, release func()) {
	stopping, cancel := context.WithCancel(context.WithoutCancel(ctx))
	arm = sync.OnceFunc(func() { c.AfterFunc(budget, cancel) })
	disarm := context.AfterFunc(ctx, arm)
	return stopping, arm, func() {
		disarm()
		cancel()
	}
}

// StopDelivering stops this intake's subscription so that another process can take the durable
// over with nothing waiting out the ack wait. It drains the subscription, so the server delivers it
// nothing more, and waits for the messages in their handlers until ctx ends: one that finishes by
// then is acknowledged, and the handlers still running when ctx ends are given up -- their context
// is cancelled, so a GitHub call that does not answer is abandoned -- and their messages
// negatively acknowledged as they return. Only once no handler is running does it negatively
// acknowledge every message that was waiting behind its key and every message the callback was
// handed meanwhile, those NATS had already delivered to the client's buffer included, so the server
// redelivers them at once -- to the next holder, which can then not start a pull request's or run's
// next message while this process still works on the one before it. A message the callback is
// handed after that is handed back at once. Each of those hand-backs is made or withheld by one
// rule (handBack): withheld once the hold's loss deadline has passed, and withheld while NATS does
// not answer the stop at once, the messages staying outstanding for the take-over or the ack wait.
// It returns once a drain it began has ended -- at the latest the intake's drainWait after the last
// handler returned, or as ctx ends if that is sooner, when it unsubscribes instead. The drain gives
// up the subscription's registration on the client (bus.Client.DrainSubscription), so that no
// reconnect binds it again and a later subscribe on the same client starts afresh. Every call to
// NATS the stop waits for -- its own, and the answers of the handlers it waits for, hand-backs
// included -- waits for NATS at most the intake's callWait on its tuning's callClock (callNATS;
// bus.ConnLockWait on the real clock outside tests): nats.go holds its connection
// lock, which every call to NATS waits for, through a reconnect's dial and handshake. A hand-back
// NATS has not taken by then is published later, and the hold is released only once every
// hand-back has reached the server, renewing until then (publishHandBack, heldDurable.stop). Once
// its drain has ended, or it has unsubscribed, no hand-back of this subscription begins any more
// (seal), so the hold's release waits for every hand-back there will be.
//
// run calls it as its ctx ends, under its stop deadline (stopContext), and when the hold is lost
// or the durable no longer delivers here, under a budget of its own (stopDeliveringWithin). It is
// safe from any goroutine and idempotent: a second call returns once the first has stopped, and a
// call with nothing subscribed returns at once. Every call's ctx bounds the handler wait of the
// stop under way, so a caller with a nearer deadline than the first has the handlers given up when
// its own ctx ends.
func (d *heldDurable) StopDelivering(ctx context.Context) {
	d.mu.Lock()
	delivery := d.delivering
	d.mu.Unlock()
	if delivery != nil {
		delivery.stop(ctx)
	}
}

// stop is StopDelivering for this subscription. The drain goes before any hand-back, so the server
// has the subscription's interest gone before any negative acknowledgement reaches it, and
// redelivers what this one gives back to the next subscriber rather than straight back here. It
// drains the subscription the client holds for this one's registration
// (bus.Client.DrainSubscription): a handle of the client's own once it has replaced its connection,
// not sub, which went with the replaced connection while the client's handle went on delivering
// here. The client holds nothing of this stopped callback's from the drain on.
//
// The messages waiting behind their keys are taken first, before the give-up is armed and before
// the drain, and held with the rest, so that none of them starts its handler meanwhile. The give-up
// cancels the handlers' context (abandon), and a stop under a context that has already ended runs
// it at once: with the queue still in the keyed runner, a given-up handler that returned let the
// runner start the message behind it under that cancelled context, whose answer the stop's rule then
// withheld with the first's, before the drain had answered, so the stop held nothing and handed
// nothing back. Taking the queue is idempotent (keyedRunner.stop), so a second StopDelivering takes
// nothing, and what the first takes goes to held (giveBack), which the once hands back.
//
// Every hand-back is withheld until the drain has answered, and for good when NATS did not take the
// drain within the intake's callWait, or took it with the link down, when DrainSubscription unsubscribes
// on the client alone and hands no drain back: nothing then says when the server has the
// subscription's interest gone, and a hand-back on a link that is down waits for the next attempt.
//
// stopping is set before the give-up is armed: a handler given up wakes from its context and calls
// mayHandBack, which reads stopping, so the stop's withholding covers every handler it gives up. A
// give-up armed first runs at once under a context that has already ended, and a handler it woke
// could read stopping before it was set and publish a hand-back the stop withholds.
func (d *intakeDelivery) stop(ctx context.Context) {
	d.stopping.Store(true)
	for _, waiting := range d.keys.stop() {
		// Work queued on a key (HeldDurable.Queue) holds no message to give back: it is
		// dropped, and its owner queues it again at its next take-over.
		if waiting.msg != nil {
			d.giveBack(waiting.msg)
		}
	}
	giveUp := context.AfterFunc(ctx, d.abandon)
	defer giveUp()
	if armed := d.tuning.stopArmed.Load(); armed != nil {
		(*armed)()
	}
	d.stopped.Do(func() {
		draining, answered := callNATS(d.tuning, "drain the intake's subscription", func() (*natsgo.Subscription, error) {
			return d.nats.DrainSubscription(d.sub)
		})
		d.mu.Lock()
		if answered && draining != nil {
			d.handBackAllowed = true
		}
		d.mu.Unlock()
		// Returns once every handler has, which a handler given up (abandon) does promptly: its
		// GitHub calls and its writes run under its context, and its answer to NATS waits at most
		// the intake's callWait (handBack, acknowledge, handBackOwn).
		d.keys.wait()
		d.mu.Lock()
		d.released = true
		held := d.held
		d.held = nil
		d.mu.Unlock()
		for _, msg := range held {
			d.handBack(msg)
		}
		if draining != nil {
			d.awaitDrain(draining)
		}
		// An unsubscribe does not wait for a callback still running, which can be on its way to a
		// hand-back of a message the client had buffered (giveBack). From here no hand-back
		// begins, so the caller's release decision reads every hand-back there will be
		// (heldDurable.stop): one the callback has not been admitted for is left with the durable.
		d.seal()
		d.abandon()
	})
}

// awaitDrain waits until nats.go has ended the drain of draining, the subscription the stop's drain
// handed back, or unsubscribes it when it gives that wait up. nats.go ends a drain on a goroutine of
// its own, once the callback has run every message the client had buffered, and reports the end by
// closing the subscription (natsgo.SubscriptionClosed, on its StatusChanged channel, which nats.go
// closes with the subscription), which the wait takes as the end; a subscription already closed
// answers the channel at once. A connection that closes ends the subscription without that status,
// and is a connection event of the client's.
//
// nats.go ends a drain under its connection lock, which a reconnect's dial and handshake and a write
// to a link that does not move hold, so the wait also reads whether NATS is connected from nats.go
// itself (natsConnected), within the intake's callWait (callNATS), and a read that does not answer,
// or answers that it is not, gives the wait up as the deadline (drainWait) and the given-up handlers
// (handling) do: the stop then waits out no reconnect attempt, and no stalled write, for a drain
// nats.go cannot end during it. It reads that as the wait begins, at each connection event of the
// client (bus.Client.ConnectionChanged: a disconnect, a reconnect in place, a close, a
// replacement), and drainCheckEvery after each read, since nothing reports a lock a write holds.
// The client's own Connected reads the flag its connection's events keep and waits on no lock, so
// it would answer connected while a write holds nats.go's lock. Each read takes the channel of the
// client's next connection event in the same call, before it reads the connection, so an event
// between the read and the wait still wakes the wait. The client hands that channel out under its
// own lock, which a call of the client's can hold while it waits for nats.go's (its close, its
// drain and its re-send of a refused core subscription do): taken in the call, a wait for the
// client's lock is bounded as one for nats.go's is, and a read that does not answer for it gives
// the wait up the same way. The deadline and the spacing of the reads run on the intake's clock
// (clock), and each read's own wait on the tuning's callClock (callNATS), so a test moves a fake
// past each rather than waiting it out.
func (d *intakeDelivery) awaitDrain(draining *natsgo.Subscription) {
	// connReading is one read of the connection: the channel the client closes at its next
	// connection event, taken first, and whether the connection was connected after it.
	type connReading struct {
		changed   <-chan struct{}
		connected bool
	}
	waitedFrom := d.clock.Now()
	drained := draining.StatusChanged(natsgo.SubscriptionClosed)
	bound := d.clock.NewTimer(time.Duration(d.tuning.drainWait.Load()))
	defer bound.Stop()
	expired := false
	for {
		if !draining.IsValid() {
			return
		}
		read, answered := callNATS(d.tuning, "read whether NATS is connected while the drain ends", func() (connReading, error) {
			changed := d.nats.ConnectionChanged()
			return connReading{changed, d.natsConnected()}, nil
		})
		lost := !answered || !read.connected
		if lost || expired || d.handling.Err() != nil {
			d.tuning.log.Error("dispatch delivery: the intake's subscription did not finish draining; unsubscribing it", "waited", d.clock.Now().Sub(waitedFrom), "connection_lost", lost)
			callNATS(d.tuning, "unsubscribe the intake's subscription", func() (struct{}, error) {
				return struct{}{}, draining.Unsubscribe()
			})
			return
		}
		check := d.clock.NewTimer(drainCheckEvery)
		select {
		case <-drained:
		case <-read.changed:
		case <-d.handling.Done():
		case <-bound.C():
			expired = true
		case <-check.C():
		}
		check.Stop()
	}
}

// drainCheckEvery is how long the stop's wait for its drain leaves between its reads of whether NATS
// is connected (awaitDrain), on the intake's clock: those reads are how the wait learns that a write
// to a link that does not move holds nats.go's connection lock, under which nats.go ends no drain,
// which no event of the client or of nats.go reports.
const drainCheckEvery = 10 * time.Millisecond

// callNATS makes call, one call to NATS named by what, where an intake's stop waits for it -- a call
// of the stop's own, or a handler's answer, which the stop waits for (keyedRunner.wait) -- and waits
// for it at most the intake's callWait (tuning's; bus.ConnLockWait, 100 ms, outside tests) on
// tuning's callClock: the real one outside tests and in every row that does not assert the give-up,
// and in a row that does, a fake the row moves past the wait once callNATS has armed it. The wait
// has a clock of its own, apart from the intake's (clock), so that a row moving the intake's clock
// for another timer gives up no call in flight (intakeTuning.callClock). The call always
// starts, on a goroutine of its own, so a caller that keeps a count across the call
// (publishHandBack) sees the decrement when the call finishes, even when the goroutine is
// descheduled past the wait. A call NATS has not answered by then goes on, with a WARN line
// (callLeftRunning), and answered is false. That goroutine holds nothing of the stop's, nor any
// lock of the bus client's while it waits for nats.go: the client reads its connection's state
// with its own lock released, and Connected reads no state of nats.go's at all (it is one atomic
// load). Its failure is logged when it ends, with attrs, to the intake's logger (tuning.log), as
// the WARN line is; a connection already closed is how a call that outlived the stop ends when the
// client closes at shutdown, and is logged as that rather than as an error; a publish refused
// because the connection is reconnecting (ErrReconnectBufExceeded) is logged at INFO.
func callNATS[T any](tuning *intakeTuning, what string, call func() (T, error), attrs ...any) (value T, answered bool) {
	answers := make(chan T, 1)
	go func() {
		v, err := call()
		switch {
		case err == nil:
		case errors.Is(err, natsgo.ErrConnectionClosed):
			tuning.log.Info("dispatch delivery: "+what+": the connection had closed", append(attrs, "error", err)...)
		case errors.Is(err, natsgo.ErrReconnectBufExceeded):
			tuning.log.Info("dispatch delivery: "+what+": the connection is reconnecting, so the message is left with the durable for its ack wait", append(attrs, "error", err)...)
		default:
			tuning.log.Error("dispatch delivery: "+what, append(attrs, "error", err)...)
		}
		answers <- v
	}()
	wait := time.Duration(tuning.callWait.Load())
	timer := tuning.callClock.NewTimer(wait)
	defer timer.Stop()
	select {
	case value = <-answers:
		return value, true
	case <-timer.C():
		tuning.log.Warn(callLeftRunning, append(attrs, "call", what, "waited", wait)...)
		return value, false
	}
}

// callLeftRunning is the line callNATS logs for a call it goes on without.
const callLeftRunning = "dispatch delivery: NATS did not answer a call in time, so it goes on without waiting for it"

// giveBack hands msg back to NATS for the next holder: once no handler of this delivery is
// running, at once (handBack); until then it is held, and the stop hands it back with the rest.
// Handed back earlier, a message of a key whose handler is still running here could be
// redelivered to the next holder and run there beside it, and two fetches of one pull request or
// run at once can write the older answer last.
func (d *intakeDelivery) giveBack(msg *natsgo.Msg) {
	d.mu.Lock()
	if !d.released {
		d.held = append(d.held, msg)
		d.mu.Unlock()
		return
	}
	d.mu.Unlock()
	d.handBack(msg)
}

// handBack publishes msg's hand-back to the durable, so the server redelivers it at once, or
// withholds it. Every hand-back this delivery makes passes here -- the stop's, the callback's
// (giveBack), a given-up handler's (Intake.deliver) and one an acknowledgement NATS refused makes
// (acknowledge) -- but for the delayed hand-back a handler makes of its own (handBackOwn), which
// mayAnswer gates instead of the hold alone, and which can meet mayHandBack's connected read
// only when a stop begins between the two checks. This is the one place the rule is:
//
//   - Withheld once the hold's loss deadline has passed (holdCovers). Every hand-back is a publish
//     at the message's reply subject, which names the durable rather than the consumer the message
//     was fetched on. A take-over deletes the durable and creates it again under the same name
//     (heldDurable.takeOver), so a hand-back published after the lapse lands on the new holder's
//     consumer, where it moves that message's pending entry and has the new holder delivered it a
//     second time -- two processes fetching one pull request or run at once, which is what the hold
//     exists to stop. A holder whose hold is live still hands its messages back at once, which is
//     what makes a graceful stop's hand-back reach the standby within seconds rather than after the
//     ack wait: a stop begins intakeHoldMargin before the hold's loss deadline at the latest
//     (heldDurable.run), and only the part of it that runs past that deadline is withheld.
//   - Once the stop has begun, withheld unless NATS took the stop's drain on a live link (stop).
//   - Once the delivery is sealed -- its stop has ended, or its hold is lost -- withheld for good
//     (admitHandBack), so the hold's release has counted every hand-back that is still to land.
//   - Once the stop has begun, withheld when NATS does not answer a read of whether the connection
//     is connected within bus.ConnLockWait (callNATS), or answers that it is not (mayHandBack): a
//     hand-back on a link that is down, or in a reconnect's handshake, would wait for the
//     reconnect. That read clears handBackAllowed. Outside any stop, the connected read is not
//     made: a hand-back is published, left running when a write holds nats.go's lock, and on a
//     reconnecting link refused between attempts with an INFO line, or held until the attempt
//     ends.
//
// The publish itself waits for NATS at most bus.ConnLockWait too (publishHandBack), since the stop
// waits for the handlers that make it and for its own hand-backs: a write to a slow socket can take
// nats.go's connection lock between the read and the publish. One NATS has not taken by then is
// published later, and the hold is released only once every hand-back has reached the server,
// renewing until then, so none reaches a durable a standby recreated (heldDurable.stop).
//
// A message withheld is not lost: it was never acknowledged, so it stays outstanding, and the
// take-over's recreate at the durable's ack floor hands it to the new holder once, or the durable
// redelivers it after its ack wait. The rule reads the hold, and not the stop's flag as mayAnswer
// does: the stop is itself one of the callers, and a hand-back of a message this delivery was
// handed is sound while the hold covers it whether or not this subscription still delivers.
func (d *intakeDelivery) handBack(msg *natsgo.Msg) {
	if !d.holdCovers() {
		d.tuning.log.Warn("dispatch delivery: the hold no longer covers this delivery, so the message is left with the durable for the next holder's take-over",
			"subject", msg.Subject)
		return
	}
	if !d.mayHandBack() {
		d.tuning.log.Info("dispatch delivery: the hand-back is withheld, so the message is left with the durable", "subject", msg.Subject)
		return
	}
	d.publishHandBack(msg, 0)
}

// handBackOwn publishes msg's hand-back after after, the answer a handler makes of its own
// (Intake.deliver's ErrHeadNotStored and errMergeGroupNotRecorded cases, and legion.Intake's owed
// read through HeldMessage.HandBackAfter): only while this delivery may answer the durable
// (mayAnswer), which needs !stopping. So the connected read in mayHandBack can withhold only
// when a stop begins between the two checks. A handler makes it before or after any stop
// begins, and the stop waits for that handler.
//
// It reports publishHandBack's answer, whether the hand-back was admitted for its publish, and not
// whether NATS took it. It returns false when it withheld the hand-back, and then it logs one line
// that names the cause. A caller that logs the hand-back it made logs it only when this returns
// true.
func (d *intakeDelivery) handBackOwn(msg *natsgo.Msg, after time.Duration) bool {
	if !d.mayAnswer() {
		d.tuning.log.Warn("dispatch delivery: a stop began or the hold lapsed, so the message is left with the durable for the next holder's take-over",
			"subject", msg.Subject)
		return false
	}
	if !d.mayHandBack() {
		d.tuning.log.Info("dispatch delivery: a stop began, and NATS has not taken the stop's drain on a live link or did not confirm its connection, so the hand-back is withheld and the message is left with the durable",
			"subject", msg.Subject)
		return false
	}
	return d.publishHandBack(msg, after)
}

// publishHandBack publishes msg's hand-back after after, waiting for NATS at most
// bus.ConnLockWait (callNATS), unless the delivery is sealed (admitHandBack). A publish NATS has not
// taken by then goes on, on a goroutine of its own, and is counted until NATS takes it
// (publishing). The hold's release waits for every such publish of the delivery it stopped, and
// then for the server to have them: under the stop's deadline, and past it on a goroutine that
// keeps the hold renewing (heldDurable.finalizeHandBacks), so none reaches a durable a standby
// recreated. A hold lost meanwhile seals the delivery and severs the connection that carries a
// hand-back the server may not have yet (heldDurable.severHandBacks), so that none reaches the
// server after the hold has lapsed.
//
// Each hand-back marks the client's connection as it is admitted, before its publish
// (bus.Client.MarkUnconfirmed, admitHandBack), until a flush on that same connection confirms it
// (heldDurable.handBacksSettled): a socket that closes meanwhile -- at shutdown, or given up as stale
// before a reconnect -- is reset, so bytes of the hand-back still in its kernel send queue are
// discarded rather than sent after the release.
//
// It reports whether the hand-back was admitted, and so handed to callNATS for its publish, not
// whether NATS took it: false when the delivery was sealed and the hand-back withheld
// (handBackSealed).
func (d *intakeDelivery) publishHandBack(msg *natsgo.Msg, after time.Duration) bool {
	if hook := d.beforeHandBackPublish.Load(); hook != nil {
		(*hook)()
	}
	written, admitted := d.admitHandBack()
	if !admitted {
		d.tuning.log.Info(handBackSealed, "subject", msg.Subject)
		return false
	}
	if hook := d.afterHandBackAdmitted.Load(); hook != nil {
		(*hook)()
	}
	callNATS(d.tuning, "hand a message back for redelivery", func() (struct{}, error) {
		defer func() {
			written()
			d.mu.Lock()
			d.publishing--
			if d.publishing == 0 {
				close(d.published)
			}
			d.mu.Unlock()
		}()
		return struct{}{}, msg.NakWithDelay(after)
	}, "subject", msg.Subject, "delay", after)
	return true
}

const handBackSealed = "dispatch delivery: the intake has stopped or lost its hold, so the hand-back is withheld and the message is left with the durable for the next holder's take-over"

// admitHandBack counts a hand-back about to be published (publishing), marks the client's
// connection as carrying it (bus.Client.MarkUnconfirmed), and returns the mark's written with true;
// or it returns false once the delivery is sealed. The read of the seal, the count and the mark are
// one step under mu, as the seal is (seal): a hand-back the rule let through before the stop decided
// that none may begin any more is counted and marked, and the hold's release waits for it; one after
// is never published. So a subscription callback that passed the rule, and was then descheduled while
// an unsubscribe went on without it, cannot hand a message back past a release that did not count it.
// The mark is made before mu is released because a release under the same hold whose latest delivery
// is a later one reads only the connection's marks (heldDurable.handBacksReached): a mark made after
// the admission, outside mu, let a release that came between the two read no mark, and the hand-back
// was written after it. The lock order is mu, then the connection's dialer's lock; nothing holding the
// dialer's lock takes a delivery's.
func (d *intakeDelivery) admitHandBack() (written func(), admitted bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.sealed {
		return nil, false
	}
	if d.publishing == 0 {
		d.published = make(chan struct{})
	}
	d.publishing++
	return d.nats.MarkUnconfirmed(), true
}

// seal decides that no hand-back of this delivery begins any more (admitHandBack). Every hand-back
// it lets begin is counted by the time it returns, so handedBack and handBacksLanded read every
// hand-back there will be. Sealing again changes nothing.
func (d *intakeDelivery) seal() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.sealed {
		return
	}
	d.sealed = true
	close(d.sealedSignal)
}

// handBacksLanded is closed once no hand-back publish of this delivery is still waiting for NATS
// (publishHandBack), and already closed when none is, or when there is no delivery: a stop whose
// intake never subscribed waits only for the hand-backs the connection carries
// (heldDurable.handBacksReached).
func (d *intakeDelivery) handBacksLanded() <-chan struct{} {
	if d == nil {
		return closedLanded()
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.publishing == 0 {
		return closedLanded()
	}
	return d.published
}

func closedLanded() <-chan struct{} {
	landed := make(chan struct{})
	close(landed)
	return landed
}

func (d *intakeDelivery) handedBack() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.published != nil
}

// mayHandBack reports whether a hand-back may be published now (handBack): outside any stop, always;
// once the stop has begun, only while handBackAllowed and NATS answers within the intake's callWait
// that the connection is connected. A read that does not answer, or answers that the connection is
// not connected, clears handBackAllowed.
func (d *intakeDelivery) mayHandBack() bool {
	if !d.stopping.Load() {
		return true
	}
	d.mu.Lock()
	allowed := d.handBackAllowed
	d.mu.Unlock()
	if !allowed {
		return false
	}
	connected, answered := callNATS(d.tuning, "read whether NATS is connected before a hand-back", func() (bool, error) {
		return d.natsConnected(), nil
	})
	if answered && connected {
		return true
	}
	d.mu.Lock()
	d.handBackAllowed = false
	d.mu.Unlock()
	return false
}

// natsConnected reads whether the client's connection is connected from nats.go itself
// (nats.Conn.IsConnected), which waits for nats.go's connection lock, so that the stop's reads,
// bounded by callNATS, take a lock held by a reconnect's handshake or by a write to a link that
// does not move as NATS not answering: nats.go ends no drain under that lock. The client's own
// Connected reads the flag its connection's events keep and waits on no lock (bus.Client.Connected),
// so it answers connected while a write holds the lock.
func (d *intakeDelivery) natsConnected() bool {
	conn := d.nats.Connection()
	return conn != nil && conn.IsConnected()
}

// acknowledge acknowledges msg, waiting for NATS at most the intake's callWait (callNATS): the stop
// waits for the handler that makes it, whether that acknowledgement began before the stop or after.
// An acknowledgement NATS has not taken by then goes on without the caller, which is sound whenever
// it lands, since the message's handling is done; if it then fails, the message stays outstanding
// for the ack wait. One NATS refused in time is handed back, under handBack's rule.
func (d *intakeDelivery) acknowledge(msg *natsgo.Msg) {
	failed, answered := callNATS(d.tuning, "acknowledge message", func() (bool, error) {
		err := msg.Ack()
		return err != nil, err
	}, "subject", msg.Subject)
	if answered && failed {
		d.handBack(msg)
	}
}

// receive is the subscription's callback, and only routes: a message once stopping is set, or once
// the hold's loss deadline has passed, is handed back (giveBack) -- this intake may no longer act
// on the durable's messages, and the server redelivers them to the next holder, or, once that
// deadline has passed, the next holder's take-over hands them over instead (handBack); a subject
// the intake's key does not want is acknowledged; and any other message goes to its key's handler
// (deliver).
func (d *intakeDelivery) receive(msg *natsgo.Msg) {
	if d.stopping.Load() || !d.holdCovers() {
		d.giveBack(msg)
		return
	}
	key, envelope, wanted := d.key(msg)
	if !wanted {
		d.acknowledge(msg)
		return
	}
	if !d.keys.run(key, intakeMessage{msg: msg, envelope: envelope, key: key}) {
		d.giveBack(msg)
	}
}

// holdCovers reports whether the hold this delivery delivers under has not passed its loss
// deadline (duty.Hold.Deadline) on the hold's clock (holdClock), and so whether this intake may
// still act on the durable's messages. A delivery with no hold is one no hold governs, and is
// covered.
func (d *intakeDelivery) holdCovers() bool {
	return d.hold == nil || d.holdClock.Now().Before(d.hold.Deadline())
}

// mayAnswer reports whether this delivery may answer the durable with a hand-back of its own,
// which is the one answer no stop of this intake makes for it (handBackOwn, for
// HeldMessage.HandBackAfter and Intake.deliver's ErrHeadNotStored and errMergeGroupNotRecorded
// cases). Two things have to hold, and both are the hold's:
//
//   - the hold has not passed its loss deadline (holdCovers), so no other process can hold the
//     durable yet;
//   - this subscription is still the one the hold's durable delivers to (stopping), so the
//     durable this answer names is the one the message was fetched on, at the deliver subject
//     the hold's token records (subject).
//
// Either gone, the answer is withheld rather than published. A take-over deletes the durable and
// creates it again under the same name (heldDurable.takeOver), and the server reads a message's
// reply subject for that name: a hand-back published after it would move the new holder's
// pending entry for that message and have the new holder delivered it a second time. Nothing is
// lost by withholding it -- the message is still outstanding, and the take-over's recreate at
// the durable's ack floor hands it to the new holder once.
//
// The second reading is the stop's flag rather than the hold's token read from the database:
// this path is one a database that refused a write put us on, so a read of the row here would
// be refused with it, and the token can move to another deliver subject only once this
// subscription has been stopped. The intake stops it the moment it is no longer the one the
// durable delivers to -- the hold lost, a check finding the durable bound elsewhere, the
// process stopping -- and every one of those sets stopping before anything else (stop); its run
// loop takes the durable over again only while it delivers nothing (heldDurable.run), so the
// subject the hold records cannot change under a delivery that is still running. What the flag
// does not do, and no reading of the row would do either, is cover the moment between this
// subscription binding and the take-over recording its subject: there the hold's token still
// names the holder before this one, while the durable this answers was created by this process,
// under this hold and the durable's consumer lease, and delivers here alone. A message handed
// over in that moment is this delivery's to answer.
func (d *intakeDelivery) mayAnswer() bool {
	return !d.stopping.Load() && d.holdCovers()
}

// intakeKey reads from a message's subject, notifications.github.<owner>.<repo>.<kind>..., and
// from its envelope, whether the intake wants it and the key its handler runs under. Only these
// shapes can carry a kind route handles: a pull request's own subject, pr.<n>; a workflow run's,
// workflow.<file>.<action>; a push of a branch's, push.branch.<branch>, whose branch is one
// segment however many dots or slashes it holds (contracts.GithubPushSubject); for a repository
// of windowRepos (DISPATCH_MERGE_WINDOW_REPOS) alone, the merge window's pull request review and
// checks settlement, pr.<n>.review and pr.<n>.checks, keyed with the pull request, so one pull
// request's events are handled in order; and, for a repository of windowRepos or of cancels
// (DISPATCH_MERGE_GROUP_CANCELS), either list alone being enough, a merge group's, merge_group,
// keyed by its repository. Every other subject -- comments and mentions (pr.<n>.comment and
// pr.<n>.mention carry other kinds, contracts' githubTopic), issues, a push of a tag
// (push.tag.<tag>), job events, the window's review and checks subjects of any other repository
// or with the window off, and a merge group of a repository neither list names -- is not wanted,
// and is decided with no decode at all, so it holds none of the intake's in-flight slots
// (intakeMaxAckPending).
//
// Every wanted message is decoded, and one whose subject names a repository other than the one
// its payload names is not wanted. That message is the second copy the listener publishes of a
// renamed repository's envelopes, under the repository's former name (internal/ghrename): the
// same event_id, the same dedupe_key and the same payload as the original, differing only in its
// topic. Keyed by its own subject it would key differently from the original, so keyedRunner
// would start a goroutine for each and two handlers would run at once on one pull request's row,
// each doing the full FetchPullRequest and paging the same commits, where the older answer can
// be written last; and a push's copy would hand the importer one push twice. Dropping the copy
// loses nothing: the original carries that same event to that same handler. The two repositories
// are compared one subject segment at a time -- contracts.SanitizeSubjectSegment of the payload's
// owner and of its name against subject tokens 2 and 3, since a name may hold a dot, which the
// sanitizer replaces -- and without case, as GitHub compares repository names.
//
// The envelope decode costs nothing new: the envelope decoded here is handed on (intakeMessage),
// and deliver would otherwise decode it itself. The payload is another matter -- route parses the
// same payload string again for its kind and its fields -- so a pull request's or a push's message
// pays one extra JSON parse, which is what the copy rule costs. A pull request is keyed by its
// subject's repository and number. A push of a branch is keyed by its subject's repository alone,
// `push <owner>/<repo>`: its handler is the importer's one read of that repository's sources,
// which returns without waiting for an import (PushImports), so the pushes of one repository,
// handled in delivery order, wait for one another for that read alone. A workflow run's subject
// names its file and not its run, so its key is its payload's repo and run_id.
//
// A message this cannot judge is wanted rather than dropped on a comparison that could not be
// made, and a pull request or a workflow run keeps the key it had before the rule. The canonical
// repository is the one the payload names, and a message whose envelope does not decode, whose
// payload does not decode, or whose payload names no repository that splits into an owner and a
// name -- an empty repo above all -- names none to compare the subject with. A pull request and a
// push are keyed by their subjects whatever the payload holds. A workflow message whose envelope
// or payload does not decode is keyed by its subject, and its handler logs it; an envelope that
// does not decode is handed on undecoded, so deliver reports the decode failure.
func intakeKey(msg *natsgo.Msg, windowRepos []string, cancels []cancel.Entry) (key string, envelope *contracts.Envelope, wanted bool) {
	tokens := strings.Split(msg.Subject, ".")
	if len(tokens) < 5 || tokens[0] != "notifications" || tokens[1] != "github" {
		return "", nil, false
	}
	window := slices.ContainsFunc(windowRepos, func(repo string) bool { return subjectNamesRepo(tokens, repo) })
	pullRequest := tokens[4] == "pr" && (len(tokens) == 6 || window && len(tokens) == 7 && (tokens[6] == "review" || tokens[6] == "checks"))
	mergeGroup := tokens[4] == "merge_group" && len(tokens) == 5 &&
		(window || slices.ContainsFunc(cancels, func(entry cancel.Entry) bool { return subjectNamesRepo(tokens, entry.Repo) }))
	workflow := tokens[4] == "workflow" && len(tokens) == 7
	branchPush := tokens[4] == "push" && len(tokens) == 7 && tokens[5] == "branch"
	if !pullRequest && !mergeGroup && !workflow && !branchPush {
		return "", nil, false
	}
	decoded, err := decodeEnvelope(msg.Data)
	if err != nil {
		return subjectKey(msg.Subject, tokens), nil, true
	}
	var event struct {
		Repo  string `json:"repo"`
		RunID string `json:"run_id"`
	}
	if err := json.Unmarshal([]byte(decoded.Payload), &event); err != nil {
		return subjectKey(msg.Subject, tokens), &decoded, true
	}
	if !subjectNamesRepo(tokens, event.Repo) {
		return "", nil, false
	}
	if workflow {
		return "workflow " + event.Repo + "#" + event.RunID, &decoded, true
	}
	return subjectKey(msg.Subject, tokens), &decoded, true
}

// subjectKey is the key a message keeps when its subject is all there is to key it by: a pull
// request by its subject's repository and number, a push of a branch by its subject's repository,
// and a workflow run by its whole subject, since that subject names the workflow file and not the
// run. It is built where it is returned, so a message pays for the one key it is handled under.
func subjectKey(subject string, tokens []string) string {
	switch tokens[4] {
	case "pr":
		return "pr " + tokens[2] + "/" + tokens[3] + "#" + tokens[5]
	case "push":
		return "push " + tokens[2] + "/" + tokens[3]
	case "merge_group":
		return "merge_group " + tokens[2] + "/" + tokens[3]
	}
	return "workflow " + subject
}

// subjectNamesRepo reports whether a GitHub subject's owner and repository tokens (2 and 3) name
// repo, the "<owner>/<name>" a payload carries, each side sanitized as the publisher sanitizes it
// (contracts.SanitizeSubjectSegment) and compared without case. A repo refs.SplitGitHubRepo
// refuses -- an empty one above all, and one whose owner or name GitHub's names do not allow --
// names no repository to compare, and answers true, so intakeKey wants that message as it always
// did rather than dropping it; its handler then refuses the name when it splits it, before any
// GitHub call.
func subjectNamesRepo(tokens []string, repo string) bool {
	owner, name, err := refs.SplitGitHubRepo(repo)
	if err != nil {
		return true
	}
	return strings.EqualFold(contracts.SanitizeSubjectSegment(owner), tokens[2]) &&
		strings.EqualFold(contracts.SanitizeSubjectSegment(name), tokens[3])
}

// decodeEnvelope decodes one message's envelope. A var so a test can count the decodes.
var decodeEnvelope = func(data []byte) (contracts.Envelope, error) {
	var envelope contracts.Envelope
	err := json.Unmarshal(data, &envelope)
	return envelope, err
}
