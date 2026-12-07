package bus_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/testwait"
)

// releaseDurable adds the push durable name for a test to bind, as a delivery intake binds its own,
// and returns name.
func releaseDurable(t *testing.T, client *bus.Client, name string) string {
	t.Helper()
	if _, err := client.JS().AddConsumer(bus.Stream, &natsgo.ConsumerConfig{
		Durable:        name,
		DeliverSubject: natsgo.NewInbox(),
		AckPolicy:      natsgo.AckExplicitPolicy,
		FilterSubjects: bus.StreamSubjects(),
	}); err != nil {
		t.Fatalf("add the durable %s: %v", name, err)
	}
	return name
}

// bindCounting binds client's JetStream subscription to consumer with a handler that counts and
// acknowledges what it is handed.
func bindCounting(t *testing.T, client *bus.Client, consumer string, count *atomic.Int32) *natsgo.Subscription {
	t.Helper()
	sub, err := client.Subscribe("", func(msg *natsgo.Msg) {
		count.Add(1)
		_ = msg.Ack()
	}, natsgo.Bind(bus.Stream, consumer), natsgo.ManualAck())
	if err != nil {
		t.Fatalf("bind the durable: %v", err)
	}
	return sub
}

// drainSubscription drains sub and waits for nats.go to end the drain.
func drainSubscription(t *testing.T, sub *natsgo.Subscription) {
	t.Helper()
	if err := sub.Drain(); err != nil {
		t.Fatalf("drain the subscription: %v", err)
	}
	waitFor(t, "the drain to end", func() bool { return !sub.IsValid() })
}

// awaitHook waits for the reconnect hook to report a run, which comes after the client's restore of
// its subscriptions on that connection event. The wait ends on that report, bounded only by the
// test binary's deadline (testwait.Receive): a loaded machine delays a reconnect without anything
// being wrong, so a fixed span (30 s, before) failed rows whose reconnect came late.
func awaitHook(t *testing.T, hooked <-chan struct{}) {
	t.Helper()
	testwait.Receive(t, "the reconnect hooks to run", hooked)
}

// awaitPushBound waits for the durable consumer to report want for its push binding. nats-server
// applies a push subscriber's interest, and its release, on the consumer's own goroutine, after
// the client's bind or unsubscribe is answered, so only the consumer's own report tells a test
// that the server has applied one.
func awaitPushBound(t *testing.T, client *bus.Client, consumer string, want bool, what string) {
	t.Helper()
	waitFor(t, what, func() bool {
		info, err := client.JS().ConsumerInfo(bus.Stream, consumer)
		return err == nil && info.PushBound == want
	})
}

func publishReleaseProbe(t *testing.T, client *bus.Client, subject string) {
	t.Helper()
	if _, err := client.JS().Publish(subject, []byte(`{}`)); err != nil {
		t.Fatalf("publish: %v", err)
	}
}

// awaitPendingForTheNextBind waits for the durable consumer to report the one message published
// since its subscriber went, and requires the server to hold it pending rather than delivered. A
// message the durable delivered to a subscriber that has gone comes back only when the consumer's
// ack wait has passed (the server's default 30 s; releaseDurable sets none), so a later bind is
// handed it on that timer; one still pending is handed to the next bind with no timer between, so
// the wait for that delivery measures the hand-over alone. The same count is the server's own word
// that no subscriber was handed the message, which a row that proves nothing bound the durable
// reads in place of a wait for a delivery that does not come. Delivered counts every message the
// durable ever delivered, so a row calls it only on a durable nothing was published on before. It
// returns the report it checked, so a row that also reads the durable's push binding reads it there
// rather than asking the server again.
func awaitPendingForTheNextBind(t *testing.T, client *bus.Client, consumer string) *natsgo.ConsumerInfo {
	t.Helper()
	info := testwait.Until(t, "the durable to count the message published since its subscriber went", func() (*natsgo.ConsumerInfo, bool) {
		read, err := client.JS().ConsumerInfo(bus.Stream, consumer)
		if err != nil {
			return nil, false
		}
		return read, read.NumPending+read.Delivered.Consumer >= 1
	})
	if info.NumPending != 1 || info.Delivered.Consumer != 0 || info.NumAckPending != 0 {
		t.Fatalf("the durable reports %d message(s) pending, %d delivered and %d awaiting an ack, want the one message pending and none delivered: a delivery to a subscriber that has gone comes back only after the ack wait (%s)",
			info.NumPending, info.Delivered.Consumer, info.NumAckPending, info.Config.AckWait)
	}
	return info
}

// A subscription its caller has ended with DrainSubscription stays unbound across a reconnect, in
// place or onto a connection the client dials to replace a closed one: DrainSubscription gives the
// registration up, without which the client would bind the drained registration again and its
// stopped handler take the durable's deliveries. A later Subscribe on the same client binds the
// durable afresh and is handed what was published meanwhile.
func TestADrainedSubscriptionIsNotBoundAgainByAReconnect(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		reconnect func(*bus.Client) error
	}{
		{name: "in place", reconnect: func(client *bus.Client) error { return client.Conn.ForceReconnect() }},
		{name: "replaced connection", reconnect: func(client *bus.Client) error {
			client.Conn.Close()
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, uri := startNATS(t)
			client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t)...)
			if err != nil {
				t.Fatalf("connect: %v", err)
			}
			defer client.Close()
			consumer := releaseDurable(t, client, "released")
			hooked := make(chan struct{}, 8)
			client.AddReconnectHook(func(context.Context, *natsgo.Conn) error {
				hooked <- struct{}{}
				return nil
			})

			var stopped atomic.Int32
			sub := bindCounting(t, client, consumer, &stopped)
			drained, err := client.DrainSubscription(sub)
			if err != nil {
				t.Fatalf("drain: %v", err)
			}
			if drained != sub {
				t.Fatalf("DrainSubscription drained %p, want the handle Subscribe returned (%p)", drained, sub)
			}
			waitFor(t, "the drain to end", func() bool { return !drained.IsValid() })
			// The server lets the drained subscriber go on the consumer's own goroutine, after the
			// drain's UNSUB is answered: a probe published before it has is delivered to an inbox
			// nothing reads, and is handed to the fresh subscription below only after the ack wait.
			awaitPushBound(t, client, consumer, false, "the durable to lose its subscriber")

			if err := tc.reconnect(client); err != nil {
				t.Fatalf("reconnect: %v", err)
			}
			awaitHook(t, hooked)
			// The restore that would bind the drained registration again runs before the reconnect
			// hooks, on a reconnect in place (onReconnect) and on a replacement connection
			// (recoverUntilHealthy) alike, and skips a registration with no handler, as every restore
			// does (restoreSubscriptions): what SubOK reads once the hook has reported is final.
			if client.SubOK() {
				t.Fatal("SubOK reports a subscription bound after it was drained")
			}
			publishReleaseProbe(t, client, "notifications.github.test.released")
			// The durable holds the probe pending, delivered to nobody: no subscriber, the drained
			// handler's or another, was handed it.
			info := awaitPendingForTheNextBind(t, client, consumer)
			if info.PushBound {
				t.Fatal("the reconnect bound the drained subscription to the durable again")
			}
			if got := stopped.Load(); got != 0 {
				t.Fatalf("the drained subscription's handler was handed %d message(s) after the reconnect", got)
			}

			var fresh atomic.Int32
			bindCounting(t, client, consumer, &fresh)
			testwait.Until(t, "the fresh subscription to be handed the message (the last read is how many it was handed)", func() (int32, bool) {
				handed := fresh.Load()
				return handed, handed == 1
			})
			if !client.SubOK() {
				t.Fatal("SubOK reports the fresh subscription unbound")
			}
			if got := stopped.Load(); got != 0 {
				t.Fatalf("the drained subscription's handler was handed %d message(s)", got)
			}
		})
	}
}

// A subscription that ended otherwise than by DrainSubscription -- its handle drained directly --
// is bound again by the next reconnect; DrainSubscription then drains that rebound handle and gives
// the registration up, so the durable is left free and the stopped handler is handed nothing more.
func TestDrainSubscriptionEndsWhatARestoreBoundAfterTheSubscriptionEnded(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t)...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()
	consumer := releaseDurable(t, client, "released")
	hooked := make(chan struct{}, 8)
	client.AddReconnectHook(func(context.Context, *natsgo.Conn) error {
		hooked <- struct{}{}
		return nil
	})

	var stopped atomic.Int32
	sub := bindCounting(t, client, consumer, &stopped)
	drainSubscription(t, sub)
	if err := client.Conn.ForceReconnect(); err != nil {
		t.Fatalf("reconnect in place: %v", err)
	}
	awaitHook(t, hooked)
	if !client.SubOK() {
		t.Fatal("the reconnect did not bind the drained registration again; the test proves nothing")
	}
	// Wait for the server to apply the restore's bind before draining it: the drain and the checks
	// below would otherwise pass on a binding the server applies afterwards.
	awaitPushBound(t, client, consumer, true, "the durable to take the restore's binding")

	drained, err := client.DrainSubscription(sub)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if drained == nil || drained == sub {
		t.Fatalf("DrainSubscription drained %p, want the handle the restore bound, not the one Subscribe returned (%p)", drained, sub)
	}
	if client.SubOK() {
		t.Fatal("SubOK reports a subscription bound after it was drained")
	}
	awaitPushBound(t, client, consumer, false, "the durable to lose its subscriber")
	publishReleaseProbe(t, client, "notifications.github.test.released")
	// The durable holds the probe pending, delivered to nobody: the drained handle was handed
	// nothing. Nothing binds the durable after the drain: no connection event follows, and the
	// registration is given up.
	awaitPendingForTheNextBind(t, client, consumer)
	if got := stopped.Load(); got != 0 {
		t.Fatalf("the drained subscription's handler was handed %d message(s)", got)
	}
}

// A caller that gives its subscription up while the client's connection is down leaves the durable
// free, so another process can take it over: DrainSubscription unsubscribes the handle rather than
// draining it, because a drain begun while the link is down writes no UNSUB and the reconnect
// sends the draining subscription anew, leaving the server reporting the durable push-bound to a
// client that delivers nothing. The server is read from a second client connected to it directly:
// the giving-up client's own reads run over the link under test, and can say nothing while it is
// down.
//
// The giving-up client waits shortReconnectWait between its rounds of reconnect attempts: the
// relay refuses every attempt until the give-up is done, so none can reconnect early.
func TestDrainSubscriptionWhileTheConnectionIsDownLeavesNoPushBindingBehind(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	relay := startRelayProxy(t, uri)
	client, err := bus.ConnectOwningStream([]string{relay.url()}, bus.Answered(t, bus.WithReconnectWait(shortReconnectWait))...)
	if err != nil {
		t.Fatalf("connect through the relay: %v", err)
	}
	defer client.Close()
	direct, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t)...)
	if err != nil {
		t.Fatalf("connect the second client: %v", err)
	}
	defer direct.Close()
	consumer := releaseDurable(t, direct, "released")
	hooked := make(chan struct{}, 8)
	client.AddReconnectHook(func(context.Context, *natsgo.Conn) error {
		hooked <- struct{}{}
		return nil
	})

	var stopped atomic.Int32
	sub := bindCounting(t, client, consumer, &stopped)
	awaitPushBound(t, direct, consumer, true, "the durable to take the subscription's binding")

	relay.refuse.Store(true)
	relay.drop()
	waitFor(t, "the client to start reconnecting", client.Conn.IsReconnecting)
	// The client sees its socket close before the server lets the durable go: a message published
	// while the server still holds it bound is delivered down the dead link, and its redelivery
	// waits out the durable's ack wait. So the probe goes out once the server reads the durable
	// unbound, as the in-flight row below does; the check this test exists for, after the
	// reconnect's resend, is unchanged.
	awaitPushBound(t, direct, consumer, false, "the server to let the durable go once the link dropped")
	publishReleaseProbe(t, direct, "notifications.github.test.released")

	drained, err := client.DrainSubscription(sub)
	if err != nil {
		t.Fatalf("give the subscription up while the connection is down: %v", err)
	}
	// Reported rather than fatal, so a run where the give-up drained instead reaches the server's
	// own answer below and says both what the call returned and what the durable was left as.
	if drained != nil {
		t.Errorf("DrainSubscription returned %p to wait on; an unsubscribe leaves no handle to wait on", drained)
	}

	relay.refuse.Store(false)
	// The reconnect is where a drain would show: nats.go sends every subscription the connection
	// still holds anew, so the checks below read the durable only once that resend has landed.
	awaitHook(t, hooked)
	awaitPushBound(t, direct, consumer, false, "the durable to be left free by the give-up")
	if client.SubOK() {
		t.Fatal("SubOK reports a subscription bound after it was given up")
	}
	if got := stopped.Load(); got != 0 {
		t.Fatalf("the given-up subscription's handler was handed %d message(s) after the reconnect", got)
	}

	awaitPendingForTheNextBind(t, direct, consumer)
	var fresh atomic.Int32
	bindCounting(t, direct, consumer, &fresh)
	testwait.Until(t, "the second client to be handed what was published meanwhile (the last read is how many messages it was handed)", func() (int32, bool) {
		handed := fresh.Load()
		return handed, handed == 1
	})
	if got := stopped.Load(); got != 0 {
		t.Fatalf("the given-up subscription's handler was handed %d message(s)", got)
	}
}

// A link that drops while the drain is still in flight leaves no push binding behind either: the
// drained handle is unsubscribed at the client's disconnect, so the reconnect's resend does not
// find it in the connection's subscription list, and the server reports the durable free for
// another process to take over. This is the second window in which a drain meets a reconnect:
// nats.go keeps a draining subscription in that list until its handler has taken what was
// buffered (checkDrained), and a SUB re-sent for it binds the durable to a client whose handler
// has stopped.
//
// Two levers hold the drain open across the drop, and are what make the row deterministic rather
// than a race with checkDrained. The relay is armed before the give-up, so the drain's UNSUB and
// the flush checkDrained opens with are swallowed: the server never learns of the drain, and the
// binding it reports afterwards is the one the resend leaves. And the handler is held inside its
// delivery, which keeps the subscription's pending count above zero, so checkDrained goes on
// through the reconnect instead of removing the subscription in its first pass after the drop --
// the drop releases its flush at once (clearPendingFlushCalls), and an idle handler would let it
// remove the subscription before the resend and hide the window. The handler is let go only once
// the server has been read.
//
// The server is read from a second client connected to it directly, as the row above does: the
// giving-up client's own reads run over the link under test.
func TestDrainSubscriptionWhileTheDrainIsInFlightLeavesNoPushBindingBehind(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	relay := startRelayProxy(t, uri)
	client, err := bus.ConnectOwningStream([]string{relay.url()}, bus.Answered(t)...)
	if err != nil {
		t.Fatalf("connect through the relay: %v", err)
	}
	defer client.Close()
	direct, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t)...)
	if err != nil {
		t.Fatalf("connect the second client: %v", err)
	}
	defer direct.Close()
	consumer := releaseDurable(t, direct, "released")
	hooked := make(chan struct{}, 8)
	client.AddReconnectHook(func(context.Context, *natsgo.Conn) error {
		hooked <- struct{}{}
		return nil
	})

	handling := make(chan struct{}, 1)
	held := make(chan struct{})
	letGo := sync.OnceFunc(func() { close(held) })
	defer letGo()
	var stopped atomic.Int32
	sub, err := client.Subscribe("", func(msg *natsgo.Msg) {
		stopped.Add(1)
		_ = msg.Ack()
		handling <- struct{}{}
		<-held
	}, natsgo.Bind(bus.Stream, consumer), natsgo.ManualAck())
	if err != nil {
		t.Fatalf("bind the durable: %v", err)
	}
	awaitPushBound(t, direct, consumer, true, "the durable to take the subscription's binding")

	// The handler stays inside this delivery until the checks below have run: nats.go counts a
	// message pending until its handler returns, and a drain ends at the pass that finds nothing
	// pending.
	publishReleaseProbe(t, direct, "notifications.github.test.held")
	testwait.Receive(t, "the handler to be handed the message that holds the drain open", handling)

	relay.arm("UNSUB")
	drained, err := client.DrainSubscription(sub)
	if err != nil {
		t.Fatalf("give the subscription up while the connection is live: %v", err)
	}
	if drained != sub {
		t.Fatalf("DrainSubscription returned %p to wait on, want the drained handle (%p): the give-up took no drain, so no drain was in flight at the drop", drained, sub)
	}
	testwait.Receive(t, "the drain's UNSUB to reach the link, so the drop lands on a drain in flight", relay.swallowed)

	relay.refuse.Store(true)
	relay.drop()
	waitFor(t, "the client to start reconnecting", client.Conn.IsReconnecting)
	// The client sees its socket close before the server lets the durable go: a message published
	// while the server still holds it bound is delivered down the dead link, and its redelivery
	// waits out the durable's ack wait, the server's default 30 s (releaseDurable sets none). So the
	// probe goes out once the server reads the durable unbound; the check this test exists for,
	// after the reconnect's resend, is unchanged.
	awaitPushBound(t, direct, consumer, false, "the server to let the durable go once the link dropped")
	publishReleaseProbe(t, direct, "notifications.github.test.released")

	relay.refuse.Store(false)
	// The reconnect is where the drain shows: nats.go sends every subscription the connection
	// still holds anew, so the checks below read the durable only once that resend has landed.
	awaitHook(t, hooked)
	awaitPushBound(t, direct, consumer, false, "the durable to be left free by the give-up")
	if client.SubOK() {
		t.Fatal("SubOK reports a subscription bound after it was given up")
	}

	letGo()
	waitFor(t, "the drain to end", func() bool { return !drained.IsValid() })
	if got := stopped.Load(); got != 1 {
		t.Fatalf("the given-up subscription's handler was handed %d message(s), want only the one it was held inside", got)
	}

	var fresh atomic.Int32
	bindCounting(t, direct, consumer, &fresh)
	waitFor(t, "the second client to be handed what was published meanwhile", func() bool { return fresh.Load() == 1 })
	if got := stopped.Load(); got != 1 {
		t.Fatalf("the given-up subscription's handler was handed %d message(s) after the drain ended", got)
	}
}

// A caller that gives its subscription up while the client's connection is live still drains it:
// the handle comes back for the caller to wait on, the handler is handed what the client had
// buffered, and the client holds no subscription once the drain ends.
func TestDrainSubscriptionWhileTheConnectionIsLiveStillDrains(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t)...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()
	consumer := releaseDurable(t, client, "released")

	var handled atomic.Int32
	sub := bindCounting(t, client, consumer, &handled)
	awaitPushBound(t, client, consumer, true, "the durable to take the subscription's binding")
	publishReleaseProbe(t, client, "notifications.github.test.released")
	// The drain hands the handler what the client has buffered and nothing new, so the message must
	// be the client's before the drain's UNSUB reaches the server. The consumer's own count of what it
	// delivered does not say so: nats-server counts a delivery (v2.15.1 consumer.go:5809, o.dseq++)
	// before it queues the message for the stream's send loop (:5838, o.outq.send), and a drain whose
	// UNSUB the server takes in between leaves the message off this subscription. So the row waits
	// for the client's own fact: the message queued on the subscription, or already handed over.
	testwait.Until(t, "the subscription to hold the message or to have handed it over", func() (string, bool) {
		queued, _, err := sub.Pending()
		return fmt.Sprintf("%d queued (%v), %d handled", queued, err, handled.Load()), err == nil && queued+int(handled.Load()) >= 1
	})

	drained, err := client.DrainSubscription(sub)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if drained != sub {
		t.Fatalf("DrainSubscription returned %p to wait on, want the handle Subscribe returned (%p)", drained, sub)
	}
	waitFor(t, "the drain to end", func() bool { return !drained.IsValid() })
	if got := handled.Load(); got != 1 {
		t.Fatalf("the drained subscription's handler was handed %d message(s), want the one published before the drain", got)
	}
	if client.SubOK() {
		t.Fatal("SubOK reports a subscription bound after it was drained")
	}
}

// DrainSubscription of a handle a later Subscribe replaced drains and gives up nothing: the
// replacement stays the client's subscription, and a recovery onto a replacement connection binds
// it again.
func TestDrainSubscriptionOfAReplacedSubscriptionKeepsTheReplacement(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t)...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()
	// Two durables, so the replacement's bind does not race the server's release of the binding the
	// replaced handle held.
	replacedDurable := releaseDurable(t, client, "replaced")
	replacementDurable := releaseDurable(t, client, "replacement")

	var first, second atomic.Int32
	replaced := bindCounting(t, client, replacedDurable, &first)
	bindCounting(t, client, replacementDurable, &second)
	if drained, err := client.DrainSubscription(replaced); drained != nil || err != nil {
		t.Fatalf("DrainSubscription of a replaced handle = %p, %v; want nothing drained", drained, err)
	}
	if !client.SubOK() {
		t.Fatal("draining a replaced handle gave up its replacement")
	}

	client.Conn.Close()
	waitFor(t, "the recovery to bind the replacement again", client.SubOK)
	publishReleaseProbe(t, client, "notifications.github.test.replaced")
	waitFor(t, "the replacement to be handed the message", func() bool { return second.Load() == 1 })
	if got := first.Load(); got != 0 {
		t.Fatalf("the replaced subscription's handler was handed %d message(s)", got)
	}
}

// subscribeAbsent subscribes client's JetStream subscription to the durable name before it exists,
// with a handler that counts what it is handed, and requires the bind to fail: the client keeps
// the registration, which a reconnect binds once the durable exists.
func subscribeAbsent(t *testing.T, client *bus.Client, name string, count *atomic.Int32) {
	t.Helper()
	sub, err := client.Subscribe("", func(msg *natsgo.Msg) {
		count.Add(1)
		_ = msg.Ack()
	}, natsgo.Bind(bus.Stream, name), natsgo.ManualAck())
	if err == nil {
		t.Fatalf("bound the durable %s before it existed (%v); the test proves nothing", name, sub)
	}
}

// A subscription whose bind failed, and whose caller gave up its registration, stays unbound
// across a reconnect, in place or onto a connection the client dials to replace a closed one, even
// once the durable it named exists: without the release the client binds the failed registration,
// and the handler its caller gave up takes the durable's deliveries. A later Subscribe on the same
// client binds the durable and is handed what was published meanwhile.
func TestAFailedSubscriptionReleasedIsNotBoundByAReconnect(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		reconnect func(*bus.Client) error
	}{
		{name: "in place", reconnect: func(client *bus.Client) error { return client.Conn.ForceReconnect() }},
		{name: "replaced connection", reconnect: func(client *bus.Client) error {
			client.Conn.Close()
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, uri := startNATS(t)
			client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t)...)
			if err != nil {
				t.Fatalf("connect: %v", err)
			}
			defer client.Close()
			hooked := make(chan struct{}, 8)
			client.AddReconnectHook(func(context.Context, *natsgo.Conn) error {
				hooked <- struct{}{}
				return nil
			})

			var failed atomic.Int32
			subscribeAbsent(t, client, "failed", &failed)
			client.ReleaseFailed("")
			consumer := releaseDurable(t, client, "failed")

			if err := tc.reconnect(client); err != nil {
				t.Fatalf("reconnect: %v", err)
			}
			awaitHook(t, hooked)
			// The restore that would bind the released registration runs before the reconnect hooks,
			// on a reconnect in place (onReconnect) and on a replacement connection
			// (recoverUntilHealthy) alike, and skips a registration with no handler, as every restore
			// does (restoreSubscriptions): what SubOK reads once the hook has reported is final.
			if client.SubOK() {
				t.Fatal("SubOK reports a subscription bound after its failed registration was released")
			}
			publishReleaseProbe(t, client, "notifications.github.test.failed")
			// The durable holds the probe pending, delivered to nobody: no subscriber, the released
			// handler's or another, was handed it.
			info := awaitPendingForTheNextBind(t, client, consumer)
			if info.PushBound {
				t.Fatal("the reconnect bound the released failed registration to the durable")
			}
			if got := failed.Load(); got != 0 {
				t.Fatalf("the failed subscription's handler was handed %d message(s) after the reconnect", got)
			}

			var fresh atomic.Int32
			bindCounting(t, client, consumer, &fresh)
			waitFor(t, "the fresh subscription to be handed the message", func() bool { return fresh.Load() == 1 })
			if !client.SubOK() {
				t.Fatal("SubOK reports the fresh subscription unbound")
			}
			if got := failed.Load(); got != 0 {
				t.Fatalf("the failed subscription's handler was handed %d message(s)", got)
			}
		})
	}
}

// A reconnect that lands after a subscription's bind failed and before its caller gave up the
// registration binds it; ReleaseFailed then gives up the registration and unsubscribes that bound
// handle, so the durable is left free and the handler is handed nothing.
func TestReleaseFailedUnsubscribesWhatARestoreBound(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t)...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()
	hooked := make(chan struct{}, 8)
	client.AddReconnectHook(func(context.Context, *natsgo.Conn) error {
		hooked <- struct{}{}
		return nil
	})

	var failed atomic.Int32
	subscribeAbsent(t, client, "failed", &failed)
	consumer := releaseDurable(t, client, "failed")
	if err := client.Conn.ForceReconnect(); err != nil {
		t.Fatalf("reconnect in place: %v", err)
	}
	awaitHook(t, hooked)
	if !client.SubOK() {
		t.Fatal("the reconnect did not bind the failed registration; the test proves nothing")
	}
	// Wait for the server to apply the restore's bind before releasing it: only once the durable
	// has reported the binding, and then its loss, is the server known to have applied both, so the
	// probe published next stays pending for the fresh bind rather than going to the released
	// handle's deliver inbox and waiting out the consumer's AckWait there.
	awaitPushBound(t, client, consumer, true, "the durable to take the restore's binding")

	client.ReleaseFailed("")
	if client.SubOK() {
		t.Fatal("SubOK reports a subscription bound after its failed registration was released")
	}
	awaitPushBound(t, client, consumer, false, "the durable to lose its subscriber")
	publishReleaseProbe(t, client, "notifications.github.test.failed")
	// The durable holds the probe pending, delivered to nobody: the unsubscribed handle was handed
	// nothing. Nothing binds the durable after the release: no connection event follows, and the
	// registration is given up.
	awaitPendingForTheNextBind(t, client, consumer)
	if got := failed.Load(); got != 0 {
		t.Fatalf("the failed subscription's handler was handed %d message(s)", got)
	}

	var fresh atomic.Int32
	bindCounting(t, client, consumer, &fresh)
	waitFor(t, "the fresh subscription to be handed the message", func() bool { return fresh.Load() == 1 })
}

// ReleaseFailed gives up only a registration whose Subscribe failed: not the one a later Subscribe
// on the subject made and bound, nor the one a Subscribe on another subject was refused beside
// (ErrSubscriptionHeld). The kept subscription is bound again by a recovery onto a replacement
// connection.
func TestReleaseFailedKeepsASubscriptionThatBound(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t)...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()

	var failed, bound atomic.Int32
	subscribeAbsent(t, client, "later", &failed)
	consumer := releaseDurable(t, client, "later")
	bindCounting(t, client, consumer, &bound)
	client.ReleaseFailed("")
	if !client.SubOK() {
		t.Fatal("ReleaseFailed gave up a later Subscribe's bound subscription")
	}
	const other = "notifications.github.test.other"
	if _, err := client.Subscribe(other, func(*natsgo.Msg) {}); !errors.Is(err, bus.ErrSubscriptionHeld) {
		t.Fatalf("subscribe on another subject: %v, want %v", err, bus.ErrSubscriptionHeld)
	}
	client.ReleaseFailed(other)
	if !client.SubOK() {
		t.Fatal("ReleaseFailed of a refused subject gave up the held subscription")
	}

	client.Conn.Close()
	waitFor(t, "the recovery to bind the kept subscription again", client.SubOK)
	publishReleaseProbe(t, client, "notifications.github.test.later")
	waitFor(t, "the kept subscription to be handed the message", func() bool { return bound.Load() == 1 })
	if got := failed.Load(); got != 0 {
		t.Fatalf("the failed subscription's handler was handed %d message(s)", got)
	}
}

// DrainSubscription after the client replaced its connection drains the handle the client bound
// on the new connection, the one delivering, rather than the handle Subscribe returned, which went
// with the closed connection: the drain answers no error and the durable loses its subscriber.
// No recovery binds the drained registration again, and a later Subscribe binds the durable afresh
// and is handed what was published meanwhile.
func TestDrainSubscriptionDrainsTheHandleARestoreBound(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t)...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Close()
	consumer := releaseDurable(t, client, "drained")
	hooked := make(chan struct{}, 8)
	client.AddReconnectHook(func(context.Context, *natsgo.Conn) error {
		hooked <- struct{}{}
		return nil
	})
	var stopped atomic.Int32
	sub := bindCounting(t, client, consumer, &stopped)

	client.Conn.Close()
	awaitHook(t, hooked)
	waitFor(t, "the recovery to bind the registration again", client.SubOK)
	if sub.IsValid() {
		t.Fatal("the handle Subscribe returned is still valid after its connection closed; the test proves nothing")
	}
	// Wait for the server to apply the recovery's bind before draining it, so the drain's release
	// of the binding below is one the server has something to apply it to.
	awaitPushBound(t, client, consumer, true, "the durable to take the recovery's binding")

	drained, err := client.DrainSubscription(sub)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if drained == nil || drained == sub {
		t.Fatalf("DrainSubscription drained %p, want the handle the recovery bound, not the one Subscribe returned (%p)", drained, sub)
	}
	waitFor(t, "the drain to end", func() bool { return !drained.IsValid() })
	awaitPushBound(t, client, consumer, false, "the durable to lose its subscriber")

	client.Conn.Close()
	awaitHook(t, hooked)
	// The restore that would bind the drained registration again runs before the reconnect hooks
	// (recoverUntilHealthy), and skips a registration with no handler (restoreSubscriptions): what
	// SubOK reads once the hook has reported is final.
	if client.SubOK() {
		t.Fatal("SubOK reports a subscription bound after it was drained")
	}
	publishReleaseProbe(t, client, "notifications.github.test.drained")
	// The durable holds the probe pending, delivered to nobody: no subscriber, the drained
	// handler's or another, was handed it.
	info := awaitPendingForTheNextBind(t, client, consumer)
	if info.PushBound {
		t.Fatal("the recovery bound the drained registration to the durable again")
	}
	if got := stopped.Load(); got != 0 {
		t.Fatalf("the drained subscription's handler was handed %d message(s)", got)
	}

	var fresh atomic.Int32
	bindCounting(t, client, consumer, &fresh)
	waitFor(t, "the fresh subscription to be handed the message", func() bool { return fresh.Load() == 1 })
	if got := stopped.Load(); got != 0 {
		t.Fatalf("the drained subscription's handler was handed %d message(s)", got)
	}
}
