package bus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/clock"
)

// callbacks are what the client tells each of its connections to report its events to. nats.go
// runs them one at a time, in the order of the events, on the connection's own dispatcher
// goroutine. noteConnection records the connected flag and the advertised payload limit;
// connectionChanged wakes callers waiting on the event. Disconnect hooks run in place
// (onDisconnect); the reconnect's subscriptions and hooks run on a goroutine of the client's
// (queueReconnect).
func (c *Client) callbacks() connectCallbacks {
	return connectCallbacks{
		reconnected:  c.queueReconnect,
		disconnected: c.onDisconnect,
		closed:       c.onClosed,
		asyncErr:     c.onAsyncError,
		state:        c.noteConnection,
	}
}

// queueReconnect takes a connection event of nc - its connect or its reconnect in place -
// reports it to the callers waiting on one (connectionChanged), records what must be recorded in
// step with nats.go's own callbacks (countConnectionEvent) and hands the work of it (onReconnect)
// to a goroutine of the client's, which works through the events one at a time and in the order
// they were reported. It is wired as the reconnect callback, which nats.go runs on the
// connection's dispatcher goroutine, the one goroutine every callback of that connection runs
// on: restoring the subscriptions and running the hooks there would hold the next disconnect
// behind them, and the connected flag, which the callbacks keep, would read up for as long as the
// hooks took. The flag is still moved on that goroutine alone (noteConnection), so a set and the
// clear of a later disconnect keep nats.go's own order, and this callback returns before the
// event's work begins.
//
// The event is reported here, on the callback goroutine and before the work is queued, so a
// publish waiting for the reconnect goes on without waiting for the re-subscribe and the hooks,
// or for the reconnect's log line, which options hands to the connection's writer once this
// callback has returned and which that writer writes on a goroutine of its own (callbackLines).
func (c *Client) queueReconnect(nc *nats.Conn) {
	c.connectionChanged()
	c.countConnectionEvent(nc)
	c.reconnectQueueMu.Lock()
	c.reconnectQueue = append(c.reconnectQueue, nc)
	running := c.reconnectRunning
	c.reconnectRunning = true
	c.reconnectQueueMu.Unlock()
	if running {
		return
	}
	c.runEventWork(c.workThroughReconnects)
}

// countConnectionEvent records a connection event of nc that the client's own state must take in
// the order nats.go reports it, before the work of the event is queued: the hooks are due for it,
// the publish denials and the refusal of the core subscription are the connection's past, the core
// subscription is recorded as sent on this session (sentOn, sentReconnects), and a refusal of
// what nats.go re-sent is reported after this callback and marks the subscription again
// (onAsyncError, where the order keeps the mark from outliving its refusal). It reads the NATS
// reconnect count before taking the client's locks, so a stalled write cannot hold up a publish's
// reads of the connection, the JetStream context or the denial record through those locks.
//
// nc is the connection already in c.Conn, reconnected in place, and the JetStream context taken
// from it keeps working, so neither field is reassigned here. A callback nats.go delivers late
// for a connection the client has since replaced is no event of the client's: the replacement
// was its own (ensureConnWithContext). A client that has stopped records nothing: its connection
// is the drain's or the close's.
func (c *Client) countConnectionEvent(nc *nats.Conn) {
	if c.stopped() {
		return
	}
	reconnects := reconnectsOf(nc)
	c.mu.Lock()
	defer c.mu.Unlock()
	if nc != c.Conn || c.stopped() {
		return
	}
	c.markHooksDueLocked()
	// The session this reconnect replaced is the one the server reported its publish refusals
	// on, and the publishes they answered are over; this session's grant is read again from its
	// own refusals.
	c.clearPublishDenials()
	// nats.go has re-sent every subscription, so a refusal the server made of the core one before
	// is past: this server may grant it.
	c.subscriptionsMu.Lock()
	core := &c.subscriptions[coreSubscription]
	core.refused = false
	core.sentOn, core.sentReconnects = nc, reconnects
	c.subscriptionsMu.Unlock()
}

// workThroughReconnects runs onReconnect for each connection event queued, oldest first, and
// returns once the queue is empty. One runs at a time: an event queued while this one works is
// taken by this goroutine rather than by one of its own.
func (c *Client) workThroughReconnects() {
	for {
		c.reconnectQueueMu.Lock()
		if len(c.reconnectQueue) == 0 {
			c.reconnectRunning = false
			c.reconnectQueueMu.Unlock()
			return
		}
		nc := c.reconnectQueue[0]
		c.reconnectQueue[0] = nil
		c.reconnectQueue = c.reconnectQueue[1:]
		c.reconnectQueueMu.Unlock()
		c.onReconnect(nc)
	}
}

// onClosed is wired as the ClosedCB callback, for nc, the connection that closed, and written, the
// channel nc's writer closes once it has written the close's lines. It reports the
// connection event (ConnectionChanged) and launches recovery in a background goroutine so the NATS
// library callback returns immediately, one eventWork counts (runEventWork), and then records the
// close as handled, with written (closeHandled), so the close of a failed start waits for that
// recovery and for those lines too (closeSettled).
func (c *Client) onClosed(nc *nats.Conn, written <-chan struct{}) {
	if c.closedHook != nil {
		c.closedHook()
	}
	c.connectionChanged()
	c.runEventWork(c.recover)
	c.closeHandled(nc, written)
}

// onConnect is the ConnectedCB of a client that connects in the background
// (WithConnectInBackground): nats.go has connected the connection the constructor returned for the
// first time, and has sent the core subscriptions made before it. It is a connection event as a
// reconnect in place is, so the work of it binds the JetStream subscription made before it and
// runs the reconnect hooks, an owning client's ensure of the stream first (ensureStreamOn), on the
// client's own goroutine (queueReconnect). nats.go runs it once per connection, and the client
// never installs a second connection before this one has connected (ensureConnWithContext), so it
// marks the end of the wait only for c.Conn, here on the callback goroutine: a caller waiting for
// the first connection waits for nats.go's connect, not for the hooks.
func (c *Client) onConnect(nc *nats.Conn) {
	c.mu.Lock()
	if nc == c.Conn {
		c.awaitingConnection = false
	}
	c.mu.Unlock()
	c.queueReconnect(nc)
}

// onReconnect is a connection event's work: the subscriptions the connection lost are bound
// again and the reconnect hooks are run for it. It runs on the client's own goroutine, never on
// nats.go's callback goroutine (queueReconnect), and one event's work at a time. The event
// itself was reported before this work began (queueReconnect), so a publish waiting for the
// reconnect went on without waiting for the re-subscribe and the hooks below.
func (c *Client) onReconnect(nc *nats.Conn) {
	// A reconnect after the client stopped belongs to a process that is shutting down: closeStopped
	// closes the connection, or leaves it to the drain when the reconnect came before Drain stopped
	// the client.
	if c.stopped() {
		c.closeStopped(nc)
		return
	}
	pending, restoreErr := c.restoreSubscriptions()
	if errors.Is(restoreErr, errStopped) {
		// Stopped between the check above and the re-subscribe: same as that branch.
		c.closeStopped(nc)
		return
	}
	if restoreErr != nil {
		c.log().Error("envoy nats resubscribe failed", slog.String("name", c.name), slog.String("error", restoreErr.Error()))
	}
	// Drain stops the client before it takes the subscriptions to drain them, so a stop can land
	// while restoreSubscriptions runs. The drain then owns the subscriptions and the connection, and
	// a hook would only rewatch state the drain is about to close, as recover's attempt skips them.
	if c.stopped() {
		return
	}
	// The hooks run whatever the restore returned: the state they move holds no subscription, and a
	// registration the restore could not bind, a JetStream one whose durable another connection
	// holds bound among them, would otherwise leave that state unmoved until the registration binds.
	hookErr := c.rewatch()
	if hookErr != nil {
		// A failure after the stop is the stop: a shutdown that began while a hook ran closed what
		// the hook was reading through. recover reports that case the same way, with the error kept
		// on the line in case a real failure coincided with the stop.
		if c.stopped() {
			c.log().Info("envoy nats reconnect hooks cancelled", slog.String("name", c.name), slog.String("error", hookErr.Error()))
			return
		}
		// A run its connection's loss cancelled is superseded, not failed: the hooks stay due, and
		// the reconnect or the recovery that replaces the connection runs them again. It is still
		// the stall's ERROR once the hooks have been uncovered for RepairGrace (reportSuperseded).
		if errors.Is(hookErr, errRunSuperseded) {
			c.reportSuperseded(hookErr)
			hookErr = nil
		} else {
			c.reportHookFailure(hookErr)
		}
	}
	// The recovery binds what the restore left unbound, a registration it left to its bind in flight
	// should that bind fail, and runs the hooks again after a failed run; until the next connection
	// event nothing else does either. The restore's binds are never under the run's context
	// (whileConnected): a bind it cancelled would race the server's release of a push-bound durable,
	// which refuses the next bind with "consumer is already bound to a subscription".
	if pending || restoreErr != nil || hookErr != nil {
		c.runEventWork(c.recover)
	}
}

// closeStopped closes nc, the connection a reconnect callback reports once the client has stopped:
// nats.go has re-sent the subscriptions a drain is draining, and nothing will drain them now, so
// the connection is closed rather than hand deliveries to a process that is exiting. A reconnect
// that came before Drain stopped the client is the drain's: nats.go can run its callback only once
// the drain is under way, and by then the drain itself is draining what nats.go re-sent, so closing
// there would cut off the deliveries still in their handlers.
func (c *Client) closeStopped(nc *nats.Conn) {
	c.mu.Lock()
	// A callback reports at least one reconnect, and a client stopped by Close alone leaves the
	// count at 0, so only a reconnect Drain counted at its stop matches.
	reconnectedBeforeTheDrain := nc == c.Conn && nc.Stats().Reconnects == c.drainedReconnects
	c.mu.Unlock()
	if !reconnectedBeforeTheDrain {
		nc.Close()
	}
}

// AddReconnectHook registers recovery for state that is attached to NATS but not represented by
// Client subscriptions, such as KV watchers. After each connection event, a reconnect in place or a
// connection the client dials to replace a closed one, a run of the hooks on the client's connection
// begins that covers it, whatever restoring the subscriptions returned. A run covers every event
// counted before it began, so an event that lands between runs gets a run of its own and a burst of
// events that land before one begins gets one. Runs take turns, never two at once, and a run that
// fails is run again by a recovery, the only way an event gets a second run. No run is on nats.go's
// callback goroutine (onReconnect, recover), so a hook may ask the server and wait for its answer;
// a disconnect's hooks may run while it waits, and a hook that then fails leaves the hooks due.
//
// A hook is given the run's context (whileConnected), which ends when conn leaves CONNECTED or the
// client stops, and waits on nothing past it: it makes each request it can under it, and waits for
// one nats.go gives no context (the legacy bucket lookup, a previous watcher's consumer delete)
// only until it ends. A request sent on a connection that then drops gets no answer, and one that
// waited out its own bound (10 s for most) there would keep the next reconnect's run behind this
// one (TestASecondReconnectRunsItsHooksWithoutWaitingOutTheFirstRunsRequest). A hook whose context
// has ended returns, with the context's error or its request's.
func (c *Client) AddReconnectHook(hook func(ctx context.Context, conn *nats.Conn) error) {
	if hook == nil {
		return
	}
	c.reconnectHooksMu.Lock()
	c.reconnectHooks = append(c.reconnectHooks, hook)
	c.reconnectHooksMu.Unlock()
}

// AddDisconnectHook registers what state attached to NATS, such as a KV watcher's cache, does when
// the client's connection is lost. nats.go reconnects forever and keeps a watcher's subscription
// open through the outage, so the watcher never ends and nothing else says its cache has stopped
// following the bucket. The hooks run on every disconnect of the client's connection, in the order
// they were added, on nats.go's callback goroutine and so before the reconnect hooks of the
// reconnect that follows, and at once: no reconnect hook holds that goroutine (queueReconnect).
// A hook returns at once: it runs inside that callback.
func (c *Client) AddDisconnectHook(hook func()) {
	if hook == nil {
		return
	}
	c.reconnectHooksMu.Lock()
	c.disconnectHooks = append(c.disconnectHooks, hook)
	c.reconnectHooksMu.Unlock()
}

// onDisconnect is wired as the DisconnectedErrCB callback, which hands its log line to the
// connection's writer once this has returned: it reports the connection event
// (ConnectionChanged), so that a publish waiting for the connection reads it again, and then runs
// the disconnect hooks.
func (c *Client) onDisconnect() {
	c.connectionChanged()
	c.reconnectHooksMu.Lock()
	hooks := slices.Clone(c.disconnectHooks)
	c.reconnectHooksMu.Unlock()
	for _, hook := range hooks {
		hook()
	}
}

// AddDrainHook registers an end Drain gives to state attached to NATS that the client does not
// subscribe for itself, such as KV watchers, while the connection still carries requests. Drain
// runs each hook once, in the order they were added, after the delivery subscriptions have drained
// or run out their share of the timeout, and before the connection's own drain, with ctx ending at
// Drain's deadline, or as soon as the connection is lost, with ErrConnectionLost as its cause. A
// drain of a connection that is reconnecting runs every hook on a context that has already ended
// that way, then closes the connection at once, since nothing it sent would reach the server.
//
// The connection's own drain cannot end a KV watcher cleanly. nats.go deletes the ordered
// consumer it created for the watcher once it has removed the watcher's subscription
// (checkDrained), so the connection's drain, which waits only for its subscriptions, reaches its
// publishes, refuses the delete as "connection draining" or closes under it, depending on the
// scheduler. A hook that stops the watcher sends that delete itself, as a request it waits for.
func (c *Client) AddDrainHook(hook func(ctx context.Context)) {
	if hook == nil {
		return
	}
	c.reconnectHooksMu.Lock()
	c.drainHooks = append(c.drainHooks, hook)
	c.reconnectHooksMu.Unlock()
}

// ErrConnectionLost is the cause of a drain hook's context (context.Cause) when the connection
// was lost while the hooks ran. nats.go then refuses a request with the reconnect buffer off
// ("outbound buffer limit exceeded"), and a request already sent gets no answer, so what a hook
// had still to ask the server is left to the server: an ordered consumer whose interest is gone is
// deleted by its inactive threshold.
var ErrConnectionLost = errors.New("bus: the connection was lost during the drain")

// runDrainHooks runs the drain hooks one after another on conn, each bounded by deadline, a moment
// on the client's clock (WithClock) whose deadline a call into nats.go still reads
// (clock.WithShownDeadline), and by conn staying connected. A connection already lost ends the
// base context before the deadline contexts are built from it, so every hook finds it ended on
// every clock: on a fake or held clock, the shown deadline's context learns of a later end of its
// parent only on a goroutine.
func (c *Client) runDrainHooks(conn *nats.Conn, deadline time.Time) {
	c.reconnectHooksMu.Lock()
	hooks := slices.Clone(c.drainHooks)
	c.reconnectHooksMu.Unlock()
	if len(hooks) == 0 {
		return
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	lost := conn.StatusChanged(nats.DISCONNECTED, nats.RECONNECTING, nats.CLOSED)
	defer conn.RemoveStatusListener(lost)
	if !conn.IsConnected() {
		cancel(ErrConnectionLost)
	}
	ctx, cancelDeadline := c.ownClock().WithDeadline(ctx, deadline)
	defer cancelDeadline()
	ctx, cancelShown := clock.WithShownDeadline(ctx)
	defer cancelShown()
	go func() {
		select {
		case _, ok := <-lost:
			if ok {
				cancel(ErrConnectionLost)
			}
		case <-ctx.Done():
		}
	}()
	for _, hook := range hooks {
		hook(ctx)
	}
}

// rewatch runs the reconnect hooks on the current connection while they are due (hooksDue), one
// run at a time: a caller that finds a run in progress waits for it to end, then runs the hooks only
// if they are still due. A run that succeeds covers the connection events counted when it began, so
// an event during the run leaves the hooks due for one more. It keeps what HookStall reports: the
// error of a run that failed, and the clearing of the stall by a run that covered every event
// counted since. A run superseded by its connection's loss or the client's stop (errRunSuperseded)
// is neither: it keeps no error and covers nothing, so the hooks stay due and the run the next
// connection event brings moves every piece of state again, whatever this one moved before it was
// cancelled.
func (c *Client) rewatch() error {
	c.rewatchMu.Lock()
	defer c.rewatchMu.Unlock()
	c.mu.Lock()
	conn, events := c.Conn, c.connEvents
	due := events != c.hookedEvents
	c.mu.Unlock()
	if !due {
		return nil
	}
	if err := c.runReconnectHooks(conn); err != nil {
		if errors.Is(err, errRunSuperseded) {
			return err
		}
		c.mu.Lock()
		c.lastHookErr = err
		c.mu.Unlock()
		return err
	}
	c.mu.Lock()
	c.hookedEvents = events
	// The run succeeded, so every failure before it is past, whether or not an event landed while
	// it was under way: an error kept here would name a fault this run repaired, and /healthz
	// reports it beside the stall.
	c.lastHookErr = nil
	if c.connEvents == events {
		c.hooksDueSince = time.Time{}
	} else {
		// An event landed while the run was under way, so the hooks are due again for it. Its
		// stall begins here rather than at the event, which this run was already past when it was
		// counted: that is within one run of the event's own time, which a bound of a minute
		// (RepairGrace) tolerates, and it keeps the stall measured from a point the hooks have
		// certainly not covered.
		c.hooksDueSince = c.now()
	}
	c.mu.Unlock()
	return nil
}

// hooksDue reports whether a connection event has yet to be covered by a run of the reconnect hooks
// that succeeded. It still reads true while the run covering the event is in progress, so a caller
// that acts on it goes through rewatch, which decides under its lock.
func (c *Client) hooksDue() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connEvents != c.hookedEvents
}

// reportHookFailure reports err, the error of a run of the reconnect hooks that failed with the
// client still running, by how long the hooks have been uncovered rather than by the fact that one
// run failed: the recovery runs them again with backoff, so a failure the next run repairs is a
// WARN, and only a stall that has reached RepairGrace, where nothing is repairing the state behind
// the hooks, is an operator's ERROR. The stall is on the line either way, so the WARN says how
// close the outage is to that point.
func (c *Client) reportHookFailure(err error) {
	stall, _ := c.HookStall()
	// One call for both lines, so an attribute added later goes on the WARN and the ERROR alike.
	// The AWS log-metric filter reads the level and the words of the ERROR message alone
	// (infra/aws/rendering/metricfilters.go, reconnect-hooks-stalled): neither the WARN line nor
	// any attribute. An operator's own filter may match the rest, so neither line is rewritten here.
	level, msg := slog.LevelWarn, "envoy nats reconnect hook failed; it is retried"
	if stall >= RepairGrace {
		level, msg = slog.LevelError, "envoy nats reconnect hooks have not succeeded"
	}
	c.log().Log(context.Background(), level, msg,
		slog.String("name", c.name),
		slog.String("error", err.Error()),
		slog.Int64("stall_ms", stall.Milliseconds()))
}

// reportSuperseded reports err, the error of a run its connection's loss or the client's stop
// superseded (errRunSuperseded). That is no failure of the hooks, so it is an INFO line, until the
// hooks have been uncovered for RepairGrace or longer: then it is the stall's ERROR all the same
// (reportHookFailure), since a link that drops during every run supersedes every run, and the
// paging alarm reads only that ERROR (infra/aws/rendering/metricfilters.go,
// reconnect-hooks-stalled). A stall reached by superseded runs alone pages as one reached by
// failed runs does (TestSupersededRunsPastTheRepairGraceRaiseTheStallError).
func (c *Client) reportSuperseded(err error) {
	if stall, _ := c.HookStall(); stall >= RepairGrace {
		c.reportHookFailure(err)
		return
	}
	c.log().Info("envoy nats reconnect hooks superseded by a newer connection event", slog.String("name", c.name), slog.String("error", err.Error()))
}

// runReconnectHooks runs the reconnect hooks on conn, one after another, under a context that ends
// when conn leaves CONNECTED or the client stops (whileConnected). A run whose context ended, or
// whose connection is not CONNECTED when its hooks return, is superseded (errRunSuperseded),
// whatever its hooks returned: a hook may have moved its state before the cancel, or swallowed the
// cancel and returned nil, so the run covers nothing and every hook runs again on the connection
// that replaces this one (rewatch).
func (c *Client) runReconnectHooks(conn *nats.Conn) error {
	c.reconnectHooksMu.Lock()
	hooks := slices.Clone(c.reconnectHooks)
	c.reconnectHooksMu.Unlock()
	ctx, cancel := c.whileConnected(conn)
	defer cancel()
	var hookErr error
	for _, hook := range hooks {
		if hookErr = hook(ctx, conn); hookErr != nil {
			break
		}
	}
	if err := runSuperseded(ctx, conn); err != nil {
		return errors.Join(err, hookErr)
	}
	return hookErr
}

// RunEnded reports whether the reconnect hooks' run that gave a hook ctx and conn is over: its
// context (whileConnected) ended, or conn is not CONNECTED. It is the one rule for that, which
// runSuperseded and every hook that decides on its own whether a failure is a failure read, so the
// two cannot disagree. The status is read beside the context because the context is cancelled by
// a goroutine of its own: nats.go sets RECONNECTING before that goroutine hears of it, and a
// request made in between fails at once ("outbound buffer limit exceeded", the bus buffers nothing
// while it reconnects), so a hook can see that failure while the context still reads live
// (TestARunWhoseConnectionLeftConnectedIsSuperseded).
func RunEnded(ctx context.Context, conn *nats.Conn) bool {
	return ctx.Err() != nil || conn == nil || conn.Status() != nats.CONNECTED
}

// runSuperseded is the errRunSuperseded of a run that is over (RunEnded), naming why, and nil for
// a run that is not.
func runSuperseded(ctx context.Context, conn *nats.Conn) error {
	if !RunEnded(ctx, conn) {
		return nil
	}
	if ctx.Err() != nil {
		return fmt.Errorf("%w: %w", errRunSuperseded, context.Cause(ctx))
	}
	return fmt.Errorf("%w: %w", errRunSuperseded, errRunConnectionLost)
}

// errRunConnectionLost is the cause of a run's context (context.Cause) when its connection left
// CONNECTED during the run, and errRunStopped when the client stopped. errRunSuperseded marks a
// run either one ended: no failure of the hooks, so it keeps no error, logs no WARN and leaves the
// hooks due for the run that replaces it (rewatch, onReconnect, recoverUntilHealthy).
var (
	errRunConnectionLost = errors.New("bus: the connection the reconnect hooks ran on left CONNECTED")
	errRunStopped        = errors.New("bus: the client stopped while the reconnect hooks ran")
	errRunSuperseded     = errors.New("bus: the run of the reconnect hooks was superseded")
)

// whileConnected is the context of one run of the reconnect hooks on conn: it ends when conn
// leaves CONNECTED (a disconnect, a reconnect after it, a drain or a close), at once when conn is
// not CONNECTED as the run begins, or when the client stops. nats.go answers no request sent on a
// connection that then drops, and fails none of them at the drop (it clears its waiting requests
// only at a close), so a request under this context is what lets a run end when its connection is
// gone rather than at the request's own bound.
func (c *Client) whileConnected(conn *nats.Conn) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(context.Background())
	if conn == nil {
		cancel(errRunConnectionLost)
		return ctx, func() {}
	}
	lost := conn.StatusChanged(nats.DISCONNECTED, nats.RECONNECTING, nats.CLOSED, nats.DRAINING_SUBS, nats.DRAINING_PUBS)
	if conn.Status() != nats.CONNECTED {
		cancel(errRunConnectionLost)
	}
	go func() {
		defer conn.RemoveStatusListener(lost)
		select {
		case _, ok := <-lost:
			if ok {
				cancel(errRunConnectionLost)
			}
		case <-c.stopCh:
			cancel(errRunStopped)
		case <-ctx.Done():
		}
	}()
	return ctx, func() { cancel(nil) }
}

// recover attempts to restore the NATS connection and every recoverable subscription after a
// CLOSED state, a failed re-subscribe or a failed run of the reconnect hooks. One runs at a time: a
// caller that finds one running starts none, so the running one looks again once it has cleared its
// flag, and a failure that lands as it ends is not left to the next connection event.
func (c *Client) recover() {
	for atomic.CompareAndSwapInt32(&c.recovering, 0, 1) {
		c.recoverUntilHealthy()
		atomic.StoreInt32(&c.recovering, 0)
		if c.stopped() || (c.subscriptionsHealthy() && !c.hooksDue()) {
			return
		}
	}
}

const (
	// recoveryFirstBackoff is the wait on the client's clock after a recovery's first failed
	// attempt (recoverUntilHealthy); each failed attempt after it doubles the wait up to
	// recoveryMaxBackoff.
	recoveryFirstBackoff = time.Second
	// recoveryMaxBackoff caps the doubling back-off between failed recovery attempts
	// (recoverUntilHealthy).
	recoveryMaxBackoff = 30 * time.Second
)

// recoverUntilHealthy retries, with backoff on the client's clock (WithClock), until the
// connection, every subscription and the reconnect hooks are current, or the client stops.
func (c *Client) recoverUntilHealthy() {
	// The dial retries a lost server for up to ten attempts; the stop cancels it, so a recovery
	// ends at Close or Drain instead of outliving the client.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-c.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()

	backoff := recoveryFirstBackoff
	for attempt := 1; ; attempt++ {
		if c.stopped() {
			c.log().Info("envoy nats recovery cancelled", slog.String("name", c.name))
			return
		}
		if c.subscriptionsHealthy() && !c.hooksDue() {
			c.log().Info("envoy nats recovery: already healthy", slog.String("name", c.name))
			return
		}
		c.log().Info("envoy nats recovery attempt", slog.String("name", c.name), slog.Int("attempt", attempt))
		// failure names what the attempt's own step broke on, the dial or the restore, and is
		// logged at ERROR with the attempt. A failed run of the hooks is reported by its stall
		// instead (reportHookFailure), so it is kept apart from err here and joined only for the
		// loop's control flow: hooks still due means the attempt was not healthy.
		failure := "envoy nats recovery reconnect failed"
		pending := false
		var hookErr error
		err := c.ensureConnWithContext(ctx)
		if err == nil {
			failure = "envoy nats recovery resubscribe failed"
			pending, err = c.restoreSubscriptions()
			// The hooks move onto a connection they have not reached whatever the restore returned,
			// as onReconnect runs them, and only while they are due: a registration that cannot bind, a
			// JetStream one whose durable another connection holds bound among them, keeps the restore
			// failing, attempt after attempt, while the hooks' state is already current. A run
			// onReconnect has in progress is waited for, never joined by a second.
			if !c.stopped() {
				hookErr = c.rewatch()
			}
		}
		attemptErr := errors.Join(err, hookErr)
		// A failure after the stop is the stop: the dial it cancelled, a subscription the drain
		// closed, a connection it refused to install. None of them is a recovery failure, but the
		// error stays on the line in case a real one coincided with the stop.
		if c.stopped() {
			if attemptErr != nil {
				c.log().Info("envoy nats recovery cancelled", slog.String("name", c.name), slog.String("error", attemptErr.Error()))
			} else {
				c.log().Info("envoy nats recovery cancelled", slog.String("name", c.name))
			}
			return
		}
		if attemptErr == nil && !pending {
			c.log().Info("envoy nats recovery successful", slog.String("name", c.name), slog.Int("attempt", attempt))
			return
		}
		// A registration left to its bind in flight is no failure: the restore logged it at INFO,
		// and the next attempt finds it bound or binds it.
		if err != nil {
			c.log().Error(failure, slog.String("name", c.name), slog.Int("attempt", attempt), slog.String("error", err.Error()))
		}
		if hookErr != nil {
			if errors.Is(hookErr, errRunSuperseded) {
				c.reportSuperseded(hookErr)
			} else {
				c.reportHookFailure(hookErr)
			}
		}
		backoffEnded := c.ownClock().NewTimer(backoff)
		select {
		case <-c.stopCh:
			backoffEnded.Stop()
			c.log().Info("envoy nats recovery cancelled", slog.String("name", c.name))
			return
		case <-backoffEnded.C():
		}
		backoff = min(backoff*2, recoveryMaxBackoff)
	}
}

// subscriptionsHealthy reports whether the client holds a connection nats.go has not closed
// (connOpen, which holds no lock of the client's across its status read) and every registered
// subscription is bound to a valid handle.
func (c *Client) subscriptionsHealthy() bool {
	connOK := c.connOpen()
	c.subscriptionsMu.Lock()
	defer c.subscriptionsMu.Unlock()
	for _, subscription := range c.subscriptions {
		if subscription.handler != nil && (subscription.active == nil || !subscription.active.IsValid()) {
			return false
		}
	}
	return connOK
}

// restoreSubscriptions binds again every registered subscription the connection lost, and reports
// apart from its error whether it left one pending: a registration whose bind is in flight is that
// bind's, which installs it when it ends. Nothing failed there, so it is logged at INFO, and the
// caller's recovery binds the registration should that bind fail.
func (c *Client) restoreSubscriptions() (pending bool, err error) {
	c.mu.Lock()
	conn, js := c.Conn, c.js
	c.mu.Unlock()
	c.subscriptionsMu.Lock()
	// Drain collects the subscriptions to drain under subscriptionsMu after stopping the client, so
	// a recovery that reaches here after it re-subscribes nothing.
	if c.stopped() {
		c.subscriptionsMu.Unlock()
		return false, errStopped
	}
	// Every subscription is attempted, so one that cannot be restored leaves the others delivering: a
	// listener waiting out the task that holds its durable has an unbound JetStream subscription
	// beside a core role lane that is already a member of its machine's queue group.
	var errs []error
	var restoring []*recoverableSubscription
	var pendingSubjects []string
	for index := range c.subscriptions {
		subscription := &c.subscriptions[index]
		// A reconnect in place leaves a subscription valid: nats.go has already re-sent its SUB, so
		// it delivers as it did. Unsubscribing it to bind again would race the server's release of
		// the consumer's push binding, which refuses the new bind while it still sees the old one.
		// One on a replaced connection is invalid and is bound again. A registration its caller
		// ended (DrainSubscription) is no longer here to bind, which is how a caller that must not
		// be re-attached says so: Dispatch's delivery intake gives its registration up at a
		// connection event, since neither branch here can tell a holder that has lost its durable
		// from one that should go on delivering through the outage.
		if subscription.handler == nil || subscription.active.IsValid() {
			continue
		}
		// A registration whose bind is in flight - the bind of its caller's Subscribe or
		// SubscribeCore (registerSubscription), or another restore's - is that bind's: a second bind
		// beside it could leave the registration bound twice.
		if subscription.binding != nil {
			pendingSubjects = append(pendingSubjects, subscription.subject)
			continue
		}
		subscription.binding = make(chan struct{})
		// The bind sends the subscription anew, on a connection that may grant it.
		subscription.refused = false
		subscription.sentOn, subscription.sentReconnects = conn, reconnectsOf(conn)
		restoring = append(restoring, subscription)
	}
	registrations := make([]recoverableSubscription, len(restoring))
	for index, subscription := range restoring {
		registrations[index] = *subscription
	}
	c.subscriptionsMu.Unlock()
	for _, subject := range pendingSubjects {
		c.log().Info("envoy nats resubscribe left to the bind in flight", slog.String("name", c.name), slog.String("subject", subject))
	}
	for index, subscription := range restoring {
		c.log().Info("envoy nats resubscribing", slog.String("name", c.name), slog.String("subject", registrations[index].subject))
		sub, err := bind(registrations[index], conn, js)
		if err := c.endBind(subscription, sub, err, false); err != nil {
			errs = append(errs, err)
		}
	}
	return len(pendingSubjects) > 0, errors.Join(errs...)
}
