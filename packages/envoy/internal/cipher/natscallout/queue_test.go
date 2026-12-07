//go:build unix

package natscallout

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/cipher/config"
	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// slowIntrospect answers each session's token after wait, giving up when ctx ends, as a broker
// whose database is slow does.
func slowIntrospect(wait time.Duration, sessions ...*session) Deps {
	answer := introspector(sessions...)
	return Deps{Introspect: func(ctx context.Context, token string) (oauthwire.Introspection, error) {
		select {
		case <-ctx.Done():
			return oauthwire.Introspection{}, ctx.Err()
		case <-time.After(wait):
		}
		return answer(ctx, token)
	}}
}

// connectAll connects every session at once and answers each one's error and how long its connect
// took, in the order of sessions.
func connectAll(t *testing.T, url string, sessions []*session) ([]error, []time.Duration) {
	t.Helper()
	errs := make([]error, len(sessions))
	took := make([]time.Duration, len(sessions))
	var wait sync.WaitGroup
	for index, s := range sessions {
		wait.Add(1)
		go func() {
			defer wait.Done()
			began := time.Now()
			nc, err := connectSession(t, url, s, nil)
			took[index], errs[index] = time.Since(began), err
			if err == nil {
				nc.Close()
			}
		}()
	}
	wait.Wait()
	return errs, took
}

func sessionsNamed(t *testing.T, prefix string, n int) []*session {
	t.Helper()
	sessions := make([]*session, n)
	for index := range sessions {
		sessions[index] = newSession(t, fmt.Sprintf("%s_%d", prefix, index), 15*time.Minute)
	}
	return sessions
}

// The budget starts at delivery, not when a decision slot opens, and the histogram includes
// the wait. Two 710 ms introspections leave less than the minimum time to decide; two 700 ms
// introspections would leave exactly the minimum.
func TestTheBudgetCountsTheTimeARequestWaitsForASlot(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	url := testnats.StartWithCallout(t, keys)
	sessions := sessionsNamed(t, "ses_queued", 3)
	start := time.Now()
	fake := clocktest.New(start)
	const introspectionTime = 710 * time.Millisecond
	registry := metrics.New()
	introspect := introspector(sessions...)
	var asked atomic.Int32
	deps := Deps{
		Clock:   fake,
		Metrics: NewMetrics(registry),
		Introspect: func(ctx context.Context, token string) (oauthwire.Introspection, error) {
			asked.Add(1)
			if err := fake.Sleep(ctx, introspectionTime); err != nil {
				return oauthwire.Introspection{}, err
			}
			return introspect(ctx, token)
		},
	}
	service := startTuned(t, url, keys, deps, Decide, replicaSlots(1))
	// If an assertion fails, expire the requests before Close waits for their goroutines.
	t.Cleanup(func() { fake.Advance(decideBudget) })

	results := make(chan []error, 1)
	go func() {
		errs, _ := connectAll(t, url, sessions)
		results <- errs
	}()
	fake.AwaitArmedAt(t, "first introspection", start.Add(introspectionTime))
	testwait.Until(t, "two requests waiting for the slot", func() (int64, bool) {
		n := service.waiting.Load()
		return n, n == 2
	})
	fake.Advance(introspectionTime)
	fake.AwaitArmedAt(t, "second introspection", start.Add(2*introspectionTime))
	fake.Advance(introspectionTime)
	refused := testwait.Until(t, "a budget refusal or a third introspection", func() (int, bool) {
		n := refusedFor(t, registry, labelBudget)
		return n, n > 0 || asked.Load() >= 3
	})
	require.Equal(t, 1, refused, "the third request started introspection instead of being refused under budget")

	errs := testwait.Receive(t, "three client results", results)
	admitted, denied := 0, 0
	for _, err := range errs {
		if err == nil {
			admitted++
		} else {
			require.ErrorIs(t, err, nats.ErrAuthorization)
			denied++
		}
	}
	require.Equal(t, 2, admitted, "the requests that fit their budget were not admitted: %v", errs)
	require.Equal(t, 1, denied, "the request that spent its budget waiting was not refused: %v", errs)

	// The answer goes out before the histogram update. Close waits for all three updates.
	service.Close()
	text := scrape(t, registry)
	for line := range strings.Lines(text) {
		if value, ok := strings.CutPrefix(line, "broker_nats_callout_seconds_sum "); ok {
			sum, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
			require.NoError(t, err)
			require.InDelta(t, 3.55, sum, 1e-9, "total decision time from delivery on the replica clock")
			return
		}
	}
	t.Fatalf("scrape did not contain broker_nats_callout_seconds_sum:\n%s", text)
}

// holdingDecision holds the decision for holder's token until release, even if its budget ends.
func holdingDecision(holder *session) (decide decideFunc, entered <-chan struct{}, release func()) {
	signal, gate := make(chan struct{}), make(chan struct{})
	decide = func(ctx context.Context, deps Deps, services []config.NATSService, req Request) (Decision, error) {
		if req.Token == holder.token {
			close(signal)
			<-gate
		}
		return Decide(ctx, deps, services, req)
	}
	return decide, signal, sync.OnceFunc(func() { close(gate) })
}

// A waiting request is refused when its budget ends, even if the holder ignores cancellation.
// The client error alone could be the hub's own timeout, so its log must show the replica's
// budget refusal before the gate opens.
func TestAWaitingRequestIsRefusedWhenItsBudgetIsSpent(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	server, url := startDebugCalloutServer(t, keys)
	holder, waiter := newSession(t, "ses_stuck", 15*time.Minute), newSession(t, "ses_waiting", 15*time.Minute)
	start := time.Now()
	fake := clocktest.New(start)
	deps := Deps{Clock: fake, Introspect: introspector(holder, waiter)}
	decide, entered, release := holdingDecision(holder)
	service := startTuned(t, url, keys, deps, decide, replicaSlots(1))
	t.Cleanup(release)

	held := connectSessionInBackground(t, url, holder)
	testwait.Receive(t, "holder entered the decision slot", entered)
	waited := connectSessionInBackground(t, url, waiter)
	testwait.Until(t, "one request waiting for the slot", func() (int64, bool) {
		n := service.waiting.Load()
		return n, n == 1
	})
	fake.AwaitArmedCountAt(t, "holder and waiter budgets", start.Add(decideBudget), 2)
	fake.Advance(decideBudget)
	require.ErrorIs(t, testwait.Receive(t, "waiter's client result", waited), nats.ErrAuthorization,
		"the request behind a stuck slot was not refused")
	reason := budgetRefusal("the wait for a decision slot").Reason
	read := testwait.Until(t, "the hub reads the budget refusal or gives up", func() (int, bool) {
		n := hubReadRefusals(server, reason)
		return n, n > 0 || hubGaveUps(server) > 0
	})
	require.Equal(t, 1, read, "the hub gave up instead of reading the replica's budget refusal")
	release()
	testwait.Receive(t, "holder's client result after release", held)
}

// A request that spends its budget waiting for a slot is refused naming the wait, without
// introspecting its token. Keep the holder blocked until that refusal is counted so the
// waiter's reason is the first recorded; Close writes it if no tick did.
func TestABudgetSpentWaitingForASlotNamesTheWait(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	url := testnats.StartWithCallout(t, keys)
	holder, waiter := newSession(t, "ses_holder", 15*time.Minute), newSession(t, "ses_waiter", 15*time.Minute)
	start := time.Now()
	fake := clocktest.New(start)
	var asked atomic.Int32
	introspect := introspector(holder, waiter)
	log := &logtest.Buffer{}
	registry := metrics.New()
	deps := Deps{
		Clock:   fake,
		Log:     slog.New(slog.NewTextHandler(log, nil)),
		Metrics: NewMetrics(registry),
		Introspect: func(ctx context.Context, token string) (oauthwire.Introspection, error) {
			if token == waiter.token {
				asked.Add(1)
			}
			return introspect(ctx, token)
		},
	}
	decide, entered, release := holdingDecision(holder)
	service := startTuned(t, url, keys, deps, decide, replicaSlots(1))
	t.Cleanup(release)

	held := connectSessionInBackground(t, url, holder)
	testwait.Receive(t, "holder entered the decision slot", entered)
	waited := connectSessionInBackground(t, url, waiter)
	testwait.Until(t, "one request waiting for the slot", func() (int64, bool) {
		n := service.waiting.Load()
		return n, n == 1
	})
	fake.AwaitArmedCountAt(t, "holder and waiter budgets", start.Add(decideBudget), 2)
	fake.Advance(decideBudget)
	require.ErrorIs(t, testwait.Receive(t, "waiter's client result", waited), nats.ErrAuthorization)
	testwait.Until(t, "the waiter's refusal counted for metrics and reporting", func() (int, bool) {
		n := refusedFor(t, registry, labelBudget)
		// The metric updates first. Wait for the tally too, so the holder's later budget
		// refusal cannot take the first detail in the report.
		counted := service.answer.refusals.count(labelBudget)
		return n, n == 1 && (counted == 1 || strings.Contains(log.String(), "budget="))
	})
	release()
	testwait.Receive(t, "holder's client result after release", held)
	service.Close()
	require.Contains(t, log.String(), "budget=")
	require.Contains(t, log.String(), "budget at the wait for a decision slot", "no refusal named the wait:\n%s", log.String())
	require.Zero(t, asked.Load(), "the broker was asked about a token whose wait had spent its budget:\n%s", log.String())
}

// A request past the waiting bound is refused within half a second, naming the bound.
// The hub must read the replica's refusal while the slot and queue remain full; its own
// timeout would not prove that the replica refused the request.
func TestARequestPastTheWaitingBoundIsRefusedAtOnce(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	server, url := startDebugCalloutServer(t, keys)
	holder, extra := newSession(t, "ses_holder", 15*time.Minute), newSession(t, "ses_extra", 15*time.Minute)
	waiters := sessionsNamed(t, "ses_waiting", 2)
	log := &logtest.Buffer{}
	registry := metrics.New()
	start := time.Now()
	deps := Deps{
		Clock:      clocktest.New(start),
		Introspect: introspector(append([]*session{holder, extra}, waiters...)...),
		Log:        slog.New(slog.NewTextHandler(log, nil)),
		Metrics:    NewMetrics(registry),
	}
	decide, entered, release := holdingDecision(holder)
	service := startTuned(t, url, keys, deps, decide, replicaSlots(1), replicaWaitingBound(2))
	t.Cleanup(release)

	held := connectSessionInBackground(t, url, holder)
	testwait.Receive(t, "holder entered the decision slot", entered)
	results := make(chan []error, 1)
	go func() {
		errs, _ := connectAll(t, url, waiters)
		results <- errs
	}()
	testwait.Until(t, "both waiters waiting for the slot", func() (int64, bool) {
		n := service.waiting.Load()
		return n, n == int64(len(waiters))
	})

	var err error
	var took time.Duration
	testwait.Returns(t, "extra client's refusal", func() {
		began := time.Now()
		_, err = connectSession(t, url, extra, nil)
		took = time.Since(began)
	})
	require.ErrorIs(t, err, nats.ErrAuthorization, "the request past the waiting bound was admitted after %s", took)
	require.Less(t, took, 500*time.Millisecond, "the request past the waiting bound was answered after %s: it waited rather than being refused at once", took)
	reason := waitingRefusal(2).Reason
	read := testwait.Until(t, "the hub reads the waiting-bound refusal or gives up", func() (int, bool) {
		n := hubReadRefusals(server, reason)
		return n, n > 0 || hubGaveUps(server) > 0
	})
	require.Equal(t, 1, read, "the hub gave up instead of reading the replica's waiting-bound refusal")
	require.EqualValues(t, len(waiters), service.waiting.Load(), "the queued requests stopped waiting before release")
	release()
	require.NoError(t, testwait.Receive(t, "holder's client result", held), "the slot's holder was refused")
	for index, err := range testwait.Receive(t, "both waiters' client results", results) {
		require.NoError(t, err, "waiter %d of the bound was refused", index)
	}
	service.Close()
	require.Equal(t, 1, refusedFor(t, registry, labelWaitingBound), "the refusal was not counted under its label")
	require.Contains(t, log.String(), labelWaitingBound+"=1", "the refusal was not in the broker's log:\n%s", log.String())
	require.Contains(t, log.String(), "2 requests already wait for a decision slot", "the refusal did not name the bound:\n%s", log.String())
}

// A request past both bounds goes unanswered and is counted immediately, but logged at most
// once a minute. The hub's give-up lines distinguish drops from replica refusals. The metric
// and tally must count the second drop before the clock advances to test the log interval.
func TestARequestPastBothBoundsIsDroppedCountedAndLoggedOnceAMinute(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	server, url := startQuickDebugCalloutServer(t, keys)
	start := time.Now()
	fake := clocktest.New(start)
	dropped := newSession(t, "ses_dropped", 15*time.Minute)
	var asked atomic.Int32
	introspect := introspector(dropped)
	log := &logtest.Buffer{}
	registry := metrics.New()
	deps := Deps{
		Introspect: func(ctx context.Context, token string) (oauthwire.Introspection, error) {
			asked.Add(1)
			return introspect(ctx, token)
		},
		Log:     slog.New(slog.NewTextHandler(log, nil)),
		Clock:   fake,
		Metrics: NewMetrics(registry),
	}
	service := startTuned(t, url, keys, deps, Decide, replicaWaitingBound(0), replicaRefusingBound(0), replicaLiveness(20*time.Millisecond, 10*time.Second))

	const dropLine = "dropped authorization requests"
	countLines := func() int { return strings.Count(log.String(), dropLine) }
	countHeld := func() int64 {
		return service.answer.dropped.count(dropLabels[dropPastBounds])
	}
	first := connectSessionInBackground(t, url, dropped)
	testwait.Until(t, "first drop counted and logged", func() ([2]int, bool) {
		drops, lines := droppedFor(t, registry, dropPastBounds), countLines()
		return [2]int{drops, lines}, drops == 1 && lines == 1
	})
	require.Contains(t, log.Lines(dropLine), "past_bounds=1")
	second := connectSessionInBackground(t, url, dropped)
	testwait.Until(t, "second drop counted and held for the next report", func() ([2]int64, bool) {
		drops, held := droppedFor(t, registry, dropPastBounds), countHeld()
		return [2]int64{int64(drops), held}, drops == 2 && held == 1
	})
	for _, result := range []<-chan error{first, second} {
		require.ErrorIs(t, testwait.Receive(t, "dropped client's result", result), nats.ErrAuthorization,
			"the hub admitted a client whose request was dropped")
	}
	gaveUp := testwait.Until(t, "the hub gives up on both drops", func() (int, bool) {
		n := hubGaveUps(server)
		return n, n >= 2
	})
	require.Equal(t, 2, gaveUp)

	fake.Advance(59 * time.Second)
	service.report(false)
	require.Equal(t, 1, countLines(), "the reporter logged a second drop line before a minute passed:\n%s", log.String())
	require.EqualValues(t, 1, countHeld(), "the second drop left the tally before a minute passed")
	fake.Advance(2 * time.Second)
	testwait.Until(t, "the second drop reported after a minute", func() (string, bool) {
		lines := log.Lines(dropLine)
		return lines, strings.Count(lines, dropLine) == 2 && strings.Count(lines, "past_bounds=1") == 2
	})
	require.Zero(t, asked.Load(), "the broker was asked about a dropped request")
	require.Zero(t, service.waiting.Load(), "a dropped request is still counted waiting")
	require.Zero(t, service.refusing.Load(), "a dropped request is still counted being refused")
}

// connectSessionInBackground lets the test act on the request before the client gets its answer.
func connectSessionInBackground(t *testing.T, url string, s *session) <-chan error {
	t.Helper()
	result := make(chan error, 1)
	go func() {
		nc, err := connectSession(t, url, s, nil)
		if err == nil {
			nc.Close()
		}
		result <- err
	}()
	return result
}

// deliveryHold is one replica's delivery hold (replicaHoldDelivery): made before the replica and
// handed to it, so a hold reaches no other replica. Until the test arms it every delivery passes;
// once armed, each delivery of a request reports on entered and waits there, before the request's
// budget starts, until release, which lets every held delivery and every later one through. A test
// registers release with t.Cleanup after it starts the service, so the release runs before the
// service's own Close, which waits for the held delivery, on every path, a failed assertion's
// included.
type deliveryHold struct {
	armed   atomic.Bool
	entered chan struct{}
	gate    chan struct{}
	once    sync.Once
}

func newDeliveryHold() *deliveryHold {
	return &deliveryHold{entered: make(chan struct{}, 64), gate: make(chan struct{})}
}

func (h *deliveryHold) arm() { h.armed.Store(true) }

// release lets every held delivery through, and every later one; a second call does nothing.
func (h *deliveryHold) release() { h.once.Do(func() { close(h.gate) }) }

// hold is the replica's hook (replicaSettings.holdDelivery), run at the start of each delivery.
func (h *deliveryHold) hold() {
	if !h.armed.Load() {
		return
	}
	select {
	case <-h.gate:
		return
	default:
	}
	select {
	case <-h.gate:
		return
	case h.entered <- struct{}{}:
	}
	<-h.gate
}

// A connected replica drains its subscription so it can answer every request already routed
// to it. Keep delivery held until the drain starts: unsubscribing instead would drop the two
// buffered requests.
func TestAClosingReplicaAnswersTheRequestsItHolds(t *testing.T) {
	t.Parallel()
	hold := newDeliveryHold()
	keys := testnats.NewCalloutKeys(t)
	url := testnats.StartWithCallout(t, keys)
	sessions := sessionsNamed(t, "ses_held", 3)
	service := startTuned(t, url, keys, Deps{Introspect: introspector(sessions...)}, Decide, replicaHoldDelivery(hold))
	t.Cleanup(hold.release)
	hold.arm()

	results := make(chan []error, 1)
	go func() {
		errs, _ := connectAll(t, url, sessions)
		results <- errs
	}()
	testwait.Receive(t, "first delivery held", hold.entered)
	// Pending counts the request at the hold too: nats.go takes a message off the subscription's
	// pending count only once its callback returns.
	testwait.Until(t, "all three requests held by the subscription", func() (int, bool) {
		pending, _, err := service.sub.Pending()
		require.NoError(t, err)
		return pending, pending == len(sessions)
	})
	closed := make(chan struct{})
	go func() {
		service.Close()
		close(closed)
	}()
	testwait.Until(t, "the closing replica draining", func() (bool, bool) {
		draining := service.sub.IsDraining()
		return draining, draining
	})
	hold.release()
	testwait.Receive(t, "the replica's Close to return", closed)
	errs := testwait.Receive(t, "three client results", results)
	for index, err := range errs {
		require.NoError(t, err, "session %d was refused: the closing replica dropped the request it held", index)
	}
}

// A replica closed while reconnecting must unsubscribe, not drain. A drain keeps the subscription
// in the connection so nats.go sends it again on reconnect; when the drain ends, it removes the
// subscription only on the client side. The hub would then route requests to a replica with no
// subscriber while its decisions finish. Keep the first decision held while new clients connect
// so they prove the closing replica left the group before its decisions finished.
func TestAReplicaClosedWhileReconnectingStaysOutOfTheGroup(t *testing.T) {
	t.Parallel()
	hold := newDeliveryHold()
	keys := testnats.NewCalloutKeys(t)
	server, url := startQuickCalloutServer(t, keys)
	recorder := newRedialRecorder()
	probes := sessionsNamed(t, "ses_probe", 20)
	sessions := sessionsNamed(t, "ses_after", 20)
	deps := Deps{Introspect: introspector(append(probes, sessions...)...)}
	deciding, gate := make(chan struct{}), make(chan struct{})
	entered := sync.OnceFunc(func() { close(deciding) })
	release := sync.OnceFunc(func() { close(gate) })
	closing := startTuned(t, url, keys, deps, func(ctx context.Context, deps Deps, services []config.NATSService, req Request) (Decision, error) {
		entered()
		<-gate
		return Decide(ctx, deps, services, req)
	}, replicaHoldDelivery(hold), replicaRedialWait(recorder.take))
	t.Cleanup(hold.release)
	t.Cleanup(release)
	hold.arm()

	staying := startTuned(t, url, keys, deps, Decide, replicaRedialWait(recorder.take))
	holdOneProbe(t, url, probes, closing.sub, hold)

	server.Stop(t)
	awaitStatus(t, "both replicas reconnecting", nats.RECONNECTING, closing.conn, staying.conn)
	closed := make(chan struct{})
	go func() {
		closing.Close()
		close(closed)
	}()
	valid := testwait.Until(t, "the closing replica unsubscribed or draining", func() (bool, bool) {
		valid := closing.sub.IsValid()
		return valid, !valid || closing.sub.IsDraining()
	})
	require.False(t, valid, "the closing replica drained its subscription while reconnecting instead of unsubscribing")
	server.Start(t)
	require.NoError(t, staying.Ready(testwait.Context(t)))
	awaitStatus(t, "the closing replica reconnected", nats.CONNECTED, closing.conn)
	require.NoError(t, closing.conn.FlushWithContext(testwait.Context(t)))
	require.False(t, closing.sub.IsValid(), "the closing replica retained its authorization subscription across reconnect")
	hold.release()
	testwait.Receive(t, "the released request entered its decision", deciding)

	requireEachAdmittedWithin(t, url, sessions, time.Second, "after the hub returned", "the closing replica took its request")
	release()
	testwait.Receive(t, "the closing replica's Close to return", closed)
}

// If a replica reconnects during a drain, nats.go sends the draining subscription again. When
// the drain ends, nats.go removes it only on the client side. Close must close the connection
// before waiting for decisions, or the hub keeps routing to a replica with no subscriber.
// Keep delivery held until the reconnect and flush confirm the hub saw the subscription again.
// New clients must be admitted while the first decision remains held.
func TestAReplicaThatReconnectsWhileItDrainsLeavesTheGroup(t *testing.T) {
	t.Parallel()
	hold := newDeliveryHold()
	keys := testnats.NewCalloutKeys(t)
	server, url := startQuickCalloutServer(t, keys)
	recorder := newRedialRecorder()
	long := newSession(t, "ses_long", 15*time.Minute)
	probes := sessionsNamed(t, "ses_probe", 20)
	sessions := sessionsNamed(t, "ses_after", 20)
	deps := Deps{Introspect: introspector(append(append(probes, sessions...), long)...)}
	decide, deciding, release := holdingDecision(long)
	closing := startTuned(t, url, keys, deps, decide, replicaHoldDelivery(hold), replicaRedialWait(recorder.take))
	t.Cleanup(hold.release)
	t.Cleanup(release)
	// The closing replica is the only one in the group yet, so it takes this request.
	connectSessionInBackground(t, url, long)
	testwait.Receive(t, "the closing replica entered the first decision", deciding)
	staying := startTuned(t, url, keys, deps, Decide, replicaRedialWait(recorder.take))
	hold.arm()

	holdOneProbe(t, url, probes, closing.sub, hold)

	closed := make(chan struct{})
	go func() {
		closing.Close()
		close(closed)
	}()
	testwait.Until(t, "the closing replica draining", func() (bool, bool) {
		draining := closing.sub.IsDraining()
		return draining, draining
	})
	server.Stop(t)
	awaitStatus(t, "both replicas reconnecting", nats.RECONNECTING, closing.conn, staying.conn)
	server.Start(t)
	require.NoError(t, staying.Ready(testwait.Context(t)))
	awaitStatus(t, "the closing replica reconnected", nats.CONNECTED, closing.conn)
	require.NoError(t, closing.conn.FlushWithContext(testwait.Context(t)))
	hold.release()
	testwait.Until(t, "the closing replica's drain to end", func() (bool, bool) {
		valid := closing.sub.IsValid()
		return valid, !valid
	})

	requireEachAdmittedWithin(t, url, sessions, time.Second, "after the drain ended", "the hub routed its request to the closing replica")
	awaitStatus(t, "the closing connection to close while its first decision is held", nats.CLOSED, closing.conn)
	release()
	testwait.Receive(t, "the closing replica's Close to return", closed)
}

func awaitStatus(t *testing.T, what string, want nats.Status, conns ...*nats.Conn) {
	t.Helper()
	states := make([]nats.Status, len(conns))
	testwait.Until(t, what, func() ([]nats.Status, bool) {
		all := true
		for i, conn := range conns {
			states[i] = conn.Status()
			all = all && states[i] == want
		}
		return states, all
	})
}

func requireEachAdmittedWithin(t *testing.T, url string, sessions []*session, bound time.Duration, when, why string) {
	t.Helper()
	for _, s := range sessions {
		var err error
		var took time.Duration
		testwait.Returns(t, s.id+"'s admission "+when, func() {
			began := time.Now()
			_, err = connectSession(t, url, s, nil)
			took = time.Since(began)
		})
		require.NoError(t, err, "%s was refused %s: %s", s.id, when, why)
		require.Less(t, took, bound, "%s waited %s to be admitted", s.id, took)
	}
}

// holdOneProbe connects one client at a time until the hub routes one to the closing replica,
// whose hold reports it on entered before any decision can start. A probe whose connect ends
// without reaching the hold went to the staying replica, and the loop goes on to the next one,
// whether that replica admitted it or the hub refused it first: what the test needs here is one
// request held, and the sessions after the hub returns are what it asserts admitted. Each reading
// takes the hold's report first, since a held probe's client is refused by the hub's own timeout
// once it has waited that long, and a reading that comes late can find both.
func holdOneProbe(t *testing.T, url string, probes []*session, sub *nats.Subscription, hold *deliveryHold) {
	t.Helper()
	for _, probe := range probes {
		result := connectSessionInBackground(t, url, probe)
		held := testwait.Until(t, probe.id+" held by the closing replica or answered without it", func() (bool, bool) {
			select {
			case <-hold.entered:
				return true, true
			default:
			}
			select {
			case <-result:
				return false, true
			default:
				return false, false
			}
		})
		if held {
			break
		}
	}
	pending, _, err := sub.Pending()
	require.NoError(t, err)
	require.Positive(t, pending, "the closing replica was routed no request to hold")
}

// Close must wait for the delivery callback to return before waiting for its decisions, or it
// could miss the decision the callback is about to start. This is the replica's first request,
// so no earlier hub clock reading can make it drop the request as late.
func TestCloseWaitsForTheRequestItWasDeliveringWhenItUnsubscribed(t *testing.T) {
	t.Parallel()
	hold := newDeliveryHold()
	keys := testnats.NewCalloutKeys(t)
	server, url := startQuickCalloutServer(t, keys)
	held := newSession(t, "ses_held", 15*time.Minute)
	var started, finished atomic.Int32
	// No event shows Close waiting on its wait group. A Close that skips waiting for delivery
	// can return before the test releases it; give the decision a second of its own latency so
	// the decision still cannot finish first if Close returns just after release.
	const closeWaitsMargin = time.Second
	deps := Deps{Introspect: introspector(held)}
	service := startTuned(t, url, keys, deps, func(ctx context.Context, deps Deps, services []config.NATSService, req Request) (Decision, error) {
		started.Add(1)
		defer finished.Add(1)
		testwait.Pause(closeWaitsMargin)
		return Decide(ctx, deps, services, req)
	}, replicaHoldDelivery(hold))
	t.Cleanup(hold.release)
	hold.arm()
	connectSessionInBackground(t, url, held)
	testwait.Receive(t, "the request held in delivery", hold.entered)

	server.Stop(t)
	awaitStatus(t, "the replica reconnecting", nats.RECONNECTING, service.conn)
	closed := make(chan int32, 1)
	go func() {
		service.Close()
		closed <- finished.Load()
	}()
	testwait.Until(t, "the closing replica unsubscribed", func() (bool, bool) {
		valid := service.sub.IsValid()
		return valid, !valid
	})
	hold.release()
	require.EqualValues(t, 1, testwait.Receive(t, "Close to return", closed),
		"Close returned before the decision of the request it was delivering ended (%d started)", started.Load())
}

// A request the hub has already given up on is dropped without a decision, and the broker is never
// asked about its token, whatever this broker's wall clock reads against the hub's: the drop reads
// how long the hub has waited from the hub's own clock (hubClock), never from the broker's. In each
// row a live request is decided and admitted, and a request held past its lifetime is dropped. The
// held one is held before it reaches the subscription, as a replica whose delivery goroutine fell
// behind holds what it has not reached; an earlier request from the same hub shows the replica the
// hub's clock, which is how it sees the hold. The replica times both requests on a fake clock that
// reads the wall clock plus what the test adds (clocktest.Held), and Deps.Now reads that plus the
// row's skew, so the hold's seven seconds pass on the replica's clock by an advance, not a sleep.
// Each row's hub has the short authorization timeout (startQuickCalloutServer), since the late
// client is refused by the hub's own timeout by design. The drop is counted under its reason, and
// logged.
//
// Each row fails a drop that reads the broker's wall clock against the hub's expiry, each on one of
// its two requests. Three seconds ahead, that drop reads the live request as given up on, refuses
// it and fails the first step. Thirty seconds behind, it reads the request held seven seconds as
// live, asks the broker about it and admits it. Three seconds behind would fail nothing: seven
// seconds on the hub is past the expiry even read three seconds late, and a hold short enough to
// read as live then is one the hub's clock reads inside the two seconds the drop allows
// (hubWholeSeconds), within a second of either side by where the hub's seconds fall, so no hold
// separates the two every run. Thirty seconds is inside the minute a connection proof's issue time
// may be off this broker's clock (ciphertoken.ProofClockSkew), so the live request's proof is
// accepted.
func TestARequestTheHubHasGivenUpOnIsDroppedWhateverTheBrokersClockReads(t *testing.T) {
	t.Parallel()
	for name, skew := range map[string]time.Duration{
		"the broker 3 s ahead of the hub": 3 * time.Second,
		"the broker 30 s behind the hub":  -30 * time.Second,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			hold := newDeliveryHold()
			keys := testnats.NewCalloutKeys(t)
			_, url := startQuickCalloutServer(t, keys)
			fake := clocktest.Held()
			live, late := newSession(t, "ses_live", 15*time.Minute), newSession(t, "ses_late", 15*time.Minute)
			var asked atomic.Int32
			introspect := introspector(live, late)
			log := &logtest.Buffer{}
			registry := metrics.New()
			deps := Deps{
				Introspect: func(ctx context.Context, token string) (oauthwire.Introspection, error) {
					asked.Add(1)
					return introspect(ctx, token)
				},
				Log:     slog.New(slog.NewTextHandler(log, nil)),
				Metrics: NewMetrics(registry),
				Clock:   fake,
				Now:     func() time.Time { return fake.Now().Add(skew) },
			}
			service := startTuned(t, url, keys, deps, Decide, replicaHoldDelivery(hold))
			t.Cleanup(hold.release)

			admitted := connectSessionInBackground(t, url, live)
			require.NoError(t, testwait.Receive(t, "the live client's admission", admitted),
				"a live request was not admitted with the broker's clock %s off the hub's:\n%s", skew, log.String())
			require.EqualValues(t, 1, asked.Load(), "the live request was not decided")

			hold.arm()
			refused := connectSessionInBackground(t, url, late)
			testwait.Receive(t, "the late request held in delivery", hold.entered)
			// Advance beyond the hub's authorization timeout and its whole-second allowance.
			fake.Advance(7 * time.Second)
			hold.release()
			testwait.Returns(t, "the replica's Close to return", service.Close)
			testwait.Receive(t, "the reporter to finish its final report", service.reported)
			require.Contains(t, scrape(t, registry), `broker_nats_callout_dropped_total{reason="hub_gave_up"} 1`,
				"the drop was not counted under its reason:\n%s", log.String())
			require.Contains(t, log.String(), "hub_gave_up=1", "the drop was not logged")
			require.EqualValues(t, 1, asked.Load(), "the broker was asked about a request the hub had given up on:\n%s", log.String())
			require.ErrorIs(t, testwait.Receive(t, "the late client's refusal", refused), nats.ErrAuthorization,
				"the hub admitted a client whose request it had given up on")
		})
	}
}

// scrape is registry's whole Prometheus text, as the broker's metrics port serves it.
func scrape(t *testing.T, registry *metrics.Registry) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	registry.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return recorder.Body.String()
}

// nats.go drops requests past the pending limit before the replica can deliver them. The
// pending_limit metric must count those drops while delivery is still held, proving the
// running replica reads the subscription's own drop count.
func TestARequestDroppedPastThePendingLimitIsCounted(t *testing.T) {
	t.Parallel()
	hold := newDeliveryHold()
	keys := testnats.NewCalloutKeys(t)
	_, url := startQuickCalloutServer(t, keys)
	registry := metrics.New()
	startTuned(t, url, keys, Deps{Metrics: NewMetrics(registry)}, Decide,
		replicaWaitingBound(0), replicaRefusingBound(0), replicaLiveness(20*time.Millisecond, 10*time.Second), replicaHoldDelivery(hold))
	t.Cleanup(hold.release)
	hold.arm()

	connect := func() { _, _ = nats.Connect(url, nats.NoReconnect(), nats.Timeout(5*time.Second)) }
	go connect()
	testwait.Receive(t, "the first delivery occupying the pending limit", hold.entered)
	go connect()
	go connect()
	testwait.Until(t, "both requests past the pending limit counted", func() (int, bool) {
		drops := droppedFor(t, registry, dropPendingLimit)
		return drops, drops == 2
	})
	hold.release()
}
