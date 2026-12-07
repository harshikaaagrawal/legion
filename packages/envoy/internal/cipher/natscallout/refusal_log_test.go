//go:build unix

package natscallout

import (
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// noCredentialReason is the refusal Decide sends when a connection presents no credential.
const noCredentialReason = "no credential this hub admits"

// writeGate holds a writer's writes, as a reader that stops reading holds the writes of whatever
// writes to it: the broker's stdout when the reader of the pod's log pipe falls behind (the
// deliver comment's "a log line is a write, which can block"), and a metrics server's write when a
// scrape client stops reading. A write that calls hold waits until release, and the first one
// marks the gate entered, which awaitHeld waits for.
type writeGate struct {
	entered  chan struct{}
	once     sync.Once
	released chan struct{}
}

func newWriteGate() *writeGate {
	return &writeGate{entered: make(chan struct{}), released: make(chan struct{})}
}

// hold marks the gate entered and waits until it is released.
func (g *writeGate) hold() {
	g.once.Do(func() { close(g.entered) })
	<-g.released
}

// release lets every held write through, and every later one.
func (g *writeGate) release() { close(g.released) }

// awaitHeld waits for the first write to reach the gate.
func (g *writeGate) awaitHeld(t *testing.T, what string) {
	t.Helper()
	testwait.Receive(t, what, g.entered)
}

// stalledLog is a log sink whose writes the gate holds once stalled is set.
type stalledLog struct {
	*writeGate
	stalled atomic.Bool
}

func newStalledLog() *stalledLog {
	return &stalledLog{writeGate: newWriteGate()}
}

func (l *stalledLog) Write(p []byte) (int, error) {
	if l.stalled.Load() {
		l.hold()
	}
	return len(p), nil
}

// awaitStuck waits until a write has reached the stalled log and waits there: the reporter's,
// since nothing else of the service writes to its log.
func (l *stalledLog) awaitStuck(t *testing.T) {
	t.Helper()
	l.awaitHeld(t, "the reporter's write to the stalled log")
}

// startWithStalledLog starts the service with a text logger whose writes stall when the test
// sets the log's stalled flag.
func startWithStalledLog(t *testing.T, url string, keys testnats.CalloutKeys, deps Deps, options ...replicaOption) (*stalledLog, *Service) {
	t.Helper()
	log := newStalledLog()
	deps.Log = slog.New(slog.NewTextHandler(log, nil))
	return log, startWithStalledLogger(t, url, keys, deps, log, options...)
}

// startWithStalledLogger also serves tests that wrap the text handler to observe log calls.
// The reporter ticks every 10 ms unless an option changes it. Cleanup releases the log before
// the service closes, so Close can wait for the reporter's last line.
func startWithStalledLogger(t *testing.T, url string, keys testnats.CalloutKeys, deps Deps, log *stalledLog, options ...replicaOption) *Service {
	t.Helper()
	service := startTuned(t, url, keys, deps, Decide, append([]replicaOption{replicaLiveness(10*time.Millisecond, 10*time.Second)}, options...)...)
	t.Cleanup(log.release)
	return service
}

// stallWithALine stalls log and puts the reporter's write on it: one refusal, which the reporter
// owes a line, and then a wait until that line's write is stuck. What the test does next it does
// with the reporter blocked in its write.
func stallWithALine(t *testing.T, server *testnats.Server, url string, log *stalledLog, reason string) {
	t.Helper()
	log.stalled.Store(true)
	requireRefusedAtOnce(t, server, url, "first", reason)
	log.awaitStuck(t)
}

// requireRefusedAtOnce connects once with no credential. The client's error and elapsed time
// show it heard a refusal promptly; the debug hub's log since the connect shows who refused it.
// The log is read from where it stood before the connect, since the hub only appends whole lines
// to it, so a test that refuses many clients reads each line once.
func requireRefusedAtOnce(t *testing.T, server *testnats.Server, url, which, reason string) {
	t.Helper()
	before := len(server.Log())
	began := time.Now()
	nc, err := nats.Connect(url, nats.NoReconnect(), nats.Timeout(5*time.Second))
	took := time.Since(began)
	if err == nil {
		nc.Close()
	}
	require.ErrorIs(t, err, nats.ErrAuthorization, "the %s connection holding no credential was not refused (after %s)", which, took)
	require.Less(t, took, 500*time.Millisecond, "the %s refusal was heard after %s, not within half a second", which, took)
	read := testwait.Until(t, "the hub to read the "+which+" refusal or give up", func() (int, bool) {
		since := server.Log()[before:]
		n := hubReadRefusalsIn(since, reason)
		return n, n > 0 || hubGaveUpsIn(since) > 0
	})
	require.Equal(t, 1, read, "the hub did not read exactly one %s refusal with reason %q", which, reason)
	require.Zero(t, hubGaveUpsIn(server.Log()[before:]), "the hub gave up on the %s refusal", which)
}

// requireHoldsNothing requires that, within half a second, the replica holds no request: none
// waiting for a decision slot, none counted against the refusing bound and no slot taken. The
// heartbeat takes a slot for an instant each tick, so the slots are read until they read empty. A
// refusal whose goroutine waits on the log holds one of these for as long as the log stalls.
func requireHoldsNothing(t *testing.T, service *Service) {
	t.Helper()
	began := time.Now()
	testwait.Until(t, "the replica's waiting, refusing and occupied slot counts to reach zero", func() ([3]int64, bool) {
		held := [3]int64{service.waiting.Load(), service.refusing.Load(), int64(len(service.slots))}
		return held, held == [3]int64{}
	})
	require.Less(t, time.Since(began), 500*time.Millisecond, "the replica still held a request after half a second")
}

// A refused client must hear the replica's answer while the broker's log cannot be written.
// A refusing bound of one would run out of room if even one refusal kept its place while
// waiting on the log.
func TestARefusalIsAnsweredWhileTheLogCannotBeWritten(t *testing.T) {
	// Not parallel: each refusal must be heard within half a second (requireRefusedAtOnce).
	for name, row := range map[string]struct {
		waitingBound, refusingBound int
	}{
		// Every request is past the waiting bound, refused on a goroutine of its own.
		"past the waiting bound": {0, maxRefusing},
		// A request decided in a slot and refused there.
		"refused in a decision slot": {maxWaiting, maxRefusing},
		// Past the waiting bound, with a refusing bound of one.
		"past the waiting bound, with a refusing bound of one": {0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			keys := testnats.NewCalloutKeys(t)
			server, url := startDebugCalloutServer(t, keys)
			log, service := startWithStalledLog(t, url, keys, Deps{}, replicaWaitingBound(row.waitingBound), replicaRefusingBound(row.refusingBound))
			reason := noCredentialReason
			if row.waitingBound == 0 {
				reason = waitingRefusal(0).Reason
			}
			stallWithALine(t, server, url, log, reason)
			requireRefusedAtOnce(t, server, url, "second", reason)
			requireHoldsNothing(t, service)
		})
	}
}

// A refusal must release its decision slot even when the broker's log cannot be written.
// A live session admitted through the only slot proves refusals did not keep it while the
// reporter's write was stalled.
func TestARefusalStuckOnTheLogHoldsNoDecisionSlot(t *testing.T) {
	// Not parallel: each refusal and the live admission must be heard within half a second (requireRefusedAtOnce, requireLiveAdmittedAtOnce).
	keys := testnats.NewCalloutKeys(t)
	server, url := startDebugCalloutServer(t, keys)
	live := newSession(t, "ses_live", 15*time.Minute)
	log, _ := startWithStalledLog(t, url, keys, Deps{Introspect: introspector(live)}, replicaSlots(1))
	stallWithALine(t, server, url, log, noCredentialReason)

	requireRefusedAtOnce(t, server, url, "second", noCredentialReason)
	requireLiveAdmittedAtOnce(t, url, live, "a refusal stuck on the log")
}

// requireLiveAdmittedAtOnce requires live's connection admitted inside half a second; behind
// names what would hold the slot it needs, for the failure's message.
func requireLiveAdmittedAtOnce(t *testing.T, url string, live *session, behind string) {
	t.Helper()
	began := time.Now()
	nc, err := connectSession(t, url, live, nil)
	took := time.Since(began)
	require.NoError(t, err, "the live session was not admitted (after %s): the slot it needed was held by %s", took, behind)
	nc.Close()
	require.Less(t, took, 500*time.Millisecond, "the live session was admitted after %s, behind %s", took, behind)
}
