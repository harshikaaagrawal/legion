package bus_test

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The acceptance clause this holds: a hook failure the recovery repairs by itself logs no ERROR.
// The retry itself is not what it pins - that is
// TestAFailedRunOfTheReconnectHooksRunsAgainWithoutAnotherConnectionEvent's - but the report of
// it. The regression it catches: a rewatch that fails once after a server restart and succeeds a
// second later pages as an ERROR, which is the level a stall nothing repairs must have for
// itself. So the failed run reports at WARN, the whole restart logs no ERROR at all, and
// HookStall, which /healthz reads, is back to no stall and no error once the retry has covered
// the reconnect.
//
// The reconnect is the test's alone: the client waits an hour between its rounds of reconnect
// attempts (WithReconnectWait), so nats.go never redials on its own, and the test waits for the
// client to read the server's stop, starts the server again, and then ends that wait with
// ForceReconnect, which on a connection that is reconnecting dials at once. That forced dial, made
// once the server is back, is the only one: nats.go counts as a reconnect each dial the stopped
// server's relay accepts and closes, so a redial of its own during the outage would add to the
// count of one restart this test reads, and one that restored the connection before the call would
// have ForceReconnect start a second reconnect. No verdict depends on the hour: it only stops the
// client's own redial.
func TestRewatchRetryAfterAReconnectLogsNoError(t *testing.T) {
	t.Parallel()
	srv, uri := testnats.Start(t)
	clientLogs := captureBusLogs()
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t, bus.WithLogger(clientLogs.logger), bus.WithReconnectWait(time.Hour))...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)
	var runs atomic.Int32
	hooked := make(chan struct{}, 8)
	client.AddReconnectHook(func(context.Context, *natsgo.Conn) error {
		defer func() { hooked <- struct{}{} }()
		if runs.Add(1) == 1 {
			// The first run times out on a server that is still coming back, as a watcher's
			// rewatch does when its ordered consumer is not created in time.
			return context.DeadlineExceeded
		}
		return nil
	})

	logs := clientLogs.fromHere()
	srv.Stop(t)
	waitFor(t, "the client to read the server's stop as a lost connection", client.Conn.IsReconnecting)
	srv.Start(t)
	if err := client.Conn.ForceReconnect(); err != nil {
		t.Fatalf("end the reconnect's back-off: %v", err)
	}
	testwait.Receive(t, "the reconnect hooks' failed run", hooked)
	testwait.Receive(t, "the reconnect hooks' retry", hooked)
	// The retry clears the stall as it records the events it covered, just after the hook returned.
	waitFor(t, "the retry that covered the reconnect", func() bool {
		stall, hookErr := client.HookStall()
		return stall == 0 && hookErr == nil
	})
	if reconnects := client.Conn.Stats().Reconnects; reconnects != 1 {
		t.Fatalf("the connection reconnected %d time(s); want the one restart, so the retry ran with no further connection event", reconnects)
	}
	if line := logs.lineAt("WARN", "envoy nats reconnect hook failed; it is retried"); line == "" {
		t.Fatalf("the failed run was not reported at WARN: %s", logs.String())
	}
	if line := logs.errorLine(); line != "" {
		t.Fatalf("a failed run the retry repaired logged an error: %s", line)
	}
}

// The acceptance clause this holds: the stall is exposed so cmd/listener can answer 200
// "degraded" on /healthz. A rewatch that keeps failing ends no watcher, so nothing else tells the
// listener its caches are off their buckets: before HookStall, hooks that never succeeded were
// invisible to /healthz, which is the regression this catches. HookStall reports the time since
// the connection event they have not covered, measured on the client's own clock
// (bus.WithReconnectErrClock, so the test moves bus.RepairGrace rather than waiting it out), and
// the error of the last run that failed, so the answer names what is broken and for how long.
func TestHookStallReportsTheStallAndTheLastHookError(t *testing.T) {
	t.Parallel()
	_, uri := testnats.Start(t)
	clock := &reconnectErrClock{now: time.Now()}
	// The failing hook's lines are no part of what this test reads.
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t, bus.WithReconnectErrClock(clock.Now), bus.WithLogger(slog.New(slog.DiscardHandler)))...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)
	errRewatch := errors.New("rewatch interest cache: nats: no responders available for request")
	client.AddReconnectHook(func(context.Context, *natsgo.Conn) error { return errRewatch })

	if err := client.Conn.ForceReconnect(); err != nil {
		t.Fatalf("reconnect in place: %v", err)
	}
	waitFor(t, "the failed run of the hooks to be recorded", func() bool {
		_, hookErr := client.HookStall()
		return hookErr != nil
	})

	// The clock has not moved since the reconnect it timed, so there is no stall yet: the recovery
	// is retrying, and the error alone does not make /healthz answer degraded.
	stall, hookErr := client.HookStall()
	if stall != 0 || !errors.Is(hookErr, errRewatch) {
		t.Fatalf("HookStall() = (%v, %v) before the clock moved; want (0, %v)", stall, hookErr, errRewatch)
	}

	clock.Advance(bus.RepairGrace)
	stall, hookErr = client.HookStall()
	if stall < bus.RepairGrace || !errors.Is(hookErr, errRewatch) {
		t.Fatalf("HookStall() = (%v, %v) a grace after the reconnect; want at least %v with %v", stall, hookErr, bus.RepairGrace, errRewatch)
	}
}
