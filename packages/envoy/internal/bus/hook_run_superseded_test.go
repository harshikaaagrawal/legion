package bus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testport"
	"github.com/sjawhar/envoy/internal/testwait"
)

// supersede is what a reconnect hook does to lose the connection its run is on: it stops srv, and
// returns once ctx, the run's context, has ended for the loss of that connection, with the
// context's error (awaitRunLost).
func supersede(ctx context.Context, t *testing.T, srv *testnats.Server) error {
	srv.Stop(t)
	return awaitRunLost(ctx)
}

// awaitRunLost waits for ctx, the context of a run of the reconnect hooks, to end, and returns
// ctx's error once the end's cause is errRunConnectionLost, the cause whileConnected gives it when
// the run's connection leaves CONNECTED. It waits for that end rather than read the connection's
// status: a client that waits only briefly between its reconnect attempts (WithReconnectWait) can
// read CONNECTED again before a read of its status sees the loss, and the context's end, with its
// cause, is the loss as the run sees it. It runs on a hook's goroutine, which has no t, so it waits
// through the shared wait's helper form (testwait.ReceiveInHelper) and fails nothing itself: that
// wait's give-up, or a context that ended for another cause, is an error of its own, which wraps
// no context error, for the hook to return and the test to read.
func awaitRunLost(ctx context.Context) error {
	if _, err := testwait.ReceiveInHelper("bus", "the run's context to end once its connection left CONNECTED", ctx.Done()); err != nil {
		return err
	}
	if cause := context.Cause(ctx); !errors.Is(cause, errRunConnectionLost) {
		return fmt.Errorf("the run's context ended with %v, not with the loss of its connection (%v)", cause, errRunConnectionLost)
	}
	return ctx.Err()
}

// shortReconnectWait is the wait between rounds of reconnect attempts that a test sets with
// WithReconnectWait in place of the bus's second, so its client redials soon after a loss. No
// verdict depends on it: each test that sets it waits for the reconnect it needs and reads neither
// how long it took nor how many attempts it made.
const shortReconnectWait = 20 * time.Millisecond

// markHooksDue counts a connection event, as countConnectionEvent does, so the next rewatch runs
// the hooks.
func markHooksDue(c *Client) {
	c.mu.Lock()
	c.markHooksDueLocked()
	c.mu.Unlock()
}

// A run of the reconnect hooks whose connection is lost while it runs is superseded, not failed:
// rewatch returns errRunSuperseded and keeps no error for HookStall, which /healthz reports, and the
// run onReconnect makes after a reconnect logs it at INFO, with neither the WARN of a failed run
// nor the ERROR of a stall. The first run is the test's own (rewatch), the second the reconnect's
// (onReconnect), and both lose their connection to a stopped server; the third covers the
// reconnect that follows.
func TestASupersededRunKeepsNoErrorAndLogsNoWarning(t *testing.T) {
	t.Parallel()
	srv, uri := testnats.Start(t)
	logs := captureLogs()
	client, err := Connect([]string{uri}, WithName(t.Name()), WithLogger(logs.logger), WithReconnectWait(shortReconnectWait))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)
	var calls atomic.Int32
	client.AddReconnectHook(func(ctx context.Context, _ *nats.Conn) error {
		if calls.Add(1) <= 2 {
			return supersede(ctx, t, srv)
		}
		return nil
	})

	markHooksDue(client)
	err = client.rewatch()
	if !errors.Is(err, errRunSuperseded) {
		t.Fatalf("a run whose connection was lost under it returned %v, want errRunSuperseded", err)
	}
	if _, kept := client.HookStall(); kept != nil {
		t.Fatalf("a superseded run kept its error for HookStall: %v", kept)
	}
	if !client.hooksDue() {
		t.Fatal("a superseded run covered its connection event")
	}

	srv.Start(t)
	// The reconnect's run ends in one of two lines, and the wait takes whichever comes: the INFO of
	// a superseded run, or the report of a failed one, which this test refuses.
	const superseded = "envoy nats reconnect hooks superseded by a newer connection event"
	failures := func() string {
		return logs.Lines("reconnect hook failed") + logs.Lines("reconnect hooks have not succeeded")
	}
	testwait.Until(t, "the end of the reconnect's own run (the last read is how many times the hook was called)", func() (int32, bool) {
		called := calls.Load()
		return called, called >= 2 && (logs.Lines(superseded) != "" || failures() != "")
	})
	if lines := failures(); lines != "" {
		t.Fatalf("the reconnect's superseded run was reported as a failure:\n%s", lines)
	}
	if _, kept := client.HookStall(); kept != nil {
		t.Fatalf("the reconnect's superseded run kept its error for HookStall: %v", kept)
	}
	srv.Start(t)
	testwait.Until(t, "a run that covers the last reconnect", func() (string, bool) {
		called, due := calls.Load(), client.hooksDue()
		return fmt.Sprintf("hook calls %d, hooks due %t", called, due), called >= 3 && !due
	})
	if lines := failures(); lines != "" {
		t.Fatalf("a superseded run was reported as a failure:\n%s", lines)
	}
	if _, kept := client.HookStall(); kept != nil {
		t.Fatalf("the run that covered the reconnect left an error for HookStall: %v", kept)
	}
}

// hookCall is one call of a reconnect hook: whether the run's context was live when it began, and
// how many reconnects its connection had counted (Stats().Reconnects: nats.go counts each dial that
// connected, the ones a stopped server's relay accepts and closes at once among them).
type hookCall struct {
	live       bool
	reconnects uint64
}

// A superseded run covers nothing, whatever its hooks returned, so every hook runs again on the
// connection that comes back: a hook that ran before the loss may have moved its state under a
// context that then ended, and one that ran after it ran on a dead connection. That holds for a
// hook that returns the cancel, which ends the run there, and for one that swallows it and returns
// nil, after which the hooks behind it run on the ended context; the run is superseded either way.
// Each row has a server and a client of its own, which waits shortReconnectWait between its
// rounds of reconnect attempts, and the rows run in parallel. A call during the outage can count
// reconnects, so the call on the reconnected connection is the one whose context was live, with at
// least one reconnect counted.
func TestASupersededRunLeavesEveryHookDue(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		swallow bool
	}{
		{name: "the hook returns the cancel"},
		{name: "the hook swallows the cancel", swallow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, uri := testnats.Start(t)
			client, err := Connect([]string{uri}, WithName(t.Name()), WithReconnectWait(shortReconnectWait))
			if err != nil {
				t.Fatalf("connect: %v", err)
			}
			t.Cleanup(client.Close)
			var firsts atomic.Int32
			client.AddReconnectHook(func(ctx context.Context, _ *nats.Conn) error {
				if firsts.Add(1) > 1 {
					return nil
				}
				err := supersede(ctx, t, srv)
				if tc.swallow && errors.Is(err, context.Canceled) {
					return nil
				}
				return err
			})
			var mu sync.Mutex
			var seconds []hookCall
			client.AddReconnectHook(func(ctx context.Context, conn *nats.Conn) error {
				mu.Lock()
				seconds = append(seconds, hookCall{live: ctx.Err() == nil, reconnects: conn.Stats().Reconnects})
				mu.Unlock()
				return nil
			})

			markHooksDue(client)
			err = client.rewatch()
			if !client.hooksDue() {
				t.Fatalf("a run its connection's loss superseded covered its connection event (rewatch returned %v); want every hook due", err)
			}
			if !errors.Is(err, errRunSuperseded) {
				t.Fatalf("a run whose connection was lost under it returned %v, want errRunSuperseded", err)
			}

			srv.Start(t)
			testwait.Until(t, "the second hook to run on the reconnected connection and the run to cover it (the last read is the second hook's calls)", func() ([]hookCall, bool) {
				mu.Lock()
				defer mu.Unlock()
				read := append([]hookCall(nil), seconds...)
				for _, call := range seconds {
					if call.live && call.reconnects >= 1 {
						return read, !client.hooksDue()
					}
				}
				return read, false
			})
		})
	}
}

// halfOpenProxy forwards each connection it accepts to upstream once admit has run, and closes each
// one before then, as a refused dial would be. cutClients ends the client's side of every connection
// open at the time and keeps its server's side open, reading and dropping what the server sends:
// the client sees its connection lost, while the server still holds that connection and every
// subscription on it, as it does for a client whose network went away until its own pings find it
// gone (minutes, at nats-server's defaults).
type halfOpenProxy struct {
	ln       net.Listener
	upstream string

	mu       sync.Mutex
	admitted bool
	open     map[*proxiedConn]struct{}
}

// proxiedConn is one connection halfOpenProxy forwards: the client's side and the server's.
type proxiedConn struct {
	client, server net.Conn
	cut            atomic.Bool
}

func newHalfOpenProxy(t *testing.T, upstream string) *halfOpenProxy {
	t.Helper()
	ln, err := testport.ListenLoopback()
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	p := &halfOpenProxy{ln: ln, upstream: upstream, open: map[*proxiedConn]struct{}{}}
	t.Cleanup(func() {
		_ = ln.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for conn := range p.open {
			_ = conn.client.Close()
			_ = conn.server.Close()
		}
	})
	go p.accept()
	return p
}

func (p *halfOpenProxy) addr() string { return p.ln.Addr().String() }

// admit makes the proxy forward the connections it accepts from now on.
func (p *halfOpenProxy) admit() {
	p.mu.Lock()
	p.admitted = true
	p.mu.Unlock()
}

// cutClients closes the client's side of every connection open now, and keeps the server's side.
func (p *halfOpenProxy) cutClients() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for conn := range p.open {
		if conn.cut.CompareAndSwap(false, true) {
			_ = conn.client.Close()
		}
	}
}

func (p *halfOpenProxy) accept() {
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		admitted := p.admitted
		p.mu.Unlock()
		if !admitted {
			_ = client.Close()
			continue
		}
		server, err := net.Dial("tcp", p.upstream)
		if err != nil {
			_ = client.Close()
			continue
		}
		conn := &proxiedConn{client: client, server: server}
		p.mu.Lock()
		p.open[conn] = struct{}{}
		p.mu.Unlock()
		go p.forward(conn)
	}
}

// forward copies conn's two sides into each other. A side that ends closes both, unless the end is
// a cut's: then the server's side stays open, and what the server sends on it is read and dropped,
// so the server never finds the connection stalled; the test's cleanup closes it.
func (p *halfOpenProxy) forward(conn *proxiedConn) {
	end := func() {
		_ = conn.client.Close()
		_ = conn.server.Close()
		p.mu.Lock()
		delete(p.open, conn)
		p.mu.Unlock()
	}
	go func() {
		_, _ = io.Copy(conn.client, conn.server)
		if conn.cut.Load() {
			_, _ = io.Copy(io.Discard, conn.server)
		}
		end()
	}()
	_, _ = io.Copy(conn.server, conn.client)
	if !conn.cut.Load() {
		end()
	}
}

// The restore of a reconnect's subscriptions is never under the context of the reconnect's run of
// the hooks (whileConnected). A bind the restore made stays the registration's when the connection
// it was made on is lost while the hooks run: nats.go keeps the subscription and re-sends it on
// the reconnect, the server holds the durable bound to it meanwhile, and nothing binds it again. A
// bind abandoned at that loss would leave the registration for the next restore, whose bind the
// server then refuses with "consumer is already bound to a subscription" while it still holds the
// connection that was lost.
//
// The client connects in the background, so its first connection's restore binds the durable
// Subscribe registered before it. That run's hook waits for the server to apply the bind, then
// cuts the connection on the client's side alone (halfOpenProxy): the server keeps it, with the
// durable's push binding, for minutes. nats.go reconnects in place, and the durable ends bound and
// handed what the stream takes.
//
// The client waits shortReconnectWait between its rounds of connect and reconnect attempts, for
// its background connect, which the proxy closes until admit, and for its redial after the cut. So
// the client can read CONNECTED again before a read of its status would see the cut, and the hook
// waits for its run's context to end for the loss instead (awaitRunLost).
func TestTheRestoresBindOutlivesTheRunItsConnectionLossSuperseded(t *testing.T) {
	t.Parallel()
	_, uri := testnats.Start(t)
	logs := captureLogs()
	owner, err := ConnectOwningStream([]string{uri}, answered(t, WithName(t.Name()+"-owner"), WithLogger(logs.logger))...)
	if err != nil {
		t.Fatalf("create the stream: %v", err)
	}
	t.Cleanup(owner.Close)
	const consumer = "restore-across-a-flap"
	if _, err := owner.JS().AddConsumer(Stream, &nats.ConsumerConfig{
		Durable:        consumer,
		DeliverSubject: nats.NewInbox(),
		AckPolicy:      nats.AckExplicitPolicy,
		FilterSubjects: StreamSubjects(),
	}); err != nil {
		t.Fatalf("add the durable: %v", err)
	}
	pushBound := func() bool {
		info, err := owner.JS().ConsumerInfo(Stream, consumer)
		return err == nil && info.PushBound
	}

	proxy := newHalfOpenProxy(t, strings.TrimPrefix(uri, "nats://"))
	client, err := Connect([]string{"nats://" + proxy.addr()}, answered(t, WithConnectInBackground(), WithName(t.Name()), WithLogger(logs.logger), WithReconnectWait(shortReconnectWait))...)
	if err != nil {
		t.Fatalf("connect in the background: %v", err)
	}
	t.Cleanup(client.Close)
	var delivered atomic.Int32
	if _, err := client.Subscribe("", func(msg *nats.Msg) {
		delivered.Add(1)
		_ = msg.Ack()
	}, nats.Bind(Stream, consumer), nats.ManualAck()); err == nil {
		t.Fatal("the durable was bound before the client's first connection; the test needs that connection's restore to bind it")
	}
	var calls atomic.Int32
	cut := make(chan error, 1)
	client.AddReconnectHook(func(ctx context.Context, _ *nats.Conn) error {
		if calls.Add(1) > 1 {
			return nil
		}
		// nats-server applies a push subscriber's interest on the consumer's own goroutine, so only
		// the consumer's report says the restore's bind has reached it. The hook has no t, so it
		// waits through the shared wait's helper form and hands its give-up to the test.
		if err := testwait.InHelper("bus", "the server to report the restore's bind of the durable", pushBound); err != nil {
			cut <- err
			return err
		}
		proxy.cutClients()
		err := awaitRunLost(ctx)
		cut <- err
		return err
	})

	proxy.admit()
	if err := testwait.Receive(t, "the first connection's run of the hooks to reach the cut", cut); !errors.Is(err, context.Canceled) {
		t.Fatalf("the first connection's run was not superseded by the cut: %v", err)
	}
	testwait.Until(t, "the reconnect's run to be done with the durable bound after the cut", func() (string, bool) {
		called, due, bound := calls.Load(), client.hooksDue(), client.SubOK()
		return fmt.Sprintf("hook calls %d, hooks due %t, durable bound %t; already-bound lines:\n%s", called, due, bound, logs.Lines("already bound")),
			called >= 2 && !due && bound
	})
	if !pushBound() {
		t.Fatal("the server does not report the durable bound")
	}
	if _, err := owner.JS().Publish("notifications.github.test.restore-across-a-flap", []byte(`{}`)); err != nil {
		t.Fatalf("publish: %v", err)
	}
	testwait.Until(t, "the durable bound across the cut to be handed the message", func() (string, bool) {
		handed := delivered.Load()
		return fmt.Sprintf("%d handed; already-bound lines:\n%s", handed, logs.Lines("already bound")), handed >= 1
	})
	if lines := logs.Lines("already bound"); lines != "" {
		t.Fatalf("a bind of the durable was refused as already bound:\n%s", lines)
	}
}
