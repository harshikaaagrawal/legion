//go:build unix

package natscallout

import (
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/cipher/config"
	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
	"github.com/sjawhar/envoy/internal/cipherclient"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// sessionOption is a session's credential as natscred.Session presents it, on a token source of
// the test's own: each CONNECT takes the token current answers once, signs the nonce the server
// sent that connection for it, and sends that same token. signed, when it is not nil, is told
// each nonce as it is signed (lastNonces).
func sessionOption(key *ecdsa.PrivateKey, current func() string, signed func(nonce string)) nats.Option {
	var mu sync.Mutex
	presented := ""
	sign := func(nonce []byte) ([]byte, error) {
		token := current()
		proof, err := cipherclient.ConnectionProof(key, token, string(nonce))
		mu.Lock()
		presented = token
		mu.Unlock()
		if signed != nil {
			signed(string(nonce))
		}
		return []byte(proof), err
	}
	return func(o *nats.Options) error {
		if err := nats.UserJWT(func() (string, error) { return "-", nil }, sign)(o); err != nil {
			return err
		}
		return nats.TokenHandler(func() string { mu.Lock(); defer mu.Unlock(); return presented })(o)
	}
}

// reconnectingSession connects to url as s, as a bus client does: it keeps reconnecting, and it
// never gives up over a refused credential. That second part is what the storm below is about.
// nats.go closes a connection for good when the same server refuses it twice in a row with the
// same authorization error (v1.55.0, nats.go:4217-4222: `if nc.current.lastErr == err &&
// !nc.Opts.IgnoreAuthErrorAbort { nc.ar = true }`), and a hub whose connections this service
// admits refuses every one of them while the service is away, which a restart of the hub itself
// causes. natscred sets the option on exactly the connections the auth service decides (Session,
// Service), as a session here is; giveUpOnRefusal leaves it off, which is the control. It answers
// the connect's error rather than failing the test itself, so a caller may run it on a goroutine
// of its own. signed is sessionOption's. Its connect waits until the moment every wait of the
// test gives up (testwait.GiveUpAt), and with no end under -timeout 0, where the binary has no
// deadline; its reconnect wait and jitter are the bus client's own pace.
func reconnectingSession(t *testing.T, url string, s *session, giveUpOnRefusal bool, signed func(nonce string), options ...nats.Option) (*nats.Conn, error) {
	t.Helper()
	connect := time.Duration(math.MaxInt64)
	if end, ok := testwait.GiveUpAt(t); ok {
		connect = time.Until(end)
	}
	settings := []nats.Option{
		sessionOption(s.key, func() string { return s.token }, signed),
		nats.Timeout(connect), nats.MaxReconnects(-1),
		nats.ReconnectWait(100 * time.Millisecond), nats.ReconnectJitter(200*time.Millisecond, 0),
	}
	if !giveUpOnRefusal {
		settings = append(settings, nats.IgnoreAuthErrorAbort())
	}
	nc, err := nats.Connect(url, append(settings, options...)...)
	if err != nil {
		return nil, fmt.Errorf("session %s was not admitted: %w", s.id, err)
	}
	t.Cleanup(nc.Close)
	return nc, nil
}

// A hub restart drops the auth service as well as its clients. The hub refuses each client that
// returns before the service does, and two refusals in a row close a client for good unless it
// was configured to keep trying. A second new nonce proves the first reconnect attempt ended
// without admission; keep the service stopped until every client has signed two.
//
// Five hundred is the size the auth service verification's check c-callout-available names, and
// more than the service's decision slots, so the reconnects that reach it together queue for a
// slot. Under the race detector it is two hundred (raceEnabled): the clients and the hub run in the
// test's own process, and at five hundred under -race on a loaded machine the first connects
// failed before anything under test had started. envoy-go's plain step runs the five hundred. The
// first connects are made twenty at a time for the same reason: they set the storm up and are not
// the storm.
//
// The server's own log cannot say which of its give-ups were requests the service was sent. It
// waits out its authorization timeout for a request it sent while no service was subscribed as
// for one the service never answered, and logs both the same way (hubGaveUp), on the client's own
// goroutine whenever that wakes. So the restarted service subscribing in the middle of a wave of
// reconnects, which load makes likely, puts the give-ups of the requests sent just before it among
// the lines written after any moment the test picks. The nonces are exact instead: the server
// takes one answer per request, so an admission it had stopped waiting for leaves no client
// connected on that nonce. And every client signs the nonce of each connection the server opens
// for it, so a nonce signed after the restarted service subscribed is a request the server sent
// that service: one it never decided is one it dropped without a word, which neither its log nor
// its decided nonces could show.
func TestACalloutStormAfterAServerRestartAdmitsEveryConnection(t *testing.T) {
	// Not parallel: the hub must receive an answer to every request back within its deployed authorization timeout (testnats.CalloutAuthTimeout).
	connections := 500
	if raceEnabled {
		connections = 200
	}
	keys := testnats.NewCalloutKeys(t)
	server, url := testnats.StartWithCalloutServer(t, keys)
	sessions := make([]*session, connections)
	for index := range sessions {
		sessions[index] = newSession(t, fmt.Sprintf("ses_storm_%03d", index), 15*time.Minute)
	}
	var decided, slowest atomic.Int64
	introspect := introspector(sessions...)
	timed := func(ctx context.Context, deps Deps, services []config.NATSService, req Request) (Decision, error) {
		began := time.Now()
		decision, err := Decide(ctx, deps, services, req)
		// The swap compares with the one value this decision read, so a longer decision recorded
		// between that read and the swap fails it, and the loop reads again: two reads, one for the
		// comparison and one for the swap, would let this shorter one replace that longer one.
		took := int64(time.Since(began))
		for current := slowest.Load(); took > current && !slowest.CompareAndSwap(current, took); current = slowest.Load() {
		}
		return decision, err
	}
	deps := Deps{Introspect: func(ctx context.Context, token string) (oauthwire.Introspection, error) {
		decided.Add(1)
		return introspect(ctx, token)
	}}
	service := startService(t, url, keys, deps, timed)

	var reconnected atomic.Int64
	clients := newLastNonces()
	conns := make([]*nats.Conn, connections)
	errs := make([]error, connections)
	connecting := make(chan struct{}, 20)
	for range cap(connecting) {
		connecting <- struct{}{}
	}
	var wait sync.WaitGroup
	for index, s := range sessions {
		testwait.Receive(t, "a slot for a first connection attempt", connecting)
		wait.Go(func() {
			defer func() { connecting <- struct{}{} }()
			conns[index], errs[index] = reconnectingSession(t, url, s, false, clients.signer(s.id),
				nats.ReconnectHandler(func(*nats.Conn) { reconnected.Add(1) }))
		})
	}
	testwait.Returns(t, "every first connection attempt to end", wait.Wait)
	require.NoError(t, errors.Join(errs...), "a first connection was not admitted")
	require.EqualValues(t, connections, decided.Load(), "every first connection was decided")

	// back keeps the nonce of every request it decides, and its reporter, which logs every
	// request it drops, refuses or cannot answer, writes to backLog. backUp is taken once back's
	// subscription has reached the hub (startService), so the hub sends back every request on a
	// nonce signed after it.
	service.Close()
	restarted := len(server.Log())
	clients.mark()
	server.Restart(t, testnats.CalloutConfig(keys))
	testwait.Until(t, "every client to sign two nonces after restart", func() (string, bool) {
		redialled := clients.signedAtLeast(2)
		return fmt.Sprintf("%d of %d clients signed twice", redialled, connections), redialled == connections
	})
	backDecided := newDecidedNonces()
	backLog := &logtest.Buffer{}
	backDeps := deps
	backDeps.Log = slog.New(slog.NewTextHandler(backLog, nil))
	back := startService(t, url, keys, backDeps, backDecided.wrap(timed))
	backUp := time.Now()
	testwait.Until(t, "every connection admitted again", allConnected(conns))
	closed := 0
	for _, nc := range conns {
		if nc.IsClosed() {
			closed++
		}
	}
	require.Zero(t, closed, "%d connections closed for good while the service was away", closed)
	require.GreaterOrEqual(t, decided.Load(), int64(2*connections), "each reconnect was decided afresh")
	require.Less(t, time.Duration(slowest.Load()), decideBudget,
		"the slowest of %d decisions took %s, at or past the %s budget", decided.Load(), time.Duration(slowest.Load()), decideBudget)
	refusedWhileAway := strings.Count(server.Log()[restarted:], "authentication error")
	t.Logf("reconnects=%d decided=%d slowest-decision=%s; clients refused while the service was away: %d",
		reconnected.Load(), decided.Load(), time.Duration(slowest.Load()), refusedWhileAway)
	require.Positive(t, refusedWhileAway, "the server refused no client while the service was away, which is what the storm is for")

	// Every client is connected, so every request the server sent back has been answered or given
	// up on, and back's Close writes its reporter's last line.
	back.Close()
	require.Empty(t, backLog.String(), "back dropped, refused or could not answer requests the server sent it")
	unheld, held := backDecided.unheld(clients)
	require.Equal(t, connections, held, "only %d of %d clients are connected on a request back decided: the nonces do not show the connections", held, connections)
	require.Empty(t, unheld, "the server gave up on %d requests back admitted: no client is connected on their nonces", len(unheld))
	undecided := backDecided.undecidedSince(clients, backUp)
	require.Empty(t, undecided, "back did not decide %d requests the server sent it after it subscribed: it dropped them without answering, refusing or counting them", len(undecided))

	t.Run("control: admissions the server stopped waiting for", func(t *testing.T) {
		// This control's server waits controlHubTimeout for an answer (quickCalloutConfig). Each
		// client's first request is decided only once that client has signed a nonce after the
		// request's own: a client signs a nonce as the server opens each connection for it, so by
		// then the server had refused the connection that request was for and stopped waiting for
		// the answer. The service's budget is raised to twice the deployed hub's timeout
		// (hubTimeout), which ends long after that, so the service admits a client the server has
		// already refused; each request after it is decided at once.
		hubTimeout := testnats.CalloutAuthTimeout * time.Second
		keys := testnats.NewCalloutKeys(t)
		_, url := startQuickCalloutServer(t, keys)
		const control = 5
		controls := sessionsNamed(t, "ses_late", control)
		decidedHere, clientsHere := newDecidedNonces(), newLastNonces()
		// signedAfter closes, for each nonce a control client signs, once that same client signs
		// another one (the client's last nonce, read before it signs: lastNonces.lastOf); unsigned is
		// every nonce a held request named that no control client had signed.
		var signing sync.Mutex
		signedAfter := map[string]chan struct{}{}
		var unsigned []string
		signers := make(map[string]func(nonce string), control)
		for _, s := range controls {
			sign := clientsHere.signer(s.id)
			signers[s.id] = func(nonce string) {
				last, signedBefore := clientsHere.lastOf(s.id)
				sign(nonce)
				signing.Lock()
				defer signing.Unlock()
				if signedBefore && last == nonce {
					// The same nonce signed again is the same connection, not a later one.
					return
				}
				if signedBefore {
					close(signedAfter[last])
				}
				signedAfter[nonce] = make(chan struct{})
			}
		}
		// lateFirst runs on the service's own goroutine, so it holds a first request with a select
		// on the channel that closes once its client signs a nonce after the request's, and on the
		// decision's own context, which carries the raised budget. The client signed the request's
		// nonce before the server sent the request, so a nonce with no channel is one no control
		// client signed: lateFirst answers it with an error, and the control fails naming it below.
		var seen sync.Map
		lateFirst := func(ctx context.Context, deps Deps, services []config.NATSService, req Request) (Decision, error) {
			if _, again := seen.LoadOrStore(req.Token, true); !again {
				signing.Lock()
				next, signed := signedAfter[req.Nonce]
				if !signed {
					unsigned = append(unsigned, req.Nonce)
				}
				signing.Unlock()
				if !signed {
					return Decision{}, fmt.Errorf("lateFirst holds a request on nonce %s, which no control client signed", req.Nonce)
				}
				select {
				case <-next:
				case <-ctx.Done():
				}
			}
			return Decide(ctx, deps, services, req)
		}
		late := startTuned(t, url, keys, Deps{Introspect: introspector(controls...)}, decidedHere.wrap(lateFirst), replicaBudget(2*hubTimeout))
		conns := make([]*nats.Conn, control)
		errs := make([]error, control)
		var wait sync.WaitGroup
		for index, s := range controls {
			wait.Go(func() {
				conns[index], errs[index] = reconnectingSession(t, url, s, false, signers[s.id], nats.RetryOnFailedConnect(true))
			})
		}
		testwait.Returns(t, "every control client's first connection attempt to end", wait.Wait)
		require.NoError(t, errors.Join(errs...))
		testwait.Until(t, "every control client admitted on a request after its held first one", allConnected(conns))
		late.Close()
		signing.Lock()
		heldUnsigned := append([]string(nil), unsigned...)
		signing.Unlock()
		require.Empty(t, heldUnsigned, "lateFirst held requests on nonces no control client signed")
		unheld, held := decidedHere.unheld(clientsHere)
		require.Equal(t, control, held, "the control clients are not connected on requests the service decided")
		require.Len(t, unheld, control, "the check above cannot see an admission the server stopped waiting for")
	})

	t.Run("control: clients that give up on a refused credential", func(t *testing.T) {
		// A client that does not set IgnoreAuthErrorAbort closes for good once the same server has
		// refused it twice in a row (reconnectingSession). The server admits every client while first
		// runs, so it refuses none before its restart. The restart, after first has closed, puts the
		// server's authorization timeout at controlHubTimeout (restartQuickCalloutServer), and no
		// service runs after it. The clients retry every 10 ms without jitter so they do not spin
		// against the relay during the restart and interfere with tests running beside this one
		// that hold 500 ms bounds. The two refusals each take the hub's timeout; the control waits
		// until every client closes without a service.
		// A closed nats.go connection never reconnects, even once a service comes back.
		keys := testnats.NewCalloutKeys(t)
		server, url := testnats.StartWithCalloutServer(t, keys)
		const control = 20
		controls := make([]*session, control)
		for index := range controls {
			controls[index] = newSession(t, fmt.Sprintf("ses_control_%02d", index), 15*time.Minute)
		}
		first := startService(t, url, keys, Deps{Introspect: introspector(controls...)}, Decide)
		conns := make([]*nats.Conn, control)
		for index, s := range controls {
			nc, err := reconnectingSession(t, url, s, true, nil, nats.ReconnectWait(10*time.Millisecond), nats.ReconnectJitter(0, 0))
			require.NoError(t, err)
			conns[index] = nc
		}
		first.Close()
		restartQuickCalloutServer(t, server, keys)
		testwait.Until(t, "every control client to close while no service runs", func() (string, bool) {
			count := 0
			for _, nc := range conns {
				if !nc.IsClosed() {
					count++
				}
			}
			return fmt.Sprintf("%d of %d open", count, len(conns)), count == 0
		})
	})
}

// A connection already open stays open while the auth service is stopped, and receives on its
// own channel, until the user it was admitted as expires; the server then closes it. Once the
// service answers again it reconnects with the live token its client holds by then, and receives
// again.
func TestConnectionsSurviveTheAuthServiceStoppingUntilTheirUserExpires(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	static, staticSeed := publisher(t)
	url := testnats.StartWithCallout(t, keys, static)
	// ses_a's life starts here, not at the connect, and its user expires in whole seconds.
	a := newSession(t, "ses_a", 2*time.Second)
	renewed := *a
	renewed.token = "renewed-access-token-of-ses_a"
	renewed.answer.ExpiresAt = time.Now().Add(15 * time.Minute).Unix()
	deps := Deps{Introspect: introspector(a, &renewed)}
	service := startService(t, url, keys, deps, Decide)

	var current atomic.Value
	current.Store(a.token)
	option := sessionOption(a.key, func() string { return current.Load().(string) }, nil)
	var disconnected, reconnected atomic.Int64
	nc, err := nats.Connect(url, option, nats.IgnoreAuthErrorAbort(), nats.Timeout(10*time.Second), nats.MaxReconnects(-1),
		nats.ReconnectWait(200*time.Millisecond),
		nats.DisconnectErrHandler(func(*nats.Conn, error) { disconnected.Add(1) }),
		nats.ReconnectHandler(func(*nats.Conn) { reconnected.Add(1) }))
	require.NoError(t, err)
	defer nc.Close()
	own, err := nc.SubscribeSync(bus.DeliverSubject(a.id))
	require.NoError(t, err)
	require.NoError(t, nc.Flush())
	pub, err := testnats.ConnectSeed(t, url, staticSeed)
	require.NoError(t, err)
	defer pub.Close()
	receives := func(payload string) {
		t.Helper()
		// A round trip on nc first: after a reconnect nats.go has written the subscription again,
		// but the server reads nc's socket and pub's on goroutines of their own, so without it the
		// publish can reach the server before the subscription does and go to no one.
		require.NoError(t, nc.Flush())
		require.NoError(t, pub.Publish(bus.DeliverSubject(a.id), []byte(payload)))
		require.NoError(t, pub.Flush())
		msg, err := own.NextMsgWithContext(testwait.Context(t))
		require.NoError(t, err, "ses_a received nothing on its own channel")
		require.Equal(t, payload, string(msg.Data))
	}

	service.Close()
	receives("while the service is stopped")
	require.True(t, nc.IsConnected())
	require.Zero(t, disconnected.Load(), "the open connection was dropped when the service stopped")

	testwait.Eventually(t, "the server closing the connection when its user expires", func() bool {
		return disconnected.Load() > 0
	})
	require.False(t, nc.IsConnected(), "the connection outlived its user")

	current.Store(renewed.token)
	startService(t, url, keys, deps, Decide)
	testwait.Eventually(t, "the reconnect once the service answers again", func() bool {
		return reconnected.Load() > 0 && nc.IsConnected()
	})
	receives("after the service is back")
}

// allConnected reads how many of conns are connected, for testwait.Until: it holds once every one
// of them is.
func allConnected(conns []*nats.Conn) func() (string, bool) {
	return func() (string, bool) {
		connected := 0
		for _, nc := range conns {
			if nc.IsConnected() {
				connected++
			}
		}
		return fmt.Sprintf("%d of %d connected", connected, len(conns)), connected == len(conns)
	}
}

// lastNonces keeps the nonce each client signed last, when each nonce was signed, and how many
// new nonces each client signed after the mark. A client signs the nonce of every connection the
// hub opens for it (sessionOption), and one the hub refuses is followed by another, so once a
// client is connected its last nonce is the one its connection was admitted on.
type lastNonces struct {
	mu        sync.Mutex
	last      map[string]string
	signed    map[string]time.Time
	sinceMark map[string]int
}

func newLastNonces() *lastNonces {
	return &lastNonces{last: map[string]string{}, signed: map[string]time.Time{}}
}

// signer is what client id tells each nonce it signs.
func (l *lastNonces) signer(id string) func(nonce string) {
	return func(nonce string) {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.sinceMark != nil && l.last[id] != nonce {
			l.sinceMark[id]++
		}
		l.last[id] = nonce
		l.signed[nonce] = time.Now()
	}
}

func (l *lastNonces) mark() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sinceMark = make(map[string]int, len(l.last))
}

func (l *lastNonces) signedAtLeast(minimum int) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	clients := 0
	for _, count := range l.sinceMark {
		if count >= minimum {
			clients++
		}
	}
	return clients
}

// lastOf is the nonce client id signed last, and false where it has signed none.
func (l *lastNonces) lastOf(id string) (string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	nonce, signed := l.last[id]
	return nonce, signed
}

// decidedNonces keeps the nonce of every request a service decided with no error.
type decidedNonces struct {
	mu     sync.Mutex
	nonces map[string]bool
}

func newDecidedNonces() *decidedNonces { return &decidedNonces{nonces: map[string]bool{}} }

// wrap is decide, keeping the nonce of each request it decides with no error.
func (d *decidedNonces) wrap(decide decideFunc) decideFunc {
	return func(ctx context.Context, deps Deps, services []config.NATSService, req Request) (Decision, error) {
		decision, err := decide(ctx, deps, services, req)
		if err == nil {
			d.mu.Lock()
			d.nonces[req.Nonce] = true
			d.mu.Unlock()
		}
		return decision, err
	}
}

// unheld is what became of the service's decisions, read once every one of clients is connected
// and the service has closed: held is how many clients are connected on a nonce the service
// decided, and unheld every nonce it decided that no client is connected on. The server takes one
// answer per request, so a decided nonce no connection holds is an answer the server did not take:
// it had given up on the request and refused that client itself, or the service refused the
// connection after deciding it, and either way the client tried again on a new nonce. A request
// the server sent while no service was subscribed is in neither, since no service decided it.
func (d *decidedNonces) unheld(clients *lastNonces) (unheld []string, held int) {
	clients.mu.Lock()
	defer clients.mu.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	holding := make(map[string]bool, len(clients.last))
	for _, nonce := range clients.last {
		holding[nonce] = true
		if d.nonces[nonce] {
			held++
		}
	}
	for nonce := range d.nonces {
		if !holding[nonce] {
			unheld = append(unheld, nonce)
		}
	}
	return unheld, held
}

// undecidedSince is every nonce clients signed at or after since that the service did not decide,
// read once the service has closed. A client signs a nonce as the server opens a connection for
// it, before the server sends the request, so when since follows the service's subscribing, each
// such nonce is a request the server sent the service; one the service did not decide is one it
// dropped unanswered, or refused, or erred on.
func (d *decidedNonces) undecidedSince(clients *lastNonces, since time.Time) (undecided []string) {
	clients.mu.Lock()
	defer clients.mu.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	for nonce, at := range clients.signed {
		if !at.Before(since) && !d.nonces[nonce] {
			undecided = append(undecided, nonce)
		}
	}
	return undecided
}

// hubGaveUp is what nats-server logs, at debug level only, for an authorization request no service
// answered inside its authorization timeout (server/auth_callout.go:462-463). The server then
// refuses that client itself, and an answer arriving after it is read by no one.
const hubGaveUp = "not received in time"

// hubReadLine is how nats-server writes the refusal it read from the auth service, at every log
// level, with no client id (server/auth_callout.go, v2.15.1): the hub read the service's answer
// inside its authorization timeout, so its timer for that request ended.
const hubReadLine = "[WRN] Auth callout service returned an error: "

// hubReadRefusals is how many refusals whose reason begins with reason server's log says it read
// from the auth service. The line can reach the log after the client has heard its refusal, so a
// test waits for the count to rise (testwait.Until) rather than reading it once.
func hubReadRefusals(server *testnats.Server, reason string) int {
	return hubReadRefusalsIn(server.Log(), reason)
}

func hubReadRefusalsIn(log, reason string) int {
	return linesWithPrefix(log, hubReadLine+reason)
}

// hubGaveUps is how many requests server's log says it gave up on (hubGaveUp), which a debug hub
// alone writes.
func hubGaveUps(server *testnats.Server) int { return hubGaveUpsIn(server.Log()) }

func hubGaveUpsIn(log string) int {
	const prefix = "[DBG] Authorization callout response " + hubGaveUp + " on account "
	return linesWithPrefix(log, prefix)
}

func linesWithPrefix(log, prefix string) int {
	count := 0
	for line := range strings.Lines(log) {
		if strings.HasPrefix(line, prefix) {
			count++
		}
	}
	return count
}

// debugCalloutConfig is testnats.CalloutConfig with nats-server's debug log on, so that hubGaveUp
// reaches Server.Log: without it a test that reads the server's log for one reads nothing,
// whatever the service does.
func debugCalloutConfig(keys testnats.CalloutKeys) string {
	return withDebug(testnats.CalloutConfig(keys))
}

func withDebug(config string) string {
	return config + "\ndebug: true\n"
}

// startDebugCalloutServer is testnats.StartWithCalloutServer with the server's debug log on: the
// fixture names no debug, so the server is restarted with the same configuration and debug added.
func startDebugCalloutServer(t *testing.T, keys testnats.CalloutKeys) (*testnats.Server, string) {
	t.Helper()
	server, url := testnats.StartWithCalloutServer(t, keys)
	server.Restart(t, debugCalloutConfig(keys))
	return server, url
}

// startQuickCalloutServer is testnats.StartWithCalloutServer with the server's authorization
// timeout at controlHubTimeout: the fixture names the deployed hub's, so the server is restarted at
// once with quickCalloutConfig (restartQuickCalloutServer).
func startQuickCalloutServer(t *testing.T, keys testnats.CalloutKeys) (*testnats.Server, string) {
	t.Helper()
	server, url := testnats.StartWithCalloutServer(t, keys)
	restartQuickCalloutServer(t, server, keys)
	return server, url
}

// startQuickDebugCalloutServer also enables debug so the hub logs when it gives up on a request.
func startQuickDebugCalloutServer(t *testing.T, keys testnats.CalloutKeys) (*testnats.Server, string) {
	t.Helper()
	server, url := testnats.StartWithCalloutServer(t, keys)
	server.Restart(t, withDebug(quickCalloutConfig(t, keys)))
	requireQuickCalloutTimeout(t, server)
	return server, url
}

// restartQuickCalloutServer restarts server with quickCalloutConfig, and fails the test unless its
// /varz then reports controlHubTimeout as its authorization timeout (hubAuthTimeout).
func restartQuickCalloutServer(t *testing.T, server *testnats.Server, keys testnats.CalloutKeys) {
	t.Helper()
	server.Restart(t, quickCalloutConfig(t, keys))
	requireQuickCalloutTimeout(t, server)
}

func requireQuickCalloutTimeout(t *testing.T, server *testnats.Server) {
	t.Helper()
	require.Equal(t, controlHubTimeout.Seconds(), hubAuthTimeout(t, server), "the hub's /varz auth_timeout")
}

// controlHubTimeout is the authorization timeout of a test hub whose requests go unanswered by
// design (quickCalloutConfig), a quarter of the deployed hub's two seconds. These tests need the
// hub to refuse the client when the timeout passes, not to wait the deployed two seconds.
const controlHubTimeout = 500 * time.Millisecond

// quickCalloutConfig is testnats.CalloutConfig with the server's authorization timeout at
// controlHubTimeout: its one line "timeout: 2" (testnats.CalloutAuthTimeout) put as "timeout: 0.5".
// It fails the test if that line does not appear exactly once, since then the hub would not use
// the shorter timeout.
func quickCalloutConfig(t *testing.T, keys testnats.CalloutKeys) string {
	t.Helper()
	config := testnats.CalloutConfig(keys)
	line := fmt.Sprintf("\n  timeout: %d\n", testnats.CalloutAuthTimeout)
	if count := strings.Count(config, line); count != 1 {
		t.Fatalf("testnats.CalloutConfig holds the line %q %d times, want once:\n%s", strings.TrimSpace(line), count, config)
	}
	return strings.Replace(config, line, fmt.Sprintf("\n  timeout: %g\n", controlHubTimeout.Seconds()), 1)
}

// hubVarz is what the tests here read of the hub's /varz: total_connections (hubConnects) and
// auth_timeout (hubAuthTimeout), each nil where /varz does not name it.
type hubVarz struct {
	TotalConnections *int64   `json:"total_connections"`
	AuthTimeout      *float64 `json:"auth_timeout"`
}

// readHubVarz reads server's /varz, which must answer 200 with a JSON body.
func readHubVarz(t *testing.T, server *testnats.Server) hubVarz {
	t.Helper()
	resp, err := http.Get(server.MonitorURL() + "/varz")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode, "the hub's /varz")
	var varz hubVarz
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&varz))
	return varz
}

// hubAuthTimeout is how long server waits for the auth service's answer before it refuses the
// client, as its /varz reports it: auth_timeout, a JSON number of seconds (2 at
// testnats.CalloutConfig, 0.5 at quickCalloutConfig).
func hubAuthTimeout(t *testing.T, server *testnats.Server) float64 {
	t.Helper()
	varz := readHubVarz(t, server)
	require.NotNil(t, varz.AuthTimeout, "the hub's /varz names no auth_timeout")
	return *varz.AuthTimeout
}

// refusalCost is what each refusal's work takes here (replicaRefusalWork): a stand-in, scaled up, for
// the work of answering one request, which for a refusal is about 0.3 ms of CPU to open, read, sign
// and seal it (3.6 ms under -race, measured with the service's own keys).
const refusalCost = 50 * time.Millisecond

// refusedFor is how many connections registry counts refused under label, of every kind.
func refusedFor(t *testing.T, registry *metrics.Registry, label string) int {
	t.Helper()
	return countedFor(t, registry, func(line string) bool {
		return strings.HasPrefix(line, "broker_nats_callout_decisions_total{") && strings.Contains(line, `outcome="refused",reason="`+label+`"}`)
	})
}

// droppedFor is how many requests registry counts dropped under the given drop reason.
func droppedFor(t *testing.T, registry *metrics.Registry, reason int) int {
	t.Helper()
	prefix := `broker_nats_callout_dropped_total{reason="` + dropLabels[reason] + `"} `
	return countedFor(t, registry, func(line string) bool {
		return strings.HasPrefix(line, prefix)
	})
}

// recordedFor is how many requests registry counts, answered or dropped, of every kind and reason.
func recordedFor(t *testing.T, registry *metrics.Registry) int {
	t.Helper()
	return countedFor(t, registry, func(line string) bool {
		return strings.HasPrefix(line, "broker_nats_callout_decisions_total{") || strings.HasPrefix(line, "broker_nats_callout_dropped_total{")
	})
}

// decisionCounts is every line of registry's decision and drop counters, joined on one line, for a
// failure that says why a client was refused. A client refused under load was refused because the
// decision or the hub ran out of a budget, and these counts say which: a hold read past the
// decision's budget is refused hold_unknown, a decision past its own budget is refused budget, a
// request the replica dropped unanswered, which the hub refuses at its own timeout, is counted
// dropped, and an answer the hub got past that timeout is counted admitted although its client
// was refused. The replica counts each request after it acts on it, so the counts are read at
// once and can miss the request the failure is about.
func decisionCounts(t *testing.T, registry *metrics.Registry) string {
	t.Helper()
	var lines []string
	for _, line := range strings.Split(scrape(t, registry), "\n") {
		if strings.HasPrefix(line, "broker_nats_callout_decisions_total{") || strings.HasPrefix(line, "broker_nats_callout_dropped_total{") {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "; ")
}

// countedFor is the sum of registry's counter lines that counts says to count.
func countedFor(t *testing.T, registry *metrics.Registry, counts func(line string) bool) int {
	t.Helper()
	total := 0
	for _, line := range strings.Split(scrape(t, registry), "\n") {
		if !counts(line) {
			continue
		}
		n, err := strconv.Atoi(line[strings.LastIndex(line, " ")+1:])
		require.NoError(t, err, "a counter line: %s", line)
		total += n
	}
	return total
}

// stormRequests is how many connections each storm below sends one replica at once. The storms set
// the bounds to a handful, sixteen waiting beside one or two slots, so almost every request goes
// past the waiting bound, which is the regime a storm of more than about 1,100 requests is for the
// deployed bounds (64 slots, 1,024 waiting), and refusalCost puts what those refusals cost one
// after another past the hub's timeout. The count is kept that small because the clients and the
// hub run in the test's own process: at 400, under -race on a loaded machine, they fell behind
// themselves, and clients failed their connects with the service's fix in place.
const stormRequests = 120

// stormRead is what a storm's clients heard, the service's record of it and the hub's count of the
// requests of it the hub gave up on.
type stormRead struct {
	admitted, failed, pastBound, gaveUp int
	slowest                             time.Duration
	other                               error
}

// readStorm reads a storm once every one of its clients has returned, from errs and took. The hub
// writes each give-up (hubGaveUp) before it refuses that client, so once every client has returned
// the hub's log names every request it gave up on. The service counts each answer only after it
// has sent it, so the read waits until registry has counted one for each client that was admitted
// or refused.
func readStorm(t *testing.T, server *testnats.Server, registry *metrics.Registry, errs []error, took []time.Duration) stormRead {
	t.Helper()
	var storm stormRead
	for index, err := range errs {
		switch {
		case err == nil:
			storm.admitted++
		case !errors.Is(err, nats.ErrAuthorization):
			storm.failed++
			storm.other = err
		}
		storm.slowest = max(storm.slowest, took[index])
	}
	testwait.Until(t, "the service to count every request of the storm", func() (int, bool) {
		recorded := recordedFor(t, registry)
		return recorded, recorded >= len(errs)-storm.failed
	})
	storm.pastBound, storm.gaveUp = refusedFor(t, registry, labelWaitingBound), hubGaveUps(server)
	t.Logf("%d requests: %d admitted, %d past the waiting bound, %d failed otherwise (%v), the slowest client back after %s; the hub gave up on %d",
		len(errs), storm.admitted, storm.pastBound, storm.failed, storm.other, storm.slowest, storm.gaveUp)
	return storm
}

// requireEveryClientHeardInsideTheHubsTimeout fails unless the hub gave up on no request of a
// storm, every client was admitted (a nil error) or refused, and the storm reached what it is for:
// at least half its requests past the waiting bound, read from registry's refusals. It answers how
// many were admitted.
//
// Inside the hub's authorization timeout is the hub's own reading. Its timer runs from the moment
// it sends the request to the moment it reads the answer, and a request it did not give up on was
// answered inside it. A client's own time does not measure that. It adds the dial, the client's
// signature and the hub's work on the CONNECT before the timer starts, all in this one test
// process. Under the race detector on four loaded CPUs those took up to 0.8 s, and clients the hub
// had answered in time came back after more than two seconds.
func requireEveryClientHeardInsideTheHubsTimeout(t *testing.T, server *testnats.Server, registry *metrics.Registry, errs []error, took []time.Duration) int {
	t.Helper()
	storm := readStorm(t, server, registry, errs, took)
	require.Zero(t, storm.gaveUp, "the hub gave up on %d requests it sent the service", storm.gaveUp)
	require.Zero(t, storm.failed, "%d clients failed their connect neither admitted nor refused: %v", storm.failed, storm.other)
	require.GreaterOrEqual(t, storm.pastBound, len(errs)/2, "the storm did not go past the waiting bound, which is the regime it is for")
	return storm.admitted
}

// A storm past the replica's waiting bound must be answered within the deployed hub's timeout.
// The replica refuses excess requests off the goroutine nats.go delivers on; doing the refusal
// work there would hold later requests back until the hub had already refused their clients.
// Two decision slots and sixteen waiting put this storm past the bound even at its smaller size.
// The verdict must show the waiting bound was crossed and the hub gave up on no request.
func TestAStormPastTheWaitingBoundIsAnsweredInsideTheHubsTimeout(t *testing.T) {
	// Not parallel: the hub must receive an answer to every request within its deployed authorization timeout (testnats.CalloutAuthTimeout).
	keys := testnats.NewCalloutKeys(t)
	server, url := startDebugCalloutServer(t, keys)
	sessions := sessionsNamed(t, "ses_storm", stormRequests)
	deps := slowIntrospect(100*time.Millisecond, sessions...)
	registry := metrics.New()
	deps.Metrics = NewMetrics(registry)
	startTuned(t, url, keys, deps, Decide, replicaSlots(2), replicaWaitingBound(16), replicaRefusalWork(refusalCost))

	errs, took := connectAll(t, url, sessions)
	admitted := requireEveryClientHeardInsideTheHubsTimeout(t, server, registry, errs, took)
	require.Positive(t, admitted, "no connection of the storm was admitted")
}

// The hub's log must show that it gave up on a storm answered too late. Refusals past the
// waiting bound take half a second longer than the deployed timeout; the requests inside the
// bound fit that timeout, so their give-ups cannot stand in for missed late refusals.
func TestTheHubCountsAStormAnsweredPastItsTimeout(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	server, url := startDebugCalloutServer(t, keys)
	sessions := sessionsNamed(t, "ses_late_storm", stormRequests)
	deps := slowIntrospect(100*time.Millisecond, sessions...)
	registry := metrics.New()
	deps.Metrics = NewMetrics(registry)
	startTuned(t, url, keys, deps, Decide, replicaSlots(2), replicaWaitingBound(16),
		replicaRefusalWork(testnats.CalloutAuthTimeout*time.Second+500*time.Millisecond))

	errs, took := connectAll(t, url, sessions)
	storm := readStorm(t, server, registry, errs, took)
	require.GreaterOrEqual(t, storm.pastBound, len(errs)/2, "the storm did not go past the waiting bound, which is the regime it is for")
	require.GreaterOrEqual(t, storm.gaveUp, storm.pastBound, "the hub's count missed refusals answered past its timeout: the storms' check cannot see them")
}

// A client can connect without a credential, so the replica must refuse a flood of these
// connections before the hub gives up. Each decision needs no broker call, but the flood still
// outruns one slot and sixteen waiting. Refusals past the bound run off the delivery goroutine
// so they do not delay later requests.
func TestAFloodOfConnectionsHoldingNoCredentialIsAnsweredInsideTheHubsTimeout(t *testing.T) {
	// Not parallel: the hub must receive an answer to every request within its deployed authorization timeout (testnats.CalloutAuthTimeout).
	keys := testnats.NewCalloutKeys(t)
	server, url := startDebugCalloutServer(t, keys)
	registry := metrics.New()
	startTuned(t, url, keys, Deps{Metrics: NewMetrics(registry)}, Decide, replicaSlots(1), replicaWaitingBound(16), replicaRefusalWork(refusalCost))

	errs := make([]error, stormRequests)
	took := make([]time.Duration, stormRequests)
	var wait sync.WaitGroup
	for index := range errs {
		wait.Add(1)
		go func() {
			defer wait.Done()
			began := time.Now()
			nc, err := nats.Connect(url, nats.NoReconnect(), nats.Timeout(10*time.Second))
			took[index], errs[index] = time.Since(began), err
			if err == nil {
				nc.Close()
			}
		}()
	}
	testwait.Returns(t, "every client without a credential to return", wait.Wait)
	admitted := requireEveryClientHeardInsideTheHubsTimeout(t, server, registry, errs, took)
	require.Zero(t, admitted, "a connection holding no credential was admitted")
}
