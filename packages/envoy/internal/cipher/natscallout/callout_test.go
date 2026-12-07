//go:build unix

package natscallout

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
	"github.com/sjawhar/envoy/internal/cipherclient"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// startService runs the auth service against the server at url with keys' seeds, deps and decide,
// stopped when the test ends, and returns once its subscription has reached the server.
func startService(t *testing.T, url string, keys testnats.CalloutKeys, deps Deps, decide decideFunc) *Service {
	t.Helper()
	return startServiceWith(t, serviceSettings(t, url, keys), deps, decide)
}

// startServiceWith is startService with settings of the test's own.
func startServiceWith(t *testing.T, settings Settings, deps Deps, decide decideFunc) *Service {
	t.Helper()
	service, err := start(t.Context(), settings, deps, decide)
	require.NoError(t, err)
	t.Cleanup(service.Close)
	require.NoError(t, service.Ready(testwait.Context(t)), "the auth service's subscription never reached the server")
	return service
}

// replicaOption sets one of a test replica's own settings (replicaSettings). Each replica reads
// only its own, so the tests that tune one run beside each other.
type replicaOption func(*replicaSettings)

func (s Settings) withReplica(options ...replicaOption) Settings {
	rs := deployed()
	for _, option := range options {
		option(&rs)
	}
	s.replica = &rs
	return s
}

func startTuned(t *testing.T, url string, keys testnats.CalloutKeys, deps Deps, decide decideFunc, options ...replicaOption) *Service {
	t.Helper()
	return startServiceWith(t, serviceSettings(t, url, keys).withReplica(options...), deps, decide)
}

func replicaSlots(n int) replicaOption {
	return func(rs *replicaSettings) { rs.slots = n }
}

func replicaWaitingBound(n int) replicaOption {
	return func(rs *replicaSettings) { rs.maxWaiting = n }
}

func replicaRefusingBound(n int) replicaOption {
	return func(rs *replicaSettings) { rs.maxRefusing = n }
}

func replicaLiveness(tick, bound time.Duration) replicaOption {
	return func(rs *replicaSettings) { rs.tick, rs.bound = tick, bound }
}

func replicaBudget(d time.Duration) replicaOption {
	return func(rs *replicaSettings) { rs.budget = d }
}

// replicaRefusalWork uses a sleep to stand in for the CPU each refusal costs, so a storm's worth
// of refusals would take much longer if they ran one at a time on the delivery goroutine.
func replicaRefusalWork(cost time.Duration) replicaOption {
	return func(rs *replicaSettings) { rs.refusalWork = func() { time.Sleep(cost) } }
}

func replicaRedialWait(take func(pass int, wait time.Duration) time.Duration) replicaOption {
	return func(rs *replicaSettings) { rs.redialWait = take }
}

func replicaHoldDelivery(h *deliveryHold) replicaOption {
	return func(rs *replicaSettings) { rs.holdDelivery = h.hold }
}

// serviceSettings are the settings of an auth service that connects to the server at url with
// keys' seeds, each written to a file of the test's own, and admits exampleServices.
func serviceSettings(t *testing.T, url string, keys testnats.CalloutKeys) Settings {
	t.Helper()
	dir := t.TempDir()
	write := func(name, seed string) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte(seed+"\n"), 0o600))
		return path
	}
	return Settings{
		URLs:           []string{url},
		SeedFile:       write("service.seed", keys.ServiceSeed),
		IssuerSeedFile: write("issuer.seed", keys.IssuerSeed),
		XKeySeedFile:   write("xkey.seed", keys.XKeySeed),
		Services:       exampleServices,
	}
}

// connectSession connects to url as s, presenting its token and its proof over the nonce the
// server sends this connection, and hands every asynchronous error the server sends it to errs.
func connectSession(t *testing.T, url string, s *session, errs chan<- error) (*nats.Conn, error) {
	t.Helper()
	sign := func(nonce []byte) ([]byte, error) {
		proof, err := cipherclient.ConnectionProof(s.key, s.token, string(nonce))
		return []byte(proof), err
	}
	options := []nats.Option{
		nats.UserJWT(func() (string, error) { return "-", nil }, sign),
		nats.Token(s.token),
		nats.Timeout(10 * time.Second),
		nats.NoReconnect(),
	}
	if errs != nil {
		options = append(options, nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			select {
			case errs <- err:
			default:
			}
		}))
	}
	nc, err := nats.Connect(url, options...)
	if err == nil {
		t.Cleanup(nc.Close)
	}
	return nc, err
}

// publisher is a static user that may publish every notification topic, as a listener does.
func publisher(t *testing.T) (testnats.StaticUser, string) {
	t.Helper()
	seed, key := testnats.User(t)
	return testnats.StaticUser{NKey: key, Publish: []string{"notifications.>"}, Subscribe: []string{"_INBOX.>"}}, seed
}

// awaitViolation waits for the server's permissions violation naming subject among errs, failing
// the test when it does not come.
func awaitViolation(t *testing.T, errs <-chan error, subject string) {
	t.Helper()
	want := `Permissions Violation for Subscription to "` + subject + `"`
	deadline := time.After(10 * time.Second)
	for {
		select {
		case err := <-errs:
			if strings.Contains(err.Error(), want) {
				return
			}
		case <-deadline:
			t.Fatalf("no %s: the server served the subscription to %s", want, subject)
		}
	}
}

// Through the service, a session's connection receives on its own delivery channel, and its
// subscribe to another session's is refused by the server, by name.
func TestTheHubAdmitsASessionThroughTheService(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	static, staticSeed := publisher(t)
	url := testnats.StartWithCallout(t, keys, static)
	a, b := newSession(t, "ses_a", 15*time.Minute), newSession(t, "ses_b", 15*time.Minute)
	startService(t, url, keys, Deps{Introspect: introspector(a, b)}, Decide)

	errs := make(chan error, 16)
	nc, err := connectSession(t, url, a, errs)
	require.NoError(t, err, "session ses_a was not admitted")
	own, err := nc.SubscribeSync(bus.DeliverSubject(a.id))
	require.NoError(t, err)
	other, err := nc.SubscribeSync(bus.DeliverSubject(b.id))
	require.NoError(t, err)
	require.NoError(t, nc.Flush())

	pub, err := testnats.ConnectSeed(t, url, staticSeed)
	require.NoError(t, err)
	defer pub.Close()
	require.NoError(t, pub.Publish(bus.DeliverSubject(a.id), []byte("for ses_a")))
	require.NoError(t, pub.Publish(bus.DeliverSubject(b.id), []byte("for ses_b")))
	require.NoError(t, pub.Flush())

	msg, err := own.NextMsg(5 * time.Second)
	require.NoError(t, err, "ses_a received nothing on its own channel")
	require.Equal(t, "for ses_a", string(msg.Data))
	awaitViolation(t, errs, bus.DeliverSubject(b.id))
	if served, err := other.NextMsg(500 * time.Millisecond); err == nil {
		t.Fatalf("ses_a received %q on session ses_b's channel", served.Data)
	}
}

// Through the service, the hub refuses the connection of a session whose person Dispatch holds,
// whose token the broker's introspection answers live and held, and admits a session whose person
// it does not hold, on the same hub at the same time: a held person's broker token opens no NATS
// connection, as it opens no broker route.
func TestTheHubRefusesASessionWhosePersonDispatchHolds(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	url := testnats.StartWithCallout(t, keys)
	served, held := newSession(t, "ses_served", 15*time.Minute), newSession(t, "ses_held", 15*time.Minute)
	held.answer.Held = true
	startService(t, url, keys, Deps{Introspect: introspector(served, held)}, Decide)

	_, err := connectSession(t, url, held, nil)
	require.ErrorIs(t, err, nats.ErrAuthorization, "the hub admitted a session whose person Dispatch holds")
	_, err = connectSession(t, url, served, nil)
	require.NoError(t, err, "the hub refused a session whose person Dispatch does not hold")
}

// Through the service, a session answers a request asked on a reply subject naming it
// (bus.SessionReplySubject), as every relay frame, connection probe and agent stream replay asks,
// and the server refuses the same answer on another session's reply
// subject and on a requester's own plain inbox, by name. The watcher, a static user subscribed to
// every reply inbox, hears the one admitted answer and none of the refused ones.
func TestASessionThroughTheServiceAnswersOnlyUnderItsOwnReplyPrefix(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	static, staticSeed := publisher(t)
	url := testnats.StartWithCallout(t, keys, static)
	a, b := newSession(t, "ses_a", 15*time.Minute), newSession(t, "ses_b", 15*time.Minute)
	startService(t, url, keys, Deps{Introspect: introspector(a, b)}, Decide)

	watcher, err := testnats.ConnectSeed(t, url, staticSeed)
	require.NoError(t, err)
	defer watcher.Close()
	heard, err := watcher.SubscribeSync(nats.InboxPrefix + ">")
	require.NoError(t, err)
	require.NoError(t, watcher.Flush())

	errs := make(chan error, 16)
	nc, err := connectSession(t, url, a, errs)
	require.NoError(t, err, "session ses_a was not admitted")
	inbox := nats.NewInbox()
	own := bus.SessionReplySubject(inbox, a.id)
	refused := []string{bus.SessionReplySubject(inbox, b.id), inbox, inbox + ".1"}
	for _, subject := range append([]string{own}, refused...) {
		require.NoError(t, nc.Publish(subject, []byte("done")))
	}
	require.NoError(t, nc.Flush())

	msg, err := heard.NextMsg(5 * time.Second)
	require.NoError(t, err, "the watcher heard nothing of ses_a's answer on its own reply subject %s", own)
	require.Equal(t, own, msg.Subject)
	for _, subject := range refused {
		want := `Permissions Violation for Publish to "` + subject + `"`
		deadline := time.After(10 * time.Second)
	wait:
		for {
			select {
			case err := <-errs:
				if strings.Contains(err.Error(), want) {
					break wait
				}
			case <-deadline:
				t.Fatalf("no %s: the server served ses_a's answer on %s", want, subject)
			}
		}
	}
	if extra, err := heard.NextMsg(500 * time.Millisecond); err == nil {
		t.Fatalf("the watcher heard ses_a's answer on %s, which its grant should refuse", extra.Subject)
	}
}

// Each authorization request the hub sends is sealed to the service's curve key: a second client
// holding the service's NATS user, but not that key, reads bytes that are no JWT. The control is a
// hub configured with no curve key, whose requests that client reads in the clear, and which the
// service refuses under its own label: a request in the clear means every token and proof crossed
// the wire unsealed.
func TestRequestsAreEncryptedToTheServiceKey(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name   string
		sealed bool
	}{{"sealed to the service's key", true}, {"control: a hub with no curve key", false}} {
		t.Run(row.name, func(t *testing.T) {
			keys := testnats.NewCalloutKeys(t)
			config := keys
			if !row.sealed {
				config.XKeyPublic = ""
			}
			url := testnats.StartWithCallout(t, config)
			a := newSession(t, "ses_a", 15*time.Minute)
			log := &logtest.Buffer{}
			service := startService(t, url, keys, Deps{Introspect: introspector(a), Log: slog.New(slog.NewTextHandler(log, nil))}, Decide)

			eavesdropper, err := testnats.ConnectSeed(t, url, keys.ServiceSeed)
			require.NoError(t, err)
			defer eavesdropper.Close()
			seen, err := eavesdropper.SubscribeSync(authSubject)
			require.NoError(t, err)
			require.NoError(t, eavesdropper.Flush())

			_, err = connectSession(t, url, a, nil)
			if row.sealed {
				require.NoError(t, err, "the service did not admit the session")
			} else {
				require.ErrorIs(t, err, nats.ErrAuthorization, "the service admitted a session whose request reached it in the clear")
				// Close waits for the requests in flight, which count their refusals, and then for
				// the reporter's last report, which writes whatever is counted (close, in
				// callout.go; reportWhileRunning, in report.go). So the refusal's line, at error,
				// is in the log once Close returns, with no wait for the reporter's 1 s tick, and
				// one read finds it.
				service.Close()
				logged := log.String()
				lines := log.Lines(labelUnsealed + "=1")
				require.Contains(t, lines, "level=ERROR", "the refusal is not in the broker's log, at error, once the service has closed:\n%s", logged)
			}
			request, err := seen.NextMsgWithContext(testwait.Context(t))
			require.NoError(t, err)
			clear := strings.HasPrefix(string(request.Data), "eyJ")
			if row.sealed {
				require.False(t, clear, "the request reached a holder of the service's user in the clear: %.20q", request.Data)
				require.NotEmpty(t, request.Header.Get(serverXKeyHeader))
			} else {
				require.True(t, clear, "the control's request is not in the clear: %.20q", request.Data)
			}
		})
	}
}

// A request in the clear is refused and logged at error even when the hub has given up on it.
// A drop would hide from the operator that the hub lost its curve key. Wait for the reporter's
// first ERROR line so the two refusals cannot be counted on the same line. Only seven seconds
// pass on the replica's clock, so the reporter leaves the second ERROR line for Close to write.
func TestAnUnsealedRequestIsRefusedEvenWhenTheHubHasGivenUpOnIt(t *testing.T) {
	t.Parallel()
	start := time.Now()
	fake := clocktest.New(start)
	hold := newDeliveryHold()
	keys := testnats.NewCalloutKeys(t)
	config := keys
	config.XKeyPublic = ""
	url := testnats.StartWithCallout(t, config)
	first, late := newSession(t, "ses_first", 15*time.Minute), newSession(t, "ses_late", 15*time.Minute)
	log := &logtest.Buffer{}
	registry := metrics.New()
	deps := Deps{Introspect: introspector(first, late), Log: slog.New(slog.NewTextHandler(log, nil)), Metrics: NewMetrics(registry), Clock: fake}
	service := startTuned(t, url, keys, deps, Decide, replicaHoldDelivery(hold), replicaLiveness(20*time.Millisecond, 10*time.Second))
	t.Cleanup(hold.release)

	_, err := connectSession(t, url, first, nil)
	require.ErrorIs(t, err, nats.ErrAuthorization)
	testwait.Next(t, "the first unsealed refusal reported at error", log.Stream(), func(line string) bool {
		return strings.Contains(line, "unsealed=1") && strings.Contains(line, "level=ERROR")
	})
	hold.arm()
	refused := connectSessionInBackground(t, url, late)
	testwait.Receive(t, "the late request to reach the delivery hold", hold.entered)
	fake.Advance(7 * time.Second)
	hold.release()
	require.ErrorIs(t, testwait.Receive(t, "the late client's refusal", refused), nats.ErrAuthorization)
	testwait.Until(t, "both requests counted as unsealed refusals", func() (string, bool) {
		measured := scrape(t, registry)
		require.NotContains(t, measured, `reason="hub_gave_up"`, "the request in the clear was dropped")
		return measured, strings.Contains(measured, `outcome="refused",reason="unsealed"} 2`)
	})
	service.Close()
	lines := log.Lines("arrived in the clear")
	require.Equal(t, 2, strings.Count(lines, "level=ERROR"), "each request in the clear was not logged at error:\n%s", lines)
	require.Equal(t, 2, strings.Count(lines, "unsealed=1"), "the late request in the clear was not in the closing line:\n%s", lines)
}

// A session's own grant refuses it the authorization subject, and the guard that makes that so is
// the service's, in admit: the control is a stand-in holding the service's keys that answers with
// a grant naming $SYS.>, past it, and the same subscribe is served and receives the next client's
// request.
func TestASessionCannotSubscribeTheAuthSubject(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name   string
		served bool
	}{
		{"the service's decision", false},
		{"control: a stand-in granting $SYS.>, past the guard", true},
	} {
		t.Run(row.name, func(t *testing.T) {
			keys := testnats.NewCalloutKeys(t)
			url := testnats.StartWithCallout(t, keys)
			a, b := newSession(t, "ses_a", 15*time.Minute), newSession(t, "ses_b", 15*time.Minute)
			if row.served {
				standIn := standInGranting(t, url, keys, []string{"_INBOX.>"}, []string{bus.DeliverSubject(a.id), "$SYS.>"})
				defer standIn.Close()
			} else {
				startService(t, url, keys, Deps{Introspect: introspector(a, b)}, Decide)
			}

			errs := make(chan error, 16)
			nc, err := connectSession(t, url, a, errs)
			require.NoError(t, err)
			requests, err := nc.SubscribeSync(authSubject)
			require.NoError(t, err)
			require.NoError(t, nc.Flush())
			if !row.served {
				awaitViolation(t, errs, authSubject)
				return
			}
			_, err = connectSession(t, url, b, nil)
			require.NoError(t, err)
			_, err = requests.NextMsg(5 * time.Second)
			require.NoError(t, err, "the control's grant did not serve the subscribe to %s", authSubject)
		})
	}
}

// Two replicas answer in one queue group, so the server sends each request to one of them: with
// both up, every connection is decided once. After one closes, every client is still admitted:
// the closed replica left the group, so the server sends it nothing. The control's subscriber
// never answers; its callback distinguishes a missing answer from a request never routed to it.
func TestOneStoppedReplicaDelaysNoConnection(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	url := testnats.StartWithCallout(t, keys)
	sessions := make([]*session, 50)
	for index := range sessions {
		sessions[index] = newSession(t, "ses_"+strings.Repeat("a", index+1), 15*time.Minute)
	}
	var stoppedDecided, healthyDecided atomic.Int64
	introspect := introspector(sessions...)
	deps := func(decided *atomic.Int64) Deps {
		return Deps{Introspect: func(ctx context.Context, token string) (oauthwire.Introspection, error) {
			decided.Add(1)
			return introspect(ctx, token)
		}}
	}
	stopped := startService(t, url, keys, deps(&stoppedDecided), Decide)
	startService(t, url, keys, deps(&healthyDecided), Decide)

	for _, s := range sessions[:10] {
		nc, err := connectSession(t, url, s, nil)
		require.NoError(t, err, "%s was not admitted", s.id)
		nc.Close()
	}
	require.EqualValues(t, 10, stoppedDecided.Load()+healthyDecided.Load(),
		"ten connections were decided %d times: the replicas do not share one queue group", stoppedDecided.Load()+healthyDecided.Load())
	stopped.Close()
	stoppedAtClose := stoppedDecided.Load()

	for _, s := range sessions {
		_, err := connectSession(t, url, s, nil)
		require.NoError(t, err, "%s was not admitted", s.id)
	}
	require.EqualValues(t, stoppedAtClose, stoppedDecided.Load(),
		"the closed replica decided %d authorization requests after it left the queue group", stoppedDecided.Load()-stoppedAtClose)

	t.Run("control: the sole replica receives but does not answer", func(t *testing.T) {
		t.Parallel()
		_, url := startQuickCalloutServer(t, keys)
		hung, err := testnats.ConnectSeed(t, url, keys.ServiceSeed)
		require.NoError(t, err)
		defer hung.Close()
		received := make(chan struct{})
		_, err = hung.QueueSubscribe(authSubject, queueGroup, func(*nats.Msg) { close(received) })
		require.NoError(t, err)
		require.NoError(t, hung.FlushWithContext(testwait.Context(t)))

		result := connectSessionInBackground(t, url, sessions[0])
		testwait.Receive(t, "the non-answering replica to receive the broker's authorization request", received)
		require.Error(t, testwait.Receive(t, "the client connection to be refused after its auth request had no answer", result))
	})
}

// Ready answers under a context with no deadline, which is what the broker's own serving context
// is: a Ready that needed one never returned there, so the broker never logged the service up.
func TestReadyNeedsNoDeadline(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	url := testnats.StartWithCallout(t, keys)
	service := startService(t, url, keys, Deps{}, Decide)
	require.NoError(t, service.Ready(context.Background()))
}

// The service's connect error names the hub's URLs by their count, and quotes none of them: the
// broker prints it as it is, and its loader refuses a URL with user info, a query or a fragment,
// but start takes its settings from any caller. Here a URL with a made-up user name and password
// that does not parse, which the bus refuses by its position (bus.checkedNATSURLs) before any
// dial, so the error it wraps holds none of the URL either.
func TestTheConnectErrorNamesTheHubsByCount(t *testing.T) {
	t.Parallel()
	const credential = "madeUpHubUser0123:madeUpHubPassword0123"
	keys := testnats.NewCalloutKeys(t)
	dir := t.TempDir()
	write := func(name, seed string) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte(seed+"\n"), 0o600))
		return path
	}
	_, err := start(t.Context(), Settings{
		URLs:           []string{"nats://hub-a:4222", "nats://" + credential + "@hub-b:4222/%zz"},
		SeedFile:       write("service.seed", keys.ServiceSeed),
		IssuerSeedFile: write("issuer.seed", keys.IssuerSeed),
		XKeySeedFile:   write("xkey.seed", keys.XKeySeed),
		Services:       exampleServices,
	}, Deps{}, Decide)
	require.Error(t, err)
	require.True(t, strings.HasPrefix(err.Error(), "natscallout: connect to the hub's 2 BROKER_NATS_URLS entries: "), "the error does not name the hubs by count: %v", err)
	for i := 0; i+10 <= len(credential); i++ {
		require.NotContains(t, err.Error(), credential[i:i+10], "the connect error quotes the hub URL's credential")
	}
	require.NotContains(t, err.Error(), "hub-b", "the connect error quotes the hub URL")
	// One hub is named in the singular.
	_, err = start(t.Context(), Settings{
		URLs:           []string{"nats://hub-b:4222/%zz"},
		SeedFile:       write("service.seed", keys.ServiceSeed),
		IssuerSeedFile: write("issuer.seed", keys.IssuerSeed),
		XKeySeedFile:   write("xkey.seed", keys.XKeySeed),
		Services:       exampleServices,
	}, Deps{}, Decide)
	require.Error(t, err)
	require.True(t, strings.HasPrefix(err.Error(), "natscallout: connect to the hub's 1 BROKER_NATS_URLS entry: "), "the error does not name one hub in the singular: %v", err)
}
