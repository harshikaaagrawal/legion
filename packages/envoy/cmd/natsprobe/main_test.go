package main

import (
	"bytes"
	"context"
	"crypto"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/cipher/config"
	"github.com/sjawhar/envoy/internal/cipher/identity"
	"github.com/sjawhar/envoy/internal/cipher/natscallout"
	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
	"github.com/sjawhar/envoy/internal/cipherclient"
	"github.com/sjawhar/envoy/internal/ciphertoken"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testport"
	"github.com/sjawhar/envoy/internal/testwait"
)

const daemonAccount = "system:serviceaccount:example-ns:example-daemon"

// armedAtCall records what fake held armed at a stub's last call, which the auth service makes
// while a decision is under way. A nil fake records nothing.
type armedAtCall struct {
	fake    *clocktest.Fake
	mu      sync.Mutex
	decided []time.Time
}

func (a *armedAtCall) record() {
	if a.fake == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.decided = a.fake.Armed()
}

// lastDecision is what the auth service's clock held armed at the stub's last call.
func (a *armedAtCall) lastDecision() []time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.decided
}

// broker is a stub token endpoint that mints tok-N for each trade, bound to the key the trade's
// DPoP proof embeds, for the session the trade names: the binding the auth service's Introspect
// reads back, which expires an hour past now's present. It records what fake held armed at each
// introspection (armedAtCall).
type broker struct {
	armedAtCall
	mu     sync.Mutex
	bound  map[string]oauthwire.Introspection
	server *httptest.Server
	now    clock.Clock
}

// newBroker is a broker stamping on now, recording fake's armed moments where fake is not nil.
func newBroker(t *testing.T, now clock.Clock, fake *clocktest.Fake) *broker {
	t.Helper()
	b := &broker{armedAtCall: armedAtCall{fake: fake}, bound: map[string]oauthwire.Introspection{}, now: now}
	b.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header, _, _ := strings.Cut(r.Header.Get("DPoP"), ".")
		raw, err := base64.RawURLEncoding.DecodeString(header)
		if err != nil {
			http.Error(w, "no proof", http.StatusBadRequest)
			return
		}
		var fields struct {
			JWK jose.JSONWebKey `json:"jwk"`
		}
		if err := json.Unmarshal(raw, &fields); err != nil {
			http.Error(w, "no key", http.StatusBadRequest)
			return
		}
		sum, err := fields.JWK.Thumbprint(crypto.SHA256)
		if err != nil {
			http.Error(w, "no thumbprint", http.StatusBadRequest)
			return
		}
		require.NoError(t, r.ParseForm())
		b.mu.Lock()
		token := fmt.Sprintf("tok-%d", len(b.bound)+1)
		b.bound[token] = oauthwire.Introspection{
			Active: true, Session: r.PostForm.Get(oauthwire.FormSession), Person: "person@example.com",
			ClientID: ciphertoken.ExchangeClientID, ProjectScope: ciphertoken.ProjectScopePerson,
			Thumbprint: base64.RawURLEncoding.EncodeToString(sum), ExpiresAt: b.now.Now().Add(time.Hour).Unix(),
		}
		b.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": token, "token_type": "DPoP", "expires_in": 3600})
	}))
	t.Cleanup(b.server.Close)
	return b
}

func (b *broker) introspect(_ context.Context, token string) (oauthwire.Introspection, error) {
	b.record()
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.bound[token], nil
}

// platformToken is an unsigned JWT naming account, issued at and living life, which the stub
// ServiceToken reads unverified.
func platformToken(account string, at time.Time, life time.Duration) string {
	encode := func(v any) string {
		raw, _ := json.Marshal(v)
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	return encode(map[string]string{"alg": "none"}) + "." +
		encode(map[string]any{"sub": account, "iat": at.Unix(), "exp": at.Add(life).Unix()}) + ".unsigned"
}

// serviceTokens is a stub ServiceToken that reads a platformToken unverified, and records what
// fake held armed at each call (armedAtCall).
type serviceTokens struct{ armedAtCall }

func (s *serviceTokens) read(ctx context.Context, raw string) (identity.Caller, error) {
	s.record()
	return serviceToken(ctx, raw)
}

// serviceToken is a stub ServiceToken: the account, issue and expiry raw names, unverified, the
// account read as BROKER_NATS_SERVICES writes one (config.ParseAccount).
func serviceToken(_ context.Context, raw string) (identity.Caller, error) {
	parts := strings.Split(raw, ".")
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return identity.Caller{}, err
	}
	var claims struct {
		Sub      string
		Iat, Exp int64
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return identity.Caller{}, err
	}
	account, err := config.ParseAccount("the platform token", claims.Sub, claims.Sub)
	if err != nil {
		return identity.Caller{}, err
	}
	return identity.Caller{Account: account, IssuedAt: time.Unix(claims.Iat, 0), Expiry: time.Unix(claims.Exp, 0)}, nil
}

// The probe says what the hub answered: a session's own channel served, another session's refused
// in the server's own words, a connection with no credential not admitted, and a service's grant
// served.
//
// The service's clocktest.Fake holds the stub broker's and service token's stamps, the auth
// service's checks of them (Deps.Now), and each request's decision budget and the heartbeat
// (Deps.Clock). It starts five minutes behind the wall clock's present, read once, which is outside
// the auth service's one-minute proof tolerance, so a proof signed on the wall clock is refused,
// and inside every life of an hour, which the hub's own check of a user's expiry reads on the wall
// clock. Each invocation gets a separate probe fake at the service fake's present for its session's
// connection proof (signed at its client's Now) and --wait. Neither fake moves until the
// connection was admitted and its subscribe flushed, so a session's issuance, signing and both
// checks read one moment, and then each moves only to --wait's moment, 1 s, so no request's budget
// ends while its decision runs.
//
// A served row reads, through the probe's flushed hook, that the connection had recorded no error
// when its subscribe was flushed (nats.go records a refusal on its read loop before the PONG that
// ends the flush), awaits --wait armed on the probe fake, moves both fakes there and reads served.
// A refused row receives the probe's answer with the probe fake never moved, so the refusal came
// through the error handler, not at the wait's end. The session and service-grant rows also read,
// from the auth service's stubs, that each request's budget was armed on the service fake at the
// variant's start plus decideBudget's 1.5 s. Each served variant moves the service fake on by
// --wait once its probe's wait is armed, so each budget-checked variant after the first starts
// after the moment the service started: a budget armed from that moment, a stale reading of the
// service's clock, fails the check from the second served variant on. The auth service's check that
// the hub has given up on a request reads this fake too, carrying a reading of the hub's clock
// forward on it, so from the first request to the last the fake must move less than the hub's
// authorization timeout and hubWholeSeconds add up to, 4 s, or the auth service can drop a later
// request and the probe report it not admitted: with --wait at 1 s, the served variants before the
// last request move it 3 s. Each row runs with the hook and again without it, since the hook
// decides nothing and runs before the probe arms --wait.
func TestNatsprobeSaysWhatTheHubAnswered(t *testing.T) {
	at := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	fake := clocktest.New(at)
	keys := testnats.NewCalloutKeys(t)
	url := testnats.StartWithCallout(t, keys)
	stub := newBroker(t, fake, fake)
	tokens := &serviceTokens{armedAtCall{fake: fake}}
	dir := t.TempDir()
	write := func(name, text string) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte(text), 0o600))
		return path
	}
	services, err := config.ParseNATSServices("daemon/-/*=" + daemonAccount)
	require.NoError(t, err)
	service, err := natscallout.Start(t.Context(), natscallout.Settings{
		URLs: []string{url}, SeedFile: write("service.seed", keys.ServiceSeed),
		IssuerSeedFile: write("issuer.seed", keys.IssuerSeed), XKeySeedFile: write("xkey.seed", keys.XKeySeed), Services: services,
	}, natscallout.Deps{Introspect: stub.introspect, ServiceToken: tokens.read, Now: fake.Now, Clock: fake, Log: slog.New(slog.DiscardHandler)})
	require.NoError(t, err)
	t.Cleanup(service.Close)
	require.NoError(t, service.Ready(testwait.Context(t)))

	environment := map[string]string{
		cipherclient.BrokerURLVar:        stub.server.URL,
		cipherclient.IdentityVar:         cipherclient.IdentityKubernetes,
		cipherclient.MachineTokenFileVar: write("pod-token", "pod-token"),
		cipherclient.SessionVar:          "ses_a",
	}
	getenv := func(name string) string { return environment[name] }
	serviceFile := write("service-token", platformToken(daemonAccount, at, time.Hour))
	const wait = time.Second
	for _, row := range []struct {
		name   string
		args   []string
		exit   int
		output []string
		// decided is the stub that reads what the service fake held armed during the row's
		// decision, for a row whose budget it checks.
		decided func() []time.Time
	}{
		{"a session's own channel", []string{"--subscribe", "notifications.envoy.deliver.ses_a"}, exitServed,
			[]string{"connected as session/ses_a", "served notifications.envoy.deliver.ses_a"}, stub.lastDecision},
		{"another session's channel", []string{"--subscribe", "notifications.envoy.deliver.ses_b"}, exitRefused,
			[]string{"connected as session/ses_a", `refused: Permissions Violation for Subscription to "notifications.envoy.deliver.ses_b"`}, nil},
		{"no credential", []string{"--no-credential", "--subscribe", "notifications.envoy.deliver.ses_a"}, exitNotAdmitted,
			[]string{"not admitted: Authorization Violation"}, nil},
		{"a service's grant", []string{"--service-token-file", serviceFile, "--subscribe", "_INBOX.probe"}, exitServed,
			[]string{"connected as service " + daemonAccount, "served _INBOX.probe"}, tokens.lastDecision},
	} {
		t.Run(row.name, func(t *testing.T) {
			for _, variant := range []struct {
				name   string
				hooked bool
			}{{"with the flush hook", true}, {"with no hook", false}} {
				hooked := variant.hooked
				t.Run(variant.name, func(t *testing.T) {
					start := fake.Now()
					probeFake := clocktest.New(start)
					flushedErr := make(chan error, 1)
					var flushed func(error)
					if hooked {
						flushed = func(err error) { flushedErr <- err }
					}
					var stdout, stderr bytes.Buffer
					done := make(chan int, 1)
					go func() {
						done <- run(probeFake, flushed, append([]string{"--servers", url, "--wait", wait.String()}, row.args...), getenv, &stdout, &stderr)
					}()
					exit, exited := 0, false
					if row.exit == exitServed {
						// --wait armed on the probe fake, or the probe's exit before it, as a probe
						// the hub did not admit makes.
						waitAt := start.Add(wait)
						testwait.Until(t, "the probe's --wait armed for "+waitAt.Format(time.RFC3339Nano)+", or its exit", func() (string, bool) {
							select {
							case exit = <-done:
								exited = true
								return "the probe exited", true
							default:
							}
							armed := probeFake.Armed()
							return fmt.Sprintf("the probe fake holds timers due at %v", armed), slices.ContainsFunc(armed, waitAt.Equal)
						})
						if !exited {
							if hooked {
								require.NoError(t, testwait.Receive(t, "the probe's flush of its subscribe", flushedErr),
									"the connection had recorded an error when its subscribe was flushed")
							}
							probeFake.Set(waitAt)
							fake.Set(waitAt)
						}
					}
					if !exited {
						exit = testwait.Receive(t, "the probe's exit", done)
					}
					require.Equal(t, row.exit, exit, "stdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
					if row.exit != exitServed {
						require.Equal(t, start, probeFake.Now(), "the probe's clock moved, so the answer may have come at the wait's end")
					}
					for _, line := range row.output {
						require.Contains(t, stdout.String(), line)
					}
					require.NotContains(t, stdout.String()+stderr.String(), "tok-")
					if row.decided != nil {
						// decideBudget, 1.5 s, armed on the service's clock as the decision began.
						budget := start.Add(1500 * time.Millisecond)
						require.True(t, slices.ContainsFunc(row.decided(), budget.Equal),
							"the auth service's clock held %v during the decision, want the request's budget armed at %s", row.decided(), budget)
					}
				})
			}
		})
	}
}

// A hub that sends no nonce, as this plain one does, gives the probe nothing to sign a session's
// proof over: it says so, names the credentials such a hub does take, and exits 1, since the hub
// refused nothing. The control is the probe printing cipherclient's error without that hint.
func TestNatsprobeNamesTheCredentialsAHubWithNoAuthServiceTakes(t *testing.T) {
	_, url := testnats.Start(t)
	stub := newBroker(t, clock.Real(), nil)
	pod := filepath.Join(t.TempDir(), "pod-token")
	require.NoError(t, os.WriteFile(pod, []byte("pod-token"), 0o600))
	environment := map[string]string{
		cipherclient.BrokerURLVar:        stub.server.URL,
		cipherclient.IdentityVar:         cipherclient.IdentityKubernetes,
		cipherclient.MachineTokenFileVar: pod,
		cipherclient.SessionVar:          "ses_a",
	}
	var stdout, stderr bytes.Buffer
	exit := run(clock.Real(), nil, []string{"--servers", url, "--wait", "1s", "--subscribe", "notifications.envoy.deliver.ses_a"},
		func(name string) string { return environment[name] }, &stdout, &stderr)
	require.Equal(t, exitFailed, exit, "stdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
	require.Empty(t, stdout.String(), "the probe reported an answer of a hub it never sent a CONNECT")
	require.Contains(t, stderr.String(), "the NATS server sent no nonce to sign, so it runs no auth service and takes no session's broker token")
	require.Contains(t, stderr.String(), "name the credential it does take: --no-credential, --service-token-file or --service-google-audience")
	require.NotContains(t, stderr.String(), "tok-")
}

// The probe says "not admitted", exit 4, only for the hub's own refusal of the connection
// (nats.ErrAuthorization). A connection that fails any other way, here a hub that is not
// listening, is no answer of the hub's: it exits 1, prints nothing on stdout, and says on stderr
// why it could not connect. The control is the TestNatsprobeSaysWhatTheHubAnswered row of a
// connection with no credential, which the hub refuses and the probe reports exit 4.
func TestAnUnreachableHubIsNoRefusal(t *testing.T) {
	var stdout, stderr bytes.Buffer
	exit := run(clock.Real(), nil, []string{"--servers", "nats://" + testport.Refused(t), "--wait", "1s", "--no-credential",
		"--subscribe", "notifications.envoy.deliver.ses_a"}, func(string) string { return "" }, &stdout, &stderr)
	require.Equal(t, exitFailed, exit, "stdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
	require.Empty(t, stdout.String(), "the probe reported an answer of a hub it never reached")
	require.Contains(t, stderr.String(), "natsprobe: connect: ")
}

// A made-up password holding a comma and then nats://, split as --servers is split, leaves its
// head a URL whose port is the password's digits and its tail a URL that names a NATS scheme,
// which the rules let through (a later URL that names one is one a person writes). nats.go dials
// the head, and net's error quotes the port (`dial tcp: address <digits>: invalid port`); the
// probe prints the connection's failure by its class and how many servers it tried, never the
// error's text. nats.go shuffles the servers and returns the last one's error, a refused dial's
// as ErrNoServers, so the tail's port is one net cannot read either (`address 99999: invalid
// port`), and the probe runs ten times: the control, the probe printing nats.Connect's error
// whole, prints the digits in all but about one run in a thousand. The wording is checked without
// stopping the run, so the control reaches the run that prints them.
func TestAnUnreachableHubsErrorPrintsNoPieceOfASplitCredential(t *testing.T) {
	const digits = "8472915603918274"
	// The URL is built here, so no source line holds a URL with a password. Its user is an IP
	// address, so the head's host is one nats.go dials without a lookup.
	split := "nats://127.0.0.1:" + digits + ",nats://madeUpProbeTail@" + "127.0.0.1:99999"
	for range 10 {
		var stdout, stderr bytes.Buffer
		exit := run(clock.Real(), nil, []string{"--servers", split, "--wait", "1s", "--no-credential",
			"--subscribe", "notifications.envoy.deliver.ses_a"}, func(string) string { return "" }, &stdout, &stderr)
		printed := stdout.String() + stderr.String()
		for i := 0; i+10 <= len(digits); i++ {
			require.NotContains(t, printed, digits[i:i+10], "the probe prints a run of the made-up password")
		}
		assert.Equal(t, exitFailed, exit, "stdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
		assert.Contains(t, stderr.String(), "natsprobe: connect: the server's address is no host and port the system can dial (tried the 2 servers --servers names)")
	}
}

// A --servers URL nats.go would read other than as written is refused before any dial, naming the
// URL by its position and printing none of it: here a made-up password holding a "/", which
// nats.go's URL parse reads as a port and quotes. The control is the same probe without the check,
// whose `natsprobe: connect:` line quotes the password's head.
func TestTheProbeRefusesAServerURLItCannotReadPrintingNoneOfIt(t *testing.T) {
	const madeUp = "madeUpProbePassword"
	var stdout, stderr bytes.Buffer
	exit := run(clock.Real(), nil, []string{"--servers", "nats://" + testport.Refused(t) + ",nats://legion:" + madeUp + "/rest@127.0.0.1:1", "--wait", "1s", "--no-credential",
		"--subscribe", "notifications.envoy.deliver.ses_a"}, func(string) string { return "" }, &stdout, &stderr)
	require.Equal(t, exitUsage, exit, "stdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
	require.Empty(t, stdout.String())
	require.Contains(t, stderr.String(), "natsprobe: --servers: NATS server URL 2 of 2 cannot be read")
	require.NotContains(t, stderr.String(), madeUp, "the refusal quotes the password")
}

// A --servers list that begins with an empty entry, then a ws:// URL, then a URL with no scheme
// whose path stops parsing once decoded and whose query holds a made-up token: nats.go drops the
// empty entry, makes the pool ws from the ws:// URL and dials the later URL as ws, whose handshake
// error quotes it, query and all. The probe refuses it by its position in --servers, the empty
// entry counted, before any dial. With the pool read from the first entry, empty or not, the probe
// dialled it and printed the token in most runs.
func TestTheProbeRefusesAWebsocketListsLaterURLAfterAnEmptyEntry(t *testing.T) {
	const madeUp = "madeUpProbeQueryToken0123"
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	var stdout, stderr bytes.Buffer
	exit := run(clock.Real(), nil, []string{"--servers", ",ws://127.0.0.1:1," + listener.Addr().String() + "/%25zz?token=" + madeUp, "--wait", "1s", "--no-credential",
		"--subscribe", "notifications.envoy.deliver.ses_a"}, func(string) string { return "" }, &stdout, &stderr)
	require.Equal(t, exitUsage, exit, "stdout:\n%s\nstderr:\n%s", stdout.String(), stderr.String())
	require.Contains(t, stderr.String(), "natsprobe: --servers: NATS server URL 3 of 3 cannot be read: its path does not parse once decoded")
	require.NotContains(t, stderr.String(), madeUp, "the refusal quotes the token")
}
