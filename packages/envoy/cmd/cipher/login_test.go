// packages/envoy/cmd/cipher/login_test.go
//
// The session name `agent-secrets login` trades under. The broker binds each name to one
// principal, so a person's trade must ask under a name of their own: unset, the exchange
// refuses a person's trade for want of one, and this machine's own name belongs to
// google:<account> the moment the helper has traded under it — after which the person's trade is
// refused, or, trading first, takes the name and the helper's next machine trade is refused
// invalid_grant, which is permanent and stops its renewal loop for good.

package main

//ci:reads packages/contracts/fixtures/short-thumbprint.json TestTheSignInKeyPrintsInTheFixturesShortForm reads it through ../../../contracts/fixtures

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/cipheraddr"
	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
	"github.com/sjawhar/envoy/internal/cipher/proof"
	"github.com/sjawhar/envoy/internal/cipher/secretstore/gcp/gcptest"
	"github.com/sjawhar/envoy/internal/cipherclient"
	"github.com/sjawhar/envoy/internal/oidc/oidctest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// loginBroker is the token, enrollment and session endpoints `agent-secrets login` and the
// commands after it call: it records the session name and the whole form of each trade, hands out
// an enrollment id per registration, answers a session proof naming any enrollment but the last
// one it made exactly as the broker answers one whose lease has lapsed, and answers GET
// /v1/settings with settings, or 404 while it holds none. Its POST /v1/secrets/{name}/reread,
// once rereadAnswer is set, answers a live session's proof with rereadAnswer, a lapsed one 401
// PROOF_INVALID "proof invalid: not live", and a call with no proof 202, and records each call's
// enrollment ("" for none).
type loginBroker struct {
	server *httptest.Server
	mu     sync.Mutex
	// sessions is the session form field of every trade, in order, and forms each trade's form.
	sessions []string
	forms    []url.Values
	// enrollments counts the registrations, and live is the id of the one whose lease the
	// broker still holds; lapse() ends it, as BROKER_LEASE_SECONDS does.
	enrollments int
	live        string
	settings    map[string]any
	// enrollmentID, when set, is the id every registration is answered with.
	enrollmentID string
	// refusal, once set (refuseTrades), answers every trade.
	refusal *loginRefusal
	// rereadAnswer answers a live session's reread; rereads is each reread's enrollment.
	rereadAnswer func(name string) Reread
	rereads      []string
}

// loginRefusal is the answer refuseTrades makes the token endpoint give.
type loginRefusal struct {
	status int
	body   map[string]any
}

// loginTrade is one answer in a script for the token endpoint.
type loginTrade http.HandlerFunc

func newLoginBroker(t *testing.T, script ...loginTrade) *loginBroker {
	t.Helper()
	b := &loginBroker{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/oauth/token", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Errorf("the trade's body did not parse: %v", err)
		}
		b.mu.Lock()
		at := len(b.forms)
		b.sessions = append(b.sessions, r.PostForm.Get("session"))
		b.forms = append(b.forms, r.PostForm)
		refusal := b.refusal
		b.mu.Unlock()
		if refusal != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(refusal.status)
			_ = json.NewEncoder(w).Encode(refusal.body)
			return
		}
		if len(script) == 0 {
			loginTokenAnswer(nil)(w, r)
		} else if at < len(script) {
			script[at](w, r)
		} else {
			t.Errorf("unexpected trade %d after the script's %d answers", at+1, len(script))
			http.Error(w, "unexpected trade", http.StatusBadRequest)
		}
	})
	mux.HandleFunc("GET /v1/settings", func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		settings := b.settings
		b.mu.Unlock()
		if settings == nil {
			http.NotFound(w, r)
			return
		}
		writeLoginJSON(w, settings)
	})
	mux.HandleFunc("POST /v1/enrollments", func(w http.ResponseWriter, _ *http.Request) {
		b.mu.Lock()
		b.enrollments++
		b.live = fmt.Sprintf("enrollment-%d", b.enrollments)
		if b.enrollmentID != "" {
			b.live = b.enrollmentID
		}
		id := b.live
		b.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		writeLoginJSON(w, map[string]any{"enrollment_id": id})
	})
	mux.HandleFunc("GET /v1/enrollments/self", func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		live := b.live
		b.mu.Unlock()
		if proofEnrollment(t, r) != live {
			w.WriteHeader(http.StatusUnauthorized)
			writeLoginJSON(w, map[string]any{"code": "PROOF_INVALID", "error": "proof invalid: not live"})
			return
		}
		writeLoginJSON(w, map[string]any{"enrollment_id": live, "runtime_id": "this-box", "grants": []any{}})
	})
	mux.HandleFunc("POST /v1/secrets/{name}/reread", func(w http.ResponseWriter, r *http.Request) {
		b.mu.Lock()
		answer, live := b.rereadAnswer, b.live
		b.mu.Unlock()
		if answer == nil {
			http.NotFound(w, r)
			return
		}
		enrollment := ""
		if r.Header.Get("Proof") != "" {
			enrollment = proofEnrollment(t, r)
		}
		b.mu.Lock()
		b.rereads = append(b.rereads, enrollment)
		b.mu.Unlock()
		switch {
		case enrollment == "":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"accepted":true}` + "\n"))
		case enrollment != live:
			w.WriteHeader(http.StatusUnauthorized)
			writeLoginJSON(w, map[string]any{"code": "PROOF_INVALID", "error": "proof invalid: not live"})
		default:
			reread := answer(r.PathValue("name"))
			writeLoginJSON(w, map[string]any{"name": reread.Name, "served": reread.Served, "reason": reread.Reason, "type": reread.Type})
		}
	})
	b.server = httptest.NewServer(mux)
	t.Cleanup(b.server.Close)
	return b
}

// lapse ends the lease of the enrollment the broker holds, as BROKER_LEASE_SECONDS does for a
// session nothing renews.
func (b *loginBroker) lapse() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.live = ""
}

// refuseTrades answers every later trade with status and body.
func (b *loginBroker) refuseTrades(status int, body map[string]any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refusal = &loginRefusal{status: status, body: body}
}

// liveEnrollment is the enrollment the broker holds a lease for.
func (b *loginBroker) liveEnrollment() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.live
}

// rereadEnrollments is each reread's enrollment, in order, "" for a call with no proof.
func (b *loginBroker) rereadEnrollments() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.rereads...)
}

// proofEnrollment reads the enrollment a request's session proof names (its `eid` claim).
func proofEnrollment(t *testing.T, r *http.Request) string {
	t.Helper()
	parts := strings.Split(r.Header.Get("Proof"), ".")
	if len(parts) != 3 {
		t.Fatalf("the request carries no session proof: %q", r.Header.Get("Proof"))
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode the proof's claims: %v", err)
	}
	var claims struct {
		EnrollmentID string `json:"eid"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatalf("read the proof's claims: %v", err)
	}
	return claims.EnrollmentID
}

func (b *loginBroker) tradedSessions() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.sessions...)
}

// loginTokenAnswer adds trade-specific fields to an otherwise ordinary token answer.
func loginTokenAnswer(extra map[string]any) loginTrade {
	return func(w http.ResponseWriter, _ *http.Request) {
		body := map[string]any{
			"access_token": "access" + "-token", "token_type": "DPoP", "expires_in": 3600,
			"credential_id": "credential-1", "credential_expires_at": "2099-01-01T00:00:00Z",
		}
		for key, value := range extra {
			body[key] = value
		}
		writeLoginJSON(w, body)
	}
}

func writeLoginJSON(w http.ResponseWriter, body map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}

// userCodeLine is how login tells the person what to type, which the test reads to approve the
// code as that person would.
var userCodeLine = regexp.MustCompile(`type the code (\S+)`)

// approvingWriter approves the device code the moment login prints it, standing in for the
// person at the keyboard.
type approvingWriter struct {
	t      *testing.T
	issuer *oidctest.Issuer
	buf    bytes.Buffer
}

func (w *approvingWriter) Write(p []byte) (int, error) {
	n, err := w.buf.Write(p)
	if match := userCodeLine.FindStringSubmatch(w.buf.String()); match != nil {
		if approveErr := w.issuer.ApproveDeviceCode(match[1]); approveErr != nil {
			w.t.Errorf("the person types the code in: %v", approveErr)
		}
		w.buf.Reset()
	}
	return n, err
}

// forceMetadataMachine makes this machine's identity, for the rest of t, the Google identity
// token a metadata server of the test's own mints (AGENT_SECRETS_MACHINE_IDENTITY=metadata), the
// actor a person's sign-in presents.
func forceMetadataMachine(t *testing.T) {
	t.Helper()
	t.Setenv(cipherclient.IdentityVar, cipherclient.IdentityMetadata)
	t.Setenv(cipherclient.MachineAudienceVar, "agent-secrets-vm")
	gcptest.StartMetadataServer(t, "machine@example.iam.gserviceaccount.com")
}

// TestLoginTradesUnderThePersonsOwnSessionName: login's first trade is the one the broker binds
// the name to, so it must ask under cipherclient.SessionFor and never under
// AGENT_SECRETS_SESSION — which is unset on most boxes, and on the rest is the name this machine
// trades its own identity under.
func TestLoginTradesUnderThePersonsOwnSessionName(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (t.Setenv).
	const person = "ada@example.com"
	for _, machineSession := range []string{"", "machine-of-this-box"} {
		name := "with AGENT_SECRETS_SESSION unset"
		if machineSession != "" {
			name = "with AGENT_SECRETS_SESSION naming this machine's own session"
		}
		t.Run(name, func(t *testing.T) {
			broker := newLoginBroker(t)
			issuer := loginIssuer(t, person)
			keyDir := t.TempDir()
			t.Setenv("AGENT_SECRETS_KEY_DIR", keyDir)
			t.Setenv(cipherclient.SignInDirVar, filepath.Join(t.TempDir(), "signins"))
			t.Setenv(cipherclient.BrokerURLVar, broker.server.URL)
			t.Setenv(cipherclient.SessionVar, machineSession)
			forceMetadataMachine(t)

			stderr := &approvingWriter{t: t, issuer: issuer}
			if err := login(context.Background(), io.Discard, stderr, false); err != nil {
				t.Fatalf("login: %v", err)
			}

			records, err := cipherclient.SignIns(os.Getenv).List()
			if err != nil || len(records) != 1 {
				t.Fatalf("the sign-ins login kept = %+v, %v; want the one it just made", records, err)
			}
			want := cipherclient.SessionFor(records[0])
			traded := broker.tradedSessions()
			if len(traded) != 1 || traded[0] != want {
				t.Fatalf("login traded under %q; want %q, the name every later trade of this sign-in asks under", traded, want)
			}
			if machineSession != "" && strings.Contains(traded[0], machineSession) {
				t.Fatalf("login traded under %q, which carries this machine's own session name: that name belongs to google:<account>", traded[0])
			}
		})
	}
}

// TestASignInWhoseLeaseLapsedRegistersItselfAgain: a sign-in's enrollment that its renewer did not
// keep (signin_renewer.go) ends after BROKER_LEASE_SECONDS. Before this, the record kept the dead
// id and every `agent-secrets NAME -- cmd`, `request` and `status` on the box failed until
// somebody ran `agent-secrets login` again — which made a second box key and a second sign-in
// on that person's own list. The box registers the session again under the same box key
// instead, once, and writes the fresh id into the record it already has.
func TestASignInWhoseLeaseLapsedRegistersItselfAgain(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (t.Setenv).
	const person = "ada@example.com"
	broker := newLoginBroker(t)
	issuer := loginIssuer(t, person)
	keyDir := t.TempDir()
	t.Setenv("AGENT_SECRETS_KEY_DIR", keyDir)
	t.Setenv(cipherclient.SignInDirVar, filepath.Join(t.TempDir(), "signins"))
	t.Setenv(cipherclient.BrokerURLVar, broker.server.URL)
	t.Setenv(cipherclient.SessionVar, "")
	forceMetadataMachine(t)
	t.Setenv("AGENT_SECRETS_HELPER_SOCK", filepath.Join(t.TempDir(), "absent.sock"))

	signInForTest(t, issuer)
	store := cipherclient.SignIns(os.Getenv)
	first, err := store.Choose("")
	if err != nil {
		t.Fatalf("the sign-in setup kept: %v", err)
	}
	broker.lapse()

	_, signer, err := selectSigner(keyDir, io.Discard, true)
	if err != nil {
		t.Fatalf("selectSigner after the lease lapsed: %v", err)
	}
	if _, _, err := newClient(cipheraddr.New(broker.server.URL)).Self(context.Background(), signer); err != nil {
		t.Fatalf("a call on a lapsed sign-in = %v; want the session registered again and the call answered", err)
	}

	kept, err := store.Choose("")
	if err != nil {
		t.Fatalf("the sign-in after the re-registration: %v", err)
	}
	switch {
	case kept.EnrollmentID == first.EnrollmentID:
		t.Fatalf("the record still names %s, the enrollment the broker no longer holds", kept.EnrollmentID)
	case kept.EnrollmentID != broker.liveEnrollment():
		t.Fatalf("the record names %s; want %s, the enrollment the broker now holds", kept.EnrollmentID, broker.liveEnrollment())
	case kept.Thumbprint != first.Thumbprint:
		t.Fatalf("the box key changed from %s to %s; want the same key, so the person's list keeps one sign-in for this box", first.Thumbprint, kept.Thumbprint)
	}
	if records, err := store.List(); err != nil || len(records) != 1 {
		t.Fatalf("the box holds %+v, %v; want the one sign-in it started with", records, err)
	}
}

// TestASignInRegisteredAgainOnTheWaySaysItCannotBeKeptRenewed: a command that registers the
// sign-in's next enrollment on the way keeps that one renewed too, and where it cannot, says so on
// stderr as it did for the first: two lines here, one for each enrollment, since the renewal
// directory's place is taken by a file.
func TestASignInRegisteredAgainOnTheWaySaysItCannotBeKeptRenewed(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process.
	const person = "ada@example.com"
	broker := newLoginBroker(t)
	issuer := loginIssuer(t, person)
	keyDir := t.TempDir()
	t.Setenv("AGENT_SECRETS_KEY_DIR", keyDir)
	t.Setenv(cipherclient.SignInDirVar, filepath.Join(t.TempDir(), "signins"))
	t.Setenv(cipherclient.BrokerURLVar, broker.server.URL)
	t.Setenv(cipherclient.SessionVar, "")
	forceMetadataMachine(t)
	t.Setenv("AGENT_SECRETS_HELPER_SOCK", filepath.Join(t.TempDir(), "absent.sock"))
	signInForTest(t, issuer)
	store := cipherclient.SignIns(os.Getenv)
	if err := os.WriteFile(store.RenewalDir(person), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	broker.lapse()

	var stderr strings.Builder
	_, signer, err := selectSigner(keyDir, &stderr, true)
	if err != nil {
		t.Fatalf("selectSigner after the lease lapsed: %v", err)
	}
	if _, _, err := newClient(cipheraddr.New(broker.server.URL)).Self(context.Background(), signer); err != nil {
		t.Fatalf("a call on a lapsed sign-in = %v; want the session registered again and the call answered", err)
	}
	want := "agent-secrets: " + person + "'s sign-in enrollment is not kept renewed ("
	if got := strings.Count(stderr.String(), want); got != 2 {
		t.Fatalf("stderr %q holds %d lines %q…; want 2, one for each enrollment the command kept", stderr.String(), got, want)
	}
}

// TestARenewersTradeIsTheRegistrationsTrade: the trade a sign-in's renewer makes to keep its
// credential live (tradeForRenewal) is the one the registration makes (tradeSignIn): a fresh
// identity token from the kept refresh token, beside this machine's own identity, under the
// person's own session name, answered the credential's expiry. A machine told of no sign-in
// client trades nothing and answers errSignInUnrenewable, which the renewer stops trading on.
func TestARenewersTradeIsTheRegistrationsTrade(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process.
	const person = "ada@example.com"
	broker := newLoginBroker(t)
	issuer := loginIssuer(t, person)
	t.Setenv("AGENT_SECRETS_KEY_DIR", t.TempDir())
	t.Setenv(cipherclient.SignInDirVar, filepath.Join(t.TempDir(), "signins"))
	t.Setenv(cipherclient.BrokerURLVar, broker.server.URL)
	t.Setenv(cipherclient.SessionVar, "")
	forceMetadataMachine(t)
	signInForTest(t, issuer)
	record, err := cipherclient.SignIns(os.Getenv).Choose("")
	if err != nil {
		t.Fatal(err)
	}
	key, err := record.Key()
	if err != nil {
		t.Fatal(err)
	}
	trade := tradeForRenewal(cipheraddr.New(broker.server.URL))
	expires, err := trade(context.Background(), record, key)
	if want := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC); err != nil || !expires.Equal(want) {
		t.Fatalf("the renewer's trade = %s, %v; want the credential's expiry the broker answered, %s", expires, err, want)
	}
	want := cipherclient.SessionFor(record)
	if traded := broker.tradedSessions(); len(traded) != 2 || traded[1] != want {
		t.Fatalf("the broker was traded under %q; want the registration's trade and the renewer's, with the latter under %q", traded, want)
	}

	t.Setenv(cipherclient.SignInClientIDVar, "")
	t.Setenv(cipherclient.SignInClientSecretFileVar, "")
	if _, err := trade(context.Background(), record, key); !errors.Is(err, errSignInUnrenewable) {
		t.Fatalf("the renewer's trade on a machine told of no sign-in client = %v, want errSignInUnrenewable", err)
	}
	if traded := broker.tradedSessions(); len(traded) != 2 {
		t.Fatalf("the broker was traded %d times; want no trade where nothing could renew the sign-in", len(traded))
	}
}

// TestARenewerTradesWithTheFilesItsCommandNamedRelatively: a command run in a directory that
// names the sign-in client's secret file relative to it starts a renewer that runs in /. The
// renewer's environment names that file by its absolute path (renewerEnv), so its trade from /
// reads the file the command read and goes through, as the command's own did. Kept as it came,
// the path names a file under / that is not there, and every trade of the renewer fails.
func TestARenewerTradesWithTheFilesItsCommandNamedRelatively(t *testing.T) {
	// Not parallel: it changes the working directory and environment of the whole process.
	const person = "ada@example.com"
	broker := newLoginBroker(t)
	issuer := loginIssuer(t, person)
	t.Setenv("AGENT_SECRETS_KEY_DIR", t.TempDir())
	t.Setenv(cipherclient.SignInDirVar, filepath.Join(t.TempDir(), "signins"))
	t.Setenv(cipherclient.BrokerURLVar, broker.server.URL)
	t.Setenv(cipherclient.SessionVar, "")
	forceMetadataMachine(t)
	signInForTest(t, issuer)
	record, err := cipherclient.SignIns(os.Getenv).Choose("")
	if err != nil {
		t.Fatal(err)
	}
	key, err := record.Key()
	if err != nil {
		t.Fatal(err)
	}
	secret, err := os.ReadFile(os.Getenv(cipherclient.SignInClientSecretFileVar))
	if err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	if err := os.WriteFile(filepath.Join(work, "client-secret"), secret, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(work)
	t.Setenv(cipherclient.SignInClientSecretFileVar, "client-secret")
	for _, variable := range renewerEnv(os.Environ(), person, work) {
		name, value, _ := strings.Cut(variable, "=")
		t.Setenv(name, value)
	}
	t.Chdir("/")
	expires, err := tradeForRenewal(cipheraddr.New(broker.server.URL))(context.Background(), record, key)
	if err != nil || expires.IsZero() {
		t.Fatalf("the renewer's trade from / = %s, %v; want it to read the secret file its command named relative to %s", expires, err, work)
	}
}

// loginIssuer is the device-flow issuer this machine is told to sign people in at, with the
// client's own secret in a file as the deployment gives it.
func loginIssuer(t *testing.T, person string) *oidctest.Issuer {
	t.Helper()
	const deviceStem = "example-device-"
	const clientID, clientSecret = deviceStem + "client", deviceStem + "secret"
	issuer := oidctest.New(t)
	issuer.EnableDeviceFlow(issuer.PublishKey(t, "google-key"), clientID, clientSecret)
	issuer.SignInByDefault(map[string]any{"sub": person, "email": person, "email_verified": true})
	t.Setenv(cipherclient.SignInIssuerVar, issuer.URL())
	t.Setenv(cipherclient.SignInClientIDVar, clientID)
	t.Setenv(cipherclient.SignInClientSecretFileVar, writeLoginFile(t, "client-secret", clientSecret))
	return issuer
}

// signInForTest sets up a sign-in without waiting the device-code poll's minimum interval.
// Tests of the login itself must call login instead.
func signInForTest(t *testing.T, issuer *oidctest.Issuer) {
	t.Helper()
	ctx := testwait.Context(t)
	flow, err := cipherclient.SignInFlow(clientGetenv)
	if err != nil {
		t.Fatalf("read the sign-in client: %v", err)
	}
	if flow == nil || flow.Issuer != issuer.URL() {
		t.Fatal("the sign-in client must be configured for the test issuer")
	}
	authorization, err := flow.Start(ctx)
	if err != nil {
		t.Fatalf("start the device sign-in: %v", err)
	}
	if err := issuer.ApproveDeviceCode(authorization.UserCode); err != nil {
		t.Fatalf("approve the device sign-in: %v", err)
	}

	form := url.Values{
		"grant_type":    {"urn:ietf:params:oauth:grant-type:device_code"},
		"device_code":   {authorization.DeviceCode},
		"client_id":     {flow.ClientID},
		"client_secret": {flow.ClientSecret},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, issuer.URL()+"/token", strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatalf("make the device token request: %v", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := flow.HTTP.Do(req)
	if err != nil {
		t.Fatalf("redeem the approved device code: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("redeem the approved device code: HTTP %d, want 200", resp.StatusCode)
	}
	var token struct {
		IDToken      string `json:"id_token"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&token); err != nil {
		t.Fatalf("read the device token answer: %v", err)
	}
	if token.IDToken == "" || token.RefreshToken == "" {
		t.Fatal("the device token answer must carry both an ID token and a refresh token")
	}
	person, err := cipherclient.PersonOf(token.IDToken)
	if err != nil {
		t.Fatalf("read the person from the ID token: %v", err)
	}

	key, err := proof.NewKey()
	if err != nil {
		t.Fatalf("make the sign-in box key: %v", err)
	}
	thumbprint, err := proof.Thumbprint(&key.PublicKey)
	if err != nil {
		t.Fatalf("read the sign-in box key's thumbprint: %v", err)
	}
	record := cipherclient.SignInRecord{
		Person: person, Issuer: flow.Issuer, ClientID: flow.ClientID,
		RefreshToken: token.RefreshToken, BoxKey: string(keyPEM(key)), Thumbprint: thumbprint,
		SignedInAt: time.Now().UTC(),
	}
	if _, err := registerSignInSession(ctx, record, key); err != nil {
		t.Fatalf("register the sign-in session: %v", err)
	}
}

// writeLoginFile writes content into a file of the test's own directory and answers its path.
func writeLoginFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestLoginsSessionNameIsTheOneEveryLaterTradeAsks pins the name itself: the person's address
// and the box key's thumbprint, which is what tells two boxes of one person apart, and which
// registerSignInSession and SignInAuthority.Current ask under too.
func TestLoginsSessionNameIsTheOneEveryLaterTradeAsks(t *testing.T) {
	t.Parallel()
	record := cipherclient.SignInRecord{Person: "ada@example.com", Thumbprint: "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG"}
	if got, want := cipherclient.SessionFor(record), "signin-ada@example.com-abcdefghijkl"; got != want {
		t.Fatalf("SessionFor = %q, want %q", got, want)
	}
	if _, err := url.ParseQuery("session=" + url.QueryEscape(cipherclient.SessionFor(record))); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(fmt.Sprint(cipherclient.SessionFor(record)), " ") {
		t.Fatal("the session name carries a space, which no form field of a trade may")
	}
}

// TestASignInsFailedTradeNamesOnlyTheCureOfItsClass: a kept sign-in whose session lapsed trades
// again on the next call (registerSignInSession), and a trade the broker refuses tells the person
// only what cures that refusal, in the broker's own words and nothing added: a sign-in the broker
// revoked names `agent-secrets login` once, as the broker words it; a machine the deployment does
// not list names no login, which would not list it; a person Dispatch holds names no login, since
// a new sign-in on the box makes a second box key and changes nothing; and a broker that answers
// 503 names none either, since the next trade may be served.
func TestASignInsFailedTradeNamesOnlyTheCureOfItsClass(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (t.Setenv).
	const held = "ada@example.com's credentials are held by Dispatch; they work again when ada@example.com signs in to Dispatch, or when Dispatch can confirm ada@example.com with Google again"
	for _, tc := range []struct {
		name   string
		status int
		body   map[string]any
		logins int // how often the error names agent-secrets login, in any form
	}{
		// The broker's words for a revoked sign-in (internal/cipher/oauth, Provider.personSignIn).
		{"a sign-in the broker revoked", http.StatusBadRequest, map[string]any{"error": "invalid_grant",
			"error_description": "ada@example.com revoked this machine's sign-in, so the key this proof was signed with trades nothing. Sign in again with `agent-secrets login`."}, 1},
		// The broker's words for a machine no entry lists (internal/cipher/identity/google),
		// as the token endpoint answers them.
		{"a machine the deployment does not list", http.StatusBadRequest, map[string]any{"error": "invalid_request",
			"error_description": "The subject token was refused: no entry lists the Google account box@fleet.iam.gserviceaccount.com, which the actor token names as the machine."}, 0},
		{"a person Dispatch holds", http.StatusBadRequest, map[string]any{"error": "membership_held", "error_description": held}, 0},
		{"a broker that answers 503", http.StatusServiceUnavailable, map[string]any{"error": "unavailable"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const person = "ada@example.com"
			broker := newLoginBroker(t)
			issuer := loginIssuer(t, person)
			keyDir := t.TempDir()
			t.Setenv("AGENT_SECRETS_KEY_DIR", keyDir)
			t.Setenv(cipherclient.SignInDirVar, filepath.Join(t.TempDir(), "signins"))
			t.Setenv(cipherclient.BrokerURLVar, broker.server.URL)
			t.Setenv(cipherclient.SessionVar, "")
			forceMetadataMachine(t)
			t.Setenv("AGENT_SECRETS_HELPER_SOCK", filepath.Join(t.TempDir(), "absent.sock"))
			signInForTest(t, issuer)
			broker.lapse()
			broker.refuseTrades(tc.status, tc.body)

			_, signer, err := selectSigner(keyDir, io.Discard, true)
			if err == nil {
				_, _, err = newClient(cipheraddr.New(broker.server.URL)).Self(context.Background(), signer)
			}
			if err == nil {
				t.Fatal("a call whose trade the broker refused succeeded")
			}
			got := err.Error()
			if told := strings.Count(got, cipherclient.SignInCommand); told != tc.logins {
				t.Fatalf("the error reads %q; it names %s %d times, want %d", got, cipherclient.SignInCommand, told, tc.logins)
			}
			if strings.Contains(got, "run: ") {
				t.Fatalf("the error reads %q; want the broker's words and no hint added to them", got)
			}
			if tc.body["error_description"] != nil && !strings.Contains(got, tc.body["error_description"].(string)) {
				t.Errorf("the error reads %q; want the broker's own words %q", got, tc.body["error_description"])
			}
		})
	}
}

// TestLoginFindsTheMachineWithNoSetting: a person signs in on a machine whose identity nothing
// configures, and `agent-secrets login` finds it from the broker's exchange audience: the trade
// carries the metadata server's identity token as its actor. A broker that names no exchange
// audience is refused naming that, since a sign-in has no machine to act on.
func TestLoginFindsTheMachineWithNoSetting(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (t.Setenv); it signals the test process or changes its signal handling (main.run, main.cmdLogin, signal.NotifyContext); it sets a package variable the package's other tests read (clientConfig set in cleanup).
	for _, row := range []struct {
		name     string
		audience string
		exit     int
	}{
		{"the broker names its audience", "agent-secrets-vm", 0},
		{"the broker names none", "", 1},
	} {
		t.Run(row.name, func(t *testing.T) {
			broker := newLoginBroker(t)
			broker.settings = storeSettings("gcp", row.audience)
			issuer := loginIssuer(t, "ada@example.com")
			metadata := gcptest.StartMetadataServer(t, "machine@example.iam.gserviceaccount.com")

			t.Setenv("HOME", t.TempDir())
			t.Setenv(cipherclient.SignInDirVar, filepath.Join(t.TempDir(), "signins"))
			t.Setenv(cipherclient.BrokerURLVar, broker.server.URL)
			t.Setenv(cipherclient.SessionVar, "")
			t.Setenv(cipherclient.IdentityVar, "")
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
			t.Cleanup(func() { clientConfig = nil })

			var stdout bytes.Buffer
			stderr := &approvingWriter{t: t, issuer: issuer}
			code := run([]string{"login"}, &stdout, stderr)
			if code != row.exit {
				t.Fatalf("login: exit %d, want %d (stderr %q)", code, row.exit, stderr.buf.String())
			}
			broker.mu.Lock()
			forms := slices.Clone(broker.forms)
			broker.mu.Unlock()
			if row.exit == 1 {
				if !strings.Contains(stderr.buf.String(), "names no exchange audience") || len(forms) != 0 {
					t.Fatalf("stderr %q, %d trades; want the refusal naming the broker's missing exchange audience, and no trade", stderr.buf.String(), len(forms))
				}
				if n := metadata.TotalRequests(); n != 0 {
					t.Fatalf("the metadata server saw %d requests; a broker naming no audience asks it nothing", n)
				}
				return
			}
			if len(forms) != 1 || forms[0].Get("actor_token") != "metadata-identity-token" || forms[0].Get("actor_token_type") != oauthwire.ActorTokenTypeMachine {
				t.Fatalf("the trades = %v; want one whose actor is the metadata server's identity token", forms)
			}
		})
	}
}

// loginPromptObserver watches the lines as login prints them, before the approval wait.
type loginPromptObserver func(string)

func (observe loginPromptObserver) Write(p []byte) (int, error) {
	observe(string(p))
	return len(p), nil
}

// TestLoginWithApproveFollowsTheStateTable drives the CLI against an issuer and a scripted broker.
func TestLoginWithApproveFollowsTheStateTable(t *testing.T) {
	const (
		person         = "person@example.com"
		code           = "WXYZ-2345"
		expiresAt      = "2099-01-02T03:04:05Z"
		answerPage     = "https://broker.example/credentials/machine"
		configuredPage = "https://dispatch.example"
		revoked        = "This machine's sign-in was revoked. Sign in again with `agent-secrets login`."
		sessions       = "Sessions started before this sign-in act under the sign-in they started with until they restart."
	)
	approved := loginTokenAnswer(map[string]any{
		"scope": "person approve", "approve_request": map[string]any{"state": "approved"},
	})
	state := func(name string) loginTrade {
		return loginTokenAnswer(map[string]any{"approve_request": map[string]any{"state": name}})
	}
	hang := loginTrade(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	for _, row := range []struct {
		name                         string
		polls                        []loginTrade
		exit                         int
		stdout, stderr               string
		page                         string
		approveOrigin, brokerCode    string
		noVerificationURI            bool
		wantDecisionDeadline         bool
		ordinary, older, googleFails bool
		earlier                      bool
	}{
		{
			name: "opening", polls: []loginTrade{
				loginTokenAnswer(map[string]any{
					"scope": "person disapprove", "approve_request": map[string]any{"state": "pending"},
				}), approved,
			},
			page: configuredPage + "/credentials/machine", approveOrigin: configuredPage + "///", brokerCode: code + "\nsecond line",
		},
		{name: "without the flag", ordinary: true},
		{name: "confirmed", polls: []loginTrade{approved}, stdout: sessions, page: answerPage},
		{name: "confirmed after a broker outage", polls: []loginTrade{func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			writeLoginJSON(w, map[string]any{"error": "temporarily_unavailable"})
		}, approved}, stdout: sessions, page: answerPage},
		{name: "refused", polls: []loginTrade{state("refused")}, exit: 77, stderr: "refused", page: answerPage},
		{name: "the wait runs out", polls: []loginTrade{hang}, exit: 75, stderr: "the approve wait timed out.", page: answerPage, wantDecisionDeadline: true},
		{name: "expired", polls: []loginTrade{state("expired")}, exit: 75, stderr: "expired undecided", page: answerPage},
		{name: "revoked while waiting", polls: []loginTrade{func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			writeLoginJSON(w, map[string]any{"error": "invalid_grant", "error_description": revoked})
		}}, exit: 1, stderr: revoked, page: answerPage},
		{name: "interrupted", polls: []loginTrade{func(w http.ResponseWriter, r *http.Request) {
			// FindProcess hands back a Process that holds a handle (a pidfd on Linux), which the
			// case releases once it has sent the interrupt.
			self, err := os.FindProcess(os.Getpid())
			if err == nil {
				err = errors.Join(self.Signal(os.Interrupt), self.Release())
			}
			if err != nil {
				t.Errorf("interrupt login: %v", err)
			}
			hang(w, r)
		}}, exit: 75, stderr: "the approve wait was interrupted.", page: answerPage, wantDecisionDeadline: true},
		{name: "an older broker", older: true, exit: 1, stderr: "the broker opened no approve request. The sign-in holds person alone."},
		{name: "the page from the answer", polls: []loginTrade{approved}, page: answerPage},
		{name: "no page known", polls: []loginTrade{approved}, page: "Dispatch's machine-login page (/credentials/machine)", noVerificationURI: true},
		{name: "an earlier sign-in on this machine", polls: []loginTrade{approved}, page: answerPage, earlier: true},
		{name: "Google never approves", googleFails: true, exit: 1, stderr: "expired_token"},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Setenv(cipherclient.SignInDirVar, filepath.Join(t.TempDir(), "signins"))
			t.Setenv("AGENT_SECRETS_HELPER_SOCK", filepath.Join(t.TempDir(), "absent.sock"))
			t.Setenv("AGENT_SECRETS_APPROVE_URL", row.approveOrigin)
			t.Cleanup(func() { clientConfig = nil })
			oldInterval, oldTimeout := approvePollInterval, signInTimeout
			approvePollInterval, signInTimeout = time.Millisecond, 4*time.Second
			t.Cleanup(func() { approvePollInterval, signInTimeout = oldInterval, oldTimeout })

			verificationURI := answerPage
			if row.noVerificationURI {
				verificationURI = ""
			}
			brokerCode := row.brokerCode
			if brokerCode == "" {
				brokerCode = code
			}
			var script []loginTrade
			switch {
			case row.googleFails:
			case row.ordinary, row.older:
				script = []loginTrade{loginTokenAnswer(nil)}
			default:
				script = append([]loginTrade{loginTokenAnswer(map[string]any{
					"approve_request": map[string]any{
						"state": "pending", "code": brokerCode, "expires_at": expiresAt, "verification_uri": verificationURI,
					},
				})}, row.polls...)
			}
			broker := newLoginBroker(t, script...)
			t.Setenv(cipherclient.BrokerURLVar, broker.server.URL)
			forceMetadataMachine(t)
			issuer := loginIssuer(t, person)

			store := cipherclient.SignIns(os.Getenv)
			var earlierKey string
			if row.earlier {
				key, err := proof.NewKey()
				if err != nil {
					t.Fatal(err)
				}
				earlierKey, err = proof.Thumbprint(&key.PublicKey)
				if err != nil {
					t.Fatal(err)
				}
				if err := store.Write(cipherclient.SignInRecord{
					Person: person, RefreshToken: "not-a-secret-refresh-token", BoxKey: string(keyPEM(key)), Thumbprint: earlierKey,
				}); err != nil {
					t.Fatal(err)
				}
			}

			args := []string{"login", "--approve"}
			if row.ordinary {
				args = args[:1]
			}
			var stdout, stderr bytes.Buffer
			var sawRecordAtPrompt bool
			printedCode := brokerCode
			if strings.Contains(brokerCode, "\n") {
				printedCode = strconv.Quote(brokerCode)
			}
			observe := loginPromptObserver(func(text string) {
				if strings.Contains(text, printedCode) {
					record, err := store.Read(store.Path(person))
					sawRecordAtPrompt = err == nil && record.EnrollmentID == "enrollment-1" && record.Thumbprint != earlierKey
				}
			})
			var google io.Writer = &approvingWriter{t: t, issuer: issuer}
			if row.googleFails {
				google = loginPromptObserver(func(text string) {
					if userCodeLine.MatchString(text) {
						issuer.ExpireDeviceCodes()
					}
				})
			}
			if exit := run(args, &stdout, io.MultiWriter(&stderr, google, observe)); exit != row.exit {
				t.Fatalf("login exit = %d, want %d (stderr %q)", exit, row.exit, stderr.String())
			}

			broker.mu.Lock()
			forms := slices.Clone(broker.forms)
			broker.mu.Unlock()
			if len(forms) != len(script) {
				t.Fatalf("login made %d trades, want %d (stderr %q)", len(forms), len(script), stderr.String())
			}
			if row.stderr != "" && !strings.Contains(stderr.String(), row.stderr) {
				t.Errorf("stderr = %q, want %q", stderr.String(), row.stderr)
			}
			if row.googleFails {
				return
			}
			record, err := store.Read(store.Path(person))
			if err != nil || record.EnrollmentID != "enrollment-1" || len(record.Thumbprint) != 43 {
				t.Fatalf("login did not keep its sign-in and enrollment: %v", err)
			}
			for at, form := range forms {
				var want []string
				if at == 0 && !row.ordinary {
					want = []string{"true"}
				}
				if got := form[oauthwire.FormApprove]; !slices.Equal(got, want) {
					t.Errorf("trade %d sent approve=%q, want %q", at+1, got, want)
				}
				if form.Has("scope") || form.Get(oauthwire.FormSession) != cipherclient.SessionFor(record) {
					t.Errorf("trade %d: scope=%q, session=%q, want no scope and the recorded sign-in's session", at+1, form["scope"], form.Get(oauthwire.FormSession))
				}
			}
			if row.ordinary {
				if want := person + " is signed in on this machine (enrollment enrollment-1)\n"; stdout.String() != want {
					t.Errorf("stdout = %q, want %q", stdout.String(), want)
				}
				if text := stderr.String(); !userCodeLine.MatchString(text) || strings.Count(text, "\n") != 1 ||
					strings.Contains(text, code) || strings.Contains(text, "key ") {
					t.Errorf("stderr = %q, want only the Google sign-in prompt", text)
				}
				return
			}
			if row.older {
				if strings.Contains(stderr.String(), "key ") || strings.Contains(stderr.String(), code) {
					t.Errorf("stderr = %q, want no approval prompt without a request", stderr.String())
				}
				return
			}
			if !sawRecordAtPrompt {
				t.Error("the approve code printed before the new sign-in and enrollment were recorded")
			}
			text := stderr.String()
			for _, want := range []string{row.page, printedCode, "key " + record.Thumbprint[:12] + "…"} {
				if !strings.Contains(text, want) {
					t.Errorf("stderr = %q, want %q", text, want)
				}
			}
			if row.approveOrigin != "" && strings.Contains(text, answerPage) {
				t.Errorf("stderr = %q, want only the configured approval page", text)
			}
			if printedCode != brokerCode && strings.Contains(text, brokerCode) {
				t.Errorf("stderr = %q, want only the quoted code", text)
			}
			if row.exit == 0 {
				for _, want := range []string{"The sign-in holds approve.", row.stdout} {
					if !strings.Contains(stdout.String(), want) {
						t.Errorf("stdout = %q, want %q", stdout.String(), want)
					}
				}
			}
			if row.exit == 75 || row.exit == 77 {
				for _, want := range []string{"holds person alone", "stays live", "Dispatch's Settings", "agent-secrets login --approve", "new box key"} {
					if !strings.Contains(text, want) {
						t.Errorf("stderr = %q, want %q", text, want)
					}
				}
			}
			if row.wantDecisionDeadline && !strings.Contains(text, "until "+expiresAt) {
				t.Errorf("stderr = %q, want the decision deadline %s", text, expiresAt)
			}
			if row.earlier {
				notice, _, _ := strings.Cut(text, row.page)
				for _, want := range []string{"earlier sign-in", "key " + earlierKey[:12] + "…", "stays live", "Dispatch's Settings"} {
					if !strings.Contains(notice, want) {
						t.Errorf("stderr before the approval page = %q, want %q", notice, want)
					}
				}
			}
		})
	}
}

// TestLoginWithApproveTakesNoArgument distinguishes a known boolean flag from an unknown flag.
func TestLoginWithApproveTakesNoArgument(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Cleanup(func() { clientConfig = nil })
	var stderr bytes.Buffer
	exit := run([]string{"login", "--approve", "x"}, io.Discard, &stderr)
	if exit != 2 || stderr.String() != "agent-secrets login: "+unexpectedArgument+"\n" {
		t.Fatalf("login --approve x = %d (stderr %q), want 2 and the positional argument refusal", exit, stderr.String())
	}
}

// TestTheSignInKeyPrintsInTheFixturesShortForm holds the CLI to the key label Dispatch shows.
func TestTheSignInKeyPrintsInTheFixturesShortForm(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile(filepath.Join("..", "..", "..", "contracts", "fixtures", "short-thumbprint.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Cases []struct{ Thumbprint, Shown string }
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if len(fixture.Cases) == 0 {
		t.Fatal("the short-thumbprint fixture has no cases")
	}
	for _, item := range fixture.Cases {
		t.Run(item.Thumbprint, func(t *testing.T) {
			if got := shortKey(item.Thumbprint); got != item.Shown {
				t.Errorf("shortKey(%q) = %q, want %q", item.Thumbprint, got, item.Shown)
			}
		})
	}
}

// TestTheApproveWaitPollsEveryFiveSecondsByDefault pins the interval without sleeping.
func TestTheApproveWaitPollsEveryFiveSecondsByDefault(t *testing.T) {
	if approvePollInterval != 5*time.Second {
		t.Fatalf("approvePollInterval = %v, want 5s", approvePollInterval)
	}
}
