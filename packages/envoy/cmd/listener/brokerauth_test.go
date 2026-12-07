package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"authelia.com/provider/oauth2/handler/rfc9449"
	"github.com/sjawhar/envoy/internal/ciphertoken"
	"github.com/sjawhar/envoy/internal/ciphertoken/ciphertokentest"
	"github.com/sjawhar/envoy/internal/config"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/oidc"
	"github.com/sjawhar/envoy/internal/oidc/oidctest"
	"github.com/sjawhar/envoy/internal/testport"
	"github.com/sjawhar/envoy/listenerwire"
)

// The origin this file's listener is reached at: a loopback name, so the Host fence an open
// listener applies serves every request below, and the origin a proof's 'htu' is checked
// against.
const listenerBrokerOrigin = "http://127.0.0.1:9020"

// listenerBrokerAccount stands in for the projected token or the machine identity a deployed
// listener presents to the broker: Account is an interface, and what this file is about is what
// the broker answers rather than how the bearer was read.
type listenerBrokerAccount string

func (a listenerBrokerAccount) Read() (string, error) { return string(a), nil }

// spentProofsInMemory is the replay store of this file's verifier. The store the listener
// deployed runs is the KV bucket every replica shares (spentProofs), which has its own test over
// a real bus (TestSpentProofsRefuseAProofTheBucketAlreadyHolds); what the branch here is about is
// what apiAuth does with each outcome, and a proof spent twice is one of them.
type spentProofsInMemory struct {
	mu   sync.Mutex
	seen map[string]bool
}

func (s *spentProofsInMemory) CheckAndSetDPoPProofUsed(_ context.Context, jti, _, _, _, htu string, _ time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen == nil {
		s.seen = map[string]bool{}
	}
	key := jti + "\x00" + htu
	used := s.seen[key]
	s.seen[key] = true
	return used, nil
}

// spentProofsUnanswered is the spent-proof store a NATS fault leaves behind: it decides nothing,
// so the listener cannot judge the presentation at all. It is the listener's own failure, not
// the token's, which is why apiAuth answers it the 503 every unjudged presentation gets.
type spentProofsUnanswered struct{}

func (spentProofsUnanswered) CheckAndSetDPoPProofUsed(context.Context, string, string, string, string, string, time.Time) (bool, error) {
	return false, errors.New("nats: no responders available for request")
}

// listenerBrokerTokens is the credential apiAuth takes, built over broker and ready to serve, as
// a listener whose spent-proof bucket is open holds it.
func listenerBrokerTokens(t *testing.T, broker *ciphertokentest.StubBroker) *brokerTokens {
	t.Helper()
	return listenerBrokerTokensOver(t, broker.Server.URL, &spentProofsInMemory{})
}

// listenerBrokerTokensOver is the same credential over the broker at brokerURL and the spent-proof
// store named, which is how the outcomes of that store reach apiAuth. Each of adjust changes the
// verifier's options before it is built, as a row that needs its own clock or bucket sets them.
func listenerBrokerTokensOver(t *testing.T, brokerURL string, replay rfc9449.DPoPReplayStorage, adjust ...func(*ciphertoken.Options)) *brokerTokens {
	t.Helper()
	tokens := newBrokerTokens(listenerBrokerConfig{
		BrokerURL:        brokerURL,
		AccountTokenFile: "/var/run/secrets/broker/token",
		Origin:           listenerBrokerOrigin,
	})
	options := ciphertoken.Options{
		BrokerURL: brokerURL,
		Account:   listenerBrokerAccount("listener-account-token"),
		Origins:   []string{listenerBrokerOrigin},
		Replay:    replay,
		Address:   listenerSourceAddress,
	}
	for _, change := range adjust {
		change(&options)
	}
	verifier, err := ciphertoken.New(options)
	if err != nil {
		t.Fatalf("build the broker-token verifier: %v", err)
	}
	tokens.verifier.Store(verifier)
	return tokens
}

// sessionAnswer is the broker's answer about a token issued to a session acting for a person:
// what an agent's own access token is.
func sessionAnswer(session, person, jkt string) ciphertoken.Introspection {
	return ciphertoken.Introspection{
		Active:       true,
		Session:      session,
		Person:       person,
		ProjectScope: ciphertoken.ProjectScopePerson,
		ClientID:     ciphertoken.ExchangeClientID,
		Thumbprint:   jkt,
	}
}

// serviceAnswer is the broker's answer about a token naming a service and no person: a machine
// nobody has signed in on. It names no project, under the person scope, as the exchange mints it
// (internal/cipher/identity/google), and as ciphertoken holds such an answer to.
func serviceAnswer(session, service, jkt string) ciphertoken.Introspection {
	return ciphertoken.Introspection{
		Active:       true,
		Session:      session,
		Service:      service,
		ProjectScope: ciphertoken.ProjectScopePerson,
		ClientID:     ciphertoken.ExchangeClientID,
		Thumbprint:   jkt,
	}
}

// readOnlyAnswer is the broker's answer about a token a read entry minted for Dispatch's read
// list: the one scope read, the project scope none, a service, and no person and no project
// (internal/cipher/oauth, TestAReadEntrysPodExchangesForATokenThatOnlyReads). The listener's
// verifier is built without the switch that serves one (ciphertoken.Options.ServesReadOnly), so
// such a token is no session's credential here.
func readOnlyAnswer(session, service, jkt string) ciphertoken.Introspection {
	return ciphertoken.Introspection{
		Active:       true,
		Session:      session,
		Service:      service,
		ProjectScope: ciphertoken.ProjectScopeNone,
		Scope:        ciphertoken.ScopeRead,
		ClientID:     ciphertoken.ExchangeClientID,
		Thumbprint:   jkt,
	}
}

// resultsAnswer is the broker's answer about a results token it minted for one CI run's result
// grant, the one token Dispatch's results route takes: the one scope results, the project scope
// results, a person, one project, and the whole run (internal/cipher/oauth,
// TestAResultGrantHoldsItsRun). The listener's verifier is built without the switch
// that serves one (ciphertoken.Options.ServesResults), so such a token is no session's credential
// here.
func resultsAnswer(session, jkt string) ciphertoken.Introspection {
	return ciphertoken.Introspection{
		Active:       true,
		Session:      session,
		Person:       "ada@example.com",
		ProjectScope: ciphertoken.ProjectScopeResults,
		Projects:     []string{"ACME"},
		Scope:        ciphertoken.ScopeResults,
		CI: &ciphertoken.CIRun{
			Repository: "example-org/example-repo", WorkflowRef: "example-org/example-repo/.github/workflows/ci-results.yaml@refs/heads/topic",
			Ref: "refs/heads/topic", SHA: "0123456789abcdef0123456789abcdef01234567", EventName: "push",
			RunID: "7", RunAttempt: "1", RunnerEnvironment: "github-hosted", CheckRunID: "97",
		},
		ClientID:   ciphertoken.ExchangeClientID,
		Thumbprint: jkt,
	}
}

// jobService is the service a job's token names: the identity its job entry lists, here a pod's
// Kubernetes service account as the exchange spells its subject.
const jobService = "system:serviceaccount:example-ns:example-job"

// jobAnswer is the broker's answer about a job's token, as the exchange mints it from a job
// entry: the entry's identity as its service and no person, the entry's project scope - named
// with its one project, or public with the private projects its entry lists - and its whole list,
// and no OAuth scope.
func jobAnswer(session, scope, jkt string, projects ...string) ciphertoken.Introspection {
	return ciphertoken.Introspection{
		Active:       true,
		Session:      session,
		Service:      jobService,
		ProjectScope: scope,
		Projects:     projects,
		ClientID:     ciphertoken.ExchangeClientID,
		Thumbprint:   jkt,
	}
}

// brokerTokenRequest is the request a caller holding token sends to path, signed as its real
// client signs one: the proof the caller's own DPoP transport produced, on a request carrying
// this listener's JSON body.
func brokerTokenRequest(t *testing.T, caller *ciphertokentest.Caller, method, path, token, body string) *http.Request {
	t.Helper()
	signed := caller.Signed(t, method, listenerBrokerOrigin+path, token)
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	request.Host = "127.0.0.1:9020"
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", signed.Header.Get("Authorization"))
	request.Header.Set("DPoP", signed.Header.Get("DPoP"))
	return request
}

// assertBrokerRejectionLog holds the listener to one rejection line per refused presentation,
// naming the class and repeating neither the token nor the proof.
func assertBrokerRejectionLog(t *testing.T, logged, wantReason, token, proof string) {
	t.Helper()
	const message = "listener: broker token rejected"
	lines := 0
	for _, line := range strings.Split(strings.TrimSpace(logged), "\n") {
		if strings.Contains(line, message) {
			lines++
			if !strings.Contains(line, `"reason":"`+wantReason+`"`) {
				t.Fatalf("rejection line does not name reason %q: %s", wantReason, line)
			}
		}
	}
	want := 0
	if wantReason != "" {
		want = 1
	}
	if lines != want {
		t.Fatalf("logged %d rejection lines, want %d; log: %s", lines, want, logged)
	}
	if token != "" && strings.Contains(logged, token) {
		t.Fatalf("the log repeats the access token it refused: %s", logged)
	}
	if proof != "" && strings.Contains(logged, proof) {
		t.Fatalf("the log repeats the proof it refused: %s", logged)
	}
}

// The DPoP branch of /v1's authentication, outcome by outcome: who is admitted, who is refused
// and with what, and the one line each refusal writes. The branch is driven through apiAuth
// itself, as every other case in apiauth_test.go is, so the order it sits in — before the
// bearers and before the open listener's pass-through — is part of what is proved.
func TestAPIAuthBrokerToken(t *testing.T) {
	t.Parallel()
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		caller, ok := brokerCaller(r)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"session": caller.Session, "service": caller.Service, "person": caller.Person, "bound": ok})
	})

	broker := ciphertokentest.NewStubBroker(t)
	caller := ciphertokentest.NewCaller(t)
	stranger := ciphertokentest.NewCaller(t)
	const (
		personToken        = "access-token-of-a-person"
		personApproveToken = "access-token-of-a-person-with-approve"
		serviceToken       = "access-token-of-a-service"
		jobNamedToken      = "access-token-of-a-named-job"
		jobPublicToken     = "access-token-of-a-public-job"
		readOnlyToken      = "access-token-that-only-reads"
		revokedToken       = "access-token-that-was-revoked"
		unknownToken       = "access-token-the-broker-never-issued"
		strangerToken      = "access-token-bound-to-another-key"
		machineToken       = "access-token-of-a-machine-login"
	)
	person := sessionAnswer("ses_person", "person@example.com", caller.JKT())
	broker.Says(personToken, person)
	personApprove := sessionAnswer("ses_person_approve", "person@example.com", caller.JKT())
	personApprove.Scope = "person approve"
	broker.Says(personApproveToken, personApprove)
	broker.Says(serviceToken, serviceAnswer("ses_service", "example-fleet", caller.JKT()))
	broker.Says(jobNamedToken, jobAnswer("ses_job_named", ciphertoken.ProjectScopeNamed, caller.JKT(), "ACME"))
	broker.Says(jobPublicToken, jobAnswer("ses_job_public", ciphertoken.ProjectScopePublic, caller.JKT(), "PRIVA", "PRIVB"))
	broker.Says(readOnlyToken, readOnlyAnswer("ses_reader", "example-reader", caller.JKT()))
	broker.Says(revokedToken, ciphertoken.Introspection{Active: false})
	broker.Says(strangerToken, sessionAnswer("ses_person", "ada@example.com", caller.JKT()))
	// A machine login's own access token: live, bound to this key, and no session's credential.
	broker.Says(machineToken, ciphertoken.Introspection{
		Active: true, ClientID: "agent-secrets-helper", Thumbprint: caller.JKT(),
	})

	cases := []struct {
		name string
		// configured is a listener that takes broker tokens, started is one whose spent-proof
		// bucket is open; the pair apart is the window between the listening socket and NATS.
		configured bool
		started    bool
		// signer is the caller whose key signs the proof, the token's own by default.
		signer     *ciphertokentest.Caller
		token      string
		wantStatus int
		wantReason string
		// wantCode is the refusal body's code: BROKER_TOKEN_NOT_ACTIVE for a token the broker says
		// is not live, which tells a client to drop it and trade again, and none for every other
		// refusal.
		wantCode string
		// wantSession is the session the admitted caller is carried to the handler as.
		wantSession string
		wantPerson  string
		wantService string
	}{
		{
			name:        "admits a token naming a session and a person",
			configured:  true,
			started:     true,
			token:       personToken,
			wantStatus:  http.StatusOK,
			wantSession: "ses_person",
			wantPerson:  person.Person,
		},
		{
			name:        "admits a person approve token as its person's session",
			configured:  true,
			started:     true,
			token:       personApproveToken,
			wantStatus:  http.StatusOK,
			wantSession: personApprove.Session,
			wantPerson:  personApprove.Person,
		},
		{
			name:        "admits a token naming a service and no person",
			configured:  true,
			started:     true,
			token:       serviceToken,
			wantStatus:  http.StatusOK,
			wantSession: "ses_service",
			wantService: "example-fleet",
		},
		{
			name:        "admits a job's named token",
			configured:  true,
			started:     true,
			token:       jobNamedToken,
			wantStatus:  http.StatusOK,
			wantSession: "ses_job_named",
			wantService: jobService,
		},
		{
			name:        "admits a job's public token",
			configured:  true,
			started:     true,
			token:       jobPublicToken,
			wantStatus:  http.StatusOK,
			wantSession: "ses_job_public",
			wantService: jobService,
		},
		{
			name:       "refuses a revoked token",
			configured: true,
			started:    true,
			token:      revokedToken,
			wantStatus: http.StatusUnauthorized,
			wantReason: "not_active",
			wantCode:   "BROKER_TOKEN_NOT_ACTIVE",
		},
		{
			name:       "refuses a token the broker never issued",
			configured: true,
			started:    true,
			token:      unknownToken,
			wantStatus: http.StatusUnauthorized,
			wantReason: "not_active",
			wantCode:   "BROKER_TOKEN_NOT_ACTIVE",
		},
		{
			name:       "refuses a proof signed by a key the token is not bound to",
			configured: true,
			started:    true,
			signer:     stranger,
			token:      strangerToken,
			wantStatus: http.StatusUnauthorized,
			wantReason: "key_mismatch",
		},
		{
			name:       "refuses a live token that is no session's credential",
			configured: true,
			started:    true,
			token:      machineToken,
			wantStatus: http.StatusUnauthorized,
			wantReason: "not_a_session",
		},
		{
			// R4: the listener serves a read-only token on no route, and its code does not
			// change for that: its verifier is built without the read-only switch, so the token
			// is refused as a build before the switch refuses it. The row "admits a job's named
			// token" sends the same request under a token of the same kind — a session and a
			// service, no person — whose project scope is named, with a project and no scope
			// read, and it is admitted, so the refusal is the scope's.
			name:       "refuses a token that only reads",
			configured: true,
			started:    true,
			token:      readOnlyToken,
			wantStatus: http.StatusUnauthorized,
			wantReason: "not_a_session",
		},
		{
			// R9: with none of the broker variables set the listener takes no such credential,
			// so the header is one it does not know and the open listener serves the request
			// as it served every unauthenticated one before this credential existed. Refusing
			// it would lock out every client that holds a broker route of its own — the
			// no-bearer listeners a GCP VM and the clustered hub run, one on loopback and one
			// off it behind its NetworkPolicy, are called by exactly those clients.
			name:       "serves a DPoP presentation to a listener that takes none, as it always did",
			token:      personToken,
			wantStatus: http.StatusOK,
		},
		{
			name:       "answers a DPoP presentation while the spent-proof bucket is still opening with the starting 503",
			configured: true,
			token:      personToken,
			wantStatus: http.StatusServiceUnavailable,
			wantReason: "starting",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var tokens *brokerTokens
			switch {
			case tc.configured && tc.started:
				tokens = listenerBrokerTokens(t, broker)
			case tc.configured:
				tokens = newBrokerTokens(listenerBrokerConfig{
					BrokerURL:        broker.Server.URL,
					AccountTokenFile: "/var/run/secrets/broker/token",
					Origin:           listenerBrokerOrigin,
				})
			}
			signer := caller
			if tc.signer != nil {
				signer = tc.signer
			}
			request := brokerTokenRequest(t, signer, http.MethodPost, "/v1/messages/publish", tc.token, `{}`)
			recorder := httptest.NewRecorder()
			var logged bytes.Buffer
			// A presentation apiAuth answers itself never reaches the routes behind it, so the
			// handler of a row that wants anything but 200 fails the test if it runs.
			handler := next
			if tc.wantStatus != http.StatusOK {
				handler = http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
					t.Errorf("the handler behind apiAuth ran for a presentation it should answer %d", tc.wantStatus)
				})
			}

			apiAuth(listenerAPIAuth{brokers: tokens, logger: logging.NewWithWriter("test-machine", &logged)}, handler).ServeHTTP(recorder, request)

			if recorder.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", recorder.Code, tc.wantStatus, recorder.Body.String())
			}
			if tc.wantStatus == http.StatusOK {
				var admitted struct {
					Session string `json:"session"`
					Person  string `json:"person"`
					Service string `json:"service"`
					Bound   bool   `json:"bound"`
				}
				if err := json.Unmarshal(recorder.Body.Bytes(), &admitted); err != nil {
					t.Fatalf("decode what the handler was handed: %v", err)
				}
				// An admitted broker caller always names a session (a live token naming none
				// is refused not_a_session), so the request the listener bound one for is
				// exactly the one that wants a session back. The listener that takes no broker
				// token binds none: it passed the request through untouched.
				if admitted.Bound != (tc.wantSession != "") || admitted.Session != tc.wantSession ||
					admitted.Person != tc.wantPerson || admitted.Service != tc.wantService {
					t.Fatalf("the handler was handed %+v, want session %q, person %q and service %q", admitted, tc.wantSession, tc.wantPerson, tc.wantService)
				}
			} else if body := recorder.Body.String(); tc.wantStatus == http.StatusUnauthorized && strings.Contains(body, tc.wantReason) {
				// Every refusal of a credential shares one 401 body: the class belongs in the
				// operator's log and nowhere else, as the service-account branch's does. The
				// two answers that refuse nobody — the starting 503 and the broker's own — say
				// what they are, since each asks the caller to come back.
				t.Fatalf("the refusal body names the failure class: %q", body)
			} else if tc.wantStatus == http.StatusUnauthorized {
				// The one 401 that carries a code is a token the broker says is not live, which
				// a client drops and trades again for (Dispatch answers it the same), rather than
				// present it until its renewal comes due.
				var refusal listenerwire.APIError
				if err := json.Unmarshal(recorder.Body.Bytes(), &refusal); err != nil || refusal.Code != tc.wantCode || refusal.Error != "unauthorized" {
					t.Fatalf("the refusal body is %s, want error unauthorized and code %q", body, tc.wantCode)
				}
			}
			assertBrokerRejectionLog(t, logged.String(), tc.wantReason, tc.token, request.Header.Get("DPoP"))
		})
	}
}

// A proof is single use: the same request sent twice is refused the second time, under the class
// every other RFC 9449 Section 4.3 failure shares, and the body says no more about it than any
// other refusal does.
func TestAPIAuthRefusesAReplayedProof(t *testing.T) {
	t.Parallel()
	broker := ciphertokentest.NewStubBroker(t)
	caller := ciphertokentest.NewCaller(t)
	const token = "access-token-replayed"
	broker.Says(token, sessionAnswer("ses_replay", "ada@example.com", caller.JKT()))
	tokens := listenerBrokerTokens(t, broker)
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })

	signed := brokerTokenRequest(t, caller, http.MethodPost, "/v1/messages/publish", token, `{}`)
	replay := httptest.NewRequest(http.MethodPost, "/v1/messages/publish", strings.NewReader(`{}`))
	replay.Host = signed.Host
	replay.Header = signed.Header.Clone()

	first := httptest.NewRecorder()
	apiAuth(listenerAPIAuth{brokers: tokens, logger: logging.NewWithWriter("test-machine", io.Discard)}, next).ServeHTTP(first, signed)
	if first.Code != http.StatusNoContent {
		t.Fatalf("the first presentation: status = %d, want 204; body = %s", first.Code, first.Body.String())
	}

	second := httptest.NewRecorder()
	var logged bytes.Buffer
	apiAuth(listenerAPIAuth{brokers: tokens, logger: logging.NewWithWriter("test-machine", &logged)}, next).ServeHTTP(second, replay)
	if second.Code != http.StatusUnauthorized {
		t.Fatalf("the replayed proof: status = %d, want 401; body = %s", second.Code, second.Body.String())
	}
	assertBrokerRejectionLog(t, logged.String(), "proof_invalid", token, replay.Header.Get("DPoP"))
}

// A broker that answers nothing is not a refusal of the caller's token: the token was never
// judged, so the caller is asked to come back rather than told to discard a token that may be
// perfectly live. The broker is at a port the test holds and nothing listens on.
func TestAPIAuthAnswers503WhenTheBrokerCannotBeReached(t *testing.T) {
	t.Parallel()
	caller := ciphertokentest.NewCaller(t)
	const token = "access-token-nobody-answers-about"
	tokens := listenerBrokerTokensOver(t, "http://"+testport.Refused(t), &spentProofsInMemory{})
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })

	recorder := httptest.NewRecorder()
	var logged bytes.Buffer
	apiAuth(listenerAPIAuth{brokers: tokens, logger: logging.NewWithWriter("test-machine", &logged)}, next).
		ServeHTTP(recorder, brokerTokenRequest(t, caller, http.MethodPost, "/v1/messages/publish", token, `{}`))

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body = %s", recorder.Code, recorder.Body.String())
	}
	if retry := recorder.Header().Get("Retry-After"); retry == "" {
		t.Fatal("the 503 carries no Retry-After")
	}
	assertBrokerRejectionLog(t, logged.String(), "unavailable", token, "")
}

// TestAPIAuthAnswersTheBrokersRetryAfterWhenItCouldNotCheckAToken: the broker answers an
// introspection 503 asking for a wait when it could not check the listener's own account token
// because the key set of that token's issuer could not be read. The listener answers its caller
// 503 asking for that wait, a wait past a minute included, so the caller does not send again
// sooner than the broker asked; a 503 that names no wait is answered Retry-After: 1, as a broker
// that answers nothing is. The stub replays the broker's own answer, captured from its server
// (unreadablekeysettest).
func TestAPIAuthAnswersTheBrokersRetryAfterWhenItCouldNotCheckAToken(t *testing.T) {
	t.Parallel()
	for _, row := range []struct{ name, brokerRetryAfter, retryAfter string }{
		{"the broker's 503 asking 5 s", "5", "5"},
		{"the broker's 503 asking 90 s", "90", "90"},
		{"the broker's 503 naming no wait", "", "1"},
	} {
		t.Run(row.name, func(t *testing.T) {
			broker := ciphertokentest.NewStubBroker(t)
			caller := ciphertokentest.NewCaller(t)
			const presented = "access-token-the-broker-could-not-check-its-caller-for"
			broker.Answers(presented, keySetOutage(t, row.brokerRetryAfter).Write)
			next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })

			recorder := httptest.NewRecorder()
			var logged bytes.Buffer
			apiAuth(listenerAPIAuth{brokers: listenerBrokerTokens(t, broker), logger: logging.NewWithWriter("test-machine", &logged)}, next).
				ServeHTTP(recorder, brokerTokenRequest(t, caller, http.MethodPost, "/v1/messages/publish", presented, `{}`))

			if recorder.Code != http.StatusServiceUnavailable || recorder.Header().Get("Retry-After") != row.retryAfter {
				t.Fatalf("status = %d, Retry-After %q, want 503 with Retry-After %q; body = %s",
					recorder.Code, recorder.Header().Get("Retry-After"), row.retryAfter, recorder.Body.String())
			}
			assertBrokerRejectionLog(t, logged.String(), "unavailable", presented, "")
		})
	}
}

// A spent-proof store that did not answer is not a refusal of the caller's token either: the
// listener could not run its own half of the check, so nothing was decided about the token. It
// is the same 503 with the same Retry-After the broker's silence gets, and for the same reason
// Dispatch answers that failure 503 BROKER_UNAVAILABLE: a client does not retry a 401, so a
// NATS fault of a few seconds answered as one would fail every send a live token makes.
func TestAPIAuthAnswers503WhenTheSpentProofStoreCannotAnswer(t *testing.T) {
	t.Parallel()
	broker := ciphertokentest.NewStubBroker(t)
	caller := ciphertokentest.NewCaller(t)
	const token = "access-token-whose-proof-could-not-be-recorded"
	broker.Says(token, sessionAnswer("ses_unrecorded", "ada@example.com", caller.JKT()))
	tokens := listenerBrokerTokensOver(t, broker.Server.URL, spentProofsUnanswered{})
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })

	recorder := httptest.NewRecorder()
	var logged bytes.Buffer
	request := brokerTokenRequest(t, caller, http.MethodPost, "/v1/messages/publish", token, `{}`)
	apiAuth(listenerAPIAuth{brokers: tokens, logger: logging.NewWithWriter("test-machine", &logged)}, next).ServeHTTP(recorder, request)

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body = %s", recorder.Code, recorder.Body.String())
	}
	if retryAfter := recorder.Header().Get("Retry-After"); retryAfter != "1" {
		t.Fatalf("Retry-After = %q, want 1: the caller is asked to come back", retryAfter)
	}
	assertBrokerRejectionLog(t, logged.String(), brokerTokenCheckFailed, token, request.Header.Get("DPoP"))
}

// RFC 9449 Section 7.2: a DPoP-bound token presented under any other scheme is refused, and a
// token presented under the DPoP scheme is never retried as a bearer. So the shared token's own
// value, sent as a DPoP presentation to a listener that holds it, is refused, and a listener
// that takes broker tokens still serves its shared bearer.
func TestAPIAuthDoesNotRetryADPoPPresentationAsABearer(t *testing.T) {
	t.Parallel()
	const shared = "expected-token"
	broker := ciphertokentest.NewStubBroker(t)
	tokens := listenerBrokerTokens(t, broker)
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	handler := apiAuth(listenerAPIAuth{token: shared, brokers: tokens, logger: logging.NewWithWriter("test-machine", io.Discard)}, next)

	asDPoP := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
	asDPoP.Host = "127.0.0.1:9020"
	asDPoP.Header.Set("Authorization", "DPoP "+shared)
	refused := httptest.NewRecorder()
	handler.ServeHTTP(refused, asDPoP)
	if refused.Code != http.StatusUnauthorized {
		t.Fatalf("the shared token presented under the DPoP scheme: status = %d, want 401", refused.Code)
	}

	asBearer := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
	asBearer.Host = "127.0.0.1:9020"
	asBearer.Header.Set("Authorization", "Bearer "+shared)
	served := httptest.NewRecorder()
	handler.ServeHTTP(served, asBearer)
	if served.Code != http.StatusNoContent {
		t.Fatalf("the shared bearer on a listener that also takes broker tokens: status = %d, want 204", served.Code)
	}
}

// Configuring broker tokens opens nothing and closes nothing: a request presenting no token at
// all is judged exactly as it was before the credential existed. The open listener serves it,
// and the Host fence it serves under still refuses a host it does not serve.
func TestAPIAuthLeavesARequestWithNoTokenToTheRuleItAlwaysHad(t *testing.T) {
	t.Parallel()
	broker := ciphertokentest.NewStubBroker(t)
	tokens := listenerBrokerTokens(t, broker)
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	handler := apiAuth(listenerAPIAuth{brokers: tokens, logger: logging.NewWithWriter("test-machine", io.Discard)}, next)

	served := httptest.NewRecorder()
	loopback := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
	loopback.Host = "127.0.0.1:9020"
	handler.ServeHTTP(served, loopback)
	if served.Code != http.StatusNoContent {
		t.Fatalf("an unauthenticated request to an open listener that takes broker tokens: status = %d, want 204; body = %s", served.Code, served.Body.String())
	}

	refused := httptest.NewRecorder()
	rebinding := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
	rebinding.Host = "rebind.attacker.example"
	handler.ServeHTTP(refused, rebinding)
	if refused.Code != http.StatusMisdirectedRequest {
		t.Fatalf("a rebinding host on a listener that takes broker tokens: status = %d, want 421", refused.Code)
	}

	// The fence that refuses a non-loopback listener with no bearer counts no broker token
	// either, for the same reason: this credential says who is calling, never whether /v1 may be
	// reached at all.
	if err := validateListenerAPIAuth(config.Service{ListenHost: "0.0.0.0"}, listenerAPIAuth{brokers: tokens}, ""); err == nil {
		t.Fatal("a non-loopback listener with no bearer was allowed to start")
	}
}

// resolveListenerBrokerConfig's all-or-nothing rule, variable by variable.
func TestResolveListenerBrokerConfig(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		env         map[string]string
		want        listenerBrokerConfig
		wantMissing []string
	}{
		{
			name: "no variable set takes no broker token",
			env:  map[string]string{},
		},
		{
			name: "a pod names the broker, its projected token and its own origin",
			env: map[string]string{
				EnvBrokerURL:              "https://broker.example",
				EnvBrokerAccountTokenFile: "/var/run/secrets/broker/token",
				EnvPublicURL:              "https://listener.example",
			},
			want: listenerBrokerConfig{
				BrokerURL:        "https://broker.example",
				AccountTokenFile: "/var/run/secrets/broker/token",
				Origin:           "https://listener.example",
			},
		},
		{
			name: "a VM names the audience its machine identity is minted for",
			env: map[string]string{
				EnvBrokerURL:            "https://broker.example",
				EnvBrokerGoogleAudience: "legion-broker-pod",
				EnvPublicURL:            "https://listener.example",
			},
			want: listenerBrokerConfig{
				BrokerURL:      "https://broker.example",
				GoogleAudience: "legion-broker-pod",
				Origin:         "https://listener.example",
			},
		},
		{
			name: "an account with no broker names the broker",
			env: map[string]string{
				EnvBrokerAccountTokenFile: "/var/run/secrets/broker/token",
				EnvPublicURL:              "https://listener.example",
			},
			wantMissing: []string{EnvBrokerURL},
		},
		{
			name: "an origin with no broker names the broker",
			env:  map[string]string{EnvPublicURL: "https://listener.example"},
			wantMissing: []string{
				EnvBrokerURL,
			},
		},
		{
			name: "two identities are one too many",
			env: map[string]string{
				EnvBrokerURL:              "https://broker.example",
				EnvBrokerAccountTokenFile: "/var/run/secrets/broker/token",
				EnvBrokerGoogleAudience:   "legion-broker-pod",
				EnvPublicURL:              "https://listener.example",
			},
			wantMissing: []string{EnvBrokerAccountTokenFile, EnvBrokerGoogleAudience},
		},
		{
			name: "no identity at all names both it could be",
			env: map[string]string{
				EnvBrokerURL: "https://broker.example",
				EnvPublicURL: "https://listener.example",
			},
			wantMissing: []string{EnvBrokerAccountTokenFile, EnvBrokerGoogleAudience},
		},
		{
			name: "a broker with no origin names the origin",
			env: map[string]string{
				EnvBrokerURL:              "https://broker.example",
				EnvBrokerAccountTokenFile: "/var/run/secrets/broker/token",
			},
			wantMissing: []string{EnvPublicURL},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config, err := resolveListenerBrokerConfig(func(key string) string { return tc.env[key] })
			if len(tc.wantMissing) > 0 {
				if err == nil {
					t.Fatalf("resolveListenerBrokerConfig(%v) error = nil, want one naming %v", tc.env, tc.wantMissing)
				}
				for _, named := range tc.wantMissing {
					if !strings.Contains(err.Error(), named) {
						t.Fatalf("resolveListenerBrokerConfig(%v) error = %q, want it to name %s", tc.env, err, named)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveListenerBrokerConfig(%v) error = %v, want nil", tc.env, err)
			}
			if config != tc.want {
				t.Fatalf("resolveListenerBrokerConfig(%v) = %+v, want %+v", tc.env, config, tc.want)
			}
			if config.configured() != (tc.want != listenerBrokerConfig{}) {
				t.Fatalf("configured() = %t for %+v", config.configured(), config)
			}
		})
	}
}

// An unreadable Authorization header is no DPoP presentation: the scheme comparison is the
// library's, and a bearer, an empty scheme and a DPoP header with no token all reach the
// credential they always did.
func TestAPIAuthReadsOnlyTheDPoPSchemeAsABrokerToken(t *testing.T) {
	t.Parallel()
	broker := ciphertokentest.NewStubBroker(t)
	tokens := listenerBrokerTokens(t, broker)
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	handler := apiAuth(listenerAPIAuth{brokers: tokens, logger: logging.NewWithWriter("test-machine", io.Discard)}, next)

	for _, authorization := range []string{"", "DPoP", "DPoP ", "Bearer something"} {
		request := httptest.NewRequest(http.MethodGet, "/v1/sessions", nil)
		request.Host = "127.0.0.1:9020"
		if authorization != "" {
			request.Header.Set("Authorization", authorization)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusNoContent {
			t.Fatalf("Authorization %q: status = %d, want 204 from the open listener; body = %s", authorization, recorder.Code, recorder.Body.String())
		}
	}
}

// R9, the whole of it for this credential: with none of the broker variables set the listener
// admits and refuses as it did before this credential existed, whatever a client presents. A
// client sends `Authorization: DPoP` whenever it has a broker and an identity to trade and no Envoy
// bearer is set (packages/envoy-client/src/envoy-settings.ts), so it presents one to every
// listener it is pointed at — including the no-bearer listeners a GCP VM and the clustered hub
// run, one on loopback and one off it behind its NetworkPolicy, which take no broker token. Such
// a listener reads that header as it read every Authorization header it did not know: the open
// one serves the request, the one that requires a bearer answers the 401 it always answered. It
// asks the broker nothing, binds no caller, and writes no refusal of a credential kind it does
// not take. The open one counts the admission as none_broker_token and warns once a minute
// (TestEveryAdmittedRequestCountsItsCredential holds both), so the census sees it.
func TestAPIAuthWithNoBrokerSettingIsTheListenerItAlwaysWas(t *testing.T) {
	t.Parallel()
	broker := ciphertokentest.NewStubBroker(t)
	caller := ciphertokentest.NewCaller(t)
	const token = "access-token-of-a-session-on-another-listener"
	broker.Says(token, sessionAnswer("ses_elsewhere", "ada@example.com", caller.JKT()))

	issuer := oidctest.New(t)
	verifier := oidc.NewLazyVerifier(issuer.URL(), listenerTestAudience)

	bound := false
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, bound = brokerCaller(r)
		w.WriteHeader(http.StatusNoContent)
	})

	for _, tc := range []struct {
		name       string
		shared     string
		verifier   *oidc.LazyVerifier
		wantStatus int
	}{
		{
			name:       "an open listener serves it",
			wantStatus: http.StatusNoContent,
		},
		{
			name:       "a listener that requires the shared bearer answers its own 401",
			shared:     "expected-token",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "a listener that requires a service-account token answers its own 401",
			verifier:   verifier,
			wantStatus: http.StatusUnauthorized,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound = false
			var logged bytes.Buffer
			handler := apiAuth(listenerAPIAuth{token: tc.shared, verifier: tc.verifier, logger: logging.NewWithWriter("test-machine", &logged)}, next)
			request := brokerTokenRequest(t, caller, http.MethodPost, "/v1/messages/publish", token, `{}`)

			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			if recorder.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", recorder.Code, tc.wantStatus, recorder.Body.String())
			}
			if tc.wantStatus == http.StatusUnauthorized {
				if body := recorder.Body.String(); body != "{\"error\":\"unauthorized\"}\n" {
					t.Fatalf("body = %q, want the one 401 body every refused credential shares", body)
				}
			} else if bound {
				t.Fatal("a listener that takes no broker token handed the route a broker caller")
			}
			if broker.Count() != 0 {
				t.Fatalf("the listener made %d introspections, want none: it takes no broker token", broker.Count())
			}
			assertBrokerRejectionLog(t, logged.String(), "", token, request.Header.Get("DPoP"))
		})
	}

	// And the boot log says what it always said: this listener names the bearers it takes and
	// no third credential.
	if got := describeListenerAPIAuth(listenerAPIAuth{token: "expected-token"}, issuer.URL()); got != "shared token and oidc "+issuer.URL() {
		t.Fatalf("describeListenerAPIAuth with no broker setting = %q, want the two bearers alone", got)
	}
}
