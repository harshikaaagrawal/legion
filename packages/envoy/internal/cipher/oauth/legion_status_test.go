package oauth_test

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/cipher/exchange"
	"github.com/sjawhar/envoy/internal/cipher/identity/github"
	"github.com/sjawhar/envoy/internal/cipher/identity/google"
	"github.com/sjawhar/envoy/internal/cipher/identity/kubernetes"
	"github.com/sjawhar/envoy/internal/cipher/oauth"
	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
	"github.com/sjawhar/envoy/internal/ciphertoken"
	"github.com/sjawhar/envoy/internal/ciphertoken/ciphertokentest"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
)

// The entries TestTheBrokerGivesLegionStatusToTheDaemonAlone lists beside the fixture's own
// account, daemon, read and sign-in entries. Each one mints a token whose session name looks like a
// Legion daemon's or a Legion role's, and none of them is a daemon's entry.
const (
	// legionStatusScope is the OAuth scope that lets a token write a Legion issue's status. The
	// test spells the word out, so it holds the word on the wire and not a constant beside it.
	legionStatusScope = "legion-status"
	// otherProjectAccount's entry names the project OTHERP and fixes no session, so its pod
	// names its session in the request.
	otherProjectAccount = "system:serviceaccount:example-ns:example-otherp"
	// crossProjectAccount's entry names the project P2 and fixes the daemon session of P3.
	crossProjectAccount = "system:serviceaccount:example-ns:example-cross"
	// noProjectAccount's entry names no project and fixes the daemon session prefix alone.
	noProjectAccount = "system:serviceaccount:example-ns:example-noproject"
	// roleAccount's entry names the project ACME and fixes the session of a Legion role.
	roleAccount = "system:serviceaccount:example-ns:example-role"
	roleSession = "legion-acme-acme-1-implementer"
	// legionWorkflow's entry names the project WF and fixes the daemon session of WF.
	legionWorkflow = ".github/workflows/legion.yaml"
	// vmMachine's entry names a person and the project VM, and fixes the daemon session of VM.
	vmMachine = "example-vm@example-project.iam.gserviceaccount.com"
	vmService = "example-vm"
	// dispatchOrigin is the public origin of the Dispatch whose verifier reads each token.
	dispatchOrigin = "https://dispatch.example"
)

// TestTheBrokerGivesLegionStatusToTheDaemonAlone: the broker grants the OAuth scope legion-status
// to one kind of token alone. An account entry mints it when the entry names a project and fixes
// the session legion-daemon:<that project>, as a Legion daemon's entry does. Dispatch lets a token
// that holds the scope write a Legion issue's status, so no other token may hold it. Each row
// below is one other entry or trade. Some fix a daemon's name for another project or for no
// project, or under an entry that is not an account's. Each of them mints a token that holds no
// scope. The read entry's token holds read alone, and so does the daemon's own token when its
// trade asks for read: a token narrowed to reading writes nothing. A request that names
// legion-status in its scope parameter is refused invalid_scope, and the broker mints nothing for
// it. A caller that names a daemon's session for itself, which only a daemon's own entry fixes
// (exchange.DaemonNamed), is refused, and the broker mints nothing for it either.
//
// The broker's answer about each token then reaches a verifier built with the options Dispatch
// gives it (cmd/dispatch, brokerTokenVerifier), through a stub of the broker's introspection
// route. The live route answers the provider's answer unchanged (internal/cipher/api,
// handlers_introspect.go), so the stub gives the verifier what the route gives it. Verifier.Live
// reads that answer as Verify does, without the proof check. The Caller it answers has
// LegionStatus set for the daemon's token alone.
func TestTheBrokerGivesLegionStatusToTheDaemonAlone(t *testing.T) {
	t.Parallel()
	legion := func(claims map[string]any) {
		claims["workflow_ref"] = repository + "/" + legionWorkflow + "@" + ref
		claims["job_workflow_ref"] = claims["workflow_ref"]
	}
	// One policy holds every entry, so one broker mints every row's token. NewSet refuses two
	// entries that fix one session name, so each entry below fixes a name of its own.
	f := newSignInFixtureWith(t, func(*oauth.Config) {}, listingWithReads(
		[]kubernetes.AccountEntry{
			{Account: account, Project: project, Person: person},
			{Account: daemonAccount, Project: project, Person: person, Session: daemonSession},
			{Account: otherProjectAccount, Project: "OTHERP", Person: person},
			{Account: crossProjectAccount, Project: "P2", Person: person, Session: "legion-daemon:P3"},
			{Account: noProjectAccount, Person: person, Session: "legion-daemon:"},
			{Account: roleAccount, Project: project, Person: person, Session: roleSession},
		},
		[]kubernetes.ReadEntry{{Account: readAccount, Service: readService, Session: readSession}},
		[]github.WorkflowEntry{
			{Repository: repository, Workflow: legionWorkflow, Ref: ref, Project: "WF", Person: person, Session: "legion-daemon:WF"},
		},
		google.GoogleEntry{Account: signInMachine, Service: signInFleet},
		google.GoogleEntry{Account: vmMachine, Service: vmService, Project: "VM", Person: person, Session: "legion-daemon:VM"},
	))
	broker, verifier := newDispatchVerifier(t)

	for _, c := range []struct {
		name string
		// trade mints the row's token through the broker's token endpoint, bound to key.
		trade func(t *testing.T, key *ecdsa.PrivateKey) string
		// scope is the OAuth scope the broker's introspection answers for the token.
		scope string
		// caller is what Dispatch's verifier reads from that answer.
		caller ciphertoken.Caller
	}{
		{name: "the daemon's entry, an account of ACME fixing legion-daemon:ACME",
			trade: func(t *testing.T, key *ecdsa.PrivateKey) string {
				return f.exchanged(t, exchangeForm(f.podTokenOf(t, daemonAccount, "pod-uid-daemon"), oauthwire.SubjectTokenTypeKubernetes, ""), key)
			},
			scope: legionStatusScope,
			caller: ciphertoken.Caller{Session: daemonSession, Person: person, Projects: []string{project},
				ProjectScope: ciphertoken.ProjectScopeNamed, LegionStatus: true}},
		{name: "the daemon's entry, whose trade asks for read",
			trade: func(t *testing.T, key *ecdsa.PrivateKey) string {
				asked := exchangeForm(f.podTokenOf(t, daemonAccount, "pod-uid-daemon"), oauthwire.SubjectTokenTypeKubernetes, "")
				asked.Set("scope", oauthwire.ScopeRead)
				return f.exchanged(t, asked, key)
			},
			scope: oauthwire.ScopeRead,
			caller: ciphertoken.Caller{Session: daemonSession, Person: person, Projects: []string{project},
				ProjectScope: ciphertoken.ProjectScopeNamed, ReadOnly: true}},
		{name: "the plain account entry, which fixes no session",
			trade: func(t *testing.T, key *ecdsa.PrivateKey) string {
				f.registers(t, account, "pod-uid-plain", "implementer-g1")
				return f.exchanged(t, exchangeForm(f.podTokenOf(t, account, "pod-uid-plain"), oauthwire.SubjectTokenTypeKubernetes, "implementer-g1"), key)
			},
			caller: ciphertoken.Caller{Session: "implementer-g1", Person: person, Projects: []string{project}, ProjectScope: ciphertoken.ProjectScopeNamed}},
		{name: "an account of P2 fixing legion-daemon:P3",
			trade: func(t *testing.T, key *ecdsa.PrivateKey) string {
				return f.exchanged(t, exchangeForm(f.podTokenOf(t, crossProjectAccount, "pod-uid-cross"), oauthwire.SubjectTokenTypeKubernetes, ""), key)
			},
			caller: ciphertoken.Caller{Session: "legion-daemon:P3", Person: person, Projects: []string{"P2"}, ProjectScope: ciphertoken.ProjectScopeNamed}},
		{name: "an account naming no project, fixing legion-daemon:",
			trade: func(t *testing.T, key *ecdsa.PrivateKey) string {
				return f.exchanged(t, exchangeForm(f.podTokenOf(t, noProjectAccount, "pod-uid-noproject"), oauthwire.SubjectTokenTypeKubernetes, ""), key)
			},
			caller: ciphertoken.Caller{Session: "legion-daemon:", Person: person, ProjectScope: ciphertoken.ProjectScopeNamed}},
		{name: "an account of ACME fixing the role's session legion-acme-acme-1-implementer",
			trade: func(t *testing.T, key *ecdsa.PrivateKey) string {
				return f.exchanged(t, exchangeForm(f.podTokenOf(t, roleAccount, "pod-uid-role"), oauthwire.SubjectTokenTypeKubernetes, ""), key)
			},
			caller: ciphertoken.Caller{Session: roleSession, Person: person, Projects: []string{project}, ProjectScope: ciphertoken.ProjectScopeNamed}},
		{name: "a workflow of WF fixing legion-daemon:WF",
			trade: func(t *testing.T, key *ecdsa.PrivateKey) string {
				return f.exchanged(t, exchangeForm(f.workflowToken(t, "7001", legion), oauthwire.SubjectTokenTypeGitHub, ""), key)
			},
			caller: ciphertoken.Caller{Session: "legion-daemon:WF", Person: person, Projects: []string{"WF"}, ProjectScope: ciphertoken.ProjectScopeNamed}},
		{name: "a VM entry with a person, of VM, fixing legion-daemon:VM",
			trade: func(t *testing.T, key *ecdsa.PrivateKey) string {
				return f.exchanged(t, exchangeForm(f.machineToken(t, vmMachine, machineAudience, true), oauthwire.SubjectTokenTypeGoogle, ""), key)
			},
			caller: ciphertoken.Caller{Session: "legion-daemon:VM", Person: person, Projects: []string{"VM"}, ProjectScope: ciphertoken.ProjectScopeNamed}},
		{name: "the read entry",
			trade: func(t *testing.T, key *ecdsa.PrivateKey) string {
				return f.exchanged(t, f.readPodForm(t), key)
			},
			scope:  oauthwire.ScopeRead,
			caller: ciphertoken.Caller{Session: readSession, Service: readService, ProjectScope: ciphertoken.ProjectScopeNone, ReadOnly: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			token := c.trade(t, newKey(t))
			answer := f.introspected(t, token)
			if answer.Scope != c.scope {
				t.Errorf("the broker's introspection answered the scope %q, want %q", answer.Scope, c.scope)
			}
			broker.Says(token, answer)
			caller := liveCaller(t, verifier, token)
			switch {
			case caller.LegionStatus != c.caller.LegionStatus:
				t.Errorf("Dispatch's verifier read LegionStatus %t from %+v, want %t", caller.LegionStatus, answer, c.caller.LegionStatus)
			case !reflect.DeepEqual(caller, c.caller):
				t.Errorf("Dispatch's verifier read %+v, want %+v", caller, c.caller)
			}
		})
	}

	t.Run("the daemon's entry, whose request names legion-status in its scope parameter", func(t *testing.T) {
		before := f.count(t, "oauth_access_tokens")
		asked := exchangeForm(f.podTokenOf(t, daemonAccount, "pod-uid-daemon"), oauthwire.SubjectTokenTypeKubernetes, "")
		asked.Set("scope", legionStatusScope)
		status, body := f.exchange(t, asked, newKey(t))
		if status != http.StatusBadRequest || body["error"] != "invalid_scope" || body["access_token"] != nil {
			t.Fatalf("an exchange naming the scope %s = %d %v, want 400 invalid_scope and no access token", legionStatusScope, status, body)
		}
		if after := f.count(t, "oauth_access_tokens"); after != before {
			t.Fatalf("access tokens after the refused exchange = %d, want the %d there were", after, before)
		}
	})

	t.Run("a caller that names a Legion daemon's session for itself", func(t *testing.T) {
		if _, err := f.provider.RegisterPodSession(context.Background(), registrar, otherProjectAccount, "pod-uid-otherp", "legion-daemon:OTHERP", "", 0); !errors.Is(err, exchange.ErrSessionInvalid) {
			t.Errorf("the registration of %s's pod for legion-daemon:OTHERP = %v, want exchange.ErrSessionInvalid", otherProjectAccount, err)
		}
		// Each trade's subject is minted first: a machine login's subject is itself an access token
		// (devBoxToken), which the count below must not take for one the refused trades minted.
		podKey, devKey, boxKey := newKey(t), newKey(t), newKey(t)
		trades := []struct {
			name string
			form url.Values
			key  *ecdsa.PrivateKey
		}{
			{"a pod of an account of OTHERP fixing no session, naming legion-daemon:OTHERP",
				exchangeForm(f.podTokenOf(t, otherProjectAccount, "pod-uid-otherp"), oauthwire.SubjectTokenTypeKubernetes, "legion-daemon:OTHERP"), podKey},
			{"a machine login's trade, naming legion-daemon:DEV",
				exchangeForm(f.devBoxToken(t, devKey, person), oauthwire.SubjectTokenTypeAccessToken, "legion-daemon:DEV"), devKey},
			{"a person's sign-in trade, naming legion-daemon:BOX",
				signInForm(f.personToken(t, person, deviceAudience, true, signInDomain), f.machineToken(t, signInMachine, machineAudience, true), "legion-daemon:BOX"), boxKey},
		}
		before := f.count(t, "oauth_access_tokens")
		for _, c := range trades {
			status, body := f.exchange(t, c.form, c.key)
			description, _ := body["error_description"].(string)
			if status != http.StatusBadRequest || body["error"] != "invalid_request" || !strings.Contains(description, exchange.DaemonSessionRule) || body["access_token"] != nil {
				t.Errorf("%s = %d %v, want 400 invalid_request saying %q and no access token", c.name, status, body, exchange.DaemonSessionRule)
			}
		}
		if after := f.count(t, "oauth_access_tokens"); after != before {
			t.Fatalf("access tokens after the refused exchanges = %d, want the %d there were", after, before)
		}
	})
}

// newDispatchVerifier is a broker-token verifier built with the options Dispatch gives its own
// (cmd/dispatch, brokerTokenVerifier), over a stub of the broker's introspection route. Only the
// replay store differs: Dispatch's is a table of its database, and this one is the test's own.
// Verifier.Live checks no proof, so it never writes to that store.
func newDispatchVerifier(t *testing.T) (*ciphertokentest.StubBroker, *ciphertoken.Verifier) {
	t.Helper()
	broker := ciphertokentest.NewStubBroker(t)
	accountToken := filepath.Join(t.TempDir(), "account-token")
	if err := os.WriteFile(accountToken, []byte("dispatch-account-token\n"), 0o600); err != nil {
		t.Fatalf("write Dispatch's own account token: %v", err)
	}
	verifier, err := ciphertoken.New(ciphertoken.Options{
		BrokerURL:      broker.Server.URL,
		Account:        ciphertoken.NewAccountToken("DISPATCH_AGENT_SECRETS_ACCOUNT_TOKEN_FILE", accountToken),
		Origins:        []string{dispatchOrigin},
		Replay:         unusedProofs{},
		Address:        auth.ForwardedAddress,
		ServesReadOnly: true,
	})
	if err != nil {
		t.Fatalf("ciphertoken.New: %v", err)
	}
	return broker, verifier
}

// liveCaller is the Caller verifier reads for a request that presents token under the DPoP scheme,
// failing the test when the verifier refuses it.
func liveCaller(t *testing.T, verifier *ciphertoken.Verifier, token string) ciphertoken.Caller {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/whoami", nil)
	request.Header.Set("Authorization", "DPoP "+token)
	caller, err := verifier.Live(t.Context(), request)
	if err != nil {
		t.Fatalf("Verifier.Live: %v", err)
	}
	return caller
}

// unusedProofs is a DPoP replay store that Verifier.Live never reaches. It records no proof and
// answers every call with an error, so a proof check that reaches it fails the test.
type unusedProofs struct{}

func (unusedProofs) CheckAndSetDPoPProofUsed(context.Context, string, string, string, string, string, time.Time) (bool, error) {
	return false, errors.New("a DPoP proof reached the replay store, but Verifier.Live checks no proof")
}
