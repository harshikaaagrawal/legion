package oauth_test

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"authelia.com/provider/oauth2"
	"github.com/sjawhar/envoy/internal/cipher/exchange"
	"github.com/sjawhar/envoy/internal/cipher/oauth"
	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
)

// The refusal texts the TypeScript broker client prints whole (packages/cipher-client,
// isKnownBrokerRefusal), as this broker's own OAuth library and its own Refusal write them on the
// wire. testdata/refusal-descriptions.json holds them, and cipher-client's refusal-corpus test
// reads that file, so neither the library's sentence ahead of a hint nor a hint's words can change
// without a test that names it. Each hint's format string must also stand in the broker's source,
// so a sentence changed there fails here.
type corpusRefusal struct {
	base   *oauth2.RFC6749Error
	format string
	args   []any
	source string
}

const (
	corpusPerson  = "ada@example.com"
	corpusProject = "DSP"
	corpusSession = "ses_corpus"
)

var corpusRefusals = []corpusRefusal{
	{oauth2.ErrInvalidGrant, "%s revoked this machine's sign-in, so the key this proof was signed with trades nothing. Sign in again with `agent-secrets login`.", []any{corpusPerson}, "exchange.go"},
	{oauth2.ErrInvalidGrant, "%s's sign-in on this box key was made on another machine, and a sign-in belongs to the machine it was made on. Sign in again with `agent-secrets login`.", []any{corpusPerson}, "exchange.go"},
	{oauth2.ErrInvalidGrant, "%s's sign-in on this box key was made by another Google account, and a sign-in belongs to the account that made it. Sign in again with `agent-secrets login`.", []any{corpusPerson}, "exchange.go"},
	{oauth2.ErrInvalidGrant, "The Google account this token was minted for no longer holds %s: another account holds that address now, and the broker takes no sign-in of the account it replaced.", []any{corpusPerson}, "exchange.go"},
	{oauth2.ErrInvalidGrant, "The machine login the subject token belongs to has ended.", nil, "exchange.go"},
	{oauth2.ErrInvalidGrant, "The machine login has ended.", nil, "provider.go"},
	{oauth2.ErrInvalidGrant, "Another live machine login holds the key this proof was signed with. A machine makes a key of its own.", nil, "exchange.go"},
	{oauth2.ErrInvalidGrant, "Another live machine login holds the key this proof was signed with. A sign-in makes a box key of its own.", nil, "exchange.go"},
	// The two trades that write a launcher credential refuse a key a live read token is bound to
	// with one hint (exchange.go's keyBindsReadTokenHint).
	{oauth2.ErrInvalidGrant, "A live read token is bound to the key this proof was signed with. Make a new key.", nil, "exchange.go"},
	{oauth2.ErrInvalidRequest, "The token names a project its person cannot see: %s.", []any{corpusProject}, "exchange.go"},
	{oauth2.ErrInvalidRequest, "The subject token was refused: its entry names the project %s, which its person %s cannot see.", []any{corpusProject, corpusPerson}, "exchange.go"},
	{oauth2.ErrInvalidRequest, "The subject token was refused: its entry names no project, and its person %s is a restricted member, who sees only the projects that name them.", []any{corpusPerson}, "exchange.go"},
	{oauth2.ErrTemporarilyUnavailable, "Dispatch could not be asked whether the token's person sees the projects it names; try again.", nil, "exchange.go"},
	{oauth2.ErrTemporarilyUnavailable, "Dispatch could not be asked what kind of member the machine login's approver is, so this broker cannot tell whether the token is held to one project; try again.", nil, "exchange.go"},
	{oauth2.ErrInvalidGrant, "The session name '%s' belongs to another identity: one the broker's configuration fixes it for, or one that has written under it within the last %d days. Ask under a name of your own.", []any{corpusSession, 30}, "exchange.go"},
	// The broker writes this one's description as oauthwire.PodSessionNotRegistered and a colon in
	// place of the library's invalid_grant sentence (registeredPodSession).
	{oauth2.ErrInvalidGrant.WithDescription(oauthwire.PodSessionNotRegistered + ":"), "No registration says this pod may write under the session name '%s'. A pod writes under a session name its deployment registered for it.", []any{corpusSession}, "exchange.go"},
	{oauth2.ErrInvalidGrant, "Refused: this pod's registration for session '%s' is bound to another key; a role trades only for its own session.", []any{corpusSession}, "exchange.go"},
	{oauth2.ErrInvalidGrant, "Refused: this pod's registration for session '%s' was released; a pod trades only under a registration its registrar has not released.", []any{corpusSession}, "exchange.go"},
	// The broker writes these two's descriptions as oauthwire.SessionNameNotThisRegistrars and a
	// colon, as it writes the unregistered pod's above (registeredPodSession): the first for a name
	// another daemon holds, the second for a name bound to none.
	{oauth2.ErrInvalidGrant.WithDescription(oauthwire.SessionNameNotThisRegistrars + ":"), "The session name '%s' belongs to another daemon: a pod trades only under a session name the daemon that registered it holds.", []any{corpusSession}, "exchange.go"},
	{oauth2.ErrInvalidGrant.WithDescription(oauthwire.SessionNameNotThisRegistrars + ":"), "The session name '%s' is bound to no daemon: a pod trades only under a session name the daemon that registered it holds.", []any{corpusSession}, "exchange.go"},
	// A trade for the approve capability's proxy placeholder that no person's sign-in made, or that a
	// broker serving no approve capability was asked (grantApprove), and one that asks for the scope
	// read (exchangeGrant).
	{oauth2.ErrInvalidRequest, "Only a person's sign-in is traded for the approve capability's proxy placeholder, on a broker that serves it.", nil, "approve.go"},
	{oauth2.ErrInvalidRequest, "A trade for the approve capability's proxy placeholder asks for the scope %s, and a trade narrowed to reading approves nothing: trade for the placeholder without the scope, a cut or a DPoP-Holder proof.", []any{oauthwire.ScopeRead}, "exchange.go"},
	// A read trade's refusals (exchange.go): its holder proof, the credential a person's read trade
	// names, the launcher credential it may not ask for, its cut, and a job entry's read trade,
	// refused since a job's token is minted whole, and a Dispatch sign-in's read trade, refused since
	// its token is minted whole with the scopes its person approved.
	{oauth2.ErrInvalidRequest, "A person's read trade sends a DPoP-Holder proof: the box key proves the sign-in and is bound to no read token, so the token is bound to a key made for its holder.", nil, "exchange.go"},
	{oauth2.ErrInvalidRequest, "The DPoP-Holder header binds a read token to its holder's key, and this trade does not ask for the scope read. Ask for it, or send no DPoP-Holder header.", nil, "exchange.go"},
	{oauth2.ErrInvalidRequest, "The DPoP-Holder proof was refused: a trade sends one, a DPoP proof of this request signed with the key it embeds, spent nowhere before.", nil, "exchange.go"},
	{oauth2.ErrInvalidRequest, "The DPoP-Holder proof is signed with the key the DPoP proof is signed with, and the holder's key is a key of its own.", nil, "exchange.go"},
	{oauth2.ErrInvalidGrant, "%s's sign-in on this machine holds no launcher credential yet, and a read trade makes none. Sign in with `agent-secrets login` first.", []any{corpusPerson}, "exchange.go"},
	{oauth2.ErrInvalidGrant, "%s's sign-in on this machine holds a launcher credential that has lapsed, and a read trade renews none. One ordinary trade of the sign-in renews it, as `agent-secrets` makes; then trade for read again.", []any{corpusPerson}, "exchange.go"},
	{oauth2.ErrInvalidRequest, "A read trade makes or moves no launcher credential, so it cannot send %s=true. Trade for read without the parameter.", []any{oauthwire.FormLauncherCredential}, "exchange.go"},
	{oauth2.ErrInvalidRequest, "The '%s' parameter names a cut, and only a trade that asks for the scope %s may name one.", []any{oauthwire.FormAsOf, oauthwire.ScopeRead}, "exchange.go"},
	{oauth2.ErrInvalidRequest, "The '%s' parameter is not an RFC 3339 time with at most six fractional digits.", []any{oauthwire.FormAsOf}, "exchange.go"},
	{oauth2.ErrInvalidRequest, "The '%s' parameter names the zero time, which is no cut: a trade that reads the present names no cut.", []any{oauthwire.FormAsOf}, "exchange.go"},
	{oauth2.ErrInvalidRequest, "The '%s' parameter names a time later than this trade, and a cut is a time that has passed.", []any{oauthwire.FormAsOf}, "exchange.go"},
	{oauth2.ErrInvalidRequest, "The scope '%s' narrows a token to reading, and a job entry's token is minted whole, with no scope: ask for it without that scope.", []any{oauthwire.ScopeRead}, "exchange.go"},
	{oauth2.ErrInvalidRequest, "A Dispatch sign-in is minted whole with its approved scopes and cannot trade for '%s'.", []any{oauthwire.ScopeRead}, "exchange.go"},
	// A read token refused a key a live launcher credential is bound to, as the store refuses it
	// (oauthstore.Store.CreateAccessTokenSession): a trade that asked for read, and the read
	// entry's trade that asked for no scope.
	{oauth2.ErrInvalidRequest, "The key this read token would be bound to signs launcher proofs: a live launcher credential is bound to it, and no read token is bound to such a key. Send a DPoP-Holder proof by a key made for the token's holder, and the token is bound to that key.", nil, "../oauthstore/store.go"},
	{oauth2.ErrInvalidRequest, "The key this proof was signed with signs launcher proofs: a live launcher credential is bound to it, and no read token is bound to such a key. Ask for the scope read with a DPoP-Holder proof by a key made for the token's holder, or trade with a key that holds no launcher credential.", nil, "../oauthstore/store.go"},
}

// The exchange policy's refusals of a subject token, which the broker hands on as "The subject
// token was refused: <the policy's error>." Each is the format the policy writes it with, filled
// with values of the shape cipher-client's slots take; the format must stand in the policy's
// source. The refusal that quotes an error text of its own (`not a person's Google identity token
// (%v)`) is not among them: cipher-client withholds it.
type policyRefusal struct {
	format string
	args   []any
	source string
}

const (
	corpusAccount    = "system:serviceaccount:legion:worker"
	corpusMachine    = "builder@legion-prod.iam.gserviceaccount.com"
	corpusRepository = "cybermonklabs/legion"
	corpusWorkflow   = ".github/workflows/ci.yaml"
	corpusRef        = "refs/heads/main"
	policySource     = "../exchange/exchange.go"
	// Each identity provider decides its own subject tokens, in its own package.
	kubernetesSource    = "../identity/kubernetes/pods.go"
	githubSource        = "../identity/github/workflow.go"
	googleMachineSource = "../identity/google/machine.go"
	googlePersonSource  = "../identity/google/person.go"
)

const corpusSessionRuleFormat = "a session name is printable, carries no whitespace, '*' or '>', and is at most %d bytes"

var corpusSessionRule = fmt.Sprintf(corpusSessionRuleFormat, exchange.MaxSessionBytes)

var policyRefusals = []policyRefusal{
	{"%w: %s presented a token bound to no pod, which proves only that the account exists", []any{exchange.ErrNoPodBinding, corpusAccount}, kubernetesSource},
	{"%w: no entry lists the service account %s", []any{exchange.ErrNoEntry, corpusAccount}, kubernetesSource},
	{"%w: %s's tokens all name the session %s, which every pod of it may use, so its pods are registered for no name", []any{exchange.ErrSessionFixed, corpusAccount, "legion-broker"}, kubernetesSource},
	{"%w: the registration of %s names a session of %d bytes; %s", []any{exchange.ErrSessionInvalid, corpusAccount, 230, corpusSessionRule}, kubernetesSource},
	{"%w: the registration of %s names a session %s", []any{exchange.ErrSessionInvalid, corpusAccount, exchange.DaemonSessionRule}, kubernetesSource},
	{"%w: %s ran %s, whose job is written in %s; an entry lists the workflow a job runs in", []any{exchange.ErrNoEntry, corpusRepository, corpusRepository + "/" + corpusWorkflow + "@" + corpusRef, "cybermonklabs/actions/.github/workflows/build.yaml@refs/heads/main"}, githubSource},
	{"%w: the subject token's workflow_ref %s is not %s/<path>@%s: its repository, the path of its workflow file and its ref", []any{exchange.ErrClaimMissing, "example-org/other/" + corpusWorkflow + "@" + corpusRef, corpusRepository, corpusRef}, githubSource},
	{"%w: no entry lists the workflow %s of %s on %s", []any{exchange.ErrNoEntry, corpusWorkflow, corpusRepository, corpusRef}, githubSource},
	{"%w: the result entries of the workflow %s of %s under the ref patterns %s all match %s; list the workflow under patterns no ref matches two of", []any{exchange.ErrTwoEntries, corpusWorkflow, corpusRepository, "refs/heads/*, refs/heads/main", corpusRef}, githubSource},
	{"%w: a run of %s on %s ran a job written in %s, and the result entry of that workflow takes it at %s: a copy at any other ref, the branch's own among them, is not the entry's workflow, since a push to that ref can change it", []any{exchange.ErrNoEntry, corpusRepository, "refs/heads/legion/INFRA-1", corpusRepository + "/" + corpusWorkflow + "@refs/heads/legion/INFRA-1", corpusRef}, githubSource},
	{"%w: a run of %s on %s ran a job written in %s, the workflow of a result entry of %s, and a result entry takes the runs of its own repository alone", []any{exchange.ErrNoEntry, "example-org/other", "refs/heads/topic", corpusRepository + "/" + corpusWorkflow + "@" + corpusRef, corpusRepository}, githubSource},
	{"%w: the subject token's %w", []any{exchange.ErrClaimMissing, runClaimRefusal("sha")}, githubSource},
	{"%w: the subject token's %w", []any{exchange.ErrClaimMissing, runClaimRefusal("run_id")}, githubSource},
	{"%w: the subject token carries no email claim, so it names no account (ask for it with format=full)", []any{exchange.ErrClaimMissing}, googleMachineSource},
	{"%w: no entry lists the Google account %s", []any{exchange.ErrNoEntry, corpusMachine}, googleMachineSource},
	{"%w: %s presented a token whose email_verified is not true", []any{exchange.ErrEmailNotVerified, corpusMachine}, googleMachineSource},
	{"%w: %s is the service %s and names no person, and the request named %s", []any{exchange.ErrProjectsNoPerson, corpusMachine, "builder", oauthwire.JoinProjects([]string{"DSP", "INFRA"})}, googleMachineSource},
	{"%w: %s reads as the service %s and names no person, and the request named %s", []any{exchange.ErrProjectsNoPerson, corpusAccount, "builder", oauthwire.JoinProjects([]string{"DSP", "INFRA"})}, kubernetesSource},
	{"%w: %s presented a token carrying no Compute Engine identity, and its entry takes machines of the project %s named %s", []any{exchange.ErrNoComputeEngine, corpusMachine, "legion-prod", "worker-*"}, googleMachineSource},
	{"%w: %s presented a token minted in the project %s, and its entry takes machines of %s", []any{exchange.ErrMachineNotAllowed, corpusMachine, "other-project", "legion-prod"}, googleMachineSource},
	{"%w: %s presented a token minted on the instance %s, and its entry takes the names %s", []any{exchange.ErrMachineNotAllowed, corpusMachine, "box-1", "worker-*"}, googleMachineSource},
	{"%w: a person signs in on a machine, so the machine's own Google identity token is presented as the actor token (%s)", []any{exchange.ErrNoActorToken, oauthwire.ActorTokenTypeMachine}, googlePersonSource},
	{"%w: the actor token carries no email claim, so it names no machine (ask for it with format=full)", []any{exchange.ErrClaimMissing}, googlePersonSource},
	{"%w: no entry lists the Google account %s, which the actor token names as the machine", []any{exchange.ErrNoEntry, corpusMachine}, googlePersonSource},
	{"%w: the machine %s presented an actor token whose email_verified is not true", []any{exchange.ErrEmailNotVerified, corpusMachine}, googlePersonSource},
	{"%w: the subject token carries no sub claim, so it names no person", []any{exchange.ErrClaimMissing}, googlePersonSource},
	{"%w: the subject token carries no email claim of an address's shape, so it names no person", []any{exchange.ErrClaimMissing}, googlePersonSource},
	{"%w: %s signed in, and this broker takes the Google Workspace domain BROKER_SIGNIN_DOMAIN names; sign in again with `agent-secrets login` as an account of that domain", []any{exchange.ErrNotInDomain, corpusPerson}, googlePersonSource},
	{"%w: the subject token names no machine credential id, so it is not a machine login's token", []any{exchange.ErrClaimMissing}, policySource},
	{"%w: the machine credential records no approver to act for", []any{exchange.ErrClaimMissing}, policySource},
	{"%w: %s's tokens name the session %s", []any{exchange.ErrSessionMismatch, corpusAccount, "legion-broker"}, policySource},
	{"%w: %s is listed with no session of its own, so the request names one", []any{exchange.ErrSessionRequired, corpusAccount}, policySource},
	{"%w: %s named a session of %d bytes; %s", []any{exchange.ErrSessionInvalid, corpusMachine, 230, corpusSessionRule}, policySource},
	{"%w: %s named a session %s", []any{exchange.ErrSessionInvalid, corpusMachine, exchange.DaemonSessionRule}, policySource},
	{"%w: the subject token carries no %s claim", []any{exchange.ErrClaimMissing, "repository"}, policySource},
	{"%w: the subject token's %s claim is not a non-empty string", []any{exchange.ErrClaimMissing, "sub"}, policySource},
	{"%w: %s's entry names no project, and the request named %s", []any{exchange.ErrProjectsFixed, corpusAccount, oauthwire.JoinProjects([]string{"DSP", "INFRA"})}, policySource},
	{"%w: %s writes the project %s that its entry names, and the request named %s", []any{exchange.ErrProjectsFixed, corpusRepository + "/" + corpusWorkflow, "DSP", "INFRA"}, policySource},
	{"%w: %s's entry gives its token the projects %s, and the request named %s, which that list does not name", []any{exchange.ErrProjectsFixed, corpusAccount, "public,DSP,OPS", "PUB"}, policySource},
	{"%w: %s's entry gives its token the projects %s, and the request named %s, which that list does not name", []any{exchange.ErrProjectsFixed, corpusRepository + "/" + corpusWorkflow, "DSP", "PUB"}, policySource},
	{"%w: %s is a restricted member, who sees only the projects that name them, and the trade asked for %d; set AGENT_SECRETS_PROJECTS to the one project this session works on", []any{exchange.ErrRestrictedOneProject, corpusPerson, 2}, policySource},
	{"%w: %s's machine login was decided with member kind %d", []any{exchange.ErrApproverKindUnknown, corpusPerson, int(exchange.ApproverUnknown)}, policySource},
	// A Dispatch sign-in's trade whose person is a restricted member (exchange.Set.Machine).
	{"%w: %s is a restricted member, whose machine's token is held to one project, and a Dispatch sign-in acts in every project its person may reach; sign in to Dispatch in a browser instead", []any{exchange.ErrRestrictedSignIn, corpusPerson}, policySource},
	{"the subject token was not minted for %s, which is the audience this broker accepts from %s", []any{"legion-broker", "https://kubernetes.default.svc"}, "exchange.go"},
}

// The OAuth error codes cipher-client shows (refusal-text.ts, KNOWN_OAUTH_ERROR_CODES), as this
// broker's library writes them: each is the library's own error value's code, so the client's
// list and the codes the broker can answer are read from one place. Every library error the
// broker's token endpoint returns (exchange.go, provider.go, clientauth.go) must be one of these.
var corpusCodes = map[string]*oauth2.RFC6749Error{
	"ErrInvalidRequest":         oauth2.ErrInvalidRequest,
	"ErrInvalidClient":          oauth2.ErrInvalidClient,
	"ErrInvalidGrant":           oauth2.ErrInvalidGrant,
	"ErrUnauthorizedClient":     oauth2.ErrUnauthorizedClient,
	"ErrUnsupportedGrantType":   oauth2.ErrUnsupportedGrantType,
	"ErrInvalidScope":           oauth2.ErrInvalidScope,
	"ErrAccessDenied":           oauth2.ErrAccessDenied,
	"ErrServerError":            oauth2.ErrServerError,
	"ErrTemporarilyUnavailable": oauth2.ErrTemporarilyUnavailable,
	"ErrInvalidTarget":          oauth2.ErrInvalidTarget,
	"ErrInvalidDPoPProof":       oauth2.ErrInvalidDPoPProof,
	"ErrUseDPoPNonce":           oauth2.ErrUseDPoPNonce,
}

func TestTheCodeCorpusIsWhatTheLibraryWrites(t *testing.T) {
	t.Parallel()
	path := filepath.Join("testdata", "refusal-codes.json")
	var want []string
	for _, value := range corpusCodes {
		want = append(want, value.ErrorField)
	}
	sort.Strings(want)
	if os.Getenv("UPDATE_REFUSAL_CORPUS") == "1" {
		encoded, err := json.MarshalIndent(want, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(encoded, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var got []string
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("%s is not a JSON list of strings: %v", path, err)
	}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("%s is not the library's codes; run UPDATE_REFUSAL_CORPUS=1 go test -run %s ./internal/cipher/oauth and check cipher-client's list.\nwant: %v\ngot:  %v", path, t.Name(), want, got)
	}
}

func TestEveryLibraryErrorTheTokenEndpointReturnsIsInTheCodeCorpus(t *testing.T) {
	t.Parallel()
	used := regexp.MustCompile(`oauth2\.(Err[A-Z][A-Za-z]*)`)
	found := 0
	for _, source := range []string{"exchange.go", "provider.go", "clientauth.go"} {
		raw, err := os.ReadFile(source)
		if err != nil {
			t.Fatalf("read %s: %v", source, err)
		}
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "//") {
				continue
			}
			for _, match := range used.FindAllStringSubmatch(line, -1) {
				name := match[1]
				if strings.HasPrefix(name, "ErrorTo") {
					continue
				}
				found++
				if _, ok := corpusCodes[name]; !ok {
					t.Errorf("%s returns oauth2.%s, whose code cipher-client does not show: add it to corpusCodes and KNOWN_OAUTH_ERROR_CODES", source, name)
				}
			}
		}
	}
	if found == 0 {
		t.Fatal("no oauth2.Err value found in the token endpoint's source: the scan reads nothing")
	}
}

// The broker's own refusal, as its token endpoint writes its rate limit.
const corpusRateLimit = "too many token requests; try again later"

// The broker's own refusals of a device login, its grants and its trade, written as WriteRefusal
// writes each ("<Code>: <Message>"): a Dispatch sign-in on a broker that serves none, at every
// step (oauth.DispatchSignInOff); a device scope that is not exactly one of machine and dispatch;
// a sign-in asking for a scope no sign-in may hold, filled with a word of the shape the client's
// slot takes; and an actions member on a machine login's detail. Each message's format must stand
// in its source.
var brokerRefusals = []struct {
	code, format string
	args         []any
	source       string
}{
	{"DISPATCH_SIGNIN_OFF", "this broker serves no Dispatch sign-in: BROKER_DISPATCH_SIGNIN is off", nil, "provider.go"},
	{"SCOPE_INVALID", "a device login names exactly one scope, machine or dispatch", nil, "../machine/dispatch_signin.go"},
	{"SCOPE_NOT_CONSENTABLE", "the scope %q is not consentable; a Dispatch sign-in may approve only %s", []any{oauthwire.ScopeApprove, strings.Join(oauthwire.ConsentableScopes, ", ")}, "../machine/dispatch_signin.go"},
	{"ACTIONS_ON_MACHINE_LOGIN", "a machine login's launcher_credential detail carries no actions member, not even an empty list", nil, "../machine/machine.go"},
}

func corpusDescriptions(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, refusal := range corpusRefusals {
		hint := refusal.format
		if len(refusal.args) > 0 {
			hint = fmt.Sprintf(refusal.format, refusal.args...)
		}
		out = append(out, refusal.base.WithHint(hint).GetDescription())
	}
	// As the broker's token exchange hands a policy refusal on (exchange.go, "The subject token was
	// refused: %s.").
	for _, refusal := range policyRefusals {
		err := fmt.Errorf(refusal.format, refusal.args...)
		out = append(out, oauth2.ErrInvalidRequest.WithHintf("The subject token was refused: %s.", err).GetDescription())
	}
	recorder := httptest.NewRecorder()
	oauth.WriteRefusal(recorder, &oauth.Refusal{Status: 429, Code: "RATE_LIMITED", Message: corpusRateLimit})
	out = append(out, writtenDescription(t, recorder))
	for _, refusal := range brokerRefusals {
		message := refusal.format
		if len(refusal.args) > 0 {
			message = fmt.Sprintf(refusal.format, refusal.args...)
		}
		recorder := httptest.NewRecorder()
		oauth.WriteRefusal(recorder, &oauth.Refusal{Status: 400, Code: refusal.code, Message: message})
		out = append(out, writtenDescription(t, recorder))
	}
	return out
}

// writtenDescription is the error_description of the refusal recorder holds.
func writtenDescription(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	var body struct {
		Description string `json:"error_description"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("a refusal's answer is not JSON: %v", err)
	}
	return body.Description
}

// TestDispatchSignInOffIsTheCorpusRefusal: the one refusal every step of a Dispatch sign-in answers
// on a broker that serves none is the corpus's, code and words, and is invalid_scope.
func TestDispatchSignInOffIsTheCorpusRefusal(t *testing.T) {
	t.Parallel()
	refusal := oauth.DispatchSignInOff()
	if refusal.Code != brokerRefusals[0].code || refusal.Message != brokerRefusals[0].format || refusal.OAuthError != "invalid_scope" || refusal.Status != 400 {
		t.Fatalf("oauth.DispatchSignInOff() = %+v, want 400 invalid_scope %s %q", refusal, brokerRefusals[0].code, brokerRefusals[0].format)
	}
}

func TestTheRefusalCorpusIsWhatTheBrokerWrites(t *testing.T) {
	t.Parallel()
	path := filepath.Join("testdata", "refusal-descriptions.json")
	want := corpusDescriptions(t)
	if os.Getenv("UPDATE_REFUSAL_CORPUS") == "1" {
		encoded, err := json.MarshalIndent(want, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(encoded, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var got []string
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("%s is not a JSON list of strings: %v", path, err)
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("%s is not what this broker writes; run UPDATE_REFUSAL_CORPUS=1 go test -run %s ./internal/cipher/oauth and check cipher-client's list.\nwant:\n%s\ngot:\n%s", path, t.Name(), strings.Join(want, "\n"), strings.Join(got, "\n"))
	}
}

func TestEachCorpusHintStandsInTheBrokersSource(t *testing.T) {
	t.Parallel()
	sources := map[string]string{}
	read := func(path string) string {
		text, ok := sources[path]
		if !ok {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			text = string(raw)
			sources[path] = text
		}
		return text
	}
	// The format as Go source writes it: a backquote inside a double-quoted string is itself.
	for _, refusal := range corpusRefusals {
		if !strings.Contains(read(refusal.source), refusal.format) {
			t.Errorf("%s holds no hint %q: the broker's sentence changed, so the corpus and cipher-client's list must too", refusal.source, refusal.format)
		}
	}
	for _, refusal := range policyRefusals {
		if !strings.Contains(read(refusal.source), refusal.format) {
			t.Errorf("%s holds no refusal %q: the policy's sentence changed, so the corpus and cipher-client's list must too", refusal.source, refusal.format)
		}
	}
	if !strings.Contains(read(policySource), strconv.Quote(corpusSessionRuleFormat)) {
		t.Errorf("%s holds no session rule as the corpus writes it", policySource)
	}
	raw, err := os.ReadFile(filepath.Join("..", "api", "handlers_oauth.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), corpusRateLimit) {
		t.Errorf("api/handlers_oauth.go holds no rate-limit message %q", corpusRateLimit)
	}
	for _, refusal := range brokerRefusals {
		if !strings.Contains(read(refusal.source), strconv.Quote(refusal.format)) {
			t.Errorf("%s holds no refusal %q: the broker's sentence changed, so the corpus and cipher-client's list must too", refusal.source, refusal.format)
		}
		if !strings.Contains(read(refusal.source), strconv.Quote(refusal.code)) {
			t.Errorf("%s holds no refusal code %q", refusal.source, refusal.code)
		}
	}
}

// The policy's refusals the corpus must hold: every format the policy writes a refusal with as
// fmt.Errorf("%w: …"), so a refusal the broker sends and the corpus leaves out fails here, rather
// than reaching cipher-client with no row that shows its pattern takes the broker's text. The one
// refusal cipher-client withholds is the exception, and it must still stand in the source. One
// format, the refusal of a run's claim of the wrong form (readCIRun), wraps what
// oauthwire.ParseCIRun answers, "<claim> claim is not <form>": each form ParseCIRun holds a claim
// readCIRun reads from the token to must fill a row too, and the forms are read off ParseCIRun
// itself, one claim of a run broken at a time (runClaimRefusal).
func TestEveryPolicyRefusalIsInTheCorpus(t *testing.T) {
	t.Parallel()
	withheld := map[string]bool{"%w: the subject token is not a person's Google identity token (%v)": true}
	listed := map[string]bool{}
	for _, refusal := range policyRefusals {
		listed[refusal.format] = true
	}
	written := regexp.MustCompile(`fmt\.Errorf\(("%w: (?:[^"\\]|\\.)*")`)
	seen := map[string]bool{}
	for _, source := range []string{policySource, kubernetesSource, githubSource, googleMachineSource, googlePersonSource} {
		raw, err := os.ReadFile(source)
		if err != nil {
			t.Fatalf("read %s: %v", source, err)
		}
		matches := written.FindAllStringSubmatch(string(raw), -1)
		if len(matches) == 0 {
			t.Fatalf("%s holds no policy refusal: the scan reads nothing", source)
		}
		for _, match := range matches {
			format, err := strconv.Unquote(match[1])
			if err != nil {
				t.Fatalf("%s: %s does not unquote: %v", source, match[1], err)
			}
			seen[format] = true
			if !listed[format] && !withheld[format] {
				t.Errorf("%s writes the refusal %q, which policyRefusals does not hold: add it, filled as cipher-client's slots take it, and run UPDATE_REFUSAL_CORPUS=1 go test -run TestTheRefusalCorpusIsWhatTheBrokerWrites ./internal/cipher/oauth", source, format)
			}
		}
	}
	for format := range withheld {
		if !seen[format] {
			t.Errorf("%s no longer writes the withheld refusal %q: take it out of this test's list", policySource, format)
		}
	}
	forms := map[string]string{}
	for _, claim := range readCIRunClaims {
		text := runClaimRefusal(claim).Error()
		_, form, ok := strings.Cut(text, " claim is not ")
		if !ok {
			t.Fatalf("oauthwire.ParseCIRun refused a run whose %s claim is broken with %q, which is no \"<claim> claim is not <form>\"", claim, text)
		}
		forms[form] = claim
	}
	filled := map[string]bool{}
	for _, refusal := range policyRefusals {
		if refusal.format != "%w: the subject token's %w" {
			continue
		}
		for _, arg := range refusal.args {
			if wrapped, ok := arg.(error); ok && wrapped != exchange.ErrClaimMissing {
				if _, form, ok := strings.Cut(wrapped.Error(), " claim is not "); ok {
					filled[form] = true
				}
			}
		}
	}
	for form, claim := range forms {
		if !filled[form] {
			t.Errorf("oauthwire.ParseCIRun holds the %s claim to the form %q, which no row of policyRefusals fills: add a row of the claim refusal with it", claim, form)
		}
	}
}

// readCIRunClaims are the claims of a run that the GitHub provider's readCIRun reads from the subject token
// and oauthwire.ParseCIRun then holds to a form; readCIRun refuses an absent or empty one first
// (exchange.ClaimString), so ParseCIRun's own refusal of those is a form they always meet.
var readCIRunClaims = []string{"sha", "job_workflow_sha", "run_id", "run_attempt", "check_run_id"}

// runClaimRefusal is oauthwire.ParseCIRun's refusal of a run that is whole but for claim, which
// holds a value of no form ParseCIRun takes. A claim it does not break, or a run it takes, is an
// error that names it, which no row of the corpus matches.
func runClaimRefusal(claim string) error {
	run := oauthwire.CIRun{
		Repository: corpusRepository, WorkflowRef: corpusRepository + "/" + corpusWorkflow + "@" + corpusRef, JobWorkflowSHA: strings.Repeat("b", 40),
		Ref: corpusRef, SHA: strings.Repeat("a", 40), EventName: "push", RunnerEnvironment: "github-hosted",
		RunID: "1", RunAttempt: "1", CheckRunID: "1",
	}
	switch claim {
	case "sha":
		run.SHA = "not-a-commit"
	case "job_workflow_sha":
		run.JobWorkflowSHA = "not-a-commit"
	case "run_id":
		run.RunID = "0"
	case "run_attempt":
		run.RunAttempt = "0"
	case "check_run_id":
		run.CheckRunID = "0"
	default:
		return fmt.Errorf("runClaimRefusal breaks no claim %q", claim)
	}
	if _, err := oauthwire.ParseCIRun(run); err != nil {
		return err
	}
	return fmt.Errorf("oauthwire.ParseCIRun took a run whose %s claim is %q", claim, "broken")
}
