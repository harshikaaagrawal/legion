package oauth

import (
	"context"
	"maps"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"

	"authelia.com/provider/oauth2"

	"github.com/sjawhar/envoy/internal/cipher/identity"
	"github.com/sjawhar/envoy/internal/cipher/identity/github"
	"github.com/sjawhar/envoy/internal/cipher/identity/google"
	"github.com/sjawhar/envoy/internal/cipher/identity/kubernetes"
	"github.com/sjawhar/envoy/internal/cipher/oauthstore"
	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
	"github.com/sjawhar/envoy/internal/oidc"
)

// The claim list under "The Dispatch identity the broker can issue" in docs/kubernetes.md is what a
// resource server writes its authorization against: it reads "An issued token carries these claims
// and no others", and then trusts both halves of that sentence. A claim this package issues and the
// list omits is a permission nobody downstream knows to check; a claim the list carries and the
// code never issues is a check written against a key that is always absent, which reads as a denial
// the author did not mean. Neither shows up in a test of the exchange itself, because the exchange
// is right in both cases — only the document is wrong.
//
// This half of that guarantee does not read the guide. It reads claims_doc_extract.txt, this
// package's own copy of that list, which internal/textcheck's TestTheClaimExtractIsTheGuidesClaimList
// holds equal to the guide's bullets; the two together say what the one test used to say. The
// split is what takes docs/kubernetes.md out of this job's filter: a declared read applies to
// every compiled source file of a run, so a test that reads the guide starts the whole envoy Go
// lane on a documentation-only edit however the run selects it, and only a test that does not
// read it at all stops doing that.
//
// What is compared: the names the extract lists, against the keys decide writes into an exchange
// session's extra claims, which is where this provider's opaque tokens carry them. The code's side
// is collected by calling decide for each kind of subject token — a pod's, whose entry gives the
// named project scope, a pod's of a read entry, whose project scope is none, a run's of a
// result entry, whose project scope is results and which carries its run, a machine access
// token's, whose scope is the person's, and a machine's Google identity token, whose entry names a
// service — and for one trade that asks for read with a cut, whose token carries `as_of`, and
// taking the union, since `machine` is written for one kind of trade and `project` under one
// scope, and each is deleted for the others, `ci` is written for a result entry's run alone and
// `as_of` only for a cut. So a claim a new scope or a new decision adds is a claim this fails until
// the list names it. The OAuth scope a decision grants is a claim too, though decide grants it on
// the request rather than writing it into the extras: `scope`, which an introspection answers from
// the granted scopes and a read entry's token, a narrowed one, a result entry's token and a Legion
// daemon's token carry (writeProjectScope), joins the union when any decision granted one. The one
// claim no decision writes, the launcher credential a machine's exchange mints (machineCredential,
// which runs after decide because the credential does not exist until the request's key is bound),
// is added to that union by name; what proves it is written is the live exchange in cmd/cipherd.
//
// What this cannot do: it compares two sets of names, and nothing more. It does not read a bullet's
// meaning, so a claim whose description is stale, wrong, or swapped with its neighbour's passes
// here; it does not know the order the list is written in; it says nothing about the claims an
// introspection answer adds around them (`exp`, `client_id`, `jkt`); and the union is over the
// subject kinds it calls decide with, so a claim only an exact workflow entry's run could carry
// would be missed. A reader still owns all of that. What it does own is the two sets drifting
// apart while each side looks right on its own.
//
// claimsExtractFile is read from this package's own directory, where the file sits beside the code
// it is about and needs no declared read of its own.
const claimsExtractFile = "claims_doc_extract.txt"

// The listed identities and the subject tokens decide is asked to decide on here. The account
// entry fixes no session, so the request names one, and the pod token carries the audience the
// configured issuer accepts and the pod binding the kubernetes provider requires. The read entry
// fixes the very session every request here names, so the one request form serves its pod too.
const (
	claimsPodAccount   = "system:serviceaccount:example-ns:example-worker"
	claimsReadAccount  = "system:serviceaccount:example-ns:example-reader"
	claimsReadService  = "example-reader"
	claimsPodUID       = "11111111-2222-3333-4444-555555555555"
	claimsPerson       = "ada@example.com"
	claimsProject      = "ACME"
	claimsSessionName  = "claims-doc-check"
	claimsIssuer       = "https://kubernetes.example/cluster"
	claimsAudience     = "https://broker.example"
	claimsCredentialID = "machine-credential-1"
	// claimsScope is RFC 7662's name for the scope an introspection answers
	// (oauthwire.Introspection.Scope), which the library keeps as the granted scopes rather than
	// as an extra claim.
	claimsScope = "scope"
	// The Google half: the issuer a machine's identity token comes from, the audience it must
	// carry, and the account an entry lists for a fleet that names no person.
	claimsGoogleIssuer   = "https://accounts.google.example"
	claimsGoogleAudience = "https://broker.example/machines"
	claimsGoogleAccount  = "example-fleet@example-project.iam.gserviceaccount.com"
	claimsGoogleService  = "example-fleet"
	// The person half: the audience the device-flow client's ID token carries and the Workspace
	// domain a signing-in person must belong to.
	claimsDeviceAudience = "https://broker.example/signin"
	claimsSignInDomain   = "example.com"
	// The result entry's half: the issuer a workflow run's token comes from, the audience it must
	// carry, the repository and workflow the entry lists, the trusted workflow ref, its caller,
	// and the branch the run tests.
	claimsGitHubIssuer       = "https://token.actions.example"
	claimsGitHubAudience     = "https://broker.example/ci"
	claimsRepository         = "example-org/example-repo"
	claimsResultsWorkflow    = ".github/workflows/ci-results.yaml"
	claimsResultsWorkflowRef = "refs/heads/main"
	claimsResultsCaller      = ".github/workflows/ci.yaml"
	claimsResultsBranchRef   = "refs/heads/topic"
)

// The claims claims_doc_extract.txt lists are exactly the claims an exchanged token carries. Both
// sides are read: the extract's names, and the keys decide writes for the four project scopes a
// token can be issued under, with the scope it grants.
func TestTheDocumentedClaimsAreTheClaimsAnExchangedTokenCarries(t *testing.T) {
	t.Parallel()
	documented := extractedClaims(t)
	issued := issuedClaims(t)
	slices.Sort(documented)
	if !slices.Equal(documented, issued) {
		t.Fatalf("%s's claim list and the claims the exchange decides on disagree:\n"+
			"  documented: %s\n"+
			"  issued:     %s\n"+
			"that list is docs/kubernetes.md's, which is what a resource server writes its "+
			"authorization against",
			claimsExtractFile, strings.Join(documented, ", "), strings.Join(issued, ", "))
	}
}

// claimsSubject is one kind of subject token decide decides on, with its actor token where the kind
// takes one.
type claimsSubject struct {
	tokenType    string
	token, actor map[string]any
	// session is the session name the request names: claimsSessionName where it is empty, but for
	// the run of the result entry's workflow, whose entry fixes the session it writes under and
	// refuses another.
	session string
	// requested is the token type the request asks for: none, which is an access token, but for
	// that run, which is granted the proxy placeholder alone; its grant carries the claims a
	// results token minted from it carries.
	requested string
	// cut, when set, makes the trade one that asks for read with that cut.
	cut string
}

// claimsDecider is a provider whose exchange decides each kind of subject token, and one subject
// token of each kind it accepts: a pod's, whose entry gives the named project scope, a read
// account's pod, whose read entry gives the none scope, the run of a result entry's workflow,
// whose entry gives the results scope and which asks for the proxy placeholder, a machine access
// token's, whose scope is the person's, the same token traded for read at a cut, a machine's
// Google identity token, whose entry names a service, and a person's own, with the machine's as
// the actor.
func claimsDecider(t *testing.T) (*Provider, []claimsSubject) {
	t.Helper()
	// The keys are never read: decide verifies no signature. It checks a token's audience against
	// the configured issuer's (audience, hasAudience), and the library, which is what resolves a
	// token's key, is not in this call at all.
	unread := oidc.NewKeysAt("https://keys.example/unread")
	pods, err := kubernetes.New(kubernetes.Config{
		Issuer: claimsIssuer, Keys: unread, ExchangeAudience: claimsAudience,
		Accounts: []kubernetes.AccountEntry{{Account: claimsPodAccount, Project: claimsProject, Person: claimsPerson}},
		Reads:    []kubernetes.ReadEntry{{Account: claimsReadAccount, Service: claimsReadService, Session: claimsSessionName}},
	})
	if err != nil {
		t.Fatalf("kubernetes.New: %v", err)
	}
	// The person's own token is checked against Google's issuer too, under the device-flow
	// client's audience; the actor token below is the machine's, under Google's own.
	machines, err := google.New(google.Config{
		Issuer: claimsGoogleIssuer, Keys: unread, Audience: claimsGoogleAudience, PersonAudience: claimsDeviceAudience,
		SignInDomain: claimsSignInDomain, Machines: []google.GoogleEntry{{Account: claimsGoogleAccount, Service: claimsGoogleService}},
	})
	if err != nil {
		t.Fatalf("google.New: %v", err)
	}
	// The result entry's workflow, whose runs write that project's results and nothing else.
	runs, err := github.New(github.Config{
		Issuer: claimsGitHubIssuer, Keys: unread, Audience: claimsGitHubAudience,
		Results: []github.ResultEntry{{
			Repository:  claimsRepository,
			Workflow:    claimsResultsWorkflow,
			WorkflowRef: claimsResultsWorkflowRef,
			RefPattern:  "refs/heads/*",
			Project:     claimsProject,
			Person:      claimsPerson,
		}},
	})
	if err != nil {
		t.Fatalf("github.New: %v", err)
	}
	registry, err := identity.NewRegistry([]identity.Provider{pods, runs, machines}, nil)
	if err != nil {
		t.Fatalf("identity.NewRegistry: %v", err)
	}
	provider := &Provider{exchange: ExchangeConfig{Registry: registry}}
	return provider, []claimsSubject{{
		tokenType: oauthwire.SubjectTokenTypeKubernetes,
		token: map[string]any{
			"sub":           claimsPodAccount,
			"aud":           claimsAudience,
			"kubernetes.io": map[string]any{"pod": map[string]any{"uid": claimsPodUID}},
		},
	}, {
		tokenType: oauthwire.SubjectTokenTypeKubernetes,
		token: map[string]any{
			"sub":           claimsReadAccount,
			"aud":           claimsAudience,
			"kubernetes.io": map[string]any{"pod": map[string]any{"uid": claimsPodUID}},
		},
	}, {
		tokenType: oauthwire.SubjectTokenTypeGitHub,
		session:   github.ResultSession(claimsRepository, claimsResultsWorkflow),
		requested: oauthwire.TokenTypeProxyPlaceholder,
		token: map[string]any{
			"aud":                claimsGitHubAudience,
			"repository":         claimsRepository,
			"workflow_ref":       claimsRepository + "/" + claimsResultsCaller + "@" + claimsResultsBranchRef,
			"job_workflow_ref":   claimsRepository + "/" + claimsResultsWorkflow + "@" + claimsResultsWorkflowRef,
			"job_workflow_sha":   "89abcdef0123456789abcdef0123456789abcdef",
			"ref":                claimsResultsBranchRef,
			"sha":                "0123456789abcdef0123456789abcdef01234567",
			"event_name":         "push",
			"run_id":             "7",
			"run_attempt":        "1",
			"runner_environment": "github-hosted",
			"check_run_id":       "9",
		},
	}, {
		tokenType: tokenTypeAccessToken,
		token: map[string]any{
			"sub":                       claimsPerson,
			oauthwire.ExtraCredentialID: claimsCredentialID,
		},
	}, {
		tokenType: tokenTypeAccessToken,
		token: map[string]any{
			"sub":                       claimsPerson,
			oauthwire.ExtraCredentialID: claimsCredentialID,
		},
		cut: "2026-11-18T09:30:00.123456Z",
	}, {
		tokenType: oauthwire.SubjectTokenTypeGoogle,
		token: map[string]any{
			"aud":            claimsGoogleAudience,
			"email_verified": true,
			"email":          claimsGoogleAccount,
		},
	}, {
		tokenType: oauthwire.SubjectTokenTypePerson,
		token: map[string]any{
			"sub":            "109" + claimsPerson,
			"aud":            claimsDeviceAudience,
			"email":          claimsPerson,
			"email_verified": true,
			"hd":             claimsSignInDomain,
		},
		actor: map[string]any{
			"aud":            claimsGoogleAudience,
			"email":          claimsGoogleAccount,
			"email_verified": true,
		},
	}}
}

// decideOn runs provider's decide for subject on session, as an exchange of that kind would, and
// answers the request it decided, whose granted scopes are what the decision granted.
func decideOn(t *testing.T, provider *Provider, subject claimsSubject, session *oauthstore.ExchangeSession) *oauth2.Request {
	t.Helper()
	name := subject.session
	if name == "" {
		name = claimsSessionName
	}
	request := &oauth2.Request{
		Form: url.Values{
			FormSubjectTokenType:  {subject.tokenType},
			oauthwire.FormSession: {name},
		},
		Session: session,
	}
	if subject.requested != "" {
		request.Form.Set(formRequestedTokenType, subject.requested)
	}
	if subject.cut != "" {
		// Where the library puts the scopes a request names, which is where decide looks for read.
		request.RequestedScope = oauth2.Arguments{oauthwire.ScopeRead}
		request.Form.Set(oauthwire.FormAsOf, subject.cut)
	}
	if subject.actor != nil {
		// Where the library puts an actor token it has validated, which decide reads a person's
		// sign-in through (rfc8693.CustomJWTTypeHandler).
		session.SetActorToken(subject.actor)
	}
	if _, err := provider.decide(context.Background(), request, subject.token); err != nil {
		t.Fatalf("the exchange refused the %s subject token this check decides against: %v; "+
			"the claims are then unknown and nothing is being held to the list", subject.tokenType, err)
	}
	return request
}

// issuedClaims are the claim names an exchanged token carries, sorted: the keys decide writes onto
// an exchange session over each kind of subject token and each project scope, `scope` once any
// decision grants an OAuth scope, and the launcher credential a machine's exchange adds after
// decide has run. A scope that wrote a claim nothing documents, or stopped writing one the list
// still carries, lands in this set.
func issuedClaims(t *testing.T) []string {
	t.Helper()
	provider, subjects := claimsDecider(t)
	issued := map[string]bool{}
	for _, subject := range subjects {
		session := oauthstore.NewExchangeSession()
		request := decideOn(t, provider, subject, session)
		// A decision that wrote no claim is this check failing open on the code's side, as an
		// empty bullet list is on the document's.
		if len(session.Extra) == 0 {
			t.Fatalf("the exchange decided the %s subject token and wrote no claim at all", subject.tokenType)
		}
		for name := range session.Extra {
			issued[name] = true
		}
		if len(request.GetGrantedScopes()) > 0 {
			issued[claimsScope] = true
		}
	}
	// The launcher credential a machine's exchange answers with, written onto the session by
	// machineCredential once the request's key is bound and the credential exists, which is
	// after decide has run. It is named here rather than decided, so what holds the code to it
	// is the live exchange in cmd/cipherd, not this check.
	issued[oauthwire.ExtraCredentialID] = true
	return slices.Sorted(maps.Keys(issued))
}

// extractedClaims reads the claim names from claims_doc_extract.txt, in the file's order: one name
// per line, with the blank lines and the `#` header passed over. A name the file carries twice is
// returned twice, so the caller's slices.Equal fails on it rather than a set hiding it.
//
// The parse is a split and a filter because the extract is written to be parsed that way. It knows
// nothing of the guide's bullets, its backticks or its em dash — reading that shape is
// internal/textcheck's job, on the guide itself — so no reader of the guide's own shape is shared
// between the two halves of this check, which is the parser that could agree with itself while
// both drift. The reading of the extract itself is the same few lines in both halves
// (internal/textcheck's extractLines): a copy rather than a shared package, since the two live in
// different packages of this module and sharing nine lines would cost a package of its own.
func extractedClaims(t *testing.T) []string {
	t.Helper()
	// Read it and fail when it cannot be read: a skip here would be an absence that reads exactly
	// like a pass, and a silent absence is what this check exists to stop.
	text, err := os.ReadFile(claimsExtractFile)
	if err != nil {
		t.Fatalf("read %s: %v", claimsExtractFile, err)
	}
	var claims []string
	for _, line := range strings.Split(string(text), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		claims = append(claims, line)
	}
	// An empty extract is this check failing open: the file is still there, the parse matched
	// nothing, and every issued claim would then be reported against a list nobody is reading.
	if len(claims) == 0 {
		t.Fatalf("%s names no claim at all: the copy of docs/kubernetes.md's list is gone from it, "+
			"and nothing is being held to that list", claimsExtractFile)
	}
	return claims
}
