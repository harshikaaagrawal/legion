// Package oauthwire is the wire contract of the broker's OAuth endpoints that the broker and the
// callers it answers share: the clients they present, the scope a machine login asks for, the
// ones a read token, a result entry's token, a Legion daemon's token, an approve-only token and a
// confirmed box sign-in's token hold (ScopeApprove), the names the token exchange knows a subject
// token by, the header of a read trade's holder proof, the fields the broker adds to a token
// answer, the run a result entry's token carries and the one reading of it every reader holds it
// to (ParseCIRun), the session prefix a Legion daemon's own entry fixes, and the one grammar of a
// token's list of projects. It imports nothing of the broker — only the standard library and the
// project-key rule internal/contracts generates — so the agent-secrets helper reads it without the
// broker's storage.
package oauthwire

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/sjawhar/envoy/internal/contracts"
)

// tokenTypeURN begins each token type RFC 8693 Section 3 names. SubjectTokenTypeAccessToken is
// built from it because the public leak check reads the whole URN as an access token.
const tokenTypeURN = "urn:ietf:params:oauth:token-type:"

const (
	// ClientID is the OAuth client the agent-secrets helper logs a machine in as, and the client
	// whose access token a dev box session exchanges for a Dispatch one.
	ClientID = "agent-secrets-helper"
	// Scope is the one scope a machine login asks for and is granted.
	Scope = "machine"
	// ScopeDispatch is the one scope a Dispatch sign-in asks for and is granted: a device login
	// its person approves for Dispatch alone. Its launcher credential enrolls no session and
	// reads no secret, and every token traded from it holds the Dispatch scopes its person
	// approved and no other (ProjectScopeConsented). Its request asks for those scopes as the
	// actions of its one launcher_credential detail, each one of ConsentableScopes. A request
	// names this scope or Scope, never both.
	ScopeDispatch = "dispatch"
	// ScopeRead is the OAuth scope of a token that only reads: one a read entry
	// (BROKER_EXCHANGE_READ_ACCOUNTS) mints, and one any trade narrows to reading because it
	// asked for this scope. Such a token writes nothing and reads only the routes a resource
	// server classes as reads, which Dispatch does and every other service refuses
	// (ciphertoken). The exchange client is registered for it, and a trade that names it keeps
	// the identity it would have had and holds this scope beside one of the narrowed project
	// scopes (ProjectScopeReadNamed, ProjectScopeReadPerson, ProjectScopeReadNone). A read
	// entry's trade that names no scope holds it beside ProjectScopeNone, as before.
	ScopeRead = "read"
	// ScopeApprove is the one OAuth scope of the token the broker mints for a person's approve
	// grant and spends through its proxy. Beside the project scope person it is an approve-only
	// token, which a resource server that serves one holds to its approve routes and every other
	// service refuses (ciphertoken). The exchange grants it beside ScopePerson when the person
	// confirmed approve for that box sign-in. A read trade does not retain ScopeApprove.
	ScopeApprove = "approve"
	// ScopePerson is the OAuth scope a token narrowed to reading holds beside ScopeRead when it
	// acts for its person: a ProjectScopeReadPerson token that names a person, whose answer's
	// scope is "read person". A ProjectScopeConsented token holds it, alone or beside ScopeP0,
	// when its person approved it for that Dispatch sign-in (ConsentableScopes). A confirmed box
	// sign-in's ordinary exchange holds it beside ScopeApprove. No other token holds it.
	ScopePerson = "person"
	// ScopeResults is the one OAuth scope a token minted from a result entry
	// (BROKER_EXCHANGE_RESULT_WORKFLOWS) holds, beside the project scope ProjectScopeResults: a
	// token that writes the results of its one project's spec checks for the run it carries
	// (Introspection.CI), and nothing else, on the routes a resource server lists for it. The
	// entry decides it, never the request: the exchange client is not registered for it, so the
	// library refuses a request that names it invalid_scope under every entry, and a result
	// entry's trade that asks for ScopeRead is refused invalid_scope, since no result entry's
	// token is narrowed.
	ScopeResults = "results"
	// ScopeP0 is Dispatch's scope that lets a credential make work P0: set P0, or move, clear or
	// file work under a P0 issue. Of the broker's tokens only a ProjectScopeConsented token holds
	// it, alone or beside ScopePerson, and only when its person ticked it for that Dispatch sign-in
	// (ConsentableScopes); the exchange grants it to no other token.
	ScopeP0 = "p0"
	// ScopeLegionStatus is the OAuth scope the exchange grants a Legion daemon's own token: the
	// token of an account entry that names a project and fixes the session legion-daemon:<that
	// project>, for a trade that does not ask for ScopeRead. Dispatch lets a credential that holds
	// it write a Legion issue's status where DISPATCH_LEGION_STATUS_SCOPE refuses that write to
	// others but the architect of an issue above. The entry decides it, never the request: the
	// exchange client is not registered for it, so the library refuses a request that names it
	// invalid_scope. A resource server that does not read the word accepts the token and ignores it.
	ScopeLegionStatus = "legion-status"
	// LegionDaemonSessionPrefix starts the session name a Legion daemon writes its project's
	// issues under and calls the Envoy listener as: legion-daemon:<PROJECT>. The broker marks an
	// entry that fixes it for its own project as a Legion daemon's own
	// (exchange.Claims.LegionStatus), and gives a session so named only as the fixed session of an
	// entry (exchange.DaemonNamed). Dispatch reads it through ciphertoken.LegionDaemonSessionPrefix
	// and the listener takes a ProjectScopeNamed token of legion-daemon:<P> with the one project P
	// and ScopeLegionStatus for the Legion daemon of P (cmd/listener's daemonCaller): one spelling
	// for every end of this module. The daemon's DaemonSession
	// (packages/daemon/internal/dispatch/client.go), another Go module, writes the name and changes
	// together with this one.
	LegionDaemonSessionPrefix = "legion-daemon:"
	// ExtraCredentialID is the token answer's field naming the launcher credential the login holds;
	// the login's session carries it under the same key.
	ExtraCredentialID = "credential_id"
	// ExtraCredentialExpiresAt is the token answer's field holding that credential's expiry
	// (RFC 3339).
	ExtraCredentialExpiresAt = "credential_expires_at"
	// ExtraApproveRequest carries the state of a box sign-in's approve request. Only the trade
	// that opens the request receives its code, expiry and verification URI.
	ExtraApproveRequest = "approve_request"
	// ApproveRequestPending is a request that awaits the person's decision.
	ApproveRequestPending = "pending"
	// ApproveRequestApproved is a request the person confirmed.
	ApproveRequestApproved = "approved"
	// ApproveRequestRefused is a request the person denied.
	ApproveRequestRefused = "refused"
	// ApproveRequestExpired is a request whose deadline passed without a decision.
	ApproveRequestExpired = "expired"
	// ExtraDispatchScopes is the token answer's field holding a Dispatch sign-in's approved
	// scopes, a JSON array of none or more of ConsentableScopes, on each answer of its device code
	// grant and its refresh grant. A machine login's answers carry none. The login's session
	// carries the same array under the same key (machine.Service.decideDevice writes it beside
	// ExtraCredentialID), so every access token the login is issued names the scopes its person
	// approved, and a trade of one reads them from the token itself.
	ExtraDispatchScopes = "dispatch_scopes"
	// ExchangeClientID is the OAuth client every caller asking the RFC 8693 token exchange for a
	// Dispatch access token presents: a pod, a workflow run, and a dev box session exchanging the
	// access token its machine login holds. It is registered confidential, because the library
	// refuses a public client that grant, but it presents no client credential: the subject
	// token it carries and the proof of its own key are what the broker judges the request on.
	ExchangeClientID = "dispatch-token-exchange"
	// FormSession is the exchange request's own form parameter: the session name the minted
	// token carries. RFC 8693 registers none, so the broker defines this one; an entry
	// that fixes a session refuses a request naming another, and an entry that fixes none
	// requires it.
	FormSession = "session"
	// FormLauncherCredential is the exchange request's second broker-defined form parameter:
	// whether this trade wants the launcher credential its identity holds minted or moved onto
	// the key it proved. Only a caller that goes on to enrol a session and read a secret does —
	// `agent-secrets`, the helper, a person's sign-in — and for those it is the whole point of
	// the trade, so an absent parameter means yes and every client that was written before this
	// parameter keeps its credential. "false" is the one value that declines, and the broker
	// refuses any other spelling rather than guessing.
	//
	// A caller that wants a Dispatch access token and nothing else sends "false": each trade
	// that asks writes a launcher_credentials row keyed by the machine and the key it proved
	// (google.MachineSubject) and a token_login audit row, and a key is one process's, so a
	// fleet of short-lived callers that never read a secret would fill an operator's
	// machine-logins list with rows nothing ever removes. Every TypeScript client's machine trade
	// declines (packages/cipher-client/src/environment.ts, brokerTokenClient): none of them reads
	// ExtraCredentialID. A TypeScript client's trade of a person's sign-in sends nothing, since a
	// person's trade may not decline.
	FormLauncherCredential = "launcher_credential"
	// FormLauncherCredentialDeclined is the one value of FormLauncherCredential that declines.
	FormLauncherCredentialDeclined = "false"
	// FormProjects is the exchange request's third broker-defined form parameter: the projects
	// the minted token names, as project keys separated by white space (ParseProjects). A trade
	// that acts as its person names any of the projects that person may see, and the broker asks
	// Dispatch whether they may before it mints; a trade an operator's entry maps names that
	// entry's one project or none, and a trade that names no person names none. Absent or blank
	// is no projects.
	FormProjects = "projects"
	// FormAsOf is the exchange request's fourth broker-defined form parameter: the cut, the past
	// time a narrowed token reads at, as an RFC 3339 time with at most six fractional digits. Only
	// a trade that asks for ScopeRead may carry one, and it may be no later than the trade itself;
	// the broker refuses any other cut invalid_request, naming this parameter. The token keeps the
	// cut, and its introspection answer names it (Introspection.AsOf).
	FormAsOf = "as_of"
	// FormApprove asks to open an approve request on the first trade of a box sign-in.
	// "true" is the only accepted value. This is not an OAuth scope parameter.
	FormApprove = "approve"
	// HeaderDPoPHolder is the request header of a read trade's second proof: a JWT of the DPoP
	// shape (typ dpop+jwt, ES256, the P-256 key it is signed with embedded as jwk, htm, htu,
	// iat and jti, and the server's nonce when it asks for one) over the same request as the
	// DPoP proof, signed with a key made for the token's holder. The broker binds the narrowed
	// token to that key rather than to the DPoP proof's, so a read token is never bound to a key
	// that signs launcher proofs: a person's read trade must send it, and any read trade may.
	HeaderDPoPHolder = "DPoP-Holder"
	// SubjectTokenTypeKubernetes is the subject_token_type a pod presents its projected
	// Kubernetes service-account token under. RFC 8693 registers no name for one, so the broker
	// defines this one and the exchange client is the only client that may present it.
	SubjectTokenTypeKubernetes = "urn:envoy:params:oauth:token-type:kubernetes-service-account"
	// SubjectTokenTypeGitHub is the subject_token_type a continuous-integration workflow run
	// presents its GitHub token under, broker-defined for the same reason as
	// SubjectTokenTypeKubernetes.
	SubjectTokenTypeGitHub = "urn:envoy:params:oauth:token-type:github-workflow-run"
	// SubjectTokenTypeGoogle is the subject_token_type a machine presents its Google identity
	// token under: the token a Compute Engine VM reads from its metadata server, or one minted
	// for a workload identity pool, which carries the machine's service account in its `email`
	// claim. Broker-defined for the same reason as SubjectTokenTypeKubernetes.
	SubjectTokenTypeGoogle = "urn:envoy:params:oauth:token-type:google-identity"
	// SubjectTokenTypePerson is the subject_token_type a person presents their own Google
	// identity token under: the ID token `agent-secrets login`'s device grant (RFC 8628) got for
	// them, minted for the device-flow client BROKER_SIGNIN_DEVICE_AUDIENCE names. It is the
	// person half of a sign-in on a machine; the machine half is ActorTokenTypeMachine, which
	// the same request carries. Broker-defined for the reason SubjectTokenTypeKubernetes is.
	SubjectTokenTypePerson = "urn:envoy:params:oauth:token-type:person-google-identity"
	// ActorTokenTypeMachine is the actor_token_type a machine presents its own Google identity
	// token under while the person signed in on it trades theirs (RFC 8693 Section 2.1). It is
	// the very token SubjectTokenTypeGoogle names, under a type of its own because what it
	// proves here is different: not who is asking, but which box the person is asking from.
	// Broker-defined for the reason SubjectTokenTypeKubernetes is.
	ActorTokenTypeMachine = "urn:envoy:params:oauth:token-type:machine-google-identity"
	// SubjectTokenTypeAccessToken is RFC 8693's own name for an access token: the only kind the
	// exchange mints, the kind it asks for, and the kind a dev box session presents its machine
	// login's token as. The library spells it in a package its users cannot import.
	SubjectTokenTypeAccessToken = tokenTypeURN + "access_token" //nolint:gosec // a token type's name, not a token
	// PodSessionNotRegistered, then a colon, begins the error_description of the exchange's
	// invalid_grant for a pod whose session no registration names yet (internal/cipher/oauth,
	// registeredPodSession). A pod's trade can reach the broker before its registration does, so
	// it is a refusal of the broker's state that a later trade cures: the Go client's
	// RefusedError.Permanent and the TypeScript client's BrokerRefusedError.permanent read it
	// off these words, and both clients trade again on it for as long as their caller runs.
	PodSessionNotRegistered = "pod_session_not_registered"
	// SessionNameNotThisRegistrars, then a colon, begins the error_description of the exchange's
	// final invalid_grant for a pod a daemon other than the one its session name is bound to
	// registered, or that a daemon registered under a name bound to none (internal/cipher/oauth,
	// registeredPodSession). A name belongs, for good, to the daemon that first registered it, and
	// only a registration, never a later trade, binds a name bound to none, so no later trade cures
	// the refusal. Both clients read it as final: of the exchange's invalid_grant refusals, they
	// trade again only on one whose description begins PodSessionNotRegistered.
	SessionNameNotThisRegistrars = "session_name_not_this_registrars"
	// MembershipHeld is the token endpoint's refusal of a credential whose person Dispatch holds
	// until they sign in to Dispatch again, or a refresh confirms them. It is not permanent.
	MembershipHeld = "membership_held"
)

// The token exchange's answer to a trade the broker grants a capability it mints and holds
// (requests.MintedKind): a placeholder of Cipher's proxy bound to a grant the broker keeps, never
// an access token. The caller asks for it under TokenTypeProxyPlaceholder, and the broker's proxy
// swaps the grant's token in for the placeholder on each request the kind's dpop entry allows. A
// result entry's run is one such caller: its grant is a result grant, and its writes carry the
// placeholder of the profile AirlockResultsName.
const (
	// TokenTypeProxyPlaceholder is the requested_token_type such a caller asks for and the
	// issued_token_type it is answered: the placeholder its requests carry through the proxy.
	// RFC 8693 Section 2.2.1 lets the issued token be other than an access token; the broker
	// defines this name, as it defines its subject token types.
	TokenTypeProxyPlaceholder = "urn:envoy:params:oauth:token-type:proxy-placeholder"
	// AirlockResultsName is the one airlock name a result grant holds: the profile whose proxy
	// block, of kind dpop, binds Dispatch's public host, and the variable the command finds the
	// placeholder in.
	AirlockResultsName = "DISPATCH_RESULTS_TOKEN"
	// AirlockResultsWord is the results capability's word (requests.MintedKind.Word): a result
	// grant's placeholder opens with placeholder.MintedPrefix of it, and the id it is named by on
	// the wire and in the proxy's lines is it, a colon and the grant's uuid.
	AirlockResultsWord = "result"
	// ExtraGrantID is the placeholder answer's field naming the grant: its kind's word, a colon
	// and its uuid.
	ExtraGrantID = "grant_id"
	// ExtraProxy is the placeholder answer's field holding the grant's AirlockRelease: how the
	// session reaches the proxy that holds the grant's token.
	ExtraProxy = "proxy"
)

// AirlockRelease is how a command reaches the values the airlock holds back: the proxy it sends
// their requests through, the roots that proxy's certificates chain to, the password every
// connection to it opens with, and one entry per name held back. A release of secrets answers it
// under "airlock" (POST /v1/grants/{id}/values), and the token exchange's placeholder answer under
// ExtraProxy.
type AirlockRelease struct {
	// The URL the command points HTTPS_PROXY at (BROKER_AIRLOCK_PROXY_URL).
	ProxyURL string `json:"proxy_url"`
	// The PEM root certificates the command must trust to reach the proxy, one or more blocks
	// one after another, all of which the trust bundle takes: the root the proxy's chain ends at,
	// and each of BROKER_PROXY_RELEASE_ROOTS_FILE. The proxy signs a certificate for each host it
	// carries a request to.
	CACertificate string `json:"ca_certificate"`
	// The password every proxy connection authenticates with: one of this grant's own
	// placeholders, the first (name, slot) pair in sorted order.
	ProxyPassword string `json:"proxy_password"`
	// Each name the airlock holds back, by the name the command knows it as.
	Names map[string]AirlockName `json:"names"`
}

// AirlockName is one name the airlock holds back.
type AirlockName struct {
	// What the command's environment variable of that name holds: the released shape of the
	// secret with a placeholder wherever its value would be.
	Value string `json:"value"`
	// Each slot of the secret and the placeholder standing for it, so a command that takes one
	// value of the secret apart knows which placeholder is which.
	Slots map[string]string `json:"slots"`
	// The hosts the secret's airlock entry allows, which the command keeps off its NO_PROXY so
	// their requests reach the proxy.
	Hosts []string `json:"hosts"`
	// The variables the name's kind declares, in the kind's order, which the client puts the
	// name's placeholder in: [] for a kind that declares none. It is absent from a capability's
	// name, which keeps its own variable alone, and from a broker from before the field.
	Variables []string `json:"variables,omitzero"`
}

// The wire names of a token's project scope, which an introspection answer's ProjectScope carries
// and the exchange writes onto the session it stores (internal/cipher/oauth, ClaimProjectScope).
// They are short and fixed so a reader of either reads one word rather than the prose
// exchange.ProjectScope.String prints for an operator.
const (
	// ProjectScopeNamed is a token held to one project, or to none. An operator's entry maps most
	// of them. An entry that names a person mints a token that acts for that person, and its
	// Projects holds the entry's one project, or none for an account entry naming none (the shared
	// public-session account's). An account entry naming no person mints a token that acts as the
	// account itself, its service, and its Projects holds none. A job entry mints a token that
	// names the entry's identity as its service and no person, and its Projects holds the entry's
	// one project, never none. Neither token that names no person holds an OAuth scope. A
	// restricted member's machine login is the one person's credential that makes one
	// (exchange.Set.Machine): it acts for that member, and its Projects holds the one project its
	// trade asked for. It never holds two projects. An entry's token records no Google account and
	// no creation time, since the operator's configuration, not an account, names its person; a
	// restricted member's records the account and the creation its trade recorded, as a person
	// token's does.
	ProjectScopeNamed = "named"
	// ProjectScopePerson is a token that acts as its person: its Projects holds the 0 to
	// MaxProjects projects the trade asked for, each one its person could see at the trade. A
	// machine's token that names a service and no person carries it too, and names no project.
	ProjectScopePerson = "person"
	// ProjectScopeNone is a token that may write no project and names none: the token a read
	// entry mints, which holds the scope ScopeRead and nothing else. A resource server of a
	// build that predates it refuses it, since it accepts only the two words above, and one of
	// this build accepts it only where it asks to (ciphertoken).
	ProjectScopeNone = "none"
	// ProjectScopeResults is a token that may write the results of the one project it names, for
	// the run it carries, and nothing else: the token a result entry mints, which holds the scope
	// ScopeResults beside it. A resource server of a build that predates it refuses it, as it
	// refuses ProjectScopeNone, and one of this build accepts it only where it asks to
	// (brokertoken).
	ProjectScopeResults = "results"
	// ProjectScopePublic is a token a job entry naming `public` mints: it names the entry's
	// identity as its service and no person, it reaches every public project, which no list
	// names, and its Projects holds the private projects the entry lists, 0 to MaxProjects of
	// them, whatever the trade named. The word itself is no project key and is never in
	// Projects. It holds no OAuth scope, and no trade narrows it to reading: the exchange refuses
	// that trade. A resource server of a build that predates it refuses it, since it does not
	// know the word, and one of this build accepts it only beside a service, no person, no OAuth
	// scope and no cut (ciphertoken).
	ProjectScopePublic = "public"
	// ProjectScopeReadNamed is a ProjectScopeNamed token narrowed to reading: its trade asked for
	// ScopeRead, and it names the person and the projects the same trade would have named without
	// it. It holds the OAuth scope ScopeRead alone. A resource server of a build that predates the
	// three narrowed words refuses each of them, so no build reads a narrowed token as one that
	// writes.
	ProjectScopeReadNamed = "read-named"
	// ProjectScopeReadPerson is a ProjectScopePerson token narrowed to reading the same way. It
	// holds the OAuth scope ScopeRead, and the scope person beside it when it names a person
	// ("read person"), since a person-scoped token that names its person is the one kind that acts
	// for that person.
	ProjectScopeReadPerson = "read-person"
	// ProjectScopeReadNone is a ProjectScopeNone token whose trade asked for ScopeRead: a read
	// entry's token, narrowed on request. It holds the OAuth scope ScopeRead alone, as the read
	// entry's token does.
	ProjectScopeReadNone = "read-none"
	// ProjectScopeConsented is a token traded from a Dispatch sign-in (ScopeDispatch): it acts
	// for its person as a ProjectScopePerson token does, its Projects read by the same rules, and
	// its OAuth scope lists the Dispatch scopes its person approved, none or more of
	// ConsentableScopes, and nothing else. It writes, and no trade narrows it to reading. A
	// resource server of a build that predates it refuses it, since it does not know the word,
	// so no build reads it as a person-scoped token holding more than its person approved.
	ProjectScopeConsented = "consented"
)

// ConsentableScopes are the Dispatch scopes a person may approve for a Dispatch sign-in, in the
// order a page lists them. ScopePerson lets the token act as its person on the routes a
// person's own credential reaches, and ScopeP0 lets it make work P0: set P0, or move, clear or
// file work under a P0 issue. Dispatch's page starts ScopeP0 unticked, so a sign-in holds it only
// where its person ticks it. Every other word is outside the set, Dispatch's approve first: it
// settles what only the person settles, so no token traded from a Dispatch sign-in holds it. The
// one broker token that holds approve is the approve capability's, which the broker mints and
// holds itself for a person's own sign-in (oauth.Provider.grantApprove), and which no Dispatch
// sign-in is traded for.
//
// It is contracts.DispatchSignInScopes, generated from DISPATCH_SIGN_IN_SCOPES in
// packages/contracts, so the broker that takes a sign-in's scopes, the verifier that reads its
// tokens (ciphertoken's shapeOf) and the clients and page that ask for them hold one list.
var ConsentableScopes = contracts.DispatchSignInScopes

// Consentable reports whether word is one of ConsentableScopes.
func Consentable(word string) bool {
	return slices.Contains(ConsentableScopes, word)
}

// ConsentedPrincipal is the principal of one Dispatch sign-in: consented:<person>:<sign-in>,
// where signIn is the id of the launcher credential its approval minted (ExtraCredentialID, which
// every token of the sign-in and every token traded from it carry, and Introspection.SignIn). The
// broker holds a session name to it (exchange.Set.Machine) and a verifier answers it for a token
// traded from the sign-in (ciphertoken.Caller.Principal), so the holder the broker records and
// the principal a listener reads are this one string. A refresh keeps the credential, so a
// sign-in keeps its principal for its life; every other sign-in, of the same person or another,
// is another principal, and so is any new sign-in, after a revoke, a lapse or for other scopes,
// which is a new credential. The person stays in it, so a reader still sees whose sign-in it is,
// and the id is a UUID, which holds no ':', so no two pairs spell one string.
func ConsentedPrincipal(person, signIn string) string {
	return "consented:" + person + ":" + signIn
}

// DeviceScope reads raw, the scope parameter of a device login as it was sent: exactly one word,
// Scope (a machine login) or ScopeDispatch (a Dispatch sign-in), answered with true. Anything
// else, no word, several words or another word, answers "" and false. It is the one reading of a
// device login's scope: the broker's device route and its edge, the device route's preflight, and
// the decision of a stored device authorization all read a scope through it.
func DeviceScope(raw string) (string, bool) {
	words := strings.Fields(raw)
	if len(words) != 1 || (words[0] != Scope && words[0] != ScopeDispatch) {
		return "", false
	}
	return words[0], true
}

// BaseProjectScope is the word whose rules a project-scope word's projects are read under:
// ProjectScopeNamed for ProjectScopeReadNamed, ProjectScopePerson for ProjectScopeReadPerson and
// for ProjectScopeConsented, ProjectScopeNone for ProjectScopeReadNone, and any other word as it
// is. A narrowed token's projects mean what its base word's do, so every reader that checks a
// token's projects reads this word, and a narrowed trade is checked and answered as the same
// trade without ScopeRead. A word is narrowed exactly when this answers another word: to
// reading for the three read words, and to the scopes its person approved for
// ProjectScopeConsented, which still writes.
func BaseProjectScope(word string) string {
	switch word {
	case ProjectScopeReadNamed:
		return ProjectScopeNamed
	case ProjectScopeReadPerson, ProjectScopeConsented:
		return ProjectScopePerson
	case ProjectScopeReadNone:
		return ProjectScopeNone
	}
	return word
}

// AccountSubjectPrefix opens a Kubernetes service account's subject,
// system:serviceaccount:<namespace>:<name>. It tells a Kubernetes subject from a Google account
// address where a reader holds one string that may be either
// (identity.Registry.ProjectsForAccount); whether a string is a whole subject is AccountSubject's
// to answer.
const AccountSubjectPrefix = "system:serviceaccount:"

// AccountSubject is a Kubernetes service account's whole subject, the one a pod's projected token
// carries: system:serviceaccount:<namespace>:<name>, the namespace a DNS label and the name a DNS
// subdomain. It is the one spelling of that grammar: the broker's configuration holds every account
// its settings name to it (config), and the exchange every account entry and read entry
// (exchange.NewSet), so it is also the service a ProjectScopeNamed token that names no person and
// no project carries: the one entry that mints that shape is an account entry naming no person,
// whose token acts as the account (kubernetes.AccountEntry). A resource server reads a named token
// that names no person and no project and a service this does not match whole as no token the
// broker mints (ciphertoken). A job's named token names no person and one project, and its service
// is any identity a job entry lists, an account, a workflow or a Google account.
var AccountSubject = regexp.MustCompile(`^` + AccountSubjectPrefix + `[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?:[a-z0-9]([-.a-z0-9]{0,251}[a-z0-9])?$`)

// CIRun is the GitHub Actions run a result entry's token was minted for, as the run's own GitHub
// token named it: the claims of that token copied onto the token the exchange mints and answered
// back by introspection (Introspection.CI), each a string as the claim spells it, WorkflowRef
// being the token's job_workflow_ref. Every reader holds it to one rule, ParseCIRun: the exchange
// mints a token only for a run that reads (the github identity provider's Decide), a resource server admits one
// only so (ciphertoken), and Dispatch stores a result from the Run it reads to. The check run is
// the job's identity: GitHub names the check run of each job, and a resource server reads its name
// and its commit from GitHub by this id.
type CIRun struct {
	// Repository is <owner>/<name>, the repository the run belongs to.
	Repository string `json:"repository"`
	// WorkflowRef is the token's job_workflow_ref, <owner>/<name>/<workflow path>@refs/heads/<branch>,
	// which JobWorkflowPath reads the path out of: the workflow file the job is written in, at the
	// branch the result entry takes it at, the repository's default branch
	// (the github provider's ResultEntry.WorkflowRef). It is not the token's workflow_ref claim, the
	// workflow the run entered through, which for a run on any other branch is a workflow of that
	// branch that calls this one. Its path is the one the run's session and principal name.
	WorkflowRef string `json:"workflow_ref"`
	// JobWorkflowSHA is the token's job_workflow_sha: the commit of WorkflowRef's file that the job
	// ran, the copy a reader reads to know the file's jobs. For a run on any other branch than
	// WorkflowRef's it is not SHA, the commit the run tested, whose copy of the file is the
	// branch's own: a push to the branch may change it, and none of its jobs ran.
	JobWorkflowSHA string `json:"job_workflow_sha"`
	// Ref is the git ref the run is on, such as refs/heads/main.
	Ref string `json:"ref"`
	// SHA is the commit the run was started for.
	SHA string `json:"sha"`
	// EventName is the event that started the run, such as push.
	EventName string `json:"event_name"`
	// RunID is the workflow run.
	RunID string `json:"run_id"`
	// RunAttempt is which attempt of that run the token was minted in, from 1.
	RunAttempt string `json:"run_attempt"`
	// RunnerEnvironment is github-hosted or self-hosted, as GitHub names the runner.
	RunnerEnvironment string `json:"runner_environment"`
	// CheckRunID is the check run of the job the token was minted in.
	CheckRunID string `json:"check_run_id"`
}

// ClaimCI is the claim a result entry's token, and the result grant its trade wrote, carry the run
// under: the JSON object CIRun declares. It is written beside the results scope alone and is absent
// from every other token, which no run minted.
const ClaimCI = "ci"

// CIRunOf is the run a stored row carries under ClaimCI, read back through the one declaration it
// was written with (CIRun), and nil for a row that carries none. The store hands a row's claims
// back as the JSON object it wrote, so the claim is decoded the way it was encoded rather than
// read field by field under names spelled a second time. A claim that is no such object is an
// error: each caller says what that means for it (introspection answers the broker's failure, a
// proxy line names no check run).
func CIRunOf(claim any) (*CIRun, error) {
	if claim == nil {
		return nil, nil
	}
	raw, err := json.Marshal(claim)
	if err != nil {
		return nil, fmt.Errorf("encode the %s claim: %w", ClaimCI, err)
	}
	var run CIRun
	if err := json.Unmarshal(raw, &run); err != nil {
		return nil, fmt.Errorf("the %s claim is not a run: %w", ClaimCI, err)
	}
	return &run, nil
}

// Run is a CIRun read whole by ParseCIRun: each field in the form the broker mints it in, the
// path of the job's workflow file read out of its workflow_ref, and its three numbers read as
// numbers, each held once. It is the one validated form of a run, which every reader takes its
// fields from rather than parsing the strings again.
type Run struct {
	// Repository, WorkflowRef, JobWorkflowSHA, Ref, SHA, EventName and RunnerEnvironment are the
	// run's fields of those names as its token's claims spell them (CIRun).
	Repository, WorkflowRef, JobWorkflowSHA, Ref, SHA, EventName, RunnerEnvironment string
	// Workflow is the path, inside the repository, of the workflow file the job is written in
	// (JobWorkflowPath).
	Workflow string
	// ID, Attempt and CheckRun are CIRun's RunID, RunAttempt and CheckRunID read as numbers: each
	// positive, and no larger than a resource server's bigint. A reader that writes one as text
	// writes it in decimal (strconv.FormatInt), the one spelling ParseCIRun reads.
	ID, Attempt, CheckRun int64
}

// ParseCIRun reads run whole, or refuses it naming the claim of the run's GitHub token whose
// field is not in its form, as "<claim> claim is not <form>": the repository, the ref, the event
// and the runner environment set; the job_workflow_ref one JobWorkflowPath reads under the
// repository; the commit and the commit of the job's workflow file each 40 lowercase hex digits;
// and the run, the attempt and the check run each a positive decimal number that a signed 64-bit
// integer holds, written as GitHub writes them: no sign and no leading zero, so one number has one
// spelling.
func ParseCIRun(run CIRun) (Run, error) {
	for _, field := range []struct{ claim, value string }{
		{"repository", run.Repository}, {"ref", run.Ref}, {"event_name", run.EventName},
		{"runner_environment", run.RunnerEnvironment},
	} {
		if field.value == "" {
			return Run{}, fmt.Errorf("%s claim is not a non-empty string", field.claim)
		}
	}
	workflow, ok := JobWorkflowPath(run.WorkflowRef, run.Repository)
	if !ok {
		return Run{}, fmt.Errorf("job_workflow_ref claim %s is not %s/<path>@refs/heads/<branch>: its repository, the path of the workflow file the job is written in and the branch it is taken at", run.WorkflowRef, run.Repository)
	}
	for _, field := range []struct{ claim, value string }{{"sha", run.SHA}, {"job_workflow_sha", run.JobWorkflowSHA}} {
		if !isCommit(field.value) {
			return Run{}, fmt.Errorf("%s claim is not 40 lowercase hex digits", field.claim)
		}
	}
	read := Run{
		Repository: run.Repository, WorkflowRef: run.WorkflowRef, JobWorkflowSHA: run.JobWorkflowSHA, Ref: run.Ref,
		SHA: run.SHA, EventName: run.EventName, RunnerEnvironment: run.RunnerEnvironment, Workflow: workflow,
	}
	for _, field := range []struct {
		claim, value string
		into         *int64
	}{
		{"run_id", run.RunID, &read.ID}, {"run_attempt", run.RunAttempt, &read.Attempt},
		{"check_run_id", run.CheckRunID, &read.CheckRun},
	} {
		number, ok := positiveDecimal(field.value)
		if !ok {
			return Run{}, fmt.Errorf("%s claim is not a positive decimal number a signed 64-bit integer holds", field.claim)
		}
		*field.into = number
	}
	return read, nil
}

// isCommit reports whether text is a commit as a run names it: 40 lowercase hex digits.
func isCommit(text string) bool {
	if len(text) != 40 {
		return false
	}
	for i := range len(text) {
		if c := text[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// positiveDecimal is text read as a positive decimal number with no sign and no leading zero,
// and whether it is one that a signed 64-bit integer holds.
func positiveDecimal(text string) (int64, bool) {
	if text == "" || text[0] < '1' || text[0] > '9' {
		return 0, false
	}
	for i := range len(text) {
		if text[i] < '0' || text[i] > '9' {
			return 0, false
		}
	}
	number, err := strconv.ParseInt(text, 10, 64)
	return number, err == nil
}

// WorkflowPath is the path, inside repository, of the workflow file that a run's workflow_ref
// names. GitHub writes workflow_ref as "<repository>/<path>@<ref>", where ref is the run's own ref
// claim. A workflow file's name and a branch's name can each hold an "@", so no cut at an "@"
// reads the path: it is what is left once the prefix "<repository>/" and the suffix "@<ref>" are
// removed. It answers false for a workflow_ref that does not start with that prefix, does not end
// with that suffix, or holds no path between them. The broker reads a run's workflow with it
// (the github identity provider's Decide).
func WorkflowPath(workflowRef, repository, ref string) (string, bool) {
	prefix, suffix := repository+"/", "@"+ref
	if len(workflowRef) <= len(prefix)+len(suffix) ||
		workflowRef[:len(prefix)] != prefix || workflowRef[len(workflowRef)-len(suffix):] != suffix {
		return "", false
	}
	return workflowRef[len(prefix) : len(workflowRef)-len(suffix)], true
}

// JobBranchMark is what a job_workflow_ref holds between the path of the job's workflow file and
// the name of the branch a result entry takes that file at. JobWorkflowPath cuts the path at the
// last one, and the broker refuses an entry whose branch's name holds one
// (the github provider's CheckWorkflowRef), so both read the one mark.
const JobBranchMark = "@refs/heads/"

// JobWorkflowPath is the path, inside repository, of the workflow file that the job_workflow_ref
// of a result entry's run names, "<repository>/<path>@refs/heads/<branch>": the file at the branch
// the entry takes it at (the github provider's ResultEntry.WorkflowRef). That branch is not the run's
// ref, so no suffix the run names ends the path: the path is what lies between the prefix
// "<repository>/" and the last "@refs/heads/". A workflow file's name may hold "@refs/heads/", and
// the branch's name holds none (the github provider's CheckWorkflowRef), so the last one begins the ref. It
// answers false for a job_workflow_ref that does not start with that prefix, holds no
// "@refs/heads/" after it, or holds no path or no branch's name around the last. Every reader of
// a results token's run reads the path with it through ParseCIRun (Run.Workflow), Dispatch the
// principal it stores on a result among them, so the identity on a result is the one the broker
// authenticated.
func JobWorkflowPath(jobWorkflowRef, repository string) (string, bool) {
	rest, ok := strings.CutPrefix(jobWorkflowRef, repository+"/")
	if !ok {
		return "", false
	}
	at := strings.LastIndex(rest, JobBranchMark)
	if at <= 0 || at+len(JobBranchMark) == len(rest) {
		return "", false
	}
	return rest[:at], true
}

// ResultPrincipal is the principal a result entry's run writes under: workflow-results:, the
// repository and the path of the workflow file the job is written in (JobWorkflowPath), one
// holder for every run of the workflow whatever its ref. The broker spells it so
// (the github identity provider's Decide), and Dispatch stores it as the recorder of a result, so the two spell
// one string with one definition.
func ResultPrincipal(repository, workflow string) string {
	return "workflow-results:" + repository + "/" + workflow
}

// TokenNotActiveCode is the code of the 401 a resource server answers a token the broker no
// longer holds as live with (unknown, revoked or expired): Dispatch's (internal/dispatch/api) and
// the Envoy listener's (cmd/listener's refuseBrokerToken). The Go token transport drops the token
// it presented on it and trades again (internal/cipherclient's tokenTransport). Dispatch's code
// table spells it again (apicode.BrokerTokenNotActive, internal/dispatch/api/apicode), and so do
// the TypeScript clients (packages/envoy-client/src/dispatch-http.ts, tokenNotLive), so the three
// spellings change together.
const TokenNotActiveCode = "BROKER_TOKEN_NOT_ACTIVE"

// MaxProjects is the most projects one token names.
const MaxProjects = 16

// projectKey is a whole project key, the one rule Dispatch creates keys by.
var projectKey = regexp.MustCompile(contracts.ProjectKeyPattern)

// ParseProjects reads a list of projects as the exchange's form parameter, the stored claim and
// AGENT_SECRETS_PROJECTS all spell it: project keys separated by white space. It answers the keys
// sorted, each once, and nil for a blank list. A key that is not a project key, a key named twice
// and a list of more than MaxProjects are refused, naming the rule, so a list that is not one is
// never read as some part of it.
func ParseProjects(raw string) ([]string, error) {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return nil, nil
	}
	if len(fields) > MaxProjects {
		return nil, fmt.Errorf("%d projects are named, and a token names at most %d", len(fields), MaxProjects)
	}
	for _, key := range fields {
		if !projectKey.MatchString(key) {
			return nil, fmt.Errorf("%q is not a project key: %s", key, contracts.ProjectKeyRule)
		}
	}
	slices.Sort(fields)
	for i := 1; i < len(fields); i++ {
		if fields[i] == fields[i-1] {
			return nil, fmt.Errorf("%s is named twice, and a list names each project once", fields[i])
		}
	}
	return fields, nil
}

// ValidProjects holds a list to exactly what ParseProjects answers: at most MaxProjects project
// keys, sorted, each once. It is how a reader of a list it did not parse itself — an
// introspection answer — refuses one no exchange could have minted.
func ValidProjects(projects []string) error {
	if len(projects) > MaxProjects {
		return fmt.Errorf("%d projects are named, and a token names at most %d", len(projects), MaxProjects)
	}
	for i, key := range projects {
		if !projectKey.MatchString(key) {
			return fmt.Errorf("%q is not a project key: %s", key, contracts.ProjectKeyRule)
		}
		if i > 0 && key <= projects[i-1] {
			return fmt.Errorf("the projects %q and %q are not sorted and named once each", projects[i-1], key)
		}
	}
	return nil
}

// JoinProjects is a list in its stored and wire spelling: the keys separated by one space, and
// the empty string for none. ParseProjects reads it back to the same list.
func JoinProjects(projects []string) string { return strings.Join(projects, " ") }

// NotHeldUntilPassed is Introspection.NotHeldUntil for a person whose not-held answer the broker's
// hold gate judged past its deadline: Unix second 1, which every reader's clock is past, so each
// refuses the token as a deadline passed. The gate judges the deadline by its own clock, or as
// passed whatever its clock says when it equals Dispatch's as_of (Dispatch's unavailable answer),
// so the deadline itself could still lie ahead of a reader whose clock is behind.
const NotHeldUntilPassed int64 = 1

// Introspection is what the broker knows about one of its access tokens: the RFC 7662 answer the
// broker's introspection route serialises and a resource server reads a presented token back
// through (internal/ciphertoken). The broker's tokens are opaque, so everything here comes from
// the rows the broker stores rather than from the token's own bytes — the token's, and for its
// account the row of the credential behind it — and a token the broker has revoked or let expire
// is simply not live.
//
// The JSON names are RFC 7662's where it has one and the broker's own where it does not; the
// route serialises this struct and adds no field of its own. Both ends read this one declaration,
// so a field added here reaches each of them and the compiler holds them together.
type Introspection struct {
	// Active is whether the token is live: one of the broker's access tokens, not revoked, not
	// expired. Everything else is set only when it is.
	Active bool `json:"active"`
	// Session is the session the token's writes are recorded as.
	Session string `json:"session,omitempty"`
	// Person is the person the session acts for.
	Person string `json:"person,omitempty"`
	// Service is the service a token that names no person was minted for: the fleet its machine
	// belongs to, as BROKER_VM_SERVICES names it, the service a read entry names
	// (BROKER_EXCHANGE_READ_ACCOUNTS), the account of a BROKER_EXCHANGE_ACCOUNTS entry naming no
	// person (system:serviceaccount:<namespace>:<name>), which that token acts as, or, for a job's
	// token, the identity its job entry lists: a pod's Kubernetes service account
	// (system:serviceaccount:<namespace>:<name>), a workflow (<repository>/<workflow path>@<ref>)
	// or a Google account's address. A token names a person or a service and never both, so a
	// reader that records who is answerable for a write reads Person, or this where Person is
	// empty, and one that decides what a machine or a job may reach reads this.
	Service string `json:"service,omitempty"`
	// Machine is the machine a person signed in on acted through: the Google account of the
	// actor token the exchange was made with, as BROKER_VM_SERVICES lists it. It is set only
	// beside Person, and only for a token a person's sign-in on a machine minted; every other
	// token names no machine. The token's own RFC 8693 'act' claim records the same delegation
	// as the actor token's issuer spells it, which is a Google subject rather than an account,
	// so this is the name a reader can act on.
	Machine string `json:"machine,omitempty"`
	// AccountIssuer is the issuer of the Google account the credential behind a token naming a
	// person records, as oidc.CanonicalIssuer spells it, which the token's trade wrote onto the
	// token when it minted it: for a token a person's sign-in on a machine minted, the issuer of
	// the person's own identity token that made the trade; for a token a machine login's own token
	// was exchanged for, the issuer of the account that approved that login. It is set with
	// AccountSubject or not at all, and is empty for a token naming no person, for one of a login
	// no person's account approved (or an older Dispatch approved), and for one minted before the
	// broker recorded the account on its token. RFC 7662's own `iss` is the token's issuer, which
	// is the broker, so this is named apart from it.
	AccountIssuer string `json:"account_issuer,omitempty"`
	// AccountSubject is that account's `sub`, beside AccountIssuer. RFC 7662's own `sub` is the
	// token's subject, the principal the exchange decided, so this is named apart from it. It is
	// what will let a resource server tell which account a token is, once one reads it: a token
	// whose account no longer holds the person's address is the replaced account's, however its
	// person reads. No reader in this tree reads it yet.
	AccountSubject string `json:"account_subject,omitempty"`
	// Held is whether Dispatch holds the person this token names until they sign in to Dispatch
	// again, or until a refresh confirms them with Google: Google refused their Dispatch sign-in,
	// or no refresh has confirmed them for 24 hours. The broker's introspection writes it, from
	// its hold gate (internal/cipher/hold), for an active token naming a person, as `person` or,
	// for a machine login's own token, as its operator. The Envoy listener reads it
	// (ciphertoken.Caller.Held) after its own checks and refuses the token 401 MEMBERSHIP_HELD;
	// Dispatch will refuse it the same way once it reads it, and does not yet.
	// A held token is still active: a hold revokes nothing, and the token works again once the
	// hold ends. It is false for a token naming no person.
	Held bool `json:"held,omitempty"`
	// NotHeldUntil is when the broker's answer that the person this token names is not held stops
	// being good, in seconds since the epoch, rounded down: the deadline an IAP deployment's
	// Dispatch put on that answer (its not_held_until), which the broker's hold gate serves until
	// and not at (hold.Gate.Decide). The broker's introspection writes it beside a not-held
	// answer that has one. The Envoy listener keeps the answer no later than it
	// (ciphertoken.Caller.NotHeldUntil), and refuses the token as unavailable once it has passed;
	// Dispatch will do the same once it reads it, and does not yet. A
	// not-held answer the gate judged past its deadline is written NotHeldUntilPassed, 1, a moment
	// every reader's clock is past. It is 0, and absent, for a held answer, a token naming no
	// person, and every answer outside IAP.
	NotHeldUntil int64 `json:"not_held_until,omitempty"`
	// CredentialCreatedAt is when the credential behind a token naming a person was made, as Unix
	// seconds from the broker database's own clock: the person's sign-in on a machine, or the
	// machine login the token was exchanged from, not the token's own iat, which a refresh renews.
	// The token's trade wrote it onto the token when it minted it. It is for a resource server
	// that holds a token recording no account to its creation, since one made before the person's
	// account was recorded may be an earlier holder's; no reader in this tree reads it yet. It is
	// 0, and absent, for a token naming no person and for one minted before the broker recorded
	// it.
	CredentialCreatedAt int64 `json:"credential_created_at,omitempty"`
	// ProjectScope is what Projects means: ProjectScopeNamed, ProjectScopePerson,
	// ProjectScopeNone, ProjectScopeResults or ProjectScopePublic, or one of named, person or
	// none narrowed to reading (ProjectScopeReadNamed, ProjectScopeReadPerson,
	// ProjectScopeReadNone), whose Projects mean what its base word's do. A job's token carries
	// ProjectScopeNamed or ProjectScopePublic beside its Service and no Person; a results token
	// carries ProjectScopeResults. A machine login's own token, which no exchange decided for,
	// carries neither this nor Projects.
	ProjectScope string `json:"project_scope,omitempty"`
	// Projects is the token's list of projects: for a ProjectScopeNamed token, the entry's one
	// project, or none for an account entry that names a person and no project or for one that
	// names neither a person nor a project (<account>== of BROKER_EXCHANGE_ACCOUNTS), whose token
	// acts as the account, always one for a job's token, and the one project a restricted
	// member's machine login asked for; for a ProjectScopePerson token, the 0 to MaxProjects
	// projects its trade asked for, each one its person could see then, and none for a token that
	// names a service; for a ProjectScopePublic token, the 0 to MaxProjects private projects its
	// job entry lists, the whole list whatever the trade named; for a ProjectScopeResults token,
	// the one project whose results it may write; for a ProjectScopeNone token, none. Sorted,
	// each once; absent for none.
	Projects []string `json:"projects,omitempty"`
	// Scope is the OAuth scope the token was granted, space-separated as RFC 7662 spells it. An
	// exchanged token holds ScopeRead when a read entry minted it or its trade asked for it, and
	// then ScopePerson beside it ("read person") for a ProjectScopeReadPerson token that names
	// its person; ScopeResults when a result entry minted it; ScopeLegionStatus when a Legion
	// daemon's own entry minted it and its trade did not ask for ScopeRead. A
	// ProjectScopeConsented token holds the ConsentableScopes its person approved, sorted, none or
	// more. The token the broker mints for a person's approve grant holds ScopeApprove alone.
	// A confirmed box sign-in's ordinary exchange holds "person approve".
	// Every other exchanged token holds no scope, and a machine login's own token holds Scope.
	Scope string `json:"scope,omitempty"`
	// CI is the run a result entry's token was minted for. It is set exactly beside
	// ProjectScopeResults, and absent from every other token.
	CI *CIRun `json:"ci,omitempty"`
	// SignIn is the Dispatch sign-in a ProjectScopeConsented token was traded from: the id of the
	// launcher credential its person's approval minted, which the token's own row records
	// (ExtraCredentialID) and every refresh of the sign-in keeps. It is set beside that project
	// scope alone and absent from every other token. A verifier builds the token's principal from
	// it and Person (ConsentedPrincipal), which is what keeps two sign-ins of one person two
	// principals, and refuses a consented answer that names none. A verifier of a build before
	// this member refuses every consented token as an unknown project scope, so no earlier reader
	// meets it.
	SignIn string `json:"sign_in,omitempty"`
	// AsOf is the token's cut: the past time a narrowed token reads at, which its trade asked for
	// (FormAsOf), in UTC to the microsecond (2006-01-02T15:04:05.000000Z). Only a token of one of
	// the three narrowed project scopes carries one, and it is absent with no cut.
	AsOf string `json:"as_of,omitempty"`
	// ExpiresAt is when the token expires, in seconds since the epoch (RFC 7662's 'exp'), so a
	// caller that remembers an affirmative answer can keep it no longer than the token lives.
	ExpiresAt int64 `json:"exp,omitempty"`
	// ClientID is the OAuth client the token was issued to.
	ClientID string `json:"client_id,omitempty"`
	// Thumbprint is the JWK thumbprint of the key the token is DPoP-bound to (RFC 9449's 'jkt').
	// It is what makes a stolen token useless: whoever reads this answer checks the caller's
	// proof against it.
	Thumbprint string `json:"jkt,omitempty"`
}
