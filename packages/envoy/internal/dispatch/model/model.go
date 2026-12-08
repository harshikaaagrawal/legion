// Package model defines Dispatch's persisted and wire entities.
package model

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/sjawhar/envoy/internal/cipher/oauthwire"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/text"
	"github.com/sjawhar/envoy/internal/fold"
)

// The OAuth scopes a credential can hold. ScopePerson is "this credential acts as its person",
// which every route a person reaches through the dashboard requires; ScopeApprove is the right to
// settle what a person settles — an approval, an ask's answer — which no credential holds without
// ScopePerson, since a credential that does not act as its person has nobody to approve for.
const (
	ScopePerson  = "person"
	ScopeApprove = "approve"
	// ScopeP0 is the right to make work P0. Setting an issue's own priority to 0 needs it unless
	// that priority is already 0. A move under another parent or a clear of the issue's own
	// priority needs it if the issue, or a descendant that inherits its priority, goes to P0
	// (api's decidePatchP0). A detach never makes an issue P0.
	// A new issue with no priority of its own under a parent that reads P0 needs the scope too,
	// unless the writer's session is that parent's architect (api's refuseNewChildP0WithoutScope).
	// A broker credential that proves the controller session of the written issue's project can
	// make these P0 writes without the scope, subject to the credential's project restriction.
	// A person's own sign-in holds it. A personal token holds it only where its maker
	// gave it, and a Dispatch sign-in's broker token only where its person ticked it.
	ScopeP0 = "p0"
)

// ScopeLegionStatus is the OAuth scope of a Legion daemon's own broker token. Where
// DISPATCH_LEGION_STATUS_SCOPE is on, a credential needs it or ScopePerson to write a Legion
// issue's status, to take the legion label off an issue, or to move a Legion issue out from
// under every labelled issue, but for the status write of the architect of an issue above
// (api's legion_status_scope.go). The secrets broker grants it to the daemon's token alone, and
// Dispatch reads it from the broker's answer (brokerTokenActor).
//
// It is not in Scopes, and it must stay out. The browser's credential and the words a personal
// token's scopes may hold both read Scopes, and neither may hold this scope: it is the daemon's
// broker token's alone. A person-scoped broker token holds ScopePerson alone
// (brokerPersonScopes), except a confirmed box sign-in and the approve-only token, which hold
// ScopePerson and ScopeApprove (brokerSignInApproveScopes and brokerApproveOnlyScopes). A Dispatch
// sign-in's token holds the ones of ScopePerson and ScopeP0
// its person approved, never this scope either. DISPATCH_SCOPES in @legion/contracts and the
// check on agent_tokens.scopes do not name it either, so no personal token can hold it. The word
// is the broker's own (oauthwire), so the scope the broker grants and the one Dispatch reads are
// one string.
const ScopeLegionStatus = oauthwire.ScopeLegionStatus

// Scopes is every OAuth scope a person's own credential can hold (ScopeLegionStatus is not one),
// in the order a credential holding all of them carries them: the whole set a person's browser
// sign-in holds, ScopeP0 among it. A personal token holds the set its row names, which may leave
// any of them out, and a mint that names none gives every scope its maker holds but ScopeP0 (api's
// callerScopes). Read it, never write it — every such credential shares this one slice, as every
// surface shares DISPATCH_SCOPES in @legion/contracts.
var Scopes = []string{ScopePerson, ScopeApprove, ScopeP0}

// ScopeRead is the word that marks a read-only credential. GET /api/v1/whoami and GET /api/v2/me
// list it among such a credential's scopes, and a read-only personal token's set holds it: POST
// /api/v1/me/agent-tokens and POST /api/v2/me/agent-tokens take it as a mint word and keep it in
// agent_read_tokens.scopes, the token lists name it, and PATCH /api/v1/me/agent-tokens/{id} and
// PATCH /api/v2/me/agent-tokens/{id} refuse it. No credential holds it as a scope:
// Credential.ReadOnly marks the credential, Credential.Scopes never carries the word, and no route
// requires it, so no recorded act names it either.
const ScopeRead = "read"

// ActorAct names the agent that acted when a credential acted for its person, so a write records
// which credential made it and not only whom it was made for: Session is the session a
// broker-issued token proved, TokenID and TokenName the personal token presented, and Scopes the
// scopes of Scopes that credential holds (api's actScopes: a Legion daemon's ScopeLegionStatus is
// never recorded). A browser's cookie is the person themselves acting, so it names
// no agent and carries none of this.
//
// Scopes is a snapshot of the credential as it stood at the act, and is never read back from the
// token: a person who narrows a token afterwards narrows what it may do next, and must not
// retroactively un-approve what it approved while it held approve (docs.carryVerdict reads these
// scopes to decide whether an answer can carry an approval).
//
// SessionProven says the credential itself proved Session - a broker-issued token's own session -
// rather than the request naming it (a personal token's `?session=` or body actor). Absent means
// Dispatch did not see the credential prove it, which is also every act recorded before the mark.
type ActorAct struct {
	Session       string   `json:"session,omitempty"`
	SessionProven bool     `json:"session_proven,omitempty"`
	TokenID       string   `json:"token_id,omitempty"`
	TokenName     string   `json:"token_name,omitempty"`
	Scopes        []string `json:"scopes,omitempty"`
}

// Holds reports whether the act was made under one scope, as Credential.Holds reports it of the
// live credential. A nil act is the person themselves acting, who holds every scope, so it holds
// each one: a reader asking "was this act allowed to approve" must read a browser's answer as
// allowed.
func (a *ActorAct) Holds(scope string) bool {
	return a == nil || slices.Contains(a.Scopes, scope)
}

// Credential is the request's credential as optionalActor resolved it: the scopes it holds, the
// agent it names, what a broker-issued token's project scope lets it write, and whether it may
// only read. A pointer, so Actor stays comparable with ==, which this package's callers and its
// tests rely on.
type Credential struct {
	// Scopes are the OAuth scopes the credential holds, any of ScopePerson, ScopeApprove and
	// ScopeP0: a browser holds all three, and a personal token the set its row names, which may be
	// none. A broker-issued token acting for its person holds ScopePerson alone
	// (brokerPersonScopes), except a confirmed box sign-in or an approve-only token, which hold
	// ScopePerson and ScopeApprove, and a Dispatch sign-in's token, which holds the ones of
	// ScopePerson and ScopeP0 its person approved, possibly none (ciphertoken.Caller.Consented);
	// no other broker-issued token holds ScopeP0. A named broker token (one the secrets broker
	// scoped to a project) holds ScopeLegionStatus alone where the broker granted it, which the
	// broker does for a Legion daemon's own token only (brokerTokenActor). No credential holds
	// ScopeLegionStatus beside ScopePerson.
	Scopes []string
	// Session is the session a broker-issued token proved, and is empty for every other
	// credential, none of which proves one.
	Session string
	// TokenID and TokenName name a personal token, and are empty for every other credential.
	TokenID   string
	TokenName string
	// ReadOnly is a credential that may only read. Two credentials set it: a broker-issued token
	// its verifier decided is read-only (ciphertoken.Caller.ReadOnly), which the secrets broker
	// minted from a read entry or narrowed to reading because its trade asked for read; and a
	// read-only personal token, a row of agent_read_tokens, which a person made holding read
	// alone or beside person (personalTokenActor in internal/dispatch/api). Dispatch answers it
	// 403 READ_ONLY_TOKEN on every route it does not serve such a token on (refuseLimitedToken),
	// before anything else the route does. The scope itself is not among Scopes: those are what a
	// route can require of a credential, and read meets no route's requirement; it narrows what
	// this credential may call rather than widening it. whoami lists it as ScopeRead after
	// Scopes. False for every other credential: a cookie, the deployment's shared token, a
	// service-account token, and a broker-issued or personal token that may write.
	ReadOnly bool
	// ApproveOnly is a broker-issued token that holds only the scope approve
	// (ciphertoken.ScopeApprove) beside the project scope person: the token the secrets broker
	// mints for a person's approve grant, binds to its own pod's key and spends through its proxy,
	// never released. It acts as its person with ScopePerson and ScopeApprove, never ScopeP0
	// (brokerApproveOnlyScopes), and Dispatch serves it on the routes whose declaration states
	// ApproveOnly (api's routeDecl.ApproveOnly) alone, answering it 403 APPROVE_ONLY_TOKEN on every
	// other (refuseLimitedToken), before anything else the route does. False for every other
	// credential.
	ApproveOnly bool
	// SignInApprove marks a box sign-in's broker token that holds approve, not the broker's
	// approve-only proxy token. It cannot create or approve credentials.
	SignInApprove bool
	// Cut is the past time a read-only credential reads at (ciphertoken.Caller.Cut), in UTC, and
	// the zero time for a credential that names no cut. Only a read-only credential carries one.
	Cut time.Time
	// ProjectScope is a broker-issued token's `project_scope` as the broker answered it, read as
	// its base word (ciphertoken.Caller.ProjectScope): `named`, a token an operator's entry
	// mapped to its one project, or to none for an account entry that names a person and no
	// project or neither; `person`, a token held to no one project, a person's own or a
	// machine's nobody signed in on; `none`, the read entry's token's; `public`, a job's token
	// that names no one project, which writes wherever a token naming no project may, since no
	// write check reads its list (Projects) at this release; or `results`, a results token's,
	// which carries ResultsOnly and CI. A token narrowed to reading carries the word it narrows,
	// with ReadOnly beside it. Empty for every other credential. A broker-issued token that names
	// a service and no person writes only under `named` or `public` — a job's two shapes, and
	// under `named` an account entry's naming no person, whose writes are recorded under its
	// account — and is refused every write under any other (writeNeedsASignedInPerson).
	ProjectScope string
	// Principal is who a broker-issued token acts for, in the form that names its kind and scope
	// (ciphertoken.Caller.Principal): the one the Envoy listener records a registration on that
	// token as, which a successor's reply is held to (api's callerPrincipal and
	// actsForSuccessorPrincipal). Empty for every other credential.
	Principal string
	// Projects is the credential's list, sorted: a broker token's ciphertoken.Caller.Projects, and
	// nil for every other credential until a later slice sets a personal token's
	// agent_tokens.projects. Empty is a credential that names none. What a list decides is
	// access.CredentialCovers': for a full member's credential, and one that names no person, only
	// which private projects it reaches; for a restricted member's, every project it reaches.
	Projects []string
	// ResultsOnly is a broker-issued token that writes only the results of its project's spec
	// checks (ciphertoken.ScopeResults): one the secrets broker minted from a result entry for one
	// CI run, naming a person, one project and the run. The person stays inside the server: a
	// result, an answer and the access log name the run (SpecCheckRecorder). Dispatch serves it on
	// the routes whose declaration states ResultsScope (api's routeDecl.ResultsScope) alone and
	// answers it 403 RESULTS_ONLY_TOKEN on every other (refuseLimitedToken), before anything else
	// the route does. False for every other credential.
	ResultsOnly bool
	// CI is the run a ResultsOnly credential was minted for, read whole by the verifier
	// (ciphertoken.Caller.CI, oauthwire.ParseCIRun): what that credential writes is held to the
	// run's commit, repository and check run, and its stored columns come from this one reading.
	// Nil for every other credential.
	CI *oauthwire.Run
}

// Holds reports whether the credential holds one scope. A nil Credential holds none, so a
// caller that resolved to no credential at all is refused by the same test.
func (c *Credential) Holds(scope string) bool {
	return c != nil && slices.Contains(c.Scopes, scope)
}

// browserCredential is a person's own cookie: it holds every scope and names no agent that acted
// for them. Every browser caller shares this one value, on the dashboard's hottest path, so nothing
// writes it or appends to its Scopes.
var browserCredential = &Credential{Scopes: Scopes}

// BrowserActor is the caller a person's signed-in browser is: the person, with the cookie's
// credential, so access.Resolve, which reads the credential, reads it as the browser it is. A later
// slice builds the caller of every reader of a cookie here: api's optionalActor, the GitHub proxy
// and the document socket.
func BrowserActor(login string) Actor {
	return Actor{Kind: "user", ID: login, Credential: browserCredential}
}

// Actor identifies the user or agent session that caused a change. Service is
// the verified Kubernetes subject of the projected service-account token a
// session authenticated with ("system:serviceaccount:<namespace>:<name>"), set
// by the server from the token and never from a request body. Project is the
// one project key a broker-issued access token names, set by the server from
// that token and never from a request body. It is nil for every other
// credential and for a token whose scope names no single project. A token that
// names a project writes every project's objects that a credential naming none
// may write, a private project it does not name excepted. A target that
// resolves to no project or to nothing is refused it (api/project_scope.go).
type Actor struct {
	Kind    string       `json:"kind"`
	ID      string       `json:"id"`
	Origin  *ActorOrigin `json:"origin,omitempty"`
	Owner   *string      `json:"owner,omitempty"`
	Service *string      `json:"service,omitempty"`
	Project *string      `json:"project,omitempty"`
	// Act names the agent that made this act for the person, and is set only where a
	// credential acted as its person (actingPerson). A browser's act carries none, and so
	// does an agent's own write on a route that always took tokens, which is recorded as the
	// session it always was.
	Act *ActorAct `json:"act,omitempty"`
	// Proven says a credential itself proved Kind and ID: a browser's cookie its person, a
	// broker-issued token its session, and actingPerson's person. It is set by the server and
	// never read from a request body. An actor whose ID the body named - under the shared agent
	// token, a personal token or a service-account token, none of which proves a session -
	// carries none, and neither does any row recorded before the mark existed, so a reader that
	// counts only proven writers counts no claimed one. A row Dispatch derives from an earlier
	// write carries that write's actor, and so its mark, whatever credential the request that
	// derives it presented: an approval a new version carries (docs.writeCarriedReview) and the
	// answer it gives the open approval request name the person whose review it carries, proven
	// when that review's credential proved them, even when the request that wrote the version
	// proved nobody. The author rule reads it (graphstore's provedAuthor and AuthorIsSQL): a
	// session that names no person is its own author only where its actor is Proven.
	Proven bool `json:"proven,omitempty"`
	// Credential is what authenticated the request: the OAuth scopes it holds and how it names
	// the agent behind it. It is a fact of the request and never of the record, so it is not
	// serialised; the scope gate and actingPerson read it, actingPerson copies what it needs
	// onto Act, and Recorded drops it from the actor a handler writes and compares.
	Credential *Credential `json:"-"`
	// Viewer is what the caller may see, as access.Resolve answered it for this request: a
	// fact of the request, like Credential, so it is never serialised. Recorded drops it and
	// Reader keeps it.
	Viewer *Viewer `json:"-"`
}

// Recorded is the actor as a write records it: the request's credential and viewer dropped. A
// stored actor is decoded from JSON, which carries neither, so neither ever reaches a row.
// Dispatch decides "the same writer" by kind and id (SameAs) and "the same credential" by those
// and the names a credential carries (SameCredential); the one == left that decides anything is
// the document rooms' lost-write notice (docs/lostedit.go), so an actor handed to the document
// service must carry none. The store's writer compares recorded actors with == only to reuse one
// encoding of a writer across the rows a write binds (graphstore.writerEncoder), and two equal
// recorded actors encode alike. actorFrom drops it here, bearerSessionActor builds a session
// actor without it, and actingPerson answers the person with its Act alone. The handlers that
// record optionalActor's own actor for a browser caller (messages.go, message_delivery.go,
// comment_delivery.go, issue_claim.go) keep the cookie's credential in memory and hand that actor
// to no document write. A layer that needs the request's own credential reads it from
// optionalActor (callerHoldsScope). Proven is a fact of the record and stays.
func (a Actor) Recorded() Actor {
	a.Credential = nil
	a.Viewer = nil
	return a
}

// Reader is the actor as a read binds it: the request's credential dropped, as Recorded drops
// it, and its viewer kept, because what a read may answer is the viewer's to decide.
func (a Actor) Reader() Actor {
	a.Credential = nil
	return a
}

// MemberKind is how a person belongs to the deployment: a full member signed in under the
// sign-in domain, and a restricted member signed in because a project's access list names them.
// MemberNone is a login no `people` row holds.
type MemberKind string

const (
	MemberNone       MemberKind = ""
	MemberFull       MemberKind = "full"
	MemberRestricted MemberKind = "restricted"
)

// Viewer is what one caller may see, resolved once a request (access.Resolve). Sees is every
// project it sees, sorted. Open is a viewer that is not a restricted member: it reads every row
// that belongs to no project, as every caller did before projects could be private, whatever its
// credential lists, since a list decides only which private projects a full member's credential
// sees. All is ServerViewer alone. AnyPrivate is whether the deployment holds a private project at
// all. Lists is the credential's own list of projects (Credential.Projects) as its caller is told
// it - every credential's but a broker token's, whose list is answered only while some project is
// private or its person is a restricted member, as before projects could be private - and nil
// otherwise: which projects it would see were its person to see them, which tells a read whether
// the credential read a project before a change took it away. A later slice's whoami answers it.
type Viewer struct {
	Person, Session string
	Restricted      bool
	Open            bool
	All             bool
	Sees            []string
	AnyPrivate      bool
	Lists           []string
}

// ServerViewer is the server's own read of content that belongs to one owner, which each of its
// uses gates per viewer where it leaves the server: it sees every project and every party.
var ServerViewer = &Viewer{Open: true, All: true}

// ServerReader is the server's own reader: an actor that proves no author and carries
// ServerViewer, for a read the server makes for itself rather than for a caller.
var ServerReader = Actor{Viewer: ServerViewer}

// SameAs reports whether two actors are the same writer: one session id, or one human login.
// Dispatch compares actors in this way wherever it has to decide "is this the same session" — a
// claim's holder against a caller, and an event's actor against the claimant it names. Where
// the credential itself must be told apart rather than the writer, SameCredential compares the
// names too.
//
// A person's id is compared in its canonical form (sameLogin), on both sides: a stored login may
// keep the case an earlier build wrote it in, and no backfill rewrites it, so a comment stored
// under "Alice" is alice's still. Every other kind's id - a session's, a system writer's - is no
// login, and is compared byte for byte.
func (a Actor) SameAs(other Actor) bool {
	if a.Kind != other.Kind {
		return false
	}
	if a.Kind == "user" {
		return sameLogin(a.ID, other.ID)
	}
	return a.ID == other.ID
}

// SameCredential reports whether two actors are the one credential: the kind and the id SameAs
// compares, and the person and the workload a credential names besides them. It is what a
// caller compares by when SameAs cannot tell two credentials apart, because three of the
// credentials Dispatch admits carry no id at all - a personal token is {Kind: "session", ID:
// "", Owner: &owner} (api/agent_tokens.go), the deployment's shared token is {}, and a pod's
// service-account token is {Service: &subject}. Under SameAs any two personal tokens are one
// writer, whoever owns them, and the shared token is every pod's token.
//
// Owner is a person's login, and is compared in its canonical form (sameLogin) on both sides,
// as SameAs compares a person's id: a stored owner may keep the case an earlier build wrote it
// in, so a going run asked under "Dana@Example.COM" is the run of the token whose owner now reads
// dana@example.com. Service is a workload's subject, no login, and is compared byte for byte.
//
// Origin, Project, Act and Proven are not compared: they say where a write came from, who it acted
// for and whether its credential proved its id, which two requests of one credential differ in,
// so comparing them would call one credential two.
func (a Actor) SameCredential(other Actor) bool {
	return a.SameAs(other) && sameActorName(a.Owner, other.Owner, sameLogin) && sameActorName(a.Service, other.Service, sameName)
}

// sameActorName compares one optional name of two actors: both unset, or both set and the same
// name as same compares them.
func sameActorName(left, right *string, same func(left, right string) bool) bool {
	if left == nil || right == nil {
		return left == right
	}
	return same(*left, *right)
}

// sameLogin reports whether two logins name one person: each is read in its canonical form
// (CanonicalLogin), so two spellings that differ only in the case of their ASCII letters or in
// the white space around them are one login.
func sameLogin(left, right string) bool {
	return CanonicalLogin(left) == CanonicalLogin(right)
}

// sameName reports whether two names are the one name, byte for byte.
func sameName(left, right string) bool {
	return left == right
}

// CanonicalLogin is the stored form of a person's email: trimmed, with its ASCII letters lowered
// and nothing else folded (fold.Login, the one spelling of that rule, which the broker's
// record.CanonicalLogin reads too), the form the identity implementations name a person by and
// the people table holds.
func CanonicalLogin(login string) string {
	return fold.Login(login)
}

// ActorOrigin describes the client environment of a session actor.
type ActorOrigin struct {
	Host         string `json:"host,omitempty"`
	Machine      string `json:"machine,omitempty"`
	Cwd          string `json:"cwd,omitempty"`
	Tmux         string `json:"tmux,omitempty"`
	Pane         string `json:"pane,omitempty"`
	SessionTitle string `json:"session_title,omitempty"`
}

// AgentToken is the safely displayable metadata for a human-owned agent token. Scopes is the
// OAuth scopes the token holds, the set its bearer may act within.
type AgentToken struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	Prefix     string     `json:"prefix"`
	Scopes     []string   `json:"scopes"`
	CreatedAt  time.Time  `json:"created_at"`
	LastUsedAt *time.Time `json:"last_used_at"`
	RevokedAt  *time.Time `json:"revoked_at"`
}

// Anchor identifies a document mark at a particular named version.
type Anchor struct {
	ArtifactID string  `json:"artifact_id"`
	BlockID    *string `json:"block_id"`
	MarkID     string  `json:"mark_id"`
	Version    int     `json:"version"`
	Quote      string  `json:"quote"`
	Orphaned   bool    `json:"orphaned"`
}

// DecodeAnchor decodes a stored anchor row, reading artifact_id only where the stored value is a
// JSON string. No release writes a non-string artifact_id - the server writes a document's id,
// which is text - but a row an earlier release wrote could hold one, and a read of such a row
// must answer the ask or comment it belongs to rather than 500 for the whole route, which
// decoding a number into ArtifactID's string field would. Any other JSON value - a number, null,
// an object, a bool - leaves ArtifactID empty, which names no document, the same answer the SQL
// read gives for a value that casts to no uuid. Every other field decodes as its struct tag says,
// errors included, and encoding is unchanged.
//
// This is a function and not an UnmarshalJSON method on Anchor: a method makes encoding/json scan
// every anchor an extra time before calling it, which costs every well-formed anchor a read
// decodes. Here the plain decode runs first, so a well-formed anchor costs exactly a plain
// json.Unmarshal. Only the type error artifact_id itself raises takes the second decode, which
// reads that one field as raw JSON; any other error is the decode's answer.
func DecodeAnchor(data []byte, anchor *Anchor) error {
	err := json.Unmarshal(data, anchor)
	if err == nil {
		return nil
	}
	var wrongType *json.UnmarshalTypeError
	if !errors.As(err, &wrongType) || wrongType.Field != "artifact_id" {
		return err
	}
	// The embedded anchorFields decodes every field but artifact_id as before; the field beside
	// it shadows artifact_id and reads it as raw JSON.
	type anchorFields Anchor
	decoded := struct {
		*anchorFields
		ArtifactID json.RawMessage `json:"artifact_id"`
	}{anchorFields: (*anchorFields)(anchor)}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	var artifactID string
	if err := json.Unmarshal(decoded.ArtifactID, &artifactID); err != nil {
		anchor.ArtifactID = ""
		return nil
	}
	anchor.ArtifactID = artifactID
	return nil
}

// DeletedPostMark reads a post's deleted_at and deleted_by columns into the mark every read of
// a deleted comment or message carries - the comment and message rows themselves, the event
// log's payloads, the Inbox's reply rows, a session's answers, the body history, the reference
// graph's comment and message nodes and their blocks' nodes (refs/graph.go,
// refs/item_block_nodes.go), the block a reply quotes (refs.ReplyBlocks), an id prefix's
// candidates (refs/prefix.go) and a search hit (api.stampSearchPostMarks) - so that one decode
// stands behind all of them and no read of a deleted post can answer a mark of another shape.
// Both are nil for a post that stands, the time is answered in UTC as every other time a read
// answers is, and an author that deleted the post is read as the actor it was stored as. A mark
// with no actor stored (deleted_by null, which no delete of this build writes) is the time alone.
func DeletedPostMark(at *time.Time, by []byte) (*time.Time, *Actor, error) {
	if at == nil {
		return nil, nil, nil
	}
	deleted := at.UTC()
	if len(by) == 0 {
		return &deleted, nil, nil
	}
	var actor Actor
	if err := json.Unmarshal(by, &actor); err != nil {
		return nil, nil, fmt.Errorf("decode the actor that deleted a post: %w", err)
	}
	return &deleted, &actor, nil
}

// AnchorInput selects document text by quote or identifies a browser-owned mark.
type AnchorInput struct {
	// Artifact is required: an anchor naming no document is refused (400 INVALID_ANCHOR,
	// api.resolveAnchor). The tag is read by the OpenAPI emitter, which requires a field of a
	// request body only where the handler refuses a body without it (api/openapi.go).
	Artifact   string  `json:"artifact" required:"true"`
	Quote      *string `json:"quote,omitempty"`
	Occurrence *int    `json:"occurrence,omitempty"`
	MarkID     *string `json:"mark_id,omitempty"`
}

// Project groups native issues under a short key.
type Project struct {
	Key      string `json:"key"`
	Name     string `json:"name"`
	OpenAsks int    `json:"open_asks"`
	// GatedSteps are the design-gate steps the Legion deployment that serves this project
	// gates, in the order it gates them, as its daemon last published them
	// (PUT /api/v1/projects/{key}/gated-steps). Each one names a document of a root issue a
	// person must approve before the tree's work runs. The empty list is a deployment that
	// gates nothing and a deployment that has not published yet alike: neither holds a step
	// waiting for a person, so a reader need not tell them apart.
	GatedSteps []string `json:"gated_steps"`
	// DefaultRepo is the repository, owner/name, an issue of this project resolves to when
	// neither the issue nor an issue above it names one (refs.IssueRepoResolved). It is set
	// and cleared by PUT /api/v1/projects/{key}/default-repository. A project with none
	// carries no member, so a client that does not know the member reads the same project.
	DefaultRepo *string `json:"default_repo,omitempty"`
	// ProvenSessions is the project's setting that a session's credential must prove the
	// session: when it is on, an architect's write of an issue's spec or Verification document
	// passes only on a credential that proves the architect's session, and a role-holder
	// publication only on one that proves legion-daemon:<project>, or legion-daemon:<P> of
	// another project's daemon on a broker token that names P
	// (PUT and DELETE /api/v1/projects/{key}/proven-sessions). Off by default, and always
	// present, so a reader never has to tell an absent setting from one that is off.
	ProvenSessions bool `json:"proven_sessions"`
	// RankOrder is the project's delivery-rank setting: priority_first uses an issue's
	// resolved priority, then its board rank. board_rank_alone uses only its board rank.
	// A project with no stored value reads priority_first. A reader treats an absent
	// rank_order from an older release as priority_first.
	RankOrder string    `json:"rank_order,omitempty" enum:"priority_first,board_rank_alone"`
	CreatedAt time.Time `json:"created_at"`
}

// The two visibilities a project has (projects.visibility). Every full member sees a public
// project; a private one is seen only by its owner and the people and groups its access list
// names.
const (
	ProjectPublic  = "public"
	ProjectPrivate = "private"
)

// ProjectAccess is who may see one project and who changes that: its owner, its visibility, and
// the people (lowercase emails) and groups its access list names, each list sorted and never
// null. The access package's writes answer it (access.SetOwner); a later slice adds the route that
// reads and writes it.
type ProjectAccess struct {
	Project    string   `json:"project"`
	Owner      string   `json:"owner"`
	Visibility string   `json:"visibility" enum:"public,private"`
	People     []string `json:"people"`
	Groups     []string `json:"groups"`
	// SlackChannels are the Slack channel ids the project's credentials may post to, at most 16,
	// sorted, always present and [] for none. Its owner names them. The secrets broker reads a
	// private project's channels to release the Legion Slack bot token to its credentials for those
	// channels alone (R14).
	SlackChannels []string `json:"slack_channels"`
	// SlackChannelsChangedAt is when SlackChannels last changed, always present and null until a
	// write changes the list. A write of the list it already holds leaves it.
	SlackChannelsChangedAt *time.Time `json:"slack_channels_changed_at"`
	// NotSignedIn are the people of People nobody has signed in as yet, sorted and never null: the
	// rule admits each of them once they sign in.
	NotSignedIn []string `json:"not_signed_in"`
	// PrivateBeforeFullSwitch is true while the project is private before its full switch: the
	// deployment names it in DISPATCH_PRIVATE_BEFORE_FULL_SWITCH and not in
	// DISPATCH_PRIVATE_PROJECTS, so Dispatch hides it as any private project while its namespace,
	// stores and bus gate come with its full switch. Absent for every other project, so a
	// deployment that names no such project answers what it always answered.
	PrivateBeforeFullSwitch bool `json:"private_before_full_switch,omitempty"`
}

// AccessGroup is a named list of full members that an access list can name: its one owner, the
// full member who made it or was given it, and its members, sorted and never null.
type AccessGroup struct {
	Name    string   `json:"name"`
	Owner   string   `json:"owner"`
	Members []string `json:"members"`
	// NotSignedIn are the members nobody has signed in as yet, sorted and never null. A group
	// admits only its full members, so each of them is admitted once they sign in as one.
	NotSignedIn []string `json:"not_signed_in"`
}

// MaxGroupsPerOwner is how many groups one owner holds at most: a write that would make, or give
// them, one more is refused (access.PutGroup).
const MaxGroupsPerOwner = 100

// AccessGroupPage is one page of the groups (access.ListGroups), which a later slice serves: the
// groups after the page before it, in name order, and Next, the name the next page starts after,
// absent on the last page.
type AccessGroupPage struct {
	Groups []AccessGroup `json:"groups"`
	Next   string        `json:"next,omitempty"`
}

// AccessAnswer is the membership answer the secrets broker is to read, which a later slice
// serves (access.Answer): one project's owner and visibility, the person's member kind
// (MemberAnswerFull, MemberAnswerRestricted or MemberAnswerNone), whether the read rule lets that
// person see the project at a browser, and the project's Slack channels. It names no
// repositories: GitHub events carry no project, so no reader needs a project's repositories.
type AccessAnswer struct {
	Project    string `json:"project"`
	Visibility string `json:"visibility" enum:"public,private"`
	Owner      string `json:"owner"`
	Person     string `json:"person"`
	MemberKind string `json:"member_kind" enum:"full,restricted,none"`
	Visible    bool   `json:"visible"`
	// SlackChannels is the project's own list, as ProjectAccess carries it: [] for none.
	SlackChannels []string `json:"slack_channels"`
	// SlackChannelsChangedAt is when that list last changed, as ProjectAccess carries it: null
	// until a write changes the list.
	SlackChannelsChangedAt *time.Time `json:"slack_channels_changed_at"`
	// Holder is to say whether the credential a question describes holds the person's address.
	// access.Answer leaves it absent; the later slice that records a person's Google account sets
	// it, and Visible is then false whenever it is false.
	Holder *bool `json:"holder,omitempty"`
}

// PrivateProjectChannels is one private project's Slack channels as the secrets broker is to read
// them, which a later slice serves (access.PrivateProjects): the project's key, its channels,
// sorted and [] for none, and when that list last changed, null until a write changes the list.
type PrivateProjectChannels struct {
	Project                string     `json:"project"`
	SlackChannels          []string   `json:"slack_channels" nullable:"false"`
	SlackChannelsChangedAt *time.Time `json:"slack_channels_changed_at"`
}

// PersonAnswer is one person's member kind as the membership answer spells it, which a later
// slice serves (access.PersonAnswer), with Holder as AccessAnswer carries it. AsOf is the database
// time of the read the answer rests on. Held, whether Dispatch holds the person's personal tokens
// and broker credentials until they sign in again, and NotHeldUntil, when an answer that is not
// held stops being served under IAP identity, are left absent by access.PersonAnswer: the later
// slice that holds a person's credentials sets them.
type PersonAnswer struct {
	Person       string     `json:"person"`
	MemberKind   string     `json:"member_kind" enum:"full,restricted,none"`
	Holder       *bool      `json:"holder,omitempty"`
	Held         *bool      `json:"held,omitempty"`
	AsOf         time.Time  `json:"as_of"`
	NotHeldUntil *time.Time `json:"not_held_until,omitempty"`
}

// The member kinds the membership answer spells: MemberKind's two, and MemberAnswerNone for a
// login no `people` row holds, which MemberKind leaves empty.
const (
	MemberAnswerFull       = string(MemberFull)
	MemberAnswerRestricted = string(MemberRestricted)
	MemberAnswerNone       = "none"
)

// ProjectAccessEventPayload is `project.access_changed`: one write of a project's owner,
// visibility, access list or Slack channels committed. It names the project and which change it
// was, and nothing else: every reader of the project's events reads it - the event log, the live
// socket's events view and the bus, credentials without the person scope included - so it carries
// no email, group name or channel id. Who the change named, and the project's owner and visibility
// as it left them, are the server's own record of the event (project_access_changes), which a
// later slice's live resume is to read to tell whether the change moved what its caller sees. A
// reader that needs the list reads it under the read rule of the route a later slice adds, and
// every reader that resolved a viewer resolves again. It is owned by the project and never
// notifies.
type ProjectAccessEventPayload struct {
	Project string `json:"project"`
	Change  string `json:"change"`
}

// The Change of a ProjectAccessEventPayload.
const (
	AccessOwnerChanged      = "owner"
	AccessVisibilityChanged = "visibility"
	AccessPersonAdded       = "person_added"
	AccessPersonRemoved     = "person_removed"
	AccessGroupAdded        = "group_added"
	AccessGroupRemoved      = "group_removed"
	// AccessSlackChannelsChanged is a write of the project's Slack channels.
	AccessSlackChannelsChanged = "slack_channels"
)

// AccessGroupEventPayload is `access_group.changed`: one group was made, had its members or owner
// written, or was deleted. A group belongs to no project, so it names no owner: the outbox
// publishes it nowhere and it never notifies (events.Quiet), as a priority's write.
type AccessGroupEventPayload struct {
	Name string `json:"name"`
	// Change is AccessGroupCreated, AccessGroupUpdated or AccessGroupDeleted.
	Change string `json:"change"`
}

// The Change of an AccessGroupEventPayload.
const (
	AccessGroupCreated = "created"
	AccessGroupUpdated = "updated"
	AccessGroupDeleted = "deleted"
)

// GatedStepCriteria and GatedStepSpec are the two design-gate steps Project.GatedSteps names,
// each one a document of the root issue: its Verification document and its primary document.
// GatedStepsKnown is the set in the order the gate runs them, which the route checks a published
// list against. The `decisions` step is gone: no write of this build
// stores it, and a stored list that holds it reads without it (api's gatedStepsWithout).
const (
	GatedStepCriteria = "criteria"
	GatedStepSpec     = "spec"
)

var GatedStepsKnown = []string{GatedStepCriteria, GatedStepSpec}

// Priority is one thing the whole deployment is working towards: a node that belongs to no
// project, which work in any project advances (internal/dispatch/prioritystore). Rank is the
// fractional order key the priorities are drawn in, written as the issue board's rank is, and
// State is `live` or `gone` — a delete writes `gone` and removes no row, so a reader of a
// priority somebody deleted is told that rather than told nothing. MadeAt and MadeBy stay as
// the first write left them however often the priority is written again.
//
// DescriptionTree is the ProseMirror tree Description is shown as, present only for a caller
// that sent `Dispatch-Trees: 1` and only for a description that is not empty. It stands on this
// row rather than on a read shape of the api package's own (display_trees.go), because no event
// payload carries a priority: `priority.updated` names the id and the change alone
// (PriorityEventPayload).
//
// DescriptionTreeExact stands beside DescriptionTree, present exactly where it is. It is true
// where Parse takes the description whole, so a writer's editor may take its markdown; the tree
// still resets the attributes the server owns (pmdoc.ReadForDisplay), so an answered ask in it
// draws open, and it is never a text to write back. It is false where Parse refuses a block of
// the description or the whole of it - a block of HTML, a description past the element limit or
// nested past the mark bound - which the tree draws as no write would store it
// (pmdoc.DisplayExact): a writer's editor then shows the tree read-only, since an editor filled
// from it and written back writes that reading over the text.
type Priority struct {
	ID                   string      `json:"id"`
	Title                string      `json:"title"`
	Description          string      `json:"description"`
	DescriptionTree      DisplayTree `json:"description_tree,omitempty"`
	DescriptionTreeExact *bool       `json:"description_tree_exact,omitempty" description:"Whether the server's parser takes description whole, so a writer's editor may take its markdown: false where it refuses a block of it or the whole of it, which description_tree draws as no write would store it. description_tree still resets the attributes the server owns either way, so it is drawn and never written back. Present exactly where description_tree is."`
	Owner                string      `json:"owner"`
	Rank                 string      `json:"rank"`
	State                string      `json:"state"`
	MadeAt               time.Time   `json:"made_at"`
	MadeBy               Actor       `json:"made_by"`
}

// PriorityAct is one act of a priority's own history, as GET /api/v1/priorities/{id}/history and
// GET /api/v2/priorities/{id}/acts answer it: one tuple of the log the priority is the projection
// of (internal/dispatch/prioritystore). Field is what was stated — `title`, `description`, `owner`,
// `rank`, `state` and `visibility` are the attributes, `advances` the one relation — and the act
// carries Value or Issue by which of the two it is: an attribute write carries the value it
// wrote in Value and no Issue, and an `advances` act carries the issue at the other end in Issue
// and no Value.
//
// Asserted is false on an act that ended what an earlier one stated, which is how a retracted
// `advances` reads; an attribute write asserts, because the log holds no retraction of one.
// Actor is who stated it and At is when, so the margin names every act's writer and moment.
type PriorityAct struct {
	Field    string    `json:"field"`
	Value    string    `json:"value"`
	Issue    string    `json:"issue"`
	Asserted bool      `json:"asserted"`
	Actor    Actor     `json:"actor"`
	At       time.Time `json:"at"`
}

// Priorities is the body GET /api/v1/priorities answers, and what GET /api/v2/priorities pages
// (api.listPrioritiesV2): every live priority, in rank order, each with the work under it, and the
// two fault lists. It is an object rather than a bare array because the counts of the work under
// each priority and the two fault lists — work in flight under no priority, and priority work
// parked in `backlog` or `icebox` — are answered by the same read, under keys of their own, and a
// bare array would have no room for them.
//
// Empty carries the sentence the page draws when the store holds no live priority at all: the
// answer is then 200 with an empty list rather than an error, since a deployment that has
// written no priority yet is not a failed read. It is absent as soon as one priority is live,
// however the two faults read.
//
// /api/v1's `?summary=true`, and /api/v2's limit=0 with no include=fault_issues, answer the two
// fault counts alone: Priorities is then empty, and each fault carries its Count with no list
// beside it, which is what the navigation rail reads.
type Priorities struct {
	Priorities          []PriorityRow       `json:"priorities"`
	WorkUnderNoPriority WorkUnderNoPriority `json:"work_under_no_priority"`
	PriorityWorkParked  PriorityWorkParked  `json:"priority_work_parked"`
	Empty               string              `json:"empty,omitempty"`
}

// PriorityRow is one priority as the priorities page draws it: the priority itself and the work
// that advances it, which is counted over the issues of the projects the request named, or over
// every project when it named none.
type PriorityRow struct {
	Priority
	Work PriorityWork `json:"work"`
}

// PriorityWork is the work that advances one priority, by the issue's own relation or by one an
// issue above it states. ByStatus counts the open issues in each lifecycle status, every status
// of IssueStatuses present and 0 where none stands there, so a reader adds the columns it draws
// — in flight is `in_progress`, `testing`, `needs_review` and `retro`, waiting is `todo` and
// `triage`, parked is `backlog` and `icebox` — and no grouping is fixed by the server.
//
// Claimed is how many of those open issues a session holds now, OpenAsks the open asks on them,
// and ClosedLast7Days the issues that advance the priority and closed within the last seven days,
// which is work finished rather than work standing.
//
// NewestEventAt is the newest created_at among the events of last_seq of the issues that advance
// the priority, one event of each issue read by the unique (issue_key, seq) of events, and it is
// null when none of those issues has an event.
type PriorityWork struct {
	ByStatus        map[string]int `json:"by_status"`
	Claimed         int            `json:"claimed"`
	OpenAsks        int            `json:"open_asks"`
	ClosedLast7Days int            `json:"closed_last_7_days"`
	NewestEventAt   *time.Time     `json:"newest_event_at"`
}

// WorkUnderNoPriority is the first fault: an open issue in `in_progress`, `testing`,
// `needs_review` or `retro` that advances no live priority, by its own relation or by one above
// it. Count is every such issue; ByProject counts them by project, holding only the projects with
// one; Issues carries the newest 50 by the time each issue last changed. A priority whose state is
// `gone` is no priority, so the work under it is counted here.
type WorkUnderNoPriority struct {
	Count     int             `json:"count"`
	ByProject map[string]int  `json:"by_project"`
	Issues    []PriorityIssue `json:"issues"`
}

// PriorityWorkParked is the second fault: an open issue in `backlog` or `icebox` whose own row
// names a live priority that no issue above it carries; a child that only inherits a priority, or
// restates one an issue above it carries, is none. Count is every such issue; ByPriority counts
// them by each priority so named, an issue naming two counted under each, so the counts may add
// to more than Count; Issues carries the 50 moved there most recently.
type PriorityWorkParked struct {
	Count      int             `json:"count"`
	ByPriority map[string]int  `json:"by_priority"`
	Issues     []PriorityIssue `json:"issues"`
}

// PriorityIssue is one row of either fault list: the issue, its project, its status, who holds it
// and when it last changed, which is how long it has stood as it is.
//
// Advances are the live priorities the issue advances, its own relations and the inherited ones,
// as the entries every issue read and listing row answers (IssueAdvance): one per priority, in
// id order, each saying whether the issue states it or inherits it from an issue above it. It is
// empty on a row of the first fault, which is the list of the work that advances none.
//
// MovedAt and MovedBy are the second fault's two cells: when the issue was moved into `backlog`
// or `icebox` and who moved it, read from the newest `issue.updated` event whose `changed` names
// `status` and whose status is one of those two. Both are null on a row of the first fault, and
// on an issue whose events do not reach back to the move — that issue stays in the list, since
// the fault is the work standing there and not the record of how it arrived. No reason is
// answered: a status change records none (dispatch://INFRA-2934).
type PriorityIssue struct {
	Key       string         `json:"key"`
	Title     string         `json:"title"`
	Project   string         `json:"project"`
	Status    string         `json:"status"`
	Assignee  *string        `json:"assignee"`
	Claim     *IssueClaim    `json:"claim"`
	ChangedAt time.Time      `json:"changed_at"`
	Advances  []IssueAdvance `json:"advances"`
	MovedAt   *time.Time     `json:"moved_at"`
	MovedBy   *Actor         `json:"moved_by"`
}

// ArchitectureSource names a repository and branch a project's architecture
// documents are imported from; a project has one per repository, and its
// component model is every source's components together. ID names the source
// within its project (the first source of a project before sources were per
// repository is 0) and is a server detail kept out of the JSON shape, as the
// repository already addresses a source. InstallationID caches the GitHub App
// installation the access check resolved — the importer re-resolves it on
// sync — and is kept out of the JSON shape too. The sync bookkeeping fields
// stay null until the importer runs; Components is how many components the
// source currently projects.
type ArchitectureSource struct {
	Project        string     `json:"project"`
	ID             int64      `json:"-"`
	Repo           string     `json:"repo"`
	Branch         string     `json:"branch"`
	Enabled        bool       `json:"enabled"`
	InstallationID int64      `json:"-"`
	CreatedBy      Actor      `json:"created_by"`
	CreatedAt      time.Time  `json:"created_at"`
	LastSyncAt     *time.Time `json:"last_sync_at"`
	LastCommit     *string    `json:"last_commit"`
	LastError      *string    `json:"last_error"`
	// LastTreeSha is the architecture directory's tree object id at the last
	// successful import: importer bookkeeping for the unchanged-model
	// short-circuit, kept out of the JSON shape.
	LastTreeSha *string `json:"-"`
	Components  int     `json:"components"`
}

// ExternalLink connects a native issue to an external tracker item.
type ExternalLink struct {
	URL  string `json:"url"`
	Kind string `json:"kind,omitempty"`
}

// IssueComponents is an issue's effective component attachment, resolved on
// read: the nearest ancestor of the issue's own project with its own
// attachment (either mode) decides, and InheritedFrom names it when that
// ancestor is not the issue itself. Mode "inherit" with no InheritedFrom means
// no issue of its project on the parent chain chose — the issue is unassigned.
// IDs is the effective set of live component ids; Unknown the effective member
// ids a re-import has since retired (kept, never dropped). Reason is set for
// mode "none".
type IssueComponents struct {
	Mode          string   `json:"mode"`
	IDs           []string `json:"ids"`
	Unknown       []string `json:"unknown"`
	Reason        *string  `json:"reason"`
	InheritedFrom *string  `json:"inherited_from"`
}

// IssueClaim is the session or human currently working an issue: the actor that claimed it
// and when. At most one issue claim exists at a time. It is not the issue's Route (where
// messages on the issue are delivered, which may be a role) and not its Assignee (the human
// who answers its asks).
type IssueClaim struct {
	Actor Actor     `json:"actor"`
	At    time.Time `json:"at"`
}

// IssueClaimEventPayload is the payload of issue.claimed and issue.released. Claim is the
// claim now in force (nil on a release); Previous is the claim this one replaced or cleared,
// so a takeover names whose work was taken and the outbox can tell that session. Reason is
// "claimed", "takeover", "forced", "released", or "closed". Repo and ResolvedRepo are the
// issue's, as on every issue event.
type IssueClaimEventPayload struct {
	Key          string      `json:"key"`
	Status       string      `json:"status"`
	Repo         *string     `json:"repo"`
	ResolvedRepo *string     `json:"resolved_repo"`
	Claim        *IssueClaim `json:"claim"`
	Previous     *IssueClaim `json:"previous_claim,omitempty"`
	Reason       string      `json:"reason"`
}

// ProgressCount is done of total: the task items of a spec, or the direct children of an issue.
// Done is at most Total.
type ProgressCount struct {
	Done  int `json:"done"`
	Total int `json:"total"`
}

// IssueProgress is an issue's progress as GitHub counts an issue's: Tasks the task-list items
// (`- [ ]` / `- [x]`, nested lists included) of its primary document as its latest version
// renders, nil when that document has none (or has not been counted yet, which the background
// count after a deploy closes); Children its direct children (every status, icebox included),
// done being `status = 'done'`, nil when it has none. Tasks is read from the counts a version
// write stores on the issue (tasks_done, tasks_total); Children is computed from the children's
// statuses on every read. It sits on every issue of the read, the list and the pinned list, and
// never on an event payload, which is why it is a field of IssueSummary and of the read response
// rather than of Issue.
type IssueProgress struct {
	Tasks    *ProgressCount `json:"tasks"`
	Children *ProgressCount `json:"children"`
}

// IssueAdvance is one `advances` relation of an issue as a read answers it: the priority the
// work advances, and whether the issue states the relation itself or inherits it from an issue
// above it. Every read answers entries rather than bare ids, because the two cannot be told
// apart by an id alone and only an own relation is a write's to retract. A write carries the
// other shape, a bare list of priority ids, which states the issue's own relations and nothing
// else (internal/dispatch/api/issue_advances.go).
type IssueAdvance struct {
	ID        string `json:"id"`
	Inherited bool   `json:"inherited"`
}

// Issue is the complete native issue record.
type Issue struct {
	Key      string `json:"key"`
	Project  string `json:"project"`
	Number   int    `json:"number"`
	Title    string `json:"title"`
	Status   string `json:"status"`
	Priority *int   `json:"priority"`
	// ResolvedPriority is the priority the issue works at, resolved on read: its own Priority,
	// else the priority of the nearest issue above it on its parent chain that has one, in any
	// project, within 32 links (refs.IssueDepthCap), else nil. PriorityFrom is the key of the
	// issue it comes from, nil where it is the issue's own or there is none. Both are always
	// written, null included, and never left out: the Legion daemon reads an absent
	// resolved_priority as a Dispatch that resolves none.
	ResolvedPriority *int     `json:"resolved_priority"`
	PriorityFrom     *string  `json:"priority_from"`
	Rank             string   `json:"rank"`
	Labels           []string `json:"labels"`
	Parent           *string  `json:"parent"`
	BlockedBy        []string `json:"blocked_by"`
	// Advances is the priorities this issue advances, its own relations and the ones it
	// inherits, and AdvancesRevision the seq of the newest tuple the store holds for its own
	// `advances` relations, 0 when it holds none. A whole-set write carries the revision the
	// read it is answering returned.
	Advances         []IssueAdvance  `json:"advances"`
	AdvancesRevision int64           `json:"advances_revision"`
	Assignee         *string         `json:"assignee"`
	Claim            *IssueClaim     `json:"claim"`
	Components       IssueComponents `json:"components"`
	ExternalLinks    []ExternalLink  `json:"external_links"`
	Route            *string         `json:"route"`
	// Repo is the issue's own repository, owner/name: any repository GitHub could hold, whether
	// or not it is any project's default; nil when it inherits.
	Repo *string `json:"repo"`
	// ResolvedRepo is the repository the issue targets, resolved on read: its own Repo, else its
	// nearest ancestor's in its own project, else its project's default repository
	// (Project.DefaultRepo), else nil.
	ResolvedRepo *string `json:"resolved_repo"`
	// DueDate is the optional calendar day the issue is due, formatted as YYYY-MM-DD, or nil when
	// no day is set. It is always written, null included, so a client can tell a Dispatch server
	// that predates due dates by the member's absence.
	DueDate           *string    `json:"due_date"`
	CreatedBy         *Actor     `json:"created_by"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
	ClosedAt          *time.Time `json:"closed_at"`
	PrimaryArtifactID string     `json:"primary_artifact_id"`
	// VerificationArtifactID and PlanArtifactID are the issue's documents by role
	// (Artifact.Role): the one created as verification.md and the one created as plan.md, each ""
	// when the issue holds none. They are resolved on read, as PrimaryArtifactID is.
	VerificationArtifactID string `json:"verification_artifact_id"`
	PlanArtifactID         string `json:"plan_artifact_id"`
	// DecisionsArtifactID is the id of the issue's decisions document while it stands
	// (decisions_documents()), "" where none stands. A retired document needs a newer version or,
	// on a present read, stored changes above its retirement mark. A page of the release before reads it.
	// kept for one release: compat-objects
	DecisionsArtifactID string `json:"decisions_artifact_id"`
	LastSeq             int    `json:"last_seq"`
}

// Route statuses: whether an issue's route reaches a running session right now.
const (
	// RouteLive is a role whose holder is live, or a routed session that is live.
	RouteLive = "live"
	// RouteHolderUnresponsive is a role whose holder, or a routed session that, is past the
	// listener's live window and inside its gone horizon: it has missed heartbeats, it has not
	// ended, and it still holds its role and its claims. The route reaches it - a message is
	// stored for it and waits - so it is told apart from RouteLive, never folded into
	// RouteNoHolder (dispatch://INFRA-392).
	RouteHolderUnresponsive = "holder_unresponsive"
	// RouteNoHolder is a role nobody holds (unclaimed, or its holder gone), or a session the
	// registry holds no live or unresponsive record of.
	RouteNoHolder = "no_holder"
	// RouteUnknown is a route read while the listener gave no list to judge it by; it is never
	// read as live, nor as no_holder.
	RouteUnknown = "unknown"
)

// Route status reasons: why a route reads RouteUnknown.
const (
	// RouteReasonRefilling is a listener that answered its refilling 503: its copy of the agent
	// list cannot be served yet, so a missing row there says nothing about the route.
	RouteReasonRefilling = "refilling"
	// RouteReasonUnreachable is a listener that is not configured, did not answer in time, or
	// failed in any other way.
	RouteReasonUnreachable = "unreachable"
)

// IssueRouteReach is whether an issue's route reaches anyone: resolved on read from the one stored
// copy of the listener's session list every server process judges by, at most 5 s old, never
// stored on the issue and never part of an event payload, which is why it sits beside Issue in a
// read response rather than in it. Every field is null for an issue with no route; RouteHolder
// names the session when RouteStatus is RouteLive or RouteHolderUnresponsive - the route reaches
// that session either way - and RouteStatusReason says why only when RouteStatus is RouteUnknown.
type IssueRouteReach struct {
	RouteStatus       *string `json:"route_status"`
	RouteHolder       *string `json:"route_holder"`
	RouteStatusReason *string `json:"route_status_reason"`
}

// ClaimHolderUnknown is what an issue read says about the session holding its claim when it
// cannot judge: the listener gave it no list. It is this read's own answer and never a state the
// registry reports - those are the registry's own three, which a reader names through the
// listener client (envoy.StateLive, envoy.StateUnresponsive, envoy.StateGone).
const ClaimHolderUnknown = "unknown"

// IssueClaimLiveness is what an issue read says about the session holding its claim: its state,
// when it was last seen, and from when another agent may take or release the claim without a
// person's force. Like IssueRouteReach it is resolved on read from the server's copy of the
// listener's session list, at most 5 s old, stored in no table and never part of an event
// payload - which is why it sits beside Issue rather than in IssueClaim, the payload of every
// issue.claimed and issue.released event. A claim write judges the holder again, against the
// listener's authoritative per-session read, so a read and a write of the same moment can
// disagree by the age of that copy.
//
// Every field is null when nobody holds the issue, and when a person does: a human holder has no
// session state to read, and only a person releases their claim. TakeableAt is null for a live
// holder, which no waiting frees, and for an unknown one, which the read cannot judge.
type IssueClaimLiveness struct {
	HolderState *string    `json:"holder_state"`
	LastSeen    *time.Time `json:"last_seen"`
	TakeableAt  *time.Time `json:"takeable_at"`
}

// IssueSummary is the lightweight issue listing representation.
type IssueSummary struct {
	Key      string `json:"key"`
	Title    string `json:"title"`
	Status   string `json:"status"`
	Priority *int   `json:"priority"`
	// ResolvedPriority and PriorityFrom are Issue's.
	ResolvedPriority *int     `json:"resolved_priority"`
	PriorityFrom     *string  `json:"priority_from"`
	Rank             string   `json:"rank"`
	Labels           []string `json:"labels"`
	Parent           *string  `json:"parent"`
	BlockedBy        []string `json:"blocked_by"`
	// Advances and AdvancesRevision are Issue's: every listing row answers the same entries and
	// the same revision the issue's own read answers.
	Advances         []IssueAdvance `json:"advances"`
	AdvancesRevision int64          `json:"advances_revision"`
	// MovedAt and MovedBy are PriorityIssue's two cells of the move into `backlog` or `icebox`,
	// by the same reading, and the listing answers them only under `?moved=true`: a listing
	// without the key carries neither on any row and pays for no read of them. With it, a row
	// standing in neither status, or whose events do not reach back to the move, carries neither
	// as well, since a field the marshaller leaves out when empty is never null.
	MovedAt    *time.Time      `json:"moved_at,omitempty"`
	MovedBy    *Actor          `json:"moved_by,omitempty"`
	Assignee   *string         `json:"assignee"`
	Claim      *IssueClaim     `json:"claim"`
	Components IssueComponents `json:"components"`
	Route      *string         `json:"route"`
	// Repo and ResolvedRepo are Issue's.
	Repo         *string `json:"repo"`
	ResolvedRepo *string `json:"resolved_repo"`
	// DueDate is Issue's.
	DueDate *string `json:"due_date"`
	IssueRouteReach
	CreatedBy         *Actor        `json:"created_by"`
	CreatedAt         time.Time     `json:"created_at"`
	UpdatedAt         time.Time     `json:"updated_at"`
	ClosedAt          *time.Time    `json:"closed_at"`
	LastSeq           int           `json:"last_seq"`
	PrimaryArtifactID string        `json:"primary_artifact_id"`
	OpenAsks          int           `json:"open_asks"`
	Progress          IssueProgress `json:"progress"`
}

// IssueSummaryPage is one page of GET /api/v1/issues?limit=&offset=: the issues at [offset,
// offset+limit) of the filtered listing, in its order, and Total, how many the filters matched.
type IssueSummaryPage struct {
	Issues []IssueSummary `json:"issues"`
	Total  int            `json:"total"`
	Limit  int            `json:"limit"`
	Offset int            `json:"offset"`
}

// SearchOwner identifies the issue or standalone project document that owns a search result.
// An issue owner carries Key, Title and Status; a document owner carries Project, Slug,
// ArtifactID and Name.
type SearchOwner struct {
	// Kind is "issue" or "document": scanSearchRows reads the column the search query writes as
	// `case when r.owner_artifact_id is null then 'issue' else 'document' end` (search.go).
	Kind       string `json:"kind" enum:"issue,document"`
	Key        string `json:"key,omitempty"`
	Title      string `json:"title,omitempty"`
	Status     string `json:"status,omitempty"`
	Project    string `json:"project,omitempty"`
	Slug       string `json:"slug,omitempty"`
	ArtifactID string `json:"artifact_id,omitempty"`
	Name       string `json:"name,omitempty"`
}

// SearchArtifact identifies an artifact attached to a global search result.
type SearchArtifact struct {
	Slug string `json:"slug"`
	Name string `json:"name"`
}

// SearchIssue is the legacy issue-owner shape of a search hit.
type SearchIssue struct {
	Key    string `json:"key"`
	Title  string `json:"title"`
	Status string `json:"status"`
}

// SearchAsk is where an ask hit stands, read when the search ran, so a reader of the hit knows
// whether the question still waits on a human and, once it does not, how it was settled.
// Answer is the ask's current answer when it is answered; on a resolved ask it is the last
// answer its ask.answered events recorded, the only place the answer survives on a row that
// document settlement retracted while it was answered, and nil when nobody answered.
// Answer.Selected is an empty list, never null, when the answer chose no option.
type SearchAsk struct {
	// State is "open", "answered" or "resolved": it is the asks row's own state, which
	// asks_state_check holds to those three (migration 0007_ask_resolution).
	State      string             `json:"state" enum:"open,answered,resolved"`
	Answer     *AskAnswerWithTree `json:"answer,omitempty"`
	Resolution *AskResolution     `json:"resolution,omitempty"`
}

// AskAnswerWithTree is an answer a read gives with the trees of its texts: its own text, and the
// label of each option it chose. It is the read's own shape rather than fields on AskAnswer
// itself: the answer is an event payload's shape, and no payload gains a tree field. A search
// hit's ask, a person's answer history, an ask's thread and the ask itself all answer with it.
type AskAnswerWithTree struct {
	AskAnswer
	// TextTree is the ProseMirror tree Text is shown as, present only for a caller that sent
	// `Dispatch-Trees: 1`.
	TextTree DisplayTree `json:"text_tree,omitempty"`
	// SelectedTrees is the ProseMirror tree each label of Selected is shown as, at that label's
	// own index, present only for a caller that sent `Dispatch-Trees: 1` and only where Selected
	// holds a label. A label is the label of an option the ask held when it was answered, which
	// the ask's write stored the tree of; it may be one the ask has since renamed or removed.
	SelectedTrees []DisplayTree `json:"selected_trees,omitempty"`
}

// SearchResult is one ranked Dispatch search hit.
type SearchResult struct {
	Kind  string      `json:"kind"`
	Owner SearchOwner `json:"owner"`
	// Issue mirrors Owner for issue-owned hits so agent clients built before the owner-only
	// shape (#1119) keep rendering; remove once no installed pi-legion-envoy /
	// opencode-legion-envoy / claude-envoy (or a legacy claude-envoy-bridge install) predates it.
	Issue    *SearchIssue    `json:"issue,omitempty"`
	Artifact *SearchArtifact `json:"artifact,omitempty"`
	ID       string          `json:"id"`
	// BlockID is the block of the hit whose own text matched, read from the window of blocks the
	// meaning leg found (INFRA-370): for a document the block of the document, for a comment or
	// a message a block of its body, for an ask the part of its question, options or answer. It
	// is nil on an issue hit, which has no blocks, and on a hit only the keyword list found,
	// which matched the item's whole text rather than one of its windows.
	BlockID *string `json:"block_id,omitempty"`
	Snippet string  `json:"snippet"`
	// SnippetTree is the ProseMirror tree the snippet is shown as, with the match marked
	// (pmdoc.DisplaySnippetJSON): present only for a caller that sent `Dispatch-Trees: 1`.
	SnippetTree DisplayTree `json:"snippet_tree,omitempty"`
	Rank        float64     `json:"rank"`
	Href        string      `json:"href"`
	// EditedAt is the time a comment's or a message's author last edited it, absent on a hit of
	// another kind and on a post never edited.
	EditedAt *time.Time `json:"edited_at,omitempty"`
	// DeletedAt and DeletedBy are the mark of a comment or a message its author deleted, as the
	// reads of the post itself carry them (Comment, Message), absent on a hit of another kind and
	// on a post that stands. The delete clears the body and drops the post's windows in the same
	// transaction (api's clearDeletedPostBody, refs.TombstoneItem), so neither arm finds the
	// post once it commits. The mark is the backstop for a hit that reaches a deleted post all
	// the same, which no path of this build produces: such a hit's Snippet is empty, and the mark
	// is what tells its reader the post is deleted rather than blank.
	DeletedAt *time.Time `json:"deleted_at,omitempty"`
	DeletedBy *Actor     `json:"deleted_by,omitempty"`
	// Ask is set on ask hits and nil on every other kind; an ask removed between the search and
	// the read of its state keeps it nil too.
	Ask *SearchAsk `json:"ask,omitempty"`
	// Author is who wrote a comment, a message or an ask hit, read from the item's row once
	// GET /api/v1/search or GET /api/v2/search-results ran (api.attachAskStates,
	// api.attachItemAuthors), so a reader of the hit alone can say who said it. It is nil on an
	// issue hit and a document hit, and on an item removed after the search ran.
	Author *Actor `json:"author,omitempty"`
}

// SearchQueryReading is how GET /api/v1/search and GET /api/v2/search-results read the words they
// were given: Operators names the operator forms the query was read as using
// (contracts.SearchOperatorPhrase, SearchOperatorOr, SearchOperatorExclude), empty for a query that
// wrote none, and Broadened is whether the answer came from the fallback search over the query's
// rarest words, which runs for a query the words as typed match nothing at all for (api.runSearch,
// api.searchRarestWords). A caller showing a person what was done with their words reads it rather
// than parsing them again. Mirrors contracts' SearchQueryReading.
type SearchQueryReading struct {
	Operators []string `json:"operators"`
	Broadened bool     `json:"broadened"`
}

// SearchFilters is what one search narrowed every leg of itself by: the project, the issue
// status a row belongs to, who wrote the item it names, and the time the item was last written
// (RFC 3339). Each is absent when the request named it not at all. Mirrors contracts'
// SearchFilters.
type SearchFilters struct {
	Project      string `json:"project,omitempty"`
	Status       string `json:"status,omitempty"`
	Author       string `json:"author,omitempty"`
	UpdatedSince string `json:"updated_since,omitempty"`
}

// SearchResponse is one page of the fused search result list.
type SearchResponse struct {
	Results []SearchResult `json:"results"`
	// Total counts every match of every kind. Reachable is how many of them the pages can return,
	// since each kind lists only its best contracts.SearchKindDepth; an offset at or past it
	// returns no results.
	Total     int   `json:"total"`
	Reachable int   `json:"reachable"`
	Limit     int   `json:"limit"`
	Offset    int   `json:"offset"`
	TookMS    int64 `json:"took_ms"`
	// Degraded names why search returned keyword-only results: "embedder_unavailable"
	// when no query embedding could be obtained, or "meaning_timeout" when the meaning
	// statement timed out. Empty for a normal answer, including an explicit keyword search.
	Degraded string `json:"degraded,omitempty"`
	// Query is how the words were read and Filters what the search narrowed every leg by: the
	// route answers both on every path, so a caller never has to guess which of its chips the
	// search applied (api's searchReading, api.searchAppliedFilters).
	Query   SearchQueryReading `json:"query"`
	Filters SearchFilters      `json:"filters"`
	// SearchID is the id of the search's record, made when the route took the search
	// and before it ran, so the command bar can name the search a person opened a hit of. It is
	// optional and additive: a client built before it ignores it, and an answer of a build before
	// it carries none. Set by the search routes alone (api's searchAnswer).
	SearchID string `json:"search_id,omitempty"`
}

// SearchCoverage is how much of what meaning search covers has a current vector from the
// configured embedder (INFRA-393, GET /api/v1/search/coverage and GET /api/v2/search-coverage).
// Identity is the embedder's identity (embed.Embedder.Identity), Place ("bedrock", "azure", or
// "dev" for the local harness's own embedder, which no deployment runs) and Model are read from
// it; all three are null when no embedder is configured, and then nothing is current.
//
// Kinds and Total cover what the index holds; NotIndexed names what it does not, so a reader
// can tell a kind that is covered and complete from one nothing indexes at all.
type SearchCoverage struct {
	Identity   *string                    `json:"identity"`
	Place      *string                    `json:"place"`
	Model      *string                    `json:"model"`
	Total      SearchCoverageCounts       `json:"total"`
	Kinds      SearchCoverageKinds        `json:"kinds"`
	NotIndexed []SearchCoverageNotIndexed `json:"not_indexed"`
}

// SearchCoverageKinds is SearchCoverage's counts for each kind meaning search ranks: the issue,
// whose vector is its title and the head of its spec, and one kind for each kind of window of
// blocks - a document's, a comment's, a message's and an ask's parts - whose items are the
// windows themselves, not the documents or the comments they belong to.
type SearchCoverageKinds struct {
	Issue         SearchCoverageCounts `json:"issue"`
	DocumentBlock SearchCoverageCounts `json:"document_block"`
	CommentBlock  SearchCoverageCounts `json:"comment_block"`
	MessageBlock  SearchCoverageCounts `json:"message_block"`
	AskPart       SearchCoverageCounts `json:"ask_part"`
}

// SearchCoverageNotIndexed is one kind of node neither search leg holds a row of: Kind names it
// and Items is how many of it the database holds, counted from the table that holds it. It is a
// list of its own rather than a kind of SearchCoverageKinds on purpose: a kind with no row of
// its own would read there as items 0, current 0, lacking 0, which is what a covered kind with
// nothing left to embed reads as, and the two mean opposite things. A row here carries no
// current, lacking or failed, because none of those is defined for a kind nothing indexes, and
// its Items is in no total: Total sums the covered kinds alone.
type SearchCoverageNotIndexed struct {
	Kind  string `json:"kind"`
	Items int64  `json:"items"`
}

// SearchCoverageCounts splits Items, the searchable items of a kind (or of all of them), into
// Current (embedded at the item's current text by the configured identity), Failed (dead and not
// current) and Lacking (the rest). An item whose text is empty or only white space is not
// searchable by meaning and is in none of them: it needs no vector. OldestLackingSeconds is how
// long the longest-waiting lacking item has waited for its vector, counted from when its row last
// became pending or from when the item was written, whichever is later; null when nothing lacks.
type SearchCoverageCounts struct {
	Items                int64  `json:"items"`
	Current              int64  `json:"current"`
	Lacking              int64  `json:"lacking"`
	Failed               int64  `json:"failed"`
	OldestLackingSeconds *int64 `json:"oldest_lacking_seconds"`
}

// DispatchLimits is what GET /api/v1/limits and GET /api/v2/limit-set answer: the bounds the server
// holds a write to, each read from the constant that enforces it. BlockUnits and AskUnits are
// UTF-16 code units, as is EventBodyUnits, the longest body an event carries whole; ItemBlocks is
// the most blocks one body may hold and AskOptions the most options one ask may have;
// RequestBytes, DocumentBytes and HandoffBytes are UTF-8 bytes.
type DispatchLimits struct {
	BlockUnits     int   `json:"block_units"`
	ItemBlocks     int   `json:"item_blocks"`
	AskOptions     int   `json:"ask_options"`
	AskUnits       int   `json:"ask_units"`
	EventBodyUnits int   `json:"event_body_units"`
	RequestBytes   int64 `json:"request_bytes"`
	DocumentBytes  int   `json:"document_bytes"`
	HandoffBytes   int   `json:"handoff_bytes"`
}

// DuplicateCandidate is a potential duplicate issue proposed before creation.
type DuplicateCandidate struct {
	Key         string `json:"key"`
	Title       string `json:"title"`
	Status      string `json:"status"`
	Snippet     string `json:"snippet"`
	SharedTerms int    `json:"shared_terms"`
	Href        string `json:"href"`
}

// WriteSuggestion is one item the related-item check judges like what was just filed: a search
// hit of the asking project in Suggestions.Related, and of another project in
// Suggestions.OtherProjects. An ask suggestion shows its state. Its answer stays on the ask.
type WriteSuggestion struct {
	Kind     string          `json:"kind"`
	Owner    SearchOwner     `json:"owner"`
	Artifact *SearchArtifact `json:"artifact,omitempty"`
	ID       string          `json:"id"`
	Snippet  string          `json:"snippet"`
	Href     string          `json:"href"`
	Ask      *RelatedAsk     `json:"ask,omitempty"`
}

type RelatedAsk struct {
	State string `json:"state" enum:"open,answered,resolved"`
}

// Suggestions is the related-item check's result on a newly created issue or ask: the
// three items most like it (Related, one per owner). The check never refuses the write; it waits
// at most five seconds, and says what it did.
//
// Outcome is "found" (Related holds at least one item), "none" (it searched and found nothing) or
// "not_made" (it did not search to the end). Search is how it searched, "meaning_and_keywords" or
// "keywords_only", empty when not made; SearchNote says why it searched by keywords alone.
// Missing is set, to the reason the check was not made, exactly when Outcome is "not_made", so a
// client built before Outcome still says the check was skipped. SearchQuery is two or three of
// the words the keyword search used, spelled as the text spells them, for a reader to search with
// by hand. TitleMatches is the issues the near-copy refusal named when the create was forced past
// it. LikelyDuplicate is the closest open issue of an unforced create whose near-copy score
// reached the nudge bar but not the refusal's: a field of its own, because every released client
// prints each TitleMatches entry as something the filer forced past. NearCopyCheck is set, to
// why, exactly when the near-copy check before the create made no check that could stop it: its
// read did not answer, or it found a near copy whose refusal could not be recorded, which it then
// names; so a filer knows the create went in unchecked. It is absent on every other write, which
// runs no such check.
// Related is always an array, never null.
//
// OtherProjects rides beside Related, never inside it: a write that asks a person a question -
// an ask create, a new ask block, and `dispatch related` - also carries the answered
// questions of the other projects that stand closest to it in meaning. Each item is one such
// answered question, and its Owner.Project names the project that holds it. Every other write
// leaves it empty.
type Suggestions struct {
	Outcome         string               `json:"outcome"`
	Search          string               `json:"search,omitempty"`
	SearchNote      string               `json:"search_note,omitempty"`
	SearchQuery     string               `json:"search_query,omitempty"`
	Related         []WriteSuggestion    `json:"related"`
	OtherProjects   []WriteSuggestion    `json:"other_projects,omitempty"`
	Missing         string               `json:"missing,omitempty"`
	TitleMatches    []DuplicateCandidate `json:"title_matches,omitempty"`
	LikelyDuplicate *DuplicateCandidate  `json:"likely_duplicate,omitempty"`
	NearCopyCheck   string               `json:"near_copy_check,omitempty"`
}

// RelatedChecksReport is GET /api/v1/related-checks, and the report GET /api/v2/related-check-stats
// answers as api.relatedCheckStatsV2: how the related-item checks recorded in related_checks within
// one window went, so a deploy's checks can be counted against its targets. On /api/v1, Project,
// SourceKind, From and To echo the filters, each null when not given (every project, every source
// kind, no lower or upper bound); /api/v2 echoes project as the list project= names, [] for none
// (api.relatedCheckStatsV2). From is inclusive and To exclusive.
//
// BySourceKind, ByOutcome, BySearch and ByReason count the checks by each column; BySearch counts
// a check not made under "not_made", and ByReason leaves out the checks that had no reason (those
// searched by meaning and keywords). Each map holds only the values seen, and is {} for none.
// Completed is the checks that searched to the end (found or none, whatever the search mode),
// SkippedForTime those not made because the search ran out of time (reason timeout).
//
// OtherProjectOffers is how many writes of the same window offered an answered question of
// another project: one per write, whatever number of questions it offered. It is read from
// write_suggestions, the table that records each item a check offered, under the same window,
// project and source-kind filters; every other count here is read from related_checks, which
// holds no key of that table. Only an ask create records such a row (api.persistSuggestions), so
// the count is zero under any other source kind.
type RelatedChecksReport struct {
	Project            *string            `json:"project"`
	SourceKind         *string            `json:"source_kind"`
	From               *time.Time         `json:"from"`
	To                 *time.Time         `json:"to"`
	Total              int                `json:"total"`
	BySourceKind       map[string]int     `json:"by_source_kind"`
	ByOutcome          map[string]int     `json:"by_outcome"`
	BySearch           map[string]int     `json:"by_search"`
	ByReason           map[string]int     `json:"by_reason"`
	Completed          int                `json:"completed"`
	SkippedForTime     int                `json:"skipped_for_time"`
	OtherProjectOffers int                `json:"other_project_offers"`
	KeywordMS          RelatedCheckTiming `json:"keyword_ms"`
	TotalMS            RelatedCheckTiming `json:"total_ms"`
}

// RelatedCheckTiming summarizes one of related_checks' millisecond columns over the checks that
// hold a value in it (Count): its 50th and 95th percentiles, each a time some check took (a
// discrete percentile, never one between two checks), its largest value, and how many took more
// than 300 ms, the keyword search's target. P50, P95 and Max are null when Count is 0.
type RelatedCheckTiming struct {
	Count     int  `json:"count"`
	P50       *int `json:"p50"`
	P95       *int `json:"p95"`
	Max       *int `json:"max"`
	Over300MS int  `json:"over_300ms"`
}

// NearCopyCheck is one row of near_copy_checks: one answer the near-copy gate gave an issue
// create. Outcome is refused (the gate refused it and nothing was written: every 409
// POSSIBLE_DUPLICATE has this row, written before the answer; so does a refusal whose row landed
// unseen when the create let in past it then failed), forced (written past a refusal with
// `force`), nudged (written, its closest open issue named as a likely duplicate), passed (written
// with nothing named, forced or not) or not_made (the gate made no check that could stop the
// create, and it went in unchecked), and Reason says why a check was not made: bound (the read ran
// out of its bound or its request went away), failed (the read failed) or unrecorded (the read
// found a near copy, but the row of its refusal could not be confirmed, so it refused nothing);
// null for every other outcome. Force is whether the create asked for `force`.
//
// Spec is the spec as sent, held for a refused create alone, which has no issue to hold it ("" for
// one that sent none); it is absent from a page (NearCopyChecksPage) and from every other row.
// SpecSHA256 is the spec's sha256 in hex on every row. Issue is the issue the create wrote, null
// for a refusal. Candidates are the candidates the gate read at or above NudgeScore, at most
// five, best score first, with each one's title as it then stood; RefuseScore and NudgeScore are
// the bars the build read them against, and BuildCommit is the legion commit it was built from,
// null for a build nothing stamped. ReadMS is how long the create waited on the gate's read, in
// milliseconds, from the gate's start until the read returned, its transaction's rollback
// included, and ReadStage the step the read was in when it answered or ended: connect (taking a
// pool connection and opening the read transaction), terms (picking the new text's rarest words),
// keys (reading the lexemes the project's issue keys give) or score (scoring the project's open
// issues, which every answered read ends in); a row whose reason is bound or failed says by them
// at which step its read was waiting. Both are null together on a row written before Dispatch
// recorded them.
type NearCopyCheck struct {
	ID          string                   `json:"id"`
	CreatedAt   time.Time                `json:"created_at"`
	Project     string                   `json:"project"`
	ActorKind   string                   `json:"actor_kind"`
	ActorID     string                   `json:"actor_id"`
	Outcome     string                   `json:"outcome" enum:"refused,forced,nudged,passed,not_made"`
	Reason      *string                  `json:"reason" enum:"bound,failed,unrecorded"`
	Force       bool                     `json:"force"`
	Title       string                   `json:"title"`
	Spec        *string                  `json:"spec,omitempty"`
	SpecSHA256  string                   `json:"spec_sha256"`
	Parent      *string                  `json:"parent"`
	Issue       *string                  `json:"issue"`
	Candidates  []NearCopyCheckCandidate `json:"candidates"`
	RefuseScore float64                  `json:"refuse_score"`
	NudgeScore  float64                  `json:"nudge_score"`
	BuildCommit *string                  `json:"build_commit"`
	ReadMS      *int                     `json:"read_ms"`
	ReadStage   *string                  `json:"read_stage" enum:"connect,terms,keys,score"`
}

// NearCopyCheckCandidate is one issue the near-copy gate read for a create, with the score it
// read and the title the issue held at that moment.
type NearCopyCheckCandidate struct {
	Key   string  `json:"key"`
	Title string  `json:"title"`
	Score float64 `json:"score"`
}

// NearCopyChecksPage is GET /api/v1/near-copy-checks: one project's near-copy gate answers
// recorded within [From, To), oldest first, at most the page's limit. Project, From and To echo
// the query, From and To null when not given. NextAfter is the id to pass as ?after= for the
// next page, null when this page holds the last row the window selects.
type NearCopyChecksPage struct {
	Project   string          `json:"project"`
	From      *time.Time      `json:"from"`
	To        *time.Time      `json:"to"`
	Checks    []NearCopyCheck `json:"checks"`
	NextAfter *string         `json:"next_after"`
}

// IssueChild is a child item embedded in an issue detail response. The subtree counts
// include the child itself, every status (icebox included); done is `status = 'done'`.
// ActiveAt is the newest updated_at anywhere in the child's subtree. Needs and Claim are the
// child's own, each left out when it has none: Needs the sorted keys of the issues it waits on,
// the elements of Issue's blocked_by, and Claim the claim holding it, in Issue's shape.
type IssueChild struct {
	Key           string         `json:"key"`
	Title         string         `json:"title"`
	Status        string         `json:"status"`
	SubtreeDone   int            `json:"subtree_done"`
	SubtreeTotal  int            `json:"subtree_total"`
	ActiveAt      time.Time      `json:"active_at"`
	ExternalLinks []ExternalLink `json:"external_links"`
	Needs         []string       `json:"needs,omitempty"`
	Claim         *IssueClaim    `json:"claim,omitempty"`
}

// ArchitectureTree is GET /api/v1/projects/{key}/architecture and GET
// /api/v2/projects/{key}/architecture (api.getArchitectureTree): the project's
// component model — every source's components together — with the work
// attached to it. Counting rule: a component
// counts every distinct issue whose effective set names it or any component it
// contains (transitively over parent), parents and icebox included, each once;
// Own* restricts that to issues whose effective set names this component
// itself. Unassigned lists issues no ancestor chain attached; NotArchitectural
// those resolving to a `none` row; RetiredLinks those whose effective set names
// a component a re-import retired.
type ArchitectureTree struct {
	Sources          []ArchitectureTreeSource    `json:"sources"`
	Totals           ArchitectureTreeTotals      `json:"totals"`
	Components       []ArchitectureTreeComponent `json:"components"`
	Unassigned       []ArchitectureTreeIssueRef  `json:"unassigned"`
	NotArchitectural []ArchitectureTreeNone      `json:"not_architectural"`
	RetiredLinks     []ArchitectureTreeRetired   `json:"retired_links"`
}

// ArchitectureTreeSource is one source row's sync bookkeeping; the tree lists
// them in the order the project added its sources.
type ArchitectureTreeSource struct {
	Repo       string     `json:"repo"`
	Branch     string     `json:"branch"`
	LastCommit *string    `json:"last_commit"`
	LastSyncAt *time.Time `json:"last_sync_at"`
	LastError  *string    `json:"last_error"`
}

// ArchitectureTreeTotals are project-level counts: every filed issue (icebox
// and closed included), and the sizes of the three side lists plus the
// components that count no work.
type ArchitectureTreeTotals struct {
	IssuesDone            int `json:"issues_done"`
	IssuesTotal           int `json:"issues_total"`
	Unassigned            int `json:"unassigned"`
	NotArchitectural      int `json:"not_architectural"`
	ComponentsWithoutWork int `json:"components_without_work"`
	RetiredLinks          int `json:"retired_links"`
}

// ArchitectureTreeComponent is one component with its counts and the issues
// counted, each saying how it qualified. Source is the repository of the
// source whose files define it.
type ArchitectureTreeComponent struct {
	ID        string                  `json:"id"`
	Source    string                  `json:"source"`
	Title     string                  `json:"title"`
	Parent    *string                 `json:"parent"`
	DependsOn []string                `json:"depends_on"`
	Paths     []string                `json:"paths"`
	External  bool                    `json:"external"`
	Prose     string                  `json:"prose"`
	Done      int                     `json:"done"`
	Total     int                     `json:"total"`
	OwnDone   int                     `json:"own_done"`
	OwnTotal  int                     `json:"own_total"`
	Issues    []ArchitectureTreeIssue `json:"issues"`
}

// ArchitectureTreeIssue is an issue counted for a component. Attached is how:
// "direct" (its own row names the component), "inherited" (the row of an
// ancestor in its own project does), or "contained" (its effective set names
// a component this one contains; Via is that component). When several apply
// the strongest wins.
type ArchitectureTreeIssue struct {
	Key      string `json:"key"`
	Title    string `json:"title"`
	Status   string `json:"status"`
	Priority *int   `json:"priority"`
	// ResolvedPriority and PriorityFrom are Issue's.
	ResolvedPriority *int           `json:"resolved_priority"`
	PriorityFrom     *string        `json:"priority_from"`
	Parent           *string        `json:"parent"`
	ExternalLinks    []ExternalLink `json:"external_links"`
	UpdatedAt        time.Time      `json:"updated_at"`
	Attached         string         `json:"attached"`
	Via              *string        `json:"via,omitempty"`
}

// ArchitectureTreeIssueRef is an issue in the unassigned list.
type ArchitectureTreeIssueRef struct {
	Key    string `json:"key"`
	Title  string `json:"title"`
	Status string `json:"status"`
}

// ArchitectureTreeNone is an issue declared not architectural, with the reason
// and, when the declaration is an ancestor's in its own project, that ancestor.
type ArchitectureTreeNone struct {
	Key           string  `json:"key"`
	Title         string  `json:"title"`
	Status        string  `json:"status"`
	Reason        string  `json:"reason"`
	InheritedFrom *string `json:"inherited_from"`
}

// ArchitectureTreeRetired is an issue whose effective set names retired
// components; IDs are those ids.
type ArchitectureTreeRetired struct {
	Key    string   `json:"key"`
	Title  string   `json:"title"`
	Status string   `json:"status"`
	IDs    []string `json:"ids"`
}

// Artifact is an issue-attached document or binary blob, an unlinked project document, or a
// file an agent's conversation owns (SessionID set; IssueKey nil and Project empty, its RefKey
// `agent/<session id>/<slug>`).
type Artifact struct {
	ID        string  `json:"id"`
	IssueKey  *string `json:"issue_key"`
	Project   string  `json:"project"`
	SessionID *string `json:"session_id"`
	RefKey    string  `json:"ref_key"`
	Slug      string  `json:"slug"`
	Name      string  `json:"name"`
	Kind      string  `json:"kind"`
	Primary   bool    `json:"primary"`
	// Role is the part an issue's document plays beside its spec: ArtifactRoleVerification for
	// the document created as verification.md, ArtifactRolePlan for the one created as plan.md,
	// "" for every other document. It is set from the document's slug when the row is created, as
	// Primary is, and no request field sets it; the one write that clears it is the document's
	// retirement. A decisions document an earlier release stored answers its stored role,
	// `decisions`, until the decisions step retires it.
	Role      string    `json:"role,omitempty"`
	CreatedBy Actor     `json:"created_by"`
	CreatedAt time.Time `json:"created_at"`
	// Retired is whether the document was retired (artifact_retirements, docs.RetireDocument): it
	// is in no list of its issue's or its project's documents, plays no role, and its approval no
	// longer stands, while its row, its versions and its address stay readable. No response
	// carries it.
	Retired  bool      `json:"-"`
	Versions []Version `json:"versions"`
	// Approval is the document's approval as of its latest version, derived from
	// version-pinned reviews and any open approval ask; nil for non-documents.
	Approval *ArtifactApproval `json:"approval,omitempty"`
}

// ArtifactRoleVerification and ArtifactRolePlan are the parts Artifact.Role names that this build
// writes. A document that plays none of them holds "".
const (
	ArtifactRoleVerification = "verification"
	ArtifactRolePlan         = "plan"
)

// ArtifactSlug is the slug Dispatch gives an artifact named name, the word its reference key and
// every `dispatch://.../artifact/<slug>` reference to it name: the name lower-cased, each run of
// other characters one dash, no dash at either end, and "artifact" for a name that leaves nothing.
// An upload's slug (api's nextArtifactSlug) and a priority's id taken from its title
// (priorityIDFromTitle) are spelled by it.
func ArtifactSlug(name string) string {
	var slug strings.Builder
	previousDash := false
	for _, r := range strings.ToLower(name) {
		// ASCII only: every grammar that reads a slug back - text.artifactSlugPattern, the
		// dashboard's own artifactSlugPattern, 0009's cleanup of malformed references - spells it
		// [a-z0-9]+(-[a-z0-9]+)*, so a slug holding another letter would be stored and then name
		// nothing, and the picture a `![name](dispatch://.../artifact/<slug>@vN)` line shows would
		// never load (LEGION-541).
		if ('a' <= r && r <= 'z') || ('0' <= r && r <= '9') {
			slug.WriteRune(r)
			previousDash = false
			continue
		}
		if slug.Len() > 0 && !previousDash {
			slug.WriteByte('-')
			previousDash = true
		}
	}
	result := strings.Trim(slug.String(), "-")
	if result == "" {
		return "artifact"
	}
	return result
}

// RoleDocumentSlugs pairs each role a document plays (Artifact.Role) with the slug that names it:
// the one place the two spellings are written. Everything that asks what part a document plays is
// built from it — api's documentRole, which writes the role on a new row, the SQL predicates that
// hold a row to a role (documentRolePredicate), documentPlays, which asks the same of a row already
// read, and documentRoleOf, which names the part one row plays. Read it, never write it.
var RoleDocumentSlugs = map[string]string{
	ArtifactRoleVerification: "verification-md",
	ArtifactRolePlan:         "plan-md",
}

// RoleOfDocumentSlug is the role of RoleDocumentSlugs whose document slug names, or "" for a slug
// that names none of them.
func RoleOfDocumentSlug(slug string) string {
	for role, named := range RoleDocumentSlugs {
		if named == slug {
			return role
		}
	}
	return ""
}

// ArtifactReview is one human review of a document, pinned to the version it was
// given on: an approval, or a request for changes with a reason. EventSeq is the
// sequence of the artifact.* event the review appended on its document's owner, nil
// for a review recorded before Dispatch kept it; the approval read returns it as
// ArtifactApproval.Seq, and the review list does not carry it.
type ArtifactReview struct {
	ID         string `json:"id"`
	ArtifactID string `json:"artifact_id"`
	Version    int    `json:"version"`
	State      string `json:"state"`
	// Kind is who gave the review: "person" for one a person gave, "plan_review" for a plan
	// review's approval of a plan version. A review Dispatch carried forward to a later version
	// keeps the kind of the review it carried.
	Kind string `json:"kind"`
	// CarriesVersion is the version of the person's approval that Dispatch carried to this one:
	// the version the person approved, however many carries stand between, so a carry of a
	// carried approval records the version first approved. Its carry alone sets it
	// (docs.writeCarriedReview), and that carry's reason names the same version
	// (docs.approvalOrigin); a carry stored before the column can name a later version of its
	// chain. It is nil on every other review, whatever its Reason says.
	// The key is on every review, null included, so a reader tells a Dispatch that records the
	// carry from one released before it.
	CarriesVersion      *int      `json:"carries_version"`
	Actor               Actor     `json:"actor"`
	Reason              *string   `json:"reason"`
	AskID               *string   `json:"ask_id"`
	CreatedAt           time.Time `json:"created_at"`
	ContentSHA256       *string   `json:"content_sha256"`
	ContentSHA256Source *string   `json:"content_sha256_source"`
	EventSeq            *int64    `json:"-"`
}

// ArtifactApproval is a document's approval state as of its latest version:
// draft (never reviewed or requested), awaiting (an approval ask is open),
// approved (approved at the latest version), stale (approved at an older
// version, or approved before the document was retired, whose retirement
// superseded the approval), or changes_requested (the latest review asks for changes). An
// awaiting approval carries its request's WaitingOn: agent once a version moved
// the request past the one its agent handed to the human, or a reply left it with
// the agent; human otherwise (the ask reads' waiting_on). Seq is the latest
// review's event sequence on the document's owner, absent for a review recorded
// before Dispatch kept it and on every read the release before that serves during
// a rollout or a rollback, so a missing Seq does not prove an older review: the
// owner's row lock orders its events as they commit, so Seq places the review
// among them where At, its transaction's start, cannot. Seq orders; Version, not
// Seq, says which version the review covers.
type ArtifactApproval struct {
	State               string  `json:"state"`
	LatestVersion       int     `json:"latest_version"`
	Version             *int    `json:"version,omitempty"`
	By                  *Actor  `json:"by,omitempty"`
	At                  *string `json:"at,omitempty"`
	Seq                 *int64  `json:"seq,omitempty"`
	Reason              *string `json:"reason,omitempty"`
	AskID               *string `json:"ask_id,omitempty"`
	ContentSHA256       *string `json:"content_sha256,omitempty"`
	ContentSHA256Source *string `json:"content_sha256_source,omitempty"`
	RequestedBy         *Actor  `json:"requested_by,omitempty"`
	WaitingOn           string  `json:"waiting_on,omitempty"`
	// Kind is the latest review's Kind, so a reader can say an approval is a plan review's
	// rather than a person's; empty while no review stands.
	Kind string `json:"kind,omitempty"`
	// CarriesVersion is the latest review's CarriesVersion, nil where that review is no carry
	// or no review stands. The key is on every approval, null included, as on every review.
	CarriesVersion *int `json:"carries_version"`
	// Documents names every document the open request covers when it covers more than this
	// one, each at the version the request names, this document included; empty otherwise. It
	// is the request's own list (AskApprovalDocument), carried to the reader of a document
	// rather than copied into a shape of its own.
	Documents []AskApprovalDocument `json:"documents,omitempty"`
	// DocumentsUnknown is set by a read of the approval at a past time, where the open request
	// was written before requests held their documents: a migration filled them with no event,
	// so no record at that time gives them, and the read leaves Documents out and names it
	// absent. It is never sent.
	DocumentsUnknown bool `json:"-"`
}

// ArtifactReviewEventPayload is the payload of artifact.approved and
// artifact.changes_requested: the review pinned to its version, and the approval
// ask it answered (nil when given from the document header with no request open at
// that version). CarriesVersion is the review's own (ArtifactReview.CarriesVersion),
// beside its Kind; a payload a release before it wrote holds no such key.
type ArtifactReviewEventPayload struct {
	ArtifactID          string  `json:"artifact_id"`
	Name                string  `json:"name"`
	Version             int     `json:"version"`
	Kind                string  `json:"kind"`
	CarriesVersion      *int    `json:"carries_version"`
	Actor               Actor   `json:"actor"`
	Reason              *string `json:"reason"`
	AskID               *string `json:"ask_id"`
	ContentSHA256       *string `json:"content_sha256,omitempty"`
	ContentSHA256Source *string `json:"content_sha256_source,omitempty"`
}

// DocumentRetiredEventType is the event docs.RetireDocument appends once per retirement, for the
// document it retires, on the document's owner.
const DocumentRetiredEventType = "document.retired"

// DocumentRetiredEventPayload is the payload of document.retired: the document, the role it
// played until its retirement cleared it ("" for none), why it was retired, the approval the
// retirement superseded, nil where the document held none standing, and the retirement's version
// mark, the document's newest version number when it was retired (artifact_retirements'
// versions_through), which a read at a past cut takes from the latest retirement at the cut.
type DocumentRetiredEventPayload struct {
	ArtifactID         string              `json:"artifact_id"`
	RefKey             string              `json:"ref_key"`
	Name               string              `json:"name"`
	Role               string              `json:"role,omitempty"`
	Reason             string              `json:"reason"`
	SupersededApproval *SupersededApproval `json:"superseded_approval"`
	VersionsThrough    int64               `json:"versions_through"`
}

// SupersededApproval is an approval a write ended rather than carried: the review that gave it,
// the version it approved, who gave it and of which kind (docs' ReviewKindPerson,
// ReviewKindPlanReview).
type SupersededApproval struct {
	ReviewID        string `json:"review_id"`
	ApprovedVersion int    `json:"approved_version"`
	ApprovedBy      Actor  `json:"approved_by"`
	Kind            string `json:"kind"`
}

// CheckBasisNamed, CheckBasisPullRequest and CheckBasisBranch are the kinds of thing a check's
// results are compared with: the one commit a reader named in `at`, the head of a pull request
// Dispatch holds for the check's issue, and a branch of the check's issue's repository or, for
// one result, of a repository the issue links a pull request in (CheckBasis.Repo).
const (
	CheckBasisNamed       = "named"
	CheckBasisPullRequest = "pull_request"
	CheckBasisBranch      = "branch"
)

// BasisLearnedReadAt and BasisLearnedUpdatedAt say which time a basis learned from a pull
// request carries: BasisLearnedReadAt is pull_request_heads.checked_at, when Dispatch last read
// the pull request from GitHub, and BasisLearnedUpdatedAt is event_at, the pull request's own
// update time as its newest webhook event carried it. The later of the two is the one shown, so
// a head a webhook moved after the last complete read prints GitHub's own time and never an
// older read time.
const (
	BasisLearnedReadAt    = "read_at"
	BasisLearnedUpdatedAt = "updated_at"
)

// ReasonNoPullRequestOrBranch, ReasonRepositoryUnreadable, ReasonReadFailed and ReasonNotMerged
// are why a check names nothing to compare its results with (CheckBlock.ComparedNothing), and the
// middle two why a result's commit cannot be placed (ResultCommitStands.Reason). They are kept
// apart because each is a different thing for a reader to do: there is no pull request and no
// branch to compare with, the App cannot read the repository, a read Dispatch makes did not
// answer, or Dispatch holds no merge of the work of an `after_merge` check's issue anywhere, in
// its own repository or through a pull request it links, so no commit can hold one yet.
const (
	ReasonNoPullRequestOrBranch = "no_pull_request_or_branch"
	ReasonRepositoryUnreadable  = "repository_unreadable"
	ReasonReadFailed            = "read_failed"
	ReasonNotMerged             = "not_merged"
)

// CommitAtBasis, CommitOtherCommit and CommitUnknown are where one result's commit stands: at
// one of the commits the check named, at another commit, or not known with the reason.
const (
	CommitAtBasis     = "at_basis"
	CommitOtherCommit = "other_commit"
	CommitUnknown     = "unknown"
)

// CurrencyCurrent and CurrencyOlder are the two words of CheckResult.Currency, the
// compatibility field the results read answers for `dispatch` clients older than pi-envoy
// 17.1.0. Those clients print the field beside each result and read nothing of the comparison
// (api/results_currency.go).
const (
	CurrencyCurrent = "current"
	CurrencyOlder   = "older"
)

// PassStandsYes, PassStandsNo and PassStandsUnknown answer the gate's question for one check:
// whether a pass of it stands at what the check compared its results with.
const (
	PassStandsYes     = "yes"
	PassStandsNo      = "no"
	PassStandsUnknown = "unknown"
)

// CheckBasis is one commit or branch a check's results are compared with. Commit is set for a
// `named` and a `pull_request` basis, Branch for a `branch` one, and PullRequest is the number
// of the pull request whose head the commit is. Merged is set on a `pull_request` basis whose
// pull request merged, whose commit is its final head: a reader tells it from an open pull
// request's head, and counts it apart. Repo is the `owner/repo` of a basis in a linked
// repository, one the check's issue links a pull request in and does not resolve to: the head
// of a pull request the issue links there, and a branch of it where the issue has a merged
// linked pull request. It is empty for every other basis, which is of the repository the
// check's issue resolves to or is the commit a reader named, so a reader can tell pull request
// #7 or branch main of the linked repository from those of the issue's own.
//
// MergeCommit is set on a `branch` basis where Dispatch holds the merge of the issue's work on
// that branch: the merge commit of the issue's newest merged pull request in that basis's
// repository on the branch it merged into, and on the default branch, where it merged into
// another, the merge commit of the pull request that landed that branch there. A result stands
// at the branch only at a commit whose history holds it. A branch basis names none where no merge
// is asked of its commits (the default branch of a `default_branch` check of an issue with no
// merged pull request anywhere), where no commit of it can count (a branch of the issue's own
// repository where its only merges are linked), and where Dispatch cannot learn or order the
// merge now.
type CheckBasis struct {
	Kind        string          `json:"kind" enum:"named,pull_request,branch"`
	Repo        string          `json:"repo,omitempty"`
	Commit      string          `json:"commit,omitempty"`
	Branch      string          `json:"branch,omitempty"`
	MergeCommit string          `json:"merge_commit,omitempty"`
	PullRequest *int            `json:"pull_request,omitempty"`
	Merged      bool            `json:"merged,omitempty"`
	LearnedAt   *BasisLearnedAt `json:"learned_at,omitempty"`
}

// BasisLearnedAt is when Dispatch last learned a pull request's head and which time that is
// (BasisLearnedReadAt, BasisLearnedUpdatedAt). A basis Dispatch learned neither way carries
// none.
type BasisLearnedAt struct {
	At   time.Time `json:"at"`
	Kind string    `json:"kind" enum:"read_at,updated_at"`
}

// CheckPassStands is the one line that answers the gate's question for a check: whether a pass
// of it stands at what it compared its results with, against the check's words now, and from
// which roles. Roles is empty for every answer but PassStandsYes. A pass whose check's words
// moved does not stand, and a retracted result counts for nothing. A pass recorded by a session
// that held no role of its recording issue (CheckResult.Role "") names no role: NoRole says
// that such a pass stands, and no role "" is ever in Roles.
//
// A `before_merge` check compared with heads has subjects, the heads a pass must stand at: each
// open pull request's head, or where the issue has none, the newest merged one's final head. A
// pass stands only when one stands at each subject, and Subjects says the state of each. Reason
// is PassStandsReasonPassAndFail where the answer is unknown because a pass and a fail that count
// at one commit, from any role, make that commit's state unknown (R4), and
// PassStandsReasonReadFailed where it is unknown because a read Dispatch makes did not answer:
// the check runs of a check CI proves that has no subject, or the time each merged pull request of
// an issue with none open merged, so that Dispatch cannot tell which of them is the newest. Read at
// one commit a reader named (`?at=`), a `before_merge` check has no subjects and answers as a
// subject at that commit does: PassStandsReasonFail where only a fail stands there,
// PassStandsReasonNoResult where nothing does and PassStandsReasonPassAndFail where both count
// there, with Results and Commit as below; a check CI proves is read there only where the named
// commit is the head of an open or a merged pull request of the issue (ciHeadsOf), in each
// repository whose pull request it heads: PassStandsReasonReadFailed where any of those reads
// did not answer, whatever the others read, and otherwise it answers from the read at the first
// head that commit is. Where the commit heads no pull request (not_derived_at), or the issue holds
// no open or merged pull request head at all (no_head), Dispatch reads no run there and it
// answers from the results recorded at that commit alone.
//
// An `after_merge` or a `default_branch` check is decided by its newest result that counts
// (R19): Reason is PassStandsReasonFail where that result is a fail, PassStandsReasonNoResult
// where no result counts, PassStandsReasonPassAndFail where a pass and a fail count at its
// commit, PassStandsReasonNotPlaced where the newest result is one Dispatch could not place, and
// PassStandsReasonReadFailed where the check compares with nothing for a read that did not
// answer. Results names the results that decide the answer, where the rule that answers names
// them, and Commit is their commit, absent where Results is empty.
type CheckPassStands struct {
	Answer   string              `json:"answer" enum:"yes,no,unknown"`
	Roles    []string            `json:"roles,omitempty"`
	NoRole   bool                `json:"no_role,omitempty"`
	Reason   string              `json:"reason,omitempty" enum:"pass_and_fail,fail,no_result,not_placed,read_failed,program_not_named,no_deploy,deploy_not_merged,no_result_from_deploy"`
	Subjects []PassStandsSubject `json:"subjects,omitempty"`
	Results  []string            `json:"results,omitempty"`
	Commit   string              `json:"commit,omitempty"`
	Deploy   *CheckDeploy        `json:"deploy,omitempty"`
}

// PassStandsSubject is one head a `before_merge` check's pass must stand at, and its state:
// PassStandsYes where a pass stands there; PassStandsNo with PassSubjectReasonFail where only a
// fail stands there, or PassSubjectReasonNoResult where nothing does; PassStandsUnknown with
// PassStandsReasonPassAndFail where a pass and a fail that count at one commit of a `before_merge`
// check, from any role, make that commit's state unknown, or with PassSubjectReasonReadFailed
// where the check is one CI proves and GitHub's check runs at that head could not be read. Roles
// names each role whose pass counts there, for PassStandsYes alone, and NoRole says that a pass of
// a session that held no role counts there. Results holds the ids of the
// results that decide the state: for PassStandsYes the newest pass of each role in Roles and,
// where NoRole is set, the newest pass of a session with no role, for
// PassStandsNo with PassSubjectReasonFail the newest fail, for PassStandsReasonPassAndFail the
// newest pass and the newest fail, and for PassSubjectReasonNoResult and
// PassSubjectReasonReadFailed none. CI is the read of a check CI proves at that head, in the
// repository of that head's pull request, and is absent for every other check.
type PassStandsSubject struct {
	Basis   CheckBasis `json:"basis"`
	Answer  string     `json:"answer" enum:"yes,no,unknown"`
	Reason  string     `json:"reason,omitempty" enum:"fail,no_result,pass_and_fail,read_failed"`
	Roles   []string   `json:"roles,omitempty"`
	NoRole  bool       `json:"no_role,omitempty"`
	Results []string   `json:"results,omitempty"`
	CI      *CheckCI   `json:"ci,omitempty"`
}

// The reasons a pass_stands answer and its subjects give. PassStandsReasonPassAndFail is a pass
// and a fail that count at one commit, from any role. PassSubjectReasonReadFailed is a subject
// alone: the check runs at that head, of a check CI proves, could not be read.
// PassStandsReasonReadFailed is the check's own: a read that decides it did not answer, with no
// subject to name it at (CheckPassStands). PassStandsReasonFail, PassStandsReasonNoResult and
// PassStandsReasonNotPlaced are an `after_merge` or `default_branch` check's own: its newest
// result that counts is a fail, no result counts, or its newest result is one Dispatch could not
// place. A `before_merge` check read at one commit a reader named gives PassStandsReasonFail and
// PassStandsReasonNoResult too, for that commit alone.
const (
	PassStandsReasonPassAndFail = "pass_and_fail"
	PassStandsReasonReadFailed  = "read_failed"
	PassStandsReasonFail        = "fail"
	PassStandsReasonNoResult    = "no_result"
	PassStandsReasonNotPlaced   = "not_placed"
	PassSubjectReasonFail       = "fail"
	PassSubjectReasonNoResult   = "no_result"
	PassSubjectReasonReadFailed = "read_failed"
)

// ResultCommitStands is where one result's commit stands against what its check compared with:
// CommitAtBasis with the basis it matched, CommitOtherCommit, or CommitUnknown with the reason
// (ReasonRepositoryUnreadable, ReasonReadFailed). It says nothing about the check's words,
// which CheckResult.CheckWordsMoved answers on its own. Repo is the `owner/repo` of the linked
// repository an other_commit or unknown answer is about: the one the result's commit is taken to
// be of (CheckResult.CommitRepo), one the check's issue links a pull request in and does not
// resolve to, which decided the answer, so a reader names that repository and not the issue's
// own. It is empty for every answer about the issue's own repository, and for at_basis, whose
// basis names a linked repository itself (CheckBasis.Repo).
type ResultCommitStands struct {
	Answer string      `json:"answer" enum:"at_basis,other_commit,unknown"`
	Basis  *CheckBasis `json:"basis,omitempty"`
	Reason string      `json:"reason,omitempty" enum:"repository_unreadable,read_failed"`
	Repo   string      `json:"repo,omitempty"`
}

// CheckResultRetracted is the retraction one result carries on a read of the results
// (check_result_retractions): why the result is wrong, who said so and when. The result itself
// is neither updated nor deleted, so a reader sees both records.
type CheckResultRetracted struct {
	Reason    string    `json:"reason"`
	Actor     Actor     `json:"actor"`
	CreatedAt time.Time `json:"created_at"`
}

// SpecCheckResultKindRun is the kind of every result of a check of the spec files, whether a CI
// job wrote it with its results token or Dispatch's own read of a CI-results run wrote it: one run
// of the check's test (SpecCheckResult.Kind).
const SpecCheckResultKindRun = "run"

// SpecCheckResult is one result of a check of the spec files at the commit a CI run tested, which
// a CI job wrote with its results token (POST /api/v1/projects/{key}/results) or Dispatch's own
// read of a CI-results run wrote (SpecCheckRecorder names which): Dispatch's id and record number
// for it, its kind, and the in-toto statement of the run. Seq orders the results as Dispatch
// recorded them, and the read orders by it. Nothing updates a stored result: another run, attempt
// or leg is another one.
type SpecCheckResult struct {
	ID          string               `json:"id"`
	Seq         int64                `json:"seq"`
	Kind        string               `json:"kind"`
	Attestation SpecCheckAttestation `json:"attestation"`
}

// SpecCheckAttestation is an in-toto Statement v1 (https://in-toto.io/Statement/v1): the subject
// it read, a commit of a repository, and the predicate of a spec check's result.
type SpecCheckAttestation struct {
	Type          string               `json:"_type"`
	Subject       []AttestationSubject `json:"subject"`
	PredicateType string               `json:"predicateType"`
	Predicate     SpecCheckPredicate   `json:"predicate"`
}

// AttestationSubject is one subject of an in-toto statement: its name and its digests by
// algorithm. A spec check result's one subject is git+https://github.com/<repository> with the
// digest gitCommit, the commit the job tested.
type AttestationSubject struct {
	Name   string            `json:"name"`
	Digest map[string]string `json:"digest"`
}

// SpecCheckPredicate is what a spec check's result says. Dispatch writes every field from the
// results token or its own read of the run, from GitHub and from the spec files at the commit,
// except Verdict and Observed, which the job wrote: Check and ProcedureDigest are the check as the
// files hold it, Test its test part, Job and Leg the name of the run's check run cut at its last
// " (", Run the run the result was written in, and Recorder who wrote it.
type SpecCheckPredicate struct {
	Project         string            `json:"project"`
	Check           string            `json:"check"`
	ProcedureDigest string            `json:"procedure_digest"`
	Test            SpecCheckTest     `json:"test"`
	Verdict         string            `json:"verdict"`
	Observed        string            `json:"observed"`
	Job             string            `json:"job"`
	Leg             string            `json:"leg"`
	Run             SpecCheckRun      `json:"run"`
	Recorder        SpecCheckRecorder `json:"recorder"`
	RecordedAt      time.Time         `json:"recorded_at"`
}

// SpecCheckTest is the test part of a check: the runner and the selector that pick one test, and
// the job whose reports alone count for the check.
type SpecCheckTest struct {
	Runner   string `json:"runner"`
	Selector string `json:"selector"`
	Job      string `json:"job"`
}

// SpecCheckRun is the GitHub Actions run a result was written in, as its token names it or as
// Dispatch read it.
type SpecCheckRun struct {
	Repository        string `json:"repository"`
	WorkflowRef       string `json:"workflow_ref"`
	Ref               string `json:"ref"`
	EventName         string `json:"event_name"`
	RunID             string `json:"run_id"`
	Attempt           int    `json:"attempt"`
	CheckRunID        string `json:"check_run_id"`
	RunnerEnvironment string `json:"runner_environment"`
}

// SpecCheckRecorder is who wrote a result. A result a CI job wrote with its results token (POST
// /api/v1/projects/{key}/results) names the session of the run's workflow and the broker's
// principal of it, as the token proved them, and no Read. A result Dispatch wrote from its own read
// of a CI-results run names that read: the one session every such result carries
// (specresults.ReadSession), the principal of the run's workflow in the broker's spelling, and
// Read, the run and attempt read. It names no person: the airlock authenticated a run, or Dispatch
// read one, and the person a result entry names is the broker's configuration, who ran no test.
// Read is the one member a release before it does not know, and a reader that knows only Session
// and Principal reads both on every result.
type SpecCheckRecorder struct {
	Session   string        `json:"session"`
	Principal string        `json:"principal"`
	Read      SpecCheckRead `json:"read,omitzero"`
}

// SpecCheckRead names Dispatch's read of a CI-results run, on a result that read wrote: the run's
// repository (owner/name, lowercased), its id and the attempt read, the key the read is recorded
// once under. A result a results token wrote carries none.
type SpecCheckRead struct {
	Repository string `json:"repository"`
	RunID      string `json:"run_id"`
	Attempt    int    `json:"attempt"`
}

// SpecCheckRunRead is one read Dispatch recorded of an attempt of a CI-results run
// (spec_check_run_reads): the run's repository (owner/name, lowercased), its id and the attempt
// read, spelled as the recorder.read of a result that read wrote spells them; the path of the
// run's own workflow file and its event as GitHub names them; the outcome, recorded (the read
// wrote the run's results) or refused (the run failed a condition of the read and it wrote
// none); a refusal's code and words, each the empty string on a recorded read; how many results
// the read wrote, 0 on a refusal; and when its row was written, in UTC.
type SpecCheckRunRead struct {
	SpecCheckRead
	WorkflowPath string    `json:"workflow_path"`
	Event        string    `json:"event"`
	Outcome      string    `json:"outcome" enum:"recorded,refused"`
	ReasonCode   string    `json:"reason_code"`
	Reason       string    `json:"reason"`
	Results      int       `json:"results"`
	ReadAt       time.Time `json:"read_at"`
}

// CheckResult is one result recorded against a `check` block of an issue's Verification
// document (check_results). IssueKey is the issue it was recorded on, which may be a descendant
// of CheckIssueKey, the issue whose Verification document holds the check. CheckVersion and
// CheckSHA256 are the block's changed_version and text_sha256 when the result was recorded, so
// a read can tell a result whose check has been reworded since: one whose check's digest and
// version both moved, since a block respelled by another renderer version takes a new digest
// and keeps its changed version (refs.BlockIndexing.KeepRespelled). CommitStands,
// CheckWordsMoved and Retracted are read when the results are read and are absent from the
// record's own answer. Role is the role that the recording session held on IssueKey when the
// result was recorded, as the Legion daemon published it (issue_role_session_holders), and "" for a
// session or a person that held none, or for a session whose credential did not prove it on a
// project that records proven sessions; the role a request names is never stored
// (dispatch://INFRA-3994). A result Dispatch derives from a CI check run holds "ci" (the
// producer, never a role a session held). A row recorded by an earlier release holds the role its
// request named.
type CheckResult struct {
	ID              string    `json:"id"`
	IssueKey        string    `json:"issue_key"`
	CheckIssueKey   string    `json:"check_issue_key"`
	CheckArtifactID string    `json:"check_artifact_id"`
	CheckBlockID    string    `json:"check_block_id"`
	CheckVersion    int       `json:"check_version"`
	CheckSHA256     string    `json:"check_sha256"`
	Role            string    `json:"role"`
	Surface         string    `json:"surface"`
	Run             string    `json:"run"`
	Observed        string    `json:"observed"`
	CommitSHA       string    `json:"commit_sha"`
	NegativeControl string    `json:"negative_control"`
	Failed          int       `json:"failed"`
	Skipped         int       `json:"skipped"`
	Excluded        int       `json:"excluded"`
	Verdict         string    `json:"verdict"`
	Screenshots     []string  `json:"screenshots"`
	Session         string    `json:"session"`
	Actor           Actor     `json:"actor"`
	CreatedAt       time.Time `json:"created_at"`
	EventSeq        *int64    `json:"event_seq,omitempty"`
	// NotCounted is why this result counts for nothing, where it does. No surface counts such a
	// result as evidence, a reader prints it after "It counts for nothing: ", and it is left out of
	// the JSON on every result that counts.
	NotCounted string `json:"not_counted,omitempty"`
	// CommitRepo is the linked repository the record route took CommitSHA to be of
	// (check_results.commit_repo), one the check's issue links a pull request in and does not
	// resolve to: one with an open or merged linked pull request that GitHub said holds the
	// commit, and no other. A linked read that did not answer, where no repository was shown to
	// hold the commit, and a failed read of the issue's links store no row at all. It is nil for
	// every other result: a commit of the issue's own repository, a commit whose read there did
	// not answer and that no linked repository was shown to hold, and a result nothing was asked
	// about. The results read compares a branch check's result with that repository's branches,
	// reads a `before_merge` result's pull requests through it, and decides such a result by it
	// where it is set, and names it in CommitStands.Repo where it decided an other_commit or
	// unknown answer. It is no part of the wire shape.
	CommitRepo *string `json:"-"`
	// CheckSubject and CheckProgram snapshot the resolved block for deploy event recipients.
	// They are stored facts, not recorder input or fields on a result's wire shape.
	CheckSubject string `json:"-"`
	CheckProgram string `json:"-"`
	// ObservedTree is the ProseMirror tree Observed is shown as, present only on the results read
	// for a caller that sent `Dispatch-Trees: 1`.
	ObservedTree DisplayTree `json:"observed_tree,omitempty"`
	// CommitStands is where this result's commit stands against what its check compared with,
	// and CheckWordsMoved whether the check's words moved after the result was recorded, which
	// CheckSHA256 and CheckVersion beside the check's SHA256 and Version decide: the words moved
	// where both differ (api's comparisonReader.answer says why). They are two facts and two
	// fields: a result at the compared commit under an older wording is both, and one word for
	// both would hide which.
	CommitStands    *ResultCommitStands   `json:"commit_stands,omitempty"`
	CheckWordsMoved *bool                 `json:"check_words_moved,omitempty"`
	Retracted       *CheckResultRetracted `json:"retracted,omitempty"`
	// Currency is a compatibility field, derived from the three above only on GET
	// /api/v1/issues/{key}/results with no ?at=, for dispatch clients older than pi-envoy
	// 17.1.0. It is left out wherever neither word is true (api/results_currency.go), and
	// removed once no client older than pi-envoy 17.1.0 is in use.
	Currency string `json:"currency,omitempty" enum:"current,older" description:"A compatibility field answered only by GET /api/v1/issues/{key}/results with no ?at=, for dispatch clients older than pi-envoy 17.1.0, which print it beside each result and read none of commit_stands, check_words_moved and retracted; read those instead. current: commit_stands is at_basis, check_words_moved is false and no retraction stands. older: commit_stands is other_commit, or it is at_basis and check_words_moved is true. Left out otherwise (commit_stands unknown, a retracted result at its basis under the check's words now). It is removed once no client older than pi-envoy 17.1.0 is in use."`
}

// CheckResultRetraction is the record that says one stored result is wrong
// (check_result_retractions). It names the result and keeps the reason and the actor. The
// result itself is neither updated nor deleted, so a reader sees both records. One result
// takes one retraction, which the table's key holds.
type CheckResultRetraction struct {
	ResultID  string    `json:"result_id"`
	Reason    string    `json:"reason"`
	Session   string    `json:"session"`
	Actor     Actor     `json:"actor"`
	CreatedAt time.Time `json:"created_at"`
	EventSeq  *int64    `json:"event_seq,omitempty"`
}

// CheckBlock is one `check` block of a Verification document as a result read shows it: where it
// lives, its attributes, the version its words last changed in and their digest, and every
// result recorded against it from any issue, newest first. CICheck is the block's `ci_check` as
// stored, spaces included. A blank value is served as stored, not as "", so CICheck is "" only
// where the block stores no `ci_check` or an empty one. CIRepo is the block's `ci_repo` as
// written: the repository, owner/repo, whose CI runs the check's `ci_check`, and "" where the
// block names none. CI is what Dispatch read of the run that `ci_check` names, set only for a
// check CI proves, and CI.Run is that run's name. Such a check's one result is the one derived
// from that run. Text is the block's words with each link's text
// and no link target: every word that writes a URL with a scheme is dropped, and each dispatch://
// address stays as written; TextTree is the block's own
// content whole, links and references kept, as the reader is shown it, present only for a
// caller that sent `Dispatch-Trees: 1`. Subject is what the check reads, its `subject` as stored:
// code, production or graph, and "" where the block names none, which reads as code. Program is
// the deployed program it reads, its `program` as stored, "" where it names none. Serves is the
// references the block's `serves` attribute names, each as the block writes it, in the block's
// order, and absent on a block that names none.
type CheckBlock struct {
	BlockID         string        `json:"block_id"`
	Ref             string        `json:"ref"`
	IssueKey        string        `json:"issue_key"`
	ArtifactID      string        `json:"artifact_id"`
	Text            string        `json:"text"`
	TextTree        DisplayTree   `json:"text_tree,omitempty"`
	When            string        `json:"when"`
	Surface         string        `json:"surface"`
	Run             string        `json:"run"`
	NegativeControl string        `json:"negative_control"`
	Serves          []string      `json:"serves,omitempty"`
	CICheck         string        `json:"ci_check,omitempty"`
	CIRepo          string        `json:"ci_repo,omitempty"`
	Subject         string        `json:"subject,omitempty" enum:"code,production,graph"`
	Program         string        `json:"program,omitempty"`
	CI              *CheckCI      `json:"ci,omitempty"`
	Version         int           `json:"version"`
	SHA256          string        `json:"sha256"`
	Results         []CheckResult `json:"results"`
	// ComparedWith is every commit and branch this check's results are compared with, in the
	// order they are asked about, and ComparedNothing is why there are none where it is empty
	// (ReasonNoPullRequestOrBranch, ReasonRepositoryUnreadable, ReasonReadFailed,
	// ReasonNotMerged).
	ComparedWith    []CheckBasis    `json:"compared_with"`
	ComparedNothing string          `json:"compared_nothing,omitempty" enum:"no_pull_request_or_branch,repository_unreadable,read_failed,not_merged"`
	PassStands      CheckPassStands `json:"pass_stands"`
}

// CIStatePass, CIStateFail, CIStateNoResult and CIStateUnread are what the read of a check CI
// proves answered (CheckCI.State): the named run passed, it failed, nothing the read found proves
// the check either way, or a read that decides it did not answer: GitHub's, or Dispatch's own read
// of when each merged pull request of an issue with none open merged, where it cannot tell which
// of them is the newest (the case read_failed). Only a pass and a fail carry a result.
const (
	CIStatePass     = "pass"
	CIStateFail     = "fail"
	CIStateNoResult = "no_result"
	CIStateUnread   = "unread"
)

// CheckCI is what Dispatch read of the GitHub check run a check CI proves names, at one head of
// the check's issue, in the repository of that head's pull request: the run's name, the state of
// the check, the case that decided it (a conclusion GitHub wrote, or one of the cases of no
// conclusion), one sentence naming that case, and the line the pull-request body carries for the
// check. Dispatch reads it at the head of each open pull request of the issue, or, where none is
// open, at the final head of the newest merged one, and in a read at a commit (?at=) at that
// commit too, in each repository where it heads an open or a merged pull request of the issue;
// for a check that carries `ci_repo`, at those heads of the issue's pull requests in that
// repository alone. A check's own `ci` is the read of the open pull request of the highest number
// among them, or in a read at a commit the read at the first head that commit is, and the check's
// pass_stands, not its `ci`, is the verdict there; each subject of the check carries the read at
// its head.
//
// Commit and Repo name the head the read is of: its commit, and the repository of the pull
// request whose head it is, where the check runs were read. Two repositories may hold one commit,
// each with runs of its own there, so a reader tells the reads of one head apart by both. Neither
// is set where Dispatch read no head (the cases no_head and read_failed), but for one: in the case
// no_head, where the check carries `ci_repo`, Repo names that repository, the one whose CI runs
// the check's `ci_check`, though Dispatch read no head there. In a read at a commit that heads no
// open or merged pull request of the issue, or none in the check's `ci_repo` where it carries one
// (the case not_derived_at), Commit is that commit and Repo is not set: Dispatch read no check run
// there. Result is the id of the
// result the read derived from the run (CheckResult.ID, `ci-run:` and the check run's id), set
// where the run passed or failed and only there: a reader picks the derived result of a head by
// this id, never by the words of Line.
type CheckCI struct {
	Run    string `json:"run"`
	State  string `json:"state" enum:"pass,fail,no_result,unread"`
	Case   string `json:"case"`
	Detail string `json:"detail"`
	Line   string `json:"line"`
	Commit string `json:"commit,omitempty"`
	Repo   string `json:"repo,omitempty"`
	Result string `json:"result,omitempty"`
}

// IssueCoverage is what each requirement of an issue's spec lacks: the requirements the spec
// marks, in document order, and one Gaps line per gap, which `dispatch read --issue` prints
// after `Coverage: `. HasPlan says whether the issue has a plan document; before it has one, a
// requirement with no plan task is no gap.
// Nothing is ever refused for a gap.
type IssueCoverage struct {
	Issue          string                `json:"issue"`
	SpecArtifactID string                `json:"spec_artifact_id"`
	HasPlan        bool                  `json:"has_plan"`
	Requirements   []RequirementCoverage `json:"requirements"`
	Gaps           []string              `json:"gaps"`
}

// RequirementCoverage is one `requirement` block of an issue's spec and what serves it: the
// `check` and `plan_task` blocks of any document of that issue or of any descendant issue, at
// any status, that name it in `serves`, but for a block at node state proposed, which is a
// question still open and serves nothing yet. Gaps is this requirement's own gap lines, the ones
// IssueCoverage.Gaps carries for it, so a reader draws them beside the requirement without
// parsing the sentence back. Text and TextTree are the requirement's words as a CheckBlock's
// are: the words with no link target and each dispatch:// address as written, and the block's
// whole content as a tree. State is the node state the store holds for the requirement's block
// (graphstore.NodeStates), live where it holds no row: a requirement at proposed is a question
// still open, which raises no gap (spec requirement r-proposed). A server of the release before
// answers no State during a roll, so the OpenAPI document marks it optional (`omitempty`, which
// drops no State of this build, every requirement holding one) and a reader takes a requirement
// that carries none as live.
type RequirementCoverage struct {
	BlockID   string      `json:"block_id"`
	Ref       string      `json:"ref"`
	Text      string      `json:"text"`
	TextTree  DisplayTree `json:"text_tree,omitempty"`
	State     string      `json:"state,omitempty" enum:"live,gone,proposed,settled,overtaken"`
	Checks    int         `json:"checks"`
	PlanTasks int         `json:"plan_tasks"`
	Gaps      []string    `json:"gaps"`
}

// CheckResultEventPayload is the payload of result.recorded, appended on the check's issue: the
// result, the issue it was recorded on (Issue, which is the check's issue only when the result
// was recorded there) and the check it proves.
type CheckResultEventPayload struct {
	ResultID        string `json:"result_id"`
	Issue           string `json:"issue"`
	CheckIssue      string `json:"check_issue"`
	CheckArtifactID string `json:"check_artifact_id"`
	CheckBlockID    string `json:"check_block_id"`
	CheckVersion    int    `json:"check_version"`
	When            string `json:"when"`
	Verdict         string `json:"verdict"`
	Role            string `json:"role"`
	CommitSHA       string `json:"commit_sha"`
}

// CheckResultRetractedEventPayload is the payload of result.retracted, appended on the check's
// issue as result.recorded is: the retracted result, the issue it was recorded on (Issue, which
// is the check's issue only when the result was recorded there), the check it claimed to prove,
// and why it is wrong.
type CheckResultRetractedEventPayload struct {
	ResultID     string `json:"result_id"`
	Issue        string `json:"issue"`
	CheckIssue   string `json:"check_issue"`
	CheckBlockID string `json:"check_block_id"`
	CommitSHA    string `json:"commit_sha"`
	Reason       string `json:"reason"`
}

// RoleUndeliveredEventType is the event Dispatch's outbox appends on an event's own owner when its
// copy for a role reached no session: every copy the outbox kept for the role on the role's kept
// lane ended its hour with no session holding the role (RoleUndeliveredExpired), or Envoy no longer
// held the last copy to keep it again (RoleUndeliveredCopyGone). The outbox writes it as a system
// actor, so it wakes no route and reaches no role (events.Broker.Notify); a person reads it in the
// owner's history, and a session that follows the owner's topic is sent it.
const RoleUndeliveredEventType = "role.undelivered"

// SystemMessage is a message Dispatch itself writes on an issue, as one of its own system actors
// (api.Background.PostSystemMessage): ID is the id it is stored under, which its writer chooses so
// that a post made again writes no second message, IssueKey the issue it is posted on, and Body
// its markdown. Dispatch's outbox posts the message that names the events a role did not take
// with it.
type SystemMessage struct {
	ID       string
	IssueKey string
	Body     string
}

// The reasons a role.undelivered event gives (RoleUndeliveredEventPayload.Reason).
const (
	// RoleUndeliveredExpired: each of the copy's keeps ended its hour with no session taking it.
	RoleUndeliveredExpired = "expired"
	// RoleUndeliveredCopyGone: the stream no longer held the copy that expired - its retention
	// passed it, or a stream created again since holds another message at its sequence - so the
	// outbox had nothing to keep again.
	RoleUndeliveredCopyGone = "copy_gone"
)

// RoleUndeliveredEventPayload is the payload of role.undelivered (RoleUndeliveredEventType): the
// event whose copy reached no session (EventID, EventType), the role it was routed to, how many
// times its copy was kept on the role's kept lane, when the last copy was kept and when Envoy
// dropped it, and why the outbox stopped.
type RoleUndeliveredEventPayload struct {
	EventID   int64     `json:"event_id"`
	EventType string    `json:"event_type"`
	Role      string    `json:"role"`
	Keeps     int       `json:"keeps"`
	KeptAt    time.Time `json:"kept_at"`
	DroppedAt time.Time `json:"dropped_at"`
	Reason    string    `json:"reason"`
}

// ArtifactHumanEditedEventPayload is the payload of artifact.human_edited, which Dispatch appends
// once a document has been quiet for a while after a person's settled browser edit: the versions
// the quiet window spans (FromVersion is the one before the window's first person's version,
// ToVersion the window's last person's version), the people who wrote them, and the unified diff
// of the two versions' stored markdown, cut at its last line end within 4,096 bytes, with
// DiffTruncated saying it was cut.
type ArtifactHumanEditedEventPayload struct {
	ArtifactID    string   `json:"artifact_id"`
	Name          string   `json:"name"`
	FromVersion   int      `json:"from_version"`
	ToVersion     int      `json:"to_version"`
	Editors       []string `json:"editors"`
	Diff          string   `json:"diff"`
	DiffTruncated bool     `json:"diff_truncated"`
}

// ArtifactBlock is an addressable document block and its byte range in canonical markdown. Table
// lists a table block's rows and cells; nil for every other block. Attributes is a typed block's
// attributes in the order its type declares them, which is the order its opening line writes
// them; a block of no declared type carries none. Embedding is where meaning search stands on
// the block (BlockEmbedded, BlockEmbeddingPending, BlockNotEmbedded), which the blocks route
// sets and nothing that only indexes blocks does.
type ArtifactBlock struct {
	ID            string                `json:"id"`
	Type          string                `json:"type"`
	From          int                   `json:"from"`
	To            int                   `json:"to"`
	Token         string                `json:"token"`
	References    BlockReferences       `json:"references"`
	Attributes    []BlockAttributeValue `json:"attributes,omitempty"`
	Table         *BlockTable           `json:"table,omitempty"`
	Embedding     string                `json:"embedding,omitempty"`
	DescendantIDs []string              `json:"-"`
}

// TextAsk is one entry of the asks member the text routes answer (GET
// /api/v1/artifacts/{id}/text and its issue and project slug variants): an ask block of the
// markdown they serve, in document order, with its answer as the ask's node holds it - its
// answer_state, answered_by, answered_at, selected and answer tuples, read as the Decisions read's
// entries read them - and the asks row saying only which ask indexes the block. A person's answer
// is held once, on the ask's node, so that markdown holds none of it; each field carries the name
// and the value the server-owned attribute of the block carried in the release before. State is
// the block's ask's state, open where its node holds none; for a copy of an ask of another
// document of the same owner, the source's, with CopiedFrom the source's id and
// CopiedFromDocument its document's dispatch:// address; for a block of a closed issue's document
// that no settlement has indexed, resolved; and absent for any other block no ask indexes yet, a
// question nobody has opened, which the text routes showed with no state before they took the
// attributes off. AnsweredBy (the answerer's login as the node's person holds it), AnsweredAt (RFC
// 3339), Selected (empty where no option was chosen) and Answer (absent where the answer has no
// words) are present on an answered ask alone.
type TextAsk struct {
	BlockID            string    `json:"block_id"`
	State              string    `json:"state,omitempty" enum:"open,answered,resolved"`
	AnsweredBy         string    `json:"answered_by,omitempty"`
	AnsweredAt         string    `json:"answered_at,omitempty"`
	Selected           *[]string `json:"selected,omitempty"`
	Answer             *string   `json:"answer,omitempty"`
	CopiedFrom         string    `json:"copied_from,omitempty"`
	CopiedFromDocument string    `json:"copied_from_document,omitempty"`
}

// BlockAttributeValue is one attribute a typed block carries: the name its type declares it
// under, the value the block holds, as its opening line writes it with no escape and no quotes
// (pmdoc.TypedBlockAttributes), and the kind the block schema declares that attribute
// (pmdoc.BlockAttributeSchema.Kind). A reader follows a block[] attribute's value as the block
// references it holds and reads every other kind as text, rather than taking a value for a
// pointer because it reads like one: a check's run may quote a dispatch:// URL.
type BlockAttributeValue struct {
	Name  string `json:"name"`
	Value string `json:"value"`
	Kind  string `json:"kind"`
}

// BlockTable is a table block's rows in child order, the header row first, as GET
// /api/v1/artifacts/{id}/blocks, and /api/v2's document reads under include=blocks, list them
// under the table: each row and cell placed as GET /api/v1/artifacts/{id}/blocks/{block_id} and
// GET /api/v2/artifacts/{id}/blocks/{block_id} place it, from the same live tree.
type BlockTable struct {
	Rows []BlockTableRow `json:"rows"`
}

// BlockTableRow is one row of a table: its block id ("" for a row the live document has not
// stamped yet), its index among the table's rows (0 the header row, the index delete_row takes)
// and its cells in child order.
type BlockTableRow struct {
	ID    string           `json:"id"`
	Index int              `json:"index"`
	Cells []BlockTableCell `json:"cells"`
}

// BlockTableCell is one cell of a table row: its block id ("" for a cell the live document has not
// stamped yet), its row index, its column (its index in its row, the index delete_column takes, so
// a cell spanning columns counts once), the opening words of the header cell drawn above it ("" where
// none is) and its own opening words.
type BlockTableCell struct {
	ID     string `json:"id"`
	Row    int    `json:"row"`
	Column int    `json:"column"`
	Header string `json:"header"`
	Text   string `json:"text"`
}

// BlockReferences counts rows whose inline anchor is pinned to a document block;
// table blocks include anchors pinned to descendant cells.
type BlockReferences struct {
	Comments int `json:"comments"`
	Asks     int `json:"asks"`
}

// BlockPath is where a block stands in its document: GET /api/v1/artifacts/{id}/blocks/{block_id}'s
// and GET /api/v2/artifacts/{id}/blocks/{block_id}'s answer, and the anchor_block a comment's or
// ask's single read carries for its anchor's block. Derived from the live document at read time;
// nothing stores it.
type BlockPath struct {
	ID    string           `json:"id"`
	Type  string           `json:"type"`
	Path  []BlockPathEntry `json:"path"`
	Table *TablePosition   `json:"table,omitempty"`
}

// BlockPathEntry is one node on a block's path from the document's top-level block down to the
// block: its type, block id ("" for a node the live document has not stamped yet) and index
// among its parent's children.
type BlockPathEntry struct {
	Type  string `json:"type"`
	ID    string `json:"id"`
	Index int    `json:"index"`
}

// TablePosition places a block in the table holding it. Row is the row's index (0 the header row)
// and Column the cell's index in its row, the indexes delete_row and delete_column take; Row is
// nil for the table block, Column and Header for the table and a row block. Header is the text of
// the header cell drawn above the cell's column once colspans and rowspans take their places, ""
// where no header cell covers it. Cells is each cell of the row as its opening words; nil for the
// table block.
type TablePosition struct {
	ID     string   `json:"id"`
	Row    *int     `json:"row"`
	Column *int     `json:"column"`
	Header *string  `json:"header"`
	Cells  []string `json:"cells"`
}

// AnchorPosition is where a comment's or an ask's anchor's block stands in the live document. Set
// by the single-record reads (GET /api/v1/comments/{id}, GET /api/v1/asks/{id}, GET
// /api/v2/comments/{id}, GET /api/v2/asks/{id}) and by the ask an /api/v2 write of one answers
// (api.completeWrittenAskV2), never by lists or events.
type AnchorPosition struct {
	// AnchorBlock is nil when there is no anchor, the anchor names no block, the block has left
	// the document, or the document could not be read, which AnchorBlockError then names.
	AnchorBlock *BlockPath `json:"anchor_block,omitempty"`
	// AnchorBlockError is why AnchorBlock is absent when the document could not be read: the code
	// the API answers that error with elsewhere (DOC_SERVICE_UNAVAILABLE, DOC_SCHEMA,
	// DOC_NEWER_CONTENT, DOCUMENT_UNLOADABLE, INTERNAL); empty otherwise.
	AnchorBlockError string `json:"anchor_block_error,omitempty"`
}

// Version is an immutable artifact version.
type Version struct {
	Number    int       `json:"number"`
	Named     bool      `json:"named"`
	Summary   *string   `json:"summary"`
	Authors   []Actor   `json:"authors"`
	CreatedAt time.Time `json:"created_at"`
	// Size is how many bytes the version stores: a file's or an image's bytes, or a document's
	// markdown, the rendering the version recorded.
	Size *int    `json:"size,omitempty"`
	MIME *string `json:"mime,omitempty"`
	// SHA256 is the sha256 (hex) of the bytes of a version stored as bytes: a file's or an
	// image's version, or a document's version that an upload of a file made, which the insert
	// of such a version writes (queueFileVersion) and artifact_versions.sha256 holds. A document
	// version, stored as its markdown, never carries it in an artifact's list of versions. `dispatch
	// doc-read --version` (packages/envoy-client/src/dispatch-commands/documents.ts,
	// docReadCommand) reads a document's version that carries it as bytes, as a file is read, so a
	// change that hashes a document's markdown into this field must change that reader too. The
	// JSON answer of one document version (serveArtifactVersion) sets it to the sha256 of
	// the markdown it answers.
	SHA256 *string `json:"sha256,omitempty"`
	// Token is a file's or an image's version token (FileVersionToken): what an upload replacing
	// that version names as its precondition's document token, and what `dispatch doc-read`
	// prints for it. Every read of a version row states it (StateFileTokens). A document's version
	// carries none here, since a document's token is its live tree's (GET
	// /api/v1/artifacts/{id}/text, GET /api/v2/artifacts/{id}?include=text).
	Token *string `json:"token,omitempty"`
}

// FileVersionToken is the token of a file's or an image's version whose bytes have the SHA-256
// sha (hex), written as a document token is. It is the one place the token is made, for the
// reads that state it and the upload that checks it, so what `dispatch doc-read` prints is what
// the upload compares.
func FileVersionToken(sha string) string {
	return "sha256:" + sha
}

// StateFileTokens sets each version's Token from its SHA256 where kind, the artifact's, is a
// file or an image, for versions read from their rows. A document's versions get none whatever
// their rows hold: a document's token is its live tree's, and a hash its row held would be no
// token an upload of it takes. A file's version stored with no hash gets none either, so an
// upload naming a token for it is refused.
func StateFileTokens(kind string, versions []Version) {
	if kind != "file" && kind != "image" {
		return
	}
	for index := range versions {
		if sha := versions[index].SHA256; sha != nil {
			token := FileVersionToken(*sha)
			versions[index].Token = &token
		}
	}
}

// VersionSize is the SQL a version's Size is selected with, over artifact_versions aliased v. A
// file or image row records its size; a document row holds its markdown, whose length octet_length
// takes from the stored value's header, so reading a document's size neither renders the document
// nor reads its markdown, out of TOAST or otherwise.
const VersionSize = `coalesce(v.size, octet_length(v.markdown))`

// Ask is a question with either a human answer or a recorded closure reason.
type Ask struct {
	ID         string  `json:"id"`
	IssueKey   *string `json:"issue_key"`
	ArtifactID *string `json:"artifact_id"`
	// BlockID is the typed block this indexed ask represents; nil is a row-only ask.
	BlockID *string `json:"block_id"`
	// BlockArtifactID identifies the document holding BlockID. It is internal to
	// Dispatch's answer write-back; row ownership remains issue or unlinked document.
	BlockArtifactID *string            `json:"-"`
	AnchorArtifact  *AskAnchorArtifact `json:"anchor_artifact,omitempty"`
	BlockArtifact   *AskBlockArtifact  `json:"block_artifact,omitempty"`
	Author          Actor              `json:"author"`
	// Kind is "question" for ordinary asks, whose asker chooses the options, and
	// "approval" for server-created document reviews.
	Kind     string      `json:"kind"`
	Question string      `json:"question"`
	Options  []AskOption `json:"options"`
	Multiple bool        `json:"multiple"`
	Urgency  string      `json:"urgency"`
	Anchor   *Anchor     `json:"anchor"`
	AnchorPosition
	State         string         `json:"state"`
	Answer        *AskAnswer     `json:"answer"`
	Resolution    *AskResolution `json:"resolution,omitempty"`
	OpenedEventID *int64         `json:"opened_event_id,omitempty"`
	CreatedAt     time.Time      `json:"created_at"`
	// ReferencedByCount is batched with ask-list reads so a card can suppress an empty backlink
	// disclosure without issuing one graph request per ask. It is absent from /api/v1's ask write
	// answers and present in /api/v2's, whose write and no-op alike count the backlinks as the
	// caller (api.writtenAskV2's readBack).
	ReferencedByCount *int `json:"referenced_by_count,omitempty"`
	// Revision is the current revision of the ask's parts, the number a reference to one of them
	// pins (`dispatch://<key>/ask/<id>#b-<part>@v<N>`). Batched with the part ids of the options
	// and the answer (api.attachAskPartIDs), so it is absent from /api/v1's ask write answers,
	// present in /api/v2's (api.writtenAskV2's readBack), and zero while the ask's parts are not
	// indexed yet, where no revision can be pinned.
	Revision int     `json:"revision,omitempty"`
	EditedAt *string `json:"edited_at"`
	// Approval names the document an approval ask is about; nil for questions.
	Approval *AskApproval `json:"approval,omitempty"`
	// ApprovalArtifact is the document Approval.ArtifactID names, hydrated the same way
	// AnchorArtifact and BlockArtifact are: live, by its current slug and primary flag, not a
	// snapshot from when the request opened. nil for questions, and for an approval ask whose
	// document has since been deleted.
	ApprovalArtifact *AskAnchorArtifact `json:"approval_artifact,omitempty"`
	// AskedOf is the person this ask waits on: the canonical login of somebody who has signed in
	// to Dispatch. It is empty until a person hands the ask on, and an empty field means the ask
	// waits on the assignee of its issue, or on its project's default assignee while the issue
	// holds nobody, which is where every ask starts.
	AskedOf *string `json:"asked_of"`
	// AskedOfBy is the person who last handed the ask on and AskedOfAt when they did; both are
	// empty until somebody first hands the ask on. A hand-on to the assignee of the ask's own
	// issue empties AskedOf and still writes both, so the ask card can say who gave it back.
	AskedOfBy *string    `json:"asked_of_by"`
	AskedOfAt *time.Time `json:"asked_of_at"`
	// WaitingOn is whose reply an open ask needs next: a moved approval request stays with its
	// agent while RequestedVersion is below Version, and a hand-back returns it to the human until
	// a reply newer than the one it answered decides it. Set on ask reads only (inbox rows, ask lists,
	// the ask detail), never on the ask.* event payloads; empty for answered and resolved asks.
	WaitingOn string `json:"waiting_on,omitempty"`
	// WaitingOnPerson is the person an ask waits on, in three steps: AskedOf once somebody has
	// handed the ask on, then the assignee of its issue, then the default assignee of its
	// project (api.askedOfPersonExpression), which every project names, so every ask names a
	// person. Set on ask reads only (inbox rows, ask lists, the ask detail), never on the ask.*
	// event payloads.
	WaitingOnPerson string `json:"waiting_on_person,omitempty"`
	// Rewrite is the ask's rewrite where one runs, was written or failed (TextRewrite). Set on
	// ask reads only (api.loadAskReadDetails, api.loadAskEditsAndRewrite), never on the ask.* event
	// payloads.
	Rewrite *TextRewrite `json:"rewrite,omitempty"`
}

// AskAnchorArtifact is the document containing an ask's quoted anchor.
type AskAnchorArtifact struct {
	Project string `json:"project"`
	Slug    string `json:"slug"`
	Name    string `json:"name"`
	Primary bool   `json:"primary"`
}

// AskBlockArtifact is the document containing a typed ask block.
type AskBlockArtifact struct {
	ID      string `json:"id"`
	Slug    string `json:"slug"`
	Primary bool   `json:"primary"`
}

// AskApproval is what an approval ask names: Documents, one entry per document the request
// covers, each at the version it names. A request opened on a spec with its issue's Verification
// document names two; every other request names one. Each document's Version follows that
// document's latest settled version while the ask remains open, and its RequestedVersion is the
// version of it the agent most recently handed to a human, so a lower value means the agent is
// revising the moved request. Approved names the first document's newest approval as the request
// was opened, so a request to approve again says which approval it follows; a request on a
// document nobody has approved carries none. A version move re-encodes the whole approval, so it
// survives it unchanged.
//
// ArtifactID, Name, Version and RequestedVersion repeat Documents[0], the document the request
// was opened on: the stored JSON stays the one-document shape the release before this one reads,
// and asks.approval's check constraint, its indexes and every join that resolves an approval
// ask's document go on finding that first document. MarshalJSON writes them from Documents[0]
// on every encode, so no writer can store a lead that disagrees with the list; nothing else
// writes them.
type AskApproval struct {
	ArtifactID       string                `json:"artifact_id"`
	Name             string                `json:"name"`
	Version          int                   `json:"version"`
	RequestedVersion int                   `json:"requested_version"`
	Approved         *AskApprovalApproved  `json:"approved,omitempty"`
	Documents        []AskApprovalDocument `json:"documents"`
}

// AskApprovalDocument is one document an approval request names.
type AskApprovalDocument struct {
	ArtifactID       string `json:"artifact_id"`
	Name             string `json:"name"`
	Version          int    `json:"version"`
	RequestedVersion int    `json:"requested_version"`
}

// MarshalJSON writes the approval with its four lead fields taken from Documents[0], whatever
// the struct in hand carries: every writer changes Documents alone, and the stored row's lead
// follows it. An approval naming no document is written as it stands, which
// asks_approval_kind_check refuses — a request names at least one document.
func (approval AskApproval) MarshalJSON() ([]byte, error) {
	type encoded AskApproval
	shape := encoded(approval)
	if len(approval.Documents) > 0 {
		lead := approval.Documents[0]
		shape.ArtifactID = lead.ArtifactID
		shape.Name = lead.Name
		shape.Version = lead.Version
		shape.RequestedVersion = lead.RequestedVersion
	}
	return json.Marshal(shape)
}

// Document is the entry naming artifactID, or nil when the request does not name that document.
func (approval *AskApproval) Document(artifactID string) *AskApprovalDocument {
	for index := range approval.Documents {
		if approval.Documents[index].ArtifactID == artifactID {
			return &approval.Documents[index]
		}
	}
	return nil
}

// AskApprovalApproved is the approval a request follows: the version a human approved, when
// (RFC 3339 UTC, the review's created_at) and who.
type AskApprovalApproved struct {
	Version int    `json:"version"`
	At      string `json:"at"`
	By      Actor  `json:"by"`
}

// AskEditPrevious is the mutable content of an ask before an edit.
type AskEditPrevious struct {
	Question string      `json:"question"`
	Options  []AskOption `json:"options"`
	Multiple bool        `json:"multiple"`
	Urgency  string      `json:"urgency"`
}

// NewAskEditPrevious is the mutable content ask asks as it stands: what an edit records as the
// ask's previous content, and what a copied ask block is compared with.
func NewAskEditPrevious(ask Ask) AskEditPrevious {
	return AskEditPrevious{Question: ask.Question, Options: ask.Options, Multiple: ask.Multiple, Urgency: ask.Urgency}
}

// AskEdit is one recorded rewording of an ask, read back from its ask.edited
// events: the question as it stood before the edit, who edited it, and when.
type AskEdit struct {
	Previous AskEditPrevious `json:"previous"`
	EditedBy Actor           `json:"edited_by"`
	At       string          `json:"at"`
}

// AskFollower is a session that receives an ask's answer, edits, resolution, and
// replies on its own topic: the asker, every session that replied, and any session
// a human added. A session may leave; a human may add or remove any session.
type AskFollower struct {
	SessionID string    `json:"session_id"`
	Since     time.Time `json:"since"`
}

// AskFollowerEventPayload is the payload of ask.follower_added and
// ask.follower_removed: which session joined or left which ask, and who did it, and the ask's
// question map document (AskEventPayload.ScopeArtifactID).
type AskFollowerEventPayload struct {
	AskID     string `json:"ask_id"`
	SessionID string `json:"session_id"`
	By        Actor  `json:"by"`
	// ScopeArtifactID is the ask's scope at the write, as AskEventPayload.ScopeArtifactID.
	ScopeArtifactID string `json:"scope_artifact_id,omitempty"`
}

// ThreadFollowerEventPayload is the payload of thread.follower_added and thread.follower_removed:
// which session joined or left which comment thread, named by its root comment, and who did it.
// The types are not comment.* ones: every reader of a comment.* event reads a comment's own
// fields from it (its id and body), and this names a thread and a session.
type ThreadFollowerEventPayload struct {
	CommentID string `json:"comment_id"`
	SessionID string `json:"session_id"`
	By        Actor  `json:"by"`
}

// AskLastReply is the newest comment in an ask's thread, carried on inbox rows and on the issue
// detail's open asks so a human can see who spoke last. Its Turn decides an ordinary ask's
// WaitingOn; a moved approval request and one handed back after this reply override it.
type AskLastReply struct {
	Author    Actor  `json:"author"`
	CreatedAt string `json:"created_at"`
}

// AskEventPayload is the wire payload of every `ask.*` event that carries the ask row: the ask
// itself, flat, plus what the write moved in the reference graph. NewAskEventPayload is the only
// way to build one, and it takes the changes, so a producer whose question text can cite
// something cannot append an event that stays silent about it. Restored marks the `ask.opened` or
// `ask.answered` settlement appends when a person's edit restores an ask block it retracted:
// the ask returns to the state it had, and the event records no new answer (an `ask.answered`
// restore carries the answer given before the retraction, credited to the editor who restored it).
type AskEventPayload struct {
	Ask
	ReferenceChangesPayload
	Restored bool `json:"restored,omitempty"`
	// ThreadLogins is carried by ask.opened, ask.answered and ask.resolved: every login with a
	// Replies row (user_threads) on the ask's thread once the write is in, read in its own
	// transaction (events.ThreadLogins), so a viewer knows whether their Inbox can have moved;
	// [] when nobody has a row. ask.asked_of carries the two people the hand-on moved the ask
	// between instead (api/ask_asked_of.go, movedLogins). Absent on every other ask event.
	ThreadLogins []string `json:"thread_logins,omitzero"`
	// ScopeArtifactID is the document whose question map the event changes: the ask's scope at
	// the write, as the index reads it for no reader (refs.AskScopeColumn, refs.AskScopeOf) - the
	// document its block is on, else the one its anchor names, else the one that owns it, else its
	// issue's spec. It is one id, the ask's own document, not every map that holds a copy of the
	// ask. Absent for an ask on no document (an issue's ask whose issue holds no spec, which only
	// raw SQL makes) and on every event written before the field. It is never on Ask itself,
	// which is /api/v1's ask answer, whose bytes do not change.
	ScopeArtifactID string `json:"scope_artifact_id,omitempty"`
}

// NewReferenceChangesPayload states what a write moved on a typed event payload.
func NewReferenceChangesPayload(changes ReferenceChanges) ReferenceChangesPayload {
	return ReferenceChangesPayload{
		ReferencesChanged:               changes.Targets,
		ReferencesChangedTruncated:      changes.Truncated(),
		ReferencesChangedTruncatedKinds: changes.TruncatedKinds,
	}
}

// NewAskEventPayload builds the payload of an `ask.*` event. A transition that writes no text
// (answered, resolved, an anchor refresh) passes an empty ReferenceChanges. scopeArtifactID is the
// ask's scope at the write (AskEventPayload.ScopeArtifactID), "" for an ask on no document.
func NewAskEventPayload(ask Ask, changes ReferenceChanges, scopeArtifactID string) AskEventPayload {
	return AskEventPayload{
		Ask:                     ask,
		ReferenceChangesPayload: NewReferenceChangesPayload(changes),
		ScopeArtifactID:         scopeArtifactID,
	}
}

// AskAnsweredEventPayload is an ask.answered payload. PreviousAnswer is set only when a human
// replaces their earlier answer; the asker and every follower receive it through the same event
// path as the first answer.
//
// NamedTargets is the route of each agent (`session:<id>`) and each role (`role:<token>`) the
// answer's text names, each once and in the order the text names them, read by the rules of a
// comment's body (api.answerPartiesOf): a reference inside code names nobody, a person is not
// told, and a reference no route reads names nobody. The outbox sends the event to each of them
// as it sends it to a follower (outbox.addAnswerParties). Only a person's answer records them
// (api.recordAnswer, behind POST /api/v1/asks/{id}/answer and PUT /api/v2/asks/{id}/state), and
// not one an approve-only token makes, so the review route's answer of an approval request, a
// settlement's restored answer and a carried approval tell no party their text names. Absent when
// the answer names nobody.
type AskAnsweredEventPayload struct {
	AskEventPayload
	PreviousAnswer *AskAnswer `json:"previous_answer,omitempty"`
	NamedTargets   []string   `json:"named_targets,omitempty"`
}

// IssueEventPayload is the wire payload of every `issue.*` event: the issue's own fields, flat,
// plus what the write moved in the reference graph. A new issue's spec text is indexed in the
// creating transaction, so `issue.created` names the nodes that body cited.
//
// issue.created, issue.updated and issue.closed also say what the write changed, read in its own
// transaction: Changed names each field whose value the write moved, as api's issueChangedFields
// names them (for issue.created every field the new issue holds a value in), Ancestors the
// issue's parent chain, parent first up to the root ([] for a root), and ThreadLogins, only when
// the status or the assignee moved, whose Inbox rows the write can move (api/issue_patch.go): for
// a close or a reopen every login with a Replies row on one of the issue's open asks, read by the
// event's own insert, after the ask writes the transaction queued before it
// (events.IssueLoginsOf), for an assignee move the assignee the issue was taken from and the
// one it was given to, for the two together the sorted union of both, and for any other status
// move []. Each is absent from an event written before them.
//
// An issue.updated whose Changed names only resolved_priority, priority_from or both is the quiet
// event of J3 (dispatch://INFRA-5793): a write of an issue's own priority or of its parent that
// moves what the issue passes down appends one on each issue under it that takes its priority
// from it (api's queueInheritedPriorityEvents). events.Quiet answers true for it, and no other
// issue.updated names only those two fields.
//
// Forced is on an `issue.created` alone, and only when the create went in with `force` and the
// near-copy refusal would have stopped it: Past names the issues that refusal named, and is the
// empty list when the check did not answer. A forced create the refusal would not have stopped
// carries no Forced at all, so the three states are told apart (dispatch://INFRA-1160/spec#b-r3).
type IssueEventPayload struct {
	Issue
	ReferenceChangesPayload
	Changed      []string      `json:"changed,omitzero"`
	Ancestors    []string      `json:"ancestors,omitzero"`
	ThreadLogins []string      `json:"thread_logins,omitzero"`
	Forced       *ForcedCreate `json:"forced,omitempty"`
	// P0Role is present only on the main event of a write that needed the controller's authority.
	P0Role string `json:"p0_role,omitempty"`
	// WriteID is present only on the issue event of a marked status write (POST
	// /api/v2/issues/{key}/status-writes): the UUID its caller sent, which names the one write
	// that made the event. No other event of that write carries it, and no event of any other
	// write does.
	WriteID string `json:"write_id,omitempty"`
}

// ForcedCreate is IssueEventPayload.Forced: what the near-copy refusal named when a create went
// past it with `force`. Past carries no omitempty and no omitzero, so an empty list survives the
// write: that is the create whose check did not answer, which the weekly count reports apart
// from the overrides.
type ForcedCreate struct {
	Past []string `json:"past"`
}

// NewIssueEventPayload builds the payload of an `issue.*` event. A write that indexes no text
// (a patch, a close) passes an empty ReferenceChanges.
func NewIssueEventPayload(issue Issue, changes ReferenceChanges) IssueEventPayload {
	return IssueEventPayload{
		Issue:                   issue,
		ReferenceChangesPayload: NewReferenceChangesPayload(changes),
	}
}

// WithOwnerLastSeq is the payload carrying seq as the issue's last_seq. An issue event's payload
// holds the issue row as the event leaves it, and the event's own sequence is what that row's
// last_seq becomes when it is appended, so the append derives both from one expression
// (events.Broker.QueueAppend) and no writer counts the events queued before its own.
func (p IssueEventPayload) WithOwnerLastSeq(seq int) any {
	p.LastSeq = seq
	return p
}

// WithOwnerClosedAt is the payload carrying closedAt as the issue's closed_at. A close stamps the
// row's closed_at again after it read the row back (api/issue_patch.go), so the append of its
// issue.closed takes closed_at from the row, as it takes last_seq (events.Broker.QueueAppend), and
// the payload records the stamp that the row keeps.
func (p IssueEventPayload) WithOwnerClosedAt(closedAt *time.Time) any {
	p.ClosedAt = closedAt
	return p
}

// AskEditEventPayload is the full edited ask plus its prior mutable content, the actor who made
// the edit, and what the new question text moved in the reference graph.
type AskEditEventPayload struct {
	Ask
	ReferenceChangesPayload
	Previous AskEditPrevious `json:"previous"`
	EditedBy Actor           `json:"edited_by"`
	// Quiet marks either of two version moves of an approval request: a move of a request
	// that an earlier version already moved since it was opened or last handed back
	// (requested_version below the version it named), which changes only the version the request
	// names, and a settlement's move that keeps the request waiting on the human because the new
	// version, which a settlement wrote, holds the text of the version the request names - byte
	// for byte, or, for a version another renderer version stored or none stamped, as this build
	// renders it - or differs from it only in the server-owned attributes of its ask blocks, each
	// block agreeing with its ask, as the version a person's answer, resolve or decline writes when
	// it is that version's whole change (docs.MoveApprovalAsk), which changes no text the person
	// was asked about; a version a route writes moves the request to its agent whatever text it
	// holds. Like a human's unnamed artifact.version, such a move wakes nobody
	// (events.Broker.Notify) and reaches no follower (the outbox's follower routes), while the
	// event log and the event feed carry it as they carry every event. The first move after an
	// opening or a hand-back is not quiet, even when a thread reply left the request waiting on its
	// agent, unless it keeps the request waiting on the human. Every rewrite's edit (Rewrite set)
	// is quiet too, so a rewrite starts no turn of any agent.
	Quiet bool `json:"quiet,omitempty"`
	// Rewrite is set on the ask.edited of a rewrite: whose rewrite it
	// is, who asked for it and why, and whether it read the asking session's answer. Previous
	// holds the original wording. Its actor and EditedBy are Dispatch itself.
	// The key `rewrite` shadows the read-only Ask.Rewrite, which no payload carries.
	Rewrite *AskRewriteEdit `json:"rewrite,omitempty"`
	// ScopeArtifactID is the ask's scope at the write, as AskEventPayload.ScopeArtifactID.
	ScopeArtifactID string `json:"scope_artifact_id,omitempty"`
}

// RewriteByPerson is the kind of a person's Rewrite (AskRewriteEdit.By, TextRewrite.By).
const RewriteByPerson = "person"

// AskRewriteEdit is the record of a rewrite an ask.edited carries: By is RewriteByPerson,
// AskedBy who asked for it, and Reason why (a person's Rewrite gives none). AgentAnswer is
// whether the rewrite read the asking session's answer to Dispatch's side question, and
// QuestionMessage the message that keeps that question and its answer, on the asking session's
// own conversation, absent where no side question was sent.
type AskRewriteEdit struct {
	By              string `json:"by"`
	AskedBy         Actor  `json:"asked_by"`
	Reason          string `json:"reason"`
	AgentAnswer     bool   `json:"agent_answer"`
	QuestionMessage string `json:"question_message,omitempty"`
}

// The states of a rewrite (TextRewrite.State).
const (
	// RewriteRewriting is a person's Rewrite that runs.
	RewriteRewriting = "rewriting"
	// RewriteRewritten is a text whose wording is a rewrite.
	RewriteRewritten = "rewritten"
	// RewriteFailed is a person's Rewrite that failed or was not applied; the text is as it was.
	RewriteFailed = "failed"
)

// TextRewrite is what the read of an ask carries as `rewrite` where a rewrite of it runs, was
// written or failed: its state (RewriteRewriting, RewriteRewritten,
// RewriteFailed), whose rewrite it is (By: RewriteByPerson), when it started, was written or
// failed, the wording before it (Original, in the kind's fields), and why a failed one failed. A
// rewritten ask's comes from its ask.edited, and a run that goes on or failed from its
// ask_rewrites row. Set on reads only, never on an event payload; absent where no rewrite touched
// the text.
type TextRewrite struct {
	State    string      `json:"state"`
	By       string      `json:"by"`
	At       time.Time   `json:"at"`
	Original TextWording `json:"original"`
	Reason   string      `json:"reason,omitempty"`
}

// TextWording is a text's wording in its kind's fields: an issue's title and spec (Body), an
// ask's question (Body), options and choice, and any other kind's body.
type TextWording struct {
	Title    string      `json:"title,omitempty"`
	Body     string      `json:"body"`
	Options  []AskOption `json:"options,omitempty"`
	Multiple bool        `json:"multiple,omitempty"`
}

// AskRewriteEventPayload is the payload of ask.rewriting and ask.rewrite_failed: the ask (ID)
// and its owner, its rewrite as a read now carries it (Rewrite), and its scope, as every ask.*
// event names it (ScopeArtifactID). Both events are quiet (events.Quiet): they reach no session
// as a card, and an open page follows the rewrite on them.
type AskRewriteEventPayload struct {
	ID         string      `json:"id"`
	IssueKey   *string     `json:"issue_key"`
	ArtifactID *string     `json:"artifact_id"`
	Rewrite    TextRewrite `json:"rewrite"`
	// ScopeArtifactID is the ask's scope at the write, as AskEventPayload.ScopeArtifactID.
	ScopeArtifactID string `json:"scope_artifact_id,omitempty"`
}

// NewAskEditEventPayload builds the payload of an `ask.edited` event; scopeArtifactID is the ask's
// scope at the write (AskEventPayload.ScopeArtifactID).
func NewAskEditEventPayload(
	ask Ask,
	previous AskEditPrevious,
	editedBy Actor,
	changes ReferenceChanges,
	scopeArtifactID string,
) AskEditEventPayload {
	return AskEditEventPayload{
		Ask:                     ask,
		ReferenceChangesPayload: NewReferenceChangesPayload(changes),
		Previous:                previous,
		EditedBy:                editedBy,
		ScopeArtifactID:         scopeArtifactID,
	}
}

// BlockRepairedEventPayload records one server-owned typed-block repair in a version.
type BlockRepairedEventPayload struct {
	BlockID     string `json:"block_id"`
	Version     int    `json:"version"`
	DisturbedBy Actor  `json:"disturbed_by"`
}

// BlockInvalidEventPayload records a block that browser editing left breaking a rule: an ask block
// settlement cannot read, which it marks `invalid`, or, with BlockType "check", a check block whose
// ci_check breaks one of the four rules, which it deletes. Reason is the ask's reason or the rule.
// BlockType is absent for an ask.
type BlockInvalidEventPayload struct {
	BlockID     string `json:"block_id"`
	Version     int    `json:"version"`
	Reason      string `json:"reason"`
	DisturbedBy Actor  `json:"disturbed_by"`
	BlockType   string `json:"block_type,omitempty"`
}

// AskOption is an answer choice. ID is the id of the block this option is stored as - the part
// `dispatch://<key>/ask/<ask id>#b-<id>` names (refs.PlanAskParts) - which every read that shows
// an ask's options carries (api.attachAskPartIDs) and no write accepts: a caller that sends an
// option back as it read it has its id emptied (api.validateAskOptions). Absent on a write's own
// response and while the ask's parts are not indexed yet.
type AskOption struct {
	ID          string `json:"id,omitempty"`
	Label       string `json:"label"`
	Description string `json:"description,omitempty"`
}

// AskAnswer is a human response to an ask. ID is the id of the block the ask's current answer is
// stored as, read as an option's is and never written by a caller; a superseded answer, which no
// part of the ask holds, carries none. Act names the agent that made this answer for the person
// User names, and is absent when the person answered themselves at a browser; the answer is the
// person's either way, which every reader that matches User against the answering actor relies
// on. The asks row's answer is jsonb, so an answer stored before this field existed simply
// carries no act.
type AskAnswer struct {
	ID       string    `json:"id,omitempty"`
	User     string    `json:"user"`
	Selected []string  `json:"selected"`
	Text     *string   `json:"text"`
	At       time.Time `json:"at"`
	Act      *ActorAct `json:"act,omitempty"`
}

// UnmarshalJSON decodes an answer and reads a null or absent selected as an empty list: an answer
// that chose no option sends `"selected":[]`, never null, though rows and ask.answered events
// written before answers stored an empty list hold null there.
func (a *AskAnswer) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	type plain AskAnswer
	var value plain
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	if value.Selected == nil {
		value.Selected = []string{}
	}
	*a = AskAnswer(value)
	return nil
}

// OpenAskOwner identifies the issue or standalone project document holding an ask.
type OpenAskOwner struct {
	Issue    *OpenAskIssue    `json:"issue,omitempty"`
	Document *OpenAskDocument `json:"document,omitempty"`
}

// OpenAskIssue is the issue shape an ask-owned list row needs.
type OpenAskIssue struct {
	Key   string `json:"key"`
	Title string `json:"title"`
}

// OpenAskDocument is the project document shape an ask-owned list row needs.
type OpenAskDocument struct {
	Project string `json:"project"`
	Slug    string `json:"slug"`
	Name    string `json:"name"`
}

// MyAnswerReply is the reply carried by a row in a person's answer history. EditedAt is the time
// its author last edited it, absent on a reply never edited. DeletedAt and DeletedBy mark a reply
// its author deleted: Body is then empty, and the row says that the post is deleted rather than
// showing an empty line.
type MyAnswerReply struct {
	ID   string `json:"id"`
	Body string `json:"body"`
	// BodyTree is the ProseMirror tree Body is shown as, present only for a caller that sent
	// `Dispatch-Trees: 1`.
	BodyTree  DisplayTree `json:"body_tree,omitempty"`
	EditedAt  *time.Time  `json:"edited_at,omitempty"`
	DeletedAt *time.Time  `json:"deleted_at,omitempty"`
	DeletedBy *Actor      `json:"deleted_by,omitempty"`
}

// MyAnswerRow is one answer or reply written by the caller, newest first.
type MyAnswerRow struct {
	Kind     string    `json:"kind"`
	At       time.Time `json:"at"`
	AskID    string    `json:"ask_id"`
	Ref      string    `json:"ref"`
	Question string    `json:"question"`
	// QuestionTree is the ProseMirror tree Question is shown as, present only for a caller that
	// sent `Dispatch-Trees: 1`.
	QuestionTree DisplayTree        `json:"question_tree,omitempty"`
	AskKind      string             `json:"ask_kind"`
	AskState     string             `json:"ask_state"`
	EditedAt     *string            `json:"edited_at"`
	Owner        OpenAskOwner       `json:"owner"`
	Answer       *AskAnswerWithTree `json:"answer,omitempty"`
	Current      bool               `json:"current"`
	Reply        *MyAnswerReply     `json:"reply,omitempty"`
}

// MyAnswersResponse is a page of the caller's answers and ask replies.
type MyAnswersResponse struct {
	Rows   []MyAnswerRow `json:"rows"`
	Total  int           `json:"total"`
	Limit  int           `json:"limit"`
	Offset int           `json:"offset"`
}

// MyReplyReply is the newest write someone else made in a thread on the Replies page: a reply (a
// comment or a message), or the ask's answer, whose ID is the ask's, whose author is the answerer
// and whose first line is the answer's options and text. DeletedAt and DeletedBy mark a reply
// its author deleted, whose FirstLine is then empty.
type MyReplyReply struct {
	ID        string     `json:"id"`
	Kind      string     `json:"kind"`
	Author    Actor      `json:"author"`
	FirstLine string     `json:"first_line"`
	CreatedAt time.Time  `json:"created_at"`
	DeletedAt *time.Time `json:"deleted_at,omitempty"`
	DeletedBy *Actor     `json:"deleted_by,omitempty"`
}

// MyReplySession is the agent session an Agent row's thread was sent to: the session's id and the
// name Dispatch knows it by (its newest stamped session title, or the id when it has stamped
// none).
type MyReplySession struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// ApprovalGateLine names a step of an issue's approval gate and the document for it.
// A primary-document-only gate has no step name. A missing document has null artifact_id
// and approval.
type ApprovalGateLine struct {
	Step       string            `json:"step,omitempty"`
	ArtifactID *string           `json:"artifact_id"`
	Approval   *ArtifactApproval `json:"approval"`
}

// MyReplyRow is one thread the caller is reading in the Inbox: a Reply row - an ask's thread, a
// comment thread by its root, or an issue message thread by its root, which somebody else has
// written in - or an Agent row, one of the caller's one-off messages to an agent session with a
// reply from that session. Ref is the SPA route of the thread's root, never the reply's; for an
// Agent row it is the session's live view.
type MyReplyRow struct {
	ThreadID string `json:"thread_id"`
	// Kind is ask | comment | message for a Reply row, or agent for an Agent row.
	Kind     string           `json:"kind"`
	Ref      string           `json:"ref"`
	Issue    *OpenAskIssue    `json:"issue,omitempty"`
	Document *OpenAskDocument `json:"document,omitempty"`
	// ApprovalGate is present only for issue threads in the Inbox and Dismissed states.
	ApprovalGate []ApprovalGateLine `json:"approval_gate,omitempty"`
	// Priority is the owning issue's coarse priority, absent on a row with no issue or none set.
	Priority *int `json:"priority,omitempty"`
	// ResolvedPriority and PriorityFrom are the owning issue's (Issue's), null on a row with no
	// issue and on an issue that resolves none; unlike Priority they are never left out.
	ResolvedPriority *int    `json:"resolved_priority"`
	PriorityFrom     *string `json:"priority_from"`
	// Project is the thread owner's project key, absent on an Agent row, which has no owner.
	Project *string `json:"project,omitempty"`
	// Subject is the thread root's first line, cut by refs.FirstLine: the line the
	// Inbox draws for the row. SubjectTree is that line read as the document a reader is shown,
	// present only for a caller that sent `Dispatch-Trees: 1` - the Inbox draws the row's line
	// through the one renderer every body is drawn with, so without the tree beside it the
	// browser would parse the line itself (web/src/features/inbox/ThreadTitle.tsx). The tree
	// stands on this row rather than on a read shape of its own because no event payload
	// carries a reply row: this shape is the replies read's alone.
	Subject     string      `json:"subject"`
	SubjectTree DisplayTree `json:"subject_tree,omitempty"`
	// EditedAt is the time the author of the thread's root post last edited it, absent on a root
	// never edited. An ask's thread has no such root and never carries it.
	EditedAt *time.Time `json:"edited_at,omitempty"`
	// DeletedAt and DeletedBy mark a thread whose root post its author deleted: Subject is then
	// empty, and the row says that the post is deleted rather than showing an empty line. An
	// ask's thread has no such root and never carries them.
	DeletedAt *time.Time   `json:"deleted_at,omitempty"`
	DeletedBy *Actor       `json:"deleted_by,omitempty"`
	Reply     MyReplyReply `json:"reply"`
	// RootAuthor is the actor who wrote the thread's root, in the shape of Reply.Author and as it
	// is stored: an ask's asker, a comment thread's root comment's author or a message thread's
	// root message's author, so a root the Legion daemon wrote reads as its session,
	// legion-daemon:<PROJECT>. Only the Reply scan sets it (readMyReplyRows, api/replies.go); an
	// Agent row, whose root is always the caller's own message, carries none.
	RootAuthor *Actor `json:"root_author,omitempty"`
	// ReadThrough is the caller's read mark on the thread (user_threads.read_through), absent on
	// an Agent row, whose replies are read by id rather than by a mark.
	ReadThrough *time.Time `json:"read_through,omitempty"`
	// Unread says whether the row still holds a write the caller has not read: always true under
	// state=unread, either way under state=inbox and state=dismissed.
	Unread bool `json:"unread"`
	// UnreadCount is how many writes in the thread the caller has not read: for a Reply row the
	// comments, messages and answers somebody else wrote after ReadThrough, for an Agent row the
	// session replies in UnreadReplyIDs.
	UnreadCount int `json:"unread_count"`
	// UnreadReplyIDs are an Agent row's unread session replies, which the Inbox marks read by id.
	UnreadReplyIDs []string `json:"unread_reply_ids,omitzero"`
	// Anchor is the document mark the thread's root is anchored to, when it has one.
	Anchor *Anchor `json:"anchor,omitempty"`
	// Session is the agent session an Agent row's thread was sent to.
	Session *MyReplySession `json:"session,omitempty"`
	// DismissedAt is when the caller dismissed the thread out of their Inbox, absent on a thread
	// that is in it. It is the order state=dismissed answers in and the cursor it resumes from.
	DismissedAt *time.Time `json:"dismissed_at,omitempty"`
	// Version is a Reply row's user_threads.version, which counts the writes somebody else has
	// made in the thread: a dismissal of the row carries it back and the route writes the mark
	// only while the row still holds it, so a press can bury no write the page never drew. Only
	// the Reply scan sets it (readMyReplyRows, api/replies.go), so an Agent row - which has no
	// user_threads row and no version at all - sends no version key, and a Reply row's own 0
	// still goes out. What a dismissal of an Agent row carries instead is the reply it drew and
	// the ids it drew as unread (api/inbox_dismiss.go).
	Version *int64 `json:"version,omitempty"`
}

// MyRepliesResponse is the caller's Inbox threads in one state's own order, and how many there are
// in all - except under state=dismissed, where Total is the page it answers: that view reads 200
// rows at a time from a cursor and nothing reads a total of it, and counting every thread a person
// has ever dismissed is the most expensive read the Inbox has (INFRA-450's a14). AsOf is the
// database time of the one snapshot every row was read in, which is what a mark-all passes back as
// its read mark. NextCursor is where the next state=dismissed page resumes, empty when the page
// that answered it was the last.
type MyRepliesResponse struct {
	Rows       []MyReplyRow `json:"rows"`
	Total      int          `json:"total"`
	Limit      int          `json:"limit"`
	Offset     int          `json:"offset"`
	AsOf       time.Time    `json:"as_of"`
	NextCursor string       `json:"next_cursor,omitzero"`
}

// SessionAnswer kinds: an ask's current answer (its ID is the ask's), a comment, a message, or a
// person's decline of an ask (its ID is the ask's too). A decline is a kind of its own because the
// person chose nothing: a reader that drew it as an answer would draw an empty list of chosen
// options under a question nobody answered.
const (
	SessionAnswerKindAnswer   = "answer"
	SessionAnswerKindComment  = "comment"
	SessionAnswerKindMessage  = "message"
	SessionAnswerKindDeclined = "declined"
)

// SessionAnswer relations: what an item is to the session Dispatch delivered it to, spelled as
// SESSION_ANSWER_RELATIONS in packages/contracts/src/dispatch-api.ts spells them.
// answered_your_ask, declined_your_ask and replied_on_your_ask are for a session that owns the
// ask: it wrote the ask or follows it (ask_followers). Any other session the same answer or
// decline reached reads answered_an_ask or declined_an_ask.
const (
	SessionAnswerRelationAnsweredYourAsk        = "answered_your_ask"
	SessionAnswerRelationAnsweredAnAsk          = "answered_an_ask"
	SessionAnswerRelationDeclinedYourAsk        = "declined_your_ask"
	SessionAnswerRelationDeclinedAnAsk          = "declined_an_ask"
	SessionAnswerRelationRepliedOnYourAsk       = "replied_on_your_ask"
	SessionAnswerRelationRepliedInCommentThread = "replied_in_a_comment_thread"
	SessionAnswerRelationCommentedOnDocument    = "commented_on_a_document"
	SessionAnswerRelationCommentedOnIssue       = "commented_on_an_issue"
	SessionAnswerRelationMentionedYou           = "mentioned_you"
	SessionAnswerRelationSentYouMessage         = "sent_you_a_message"
	SessionAnswerRelationRepliedToYourMessage   = "replied_to_your_message"
)

// SessionAnswerAsk is the ask a session answer item answers, declines or replies in, with its
// whole question, whoever asked it. The item's relation says whether the ask is the session's own.
type SessionAnswerAsk struct {
	ID       string `json:"id"`
	Question string `json:"question"`
}

// SessionAnswerCommandOutcome is the recorded outcome of a person's direct command.
type SessionAnswerCommandOutcome string

const (
	SessionAnswerCommandRan      SessionAnswerCommandOutcome = "ran"
	SessionAnswerCommandRefused  SessionAnswerCommandOutcome = "refused"
	SessionAnswerCommandNotSent  SessionAnswerCommandOutcome = "not_sent"
	SessionAnswerCommandNotKnown SessionAnswerCommandOutcome = "not_known"
)

// Terminal reports which outcomes a session can record. Not known is an answer read,
// never a fact a session writes.
func (o SessionAnswerCommandOutcome) Terminal() bool {
	return o == SessionAnswerCommandRan || o == SessionAnswerCommandRefused || o == SessionAnswerCommandNotSent
}

// IsCommandLine reports whether the first character marks a slash or bang command.
func IsCommandLine(body string) bool {
	return len(body) != 0 && (body[0] == '/' || body[0] == '!')
}

// JavaScriptWhitespaceSQL is the content of a SQL U&'...' character class matching JavaScript's \s.
const JavaScriptWhitespaceSQL = `\0009-\000D\0020\00A0\1680\2000-\200A\2028\2029\202F\205F\3000\FEFF`

// CommandHeadSQL reads a first-character / or ! line in body, a SQL expression, retaining
// a named slash command's exact token. Whitespace follows JavaScript's \s.
// The cheap prefix check keeps the regex off ordinary messages.
func CommandHeadSQL(body string) string {
	return `case when left(` + body + `, 1) in ('/', '!')
		then substring(` + body + ` from U&'^(/[^` + JavaScriptWhitespaceSQL + `]*|!)') end`
}

// SessionAnswer is one thing a person wrote to a session, delivered or stopped as a command, on
// GET /api/v1/agents/{session_id}/answers and GET /api/v2/agents/{session_id}/answers alike: an
// ask's current answer, a comment at its current body, a message, or a person's decline of an ask,
// each (Kind, ID) once. Author is always a user. Text is the person's own words in full ("" for an
// answer that chose options only, and for a decline the person wrote no note with). DispatchWords
// is set only on a decline of an ask the session wrote or follows: the words Dispatch wrote for the
// asking agent (DeclineDispatchWords), kept apart from the person's note so no reader has to cut
// one out of the other. Selected and Replaced are an answer's, each omitted when empty or false;
// EditedAt is an edited comment's or message's, and DeletedAt with DeletedBy mark a post its author
// deleted, whose Text is then empty; Ask is set on an answer, on a decline and on a reply in an
// ask's thread. Owner and Ref are nil for a direct message, which is on no issue and has no
// dispatch:// address; Href is then /agents/<session>/live.
type SessionAnswer struct {
	Kind     string     `json:"kind"`
	Relation string     `json:"relation"`
	ID       string     `json:"id"`
	At       time.Time  `json:"at"`
	EditedAt *time.Time `json:"edited_at,omitempty"`
	// DeletedAt and DeletedBy are the mark of a deleted comment or message: Text is then empty,
	// and a reader meets the post as deleted rather than as an empty line.
	DeletedAt     *time.Time        `json:"deleted_at,omitempty"`
	DeletedBy     *Actor            `json:"deleted_by,omitempty"`
	Author        Actor             `json:"author"`
	Text          string            `json:"text"`
	DispatchWords string            `json:"dispatch_words,omitempty"`
	Selected      []string          `json:"selected,omitempty"`
	Replaced      bool              `json:"replaced,omitempty"`
	Ask           *SessionAnswerAsk `json:"ask,omitempty"`
	Owner         *OpenAskOwner     `json:"owner"`
	Ref           *string           `json:"ref"`
	Href          string            `json:"href"`
	// CommandOutcome marks a person's direct / or ! Send or Aside as command history.
	CommandOutcome SessionAnswerCommandOutcome `json:"command_outcome,omitempty" enum:"ran,refused,not_sent,not_known"`
}

// SessionAnswersResponse is what people wrote to one session since Since, newest first by At,
// then by ID. Total counts every item in the window, also when max_chars stopped Items early.
type SessionAnswersResponse struct {
	SessionID string          `json:"session_id"`
	Since     time.Time       `json:"since"`
	Total     int             `json:"total"`
	Items     []SessionAnswer `json:"items"`
}

// AskResolution records why a question no longer needs a human answer. Reason holds the
// person's own note alone and DispatchWords the words Dispatch writes beside it, so no reader
// has to cut one out of the other.
type AskResolution struct {
	Kind          string    `json:"kind"`
	Reason        string    `json:"reason"`
	DispatchWords string    `json:"dispatch_words,omitempty"`
	Actor         Actor     `json:"actor"`
	At            time.Time `json:"at"`
}

// AskResolutionDeclined is the AskResolution kind a person's decline of an ask records, and the
// one kind that carries DeclineDispatchWords, which docs.WriteAskResolution writes under it. It
// is a constant of this package because the four places that write or read it sit in three
// packages - the write of every resolution (docs), the decline route and the reminder of an
// issue's declined asks (api), and the list of what people wrote to a session
// (sessionanswers) - and api imports the other two, so neither can import api.
const AskResolutionDeclined = "declined"

// AskResolutionWithdrawn is the AskResolution kind an issue's close records on each open ask it
// withdraws. Only the server writes it (the resolve route admits retracted and resolved alone), so
// the kind alone tells a close's withdrawal: the issue's reopen restores every ask resolved so,
// and a settlement of the closed issue's document treats none as decided, since the reopen undoes
// it. It is a constant of this package because the close and the reopen (api) and that settlement
// (docs) read it, and api imports docs, so docs cannot import api.
const AskResolutionWithdrawn = "withdrawn"

// DeclineDispatchWords is what Dispatch writes beside a person's note when they decline to
// answer: the four sentences the asking agent reads to decide what to do next.
const DeclineDispatchWords = "The person chose not to answer this question. " +
	"Decide the next step without an answer. " +
	"Do not ask this question again unless the facts change. " +
	"Write in your work what you assumed."

// Comment is a collaboration comment, optionally with an edit suggestion. A comment
// replies to at most one of another comment (ReplyTo) or an ask (AskID). Comment
// threads store their root ID in ReplyTo, and ask threads store their ask ID in
// AskID, so both thread forms remain flat.
// Mention is one canonical session or role target resolved when its comment is created.
type Mention struct {
	Target    string  `json:"target"`
	Delivery  string  `json:"delivery"`
	SessionID *string `json:"session_id"`
}

// CommentMentionIdempotencyKey is the idempotency key every send of a comment's mention of target
// goes under, <comment>:<target>:<mention mode>. mentionMode is the mode the comment recorded on
// that mention (comment_mentions.delivery), never the mode of the attempt being sent: the
// mention's first attempt is opened in it (writeComment in internal/dispatch/api), so this is
// one key per mention, the same for its automatic send, for the delivery sweep's resend and for a
// dashboard Retry in any mode. Whichever copy reaches the recipient second therefore repeats the
// key of the one that landed and is recognised as the repeat it is (DELIVERY_DUPLICATE_WINDOW_MS
// in packages/contracts). An attempt a Retry overtook is sent after that Retry whenever the Retry
// failed (MentionAttemptStandsSQL), and a Retry recorded failed may still have reached the session
// - a receipt timeout says so itself - so one key per mention is what makes that send safe: the
// session keeps one copy whichever of the two arrives first. The consequence is that a Retry in
// any mode of a mention whose earlier attempt reached the session is recorded duplicate and
// delivers nothing. The API sends the mention under it, and the outbox keys the copy it publishes
// to a session whose mention failed by the same send's dedupe key (contracts.AgentSendDedupeKey).
func CommentMentionIdempotencyKey(commentID, target, mentionMode string) string {
	return commentID + ":" + target + ":" + mentionMode
}

// DeliveryClaimLapse is the lease on a pending delivery attempt (a comment_deliveries or
// message_deliveries row): a sender's claim older than this was left by a sender that never came
// back, since a send is bounded by the listener client's own window and the short transaction that
// records its outcome. The API's claim transactions and mention sender and the outbox's mention
// rule read it through the delivery predicates below, so they agree on it: each predicate reads it
// as DeliveryClaimLapseInterval. Go-side reads of the lease - the mention sender's claim refresh
// period, the outbox's unnamedForwardBound - read this constant itself.
const DeliveryClaimLapse = time.Minute

// DeliveryClaimLapseSetting is the database setting DeliveryClaimLapseInterval reads first.
const DeliveryClaimLapseSetting = "dispatch.delivery_claim_lapse"

// DeliveryClaimLapseInterval is the claim lease as a Postgres interval, for SQL that compares a
// delivery's claimed_at or created_at against now(): the setting DeliveryClaimLapseSetting where
// the session carries one, else DeliveryClaimLapse in whole seconds. No deployment sets
// DeliveryClaimLapseSetting, so production judges every claim on DeliveryClaimLapse. A test sets
// it for the connections of a database it owns, as the window its rows are judged in: a claim the
// product wrote in the past stays live through that window, and an attempt aged past it is owed.
// It is one parenthesized expression, so it stands wherever an interval literal may.
var DeliveryClaimLapseInterval = fmt.Sprintf(
	"(coalesce(nullif(current_setting('%s', true), '')::interval, interval '%d seconds'))",
	DeliveryClaimLapseSetting, int64(DeliveryClaimLapse/time.Second))

// The four states a delivery attempt row and its receipt carry (migration 20261114081434),
// which CommentDelivery.State and MessageDelivery.State document. `pending` is the row a claim
// transaction commits before its send; `sent` and `queued` are both "the listener took it", and
// `failed` is everything else. They differ in one thing: a sent message is with a running
// session now, and a queued one waits in that session's own consumer until it runs again,
// within the 72 hours the stream keeps it. Every reader that asks whether the listener took a
// message counts the two alike - the outbox publishes no second copy of a comment
// (outbox.mentionDeliveryQuery), a later attempt that took the comment supersedes an earlier one
// (MentionAttemptDeliveredLaterSQL), the delivery sweep resumes neither and settles neither
// failed, the session's answers list holds both (sessionanswers.query), and the session may
// accept either as its own turn (api.acceptDelivery).
const (
	DeliveryStatePending = "pending"
	DeliveryStateSent    = "sent"
	DeliveryStateQueued  = "queued"
	DeliveryStateFailed  = "failed"
)

// DeliveryTakenStatesSQL is the two states that mean the listener took the message, as the SQL
// list an `in` test over a comment_deliveries or message_deliveries state column takes, so every
// query that asks it reads one definition rather than each spelling the pair.
const DeliveryTakenStatesSQL = "('" + DeliveryStateSent + "', '" + DeliveryStateQueued + "')"

// DeliveryTaken reports whether state is one of the two that mean the listener took the message,
// the Go reading of DeliveryTakenStatesSQL.
func DeliveryTaken(state string) bool {
	return state == DeliveryStateSent || state == DeliveryStateQueued
}

// PersonWordsEventTypesSQL is the five event types that carry a person's words to a session, as
// the SQL list an `in` test over an event's type takes: an answer (ask.answered), a comment
// (comment.created), a new message (message.created), a reply to a message (message.answered),
// and an ask's resolution (ask.resolved). Each query that asks it reads this one definition: the
// agents' answers read (sessionanswers.query, its reached_by_destination), which lists only the
// declines among the resolutions (declinedResolution), and the rule for the window it is measured
// over and its sessions (answerswindow.DeliveredPersonEvent and answerswindow.SessionsQuery),
// whose predicates test the type alone and so hold for every ask.resolved. The predicates of the
// partial indexes that read is served by hold the same list in the same order, written out in
// their migrations, which Go cannot reach (events_person_words_with_declines, 20261111002444, and
// events_person_words_destinations, 20261125131000): a change of this list is a new index too.
const PersonWordsEventTypesSQL = "('ask.answered', 'comment.created', 'message.created', 'message.answered', 'ask.resolved')"

// MentionSweepWindow is how far back the delivery sweep resumes an owed mention attempt
// (OwedMentionAttemptSQL): the window in which a repeat of a send is still recognised as a
// duplicate (contracts.DeliveryDuplicateWindow), so a resend of one that did land is dropped
// rather than delivered twice. Past it the sweep sends nothing, and the outbox counts the attempt
// abandoned as soon as no sender holds it (MentionAbandonedSQL) and resumed while one does
// (MentionResumedSQL): either way it waits on it no longer.
const MentionSweepWindow = contracts.DeliveryDuplicateWindow

// MentionSweepWindowInterval is MentionSweepWindow as a Postgres interval literal in whole
// seconds.
var MentionSweepWindowInterval = fmt.Sprintf("interval '%d seconds'", int64(MentionSweepWindow/time.Second))

// The delivery predicates are SQL over one delivery row. DeliveryClaimFreeSQL names its columns
// unqualified, so a statement applies it to that table alone or to a subquery over it; the mention
// predicates take the row's name in the statement - its alias, or the table's own name - because
// each reads the attempts of the same target beside it. Postgres judges each against the
// timestamps it wrote itself, so no process's clock moves them: a task whose clock ran ahead would
// otherwise read every live claim as lapsed, and one that ran behind would never resume an owed
// attempt.
//
// MentionLiveSQL, MentionResumedSQL and MentionAbandonedSQL split the pending attempts of
// comment_deliveries three ways, each attempt into exactly one; a caller pairs each with
// state = 'pending'. All three turn on DeliveryClaimLapse, the lease the delivery sweep waits an
// attempt out for before it sends it (OwedMentionAttemptSQL): resumed on the attempt's own age,
// abandoned on the age of the claim on it (DeliveryClaimFreeSQL, the same lease the sweep takes
// an attempt by), and live on neither holding. So the outbox cannot come to a different answer
// from the sweep about who owes an attempt, and every pending attempt past that lease is resumed
// or abandoned, with none of them live, whoever holds it and whether or not a later attempt
// overtook it. A mentioned session's own copy is held back for no longer than that lease; the one
// copy held past it is a role route's forward that carries no key for an attempt naming no
// session yet, whose own bound is unnamedForwardBound in internal/dispatch/outbox, two of these
// leases, past which that copy is a comment_fallback_copies row rather than a wait. Which process
// acts on an attempt in each state, and what becomes of the mentioned session's copy of the comment
// meanwhile, is described once, on publishFallbackCopies in internal/dispatch/outbox.

// DeliveryClaimFreeSQL is true of a delivery attempt no sender holds: never claimed, or claimed
// more than DeliveryClaimLapse ago. The API's claim transactions take a pending attempt that reads
// so, a comment mention's and a targeted message's alike.
var DeliveryClaimFreeSQL = `(claimed_at is null or claimed_at < now() - ` + DeliveryClaimLapseInterval + `)`

// DeliveryClaimSinceSQL is true of a delivery attempt whose claim was written by the holder of the
// claim param names: the row was claimed no earlier than param and less than DeliveryClaimLapse
// after it. A claim only moves forward, and another sender takes one only once the claim on the
// row has lapsed (DeliveryClaimFreeSQL), so the claim it writes is more than a lease past every
// claim the row carried before it, param among them; and the mention sender writes a claim again
// only while the one it names is live (refreshMentionClaims in internal/dispatch/api), so each of
// its own is less than a lease past the one before. A claim inside the lease after param is
// therefore its holder's own, whether or not param is still live - a refresh that wrote the row
// just before param lapsed leaves it the holder's. The mention sender's bound sends read it beside
// DeliveryClaimFreeSQL (claimCommentDeliveryAttempt), with the claim it recorded as param: each
// holds a claim from the moment its attempt was committed, so the attempt its lane finally sends is
// claimed, and claimed by it. So does its re-read of a claim a refresh whose answer was lost may
// have written (rereadMentionClaims).
func DeliveryClaimSinceSQL(param string) string {
	return `(claimed_at >= ` + param + ` and claimed_at < ` + param + ` + ` + DeliveryClaimLapseInterval + `)`
}

// DeliveryClaimLiveSQL is true of the claim param names while it is live: written less than
// DeliveryClaimLapse ago. The mention sender's refresh writes a claim again only while the one it
// names is (refreshMentionClaims in internal/dispatch/api), so it never revives a lapsed one.
func DeliveryClaimLiveSQL(param string) string {
	return `(` + param + ` > now() - ` + DeliveryClaimLapseInterval + `)`
}

// mentionLaterAttemptSQL is true of the comment_deliveries row named row when a later attempt of
// its (comment, target) satisfies condition, which names that attempt's row later.
func mentionLaterAttemptSQL(row, condition string) string {
	return `(exists (select 1 from comment_deliveries later
		where later.comment_id = ` + row + `.comment_id and later.target = ` + row + `.target
		  and later.attempt > ` + row + `.attempt and ` + condition + `))`
}

// MentionAttemptStandsSQL is true of the comment_deliveries row named row when no later attempt
// of its (comment, target) stands in its place: every later attempt failed, or there is none. A
// retry from the card opens a later attempt beside this one, and a retry recorded failed is an
// outcome unknown rather than one that delivered nothing: a receipt timeout says the message may
// already have been delivered (contracts.ReceiptTimeoutCause), and a reply callback can fail an
// attempt whose frame the session plainly received (replyComment in internal/dispatch/api). The
// mention is this attempt's to send again all the same - the sweep owes it
// (OwedMentionAttemptSQL), a sender bound to it sends it, and the outbox waits on it as the
// mention's (MentionAttemptIsTheMentionsSQL) - because every attempt of one mention sends under
// the mention's one idempotency key (CommentMentionIdempotencyKey), whatever mode the attempt
// itself went in: should that failed later attempt have landed, this send repeats its key and
// the recipient's host drops it. Only a later attempt that delivered the comment takes the send
// over for good (MentionAttemptDeliveredLaterSQL); while a later attempt is still pending
// neither is settled, and the attempt it overtook is left pending for whichever of the two
// outcomes follows (claimCommentDeliveryAttempt in internal/dispatch/api).
func MentionAttemptStandsSQL(row string) string {
	return `(not ` + mentionLaterAttemptSQL(row, `later.state <> 'failed'`) + `)`
}

// MentionAttemptDeliveredLaterSQL is true of the comment_deliveries row named row when the
// listener took a later attempt of its (comment, target) - sent, or queued for a session that is
// not running: that attempt handed the recipient the comment, so this one is superseded and
// nothing may send it. Whichever of the two senders comes second settles it
// (supersedeCommentDelivery in internal/dispatch/api), and the delivery sweep settles every such
// attempt left pending and claim-free (settleSupersededMentions), so none stays pending for good.
func MentionAttemptDeliveredLaterSQL(row string) string {
	return mentionLaterAttemptSQL(row, `later.state in `+DeliveryTakenStatesSQL)
}

// MentionAttemptIsTheMentionsSQL is true of a pending attempt the delivery sweep owes, or will owe
// once its first minute passes: one no later attempt stands in the place of
// (MentionAttemptStandsSQL), created within MentionSweepWindow. Its send is the mention's, live or
// resumed, so the outbox holds the mentioned session's copy back from the comment's own event and
// keeps it as a comment_fallback_copies row instead.
func MentionAttemptIsTheMentionsSQL(row string) string {
	return `(` + MentionAttemptStandsSQL(row) + ` and ` + row + `.created_at > now() - ` + MentionSweepWindowInterval + `)`
}

// deliveryClaimFreeSQL is DeliveryClaimFreeSQL over the row named row, for a predicate that reads
// the attempts of the same target beside it and so must qualify its columns.
func deliveryClaimFreeSQL(row string) string {
	return `(` + row + `.claimed_at is null or ` + row + `.claimed_at < now() - ` + DeliveryClaimLapseInterval + `)`
}

// mentionAttemptPastClaimLapseSQL is true of a pending attempt that is the mention's
// (MentionAttemptIsTheMentionsSQL) and was created more than DeliveryClaimLapse ago: the lease an
// attempt is left to the process that opened it for. Past it the attempt is the delivery sweep's
// as soon as no sender holds it (OwedMentionAttemptSQL).
func mentionAttemptPastClaimLapseSQL(row string) string {
	return `(` + MentionAttemptIsTheMentionsSQL(row) +
		` and ` + row + `.created_at < now() - ` + DeliveryClaimLapseInterval + `)`
}

// OwedMentionAttemptSQL is true of a pending attempt the delivery sweep sends now: the mention's,
// created at least DeliveryClaimLapse ago (mentionAttemptPastClaimLapseSQL), and held by no
// sender, so an attempt its own process opened is left to that process for its first minute. The
// sweep reads it, and the outbox counts it resumed beside every other pending attempt past that
// same lease that is not abandoned, which it cannot tell from it (MentionResumedSQL).
func OwedMentionAttemptSQL(row string) string {
	return `(` + mentionAttemptPastClaimLapseSQL(row) + ` and ` + deliveryClaimFreeSQL(row) + `)`
}

// MentionResumedSQL is true of a pending mention attempt the outbox waits for no longer: it was
// created more than DeliveryClaimLapse ago - the lease an attempt is left to the process that
// opened it for - and is not abandoned (MentionAbandonedSQL). That is one of three sends the
// outbox cannot tell apart: the mention's own, held by no sender, which the delivery sweep sends
// next pass (OwedMentionAttemptSQL) under the mention's one idempotency key, which the listener
// drops as a repeat when an earlier send landed; one a sender holds still, a send queued behind a
// lane held longer than a lease, whose claim its process writes again every mentionClaimRefresh;
// and one a later attempt overtook while its sender held it, which that sender sends when its
// lane reaches it - a later attempt that failed may have landed, and this send repeats its key if
// it did, so this one stands (MentionAttemptStandsSQL) - or settles superseded, once a later
// attempt has been sent. The outbox waits for none of them, whoever holds the attempt and whether
// or not a retry overtook it: it holds that session's copy as a comment_fallback_copies row, which
// the fallback pass publishes should the send fail and settles with nothing sent once it lands.
func MentionResumedSQL(row string) string {
	return `(` + row + `.created_at < now() - ` + DeliveryClaimLapseInterval +
		` and not ` + MentionAbandonedSQL(row) + `)`
}

// MentionAbandonedSQL is true of a pending mention attempt no send is coming for while it reads
// so, and that no sender holds: created more than MentionSweepWindow ago, or overtaken by a later
// attempt of the same target that did not fail (MentionAttemptStandsSQL), and claimed by nobody
// within DeliveryClaimLapse. The delivery sweep sends no such attempt; it settles the overtaken
// ones superseded once that later attempt has been sent (MentionAttemptDeliveredLaterSQL,
// settleSupersededMentions in internal/dispatch/api), and leaves the ones past the window. The
// outbox settles such an attempt failed before it publishes the copy in the mention's place; a
// claim that commits first leaves the attempt live until that claim lapses, so the sender and the
// outbox never both act on it.
//
// Reading abandoned is not final. The attempt a lane stood down from while a Retry of its mention
// was in flight (claimCommentDeliveryAttempt in internal/dispatch/api) is claim-free and
// overtaken, so it reads abandoned for as long as that Retry stays pending; once the Retry fails
// the attempt stands again and is the sweep's to send (OwedMentionAttemptSQL). Whichever comes
// first decides it: an outbox pass that settles it failed takes it from the sweep, and a sweep
// that sends it leaves the outbox nothing to settle.
func MentionAbandonedSQL(row string) string {
	return `(not ` + MentionAttemptIsTheMentionsSQL(row) + ` and ` + deliveryClaimFreeSQL(row) + `)`
}

// MentionLiveSQL is true of a pending mention attempt whose send is live and the outbox still
// waits on: neither past the lease a send is waited out for (MentionResumedSQL) nor abandoned
// (MentionAbandonedSQL), which is to say created within DeliveryClaimLapse and claimed, or
// unclaimed and the mention's still. That is the mention's own attempt in the DeliveryClaimLapse
// after its comment committed - claimed, which the mention sender does when the attempt is
// committed and keeps doing while the send waits on its recipient's lane, or unclaimed, the shape
// of an attempt whose send the sender refused - and, within that same lease, an attempt a later
// one overtook while a sender holds it. The outbox holds a mentioned session's copy back while
// its attempt is live, so that wait is bounded by the lease, whoever holds the attempt.
func MentionLiveSQL(row string) string {
	return `(not ` + MentionResumedSQL(row) + ` and not ` + MentionAbandonedSQL(row) + `)`
}

// OwedTopicFamily and OwedAnySession are the two words of events.owed_keys that name no subject:
// what an event still owes once the outbox's last record of it was written (recordBatch and
// owedKeys in internal/dispatch/outbox). OwedTopicFamily is a send to the event's owner's topic
// family, the notifications.dispatch. subjects of its issue, document or project, which reach
// every session that follows them. OwedAnySession is the session an event whose recipient read
// failed may still owe a copy, unnamed because the read that would name it did not answer. Every
// other word is a subject: notifications.agent.<session>, a send to that session, or a role's own
// topic (contracts.RoleTopicPrefix), a role route not reached yet, whatever session holds the role
// - the holder is read when a copy asks (MentionCopyRolesSQL), as the outbox reads it again at
// each batch, so a holder that changed between the record and the copy is the one asked about.
const (
	OwedTopicFamily = "topic-family"
	OwedAnySession  = "any-session"
)

// MentionCopyHolderSQL reads the earlier event a copy of a mention waits behind before it reaches
// the session it is bound for - its id and its publish_error, the reason its last publish attempt
// failed - and no row while the copy waits for nothing. The copy is of the comment whose
// comment.created event's id is $1, and $2 is that session's key (the subject OwedTopicFamily's
// doc names). It waits while an earlier event of the same owner - an issue, a document or a
// project, spelled as the outbox orders an owner's events - is unpublished, is no pending
// subscription command, and still owes a send that session may take before the copy: one to the
// owner's topic family, which any session may follow and the outbox cannot know which do, one to
// that very key, or one to a session its failed recipient read did not name (OwedAnySession). The
// earliest such event is the one read. A role route an earlier event still owes holds the copy
// only when the role's holder is that session, which this statement cannot read:
// MentionCopyRuleSQL reads MentionCopyRolesSQL's rows for those routes beside it, in the same
// statement, when this one answers no row.
//
// What an earlier event owes is what the outbox's last record of it says (events.owed_keys), as
// its destinations stood when the batch that wrote it read them, and that record is trusted only
// while no event of the owner has been written since that read: events.owed_seq is the owner's
// last_seq the batch read beside them, and an owner whose last_seq is past it has had a write the
// record did not see. Every write that makes a session a destination of an owner's events - the
// issue's route, its claim, an ask's follower - appends an event of that owner in the same
// transaction, and an event write takes the owner's row before it draws its seq, so the owner's
// events commit in seq order and such a write always moves last_seq past every record made
// before it. A record older than the owner's newest event therefore holds the copy until a batch
// that read that event writes it again, whatever that write was and whether its own event is
// published yet: the comment's own event moves last_seq too, so a copy waits for a record made
// after its comment of each earlier event still unpublished. The newest event is read as the
// owner's newest that is no pending subscription command (api/subscribers.go): such a command
// moves last_seq too, but makes no session a destination and no batch reads it, so counting it
// would hold a copy until the earlier event's own back-off ended
// (TestAPendingSubscriptionCommandLeavesAnEarlierEventsRecordCurrent). The record that writes owed_keys
// writes owed_seq beside it, under the same hold; a record that writes neither - one made after
// its process lost the publisher hold, or one of the release before this one - leaves both as
// they were, and the copy waits on them.
//
// An event the outbox has not recorded yet (owed_keys and owed_seq null) owes its topic family at
// least, the first destination of every event, so it holds every copy. It must: a new event has
// no record until the outbox's first batch of it, and a comment written directly after it would
// otherwise pass it, which is the case the order exists for. Null is also every event no record
// of this release has written, the release before it among them: such an event holds the copies
// of its owner's later comments until it is published or recorded again, as one that owes its
// topic family would.
//
// It is the order the outbox keeps for its own sends (planChains), asked by the two roads a
// mention's copy takes outside the outbox's chains: the API's send of the mention
// (deliverResolvedCommentMention in internal/dispatch/api) and the outbox's fallback pass
// (decideFallbackCopy), each through copyrule.Holder and MentionCopyRuleSQL. The read walks the
// partial index events_outbox_owner, whose predicate the query's own clauses spell, so it reads
// the owner's unpublished events and no other, and the owner's newest seq backwards over its
// unique (owner, seq) index, once: the newest-seq subquery ends with offset 0, which keeps the
// planner from pulling it up into the filter on the earlier events, where it ran once for each of
// them and read the newest event's payload each time. The exhaustive model of this order
// (TestTheMentionCopyOrderModel in internal/dispatch/outbox) holds this rule, and
// TestTheModelsCopyRuleIsTheSQLRule runs both on the same rows, through copyrule.Holder. It is a
// constant so that a guard reading a statement's SQL can read it (the keyed-write guard of
// internal/dispatch/api).
const MentionCopyHolderSQL = `select k.id, k.publish_error
		from events c
		cross join lateral (
			select coalesce(
				(select n.seq from events n where n.issue_key = c.issue_key
				   and (n.payload ->> 'pending') is distinct from 'true' order by n.seq desc limit 1),
				(select n.seq from events n where n.artifact_id = c.artifact_id
				   and (n.payload ->> 'pending') is distinct from 'true' order by n.seq desc limit 1),
				(select n.seq from events n where n.project_key = c.project_key
				   and (n.payload ->> 'pending') is distinct from 'true' order by n.seq desc limit 1)
			) as last_seq offset 0
		) o
		join events k on coalesce(k.issue_key, k.artifact_id::text, k.project_key) = coalesce(c.issue_key, c.artifact_id::text, c.project_key)
		where c.id = $1::bigint
		  and k.id < c.id
		  and k.published_at is null
		  and (k.payload ->> 'pending') is distinct from 'true'
		  and (k.owed_keys is null
		       or k.owed_seq is null
		       or k.owed_seq < o.last_seq
		       or k.owed_keys && array['` + OwedTopicFamily + `', '` + OwedAnySession + `', $2::text]::text[])
		order by k.id
		limit 1`

// MentionCopyRolesSQL reads the role routes the earlier events of a comment's owner still owe:
// for each role topic one of them owes, that topic and the earliest such event, with its id and
// publish_error, the comment's comment.created event's id being $1. Its rows are the earlier
// events MentionCopyHolderSQL cannot judge: each holds a copy bound for the role's holder, and
// only the caller can read who that is now (copyrule.Holder's holds, which the API's send and the
// outbox's fallback pass each give it). It reads the same owner's unpublished events as
// MentionCopyHolderSQL, through events_outbox_owner, and answers no row - the usual case - when
// none of them owes a role route.
const MentionCopyRolesSQL = `select distinct on (owed.owed_key) owed.owed_key, k.id, k.publish_error
		from events c
		join events k on coalesce(k.issue_key, k.artifact_id::text, k.project_key) = coalesce(c.issue_key, c.artifact_id::text, c.project_key)
		cross join lateral unnest(k.owed_keys) as owed(owed_key)
		where c.id = $1::bigint
		  and k.id < c.id
		  and k.published_at is null
		  and (k.payload ->> 'pending') is distinct from 'true'
		  and starts_with(owed.owed_key, '` + contracts.RoleTopicPrefix + `')
		order by owed.owed_key, k.id`

// MentionCopyRuleSQL is the copy rule as one statement, so in one snapshot: MentionCopyHolderSQL's
// row, with an empty role topic, and, only when that answers none, MentionCopyRolesSQL's rows, in
// role topic order. $1 and $2 are MentionCopyHolderSQL's. Read as two statements, a write between
// them could move what an earlier event owes from a role route the copy's session holds to that
// session's own key - a route moved to the session, which a batch then records - and the second
// statement would find no role owed while the first found no key: the copy would pass an event
// that each read alone holds it behind (TestTheCopyRuleReadsAnEarlierEventsRecordInOneSnapshot in
// internal/dispatch/outbox). Its one reader is copyrule.Holder, which both roads of a copy call
// (TestOnlyHolderReadsTheCopyRule).
const MentionCopyRuleSQL = `with holder as materialized (` + MentionCopyHolderSQL + `)
	select ''::text as role_topic, id, publish_error from holder
	union all
	select owed_key, id, publish_error from (` + MentionCopyRolesSQL + `) roles
	where not exists (select 1 from holder)
	order by role_topic`

// MentionCopyHolder is the earlier event a copy of a mention waits behind (MentionCopyRuleSQL):
// its id, and why its last publish attempt failed, nil while none has.
type MentionCopyHolder struct {
	EventID      int64
	PublishError *string
}

// MentionCopyHeldWarnAfter is how long a copy of a mention waits behind an earlier event before
// the road that holds it logs one WARN naming the owner, that event and its last publish error.
// It is a claim lease (DeliveryClaimLapse), the longest the outbox waits on a live mention before
// it holds that mention's copy as a fallback row: a copy normally waits the milliseconds the
// outbox takes to publish an event, and one waiting a lease waits on an earlier event whose
// publish has failed, by then about six times on the outbox's back-off (retry.Delay).
const MentionCopyHeldWarnAfter = DeliveryClaimLapse

// MentionSession is the one session a mention attempt counts under, ok false when it counts under
// none: sessionID, the session the mention is pinned to ("" when it is pinned to none), or else
// the <id> of a session:<id> target - an unpinned mention whose lookup went unanswered, or one
// that failed before its sender resolved it - the one session that target can reach. An unpinned
// role:X counts under no session: only the listener knows its holder. MentionSessionSQL is the
// same rule over a comment_deliveries row.
func MentionSession(sessionID, target string) (string, bool) {
	if sessionID != "" {
		return sessionID, true
	}
	if id, ok := strings.CutPrefix(target, "session:"); ok && id != "" {
		return id, true
	}
	return "", false
}

// MentionSessionSQL is MentionSession over the comment_deliveries row named row - its alias, or
// the table's own name, as the mention predicates above take it - null when the attempt counts
// under no session (substr drops the 8 bytes of "session:").
func MentionSessionSQL(row string) string {
	return `coalesce(` + row + `.session_id, case when ` + row + `.target like 'session:%' then substr(` + row + `.target, 9) end)`
}

// CommentDelivery records one attempt to deliver a mention to its resolved session.
type CommentDelivery struct {
	CommentID  string  `json:"comment_id"`
	Target     string  `json:"target"`
	Attempt    int     `json:"attempt"`
	Delivery   string  `json:"delivery"`
	SessionID  *string `json:"session_id"`
	EnvelopeID *string `json:"envelope_id"`
	// Duplicate reports that the stream already held this message when the attempt was sent: an
	// earlier attempt landed, so this one is a repeat the recipient is not handed again
	// (DELIVERY_DUPLICATE_WINDOW_MS in packages/contracts). EnvelopeID is then nil.
	Duplicate bool `json:"duplicate"`
	// State is "pending" before the send, then "sent" for a mention the listener handed to a
	// running session, "queued" for one it stored for a session it knows that is not running
	// and hands over when that session runs again, or "failed". A reader that asks whether the
	// listener took the message counts "sent" and "queued" alike (api/envoy_resolve.go,
	// deliveryOutcome).
	State        string    `json:"state"`
	Error        *string   `json:"error"`
	ResolveError *string   `json:"resolve_error"`
	ReplyID      *string   `json:"reply_id"`
	CreatedAt    time.Time `json:"created_at"`
}

// CommentDeliveryEventPayload is the durable outcome of one mention delivery attempt.
type CommentDeliveryEventPayload struct {
	CommentID string `json:"comment_id"`
	// AskID is the ask whose thread holds the comment, so a consumer keyed on the ask
	// (the Inbox row, the ask card) sees a receipt that changes the thread it renders.
	// Nil when the comment belongs to no ask.
	AskID     *string `json:"ask_id"`
	Target    string  `json:"target"`
	Attempt   int     `json:"attempt"`
	Delivery  string  `json:"delivery"`
	SessionID *string `json:"session_id"`
	// State is how the attempt settled, which the dashboard renders verbatim: "sent", "queued"
	// or "failed" (CommentDelivery.State). A receipt carries no "pending": the sender that
	// appends it settles the row in the statement that appends it (contracts'
	// SettledDeliveryState, and deliveryOutcome, which never answers pending).
	State string `json:"state"`
	// Duplicate reports that the stream already held this message: an earlier attempt landed, so
	// this one is a repeat the mentioned session is not handed again.
	Duplicate bool    `json:"duplicate,omitempty"`
	Error     string  `json:"error,omitempty"`
	ReplyID   *string `json:"reply_id"`
}

type Comment struct {
	ID         string  `json:"id"`
	IssueKey   *string `json:"issue_key"`
	ArtifactID *string `json:"artifact_id"`
	Author     Actor   `json:"author"`
	Body       string  `json:"body"`
	Anchor     *Anchor `json:"anchor"`
	AnchorPosition
	ReplyTo *string `json:"reply_to"`
	// Answers is the comment this reply answers, the one its request named, where ReplyTo is the
	// head of the thread the write climbed to (comments.answers, api.threadHeadOf). The two are
	// the same on a reply to a thread's root; a reply that names an ask alone carries neither,
	// as no comment that is not a reply does. A conversation nests a reply under it.
	Answers *string `json:"answers"`
	AskID   *string `json:"ask_id"`
	// Turn is set on a reply to an open ask (AskID non-nil) and names whose turn the reply hands
	// over: "human" when the human needs to act, "agent" when the comment is a progress note and
	// the asking agent still owes the next move. A human's reply always hands the turn to the
	// agent. The ask's WaitingOn follows its newest reply's Turn except where an approval request
	// overrides it (moved, or handed back after this reply). Nil on replies under a closed ask
	// (nothing is waiting) and on every other comment.
	Turn       *string `json:"turn"`
	Resolved   bool    `json:"resolved"`
	ResolvedBy *Actor  `json:"resolved_by"`
	ResolvedAt *string `json:"resolved_at"`
	EditedAt   *string `json:"edited_at"`
	// DeletedAt and DeletedBy mark a comment its author deleted: the body is cleared, the body
	// it held is kept in post_body_history, and every read of the comment gives the mark and no
	// body. Nil on every comment that stands.
	DeletedAt  *time.Time        `json:"deleted_at"`
	DeletedBy  *Actor            `json:"deleted_by"`
	Suggestion *Suggestion       `json:"suggestion"`
	CreatedAt  time.Time         `json:"created_at"`
	Mentions   []Mention         `json:"mentions"`
	Deliveries []CommentDelivery `json:"deliveries"`
	// ReplyBlock is the block of the comment this reply answers, when it names one
	// (reply_to_block); null on every other comment.
	ReplyBlock *ReplyBlock `json:"reply_block"`
	// RepliesToBlock is the node id comments.replies_to_block stores, null for a comment that
	// names no block; ReplyBlock is read from it, and only for a comment that names one.
	RepliesToBlock *string `json:"-"`
}

// ReplyBlock is the block a reply answers: its node id ('<item kind>/<item id>#<block id>') and
// reference (none for a block of a direct message, which has no address), its id, its stored
// excerpt (its text as refs.BlockExcerpt cuts it, the last text it held once removed), and
// whether its item's current revision no longer holds it.
//
// EditedAt, DeletedAt and DeletedBy are the marks of the quoted post, read from its own row, so a
// read that prints the reply without its parent (GET /api/v1/comments/{id} or GET
// /api/v1/issues/{key}/messages/{id} of the reply, and GET /api/v2/comments/{id} or GET
// /api/v2/messages/{id}) still says the post was edited or deleted.
// EditedAt is the time its author last edited it, absent on a post nobody edited, as the delete
// mark is absent while the post stands: contracts' ReplyBlockSchema is held to this shape's
// document (dispatch-api-owned.ts) and must read a frame written before a mark as it did
// (dispatch-inbound-parity.test.ts), which together leave a mark optional, never null. DeletedAt
// and DeletedBy mark a comment or a message its author deleted: the delete clears every excerpt
// its blocks stored (refs.TombstoneItem), so the block reads removed with no text, and the mark
// is what says the post itself is gone rather than the one block. All three are absent on a part
// of an ask, which no correction marks. An event's reply_block keeps the marks the write that
// appended it read. A reply's delete event (comment.deleted, message.deleted) carries the block
// with every field but its text, quote and occurrence: its text is empty and the other two are
// absent, because a delete event carries no text of another post.
//
// Quote and Occurrence are the words of the block the reply quotes and which of their matches in
// the block's plain text they are, counted from 0, as the reply stored them
// (comments.replies_to_quote and replies_to_occurrence, and the same two of messages): both or
// neither, absent on a reply that quotes nothing, as the marks are absent where the post holds
// none. A read leaves both out once the quoted post is deleted (refs.ReplyBlocks), as they are
// words of that post.
type ReplyBlock struct {
	Node       string     `json:"node"`
	Ref        string     `json:"ref,omitempty"`
	BlockID    string     `json:"block_id"`
	Text       string     `json:"text"`
	Removed    bool       `json:"removed"`
	EditedAt   *time.Time `json:"edited_at,omitempty"`
	DeletedAt  *time.Time `json:"deleted_at,omitempty"`
	DeletedBy  *Actor     `json:"deleted_by,omitempty"`
	Quote      *string    `json:"quote,omitempty"`
	Occurrence *int       `json:"occurrence,omitempty"`
}

// ItemBlocks is the answer of GET /api/v1/comments/{id}/blocks and GET
// /api/v1/messages/{id}/blocks, and what GET /api/v2/comments/{id} and GET /api/v2/messages/{id}
// carry with include=blocks: the comment or message as a graph node, the comment's revision (a
// message records none, its author's edit of it included, so it has none), whether its blocks
// are indexed from the body it stores, and its current blocks in body order. While the item is
// owed an index, or its index was made from another body than the stored one, Indexed is false
// and Blocks is empty: a read writes nothing, and the dashboard's editor then edits the comment
// without carrying block ids.
type ItemBlocks struct {
	Item     GraphNode   `json:"item"`
	Revision *int        `json:"revision,omitempty"`
	Indexed  bool        `json:"indexed"`
	Blocks   []ItemBlock `json:"blocks"`
}

// ItemBlock is one current block of a comment or message: its id, its Proof type, its whole text as
// its author wrote it, its reference (none for a block of a direct message, which has no address),
// and From and To, where it starts and ends in the stored body in UTF-16 code units (a JavaScript
// string index). A comment block also carries the revision its text last changed in and that
// revision's time; a message block carries neither, since a message records no revisions and this
// answer reads no changed time for one: the edit that last rewrote a message's block reaches a
// reader as that block's graph node, whose ChangedAt it is. Embedding is where meaning search
// stands on the block (BlockEmbedded, BlockEmbeddingPending, BlockNotEmbedded).
type ItemBlock struct {
	ID              string     `json:"id"`
	Type            string     `json:"type"`
	Text            string     `json:"text"`
	Ref             string     `json:"ref,omitempty"`
	From            int        `json:"from"`
	To              int        `json:"to"`
	ChangedRevision *int       `json:"changed_revision,omitempty"`
	ChangedAt       *time.Time `json:"changed_at,omitempty"`
	Embedding       string     `json:"embedding"`
}

// Where meaning search stands on one block (ItemBlock.Embedding, ArtifactBlock.Embedding): every
// window of blocks covering it is embedded at the text it holds now, one of them is still waiting
// for its vector, or no window covers the block at all - a block the indexer leaves out of every
// window, and every block of an item whose windows are not written yet.
const (
	BlockEmbedded         = "embedded"
	BlockEmbeddingPending = "pending"
	BlockNotEmbedded      = "none"
)

// Suggestion carries a proposed document replacement and its resolution.
type Suggestion struct {
	ReplaceWith string `json:"replace_with"`
	Accepted    *bool  `json:"accepted"`
}

// ReferenceChanges is what one write moved in the reference graph, in the shape every event
// that reports it carries: the counted targets it touched, and TruncatedKinds, the kinds (issue,
// ask, artifact, block) of which it touched more than an event names, for which the reader
// refreshes every read wholesale while it still refreshes the named targets of the other kinds.
type ReferenceChanges struct {
	Targets        []ChangedReference
	TruncatedKinds []string
}

// Truncated is whether the write touched more targets of some kind than the event names.
func (c ReferenceChanges) Truncated() bool {
	return len(c.TruncatedKinds) > 0
}

// The three wire keys every event that reports reference changes carries. A typed payload spells
// them in its struct tags through ReferenceChangesPayload and a map payload through
// NameReferenceChanges, and model_test.go pins the two spellings together.
// ReferencesChangedTruncatedKey stays beside the kinds for a reader written before them, which
// falls back for every kind.
const (
	ReferencesChangedKey               = "references_changed"
	ReferencesChangedTruncatedKey      = "references_changed_truncated"
	ReferencesChangedTruncatedKindsKey = "references_changed_truncated_kinds"
)

// ReferencedByCountKey is the wire key carrying how many graph_edges rows point at an ask. Ask
// struct tag, the issue detail's ask rows and the map-shaped event payloads all spell it here,
// and model/reference_changes_test.go pins the spelling against the struct.
const ReferencedByCountKey = "referenced_by_count"

// ReferenceChangesPayload is the fields a typed event payload carries, embedded so every payload
// spells them once.
type ReferenceChangesPayload struct {
	ReferencesChanged               []ChangedReference `json:"references_changed,omitempty"`
	ReferencesChangedTruncated      bool               `json:"references_changed_truncated,omitempty"`
	ReferencesChangedTruncatedKinds []string           `json:"references_changed_truncated_kinds,omitempty"`
}

// NameReferenceChanges records what a write moved on a map-shaped event payload, in the same
// keys the typed payloads carry.
func NameReferenceChanges(payload map[string]any, changes ReferenceChanges) {
	if len(changes.Targets) > 0 {
		payload[ReferencesChangedKey] = changes.Targets
	}
	if changes.Truncated() {
		payload[ReferencesChangedTruncatedKey] = true
		payload[ReferencesChangedTruncatedKindsKey] = changes.TruncatedKinds
	}
}

// ChangedReference is a node whose inbound reference edges one write moved, addressed the way
// the lists that carry its backlink count are keyed: an issue by key, an ask by id together
// with the issue or document whose ask list holds its row. A document or file (kind "artifact")
// is named by its uuid, the id its Referenced by panel's read reports for the node, and by Ref,
// its dispatch:// address as refs.ArtifactRef spells it (the reference that panel is opened on);
// Ref is empty for an artifact whose owner names no address. An artifact entry carries neither
// IssueKey nor ArtifactID, which address an ask's row list. A block of a document (kind "block")
// is named by its node id (`<document ref_key>#<block id>`, the id its graph read reports), by Ref,
// its reference as refs.BlockRef spells it, and by ArtifactID, its document's uuid, whose panel
// lists the edges at its blocks; a write names one whose inbound edges, or whose text, it moved.
type ChangedReference struct {
	Kind       string  `json:"kind"`
	ID         string  `json:"id"`
	IssueKey   *string `json:"issue_key,omitempty"`
	ArtifactID *string `json:"artifact_id,omitempty"`
	Ref        string  `json:"ref,omitempty"`
}

// EventBody is the body an event carries and whether that is only its first part. A body is
// bounded block by block now (itemblocks.Check, contracts.DispatchBlockUnits on each block and
// contracts.DispatchItemBlocks on how many blocks it holds), so one body can be far longer than
// any single NATS payload: an event carries the first contracts.DispatchEventBodyMax UTF-16
// units of it and says so, and every reader gets the rest from the server by reading the item
// itself (GET /api/v1/comments/{id} or GET /api/v2/comments/{id}, GET /api/v1/messages/{id} or GET
// /api/v2/messages/{id}).
//
// A body of at most that many units rides whole and answers false. A longer one is cut at the
// last blank line inside the bound, else at the last line break inside it, else at the last
// character boundary, and answers true; a cut that would leave nothing falls through to the rule
// after it. The head is text.HeadUnits16's, of whole characters, so a character whose UTF-16 form
// is a surrogate pair is carried whole or not at all, and a byte that is not valid UTF-8 reads as
// U+FFFD and counts as the one unit the JSON encoder writes for it.
func EventBody(body string) (string, bool) {
	head, cut := text.HeadUnits16(body, contracts.DispatchEventBodyMax)
	if !cut {
		return body, false
	}
	if cut := strings.LastIndex(head, "\n\n"); cut > 0 {
		return head[:cut], true
	}
	if cut := strings.LastIndexByte(head, '\n'); cut > 0 {
		return head[:cut], true
	}
	return head, true
}

// CommentEventPayload is the wire payload of comment.* and suggestion.* events:
// the comment's own fields plus the anchored artifact's name. Comment is
// embedded so the JSON stays flat, which is the shape every consumer reads.
type CommentEventPayload struct {
	Comment
	// BodyTruncated is that Body is the first part of the comment's body and not all of it
	// (EventBody). A reader that needs the rest reads GET /api/v1/comments/{id} or GET
	// /api/v2/comments/{id}.
	BodyTruncated bool   `json:"body_truncated,omitempty"`
	ArtifactName  string `json:"artifact_name"`
	// ProjectKey and ArtifactSlug identify the document owning an artifact comment,
	// including direct author routes whose topic no longer carries document details.
	ProjectKey   string `json:"project_key,omitempty"`
	ArtifactSlug string `json:"artifact_slug,omitempty"`
	// AskQuestion is the question text of the ask this comment replies to
	// (Comment.AskID), carried alongside the id-shaped in_reply_to so a
	// notification renderer can show "re: <question>" instead of a bare UUID.
	// Empty when the comment does not reply to an ask.
	AskQuestion string `json:"ask_question,omitempty"`
	// AskState is that ask's state when the comment was posted. A human reply
	// while the ask is still "open" is a request for clarification: the asker
	// answers in the thread or rewords the question. Empty when the comment does
	// not reply to an ask.
	AskState string `json:"ask_state,omitempty"`
	// AskWaitingOn is the open ask's Ask.WaitingOn once this comment is its newest
	// reply, so a stream consumer can move the ask between "waiting on you" and
	// "waiting on the agent" without re-reading it. Empty when the comment does not
	// reply to an open ask.
	AskWaitingOn string `json:"ask_waiting_on,omitempty"`
	// AskSessions is carried by comment.created alone, on a comment in an ask's thread: the
	// sessions that own the ask as the comment's write leaves them, read in the comment's own
	// transaction (api's askSessions). They are the ask's author when a session wrote it, then
	// each other session that follows it (ask_followers), ordered by its follow time (since) and
	// then session id, then the comment's own author when a session wrote the comment and neither
	// of those names it, each once. Every copy of the event carries the same list, the outbox's
	// stand-in for an event the bus refused among them (it keeps this list whole, whatever its
	// size: outbox's standInWholeFields), so a reader that knows its own session tells from this
	// list whether the reply is on that session's own ask, as the comment's write left the owners.
	// [] when no session owns the ask (a person wrote it and no session follows it). Absent on
	// every other comment event, on a comment outside an ask's thread, and on an event a server
	// older than the field wrote.
	AskSessions []string `json:"ask_sessions,omitzero"`
	// ThreadRootID is the id of the head of the thread the comment joined, which is also
	// what Comment.ReplyTo stores for it. Carried by comment.created, by the
	// comment.answered a delivery callback appends, and by comment.edited and comment.deleted;
	// empty when the comment replies to an ask or is a root comment.
	ThreadRootID string `json:"thread_root_id,omitempty"`
	// SuppressRoute is resolved before the comment event commits, so the outbox can deduplicate
	// without consulting the live session registry. It names a candidate only: a session the
	// comment's mentions deliver it to as far as its creation knows - the session the mention's
	// lookup pinned, or the <id> of a session:<id> mention whose lookup went unanswered within its
	// bound (that mention itself stays unpinned; MentionSession). The outbox's other session routes
	// (an author, the thread's sessions, the primary document's, the claimant, a follower) read the
	// comment's own mentions as their candidates the same way. The mention's send runs after the
	// commit and can fail, so the outbox decides each candidate's copy when it publishes by what
	// that mention's attempts came to - the copy skipped once it was sent, held back while it is
	// live, published, under the failed send's dedupe key, once it failed or was abandoned, and
	// held for the fallback pass while the delivery sweep resends it - as publishFallbackCopies in
	// internal/dispatch/outbox describes; this payload is never touched again.
	// SuppressRoute marks the issue route's copy as left to a mention: either the route names a
	// candidate, because its lookup pinned it or because its own lookup went unanswered and it is
	// session:<id> (SuppressedRoute is the route string, SuppressedRouteSessionID that candidate),
	// or the route string equals a mention's target whose lookup went unanswered (SuppressedRoute
	// alone, no session known), and the outbox then applies the rule to the mention of that
	// target, while the route is still that string.
	// The route copy still duplicates the mention for an unanswered role:X mention whose holder
	// the route names under another string, and for a role:X route whose own lookup went
	// unanswered while a mention of another string reaches its holder; that session then receives
	// two copies. Every other session route duplicates an unanswered role:X mention whose holder it
	// reaches the same way: only the listener knows that holder.
	SuppressRoute            bool    `json:"suppress_route"`
	SuppressedRoute          string  `json:"suppressed_route,omitempty"`
	SuppressedRouteSessionID *string `json:"suppressed_route_session_id,omitempty"`
	// MentionsDecideRoutes records that the comment reaches sessions beyond its mentions - the
	// issue had a route or a session claimant, the comment replies to a thread or joins an ask's
	// thread that has followers, it is on a document, or it is on an issue whose primary document
	// credits a session - so its mentions were resolved, through a listener take-over, before it
	// committed, and the route above and the outbox's session routes were decided on those
	// resolutions. Each mention's first attempt keeps its resolution for whichever sender finishes
	// it: a mention resolved again after the commit could reach a session one of those routes
	// reaches too. Omitted when false.
	MentionsDecideRoutes bool `json:"mentions_decide_routes,omitempty"`
	// ReferenceChangesPayload names the nodes whose inbound reference edges this write moved,
	// so a reader carrying their batched backlink counts refreshes exactly those rows.
	ReferenceChangesPayload
	// ThreadLogins is carried by comment.created, comment.answered, comment.edited and
	// comment.deleted: every login with a Replies row on the comment's thread (its ask, else its
	// root), read in the write's own transaction (events.ThreadLogins). Absent on every other
	// comment event.
	ThreadLogins []string `json:"thread_logins,omitzero"`
	// RenamedVersion is carried by comment.deleted alone, of a comment whose accepted suggestion
	// named a document version after the comment's body: that version as the delete renamed it
	// (api's renameAcceptedVersion), so a reader holding the document's versions gives it the name
	// every read of them now gives. Its name quotes the suggestion's quote and replacement, the
	// document's own text since the accept, and none of the comment's body. Absent on every other
	// comment event, on a delete that renamed no version, and on an event a server older than the
	// field wrote.
	RenamedVersion *RenamedVersion `json:"renamed_version,omitempty"`
}

// RenamedVersion is a document version the delete of a comment renamed
// (CommentEventPayload.RenamedVersion): its document, its number, and the name (Version.Summary)
// the delete gave it.
type RenamedVersion struct {
	ArtifactID string `json:"artifact_id"`
	Number     int    `json:"number"`
	Summary    string `json:"summary"`
}

// Message is a short update, optionally linked to an issue and threaded under another message.
type Message struct {
	ID        string  `json:"id"`
	IssueKey  *string `json:"issue_key"`
	Author    Actor   `json:"author"`
	Body      string  `json:"body"`
	Target    *string `json:"target"`
	InReplyTo *string `json:"in_reply_to"`
	// BroadcastID names the broadcast this message is one recipient's copy of, and is null for
	// every other message.
	BroadcastID *string   `json:"broadcast_id"`
	CreatedAt   time.Time `json:"created_at"`
	// EditedAt is when the author last replaced the body, nil on a message nobody edited. Only
	// an issue message can be edited; a message with no issue is refused (NOT_AN_ISSUE_MESSAGE).
	EditedAt *time.Time `json:"edited_at"`
	// DeletedAt and DeletedBy mark a message its author deleted: the body is cleared, the body
	// it held is kept in post_body_history, and every read of the message gives the mark and no
	// body. Nil on every message that stands.
	DeletedAt  *time.Time        `json:"deleted_at"`
	DeletedBy  *Actor            `json:"deleted_by"`
	Deliveries []MessageDelivery `json:"deliveries"`
	// ReplyBlock is the block of the message this reply answers, when it names one
	// (in_reply_to_block); null on every other message.
	ReplyBlock *ReplyBlock `json:"reply_block"`
	// RepliesToBlock is the node id messages.replies_to_block stores, null for a message that
	// names no block; ReplyBlock is read from it, and only for a message that names one.
	RepliesToBlock *string `json:"-"`
}

// MessageDelivery records one attempt to reach a live agent with a targeted message.
type MessageDelivery struct {
	MessageID  string  `json:"message_id"`
	Attempt    int     `json:"attempt"`
	Delivery   string  `json:"delivery"`
	SessionID  string  `json:"session_id"`
	EnvelopeID *string `json:"envelope_id"`
	// Duplicate reports that the stream already held a message under this attempt's key when the
	// attempt was sent: an earlier attempt landed, or another sender's message holds the key, so
	// the stream stored nothing new for this one (DELIVERY_DUPLICATE_WINDOW_MS in
	// packages/contracts). EnvelopeID is then nil: the copy the stream holds may be an earlier
	// attempt's or another sender's under the same key, and an older listener answers the envelope
	// this send minted, which JetStream discarded, so a duplicate's answer is no envelope id to
	// record.
	Duplicate bool `json:"duplicate"`
	// State is "pending" before the send, then "sent" for a message the listener handed to a
	// running session, "queued" for one it stored for a session it knows that is not running
	// and hands over when that session runs again, or "failed". A reader that asks whether the
	// listener took the message counts "sent" and "queued" alike (api/envoy_resolve.go,
	// deliveryOutcome).
	State     string    `json:"state"`
	Error     *string   `json:"error"`
	ReplyID   *string   `json:"reply_id"`
	CreatedAt time.Time `json:"created_at"`
	// RequestedBy is the actor whose send opened the attempt: the person who wrote or retried
	// the message, or the session a bearer's retry named. A resume keeps it. Nil on an attempt
	// written before Dispatch recorded it, which is never read as a person's.
	RequestedBy *Actor `json:"requested_by"`
	// AcceptedAt and AcceptedAs record that the attempt's session took the message
	// (POST /api/v1/messages/{id}/deliveries/{attempt}/accept, or PUT
	// /api/v2/messages/{id}/deliveries/{attempt}/state with state accepted), and as what:
	// "user_turn", the session's own user turn. At most one attempt of a message is ever accepted.
	AcceptedAt *time.Time `json:"accepted_at"`
	AcceptedAs *string    `json:"accepted_as"`
	// WithdrawnAt records that a stop removed this message from the attempt's session queue.
	WithdrawnAt *time.Time `json:"withdrawn_at,omitempty"`
}

// connectedOnlyMark is the one value message_deliveries.connected_only holds beside null
// (migration 20261114081434): the attempt's sends ask the listener for a session that is
// running now. Null is every other attempt, and every attempt a release older than the column
// wrote.
const connectedOnlyMark = "connected_only"

// ConnectedOnlySQL reads message_deliveries.connected_only as a bool, for a select list or a
// returning clause over that table.
const ConnectedOnlySQL = "(connected_only is not null)"

// ConnectedOnlyColumn is the message_deliveries.connected_only value a send that asked
// connectedOnly stores: connectedOnlyMark, or null.
func ConnectedOnlyColumn(connectedOnly bool) *string {
	if !connectedOnly {
		return nil
	}
	return new(connectedOnlyMark)
}

// MessageEventPayload wraps a Message with the reply target's body preview (first 160
// characters, ReplyBody), or the preview of the block it names (ReplyBlock), so a reply can
// render "re: <preview>" without a second lookup. A reply's message.deleted carries neither
// preview: no ReplyBody, and the ReplyBlock with its routing fields and no text, since a delete
// event carries no text of another post.
type MessageEventPayload struct {
	Message
	// BodyTruncated is that Body is the first part of the message's body and not all of it
	// (EventBody). A reader that needs the rest reads GET /api/v1/messages/{id} or GET
	// /api/v2/messages/{id}.
	BodyTruncated bool   `json:"body_truncated,omitempty"`
	ReplyBody     string `json:"reply_body,omitempty"`
	// ThreadTarget is the target of the reply's thread root: the conversation the reply
	// lands in, for a consumer that groups a thread under its root. A session replying to a
	// message aimed at that session inherits no target of its own (the target would be
	// itself), so its own Target names no conversation. Empty on a root message, whose
	// Target already names one, and on a reply under an untargeted thread. It is the root's
	// target column verbatim, so it is whatever a target may be - "session:<id>" or the
	// "role:<role>" route the thread was aimed at - and never resolved to a session.
	ThreadTarget string `json:"thread_target,omitempty"`
	// ReferenceChangesPayload carries the same signal comment events do.
	ReferenceChangesPayload
	// ThreadLogins is every login whose Inbox the message can have moved, read in its own
	// transaction. On an issue message it is every login with a Replies row on the message's
	// thread (its root, up in_reply_to, events.ThreadLogins); on a direct (issue-less)
	// conversation's, which keeps no Replies row, it is the thread root author's login, the one
	// Inbox an Agent row of that thread sits in, and [] when no person opened the thread. Carried
	// by message.created, message.answered, message.edited and message.deleted; absent on a
	// delivery frame.
	ThreadLogins []string `json:"thread_logins,omitzero"`
}

// UserAgentStateEventPayload is `user_agent_state.updated`: one viewer's Clear or read mark on
// one session's conversation changed. It names the viewer so their other open tabs and devices
// refresh their unread badge; like the other issue-less conversation events it is owned by the
// session, so it is ordered with that session's messages.
type UserAgentStateEventPayload struct {
	Login     string `json:"login"`
	SessionID string `json:"session_id"`
}

// PriorityEventPayload is `priority.updated`: one write of one priority committed, through POST
// /api/v1/priorities or PATCH or DELETE /api/v1/priorities/{id}, or the same writes under
// /api/v2 (api/priorities.go). It names the priority and which of the three writes it was, and
// carries nothing else: a reader refetches its priorities reads on every write, and on a delete
// also the work under that priority, the work under none and every issue read or listing whose rows
// advance it (packages/dispatch/web/src/api/event-refresh.ts). It names no owner, since a priority
// belongs to no project, so the outbox publishes it nowhere and it never notifies (events.Quiet).
type PriorityEventPayload struct {
	ID string `json:"id"`
	// Change is PriorityCreated, PriorityChanged or PriorityDeleted.
	Change string `json:"change"`
}

// The Change of a PriorityEventPayload: a create, a PATCH of its attributes or its place in the
// order, and a delete, which writes the state gone.
const (
	PriorityCreated = "created"
	PriorityChanged = "updated"
	PriorityDeleted = "deleted"
)

// UserThreadStateEventPayload is `user_thread_state.updated`: one viewer's read of the Inbox's
// threads moved. It names the viewer so their other open tabs and devices drop the row, and the
// thread when one thread's read mark moved (PUT /api/v1/me/threads/{id}/read, or a thread mark's
// read_through under /api/v2). A mark-all (POST /api/v1/me/inbox/read, or PATCH /api/v2/me/marks
// by filter), and a dismissal or a restore (POST /api/v1/me/inbox/dismiss, or a thread mark's
// dismissed under /api/v2), name no thread, since one event stands for every thread it changed in
// that project. It is owned by the thread's project, like `user_state.updated`, and never
// notifies.
type UserThreadStateEventPayload struct {
	Login    string `json:"login"`
	ThreadID string `json:"thread_id,omitempty"`
}

// MessageDeliveryEventPayload is the user-visible result of one target delivery attempt.
type MessageDeliveryEventPayload struct {
	MessageID string `json:"message_id"`
	Attempt   int    `json:"attempt"`
	Delivery  string `json:"delivery"`
	SessionID string `json:"session_id"`
	Target    string `json:"target"`
	Title     string `json:"title"`
	// State is how the attempt settled, which the dashboard renders verbatim: "sent", "queued"
	// or "failed" (MessageDelivery.State). A receipt carries no "pending": the sender that
	// appends it settles the row in the statement that appends it (contracts'
	// SettledDeliveryState, and deliveryOutcome, which never answers pending).
	State string `json:"state"`
	// Duplicate reports that the stream already held this message, so the recipient gained
	// nothing from this attempt. Absent means false.
	Duplicate bool   `json:"duplicate,omitempty"`
	Error     string `json:"error,omitempty"`
}

// MessageAcceptedEventPayload is `message.accepted`: the session an attempt went to took the
// message as AcceptedAs. It is never a second `message.delivery` receipt; the attempt's send
// still appends its own. Target is the message's own, `session:<recipient>` for a direct
// message, which is where an issue-less event takes its owner from.
type MessageAcceptedEventPayload struct {
	MessageID  string `json:"message_id"`
	Attempt    int    `json:"attempt"`
	SessionID  string `json:"session_id"`
	AcceptedAs string `json:"accepted_as"`
	Target     string `json:"target"`
}

// MessageWithdrawnEventPayload is message.withdrawn on the latest attempt to SessionID.
// Target is the original message target, including the session owning an issue-less event.
type MessageWithdrawnEventPayload struct {
	MessageID string `json:"message_id"`
	Attempt   int    `json:"attempt"`
	SessionID string `json:"session_id"`
	Target    string `json:"target"`
	TurnID    string `json:"turn_id"`
}

// HandoffSummary is one phase handoff without its body: what GET /api/v1/issues/{key}/handoffs
// lists, newest first, and what POST /api/v1/issues/{key}/handoffs/{phase} answers; GET
// /api/v2/issues/{key}/handoffs lists it as each row's handoff (api.handoffV2), and POST
// /api/v2/issues/{key}/handoffs answers it. Phase is a lowercase slug (Legion writes plan,
// implement, test and review), Version counts from 1 within the issue and phase, and Author is the
// session that wrote it.
type HandoffSummary struct {
	ID        string    `json:"id"`
	IssueKey  string    `json:"issue_key"`
	Phase     string    `json:"phase"`
	Version   int       `json:"version"`
	Author    Actor     `json:"author"`
	CreatedAt time.Time `json:"created_at"`
}

// Handoff is one phase handoff with its body: Body is the exact text the session sent, one JSON
// object, stored as text so a read answers the bytes written.
type Handoff struct {
	HandoffSummary
	Body string `json:"body"`
}

// HandoffRecordedEventPayload is `handoff.recorded`: a session recorded Version of the issue's
// Phase handoff, the record HandoffID. It never carries the body; a reader fetches the record.
type HandoffRecordedEventPayload struct {
	HandoffID string `json:"handoff_id"`
	Phase     string `json:"phase"`
	Version   int    `json:"version"`
}

// StepRecord is one run of one step of an issue's workflow, as the Legion daemon wrote it at the
// run's start and at its end (PUT /api/v1/issues/{key}/steps/{id}, and PUT
// /api/v2/issues/{key}/steps/{id}) and as the read of the issue lists it. Task is the plan's task,
// `default` for an issue whose owner gave no plan; Step is the step's place in the task from 1, and
// 0 for a retro and a merge, which Kind tells apart. Type is "" for those two kinds, Agent the
// claim token of the role that ran it ("" for a merge GitHub made), Session the claim's session
// and Model `<provider>/<model>`, or the model alone where the agent named no provider, each ""
// where the daemon knew none. Model is the model that answered the agent last. SetModel is the
// model the role set its agent to, "" where the record names none. Answers is each model that
// answered the agent's calls during the run, with its count of calls. It is null where the record
// does not know them, and [] for a run whose agent made no call. Generation is the issue's run,
// and Attempt, which no write stores, the place of this run among the issue's runs of the same
// task, step and kind, from 1. Result is passed, failed or stopped, "" while the run still runs;
// ReturnedTo is the place a failed or stopped run returned its task to, 0 being the retro's and
// the merge's place, and Report the handoff its ending role named, each null where the run has
// none. Rating and RatingReason are a retro's alone: the rating, 1 to 5, that the agent that did
// the retro gave the plan the issue ran, and its reason, each null where the record holds none
// (PUT /api/v1/issues/{key}/steps/{id}/rating, and PUT /api/v2/issues/{key}/steps/{id}/rating,
// write them). Experiment and Variant are the experiment a draw put the issue in and the variant it
// drew there, each null where the record holds none (PUT
// /api/v1/issues/{key}/steps/{id}/experiment, and PUT /api/v2/issues/{key}/steps/{id}/experiment,
// write them). StartCommit and EndCommit are the commits the task's head was at when the run
// started and when it ended, and FixCheck, a step's alone, the block id of the CI check a fix run
// fixes, each null where the record holds none (PUT /issues/{key}/steps/{id}/commit-set, one row
// /api/v1 and /api/v2 both serve, writes them).
type StepRecord struct {
	ID           string       `json:"id"`
	Issue        string       `json:"issue"`
	Task         string       `json:"task"`
	Step         int          `json:"step"`
	Kind         string       `json:"kind" enum:"step,retro,merge"`
	Role         string       `json:"role"`
	Type         string       `json:"type"`
	Agent        string       `json:"agent"`
	Session      string       `json:"session"`
	Model        string       `json:"model"`
	SetModel     string       `json:"set_model"`
	Answers      []StepAnswer `json:"answers"`
	Generation   int64        `json:"generation"`
	Attempt      int          `json:"attempt"`
	StartedAt    *time.Time   `json:"started_at"`
	EndedAt      *time.Time   `json:"ended_at"`
	Result       string       `json:"result" enum:",passed,failed,stopped"`
	ReturnedTo   *int         `json:"returned_to"`
	Report       *string      `json:"report"`
	Rating       *int         `json:"rating"`
	RatingReason *string      `json:"rating_reason"`
	Experiment   *string      `json:"experiment"`
	Variant      *string      `json:"variant"`
	StartCommit  *string      `json:"start_commit"`
	EndCommit    *string      `json:"end_commit"`
	FixCheck     *string      `json:"fix_check"`
}

// StepAnswer is one model that answered a step's agent, named as StepRecord.Model names one, with
// its count of calls during the step, 1 or more.
type StepAnswer struct {
	Model string `json:"model"`
	Calls int64  `json:"calls"`
}

// StepTask is one task of an issue: what the issue's newest plan says of it, and every run of its
// steps, in the order they ran. Needs are the tasks of that plan this task needs, each by its id,
// as the plan node records them, [] for a task that needs none; null where the node did not record
// them (a daemon of the release before wrote the plan, or a Dispatch of the release before took the
// write and dropped its needs) and for a task the plan does not hold. It is a pointer, as
// PlanTask.Needs is, so null and [] are two values of the type and not a nil and an empty slice.
// Planned are the steps that plan gives the task, in order, each with where it stands; absent for
// a task the plan does not hold, which only its runs show. Steps are [] for a task of the plan
// none of whose steps ran.
type StepTask struct {
	Task    string        `json:"task"`
	Needs   *[]string     `json:"needs"`
	Planned []PlannedStep `json:"planned,omitempty"`
	Steps   []StepRecord  `json:"steps"`
}

// PlannedStep is one step a plan gives a task, as the steps read answers it: its place in the task,
// from 1, the plan's word for it (a role or `role:key`), and where it stands in the run of the
// issue the plan is of, read from that run's records alone: `not started` where none of them is a
// run of the step, `running` while the newest such run has no end, and that run's result
// (`passed`, `failed` or `stopped`) once it has one. The enum tag is contracts'
// PLANNED_STEP_STATES, which a tag cannot name; TestTheStepRouteNamesContractsWords holds it to
// them.
type PlannedStep struct {
	Step  int    `json:"step"`
	Name  string `json:"name"`
	State string `json:"state" enum:"not started,running,passed,failed,stopped"`
}

// IssueSteps is GET /api/v1/issues/{key}/steps, and what /api/v2 reads page
// (api.issueStepTasks): GET /api/v2/issues/{key}/step-tasks pages its Tasks, and GET
// /api/v2/issues/{key}/steps its runs, task after task. Its Tasks are the tasks of the issue's
// newest plan, in the plan's order, each with its needs, its planned steps and every run of them;
// then every other task with a run, in the order of each such task's first run. An issue with no
// plan and no run answers no task; a key no issue carries answers 404 NOT_FOUND on /api/v1, and no
// IssueSteps.
type IssueSteps struct {
	Issue string     `json:"issue"`
	Tasks []StepTask `json:"tasks"`
}

// PlanTask is one task of a plan: its id, a slug unique in the plan (`default` for the one task of
// an issue whose owner gave no plan, or whose experiment's group takes none from its owner), its
// steps in order, each a role or `role:key`, and the tasks of the plan it needs, each by its id, []
// for a task that needs none and null where the write that recorded the plan carried no needs. It
// has the fields of workflowstore.PlanTask, which the route converts it from.
type PlanTask struct {
	ID    string    `json:"id"`
	Steps []string  `json:"steps"`
	Needs *[]string `json:"needs"`
}

// PlanRecord is the plan one run of an issue ran from, as the Legion daemon wrote it when that
// run's work started and replaced it at each later version of the owner's plan that Legion took
// (PUT /api/v1/issues/{key}/plans/{id}, and PUT /api/v2/issues/{key}/plans/{id}): its run
// (Generation), its source, the owner's document and the version of it the plan was read from
// (both null for the source default, the default steps of an issue whose owner gave none, or
// whose experiment's group takes none from its owner), and its tasks.
type PlanRecord struct {
	ID         string     `json:"id"`
	Issue      string     `json:"issue"`
	Generation int64      `json:"generation"`
	Source     string     `json:"source" enum:"default,owner"`
	ArtifactID *string    `json:"artifact_id"`
	Version    *int       `json:"version"`
	Tasks      []PlanTask `json:"tasks"`
}

// PlanRating is the rating of one retro of a finished issue: the rating, 1 to 5, the agent that did
// the retro gave the plan, its reason, the retro's step record and the moment it ended, null where
// its end never reached Dispatch.
type PlanRating struct {
	Rating  int        `json:"rating"`
	Reason  string     `json:"reason"`
	StepID  string     `json:"step_id"`
	EndedAt *time.Time `json:"ended_at"`
}

// FinishedIssue is one issue of a project that is done and closed, as GET
// /api/v1/projects/{key}/plans and GET /api/v2/projects/{key}/plans list it: its plan (that of its
// newest run, null for an issue whose work started before Legion wrote plans or that Legion never
// ran), the rating of each of its retros in the order they ran, the earliest start and the latest
// end of its step records and the whole seconds between them (each null where no record holds one,
// and the seconds null too where that end is before that start), its count of step records of kind
// step that failed, the experiment a draw put it in and the variant it drew there, as the step
// records of its newest run name them (each null where they name none), and its count of fixes,
// the step records that name a fix_check. SetModelSteps counts its step records that name an agent
// against their set model.
type FinishedIssue struct {
	Issue           string        `json:"issue"`
	Title           string        `json:"title"`
	ClosedAt        time.Time     `json:"closed_at"`
	Plan            *PlanRecord   `json:"plan"`
	Ratings         []PlanRating  `json:"ratings"`
	StartedAt       *time.Time    `json:"started_at"`
	EndedAt         *time.Time    `json:"ended_at"`
	DurationSeconds *int64        `json:"duration_seconds"`
	FailedSteps     int           `json:"failed_steps"`
	Experiment      *string       `json:"experiment"`
	Variant         *string       `json:"variant"`
	SetModelSteps   SetModelSteps `json:"set_model_steps"`
	Fixes           int           `json:"fixes"`
}

// SetModelSteps counts the step records of one finished issue that name an agent, each record in
// one count. On counts a record that names its set model, knows its answers and names no other
// model, [] included. Off counts a record that names its set model, knows its answers and names
// another model. Unknown counts every other record.
type SetModelSteps struct {
	On      int `json:"on"`
	Off     int `json:"off"`
	Unknown int `json:"unknown"`
}

// ProjectPlans is GET /api/v1/projects/{key}/plans: each finished issue of the project the query
// keeps, newest close first. Total and FinishedTotal are answered with ?limit= alone: Total counts
// every issue the window and ?planned_or_rated= keep, those the limit leaves out among them, and
// FinishedTotal every finished issue of the window; a read without ?limit= carries neither.
type ProjectPlans struct {
	Project       string          `json:"project"`
	Issues        []FinishedIssue `json:"issues"`
	Total         *int            `json:"total,omitempty"`
	FinishedTotal *int            `json:"finished_total,omitempty"`
}

// ReferencedBy identifies a post or artifact that mentions an artifact.
type ReferencedBy struct {
	Kind     string  `json:"kind"`
	ID       string  `json:"id"`
	IssueKey *string `json:"issue_key"`
	Project  string  `json:"project"`
	Excerpt  string  `json:"excerpt"`
	RefKey   string  `json:"ref_key,omitempty"`
}

// ReferenceVia identifies the item or artifact through which a reference was reached.
type ReferenceVia struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// ReferenceMember is one member of an issue's references read, always at depth 1: Artifact is a
// document its own content links to, through Via, and Kind and Address are the member's own kind
// and dispatch:// address - `artifact` and that document's address, or `lens` and the lens's
// address where the link names the address of a document that moved to a lens, as the pre-mortem
// conversion moves the address of the document it retires to the lens it writes in its place.
// Artifact is then that retired document, whose versions stay readable. It stays for the clients
// that read members, beside Links. A server of the release before answers neither Kind nor
// Address during a roll, so the OpenAPI document marks them optional (`omitempty`, which drops
// neither from a member of this build, every member holding both) and a reader takes a member that
// carries neither as the document Artifact names.
type ReferenceMember struct {
	Artifact Artifact     `json:"artifact"`
	Kind     string       `json:"kind,omitempty" enum:"artifact,lens"`
	Address  string       `json:"address,omitempty"`
	Depth    int          `json:"depth"`
	Via      ReferenceVia `json:"via"`
}

// IssueReferences is an issue's references read, one hop in each direction: Links and LinkedFrom,
// with Members, the documents of Links, and Truncated, always false, kept for the clients that
// read them.
type IssueReferences struct {
	Members   []ReferenceMember `json:"members"`
	Truncated bool              `json:"truncated"`
	// Links is every node the issue's own content links to, one hop out. This build writes []
	// when there is none, never null.
	Links []ReferenceLink `json:"links"`
	// LinkedFrom is every node that links to the issue or to its own content, one hop in. This
	// build writes [] when there is none, never null.
	LinkedFrom []ReferenceLink `json:"linked_from"`
}

// ReferenceLink is one node at the other end of a link of an issue's references read: the node as
// the graph read names it; its name, the words the graph read shows for it (a document's name, an
// issue's title, the head of an item's text); the distinct kinds of its links, in order; and its
// via, the lowest of the issue's nodes at the near end of those links.
type ReferenceLink struct {
	Node  GraphNode    `json:"node"`
	Name  string       `json:"name"`
	Kinds []string     `json:"kinds"`
	Via   ReferenceVia `json:"via"`
}

// OutgoingReference is a target edge from an artifact.
type OutgoingReference struct {
	Kind     string    `json:"kind"`
	ToID     string    `json:"to_id"`
	Artifact *Artifact `json:"artifact,omitempty"`
}

// ArtifactReferences describes an artifact's outgoing and incoming reference edges.
type ArtifactReferences struct {
	Outgoing     []OutgoingReference `json:"outgoing"`
	ReferencedBy []ReferencedBy      `json:"referenced_by"`
}

// GraphNode is one end of a reference-graph edge. IssueKey and Project locate it; an artifact an
// agent's conversation owns has neither and is located by Ref alone
// (`dispatch://agent/<session id>/artifact/<slug>`). Ref is its dispatch:// address and is empty
// for a person, a role, a session and a page, none of which has one (graphstore.KindPerson and
// the kinds beside it, which that doc names the id of). The edges into and out of a node are the
// reads `?to=` and `?from=` of its Ref.
//
// Kind is one of the node kinds a read of the graph answers - the kinds the read registry holds a
// loader for (refs.ResolvableKinds) - and the OpenAPI document closes it over them: a kind a later
// build resolves is a member that build adds, and api's TestTheGraphNodeKindEnumIsTheRegistrysKinds
// holds the tag to the registry. A kind the registry holds a predicate for and no loader, a
// supertag or an attribute of the block schema, is the kind of no node an answer carries, so the
// enum leaves it out. A reader that meets a kind it does not know skips that node rather than
// failing on it.
//
// Every node carries eight facts, whatever its kind: MadeBy and MadeAt, who made it and when;
// ChangedBy and ChangedAt, who last changed its own text or fields and when (its maker while
// nothing has changed it since); Parent, the node it belongs to; ParentVersion, the version of
// the parent it belongs to; and State and Visibility, the node state and the visibility the node
// and tuple store holds for it (graphstore.NodeStates; graphstore.VisibilityProject or
// VisibilityAuthor), which are live and project for a node the store holds no row of. A node
// reserved for its author reaches that author alone, so only its author reads Visibility author.
// Every answer of this build carries both, but a server of the release before answers the same
// reads without them during a roll, so the OpenAPI document marks them optional (`omitempty`,
// which drops neither from a node of this build, every node holding both) and a reader takes a
// node that carries neither as live and project.
// A fact Dispatch never recorded is empty: MadeBy and ChangedBy are then `[]`, never null, and
// MadeAt, ChangedAt, Parent and ParentVersion null; State and Visibility always hold a value.
//
// A block node (kind `block`, id `<document ref_key>#<block id>`) also carries BlockID, its
// document's reference as Document, and ChangedVersion, the document version in which its text
// last changed (ChangedAt is that version's time). A finding of a lens (kind `lens_block`, id
// `lens/<uuid>#<block id>`) carries BlockID and no Document, and its parent is its lens. A run of
// the command bar (kind `interaction`, id the run's uuid) stands under no issue, so it carries no
// IssueKey and no Parent, and reaches the credential that asked it alone; the read of its own
// address carries Frames, every frame of its stream in sequence, which no other read and no other
// kind carries, so the member is absent from every other node and from a run at an edge's far
// end. Text and Pin are set only on the node a reference read names: Text is a block's
// whole current text, or a run's whole words, which an edge at the run shows only the head of as
// its excerpt, and Pin answers a reference pinned to a version.
//
// DeletedAt and DeletedBy mark a comment or a message its author deleted, as the reads of the
// post itself carry them (Comment, Message): the body is cleared, so the node carries no text and
// the edge naming it no excerpt at all, and the mark is what tells a reader why. Nil on a post
// that stands and on every node of another kind, none of which a delete marks. EditedAt is the
// time the author of a comment or a message last edited it, nil on a post never edited and on
// every node of another kind. A block of a comment or a message carries its post's EditedAt and
// mark too, so a block quoted from a corrected post says so.
type GraphNode struct {
	Kind           string      `json:"kind" enum:"artifact,ask,ask_block,block,comment,comment_block,component,constraint,interaction,issue,lens,lens_block,lens_kind,message,message_block,page,person,risk,role,session"`
	ID             string      `json:"id"`
	BlockID        string      `json:"block_id,omitempty"`
	IssueKey       *string     `json:"issue_key,omitempty"`
	Project        string      `json:"project,omitempty"`
	Ref            string      `json:"ref,omitempty"`
	Document       string      `json:"document,omitempty"`
	ChangedVersion int         `json:"changed_version,omitempty"`
	MadeBy         []Actor     `json:"made_by"`
	MadeAt         *time.Time  `json:"made_at"`
	ChangedBy      []Actor     `json:"changed_by"`
	ChangedAt      *time.Time  `json:"changed_at"`
	EditedAt       *time.Time  `json:"edited_at,omitempty"`
	DeletedAt      *time.Time  `json:"deleted_at,omitempty"`
	DeletedBy      *Actor      `json:"deleted_by,omitempty"`
	Parent         *NodeParent `json:"parent"`
	ParentVersion  *int        `json:"parent_version"`
	State          string      `json:"state,omitempty" enum:"live,gone,proposed,settled,overtaken"`
	Visibility     string      `json:"visibility,omitempty" enum:"project,author"`
	Text           string      `json:"text,omitempty"`
	Pin            *BlockPin   `json:"pin,omitempty"`
	// Frames is an interaction's frames, each one `frame` value of its node, in sequence, on the
	// read of the run's own address (refs.Node), and absent for a run that holds none, for a run
	// at an edge's far end and for every other kind. A run whose answer is withdrawn - a comment
	// or an issue message it gave its model has since been deleted - answers the one frame its
	// stream then writes, the withdrawal at the sequence of its ending, and none of its own (api's
	// goingWithdrawal). A server of the release before never sends it, and `omitempty` keeps every
	// other node's answer byte for byte as it was.
	Frames []GraphFrame `json:"frames,omitempty"`
}

// GraphFrame is one frame of a run's stream as the run's interaction node holds it, one `frame`
// value tuple (graphstore.FrameTuple): its sequence in the run, its name (contracts.GoingEvent*)
// and its payload, the data the stream writes under that name.
type GraphFrame struct {
	Sequence int            `json:"sequence"`
	Name     string         `json:"name"`
	Data     map[string]any `json:"data"`
}

// NodeParent names the node a graph node belongs to: its kind and its node id (an artifact's
// uuid, an issue's key, a component's `<project>/<id>`), and Ref, its dispatch:// address,
// absent for a parent that has none (a session, a direct message, a document no project owns).
type NodeParent struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
	Ref  string `json:"ref,omitempty"`
}

// BlockPin is a block reference pinned to a version of its document (`#b-<id>@v<N>`): the
// pinned reference, the block's whole text at that version, and how the block stands now. State
// is "unchanged" when its current text equals Text, "changed" when it differs, and "removed"
// when no current version holds the block; RemovedVersion is then the version that deleted it.
type BlockPin struct {
	Version        int    `json:"version"`
	Ref            string `json:"ref"`
	Text           string `json:"text"`
	State          string `json:"state"`
	RemovedVersion int    `json:"removed_version,omitempty"`
}

// GraphExcerpt is the text shown for an edge: the block containing a document mention (with its
// block id), or the head of the other node's own text.
type GraphExcerpt struct {
	BlockID string `json:"block_id,omitempty"`
	Text    string `json:"text"`
}

// GraphEdgeKinds is every structural edge kind graph_edges emits: the kinds its arms over the
// projections write, and the six the node and tuple store states with no projection row behind
// them (graphstore.TupleChangedByRun and the four beside it, and graphstore.TupleAuthoredBy of an
// interaction, a lens, a finding, a risk and a constraint), which the view answers from the tuples
// alone. A typed block's `block[]` attribute makes edges of a kind named by the attribute
// (pmdoc.LinkKinds), which is never one of these: a schema name equal to one would merge silently
// with it in every reader.
var GraphEdgeKinds = []string{"mentions", "child_of", "blocked_by", "attached_to", "anchored_to", "owned_by", "replies_to", "answers", "followed_by", "part_of", "depends_on", "affects",
	"changed_by_run", "has_kind", "triggered_by", "constrained_by", "prevented_by", "authored_by"}

// GraphEdge is one typed, timestamped edge of graph_edges seen from the queried node: Node is
// the other end, Direction is "in" for edges pointing at the queried node and "out" for edges
// it writes. SourceSeq is the events.id that introduced a mention; nil for structural edges.
// Block, on a document's read, names the document's block at the queried end: the block an
// inbound edge points at, or the block that holds an outbound link.
type GraphEdge struct {
	Kind      string        `json:"kind"`
	Direction string        `json:"direction"`
	Node      GraphNode     `json:"node"`
	Block     *GraphNode    `json:"block,omitempty"`
	Excerpt   *GraphExcerpt `json:"excerpt,omitempty"`
	CreatedAt time.Time     `json:"created_at"`
	SourceSeq *int64        `json:"source_seq"`
}

// GraphReferences is the read of one node's edges, newest first. UnknownKinds lists the edge kinds
// the read named that this build does not emit (a newer build's, during a release); it has no
// edges of them.
type GraphReferences struct {
	Node         GraphNode   `json:"node"`
	Edges        []GraphEdge `json:"edges"`
	UnknownKinds []string    `json:"unknown_kinds,omitempty"`
}

// ReferenceTarget is what one reference of a batched reference read points at: Ref, the
// reference as the request named it, Kind, the kind of node it names (a GraphNode kind), Name,
// the words a reader is shown for the target in place of its text (refs.TargetNames), and Gone,
// whether nothing answers to that reference now. A gone target carries no name: its node was
// deleted, so there is nothing left to name it by. Status is the issue's status as its
// issues.status column stores it ("in_progress", "done"), read beside its name
// (refs.TargetNames): only a member whose Kind is issue and which is not gone carries one, and
// the key is left out of every other member. Ambiguous says why a member is gone when its
// reference writes a short id that two or more items carry: the read answers that member gone
// and answers every other member, where GET /api/v1/references refuses such an id with a 409.
// TextTree is a block's whole text as the tree a reader is shown, every link and dispatch://
// reference kept and nothing cut, where Name stops at the block's stored excerpt: a typed
// block's is of its own content, what stands between its opening line and its closing one, read
// by the block's kind. A document's block has the closing fence's indentation taken out of each
// line, which a block in a list item or a footnote definition carries; a block of a comment, a
// message or an ask, stored from the start of its line, has its opening line's indentation, up
// to three spaces, taken off before the directive is read and up to as many columns taken off
// each later line, as its own text's parse reads them, the indentation left on a line, and the
// spaces or tabs after a list marker or `>`, written as spaces with each tab counted to the next
// multiple of four from its own column. With its opening line at column 0, such a block keeps
// every line as written; an opening line four spaces or a tab in opens no typed block, so that
// text answers the tree of its whole stored text. A document's block that stands in a list item,
// a quote or a footnote definition, a list or a quote among them, has its containers' prefix taken
// off each line after the first, outermost first, the containers read from the block index, so a
// typed block in a quote answers the tree of its content, as one at the top level does, and a list
// in a list item the tree of its own items. A document's block whose bytes stand at two or more
// starts that container syntax allows in its outermost container's text, where two of those starts
// write different prefixes, as where a code block before it in the same quote holds the same bytes
// after a quote marker of its own, takes its prefix from its own range in its document's parse, or
// from the first such start where that parse gives it no range or where the request has already
// read the 16 documents it reads at most for such blocks and for footnote definitions. A
// document's block whose placement in its outermost container's text passes the request's budget
// of placement work takes its prefix from its own range in its document's parse too, within those
// 16 documents, and past them, or where that parse gives it no range, reads as a block whose
// containers the block index does not record. Where the block index records no container of a
// document's block, a typed block has the prefix its closing fence carries taken off each line
// after the first, as the coverage and the results reads take it, and any other block answers the
// tree of its stored text as it stands. A block of a comment, a message or an ask whose closing
// fence stands four spaces or a tab in answers the tree of its whole stored text, its opening line
// included, since that fence closes nothing in its text. Only a member whose Kind is block carries
// one, and only for a caller that sent `Dispatch-Trees: 1`.
type ReferenceTarget struct {
	Ref    string `json:"ref"`
	Kind   string `json:"kind"`
	Name   string `json:"name"`
	Gone   bool   `json:"gone"`
	Status string `json:"status,omitempty" description:"the issue's status, for a member naming an issue that is not gone"`
	// Ambiguous is true for a reference whose short id two or more items carry in the scope
	// that the reference names. Such a member is gone, with the name "", and every other
	// member of the read is answered. The key is left out otherwise.
	Ambiguous bool `json:"ambiguous,omitempty"`
	// EditedAt is the time the author of a comment or a message last edited it, on a member
	// naming the post or a block of it, as the post's graph node carries it; absent on a post
	// never edited and on a member of any other kind.
	EditedAt *time.Time `json:"edited_at,omitempty"`
	// DeletedAt and DeletedBy mark a comment or a message its author deleted, as every read of
	// the post carries them (Comment, Message). A member naming the post is not gone, since the
	// post keeps its place, and its name is "", the body the delete cleared; a member naming a
	// block of it is gone, with no name and no tree, since the delete removed every block, and
	// the mark says why. Both are absent on a post that stands and on every other kind.
	DeletedAt *time.Time `json:"deleted_at,omitempty"`
	DeletedBy *Actor     `json:"deleted_by,omitempty"`
	// Author is the actor that made the target, on a member naming a comment, a message or an
	// ask, a block of a comment or a message, or a part of an ask, as the target's graph node
	// carries its first maker (GraphNode.MadeBy): a comment's or a message's author, and so a
	// block of one's, an ask's asker, and for a part of an ask the one that made that part, the
	// asker for the question and an option and the answerer for the answer. A deleted post's
	// member carries it, since the post keeps its place. Absent on a member of any other kind,
	// on a gone member, a block of a deleted post among them, and where no maker is recorded.
	Author *Actor `json:"author,omitempty"`
	// AskPart is the type of a part of an ask, on a member naming that part: question, option
	// or answer (refs.AskParts). Absent on a gone member and on every other kind, a block of a
	// comment or a message included.
	AskPart string `json:"ask_part,omitempty" enum:"question,option,answer"`
	// DocumentName is the name of the project document an ask or a comment is written on, as
	// every read of that document names it (Artifact.Name), on a member naming the ask or the
	// comment, a part of the ask or a block of the comment: the owner such a reference names
	// in place of an issue. Absent on a member naming an item of an issue, an item of that
	// issue's documents included, on a gone member and on every other kind.
	DocumentName string      `json:"document_name,omitempty"`
	TextTree     DisplayTree `json:"text_tree,omitempty"`
}

// ReferenceTargets is GET /api/v1/reference-targets: one member per ?ref= the request named, in
// the request's order, a reference named twice answered twice.
type ReferenceTargets struct {
	Targets []ReferenceTarget `json:"targets"`
}

// BlockLink is one link from a block of one document to a block of a document: its edge kind,
// both block nodes, and when and in which version of its document the source block first held
// it.
type BlockLink struct {
	Kind           string    `json:"kind"`
	From           GraphNode `json:"from"`
	To             GraphNode `json:"to"`
	CreatedAt      time.Time `json:"created_at"`
	CreatedVersion int       `json:"created_version"`
}

// BlockLinks is GET /api/v1/block-links: the two documents and the links from blocks of From to
// blocks of To, newest first.
type BlockLinks struct {
	From  GraphNode   `json:"from"`
	To    GraphNode   `json:"to"`
	Links []BlockLink `json:"links"`
}

// DecisionKeep is one person's agreement with a decision: the decision's heading block, the sum
// of its whole text when they pressed Keep, the version it then stood at, and who did when. The
// sum, not the version, is what tells a kept decision from one waiting for review again: a
// decision's ChangedVersion is the greatest of the blocks it holds now, so it does not move when
// a block is removed from the decision or moved into or out of it, where the text changes and
// every remaining block keeps its version.
type DecisionKeep struct {
	ArtifactID     string    `json:"artifact_id"`
	BlockID        string    `json:"block_id"`
	ChangedVersion int       `json:"changed_version"`
	KeptBy         string    `json:"kept_by"`
	KeptAt         time.Time `json:"kept_at"`
	// TextSHA256 is the sum the view compares; a reader is served the decision's Text and
	// WaitingReview, so it is no part of the wire shape.
	TextSHA256 string `json:"-"`
}

// DecisionLink is one link from a decision to a spec node it shaped: its `shaped` tuple
// (internal/dispatch/decisionread). FromBlock is the decision's own block, To the node it names,
// CreatedVersion and CreatedAt when the tuple was written, Event the event that wrote it, and
// TextChangedEvent and TextChangedAt the event and the time that wrote the version the node's text
// last changed in; the three are absent where the store holds none. Stale is the release
// before's rule, which every reader of a link's `stale` reads: the decision's own words changed
// after the tuple was written, and the node's text has not changed since the decision's did.
// ChangedSinceTie is the other fact (R5): the node's text changed after the tuple was written. It
// is Decision's, and the Decisions read's `entries` answer it as each entry's `shaped`, so it
// stays when the old `decisions` member goes.
type DecisionLink struct {
	FromBlock        string     `json:"from_block"`
	To               GraphNode  `json:"to"`
	CreatedVersion   int        `json:"created_version"`
	CreatedAt        time.Time  `json:"created_at"`
	Stale            bool       `json:"stale"`
	ChangedSinceTie  bool       `json:"changed_since_tie"`
	Event            *int64     `json:"event,omitempty"`
	TextChangedEvent *int64     `json:"text_changed_event,omitempty"`
	TextChangedAt    *time.Time `json:"text_changed_at,omitempty"`
}

// Decision is one decision node of an issue as decisionread.Decisions answers it, the one reader
// of a decision (plan H1): a `decision` block, Kind "agent" whoever decided it, or a person's
// answered ask, Kind "person"; Kind is the node's shape, and a block's decided_by names who
// decided it. Heading is the ask's question or the decision's first paragraph; Unsure is true
// where its uncertainty is `high`; Replaced, Kept and WaitingReview are read from the node.
// ChangedVersion and ChangedAt are the version that last changed its own words. TextSHA256 is the
// sum of Text, which a Keep carries back to say which text it agreed with. The Decisions read's
// `entries` and the Keep take their members from it, so it stays when the read's old `decisions`
// member, which answers it whole for one release, goes. Heading, TextTree and Unsure are that
// member's alone, and go with it.
type Decision struct {
	BlockID string `json:"block_id"`
	// kept for one release: compat-objects
	Heading string `json:"heading"`
	Ref     string `json:"ref"`
	Text    string `json:"text"`
	// TextTree is the ProseMirror tree Text is shown as, present only for a caller that sent
	// `Dispatch-Trees: 1`. A view that lays the decision out paragraph by paragraph takes those
	// paragraphs from this tree's own top-level blocks, so no reader splits the markdown again.
	// kept for one release: compat-objects
	TextTree   DisplayTree `json:"text_tree,omitempty"`
	TextSHA256 string      `json:"text_sha256"`
	Kind       string      `json:"kind"`
	// kept for one release: compat-objects
	Unsure         bool           `json:"unsure"`
	Replaced       bool           `json:"replaced"`
	Asks           []string       `json:"asks"`
	Links          []DecisionLink `json:"links"`
	ChangedVersion int            `json:"changed_version"`
	ChangedAt      *time.Time     `json:"changed_at"`
	Kept           *DecisionKeep  `json:"kept"`
	WaitingReview  bool           `json:"waiting_review"`
	// NodeKind and NodeID name the node a decision node's read answered this for
	// (decisionread.Decisions): an ask's own node, or a decision's block node. No wire shape
	// carries them; a caller that asked for several decisions finds each one by them.
	NodeKind string `json:"-"`
	NodeID   string `json:"-"`
}

// DocumentRead is one person's last read version of a document: null when they have read none.
type DocumentRead struct {
	ArtifactID string     `json:"artifact_id"`
	Version    *int       `json:"version"`
	ReadAt     *time.Time `json:"read_at"`
}

// Event is the immutable event-log record for a Dispatch mutation.
type Event struct {
	ID         int64     `json:"id"`
	IssueKey   *string   `json:"issue_key"`
	ArtifactID *string   `json:"artifact_id"`
	ProjectKey *string   `json:"-"`
	Project    string    `json:"project"`
	Seq        int       `json:"seq"`
	Type       string    `json:"type"`
	Actor      Actor     `json:"actor"`
	Notify     bool      `json:"notify"`
	CreatedAt  time.Time `json:"created_at"`
	Payload    any       `json:"payload"`
	// Trees is the ProseMirror tree of every stored text the payload carries, keyed by that
	// text's path in the envelope ("payload.body", "payload.options.0.label"). It rides beside
	// the payload rather than in it so each payload keeps the type its readers know, and it is
	// filled only for a caller that sent `Dispatch-Trees: 1` and on every /ws/live event frame,
	// where a browser can set no header.
	Trees map[string]json.RawMessage `json:"trees,omitempty"`
}

// EditPrecondition asks Dispatch to apply document operations only against the
// document or blocks the caller read.
type EditPrecondition struct {
	Document string                  `json:"document,omitempty"`
	Blocks   []EditBlockPrecondition `json:"blocks,omitempty"`
}

// EditBlockPrecondition identifies one stable block and its canonical-content token.
type EditBlockPrecondition struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

// EditPreconditionMismatch names a stale document or block and its current token.
// Current is nil when the expected block no longer exists.
type EditPreconditionMismatch struct {
	Scope    string  `json:"scope"`
	BlockID  string  `json:"block_id,omitempty"`
	Expected string  `json:"expected"`
	Current  *string `json:"current"`
}

// EditOp is one agent document editing operation.
type EditOp struct {
	// Op is required: an operation naming no op is refused (400 INVALID_OP, the default arm of
	// the switch docs.applyOperation ends on), as every request body's field the OpenAPI
	// emitter requires is (api/openapi.go).
	Op         string          `json:"op" required:"true"`
	Find       string          `json:"find,omitempty"`
	With       string          `json:"with,omitempty"`
	Occurrence *int            `json:"occurrence,omitempty"`
	Markdown   string          `json:"markdown,omitempty"`
	After      string          `json:"after,omitempty"`
	Before     string          `json:"before,omitempty"`
	Block      string          `json:"block,omitempty"`
	Index      json.RawMessage `json:"index,omitempty"`
	Type       string          `json:"type,omitempty"`
	Attributes map[string]any  `json:"attributes,omitempty"`
	// Into is an insert's third anchor, `block:<id>`: the markdown goes inside that block, after
	// its last child, read as that block's content (docs.insertInto), where After and Before put
	// it beside one. An insert names exactly one of the three.
	Into string `json:"into,omitempty"`
}

// Route is a validated issue delivery route.
type Route struct {
	Kind string
	ID   string
}

// IssueStatusTriage is the status every issue is created in: nobody has decided yet whether the
// work is wanted. It is named because a write's advice reads it (api.computeWriteAdvice resolves
// who owns the status only there), and one spelling is better than two.
const IssueStatusTriage = "triage"

// IssueStatuses is the canonical Legion issue lifecycle.
var IssueStatuses = []string{
	IssueStatusTriage,
	"icebox",
	"backlog",
	"todo",
	"in_progress",
	"testing",
	"needs_review",
	"retro",
	"done",
}

// IssueStatusesInFlight is the four statuses work is running in, and IssueStatusesParked the two
// an issue stands parked in. They are groupings of IssueStatuses, named here because the reading
// of the priorities is written against both of them in two places — the route's two fault lists
// (api/priority_queries.go) and the seeded corpus's own report of those faults
// (cmd/dispatch-seed) — and one list each is better than a copy per reader. The counts a
// priority answers are per status and never per grouping, so nothing but a fault is fixed by
// them (model.PriorityWork).
var (
	IssueStatusesInFlight = []string{"in_progress", "testing", "needs_review", "retro"}
	IssueStatusesParked   = []string{"icebox", "backlog"}
)

// IssueStatusesOutOfWorkflow is every status of that lifecycle a Legion deployment runs nothing
// in: an issue holding one is parked, closed, or not yet decided on, and the deployment's
// workflow neither starts a phase for it nor refuses a READY on its behalf. Only `todo`, which
// admits, and the four the workflow itself writes are left out.
//
// The daemon holds its own copy of this rule (packages/daemon/internal/record/project.go,
// OutOfWorkflow): the two are separate values in separate Go modules that have to be changed
// together, not one shared list, as the `legion` label already is (api/issue_parent.go). It is
// named here because an issue's status write reads it, to say which statuses the owning
// architect may write (api.statusChangeOptions.architectWrites).
var IssueStatusesOutOfWorkflow = []string{IssueStatusTriage, "icebox", "backlog", "done"}

var issueStatusSet = func() map[string]struct{} {
	statuses := make(map[string]struct{}, len(IssueStatuses))
	for _, status := range IssueStatuses {
		statuses[status] = struct{}{}
	}
	return statuses
}()

// IsIssueStatus reports whether status belongs to the Legion lifecycle.
func IsIssueStatus(status string) bool {
	_, ok := issueStatusSet[status]
	return ok
}

var (
	roleRoutePattern    = regexp.MustCompile(`^role:([a-z0-9-]+)$`)
	sessionRoutePattern = regexp.MustCompile(`^session:([A-Za-z0-9_-]+)$`)
)

// ParseRoute validates and decomposes one supported issue delivery route.
func ParseRoute(s string) (Route, error) {
	if match := roleRoutePattern.FindStringSubmatch(s); match != nil {
		return Route{Kind: "role", ID: match[1]}, nil
	}
	if match := sessionRoutePattern.FindStringSubmatch(s); match != nil {
		return Route{Kind: "session", ID: match[1]}, nil
	}
	return Route{}, fmt.Errorf("invalid route %q", s)
}
