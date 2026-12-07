package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/ciphertoken"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/text"
	"github.com/sjawhar/envoy/internal/legionclaim"
)

// An issue's role holders are the sessions that hold each of its Legion roles, held by session with
// the claim each holds its role by (issue_role_session_holders, migration
// 20261203183106_issue_role_holders_by_session), and a fold of one session per role beside them
// (issue_role_holders), which the v1-shaped routes answer. Two sessions can hold one role. The
// Legion daemon is the one party that gives a session a role. It publishes the set of each issue
// here: when a claim readies, when a claim ends and at each boot. A claim whose idle pod the daemon
// released, or that a project pause's stop suspended, keeps its session and its role, so its
// session stays in the set until the claim ends (packages/daemon's supervise.HoldsRole). The
// results route reads the set in the write transaction of a result (resultRoleOf), so the stored
// role of a result is the role that its session holds on the recording issue, and no role for a
// session that holds none or, on a project that records proven sessions, for a credential that
// does not prove the session.
//
// With DISPATCH_LEGION_STATUS_SCOPE on, only a Legion daemon's own broker token can publish. It
// must hold model.ScopeLegionStatus. It must prove session legion-daemon:<project> of the issue's
// project, or prove session legion-daemon:<P> of another project's daemon and name that project
// P (isIssueDaemon). The route refuses any other credential with 403 ROLE_HOLDER_FORBIDDEN before
// it opens a transaction. With the setting off, the actor must still name the daemon's session, on
// the daemon's own broker token, which holds legion-status and proves that session, or on a bearer
// that proves no session of its own and acts for no person, such as the shared token, which names
// that session in the body (bearerSessionActor); or the session of another project's daemon that
// the request's broker token proves while it holds legion-status (isIssueDaemon). A credential that
// acts for a person, a personal token among them, is refused 403 ROLE_HOLDER_FORBIDDEN whatever
// session it names. The project's proven_sessions setting refuses the unproven actor with 403
// ROLE_HOLDER_NOT_PROVEN.
//
// Each accepted publication marks the issue's project in project_role_holder_marks, even if it
// lists no holders. The document-writer guard reads that mark. Each stored pair also records
// whether a daemon's own token published it (issue_role_holders.daemon_proven): the issue's own
// daemon's, or another project's daemon's. A publication
// sets that mark even on a pair it keeps. The status guard trusts only marked architect pairs.
//
// A claim ends when the daemon retires it, fails it or suspends it by any source but the idle
// release. The session of an ended claim leaves the set only when the daemon's next publication
// lands, and until then its row stays. The process of a failed or a suspended claim can still run
// during that window: the daemon lets go of a process whose stop the runtime refused. Such a
// process keeps the pane's bearer, and its session keeps its role, until the publication lands.
// A released claim has not ended: its session holds its role through the release, so a process of
// it whose stop the runtime refused writes as that session in its role, as the resumed agent
// will. The daemon queues the publication in the transaction of each claim write that changes the
// session holding a role, so an end whose claim write failed with an error that the daemon owes
// is published when the daemon makes that write again at the claim's next decision. An end whose
// claim write the store refused is not made, whatever the end is: a suspension, a stop, a failure,
// or a stop's retirement of its round's ask. The daemon reads the claim again from its store and
// builds its memory of the claim again over that row, so its memory and its store both hold the
// claim live, the set follows them, and the session stays listed (packages/daemon's
// supervise.SortClaimWriteFailure and settleRefusal).
//
// Each write replaces the issue's whole set under the issue's owner lock (store.LockOwner), which
// a second write of the same issue waits for, so the stored set is always one whole set, and each
// write answers the set that it stored. Two writes of one issue at once store the set of the one
// that finishes last. The daemon sends one write of an issue at a time: its outbox holds one
// role_holders_publish row per issue, and a lane runs its issue's rows one at a time
// (packages/daemon's internal/daemon/outbox_lanes.go, the lanes' comment).
//
// Each write that changes the fold appends one issue event, issue.role_holders_changed
// (issueRoleHoldersChange), in the transaction that stores the set: the fold before the write and
// the fold it stored, each in the order the v1 routes answer, as the daemon's session and at the
// time of the write, which is the event's own time. So the issue's event log says which session
// held each role at a past time, which the fold alone cannot: a reader that judges a comment by the
// role its author held when it wrote it, such as a review gate that counts an approval of a
// parent's architect, reads the newest such event at or before that comment. The log starts at the
// release that writes the event: a change made before it has no event. A write that leaves the fold
// as it stands, as the daemon's publication at each boot does, appends nothing, so a republication
// that does not change the fold moves no issue's sequence or activity feed. The event is quiet (events.Quiet), since it is the
// daemon's own record of what it did: it wakes nobody, and the daemon's intake reads no fact from
// it (packages/daemon's intake.decodeDispatchEvent passes over a type it does not act on). It
// moves the issue's sequence, as every issue event does, so a fenced daemon write that read the
// issue before it is refused ISSUE_CHANGED and read again (packages/daemon's
// dispatch.HTTPClient.SetStatusAt). The write takes a closed issue, because the tester's production
// check runs after the close.

// issueRoleHoldersChange is the payload of issue.role_holders_changed: the issue, the fold this
// write stored and the fold it replaced, each pair with the time Dispatch first stored it.
type issueRoleHoldersChange struct {
	Key             string                  `json:"key"`
	Holders         []issueRoleHolderRecord `json:"holders"`
	PreviousHolders []issueRoleHolderRecord `json:"previous_holders"`
}

// sameRoleHolders reports whether two stored sets, each in workflow order, name the same pairs.
// A pair that did not change keeps its recorded time, so the pairs alone decide.
func sameRoleHolders(a, b []issueRoleHolderRecord) bool {
	return slices.EqualFunc(a, b, func(x, y issueRoleHolderRecord) bool {
		return x.Role == y.Role && x.Session == y.Session
	})
}

// issueRoleHolder is one pair of a /api/v1 publication: a role of the issue and the session that
// holds it. The v1 shape names no claim and no works_step; those live on the /api/v2 set alone
// (issueRoleHolderSetEntry).
type issueRoleHolder struct {
	Role    string `json:"role" required:"true" pattern:"^[a-z][a-z0-9-]{0,31}$"`
	Session string `json:"session" required:"true"`
}

// issueRoleHolderRecord is one stored pair the /api/v1 and role-holder-set routes answer, with the
// time Dispatch first stored it. A publication that names the same pair again keeps that time. It
// names no claim and no works_step, so a deployed consumer that validates the answer with
// z.strictObject takes it; those live on the /api/v2 set alone (issueRoleHolderSetRecord).
type issueRoleHolderRecord struct {
	Role       string    `json:"role" pattern:"^[a-z][a-z0-9-]{0,31}$"`
	Session    string    `json:"session"`
	RecordedAt time.Time `json:"recorded_at"`
}

// issueRoleHolders is the stored set the /api/v1 and role-holder-set routes answer: the issue and its holders, one
// session per role, Legion's six in the order of legionclaim.Roles, the order of the default steps,
// then every role the deployment defines by name. An issue where no session holds a role answers [].
type issueRoleHolders struct {
	Issue   string                  `json:"issue"`
	Holders []issueRoleHolderRecord `json:"holders"`
}

// issueRoleHoldersInput is the body the /api/v1/issues/{key}/role-holders and the role-holder-set PUTs take. Holders is the
// issue's whole set, one entry per role. It is required, and a pointer, so a body that names no
// list is refused rather than read as the empty one: a malformed publication cannot clear the roles
// of an issue, while an explicit [] is the publication of an issue where no session holds a role.
type issueRoleHoldersInput struct {
	Holders *[]issueRoleHolder `json:"holders" required:"true"`
	Actor   *model.Actor       `json:"actor"`
}

// asSetInput maps a v1-shaped body — the /api/v1/issues/{key}/role-holders and role-holder-set
// PUTs' — to the by-session issueRoleHolderSetInput putIssueRoleHoldersFrom takes, each entry
// naming no claim and works_step false, the shape the release before stored it as.
func (in issueRoleHoldersInput) asSetInput() issueRoleHolderSetInput {
	if in.Holders == nil {
		return issueRoleHolderSetInput{Actor: in.Actor}
	}
	holders := make([]issueRoleHolderSetEntry, len(*in.Holders))
	for index, holder := range *in.Holders {
		holders[index] = issueRoleHolderSetEntry{Role: holder.Role, Session: holder.Session}
	}
	return issueRoleHolderSetInput{Holders: &holders, Actor: in.Actor}
}

// issueRoleHolderSetEntry is one pair of a /api/v2 publication: a role of the issue, the session
// that holds it, the claim it holds the role by and whether that claim works the role's step. Role
// and session are required; claim and works_step are optional and, left out, read as "" and false;
// works_step with no claim is refused 400 INVALID_ROLE_HOLDER (putIssueRoleHoldersFrom).
type issueRoleHolderSetEntry struct {
	Role      string `json:"role" required:"true" pattern:"^[a-z][a-z0-9-]{0,31}$"`
	Session   string `json:"session" required:"true"`
	Claim     string `json:"claim,omitempty"`
	WorksStep bool   `json:"works_step,omitempty"`
}

// issueRoleHolderSetRecord is one stored pair the /api/v2 set route answers: the pair by session,
// its claim and works_step, and the time Dispatch first stored it.
type issueRoleHolderSetRecord struct {
	Role       string    `json:"role" pattern:"^[a-z][a-z0-9-]{0,31}$"`
	Session    string    `json:"session"`
	Claim      string    `json:"claim"`
	WorksStep  bool      `json:"works_step"`
	RecordedAt time.Time `json:"recorded_at"`
}

// issueRoleHolderSet is the stored set PUT and GET /api/v2/issues/{key}/role-holder-session-set
// answer: each session that holds a role, two sessions of one role among them, ordered by role then
// session. An issue where no session holds a role answers [].
type issueRoleHolderSet struct {
	Issue   string                     `json:"issue"`
	Holders []issueRoleHolderSetRecord `json:"holders"`
}

// issueRoleHolderSetInput is the body PUT /api/v2/issues/{key}/role-holder-session-set takes: the
// issue's whole set by session. Holders is required and a pointer, as issueRoleHoldersInput's is.
type issueRoleHolderSetInput struct {
	Holders *[]issueRoleHolderSetEntry `json:"holders" required:"true"`
	Actor   *model.Actor               `json:"actor"`
}

// sorted is the body in role-then-session order, so putChangesNothing compares it with the stored
// set member by member.
func (in issueRoleHolderSetInput) sorted() issueRoleHolderSetInput {
	if in.Holders == nil {
		return in
	}
	holders := append([]issueRoleHolderSetEntry(nil), *in.Holders...)
	slices.SortFunc(holders, func(a, b issueRoleHolderSetEntry) int {
		return compareRoleHolderOrder(a.Role, a.Session, b.Role, b.Session)
	})
	return issueRoleHolderSetInput{Holders: &holders, Actor: in.Actor}
}

// asInput maps a stored by-session set into the body type its PUT answers it with, its holders in
// the order the set is read in and actor the body's.
func (set issueRoleHolderSet) asInput(actor *model.Actor) issueRoleHolderSetInput {
	holders := make([]issueRoleHolderSetEntry, len(set.Holders))
	for index, holder := range set.Holders {
		holders[index] = issueRoleHolderSetEntry{Role: holder.Role, Session: holder.Session, Claim: holder.Claim, WorksStep: holder.WorksStep}
	}
	return issueRoleHolderSetInput{Holders: &holders, Actor: actor}
}

// roleSession keys a stored pair by its role and the session that holds it, so recorded_at is kept
// by the pair: a session that moves to another role takes the time of the move.
type roleSession struct {
	role, session string
}

// legionProjectOf is the project of the issue key: the key up to its first -, the daemon's own rule
// (packages/daemon's dispatch.DaemonSession). No route moves an issue to another project, so it is
// the issue row's project_key too.
func legionProjectOf(key string) string {
	project, _, _ := strings.Cut(key, "-")
	return project
}

// legionDaemonSessionPrefix is the broker's spelling, so the session a daemon's token proves and
// the one putIssueRoleHolders compares are one string.
const legionDaemonSessionPrefix = ciphertoken.LegionDaemonSessionPrefix

// legionDaemonSessionOf is the session of the Legion daemon of the issue key's project:
// legion-daemon:<legionProjectOf(key)>, the daemon's own rule (packages/daemon's
// dispatch.DaemonSession). A daemon whose broker token proves its own session writes another
// project's issue as that session instead (isIssueDaemon).
func legionDaemonSessionOf(key string) string {
	return legionDaemonSessionPrefix + legionProjectOf(key)
}

// legionRoleTokenOf is the role token of role on the issue key, built from the key alone
// (legionclaim.RoleToken), its Legion project token being legionProjectOf(key) lower-cased. It is
// the token the Legion daemon names its claim of that role by, by the daemon's own rule: the
// daemon's `project` is a Dispatch project key (packages/daemon's config.CheckProjectKey), its
// token is that key lower-cased (claim.ProjectToken, which drops nothing from a key of that
// shape), and it publishes the role holders only of its own project's issues (claim.KeyOfProject,
// which its store's role-holder queue takes). So each pair stored for an issue names a claim of
// the daemon of the project the key names.
func legionRoleTokenOf(key, role string) string {
	return legionclaim.RoleToken(strings.ToLower(legionProjectOf(key)), key, role)
}

// isIssueDaemon reports whether actor writes the records of the issue key: its step records, their
// ratings and experiments, its plans and its role holders. The Legion daemon of the issue's project
// writes them as legionDaemonSessionOf(key), with one of two credentials: its own broker token,
// which proves that session and holds model.ScopeLegionStatus, the scope the broker grants to a
// daemon's own token alone; or a credential that acts for no person, which names that session in
// the body: the one the deployment configured, such as the shared token, which a daemon with no
// broker token writes with, and also a pod's service-account token, which names a service and no
// person. A credential that acts for a person writes no issue's records as its daemon, whatever
// session it names: a person's sign-in or IAP, whose actor is the person; a broker token that holds
// model.ScopePerson, even one that proves the daemon's session; and a personal token, whose actor
// names its owner (bearerSessionActor) whatever scopes its row holds. A broker token's owner is no
// such mark: the entry of a token scoped to one project names a person, the daemon's own entry
// among them, and the token holds no person scope (brokerTokenActor), so the scope tells a broker
// token that acts for its person. A broker token that proves a daemon's session and holds no
// legion-status, such as a Dispatch sign-in's token whose person did not approve person, is no
// daemon's either. A daemon that runs a claim on another project's issue writes that issue's
// records as itself, legion-daemon:<P>. Only a broker token proves that session, so the request's
// broker token must prove the actor's session, name the project P and hold legion-status. A
// credential that proves no session, such as the shared token, cannot write as another project's
// daemon by naming its session in the body.
func (s *server) isIssueDaemon(r *http.Request, actor model.Actor, key string) bool {
	if actor.Kind != "session" {
		return false
	}
	if actor.ID == legionDaemonSessionOf(key) {
		caller, _, err := s.optionalActor(r)
		switch {
		case err != nil || caller.Credential.Holds(model.ScopePerson):
			return false
		case credentialProvesSession(caller):
			return caller.ID == actor.ID && caller.Credential.Holds(model.ScopeLegionStatus)
		}
		return caller.Owner == nil
	}
	project, daemon := strings.CutPrefix(actor.ID, legionDaemonSessionPrefix)
	if !daemon {
		return false
	}
	session, proved := s.callerSession(r)
	named, ok := s.callerProject(r)
	return proved && session == actor.ID && ok && named == project && s.callerHoldsScope(r, model.ScopeLegionStatus)
}

// heldRole is the role that session holds on issueKey, and "" when it holds none. An empty session
// holds no role. It reads issue_role_session_holders, so a session that holds a role by a claim the
// fold does not keep (a second session of the role) still answers its role.
func heldRole(ctx context.Context, q queryer, issueKey, session string) (string, error) {
	if session == "" {
		return "", nil
	}
	var role string
	err := q.QueryRow(ctx, `
		select role from issue_role_session_holders where issue_key = $1 and session = $2
	`, issueKey, session).Scan(&role)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return role, err
}

// issueRoleHoldersStatement reads an issue and its stored v1 set, $1 the issue's key and $2 Legion's
// roles in the order of the default steps, which is the order the set is answered in, every other
// role after them by name, then session, each compared by bytes (collate "C") so the read and the
// Go order (compareRoleHolderOrder) are one. The left join answers one row with no holder for an
// issue where no session holds a role, and no row for a key that no issue carries, so one statement
// says both. issue_role_holders holds one session per role (the fold putIssueRoleHoldersFrom
// writes), so the v1 set names each role once, as the release before answered it.
const issueRoleHoldersStatement = `
	select i.key, h.role, h.session, h.recorded_at
	from issues i
	left join issue_role_holders h on h.issue_key = i.key
	where i.key = $1
	order by array_position($2::text[], h.role) nulls last, h.role collate "C", h.session collate "C"
`

// readIssueRoleHolders answers the stored v1 set of issueKey, and false when no issue carries the
// key.
func readIssueRoleHolders(ctx context.Context, q queryer, issueKey string) (issueRoleHolders, bool, error) {
	rows, err := q.Query(ctx, issueRoleHoldersStatement, issueKey, legionclaim.Roles)
	if err != nil {
		return issueRoleHolders{}, false, err
	}
	defer rows.Close()
	read := issueRoleHolders{Holders: []issueRoleHolderRecord{}}
	found := false
	for rows.Next() {
		var role, session *string
		var recordedAt *time.Time
		if err := rows.Scan(&read.Issue, &role, &session, &recordedAt); err != nil {
			return issueRoleHolders{}, false, err
		}
		found = true
		if role != nil {
			read.Holders = append(read.Holders, issueRoleHolderRecord{Role: *role, Session: *session, RecordedAt: *recordedAt})
		}
	}
	if err := rows.Err(); err != nil {
		return issueRoleHolders{}, false, err
	}
	return read, found, nil
}

// issueRoleHolderSetStatement reads an issue and its stored by-session set for /api/v2, $1 the
// issue's key and $2 Legion's roles in the order of the default steps, every other role after them
// by name, then session, each compared by bytes (collate "C"): the order of the v1 set, with the
// session as the tie-break where two sessions hold one role. The left join answers one row with no
// holder for an issue where no session holds a role, and no row for a key that no issue carries.
const issueRoleHolderSetStatement = `
	select i.key, h.role, h.session, h.claim, h.works_step, h.recorded_at
	from issues i
	left join issue_role_session_holders h on h.issue_key = i.key
	where i.key = $1
	order by array_position($2::text[], h.role) nulls last, h.role collate "C", h.session collate "C"
`

// readIssueRoleHolderSet answers the stored by-session set of issueKey, and false when no issue
// carries the key.
func readIssueRoleHolderSet(ctx context.Context, q queryer, issueKey string) (issueRoleHolderSet, bool, error) {
	rows, err := q.Query(ctx, issueRoleHolderSetStatement, issueKey, legionclaim.Roles)
	if err != nil {
		return issueRoleHolderSet{}, false, err
	}
	defer rows.Close()
	read := issueRoleHolderSet{Holders: []issueRoleHolderSetRecord{}}
	found := false
	for rows.Next() {
		var role, session, claim *string
		var worksStep *bool
		var recordedAt *time.Time
		if err := rows.Scan(&read.Issue, &role, &session, &claim, &worksStep, &recordedAt); err != nil {
			return issueRoleHolderSet{}, false, err
		}
		found = true
		if role != nil {
			read.Holders = append(read.Holders, issueRoleHolderSetRecord{Role: *role, Session: *session, Claim: *claim, WorksStep: *worksStep, RecordedAt: *recordedAt})
		}
	}
	if err := rows.Err(); err != nil {
		return issueRoleHolderSet{}, false, err
	}
	return read, found, nil
}

// writeRoleHoldersIssueNotFound answers 404 ISSUE_NOT_FOUND for a key that no issue carries. The
// daemon ends a publication on this code alone, as it ends a design-gate publication
// (issue_design_gates.go): a Dispatch that does not serve the route answers its router's 404 under
// the code NOT_FOUND for an /api/v1 path or NO_ROUTE for an /api/v2 one, which a publisher must
// read as a wait and send again until the release that serves the route, not as this coded refusal.
func writeRoleHoldersIssueNotFound(w http.ResponseWriter, r *http.Request, key string) {
	writeError(w, r, apicode.IssueNotFound, fmt.Sprintf("no issue %s", key))
}

// writeRoleHoldersNotProven answers 403 ROLE_HOLDER_NOT_PROVEN: project records proven sessions
// (projects.proven_sessions), and the request's credential does not prove the session
// legion-daemon:<project> that a publication of key's role holders must name.
func writeRoleHoldersNotProven(w http.ResponseWriter, r *http.Request, project, key string) {
	daemon := legionDaemonSessionOf(key)
	writeError(w, r, apicode.RoleHolderNotProven, fmt.Sprintf(
		"project %s records proven sessions, so it takes the role holders of %s only on a credential that proves the session it publishes as: session %s, or session legion-daemon:<P> on a broker token that names project P. This request's credential does not prove session %s.",
		project, key, daemon, daemon))
}

// maxRoleHolderSessionBytes is the longest session the route stores. A Legion session id is far
// shorter: Envoy's listener takes a session id of at most 128 bytes. The bound keeps every row
// inside the unique index on (issue_key, session), whose B-tree entry holds at most 2704 bytes, so
// no body reaches the index with a session it cannot hold.
const maxRoleHolderSessionBytes = 256

// v1RoleHoldersAnswer answers a v1 or role-holder-set publication: the stored v1 set, one session
// per role.
func v1RoleHoldersAnswer(issue string, storedV1 []issueRoleHolderRecord, _ []issueRoleHolderSetRecord) issueRoleHolders {
	return issueRoleHolders{Issue: issue, Holders: storedV1}
}

// sessionRoleHoldersAnswer answers a role-holder-session-set publication: the stored by-session
// set, each holder with its claim and works_step.
func sessionRoleHoldersAnswer(issue string, _ []issueRoleHolderRecord, storedSession []issueRoleHolderSetRecord) issueRoleHolderSet {
	return issueRoleHolderSet{Issue: issue, Holders: storedSession}
}

// roleHolderShape is what a role-holder PUT route decides by its shape: whether it folds to one
// session per role (oneSessionPerRole), and how it answers the set it stored (answer). The two
// travel as one value, so a route cannot fold one way and answer the other.
type roleHolderShape[A any] struct {
	oneSessionPerRole bool
	answer            func(issue string, storedV1 []issueRoleHolderRecord, storedSession []issueRoleHolderSetRecord) A
}

// v1RoleHolderShape is the shape the /api/v1/issues/{key}/role-holders and role-holder-set routes
// take: one session per role, answered as the v1 set.
var v1RoleHolderShape = roleHolderShape[issueRoleHolders]{oneSessionPerRole: true, answer: v1RoleHoldersAnswer}

// sessionRoleHolderShape is the shape the role-holder-session-set route takes: a role may hold two
// sessions, answered as the by-session set.
var sessionRoleHolderShape = roleHolderShape[issueRoleHolderSet]{oneSessionPerRole: false, answer: sessionRoleHoldersAnswer}

// putIssueRoleHolders answers PUT /api/v1/issues/{key}/role-holders: the publication
// putIssueRoleHoldersFrom makes of the body it decodes, one entry per role, naming no claim. It
// folds to one session per role, so a role named twice is refused.
func (s *server) putIssueRoleHolders(w http.ResponseWriter, r *http.Request) {
	var input issueRoleHoldersInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	putIssueRoleHoldersFrom(s, w, r, input.asSetInput(), v1RoleHolderShape, false)
}

// compareRoleHolderOrder orders holders as the role-holder reads answer them: Legion's roles in the
// order of legionclaim.Roles first (array_position), every other role after them by name, then
// session.
func compareRoleHolderOrder(aRole, aSession, bRole, bSession string) int {
	ai, bi := slices.Index(legionclaim.Roles, aRole), slices.Index(legionclaim.Roles, bRole)
	switch {
	case ai >= 0 && bi >= 0 && ai != bi:
		if ai < bi {
			return -1
		}
		return 1
	case ai >= 0 && bi < 0:
		return -1
	case ai < 0 && bi >= 0:
		return 1
	}
	if aRole != bRole {
		return strings.Compare(aRole, bRole)
	}
	return strings.Compare(aSession, bSession)
}

// foldWins reports whether a holder beats another for its role's one row in issue_role_holders: the
// holder whose claim works the role's step, else the newest (recorded_at, then session). Sessions
// are unique per issue, so this is a strict order and the records' input order does not matter.
func foldWins(a, b issueRoleHolderSetRecord) bool {
	if a.WorksStep != b.WorksStep {
		return a.WorksStep
	}
	if !a.RecordedAt.Equal(b.RecordedAt) {
		return a.RecordedAt.After(b.RecordedAt)
	}
	return a.Session > b.Session
}

// foldRoleHolders is the v1 fold of a by-session set: one row per role, foldWins' winner, which
// issue_role_holders stores and the v1 routes answer, in the order the v1 set reads
// (compareRoleHolderOrder). The write path and the no-op check both call it on the records they
// already hold.
func foldRoleHolders(records []issueRoleHolderSetRecord) []issueRoleHolderRecord {
	winner := make(map[string]int, len(records))
	for index, holder := range records {
		if best, named := winner[holder.Role]; !named || foldWins(holder, records[best]) {
			winner[holder.Role] = index
		}
	}
	fold := make([]issueRoleHolderRecord, 0, len(winner))
	for _, index := range winner {
		fold = append(fold, issueRoleHolderRecord{Role: records[index].Role, Session: records[index].Session, RecordedAt: records[index].RecordedAt})
	}
	slices.SortFunc(fold, func(a, b issueRoleHolderRecord) int {
		return compareRoleHolderOrder(a.Role, a.Session, b.Role, b.Session)
	})
	return fold
}

// putIssueRoleHoldersFrom publishes the session of each role of an issue, input's whole set by
// session (a /api/v1 or role-holder-set body maps to it with asSetInput, naming no claim). It reads
// the request's credential as optionalActor resolved it (requestWriter), and refuses what
// requireActor refuses. The credential is a daemon's own when it holds model.ScopeLegionStatus and
// proves the session legion-daemon:<project> of the issue's project, or proves the session
// legion-daemon:<P> of another project's daemon and names that project P (isIssueDaemon). With
// Deps.LegionStatusScope on, every other credential is refused 403 ROLE_HOLDER_FORBIDDEN. With it
// off, the actor must be that session (this file's comment).
//
// The write reaches both tables, and does every read before its first write, so the transaction
// takes its transaction id only at that write and holds it across no read: route_xid_window_test.go
// holds every role-holder write route to a window of its writes and the COMMIT. Under the issue's
// owner lock it reads the issue, the by-session set it replaces and the clock, then computes
// in Go the set to store and the fold issue_role_holders keeps (roleHoldersToStore). It then clears
// both tables and marks the project in one statement, inserts the new set and its fold in one
// statement, and appends the issue.role_holders_changed event. It sets legion.role_holders_by_session
// for its transaction (set local), which the migration's mirror trigger reads and skips, so its own
// write of issue_role_holders does not fire the trigger over the set it writes to
// issue_role_session_holders; the release before writes issue_role_holders alone, with no setting, so
// the trigger keeps the new table in step for it. daemon_proven records whether the credential is the
// daemon's own, written on the fold's rows; the answer does not carry the mark.
//
// The body is checked whole before the transaction opens: each role is a role of an issue
// (legionclaim.IsRole: one of Legion's six or a role the deployment defines); where the shape folds
// to one session per role (shape.oneSessionPerRole, the /api/v1 and role-holder-set routes), each
// role once; each session is a session id (text.IsSessionID) of at most maxRoleHolderSessionBytes,
// once; each claim a body names is a claim token of the issue, once; and works_step needs a claim.
// A body that fails is 400 INVALID_ROLE_HOLDER and stores nothing. On a project whose proven_sessions
// is on, a write whose credential does not prove its actor's session (isIssueDaemon) is 403
// ROLE_HOLDER_NOT_PROVEN, after those refusals; a write the route takes marks the issue's project in
// its transaction (project_role_holder_marks).
//
// When checkUnchanged is set (the /api/v2 routes), roleHolderSetUnchanged is asked of the stored set
// once the body has passed every check: an unchanged set answers the fold or the set it read and
// writes nothing, once the proof the write would ask for has been asked too, and only on a project a
// publication has marked already and where every stored pair's daemon_proven is what this write would
// write. The /api/v1 route leaves it off and runs the write whatever the stored set is. shape.answer
// builds the route's response from the set this write stored, the v1 fold or the by-session set.
func putIssueRoleHoldersFrom[A any](
	s *server, w http.ResponseWriter, r *http.Request,
	input issueRoleHolderSetInput,
	shape roleHolderShape[A],
	checkUnchanged bool,
) {
	writer, err := s.requestWriter(r, input.Actor)
	if err != nil {
		s.writeAuthenticationError(w, r, err)
		return
	}
	key := r.PathValue("key")
	daemon := legionDaemonSessionOf(key)
	credential := writer.credential
	// Whether the actor is a daemon that writes the issue's records: the issue's project's daemon,
	// or another project's daemon whose broker token proves its session and names its project.
	issueDaemon := s.isIssueDaemon(r, writer.actor, key)
	// A daemon's own token: it holds legion-status, which the broker grants to a daemon's token
	// alone, and proves the session of the issue's project's daemon, or that of another project's
	// daemon whose project it names. Such a token's actor is the session it proves.
	daemonProven := credential != nil && credential.Holds(model.ScopeLegionStatus) &&
		(credential.Session == daemon || issueDaemon)
	if s.deps.LegionStatusScope {
		if !daemonProven {
			writeError(w, r, apicode.RoleHolderForbidden, fmt.Sprintf(
				"only a Legion daemon's own broker token publishes the roles of %s. It holds the %s scope, and it proves session %s, or it proves session legion-daemon:<P> and names project P.",
				key, model.ScopeLegionStatus, daemon))
			return
		}
	} else if !issueDaemon {
		writeError(w, r, apicode.RoleHolderForbidden, fmt.Sprintf(
			"only a Legion daemon names the sessions that hold the roles of %s: the daemon of project %s, as session %s on a credential that acts for no person or on its own broker token, which holds %s and proves that session, or another project's daemon, as session legion-daemon:<P> with a broker token that holds %s, names P and proves that session.",
			key, legionProjectOf(key), daemon, model.ScopeLegionStatus, model.ScopeLegionStatus))
		return
	}
	if input.Holders == nil {
		writeError(w, r, apicode.InvalidRoleHolder, fmt.Sprintf(
			"holders is required: the session of each role of %s, or [] when no session holds a role.", key))
		return
	}
	entries := *input.Holders
	for index, holder := range entries {
		if !legionclaim.IsRole(holder.Role) {
			writeError(w, r, apicode.InvalidRoleHolder, fmt.Sprintf(
				"%s is no role of an issue. A role is a name of %s other than controller: one of %s, or a role the deployment defines.",
				holder.Role, legionclaim.RolePattern, strings.Join(legionclaim.Roles, ", ")))
			return
		}
		if shape.oneSessionPerRole && slices.ContainsFunc(entries[:index], func(e issueRoleHolderSetEntry) bool { return e.Role == holder.Role }) {
			writeError(w, r, apicode.InvalidRoleHolder, fmt.Sprintf(
				"%s is named twice. Name each role once.", holder.Role))
			return
		}
		if holder.Claim != "" {
			if _, claimed, _, ok := legionclaim.CutClaimToken(holder.Claim); !ok || claimed != key {
				writeError(w, r, apicode.InvalidRoleHolder, fmt.Sprintf(
					"%s is no claim of %s. A claim is the Legion claim token of an agent of the issue.", holder.Claim, key))
				return
			}
			if slices.ContainsFunc(entries[:index], func(e issueRoleHolderSetEntry) bool { return e.Claim == holder.Claim }) {
				writeError(w, r, apicode.InvalidRoleHolder, fmt.Sprintf(
					"claim %s is named twice. A claim holds one role of an issue.", holder.Claim))
				return
			}
		} else if holder.WorksStep {
			writeError(w, r, apicode.InvalidRoleHolder, fmt.Sprintf(
				"the session of %s sets works_step with no claim. works_step says whether a holder's claim works the role's step, so it names a claim.", holder.Role))
			return
		}
		if strings.TrimSpace(holder.Session) == "" {
			writeError(w, r, apicode.InvalidRoleHolder, fmt.Sprintf(
				"the session of %s is empty.", holder.Role))
			return
		}
		if !text.IsSessionID(holder.Session) || len(holder.Session) > maxRoleHolderSessionBytes {
			writeError(w, r, apicode.InvalidRoleHolder, fmt.Sprintf(
				"the session of %s is not a session id. A session id is at most %d bytes, and it holds no whitespace, no control character and none of / ? # < > \" ' ` [ ] |.",
				holder.Role, maxRoleHolderSessionBytes))
			return
		}
		if slices.ContainsFunc(entries[:index], func(e issueRoleHolderSetEntry) bool { return e.Session == holder.Session }) {
			writeError(w, r, apicode.InvalidRoleHolder, fmt.Sprintf(
				"session %s is named twice. A session holds one role of an issue.", holder.Session))
			return
		}
	}
	if checkUnchanged {
		same, stored, err := roleHolderSetUnchanged(r.Context(), s, key, input, shape)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		if same {
			var project string
			var provenSessions, marked, pairsMarked bool
			if err := s.deps.Store.Pool.QueryRow(r.Context(), `
				select i.project_key, p.proven_sessions,
					exists (select 1 from project_role_holder_marks m where m.project_key = i.project_key),
					not exists (select 1 from issue_role_holders h where h.issue_key = i.key and h.daemon_proven <> $2)
				from issues i join projects p on p.key = i.project_key where i.key = $1
			`, key, daemonProven).Scan(&project, &provenSessions, &marked, &pairsMarked); err != nil {
				s.writeHandlerError(w, r, err)
				return
			}
			if provenSessions && !writer.actor.Proven {
				writeRoleHoldersNotProven(w, r, project, key)
				return
			}
			if marked && pairsMarked {
				WriteJSON(w, http.StatusOK, stored)
				return
			}
		}
	}

	tx, err := s.begin(r.Context())
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	defer tx.Rollback(r.Context())
	// Mark this transaction as a write of this release, so the migration's mirror trigger over
	// issue_role_holders does not fire for the fold this write stores there. set local is scoped to
	// the transaction and takes no transaction id, so it is outside the xid window the first write
	// below opens.
	if _, err := tx.Exec(r.Context(), `set local legion.role_holders_by_session = 'on'`); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// Every read is here, before the first write, under the issue's owner lock, which a second
	// write of the same issue waits for (store.LockOwner): the issue row, the moment a pair new to
	// the issue takes for its recorded_at, the by-session set this write replaces and the v1 fold the
	// event names as what it replaced. That moment is the clock read under the lock
	// (clock_timestamp()), not now(), the transaction's start: the transaction begins before it
	// waits for the lock, so two writes of one issue that overlap would otherwise record their pairs
	// out of the order they stored them, and a pair this write replaces could read as taken after the
	// pair that replaced it. The lock and these reads hold no transaction id until the first write,
	// so the xid window holds only the writes below and the COMMIT.
	var issue, project string
	var provenSessions bool
	var now time.Time
	if err := store.LockOwnerAndRead(r.Context(), tx, store.IssueOwner(key), `
		select i.key, i.project_key, p.proven_sessions, clock_timestamp() from issues i join projects p on p.key = i.project_key where i.key = $1
	`, []any{key}, &issue, &project, &provenSessions, &now); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			writeRoleHoldersIssueNotFound(w, r, key)
			return
		}
		s.writeHandlerError(w, r, err)
		return
	}
	// Another project's daemon passes isIssueDaemon only on a broker token that proves its session,
	// so the one actor this refuses names the issue's project's daemon without proving it.
	if provenSessions && !writer.actor.Proven {
		writeRoleHoldersNotProven(w, r, project, key)
		return
	}
	before, _, err := readIssueRoleHolderSet(r.Context(), tx, issue)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	previous, _, err := readIssueRoleHolders(r.Context(), tx, issue)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	storedSession, storedV1 := roleHoldersToStore(entries, before.Holders, now)

	// The writes, the whole of the xid window. Clear both tables and mark the project in one
	// statement: the mark's insert is the main statement, the two deletes its data-modifying CTEs.
	// The trigger the delete of issue_role_holders fires skips, since the transaction set the
	// marker.
	if _, err := tx.Exec(r.Context(), `
		with cleared_sessions as (
			delete from issue_role_session_holders where issue_key = $1
		), cleared_fold as (
			delete from issue_role_holders where issue_key = $1
		)
		insert into project_role_holder_marks (project_key) values ($2) on conflict do nothing
	`, issue, project); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// Insert the new by-session set and its fold in one statement, when the body names a holder:
	// the by-session insert is a data-modifying CTE, the fold's insert the main statement. The
	// unnest reads each table's columns in any order, so the sorted records carry to it.
	if len(entries) > 0 {
		sessRoles := make([]string, len(storedSession))
		sessSessions := make([]string, len(storedSession))
		sessClaims := make([]string, len(storedSession))
		sessWorks := make([]bool, len(storedSession))
		sessAts := make([]time.Time, len(storedSession))
		for index, record := range storedSession {
			sessRoles[index], sessSessions[index], sessClaims[index] = record.Role, record.Session, record.Claim
			sessWorks[index], sessAts[index] = record.WorksStep, record.RecordedAt
		}
		foldRoles := make([]string, len(storedV1))
		foldSessions := make([]string, len(storedV1))
		foldAts := make([]time.Time, len(storedV1))
		for index, record := range storedV1 {
			foldRoles[index], foldSessions[index], foldAts[index] = record.Role, record.Session, record.RecordedAt
		}
		if _, err := tx.Exec(r.Context(), `
			with published as (
				insert into issue_role_session_holders (issue_key, role, session, claim, works_step, recorded_at)
				select $1::text, u.role, u.session, u.claim, u.works_step, u.recorded_at
				from unnest($2::text[], $3::text[], $4::text[], $5::boolean[], $6::timestamptz[]) as u(role, session, claim, works_step, recorded_at)
			)
			insert into issue_role_holders (issue_key, role, session, recorded_at, daemon_proven)
			select $1::text, f.role, f.session, f.recorded_at, $7::boolean
			from unnest($8::text[], $9::text[], $10::timestamptz[]) as f(role, session, recorded_at)
		`, issue, sessRoles, sessSessions, sessClaims, sessWorks, sessAts, daemonProven, foldRoles, foldSessions, foldAts); err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
	}
	var changed []model.Event
	if !sameRoleHolders(previous.Holders, storedV1) {
		event, err := s.appendEvent(r.Context(), tx, issueOwner(issue).event("issue.role_holders_changed", writer.actor,
			issueRoleHoldersChange{Key: issue, Holders: storedV1, PreviousHolders: previous.Holders}))
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		changed = append(changed, event)
	}
	if err := tx.Commit(r.Context()); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.publish(r.Context(), changed...)
	WriteJSON(w, http.StatusOK, shape.answer(issue, storedV1, storedSession))
}

// roleHoldersToStore computes what a role-holder write stores from the validated body entries, the
// set the write replaces (before, from which a (role, session) a kept pair names keeps its
// recorded_at) and now (a pair new to the issue takes the clock the write read under the issue's
// owner lock): the by-session set in the order the routes answer it and the fold the v1 routes
// answer (foldRoleHolders).
func roleHoldersToStore(entries []issueRoleHolderSetEntry, before []issueRoleHolderSetRecord, now time.Time) ([]issueRoleHolderSetRecord, []issueRoleHolderRecord) {
	kept := make(map[roleSession]time.Time, len(before))
	for _, holder := range before {
		kept[roleSession{holder.Role, holder.Session}] = holder.RecordedAt
	}
	session := make([]issueRoleHolderSetRecord, len(entries))
	for index, holder := range entries {
		at, ok := kept[roleSession{holder.Role, holder.Session}]
		if !ok {
			at = now
		}
		session[index] = issueRoleHolderSetRecord{Role: holder.Role, Session: holder.Session, Claim: holder.Claim, WorksStep: holder.WorksStep, RecordedAt: at}
	}
	slices.SortFunc(session, func(a, b issueRoleHolderSetRecord) int {
		return compareRoleHolderOrder(a.Role, a.Session, b.Role, b.Session)
	})
	return session, foldRoleHolders(session)
}

// getIssueRoleHolders answers the fold of an issue's stored set, one session per role: GET
// /api/v1/issues/{key}/role-holders and GET /api/v2/issues/{key}/role-holder-set. A closed issue
// reads as an open one does.
func (s *server) getIssueRoleHolders(w http.ResponseWriter, r *http.Request) {
	getRoleHolders(s, w, r, readIssueRoleHolders)
}

// getIssueRoleHolderSessionSet answers the stored by-session set of an issue: GET
// /api/v2/issues/{key}/role-holder-session-set, each session that holds a role with its claim and
// works_step. A closed issue reads as an open one does.
func (s *server) getIssueRoleHolderSessionSet(w http.ResponseWriter, r *http.Request) {
	getRoleHolders(s, w, r, readIssueRoleHolderSet)
}

// getRoleHolders is the shared body of the role-holder GET handlers: it reads the stored set that
// read answers and writes it, 404 ISSUE_NOT_FOUND for a key no issue carries.
func getRoleHolders[A any](s *server, w http.ResponseWriter, r *http.Request, read func(ctx context.Context, q queryer, key string) (A, bool, error)) {
	if !s.requireAuthenticated(w, r) {
		return
	}
	key := r.PathValue("key")
	set, found, err := read(r.Context(), s.deps.Store.Pool, key)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if !found {
		writeRoleHoldersIssueNotFound(w, r, key)
		return
	}
	WriteJSON(w, http.StatusOK, set)
}
