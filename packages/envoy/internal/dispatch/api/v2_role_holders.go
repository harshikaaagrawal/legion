package api

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5"
)

// v2_role_holders.go names an issue's role holders under /api/v2 and holds the two /api/v2 PUT
// handlers and their shared unchanged-set check. The routes added to /api/v1 before /api/v2's
// change merged (testdata/v1-only-routes.txt) are answered at /api/v2/issues/{key}/role-holder-set,
// a singleton of the issue whose PUT replaces it whole. A singleton that holds a set is named the
// singular of the plural /api/v1 named it by, and -set (the architect's ruling,
// dispatch://INFRA-4071/comment/fa6c9d57-e6a5-462b-8d95-063e5b48b163), so the name is singular, as
// R1.1 of dispatch://INFRA-2946/spec names a singleton, and a reader of the /api/v1 name can tell
// it. role-holder-set keeps the release-before shape, one session per role and no claim, because the
// release before serves it too.
//
// The set by session, with the claim each holder holds its role by and whether that claim works the
// role's step, is a new singleton the release before does not serve,
// /api/v2/issues/{key}/role-holder-session-set (putIssueRoleHolderSessionSet,
// getIssueRoleHolderSessionSet). It is named by the same rule: role-holder-set qualified by the
// session the set is keyed on, singular and -set, distinct from role-holder-set a release-before
// reader already knows. An old server does not serve this route: Dispatch answers a publication sent
// there with its router's 404 NO_ROUTE, which a publisher must read as a wait and retry, not as a
// refusal. Sent instead to the role-holder-set route an old server does serve, a body naming a claim
// loses it in silence (the v2 decode, decode_v2.go, drops a field the shape does not declare) and a body naming two
// sessions of one role is refused a coded 400.

// issueRoleHoldersText is what the role-holder routes' descriptions say of the set they answer.
const issueRoleHoldersText = "holders, Legion's six roles in workflow order and then each role the " +
	"deployment defines by name, [] when no session holds a role"

// putIssueRoleHoldersV2 answers PUT /api/v2/issues/{key}/role-holder-set: the /api/v2 successor of
// the /api/v1 publication, one session per role and no claim, which the release before serves too,
// so its body and answer keep that shape. It maps the body to the by-session entries the write
// stores (no claim, works_step false) with asSetInput, and putIssueRoleHoldersFrom checks it
// unchanged (roleHolderSetUnchanged) and answers the fold. The by-session set, with each holder's
// claim and whether it works the step, is the new route putIssueRoleHolderSessionSet answers, which
// the release before does not serve.
func (s *server) putIssueRoleHoldersV2(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) || !s.requireIssueV2(w, r, r.PathValue("key")) {
		return
	}
	body := v2Body[issueRoleHoldersInput](r)
	putIssueRoleHoldersFrom(s, w, r, body.asSetInput(), v1RoleHolderShape, true)
}

// putIssueRoleHolderSessionSet answers PUT /api/v2/issues/{key}/role-holder-session-set: the
// by-session publication, each pair with the claim it holds the role by and whether that claim
// works the role's step. It is a new /api/v2 singleton the release before does not serve, so a
// publication of a role two sessions hold gets its router's 404 NO_ROUTE from an old server, which
// does not serve the route, and never the coded 400 role-holder-set would answer it. A role is named
// once per session, so two sessions of one role are taken. putIssueRoleHoldersFrom checks its body
// unchanged (roleHolderSetUnchanged) and answers the set by session.
func (s *server) putIssueRoleHolderSessionSet(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) || !s.requireIssueV2(w, r, r.PathValue("key")) {
		return
	}
	body := v2Body[issueRoleHolderSetInput](r)
	putIssueRoleHoldersFrom(s, w, r, body, sessionRoleHolderShape, true)
}

// roleHolderSetUnchanged reports whether a v2 role-holder PUT of sent to key changes nothing: the
// body equals the stored set by session (putChangesNothing) and the stored fold equals the fold of
// that set (sameRoleHolders(storedV1, foldRoleHolders(storedSession))). So a republication equal to
// the whole by-session set whose fold is in step writes nothing, while one that equals the fold
// alone but would drop a session the fold hides, or one whose stored fold drifted during a mixed
// roll, is a change. The set by session and the fold are read in one REPEATABLE READ read-only
// transaction that is only rolled back (readHandoffBodies reads the same way), so they answer one
// snapshot and no commit hook runs: BeforeCommit (store/pool.go) runs inside a commit, not a
// rollback, and a read-only transaction's mark of an idempotency key would fail. It answers with
// shape.answer: the fold for role-holder-set, the set by session for role-holder-session-set.
func roleHolderSetUnchanged[A any](ctx context.Context, s *server, key string, sent issueRoleHolderSetInput, shape roleHolderShape[A]) (bool, A, error) {
	var zero A
	tx, err := s.deps.Store.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return false, zero, err
	}
	defer tx.Rollback(ctx)
	storedSession, found, err := readIssueRoleHolderSet(ctx, tx, key)
	if err != nil || !found {
		return false, zero, err
	}
	storedV1, _, err := readIssueRoleHolders(ctx, tx, key)
	if err != nil {
		return false, zero, err
	}
	fold := foldRoleHolders(storedSession.Holders)
	unchanged := putChangesNothing(sent.sorted(), storedSession.asInput(sent.Actor), noSetterRecorded, "") &&
		sameRoleHolders(storedV1.Holders, fold)
	return unchanged, shape.answer(storedSession.Issue, fold, storedSession.Holders), nil
}
