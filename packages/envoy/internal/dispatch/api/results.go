package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"golang.org/x/text/unicode/norm"

	"github.com/sjawhar/envoy/internal/dispatch/access"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/asof"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

// results.go records and reads the results of an issue's checks. A check is a `check` block of
// a Verification document, and a result says one run of it passed or failed, at one commit.
// The record route takes a result for a check of the recording issue or of any issue above it
// (refs.IssueAncestors) and appends `result.recorded` on the check's own issue. The read route
// lists the checks of one issue's Verification document with every result recorded against
// each, from any issue, newest first, and says what each check compared those results with: a
// `before_merge` check is compared with the pull request heads of the check's own issue, so a
// child's pull request answers for nothing against its parent's check. The comparison itself
// is answered in results_comparison.go.

// checkResultRole bounds the role a request may still name: a word of a-z and -. The role is never
// stored (resultRoleOf), and the answer echoes it (answerRole), so a role outside this bound is
// refused as before.
var checkResultRole = regexp.MustCompile(`^[a-z-]{1,32}$`)

// resultCommitSHA is the commit a result ran at, as the column's own check spells it.
var resultCommitSHA = regexp.MustCompile(`^[0-9a-f]{40}$`)

// The two values of a check's `when`, beside before_merge (docs.CheckWhenBeforeMerge), that the
// closed enum pmdoc/schema/blocks.json declares under `choices`.
const (
	checkWhenAfterMerge    = "after_merge"
	checkWhenDefaultBranch = "default_branch"
)

// checkResultReadingRunes is how much of the role's reading the pull-request body line carries,
// and how much of the check's own words the line of a derived result carries (ciVerdictLine),
// each counted on what lineWords keeps of the text.
const checkResultReadingRunes = 80

// checkBlockRef is where one `check` block a result names lives: the issue whose Verification
// document holds it, that document, and the block within it. The resolve settles it and nothing
// moves it: a result is recorded against this block or against none.
type checkBlockRef struct {
	IssueKey   string
	ArtifactID string
	BlockID    string
}

// indexedCheck is what document_blocks holds for one check block: the document version its
// words last changed in, and their digest. The two are read in one statement and judged
// together, never one without the other (indexedCheckBlock).
type indexedCheck struct {
	Version int
	SHA256  string
}

// checkResolution is one reading of a check block: the attributes the write judges (its `when`,
// run, negative control and ci_check) as one read of the live document found them, carried with
// the indexed version and digest they were read against. They travel as one value because the
// attributes in hand are the block's only while the index still holds that pair for the block,
// which the write half re-reads under its locks and compares (recordResultUnderOwnerLocks): a
// resolution the locks contradict is thrown away whole and made again, never patched in place.
type checkResolution struct {
	indexedCheck
	Attributes docs.CheckAttributes
}

// resolvedCheck is one `check` block a result names, as a resolve found it: where it lives, and
// the reading of it in hand.
type resolvedCheck struct {
	checkBlockRef
	checkResolution
}

// checkResultInput is the body POST /api/v1/issues/{key}/results and POST
// /api/v2/issues/{key}/results take. Role is optional and never stored: the stored role is the one
// the recording session holds on {key}, taken only from a credential that proves the session while
// the project records proven sessions (resultRoleOf), and a named role only earns the answer's
// notice, the count and the log line (answerRole). A later release refuses a body that names it
// (dispatch://INFRA-3994).
type checkResultInput struct {
	Actor           *model.Actor `json:"actor"`
	Check           string       `json:"check" required:"true"`
	Role            string       `json:"role"`
	Surface         string       `json:"surface"`
	Run             string       `json:"run"`
	Observed        string       `json:"observed"`
	Commit          string       `json:"commit" required:"true"`
	NegativeControl string       `json:"negative_control"`
	Verdict         string       `json:"verdict" required:"true"`
	Failed          int          `json:"failed"`
	Skipped         int          `json:"skipped"`
	Excluded        int          `json:"excluded"`
	Screenshots     []string     `json:"screenshots"`
}

// checkResultRecorded is the body POST /api/v1/issues/{key}/results and POST
// /api/v2/issues/{key}/results answer. RoleNotice says what became of a role the request named,
// and why a session's result was stored with no role; RoleNotTaken is the named role where it is
// not the role stored (answerRole).
type checkResultRecorded struct {
	Line         string            `json:"line"`
	Result       model.CheckResult `json:"result"`
	RoleNotice   string            `json:"role_notice,omitempty"`
	RoleNotTaken string            `json:"role_not_taken,omitempty"`
}

// checkResultDryRun is the body a result's dry run answers, POST
// /api/v1/issues/{key}/results/dry-run and POST /api/v2/issues/{key}/results/dry-run alike.
type checkResultDryRun struct {
	Line string `json:"line"`
}

// resultRequest is a result's body as the record and its dry run have judged it before anything
// is written (readResultRequest): the input and its actor, the issue it is recorded on, the check
// it names, the one repository the check's issue resolves to, the linked repository the commit is
// taken to be of (refuseUnknownCommit, nil where it is taken to be repo's), and the rule the
// pull-request body line keeps words by.
type resultRequest struct {
	issueKey         string
	input            checkResultInput
	actor            model.Actor
	check            resolvedCheck
	repo             *string
	linkedCommitRepo *string
	words            lineWords
}

// POST /api/v1/issues/{key}/results  (any authenticated actor)
//
// Records one result against one check. {key} is the recording issue, which need not be the
// check's: a result against a check of an issue above it is taken, and the event goes on that
// issue. Such a result is no proof of the check, since it stands at a basis only at a head of
// a pull request of the check's own issue (comparisonReader). The answer carries the stored
// row and the pull-request body line it implies, so every writer writes one grammar.
func (s *server) recordCheckResult(w http.ResponseWriter, r *http.Request) {
	var input checkResultInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.recordCheckResultFrom(w, r, input)
}

// recordCheckResultFrom is the record both versions of POST results make of the body each has
// read.
func (s *server) recordCheckResultFrom(w http.ResponseWriter, r *http.Request, input checkResultInput) {
	request, ok := s.readResultRequest(w, r, input)
	if !ok {
		return
	}
	// The row keeps linkedCommitRepo, so the results read compares the result with the branches
	// of that linked repository (comparisonReader, onNamedBranch), reads its pull requests
	// through it (readThroughHead) and decides a `before_merge` result by it (commitStands):
	// asked of repo, the repository the check's issue resolves to, GitHub answers 404 for such a
	// commit and the result reads unknown. Such a repository is one GitHub said holds the commit.
	// Every other row keeps none and is compared in the repository the check's issue resolves to,
	// as every row recorded before the column existed is, at the cost it always had.
	//
	// The reading resolveCheck made is the block's only while the version and digest the index
	// holds for it have not moved since, which the locked half re-reads and judges; the one
	// re-read a moved pair needs runs there too, with every lock given back.
	written, err := s.recordResultWithFreshWords(
		r.Context(), request.issueKey, request.check, request.input, request.linkedCommitRepo, request.actor)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The read-through runs before the event: the Verification tab refetches on
	// result.recorded, and no later event refreshes it, so a tab that read the results before
	// the pull request row landed would show this result standing at no basis until something
	// else happened. It reads through the repository the commit is taken to be of: the linked
	// one, and else repo.
	readThrough := request.repo
	if request.linkedCommitRepo != nil {
		readThrough = request.linkedCommitRepo
	}
	s.readThroughPullRequests(r.Context(), request.check.IssueKey, written.result.CommitSHA, readThrough)
	s.publish(r.Context(), written.event)
	s.storeDisplayTrees(r.Context(), written.result.ID, written.result.Observed)
	notice, notTaken := s.answerRole(request.issueKey, request.input.Role, written.role, written.result.Session)
	WriteJSON(w, http.StatusCreated, checkResultRecorded{
		// The check as the transaction that wrote the row saw it, which after a redo is not the
		// one resolveCheck read: the line names the `when` the result was judged by.
		Line:         checkResultLine(written.check, written.result, request.words),
		Result:       written.result,
		RoleNotice:   notice,
		RoleNotTaken: notTaken,
	})
}

// answerRole decides once whether the role the request named was the role stored, counts and logs
// a write that named one (noteResultRoleNamed), and answers role_notice and role_not_taken:
//   - a role named and stored: that Dispatch records the role that the session holds;
//   - a role named and not stored: that Dispatch did not take it, as notTaken, and the role it
//     stored;
//   - a session's result stored with no role, named or not: why, which is the project's
//     proven-sessions setting where the credential does not prove the session, and else a role
//     the Legion daemon has not published yet.
//
// A person's result that names no role, and a result stored under the role the session holds
// that names none, answer nothing.
func (s *server) answerRole(issueKey, named string, stored resultRole, session string) (notice, notTaken string) {
	const later = " A later release refuses a result that names a role."
	taken := named != "" && named == stored.role
	if named != "" {
		s.noteResultRoleNamed(issueKey, session, taken)
	}
	if taken {
		return fmt.Sprintf("This call named the role %s. Dispatch records the role that the session holds, and that is %s.%s",
			named, stored.role, later), ""
	}
	reason := ""
	switch {
	case stored.role != "" || session == "":
	case stored.unproven:
		reason = fmt.Sprintf("Project %s records proven sessions, and the credential of this call does not prove session %s, so Dispatch took no role of %s for this call. A credential that proves the session, such as its broker token, records the role that the session holds.",
			stored.project, session, issueKey)
	default:
		reason = fmt.Sprintf("Session %s is not among the role holders of %s that the Legion daemon last published. If the daemon started this session for a claim that is still live, the publication may not have reached Dispatch yet: record the result again in one minute. A session whose claim ended, and a session the daemon did not start, record with no role.",
			session, issueKey)
	}
	if named == "" {
		return reason, ""
	}
	notice = fmt.Sprintf("Dispatch did not take the role %s that this call named.", named)
	if !stored.unproven {
		held := stored.role
		if held == "" {
			held = "no role"
		}
		notice += fmt.Sprintf(" It recorded the role that the session holds on %s: %s.", issueKey, held)
	}
	if reason != "" {
		notice += " " + reason
	}
	return notice + later, named
}

// resultRole is the role a result stores, and why it stores none where the session holds one.
type resultRole struct {
	// role is the stored role: the one the session holds on the recording issue, or "".
	role string
	// unproven says that the recording issue's project, project, records proven sessions and the
	// credential does not prove the actor's session, so no role of the session was taken.
	unproven bool
	project  string
}

// resultRoleOf is the role a result recorded on issueKey by actor stores: the role actor's session
// holds on issueKey, as the Legion daemon published it (issue_role_session_holders), and "" for a
// session that holds none and for a person, whose actor names no session. It reads the by-session
// table, so a result a second session of a role records stores that role. While the issue's project
// records proven sessions, a session's role is taken only from a credential that proves that
// session (model.Actor.Proven), as refuseNewChildP0WithoutScope and judgeSpecWriter take an
// architect's, so a credential that proves no session, such as the shared token, records with no
// role whatever session it names. It is the recording issue's role, not the check's issue's: a
// Legion session holds its role on the issue it works, and a child's run of a parent's check is
// recorded on the child. The request's own role never enters it (dispatch://INFRA-3994).
func resultRoleOf(ctx context.Context, q queryer, issueKey string, actor model.Actor) (resultRole, error) {
	session := sessionOf(actor)
	if session == "" {
		return resultRole{}, nil
	}
	var held resultRole
	var provenSessions bool
	err := q.QueryRow(ctx, `
		select p.key, p.proven_sessions, coalesce(h.role, '')
		from issues i
		join projects p on p.key = i.project_key
		left join issue_role_session_holders h on h.issue_key = i.key and h.session = $2
		where i.key = $1
	`, issueKey, session).Scan(&held.project, &provenSessions, &held.role)
	if errors.Is(err, pgx.ErrNoRows) {
		return resultRole{}, nil
	}
	if err != nil {
		return resultRole{}, err
	}
	if provenSessions && !actor.Proven {
		return resultRole{unproven: true, project: held.project}, nil
	}
	return held, nil
}

// POST /api/v1/issues/{key}/results/dry-run  (any authenticated actor)
//
// The record's dry run: it takes the record's body, makes every refusal the record makes before
// it opens its transaction (readResultRequest) and refuses a pass of a before_merge check whose
// negative_control is empty or whitespace (refuseMissingNegativeControl, which the record judges
// again under its locks after the closed-issue refusal), and answers the pull-request body line
// the record would answer, writing nothing. The refusals the record makes under its locks alone -
// a closed issue, a screenshot of another issue, a check a document version rewords at every
// attempt - stay the record's. It is a path of its own, not a flag on the record's, because a
// release that does not serve it answers a path it does not know 404, where it would drop a flag
// it does not know and record the result.
func (s *server) dryRunCheckResult(w http.ResponseWriter, r *http.Request) {
	var input checkResultInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.dryRunCheckResultFrom(w, r, input)
}

// dryRunCheckResultFrom is the dry run both versions of POST results/dry-run make of the body each
// has read.
func (s *server) dryRunCheckResultFrom(w http.ResponseWriter, r *http.Request, input checkResultInput) {
	request, ok := s.readResultRequest(w, r, input)
	if !ok {
		return
	}
	if err := refuseMissingNegativeControl(request.check.BlockID, request.check.Attributes.When, request.input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The role the record would store, read outside the record's transaction by the same rule,
	// proven sessions included: the line is what the record would answer if the role holders and
	// the project's setting did not change before it.
	pool, err := s.readyPool()
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	role, err := resultRoleOf(r.Context(), pool, request.issueKey, request.actor)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	WriteJSON(w, http.StatusOK, checkResultDryRun{Line: checkResultLine(request.check, model.CheckResult{
		Role: role.role, Observed: request.input.Observed, CommitSHA: request.input.Commit, Verdict: request.input.Verdict,
	}, request.words)})
}

// refuseMissingNegativeControl refuses a pass of a before_merge check whose negative_control is
// absent, empty or whitespace alone. The dry run asks it of the resolved check, and the record
// asks it again under its locks, after the closed-issue refusal, against the check version those
// locks confirm.
func refuseMissingNegativeControl(blockID, when string, input checkResultInput) error {
	if input.Verdict == "pass" && when == docs.CheckWhenBeforeMerge && strings.TrimSpace(input.NegativeControl) == "" {
		return errorf(apicode.NegativeControlRequired,
			"negative_control is required: a pass of %s, a before_merge check, states the negative control that would have caught its failure (the deliberately broken input and the refusal seen)", blockID)
	}
	return nil
}

// readResultRequest judges a result's body, as the route's version decoded it, as far as the
// record goes before it opens its transaction, for the record and its dry run alike. A refusal is
// written to w and answers false.
func (s *server) readResultRequest(w http.ResponseWriter, r *http.Request, input checkResultInput) (resultRequest, bool) {
	refused := func(err error) (resultRequest, bool) {
		s.writeHandlerError(w, r, err)
		return resultRequest{}, false
	}
	actor, ok := s.requireActor(w, r, input.Actor)
	if !ok {
		return resultRequest{}, false
	}
	if err := input.refusal(); err != nil {
		return refused(err)
	}
	issueKey := r.PathValue("key")
	pool, err := s.readyPool()
	if err != nil {
		return refused(err)
	}

	// The check is resolved before the transaction opens. Resolving it folds the live
	// Verification document, which for a document no room holds is a cold read bounded by a
	// minute (docs/read_cache.go), and no issue's owner lock is held across a read that long:
	// four writers parked on one issue's lock already cost a read of an unrelated issue the
	// whole seventeen seconds the lock was held (store/pool.go). Nothing the lock protects is
	// settled here — the check's words and its `when` are the document's, not the issue's — and
	// what it does protect, the block's indexed version and digest, is read again under it
	// below. A credential scoped to one project does not see a check of a private project that it
	// does not name, which resolveCheck leaves out before it counts the matches: a private check
	// alone is 400 UNKNOWN_CHECK there, the answer of a check that does not exist.
	callerProject, _ := s.callerProject(r)
	check, err := s.resolveCheck(r.Context(), pool, issueKey, callerProject, input.Check)
	if err != nil {
		return refused(err)
	}
	// The check may be on an issue of another project, which a parent of another project puts
	// above the recording issue, and the result is appended to that issue. The pre-handler
	// check read only the path's issue, so a credential scoped to one project is asked about
	// such a check here, before anything is written (refuseUncoveredCheck).
	if err := refuseUncoveredCheck(r.Context(), pool, callerProject, check.IssueKey, input.Check); err != nil {
		return refused(err)
	}
	// A check CI proves takes no result from a role, refused here, before refuseUnknownCommit,
	// so no GitHub read is spent on it.
	if err := refuseCheckProvedByCI(r.Context(), pool, check); err != nil {
		return refused(err)
	}

	// The one repository the check's issue resolves to, read once for the refusal below of a
	// commit no repository the result may name holds. That refusal answers the linked repository
	// the commit is taken to be of, if any, and the read-through of the pull requests GitHub
	// names for that commit reads after the write through it, or through this one. It is
	// nil when there is nothing to ask GitHub about — a deployment with no App key, an issue that
	// resolves to no repository, and a read of Dispatch's own row of the issue's repository that
	// failed, which is logged; with no repository to ask about, none of the refusals below is
	// asked, and the result is stored, as with no App key. A failed read of Dispatch's own rows of
	// the issue's links is another read, which the
	// refusal below makes where there is a repository to ask about and GitHub does not say it
	// holds the commit, and it refuses the record with 500 and stores nothing
	// (refuseUnknownCommit, results_linked.go).
	//
	// It is the check's issue's repository, not the recording issue's, and refuseUnknownCommit
	// reads the links of the check's issue too: the results read resolves check_issue_key, and a
	// refusal keyed on the recording issue would disagree with the read about which repository
	// the commit belongs to. It is resolved through the one helper the results read resolves
	// through (issue_repo.go, server.checkIssueRepository), under the canonical name the
	// repository is called today: a refusal asking under a name the repository was renamed away
	// from reads the 404 GitHub answers for that name's installation, where the read reads the
	// commit — so it would store every result of such an issue.
	//
	// The App key is checked here and not in the helper: every use of the answer below is a
	// GitHub round trip, while the results read needs the repository even with no App key, for
	// the default-branch answers it reads from Dispatch's own stored rows.
	//
	// The helper says whether its resolve answered at all, which the results read needs to tell
	// a check that compares with nothing from one it could not compare (results_comparison.go,
	// nothingReason). This route takes the repository alone, on purpose: the refusal below and
	// the read-through it answers for are already answered by a nil, and the two nothings would
	// earn one answer here anyway. Only GitHub's proof that the repository holds no such commit,
	// a read of a linked repository that did not answer and a failed read of the issue's links
	// refuse a record, and none of them is asked of a nil repository, so a resolve that did not
	// answer stores the result, exactly as a deployment with no App key and an issue with no
	// repository do.
	var checkRepo *string
	if s.deps.GitHub != nil {
		checkRepo, _ = s.checkIssueRepository(r.Context(), pool, check.IssueKey)
	}

	// Asked here for the reason resolveCheck is asked here, before the transaction opens: it is
	// one GitHub round trip or more, and the comment over that resolve records what a slow read
	// under the two issues' owner locks costs. Nothing is written before it, so a refusal leaves
	// no row and no event behind. linkedCommitRepo is the linked repository the commit is taken
	// to be of, and nil where it is taken to be checkRepo's: a result at the head of a pull
	// request the issue links in another repository names a commit of that repository. A linked
	// read that did not answer, where no repository was shown to hold the commit, refuses the
	// record for now rather than storing it under a repository no read showed to hold it
	// (refuseUnknownCommit, results_linked.go).
	linkedCommitRepo, err := s.refuseUnknownCommit(r.Context(), pool, check.IssueKey, checkRepo, input.Commit)
	if err != nil {
		return refused(err)
	}

	// The project keys the line drops issue keys by are read before the transaction too, so a
	// read that fails refuses the record with nothing written: read after the commit, it would
	// lose the answer to a write that landed.
	words, err := s.readLineWords(r.Context(), pool)
	if err != nil {
		return refused(err)
	}
	return resultRequest{
		issueKey: issueKey, input: input, actor: actor, check: check,
		repo: checkRepo, linkedCommitRepo: linkedCommitRepo, words: words,
	}, true
}

// refuseUncoveredCheck asks, for a result on a check of the issue checkIssue, whether the
// request's credential covers that issue's project, with the visibility of that project read in
// the same statement (checkIssueProject). caller is the one project the credential names, empty
// for a credential that names none, which is refused nothing here. A credential that names one
// project records on the check of every project that access.CredentialCovers covers. A check of a
// private project that the credential does not name answers as a check that does not exist,
// unknownCheck of check, the value the body names, for the record and its dry run. resolveCheck
// has left out such a check already, so this check refuses one only where its project became
// private between the two reads.
func refuseUncoveredCheck(ctx context.Context, q queryer, caller, checkIssue, check string) error {
	if caller == "" {
		return nil
	}
	project, private, err := checkIssueProject(ctx, q, caller, checkIssue)
	if err != nil {
		return err
	}
	if !access.CredentialCovers(access.Credential{Listed: []string{caller}}, project, private) {
		return unknownCheck(check)
	}
	return nil
}

// checkContendedRetryAfter is the Retry-After, in whole seconds, that a results write's 409
// CHECK_CONTENDED carries, the refusal of a write whose check a document version moved at every
// attempt (apicode.CheckContended): nothing is recorded, and the caller's retry resolves the check
// again. What the caller waits for is another writer's document version landing on the check's
// block - a transaction already committing, not a budget this caller has spent - so the wait is the
// shortest whole second HTTP can ask for, which is what Dispatch already answers a caller whose
// write another transaction is in the middle of (writeKeyInFlight's 409 KEY_IN_FLIGHT,
// request_keys.go). Nothing longer is honest here: this is no rate limit, so there is no budget
// to refill and no burst to spread out, and a longer wait would only hold back a retry that can
// land as soon as the version that moved the check has committed.
const checkContendedRetryAfter = 1

// recordedCheckResult is what one results write produces: the row it wrote, the event it
// appended, the check as the transaction that wrote them saw it, and the role it read for the
// row with the reason it took none. That check is not the one the route resolved when a redo
// made the resolution again, so the pull-request body line is written from this one.
type recordedCheckResult struct {
	result model.CheckResult
	event  model.Event
	check  resolvedCheck
	role   resultRole
}

// recordResultWithFreshWords records one result against the check as the transaction that writes
// it sees the check, and never reads the live document under the two issues' owner locks. It is
// this route's resolve-then-lock cycle (envoy_resolve.go): resolveThenLock owns the redo and its
// bound, resolutionAttempts, and a resolution the locks contradict at every attempt is the 409
// CHECK_CONTENDED below, with nothing recorded.
//
// A check's attributes - its `when`, run, negative control and ci_check - live in the document,
// which for a document no room holds is a cold read bounded by a minute (docs/read_cache.go);
// the version its words last changed in and their digest live in document_blocks, which the
// same transaction as the version writes. The index row is read first and the document after it
// (resolveCheck), and the pair is read in one statement and compared whole, so a version that
// moved either half of it is seen: a pair that still stands under the locks is the version and
// digest the reading in hand was read against. Either of them moving makes that reading a
// version this transaction does not see, and the locked half gives the locks back rather than
// reading the document again under them - that read is the slow one, because a version landing
// in between is exactly what leaves the read cache cold, so the one case it answers differently
// is the one it answers slowest in, and meanwhile every writer of either issue waits behind it
// (lockIssueOwners, store.LockOwner).
//
// Exactly one read of the live document is paid on the common path: resolveCheck already made it
// before the transaction opened, and that reading is what the first attempt is handed. Only a
// redo reads the document again, and it reads the attributes alone, with nothing held, against
// the version and digest the refused attempt's locks found.
//
// linkedCommitRepo is what the row keeps as commit_repo (recordCheckResult): the linked
// repository refuseUnknownCommit answered, or nil. A redo writes the same one, since it is the
// commit's answer and no rewording of the check moves it.
func (s *server) recordResultWithFreshWords(
	ctx context.Context, issueKey string, check resolvedCheck, input checkResultInput,
	linkedCommitRepo *string, actor model.Actor,
) (recordedCheckResult, error) {
	refusal := errorf(apicode.CheckContended,
		"check %s was reworded at each of %d attempts while this request waited to lock its issues, so nothing was recorded: read the check and retry",
		check.BlockID, resolutionAttempts)
	refusal.retryAfter = checkContendedRetryAfter

	// What the last attempt's locks found in document_blocks, which the redo reads the attributes
	// against. The locked half hands it back rather than writing into the resolution it was
	// given: a resolution is one reading, whole, and a redo makes a new one of it.
	var locked indexedCheck
	resolved := false
	return resolveThenLock(ctx,
		func(ctx context.Context) (checkResolution, error) {
			if !resolved {
				resolved = true
				return check.checkResolution, nil
			}
			attributes, err := s.checkBlockAttributes(ctx, check.ArtifactID, check.BlockID)
			if err != nil {
				return checkResolution{}, err
			}
			return checkResolution{indexedCheck: locked, Attributes: attributes}, nil
		},
		func(ctx context.Context, resolution checkResolution) (recordedCheckResult, error) {
			written, found, err := s.recordResultUnderOwnerLocks(
				ctx, issueKey, check.checkBlockRef, resolution, input, linkedCommitRepo, actor)
			locked = found
			return written, err
		},
		refusal)
}

// recordResultUnderOwnerLocks is the locked half of that cycle - resolveThenLock's `write` - and
// the only place this route opens a transaction: it takes both issues' owner locks, re-reads
// under them the version and digest the index holds for the check, judges the result by the
// resolution those confirm, writes the row and its event and commits.
//
// A resolution the locks contradict is errStaleResolution, with the transaction's deferred
// rollback run before the error reaches resolveThenLock and nothing written; the version and
// digest the locks found come back beside it, for the redo to read the words of.
func (s *server) recordResultUnderOwnerLocks(
	ctx context.Context, issueKey string, check checkBlockRef, resolved checkResolution,
	input checkResultInput, linkedCommitRepo *string, actor model.Actor,
) (recordedCheckResult, indexedCheck, error) {
	tx, err := s.begin(ctx)
	if err != nil {
		return recordedCheckResult{}, indexedCheck{}, err
	}
	defer tx.Rollback(ctx)

	// Both issues' owner locks are taken in one key order, whether or not either is open: a
	// result for an after-merge check is taken on a closed issue, and the lock still stops it
	// closing or reopening under the write. The check's issue is usually the recording issue's
	// ancestor, so locking them in call order would let one transaction hold the child while
	// waiting for the parent and another hold the parent while waiting for the child;
	// lockIssueOwners is the one key order every writer of two issues takes. It is the owner
	// lock and not the issue rows, so this read phase holds no transaction id.
	if _, err := lockIssueOwners(ctx, tx, issueKey, check.IssueKey); err != nil {
		return recordedCheckResult{}, indexedCheck{}, err
	}
	recordingOpen, checkOpen, err := issuesOpenForResult(ctx, tx, issueKey, check.IssueKey)
	if err != nil {
		return recordedCheckResult{}, indexedCheck{}, err
	}
	// The version and digest the row is judged by are the block's as this transaction sees them,
	// read under the locks: a document version that landed between the resolve and the lock would
	// otherwise have the result recorded against the words it replaced, and a check reworded from
	// before_merge to after_merge would be judged by the `when` it carried before the lock. The
	// words and the attributes are never read here, only judged (indexedCheckBlock).
	indexed, err := indexedCheckBlock(ctx, tx, check, input.Check)
	if err != nil {
		return recordedCheckResult{}, indexedCheck{}, err
	}
	if indexed != resolved.indexedCheck {
		return recordedCheckResult{}, indexed, errStaleResolution
	}
	// Asked again under the locks: a document write can have given the block a ci_check since the
	// resolve, and a result recorded since takes the block back from CI. Both are read in this
	// transaction, so whichever of a racing result and a racing ci_check commits, every reader
	// reads the block as one kind of check.
	if err := refuseCheckProvedByCI(ctx, tx, resolvedCheck{checkBlockRef: check, checkResolution: resolved}); err != nil {
		return recordedCheckResult{}, indexedCheck{}, err
	}
	// A closed issue takes a result only for a check that runs after the merge or on the default
	// branch: such a check can only be proved once the issue has closed, so refusing it would make
	// the production check unrecordable. A result for a pre-merge check stays refused there, as a
	// document version does; a comment and a message are the other writes a closed issue takes.
	if (!recordingOpen || !checkOpen) && resolved.Attributes.When != checkWhenAfterMerge && resolved.Attributes.When != checkWhenDefaultBranch {
		return recordedCheckResult{}, indexedCheck{}, errorf(apicode.IssueClosed,
			"issue is closed: only a result for a check whose when is after_merge or default_branch is recorded there, and %s is %s", check.BlockID, resolved.Attributes.When)
	}
	// A passing before_merge result states the negative control that would have caught its
	// failure: the deliberately broken input and the refusal seen. A pass of an after_merge or
	// default_branch check and any fail may leave it empty, and a row stored with an empty one
	// before this rule reads back as it was stored. It is judged after the closed-issue refusal,
	// so a closed issue answers ISSUE_CLOSED whatever the result states.
	if err := refuseMissingNegativeControl(check.BlockID, resolved.Attributes.When, input); err != nil {
		return recordedCheckResult{}, indexedCheck{}, err
	}
	if err := s.refuseResultScreenshots(ctx, tx, issueKey, check.IssueKey, input.Screenshots); err != nil {
		return recordedCheckResult{}, indexedCheck{}, err
	}
	// The stored role is the one the session holds on the recording issue, taken only from a
	// credential that proves the session while the issue's project records proven sessions. It is
	// read under the issue's owner lock in the transaction that writes the row, so a read error
	// stores nothing and no publication of the set lands between the read and the write.
	role, err := resultRoleOf(ctx, tx, issueKey, actor)
	if err != nil {
		return recordedCheckResult{}, indexedCheck{}, err
	}
	result := model.CheckResult{
		ID: uuid.NewString(), IssueKey: issueKey, CheckIssueKey: check.IssueKey,
		CheckArtifactID: check.ArtifactID, CheckBlockID: check.BlockID,
		CheckVersion: resolved.Version, CheckSHA256: resolved.SHA256,
		CheckSubject: resolved.Attributes.Subject, CheckProgram: resolved.Attributes.Program,
		Role: role.role, Surface: input.Surface, Run: input.Run, Observed: input.Observed,
		CommitSHA: input.Commit, CommitRepo: linkedCommitRepo, NegativeControl: input.NegativeControl,
		Failed: input.Failed, Skipped: input.Skipped, Excluded: input.Excluded,
		Verdict: input.Verdict, Screenshots: nonNilStrings(input.Screenshots),
		Session: sessionOf(actor), Actor: actor,
	}
	event, err := s.appendEvent(ctx, tx, issueOwner(check.IssueKey).event("result.recorded", actor, model.CheckResultEventPayload{
		ResultID: result.ID, Issue: issueKey, CheckIssue: check.IssueKey,
		CheckArtifactID: check.ArtifactID, CheckBlockID: check.BlockID, CheckVersion: resolved.Version,
		When: resolved.Attributes.When, Verdict: result.Verdict, Role: result.Role, CommitSHA: result.CommitSHA,
	}))
	if err != nil {
		return recordedCheckResult{}, indexedCheck{}, err
	}
	seq := int64(event.Seq)
	result.EventSeq = &seq
	if err := insertCheckResult(ctx, tx, &result); err != nil {
		return recordedCheckResult{}, indexedCheck{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return recordedCheckResult{}, indexedCheck{}, err
	}
	return recordedCheckResult{
		result: result,
		event:  event,
		check:  resolvedCheck{checkBlockRef: check, checkResolution: resolved},
		role:   role,
	}, indexed, nil
}

// issueCheckResults is the body GET /api/v1/issues/{key}/results answers, and the read GET
// /api/v2/issues/{key}/checks copies into its page (readIssueChecks, listIssueChecksV2).
type issueCheckResults struct {
	Checks                 []model.CheckBlock `json:"checks"`
	Issue                  string             `json:"issue"`
	VerificationArtifactID string             `json:"verification_artifact_id"`
}

// GET /api/v1/issues/{key}/results  (any authenticated caller)
//
// The checks of the issue's Verification document in document order, each with what its
// results are compared with and whether a pass of it stands, and every result recorded
// against it from any issue, newest first, each with where its commit stands and whether the
// check's words moved since. Each check names the statements its block serves, as its `serves`
// attribute writes them (docs.CheckBlockOf). An issue with no Verification document has no checks
// and no error.
//
// A check CI proves carries `ci` too, read from GitHub at each open pull request head, or where
// none is open at the final head of the merged one that merged last, and its results are the one
// derived from the run its `ci_check` names at each head (deriveCIResults), each judged as a
// recorded result is. A reader of one result of such a check finds the derived one by its id
// (ci-run:<check run id>). Such a check that names the repository its CI runs in (`ci_repo`) is
// read at the heads of the issue's pull requests in that repository alone, compared without case
// (R3): its open ones there, or where none is open there the one that merged last there. Those
// heads alone are its subjects, no check run of another repository is read for it, and where the
// issue has no pull request there its `ci` is the case no_head and names that repository.
//
// ?at=<commit> replaces what every check is compared with by the one commit the reader names.
// The only reads of GitHub it leaves are for a check CI proves: its check runs, and, where the
// issue has no open pull request, the read of a merged one Dispatch holds no time of merge for
// (fillMergeTimes), which orders the merged heads. The check runs are read at each head of the
// check a read naming no commit selects, and at the named commit too in each repository where it
// heads an open or a merged pull request of the issue (ciHeadsOf), of the check's repository alone
// where it names one in `ci_repo`: the derived result of each is that head's, and stands at the
// named commit only where that commit is the head. Where no pull request is open and Dispatch
// cannot order the merged ones, ciHeadsOf returns before it joins the named commit's heads, so
// Dispatch reads no check run at any head or at the named commit, and every check CI proves of
// those rows answers unread for the case read_failed. The check's `ci` is the read at the first
// head the named commit is, and its pass_stands, not its `ci`, is the verdict at that commit, read
// from every head of the check the commit is (namedCommitStands). Where the commit is none of the
// check's heads, `ci` holds no result there for the case not_derived_at, which names each head the
// check is derived at and no other (ciAt), and where the check's rows hold no open or merged pull
// request head at all, no result for the case no_head (deriveCIResults): either way Dispatch reads
// no check run at that commit.
//
// At a cut the read reads the checks of the Verification document's version then, makes no read
// of GitHub and writes nothing (results_as_of.go), and refuses ?at=.
func (s *server) listCheckResults(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) {
		return
	}
	if refuseResultsCommitAtCut(w, r) {
		return
	}
	at := r.URL.Query().Get("at")
	if at != noCommitNamed && !resultCommitSHA.MatchString(at) {
		writeError(w, r, apicode.InvalidQuery,
			"at must be a commit of 40 lowercase hex characters")
		return
	}
	issueKey := r.PathValue("key")
	if err := s.requireIssueExists(r.Context(), issueKey); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	trees := s.readDisplayTrees(r.Context(), wantsDisplayTrees(r))
	body, _, err := s.readIssueChecks(r.Context(), issueKey, at, trees)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if _, atCut := asof.CutFrom(r.Context()); !atCut {
		answerCompatibilityCurrency(body.Checks, at)
	}
	trees.resolve()
	WriteJSON(w, http.StatusOK, body)
}

// readIssueChecks is the checks of the issue key's Verification document with their results,
// each compared with what its `when` names, or with the one commit at names, as both versions of
// the read answer them, and the reader that compared them, which GET /api/v2/issues/{key}/checks
// asks which kind of nothing a check that compared with nothing met (comparisonReader.repositoryOf).
// An issue with no Verification document answers no check and a nil reader. trees is the
// request's own reader of the checks' trees, nil for a caller that asked for none (checkBlocksIn);
// the caller resolves it. At a cut it reads the checks of the Verification document's version
// then (checkBlocksAtTheCut), reads nothing from GitHub, derives nothing and compares nothing,
// and answers a nil reader (results_as_of.go).
func (s *server) readIssueChecks(ctx context.Context, issueKey, at string, trees *displayTreeReader) (issueCheckResults, *comparisonReader, error) {
	artifact, held, err := s.verificationDocument(ctx, s.deps.Store.Pool, issueKey, "")
	if err != nil {
		return issueCheckResults{}, nil, err
	}
	body := issueCheckResults{Checks: []model.CheckBlock{}, Issue: issueKey, VerificationArtifactID: artifact.ID}
	if !held {
		return body, nil, nil
	}
	_, atCut := asof.CutFrom(ctx)
	var checks []model.CheckBlock
	if atCut {
		checks, err = s.checkBlocksAtTheCut(ctx, artifact, trees)
	} else {
		checks, err = s.checkBlocksOf(ctx, s.deps.Store.Pool, artifact, trees)
	}
	if err != nil {
		return issueCheckResults{}, nil, err
	}
	recorded, err := loadCheckResults(ctx, s.deps.Store.Pool, artifact.ID)
	if err != nil {
		return issueCheckResults{}, nil, err
	}
	retracted, err := loadCheckResultRetractions(ctx, s.deps.Store.Pool, artifact.ID)
	if err != nil {
		return issueCheckResults{}, nil, err
	}
	for index := range checks {
		results := recorded[checks[index].BlockID]
		if results == nil {
			results = []model.CheckResult{}
		}
		for result := range results {
			if retraction, held := retracted[results[result].ID]; held {
				results[result].Retracted = &retraction
			}
		}
		checks[index].Results = results
	}
	// Learn heads before deriving CI, so both reads use the same stored or request-local heads.
	// The reader shares one merge-time fill across the comparison and every CI head. A read at a
	// cut reads nothing from GitHub and derives nothing.
	var reader *comparisonReader
	if !atCut {
		reader = newComparisonReader(ctx, s, at)
		reader.learn(ctx, checks)
		headCI, err := s.deriveCIResults(ctx, reader, issueKey, checks)
		if err != nil {
			return issueCheckResults{}, nil, err
		}
		reader.headCI = headCI
	}
	// Each result's observed text is registered for its tree once no check's results are replaced
	// any more (deriveCIResults), since what is registered is a pointer into the row.
	for index := range checks {
		for result := range checks[index].Results {
			trees.text(&checks[index].Results[result].ObservedTree, checks[index].Results[result].Observed)
		}
	}
	if atCut {
		checksAtTheCut(ctx, checks)
	} else {
		for index := range checks {
			reader.answer(ctx, &checks[index])
		}
	}
	body.Checks = checks
	return body, reader, nil
}

// refusal is every refusal a result's own fields earn, before anything is read. The three counts
// are each a non-negative number check_results keeps in an integer column, so a count past that
// column (fitsIntegerColumn) is refused here, before the query that would fail to encode it.
func (input checkResultInput) refusal() error {
	if strings.TrimSpace(input.Check) == "" {
		return errorf(apicode.ResultInput, "check names the check block the result proves")
	}
	if input.Role != "" && !checkResultRole.MatchString(input.Role) {
		return errorf(apicode.ResultInput,
			"role is optional, and Dispatch records the role that the session holds, not this one. A role this call names is at most 32 characters of a-z and -")
	}
	if input.Verdict != "pass" && input.Verdict != "fail" {
		return errorf(apicode.ResultInput, "verdict is pass or fail")
	}
	if !resultCommitSHA.MatchString(input.Commit) {
		return errorf(apicode.ResultInput, "commit is the 40-character lowercase hex commit the check ran at")
	}
	for _, count := range []struct {
		name  string
		cases int
	}{{"failed", input.Failed}, {"skipped", input.Skipped}, {"excluded", input.Excluded}} {
		if count.cases < 0 || !fitsIntegerColumn(count.cases) {
			return errorf(apicode.ResultInput, "%s counts cases, from 0 to %d", count.name, maxIntegerColumn)
		}
	}
	if input.Verdict == "pass" && (input.Failed > 0 || input.Skipped > 0 || input.Excluded > 0) {
		return errorf(apicode.ResultContradicts,
			"a pass counts no failed, skipped or excluded case; this one counts %d failed, %d skipped and %d excluded",
			input.Failed, input.Skipped, input.Excluded)
	}
	return nil
}

// issuesOpenForResult answers whether the recording issue and the check's issue are open, in
// one query under the owner locks the caller has already taken (lockIssueOwners). It makes no
// refusal of its own for a closed issue, as requireOpenOwnerStatus does: the results route
// decides for itself, since a closed issue takes a result for an after-merge check. An issue
// with no row is the route's 404, which the locks never answer: lockIssueOwners takes an owner's
// lock whether or not a row holds that key.
func issuesOpenForResult(ctx context.Context, tx pgx.Tx, issueKey, checkIssueKey string) (bool, bool, error) {
	open := map[string]bool{}
	rows, err := tx.Query(ctx, `select key, closed_at is null from issues where key = any($1)`,
		[]string{issueKey, checkIssueKey})
	if err != nil {
		return false, false, fmt.Errorf("read whether %s and %s are open: %w", issueKey, checkIssueKey, err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		var isOpen bool
		if err := rows.Scan(&key, &isOpen); err != nil {
			return false, false, fmt.Errorf("read whether %s and %s are open: %w", issueKey, checkIssueKey, err)
		}
		open[key] = isOpen
	}
	if err := rows.Err(); err != nil {
		return false, false, fmt.Errorf("read whether %s and %s are open: %w", issueKey, checkIssueKey, err)
	}
	recording, held := open[issueKey]
	if !held {
		return false, false, errorf(apicode.NotFound, "issue not found")
	}
	check, held := open[checkIssueKey]
	if !held {
		return false, false, errorf(apicode.NotFound, "issue not found")
	}
	return recording, check, nil
}

// requireIssueExists is the read route's 404 for an issue nobody has.
func (s *server) requireIssueExists(ctx context.Context, key string) error {
	if s.deps.Store == nil || s.deps.Store.Pool == nil {
		return errorf(apicode.DatabaseUnavailable, "database unavailable")
	}
	var exists bool
	if err := s.deps.Store.Pool.QueryRow(ctx, `select true from issues where key = $1`, key).Scan(&exists); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errorf(apicode.NotFound, "issue not found")
		}
		return fmt.Errorf("read issue %s: %w", key, err)
	}
	return nil
}

// verificationDocument is one issue's Verification document and whether it has one. slug, when
// it is not "", holds the answer to the document filed under it, which is how a canonical block
// reference names one. A row whose role is null answers to its slug alone: a document the
// release before this one created during the rolling deploy carries no role until the next
// version written under its row repairs it (documentRole), and the slug is meanwhile the only
// thing that says what the document is. Every reader of an issue's Verification document in
// this package goes through here — the results routes, the check resolver and the approval
// request's second document.
func (s *server) verificationDocument(ctx context.Context, q queryer, issueKey, slug string) (model.Artifact, bool, error) {
	artifact, err := docs.ScanArtifact(q.QueryRow(ctx, `
		select `+docs.ArtifactColumns+` from artifacts
		where issue_key = $1 and `+verificationRolePredicate+` and ($2 = '' or slug = $2)
		limit 1
	`, issueKey, slug))
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Artifact{}, false, nil
	}
	if err != nil {
		return model.Artifact{}, false, fmt.Errorf("read the Verification document of %s: %w", issueKey, err)
	}
	return artifact, true, nil
}

func unknownCheck(value string) error {
	return errorf(apicode.UnknownCheck,
		"%s is no check of this issue's Verification document or of one above it", value)
}

// indexedCheckBlock reads, under whatever locks its caller holds, what document_blocks holds for
// one check block: the version its words last changed in and their digest. A block the index no
// longer holds is no check any more. It reads and returns what it found; whether that still
// agrees with the resolution in hand is the locked half's judgement
// (recordResultUnderOwnerLocks), which compares the pair.
//
// The digest is document_blocks.text_sha256, the sha256 of the block's whole markdown as the
// index writes it (refs.BlockTextSum over markdown[From:To]), its opening line and that line's
// attributes included, so a check reworded from before_merge to after_merge, or given a
// ci_check, carries a digest of its own. The version is changed_version, which every version that
// changes the block's text moves, one that restores words an earlier version replaced included.
//
// Both are compared against the resolution's, though it is the version that catches every
// rewording, since changed_version moves on each of them. The digest is the backstop for a
// block whose text the index rewrote without that number moving, which no writer does today:
// refs.BlockIndexing.Queue writes both in one upsert. The two are read in one statement, so the
// pair costs the same read as either of them.
//
// Neither is a read of the live document, which never happens under these locks: that read is
// the slow one to hold the two issues' owner locks across (lockIssueOwners), since a document
// version landing between the resolve and the lock is exactly what leaves the read cache cold
// (docs/read_cache.go), so the one case it would answer differently is the one it would answer
// slowest in. The redo reads the words, with every lock given back
// (recordResultWithFreshWords).
func indexedCheckBlock(ctx context.Context, q queryer, check checkBlockRef, named string) (indexedCheck, error) {
	var indexed indexedCheck
	err := q.QueryRow(ctx, `
		select changed_version, text_sha256 from document_blocks
		where artifact_id = $1::uuid and block_id = $2 and type = 'check'
	`, check.ArtifactID, check.BlockID).Scan(&indexed.Version, &indexed.SHA256)
	if errors.Is(err, pgx.ErrNoRows) {
		return indexedCheck{}, unknownCheck(named)
	}
	if err != nil {
		return indexedCheck{}, fmt.Errorf("read the check %s of document %s: %w", check.BlockID, check.ArtifactID, err)
	}
	return indexed, nil
}

// checkBlockAttributes reads the attributes of one check block out of the live document. The
// index holds a block's type and digest but not its attributes, so the document itself is the one
// place they are written.
func (s *server) checkBlockAttributes(ctx context.Context, artifactID, blockID string) (docs.CheckAttributes, error) {
	// The index holds the block, so the live document has it too unless a write landed between
	// the two reads; such a block carries the schema's defaults alone, `when` before_merge.
	attributes := docs.CheckAttributes{When: docs.CheckWhenBeforeMerge}
	err := s.typedBlocksIn(ctx, artifactID, "check", false, func(node *pmdoc.Node, id string, _ typedBlockTree) {
		if id == blockID {
			attributes = docs.CheckAttributesOf(node)
		}
	})
	if err != nil {
		return docs.CheckAttributes{}, err
	}
	return attributes, nil
}

// validCICheck reports whether check, a block the results read loaded with its results, is one
// CI proves: it carries ci_check and keeps the four rules of such a check, the three of
// docs.CICheckRule and that no result is recorded against it, which holdsRecordedResult answers
// from the rows the read loaded. Only such a check is CI's to the results routes; any other is
// an ordinary check, whatever its ci_check says.
func validCICheck(check model.CheckBlock, holdsRecordedResult bool) bool {
	attributes := docs.CheckAttributesOfBlock(check)
	return docs.CarriesCICheck(attributes) && docs.CICheckRule(attributes) == "" && !holdsRecordedResult
}

// refuseCheckProvedByCI refuses a result against a check CI proves (docs.CICheckRuleIn): 409
// CHECK_PROVED_BY_CI, naming the block and the check run that answers for it. Whether a result
// is recorded against the block is read through q, the pool before the transaction opens and the
// transaction itself under the locks, and only for a check that would otherwise be CI's.
func refuseCheckProvedByCI(ctx context.Context, q queryer, check resolvedCheck) error {
	if !docs.CarriesCICheck(check.Attributes) {
		return nil
	}
	rule, err := docs.CICheckRuleIn(ctx, q, check.ArtifactID, check.BlockID, check.Attributes)
	if err != nil || rule != "" {
		return err
	}
	return errorf(apicode.CheckProvedByCI,
		"check %s is proved by CI run %q: dispatch results reads its result from that run, and no role records one",
		check.BlockID, check.Attributes.CICheck)
}

// checkBlocksIn is every `check` block of one document, in document order, with its attributes
// and the references its `serves` attribute names (docs.CheckBlockOf), and its words
// (typedBlocksIn). trees is the request's own reader, nil for a caller that asked for no tree:
// each check registers with it, as its text_tree, the markdown typedBlocksIn reads the block's
// tree from with the footnotes the block calls that the document defines outside it
// (registerBlockTree, the rule GET /api/v1/reference-targets and GET /api/v2/reference-targets
// read the same block by), once the slice has stopped growing, since what is registered is a
// pointer into the row.
func (s *server) checkBlocksIn(ctx context.Context, artifactID string, trees *displayTreeReader) ([]model.CheckBlock, error) {
	markdown, texts, err := s.typedBlockMarkdown(ctx, artifactID, "check", trees != nil)
	if err != nil {
		return nil, err
	}
	return checkBlocksOfRendering(artifactID, markdown, texts, trees)
}

// addressChecks fills in each of checks, the check blocks of artifact, its issue and its
// reference.
func addressChecks(checks []model.CheckBlock, artifact model.Artifact) {
	issueKey := ""
	if artifact.IssueKey != nil {
		issueKey = *artifact.IssueKey
	}
	for index := range checks {
		checks[index].IssueKey = issueKey
		checks[index].Ref, _ = text.FormatBlockRef(text.Ref{
			Kind: "block", IssueKey: issueKey, ID: artifact.Slug, Block: checks[index].BlockID,
		})
	}
}

// blockWords is a block's text as a reader sees it: every text node under it, joined by single
// blanks. A markdown link keeps its text and loses only its target, which is a mark's attribute
// and no text at all, so `[the link text](https://example.com)` reads `the link text`; a word
// that writes a URL with a scheme outside every dispatch:// address in it (holdsURL) - a bare URL,
// an autolink to one - is dropped wherever it stands, so a check's text and a requirement's carry
// no link target and no host. A dispatch:// address names an item of this Dispatch and no host,
// so it stays as written, bare or as an autolink's words. A sentence that names an issue still
// names it in the check text printed by `dispatch results` and in the Spec tab's requirement text.
// Dispatch reads the markdown as GFM does, so a bare `www.` address is link text and stays, as a
// host written with neither a scheme nor `www.`, such as `example.com/logs`, does
// (TestALineKeepsAPublicHostWithNoSchemeAsTheParseLeavesIt). It is a check's or a requirement's
// `text`, and the line of a check CI proves keeps a check's words by lineWords (ciVerdictLine),
// which drops a dispatch:// address too. blockContent is the same block with every link target
// and reference kept.
func blockWords(node *pmdoc.Node) string {
	var words []string
	pmdoc.Walk(node, func(child *pmdoc.Node) bool {
		if child.Type != "text" || child.Text == "" {
			return true
		}
		for _, word := range strings.Fields(child.Text) {
			if holdsURL(word) {
				continue
			}
			words = append(words, word)
		}
		return true
	})
	return strings.Join(words, " ")
}

// holdsURL reports whether word holds `://` (holdsLink) anywhere but at the scheme of each
// dispatch:// address in it, where text reads one (text.DispatchSpans): a URL written with a
// scheme and a host, which blockWords drops, whether it stands beside an address or runs on inside
// one's span, as `dispatch://CORE-1,https://example.com/x` does. The bare Dispatch scheme is
// prose, not an external URL.
func holdsURL(word string) bool {
	if !holdsLink(word) {
		return false
	}
	const scheme = "dispatch://"
	if strings.Trim(word, "\"'()[]{}<>`,.;!?") == scheme {
		return false
	}
	at := 0
	for _, span := range text.DispatchSpans(word) {
		if holdsLink(word[at:span[0]]) || holdsLink(word[span[0]+len(scheme):span[1]]) {
			return true
		}
		at = span[1]
	}
	return holdsLink(word[at:])
}

// holdsLink reports whether a word holds `://`, which a dispatch:// reference and every URL written
// with a scheme and a host carry; a link written another way, such as GitHub's `www.` autolink,
// holds none. lineWords drops such a word by this rule, and blockWords each such word holdsURL
// finds beside its dispatch:// addresses.
func holdsLink(word string) bool {
	return strings.Contains(word, "://")
}

// lineWords is the rule a pull-request body line keeps the words of a text by: the reading a
// recorded result's line carries (checkResultLine) and the check's words a CI result's line
// carries (ciVerdictLine). The line is written into a pull request unchanged, and a pull request
// can be public, so it keeps only a plain word (plainWord), and drops every word that holds `://`
// (holdsLink), a private host (privateHost, tailnetHost), a host of this Dispatch's own, or an
// issue key of a project this Dispatch holds. No line is stored: each is written when the record,
// its dry run or the results read answers it, by the projects Dispatch holds then.
type lineWords struct {
	// issueKey matches a word holding an issue key of a project this Dispatch holds; nil when it
	// holds no project (lineWordsFor).
	issueKey *regexp.Regexp
	// hosts are the host names of this Dispatch's own origins in lower case (text.Origins.Hosts:
	// DISPATCH_SERVER_URL's and each of DISPATCH_SERVED_ORIGINS' and DISPATCH_FORMER_ORIGINS'), so
	// a link to any of them written without its scheme is dropped too; none when no origin is
	// configured.
	hosts []string
	// punctuation is the punctuation a plain word may hold: plainPunctuation, which lineWordsFor
	// sets, and which a test widens by one rune to show its property can fail.
	punctuation string
}

// plainPunctuation is the punctuation a word of a pull-request body line may hold besides visible
// letters and digits (plainWord).
// Runes: . , ; : ! ? ' " - + ( ) /
// The line drops whole every word that holds any other rune: every other ASCII punctuation mark
// and symbol (`*`, `_` and `~` for emphasis and strikethrough, where `_X_` at a word's edge hides
// where a key ends; the backtick; `<` and `>` for HTML tags and comments; `[` and `]` for links;
// `\` for escapes; `&` for character references; `$` for math; `@` and `#` for mentions and
// references; and the rest), every Unicode punctuation mark and symbol (dashes and quotation marks
// among them), every combining mark, every number that is no decimal digit (superscripts,
// fractions, Roman numerals), every default-ignorable code point (the zero-width space, variation
// selectors and the Hangul filler letters among them), every control code point that is no white
// space (white space ends a word), and every private-use and unassigned code point. Many of these
// can split, join, hide or forge a key or a host once GitHub renders the line, which one word read
// alone cannot see; rather than list which, the rule allows these few runes and nothing else, which
// closes that class.
// Three look-alikes pass by design: a letter or digit of another script that looks like a Latin
// letter or digit, such as Cyrillic `А` in `АСМЕ-12`; a letter that looks like the key's `-`, such
// as the prolonged sound mark `ー` in `ACMEー12`; and GitHub's `:name:` emoji shortcodes, such as
// `:one:`, a picture that can look like a digit. None is made of the characters of a key.
// Excluding the letters and digits of other scripts would break international text, and excluding
// `:` would drop from the line every word of ordinary prose that ends in `:`.
// The cost is that a word such as `Vec<u8>`, `$PATH`, `ENVOY_TOKEN`, `a->b` or `it’s` leaves the
// line, while the record keeps the whole reading.
const plainPunctuation = `.,;:!?'"-+()/`

// plainWord reports whether every rune of word is a visible letter, a digit or one of
// punctuation. A letter that is a default-ignorable code point, such as the Hangul fillers
// U+115F, U+1160, U+3164 and U+FFA0, which render as nothing, is no plain letter: it could sit
// inside a key unseen.
func plainWord(word, punctuation string) bool {
	for _, r := range word {
		letter := unicode.IsLetter(r) &&
			!unicode.In(r, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector, unicode.Cf)
		if !letter && !unicode.IsDigit(r) && !strings.ContainsRune(punctuation, r) {
			return false
		}
	}
	return true
}

// privateHost and tailnetHost are the two host rules of .github/scripts/check-private-names.sh,
// read in any case as that script reads them: a host below `.internal.`, and a Tailscale MagicDNS
// host, a DNS label then `.ts.net` with no ASCII letter or digit after it. privateHost also takes
// a host that ends in `.internal` with no ASCII letter or digit after it (a full stop, a
// parenthesis or a hyphen included). Both read case-insensitively, so the Kelvin sign U+212A and
// the long s U+017F, which fold to `k` and `s`, count as letters after a host too, while `é` does
// not. privateHost's trailing `.internal` is what the script refuses only in a pull request's own
// text (check-pr-text.sh turns it on there), where it still lets metadata.google.internal and
// host.docker.internal pass: over the whole repository it reads no such ending, since those names
// are well known and not private there. The line is pasted into public text with no reader in
// between, so it is stricter than either on purpose. The line drops every word holding one,
// written without a scheme too, the two well-known names and the script's reserved example hosts
// with them, since no line needs such a host.
var (
	privateHost = regexp.MustCompile(`(?i)[[:alnum:]-]+[.]internal([^[:alnum:]]|$)`)
	tailnetHost = regexp.MustCompile(`(?i)[[:alnum:]-]+[.]ts[.]net([^[:alnum:]]|$)`)
)

// readLineWords is lineWords for every project q reads and for this Dispatch's own origins.
func (s *server) readLineWords(ctx context.Context, q queryer) (lineWords, error) {
	rows, err := q.Query(ctx, `select key from projects`)
	if err != nil {
		return lineWords{}, err
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return lineWords{}, err
	}
	return lineWordsFor(keys, s.deps.Origins), nil
}

// lineWordsFor is lineWords for the projects keys names and the Dispatch at origins. A word
// holds an issue key where one of those keys stands in it, in any case, at the word's start or
// after a character that is neither a letter nor a digit, followed by `-` and a number that ends
// there: at the word's end, or before a character that is neither a letter, a digit, nor a `.`
// that a digit follows. So `ACME-12's`, `(ACME-12)`, `fix/acme-12-lines` and
// `legion-acme-acme-12-tester` hold ACME-12, and the lower case is caught because branch names and
// role tokens spell a key so. `UTF-8`, `SHA-256`, `x86-64` and `TEST-1` hold no key while no
// project bears that name, and `kernel-6.8` holds none even where a project KERNEL exists, since a
// number running on into a decimal part is a version. A shape alone, such as [A-Z]+-[0-9]+, would
// drop UTF-8 and SHA-256 too, which is why the keys are the projects Dispatch holds.
func lineWordsFor(keys []string, origins text.Origins) lineWords {
	words := lineWords{punctuation: plainPunctuation, hosts: origins.Hosts()}
	if len(keys) == 0 {
		return words
	}
	quoted := make([]string, len(keys))
	for index, key := range keys {
		quoted[index] = regexp.QuoteMeta(key)
	}
	words.issueKey = regexp.MustCompile(`(?i)(?:^|[^\p{L}\p{N}])(?:` + strings.Join(quoted, "|") +
		`)-[0-9]+(?:$|[^\p{L}\p{N}.]|\.(?:$|[^0-9]))`)
	return words
}

// drops reports whether the line leaves word out: when it is not a plain word (plainWord), or
// when the word as written, or as NFKC reads it (fullwidth and mathematical letters as their
// plain forms), holds what the line never carries.
func (w lineWords) drops(word string) bool {
	return !plainWord(word, w.punctuation) || w.holds(word) || w.holds(norm.NFKC.String(word))
}

// holds reports whether word holds `://`, a private host, a host of this Dispatch's own or an
// issue key of a project this Dispatch holds.
func (w lineWords) holds(word string) bool {
	return holdsLink(word) || privateHost.MatchString(word) || tailnetHost.MatchString(word) ||
		w.holdsHost(word) || (w.issueKey != nil && w.issueKey.MatchString(word))
}

// holdsHost reports whether word holds a host of this Dispatch's own, in any case: none with no
// hosts, so the word is lowered only where one can match.
func (w lineWords) holdsHost(word string) bool {
	if len(w.hosts) == 0 {
		return false
	}
	lower := strings.ToLower(word)
	return slices.ContainsFunc(w.hosts, func(host string) bool { return host != "" && strings.Contains(lower, host) })
}

// keep is text's words joined by single blanks, less every word the line drops.
func (w lineWords) keep(text string) string {
	return w.keepThrough(text, math.MaxInt)
}

// keepThrough is keep stopped once what it has kept is longer than budget runes. cut reads no more
// of a text than that (text.HeadWords reads its first budget runes and whether there are more), so
// a word past that point can change no line, and judging it would cost work that grows with the
// text and changes nothing.
func (w lineWords) keepThrough(text string, budget int) string {
	var kept strings.Builder
	runes := 0
	for word := range strings.FieldsSeq(text) {
		if runes > budget {
			break
		}
		if w.drops(word) {
			continue
		}
		if kept.Len() > 0 {
			kept.WriteByte(' ')
			runes++
		}
		kept.WriteString(word)
		runes += utf8.RuneCountInString(word)
	}
	return kept.String()
}

// blockContent is a typed block's own content as markdown: what stands between its opening line
// and its closing one, rendered from node as a document of its own, so neither the directive's
// line nor its attributes are in it and every link and every dispatch:// reference is. Its one
// use is the content typedBlocksIn hands visit for a block the document's read gives no byte
// range for. That is every block of a document whose read with blocks failed, which
// typedBlockMarkdown then reads with Text alone and gives no text for any block. Every other
// typed block's content is cut from its stored text (blockTextContent). node comes from the
// parse of the document's live rendering, which writes every typed block's id, so this
// rendering writes no id that the document does not hold. A block holding nothing has no
// content and so no tree; one whose content cannot be rendered apart from its document is logged
// and has none either, since the read's other fields do not depend on it.
func blockContent(node *pmdoc.Node) string {
	if len(node.Children) == 0 {
		return ""
	}
	markdown, err := pmdoc.Render(&pmdoc.Node{Type: "doc", Children: node.Children})
	if err != nil {
		id, _ := node.Attrs[pmdoc.BlockIDAttr].(string)
		slog.Warn("dispatch: render a typed block's content for its tree", "type", node.Type, "block", id, "error", err)
		return ""
	}
	return markdown
}

// checkResultLine is the pull-request body line one recorded result implies. Dispatch writes it
// rather than each caller, so every writer writes one grammar. Its reading carries no word
// holding `://` (holdsLink), no private or Dispatch host, no word that is not plain but for the
// ellipsis that marks a cut, and no word holding an issue key of a project Dispatch holds as
// lineWordsFor reads one (lineWords). A public host written as `www.` and a domain, which GitHub
// renders as a link, is kept, and the check's block id and the role are printed as written.
//
// The tail is the reading the role recorded (Observed) and not the check's own words, which
// every reader of the pull request can read on the issue and which a pass and a fail would
// carry alike: the line's whole purpose is to say what was seen. What words keeps of a reading
// is cut, when it is longer than the budget, and marked with an ellipsis, so a reader can tell a
// cut line from a short one; the cut falls at a word boundary where the budget's first runes hold
// one (cut). A result with no reading says so, since a line that simply stopped after the role
// would read as a reading nobody recorded, and a reading of which nothing is left after the cut
// says that, whether words kept nothing of it or the cut's second judging dropped what it kept.
//
// A result stored with no role (Role "") reads "recorded with no role of the issue" in place of
// "recorded by <role>", which is true for a session that holds no role, for a session whose
// credential does not prove it on a proven-sessions project, and for a person. The line names
// neither the session nor the issue: the issue's key is a word the reading leaves out, for the
// reason the reading does.
func checkResultLine(check resolvedCheck, result model.CheckResult, words lineWords) string {
	recorder := "by " + result.Role
	if result.Role == "" {
		recorder = "with no role of the issue"
	}
	line := fmt.Sprintf("- Check %s (%s): %s at %s, recorded %s.",
		check.BlockID, check.Attributes.When, result.Verdict, result.CommitSHA, recorder)
	if strings.TrimSpace(result.Observed) == "" {
		return line + " The role recorded no reading."
	}
	tail := words.cut(words.keepThrough(result.Observed, checkResultReadingRunes))
	if tail == "" {
		return line + " The reading holds only words this line leaves out."
	}
	return line + " " + tail
}

// cut is kept, the words w kept of a text, cut at a word boundary to checkResultReadingRunes with
// an ellipsis where it was cut, so a reader can tell a cut line from a short one
// (text.HeadWords). HeadWords cuts inside a word when the budget's first runes hold no blank, and
// what it keeps of that word can hold a key the whole word did not (`ACME-12xyz` cut to
// `ACME-12`), so a cut text is kept by w once more. cut is empty when nothing is left: when kept
// is, or when w keeps nothing of the cut text, so a caller decides that nothing is left from what
// cut answers and never prints a bare ellipsis.
func (w lineWords) cut(kept string) string {
	head, cut := text.HeadWords(kept, checkResultReadingRunes)
	if !cut {
		return head
	}
	if head = w.keep(head); head == "" {
		return ""
	}
	return head + "…"
}

// sessionOf is the session a result was recorded by, empty for a person's.
func sessionOf(actor model.Actor) string {
	if actor.Kind == "session" {
		return actor.ID
	}
	return ""
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

// refuseResultScreenshots holds a result's screenshots to image documents of the recording
// issue or of the check's issue, named by their dispatch:// reference.
func (s *server) refuseResultScreenshots(ctx context.Context, q queryer, issueKey, checkIssueKey string, screenshots []string) error {
	for _, screenshot := range screenshots {
		ref, ok := text.ParseRef(screenshot, text.Origins{})
		if !ok || ref.Kind != "artifact" || ref.IssueKey == "" ||
			(ref.IssueKey != issueKey && ref.IssueKey != checkIssueKey) {
			return errorf(apicode.ResultInput,
				"screenshot %q names no image document of %s or %s", screenshot, issueKey, checkIssueKey)
		}
		var found bool
		err := q.QueryRow(ctx, `
			select true from artifacts where issue_key = $1 and slug = $2 and kind = 'image'
		`, ref.IssueKey, ref.ID).Scan(&found)
		if errors.Is(err, pgx.ErrNoRows) {
			return errorf(apicode.ResultInput,
				"screenshot %q names no image document of %s or %s", screenshot, issueKey, checkIssueKey)
		}
		if err != nil {
			return fmt.Errorf("read screenshot %q: %w", screenshot, err)
		}
	}
	return nil
}

// readThroughPullRequests teaches Dispatch the pull requests GitHub names for a result's
// commit when that commit is the head of none it already knows for the check's issue, so a
// result recorded at the head of a pull request no event has reached Dispatch for stands at
// that head at once. It asks about the check's own issue and reads through repo, the one the
// commit is taken to be of: the linked repository refuseUnknownCommit answered before the write
// (results_linked.go), and else the repository the check's issue resolves to. So the pull
// request of a linked repository is learned from that repository, not from the one the issue
// resolves to, which does not hold the commit. A nil repo — a deployment with no App key, an
// issue resolving to no repository, or a resolve that failed — leaves nothing to read through,
// and it is answered before the database is read, since no head this read found could be used.
//
// It never fails the record: the row is written, and a head Dispatch could not learn leaves
// the result read exactly as it would have been without the call.
func (s *server) readThroughPullRequests(ctx context.Context, checkIssueKey, sha string, repo *string) {
	if repo == nil || s.deps.Store == nil || s.deps.Store.Pool == nil {
		return
	}
	known, err := s.deps.Attributor.HeadAttributedTo(ctx, s.deps.Store.Pool, checkIssueKey, sha)
	if err != nil {
		slog.Warn("dispatch: read the pull request heads of a recorded result", "issue", checkIssueKey, "error", err)
		return
	}
	if known {
		return
	}
	if _, _, err := s.deps.Attributor.ReadThroughCommitPulls(
		ctx, s.deps.Store.Pool, s.deps.GitHub, s.deps.Events, *repo, sha, time.Now()); err != nil {
		slog.Info("dispatch: GitHub named no pull request for a recorded result's commit",
			"repo", *repo, "commit", sha, "error", err)
	}
}
