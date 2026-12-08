package api

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/sjawhar/envoy/githubrate"
	"github.com/sjawhar/legion/daemon/internal/appauth"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/credential"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/githubrest"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store/storetext"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// HandoffCompleteRequest completes a phase, reports a production check's look when
// CheckOpenedAt names that check, or reports a retro Legion runs as a task of no phase, after an
// issue's close or beside its merge, when the caller's claim serves that retro (answerCompletion).
// No state makes a call a check report: only CheckOpenedAt does. A phase with a handoff
// (planning, implementing, testing, reviewing; phase.Handoff) ends with a handoff record on the Dispatch
// issue, which the worker writes with `dispatch handoff-write` under its own session, and its
// completion names it: HandoffID and HandoffVersion, which the `legion` tool's handoff_complete
// reads as the newest record of the phase before posting. The daemon reads that record back from
// Dispatch and holds it to the issue, the phase's word, the version and the claim's session
// (handoffRecord); it reads no body, which is the next role's to read. Commit is the commit the
// completion is of: for the planner, the implementer's implementing round, the tester and the
// reviewer the head the handoff record names, the commit their work was done against, which the
// `legion` tool reads out of the record's body and, for the implementer, holds to be its pushed
// @- on legion/<issue>@origin; the commit the implementer stands on for retro; and the commit the
// merger's own completion stands on. The entry fence reads it against the head the record holds
// (intake.BehindEntryClause). The workflow refuses a record the role already named for its previous
// phase (HANDOFF_NOT_NEW). The implementer's completion of implementing is also held to an open
// pull request on its branch at its commit, or a merged one recorded (implementationPullRequest:
// HANDOFF_NO_PULL_REQUEST). A check report carries no commit and no record (nothing was pushed or
// written) and a Verdict of pass, pending or fail; a tester's completion a Verdict of pass or fail.
// WakeAt is the check report's alone: on a pending it is when the checking agent asks to be woken
// for its next look, which no other verdict and no phase completion carries (checkReport). It is a
// pointer so that a report naming no time is told from one naming a time at all: with the field
// left out it decodes to nil, and a pending of it is refused (CHECK_WAKE_REQUIRED). A time on the
// wire is a named time whatever it reads — `"0001-01-01T00:00:00Z"` decodes to a non-nil pointer
// and passes that refusal — and the workflow moves a time already past out to the wake floor, a
// minute from now (workflow.CheckWakeFloor), so such a report starts the next look a minute on.
// PlanRating and PlanReason are the rating of the plan the issue ran, which the completion that
// ends the retro carries and no other completion does (PlanRatingContract). Both are pointers for
// the reason WakeAt is: a completion naming no rating is told from one naming 0, which is refused
// as outside 1 to 5, and a completion naming no reason from one naming "", which with a rating is
// refused as blank, so a completion that names either member with a value is held to the rule of
// the rating.
// A member written null reads as left out, since encoding/json decodes null into a pointer as nil;
// the contract's LegionHandoffCompleteRequest, which the plugins' daemon client
// (packages/pi-shared/src/daemon-client.ts) parses each completion with, refuses null, so no
// plugin sends one. ReturnTo is the step of the issue's running task that a failed
// step names as the one its task returns to, by its place in the task, 1 for its first: only
// a tester's completion with the verdict fail names one (returnToRefusal), and it is a pointer for
// the reason PlanRating is, so a completion naming 0 is refused rather than read as naming none.
// Which step it may name is the workflow's to judge against the task's steps (RETURN_REFUSED).
type HandoffCompleteRequest struct {
	GrantID        string     `json:"grantId"`
	Summary        string     `json:"summary"`
	Verdict        string     `json:"verdict"`
	Commit         string     `json:"commit,omitempty"`
	HandoffID      string     `json:"handoffId,omitempty"`
	HandoffVersion int        `json:"handoffVersion,omitempty"`
	WakeAt         *time.Time `json:"wakeAt,omitempty"`
	CheckOpenedAt  *time.Time `json:"checkOpenedAt,omitempty"`
	// LookID is the check report's alone: the secret id of the look the report is of
	// (record.ProductionCheck.LookID), which only that look's task gives the checking role, as
	// look_id. The route takes the report's look from it and never from the turn the claim is in:
	// a report whose id is not the current look's records nothing (checkReport), and a phase
	// completion that gives one is refused (CHECK_LOOK_ID_UNEXPECTED).
	LookID     string  `json:"lookId,omitempty"`
	PlanRating *int    `json:"planRating,omitempty"`
	PlanReason *string `json:"planReason,omitempty"`
	ReturnTo   *int    `json:"returnTo,omitempty"`
	// Ready is read only so that the body of a plugin below contract 86 is read: such a plugin
	// sends `ready` on every call, and readBody refuses a member no field names. What each value
	// means is the sentence of the field's row in requests.go's AcceptedByName.
	Ready *bool `json:"ready,omitempty"`
}

// readyRetired is the refusal of a completion that sends `ready: true`. Accepting it would change
// what the call means: at 85 it armed the daemon's merge, and on this daemon nothing would merge.
const readyRetired = "this completion sends ready: true, which at contract 85 and below armed the daemon's merge of the pull request. " +
	"No daemon at contract 86 or later acts on READY: the merger merges the pull request itself, and the daemon closes " +
	"the issue when it reads that merge. Nothing was recorded. Merge the pull request, then complete again without ready"

// HandoffCompleteResponse confirms that the completion fact committed. It carries nothing: the
// daemon merges nothing and reads no head, so no completion has anything to answer with.
type HandoffCompleteResponse struct{}

// handoffComplete is the completion route: it answers the call (answerCompletion) and writes one
// line in the daemon's log for that answer, `api: handoff completion answered`, naming the issue,
// the role and the claim of the grant the call redeemed (empty for a call refused before it
// redeemed one), the record and the commit the call named, and the status and the refusal code
// it was answered with. Every return of answerCompletion writes its answer through the one
// completionAnswer, so every answer is one line and one call is one line: a client's retry is a
// line of its own, which is how a reader of the log counts the requests one tool call made. The
// status is the first one the answer's WriteHeader named, or net/http's 200 when it named none.
// The code is the one writeFailure, which writes every coded refusal of this route, tells the
// writer as it writes the refusal (refusalNoter); it is "" for a success and for a refusal that
// carries none, an undecodable body's (refuseBadBody). Nothing reads the answer's body back.
func (s *server) handoffComplete(w http.ResponseWriter, r *http.Request) {
	answer := &completionAnswer{ResponseWriter: w}
	grant, req := s.answerCompletion(answer, r)
	s.log.Info("api: handoff completion answered", "issue", grant.Issue, "role", grant.Role, "claim", grant.Claim,
		"handoffId", req.HandoffID, "handoffVersion", req.HandoffVersion, "commit", req.Commit,
		"status", answer.answered(), "code", answer.code)
}

// completionAnswer is the writer answerCompletion answers through: it keeps the first status
// written and the code writeFailure tells it of the refusal it writes (noteRefusal), which the
// route's line names. It has no Write of its own, so the body goes to the wrapped writer as
// writeAnswerFrom wrote it, under the Content-Type writeAnswerFrom set.
type completionAnswer struct {
	http.ResponseWriter
	status int
	code   string
}

func (a *completionAnswer) WriteHeader(status int) {
	if a.status == 0 {
		a.status = status
	}
	a.ResponseWriter.WriteHeader(status)
}

// noteRefusal is writeFailure telling the answer the code (Failure.Code) of the refusal it writes.
func (a *completionAnswer) noteRefusal(code string) {
	a.code = code
}

// answered is the status the answer went out with: the first WriteHeader named, and
// http.StatusOK, which net/http sends, when none was named.
func (a *completionAnswer) answered() int {
	if a.status == 0 {
		return http.StatusOK
	}
	return a.status
}

// answerCompletion records a phase completion, a check report when CheckOpenedAt is present, or
// the report of a retro Legion runs as a task of no phase (retroReport): the retro after an
// issue's close, or the retro beside the merge. The grant and issue are read first. On the check
// path, the named open check, its role and the look id are held before any fact is applied
// (checkReport): the report's look is the look its id names, and nothing of the claim — what it
// serves, what it holds, whether a turn confirmed it — decides it. A completion that names no
// check and gives a look id, which only a check report gives, is refused
// (CHECK_LOOK_ID_UNEXPECTED). A completion that names no check is the retro's report when the
// caller's own live assignment is the task of that retro (supervise.Claim.ServingRetro, or the
// retro's own turn that was running at the close: servedRetroRun), since no field of the request
// names that retro, unless it carries no rating once the record holds that retro's own report
// (retroReportRecorded); otherwise it is a phase completion. On the phase path, the claim
// supplies the run and entry, never the meaning of the call. The phase completion is held to its
// commit, handoff record, role's verdict and entry (intake.EntryFence); the engine takes a late
// report only where this run's role actually started its step (workflow's ranUnreported). A
// completion that names no check from a claim that serves a look of an issue in verifying is the
// look's report without its check: CHECK_LOOK_NOT_SERVED, before any fact, whatever commit it
// carries, since only the checking role's claim serves a look and a merger's owed completion
// serves none. A completion of a done issue, which runs no phase, that names no check and is no
// retro's report is none of the three: CHECK_LOOK_NOT_SERVED, naming whose report the issue
// takes (doneNotServed).
func (s *server) answerCompletion(w http.ResponseWriter, r *http.Request) (grant credential.Grant, req HandoffCompleteRequest) {
	if !s.readBody(w, r, &req, s.redeemIdentityCheck) || !s.requireFailureFields(w, r, field{"grantId", req.GrantID}, field{"summary", req.Summary}) {
		return
	}
	grant, ok := s.redeem(w, r, req.GrantID)
	if !ok {
		return
	}
	if grant.Controller {
		s.writeFailure(w, r, http.StatusForbidden, "GRANT_INVALID", "grant is unavailable")
		return
	}
	if req.Ready != nil && *req.Ready {
		s.writeFailure(w, r, http.StatusBadRequest, "READY_RETIRED", readyRetired)
		return
	}
	if s.pool == nil || s.records == nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "FACTS_UNAVAILABLE", "fact intake is unavailable")
		return
	}
	machine, running := s.supervisor.Machine(grant.Claim)
	if !running {
		s.writeFailure(w, r, http.StatusConflict, "HANDOFF_NO_CLAIM", "the daemon supervises no claim for this grant")
		return
	}
	position, err := s.handoffPosition(r.Context(), grant.Issue, grant.Role, grant.Claim, req.CheckOpenedAt)
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read the issue record")
		return
	}
	issue := position.issue
	if issue == nil {
		s.writeFailure(w, r, http.StatusNotFound, "ISSUE_NOT_FOUND", "issue is not recorded")
		return
	}
	// Only the request field chooses the check route. A check report reads nothing of the claim:
	// its look id names its look (checkReport).
	if req.CheckOpenedAt != nil {
		s.checkReport(w, r, grant, position.check, position.newestOpenCheck, req)
		return
	}
	// A look id is a check report's alone, as a wake is (CHECK_WAKE_UNEXPECTED, below): it names
	// the look a report is of, and a phase completion reports on no look. It is refused before the
	// done issue's refusal, so a done issue's completion that gives a look id and no checkOpenedAt
	// is answered with this code, and before any fact, so nothing is recorded and the same call
	// without the field, or a check report that names its check, is taken. The answer holds no
	// look id: it never echoes the one the call gave.
	if req.LookID != "" {
		s.writeFailure(w, r, http.StatusBadRequest, "CHECK_LOOK_ID_UNEXPECTED", fmt.Sprintf(
			"This completion of %s gives lookId and no checkOpenedAt. Only the report of a production check's look gives a look id, and that report also gives checkOpenedAt. Nothing was recorded. %s A phase completion gives neither.",
			grant.Issue, intake.LookIDRule))
		return
	}
	// One claim snapshot supplies the served retro, and the run and entry of a phase completion:
	// two reads could straddle a delivery's confirmation. The retro the claim serves chooses the
	// retro's route (the doc above), but for a completion that carries no rating, by the test
	// planRatingOf and checkReport read, once that retro's report is recorded.
	c := machine.Claim()
	run := servedRetroRun(c, grant.Claim, position.retro)
	unratedAfterReport := run > 0 && req.PlanRating == nil && req.PlanReason == nil && retroReportRecorded(position.retro, run)
	if run > 0 && !unratedAfterReport {
		s.retroReport(w, r, grant, *issue, position.retro, run, req)
		return
	}
	// Only the checking role's claim serves a look, and a merger serves none, so in verifying a
	// served look's completion that names no check is that look's report without its check.
	if position.recorded.Phase == phase.Verifying && c.ServingCheck().Look > 0 {
		s.writeFailure(w, r, http.StatusConflict, "CHECK_LOOK_NOT_SERVED", fmt.Sprintf(
			"This claim serves a look of %s's production check. A report on that look must name its check with checkOpenedAt (check_opened_at in the tool). Nothing was recorded.",
			grant.Issue))
		return
	}
	// A done issue runs no phase, so a completion that names no check and is no retro's report is
	// none of the three, and the cause is named here rather than left to the phase path below,
	// which would refuse an implementer's or a merger's completion that carries no commit for that
	// field (MISSING_FIELD) rather than for its cause. A late implementer or merger turn after the
	// close lands here, the turn of another phase the retro's agent was in at the close among them
	// (its retro's task follows that turn), an architect's on a done root does, a look's report
	// that left out checkOpenedAt does, and so does the retro's agent's completion with no rating
	// once its retro's report is recorded. Nothing of this call is recorded either way, so the
	// answer is the whole of it, and it says who reports here and who has nothing to
	// (doneNotServed). It reads the issue's own record (completionPosition.recorded), never where
	// the completing task stands: a done task of an issue that runs its other tasks is refused
	// below.
	if position.recorded.Phase == phase.Done {
		s.writeFailure(w, r, http.StatusConflict, "CHECK_LOOK_NOT_SERVED", doneNotServed(grant.Issue, position.newestOpenCheck, position.retro, unratedAfterReport))
		return
	}
	// A completion of an issue with plan rows is of one task of its plan (handoffPosition: the task
	// of the step its claim's agent runs, else of the step the latest phases row naming its claim
	// runs, else the task that merges), and issue stands where it stands for that task from here
	// on. A completion of no task of the plan completes no phase of it, and nothing is recorded; its
	// refusal says so (intake.NoStepOfPlan), since the phase the issue stands in may be the role's.
	if position.noStep {
		refusal := intake.NoStepOfPlan(grant.Role, grant.Issue)
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return
	}
	// A task of a plan of several tasks that is done, or that left the workflow, stands in done
	// (record.StandingOfTask) while its issue runs its other tasks: no phase of it is open, so a
	// completion of it, a late report of its last step among them, completes nothing, and it is
	// refused naming the task before anything is recorded (finishedTaskCompletion). An issue of one
	// task stands where it stands itself, which the refusal above has read.
	if issue.Phase == phase.Done {
		refusal := finishedTaskCompletion(grant.Role, grant.Issue, position.task, position.taskState)
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return
	}
	if (grant.Role == claim.RoleImplementer || grant.Role == claim.RoleMerger) && !s.requireFailureFields(w, r, field{"commit", req.Commit}) {
		return
	}
	if grant.Role == claim.RoleTester && req.Verdict != "pass" && req.Verdict != "fail" {
		s.writeFailure(w, r, http.StatusBadRequest, "TESTER_VERDICT_REQUIRED", "tester verdict must be pass or fail")
		return
	}
	if grant.Role != claim.RoleTester && req.Verdict != "" {
		s.writeFailure(w, r, http.StatusBadRequest, "VERDICT_ROLE_FORBIDDEN", "only a tester may report a verdict")
		return
	}
	// The step a failed step's task returns to is the tester's fail's alone (returnToRefusal),
	// refused here on every other completion before anything is read or recorded.
	if refusal := returnToRefusal(req, req.Verdict == "fail", fmt.Sprintf("this completion of phase %s of %s", issue.Phase, grant.Issue)); refusal != nil {
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return
	}
	// A wake is a production check's pending report alone: it names when that check's next look is
	// due, and a phase ends with no look to follow it. The contract says so for every client
	// (contracts' LegionHandoffCompleteRequest), so the daemon holds a phase completion to it
	// rather than dropping the field unread. Written before the fact is applied, as every refusal
	// of this route is, so nothing is recorded and the same completion without a time is applied.
	if req.WakeAt != nil {
		s.writeFailure(w, r, http.StatusBadRequest, "CHECK_WAKE_UNEXPECTED", fmt.Sprintf(
			"this completion of phase %s of %s names wakeAt, which belongs to the pending report of a production check's look and to nothing else; send it again without a time, and nothing was recorded",
			issue.Phase, grant.Issue))
		return
	}
	// The run and the phase entry this completion is of are what the claim serves, or, for a claim
	// that has retired no run and holds the issue's own current task unconfirmed, that task's
	// (claimServes). A completion the function attributes to no run is refused here, with the reason
	// it gives for the task the claim holds (noRunCompletion). The owed route reads the same
	// function (owedBy), so it never tells a claim it owes a completion this route refuses for its
	// run or its entry.
	serving, entry, notCurrent := claimServes(c, *issue)
	if serving == 0 {
		s.writeFailure(w, r, http.StatusConflict, "HANDOFF_NO_RUN", noRunCompletion(grant.Issue, issue.Generation, issue.Phase, notCurrent))
		return
	}
	// A completion of a run that is over is refused here, before the fact is applied, so nothing is
	// recorded under its key: a refusal the workflow committed would be stored as processed, and the
	// worker's retry at the same commit would be answered HANDOFF_ALREADY_RECORDED, "received", while
	// the phase waits. The worker's turn began before the current run's task reached it; that task
	// arrives as its next prompt, and the same completion in its turn is applied.
	if serving != issue.Generation {
		s.writeFailure(w, r, http.StatusConflict, "HANDOFF_STALE_GENERATION", staleCompletion(grant.Issue, issue.Generation, serving, c.Pending))
		return
	}
	// A completion from a claim that does not work its role's step is refused on the row the
	// position read, before this route records the pull request GitHub shows
	// (implementationPullRequest): it writes nothing. The workflow judges the rule again.
	if refusal := intake.StepWorkerFence(grant.Issue, grant.Role, grant.Claim, position.stepClaim); refusal != nil {
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return
	}
	// The entry fence holds the completion to the phase entry its claim serves (intake.EntryFence),
	// on this route's read, before the fact's lock: the refusal here is the early one, and the
	// workflow judges the same rule again on the row its own transaction reads.
	completing := position.roleRow(grant.Role)
	if refusal := intake.EntryFence(*issue, grant.Role, entry, completing.Entry, completing.EntryMovedBack, req.Commit, position.pullRequest, c.Pending); refusal != nil {
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return
	}
	// The phase this completion is of is phase.Of's, and the issue's for the architect, which
	// leaves none. The record a phase with a handoff ends with is read back and held to the
	// completion before anything is recorded: always when the role works the issue's phase, and
	// for a phase it left only when the completion names one. A completion of a left phase that
	// names none is the engine's to decide (workflow's leftItsPhase), which answers
	// HANDOFF_NOT_CURRENT_PHASE when the role's completion of that phase already stands or no role
	// works the issue's phase. A phase that writes none takes no record, and a completion of such a
	// phase that names one is refused.
	of := phase.Of(grant.Role, issue.Phase)
	if of == "" {
		of = issue.Phase
	}
	// The rating of the plan is held here to its form alone (planRatingOf), which no state of the
	// issue changes; which completion ends the retro, and so carries a rating or must, is the
	// workflow's to judge where it ends the retro, on the issue its transaction reads under the
	// fact's lock (PlanRatingContract). It is read past the fences above, which decide whether
	// this completion is the turn's own work at all, and before the handoff record and the pull
	// request are read, so a rating of the wrong form costs no read of Dispatch or GitHub.
	rating, refusal := planRatingOf(req)
	if refusal != nil {
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return
	}
	word, writer, handoffPhase := phase.Handoff(of)
	namesRecord := req.HandoffID != "" || req.HandoffVersion != 0
	recordBacked := handoffPhase && writer == grant.Role && (of == issue.Phase || namesRecord)
	switch {
	case recordBacked:
		if !s.handoffRecord(w, r, c.Session, issue, of, word, req) {
			return
		}
	case !handoffPhase && namesRecord:
		s.writeFailure(w, r, http.StatusConflict, "HANDOFF_RECORD_MISMATCH", fmt.Sprintf(
			"phase %s of %s ends with no handoff record, and this completion names one: complete without handoffId and handoffVersion; this completion changed nothing", of, issue.Key))
		return
	}
	treeGeneration, pass := position.treeGeneration, position.pass
	// One phase's completion is identified by where the issue stands — its generation, phase, and
	// pass through that phase — with the role and what it reported: the handoff record a
	// file-backed phase names, or the commit every other phase reports, and the verdict. A
	// retried call for the same phase is the same fact, and so is one naming the same record at
	// another commit (the record is the phase's handoff); the next phase's completion at the same
	// commit (the implementer's retro, standing on its implementing pass's last push) is a
	// different one, since the phase and the role are in the key; and so is a second report of the
	// same phase naming another verdict — the tester's corrected pass or fail, the only field a
	// role may report differently of one handoff — since a refusal the workflow commits is
	// recorded as processed, and a corrected report must not be answered as that refusal's
	// duplicate. The summary is left out on purpose: a call that only rewords it is the same
	// completion, and the first one is what the workflow took. The position is read before the
	// fact's own transaction: should the issue move in between, the engine re-reads
	// it there and refuses a completion whose role no longer owns the phase, or whose run is no
	// longer the issue's (workflow's HANDOFF_STALE_GENERATION guard).
	//
	// The run the completion is attributed to is part of the key for that guard's sake: a completion
	// the route let through and the engine then refused as stale is recorded under it, and without
	// the run it would take the key of the new run's completion of the same phase with the same
	// report, which would be answered ALREADY_RECORDED and never reach the workflow. With it, that
	// recorded refusal blocks no later call: its key carries the issue generation this route read,
	// the one the issue has since left, so a retry is refused here (recording nothing) and the new
	// run's completion carries the new issue generation and serving run, another key. The tree's
	// generation is part of it for the same reason: re-admission starts a new generation of the tree
	// by bumping only the root's, and restarts a child's worker in the phase it stood in, so a
	// child's completion refused before (while the tree lingered, or while the old gate was closed)
	// would otherwise take the new generation's key.
	//
	// For an issue with plan rows the pass is the completing task's (completionPosition), and the
	// task is in the key before it, so a new task at pass 0 takes no key an earlier task of the
	// issue used. The phase in the key is that task's own, so two tasks' completions of one role and
	// one pass take two keys, and for a plan of one task it is the issue's, as before tasks. An
	// issue with no plan rows keeps today's key, so a completion retried across the upgrade keeps
	// its key.
	//
	// The step a fail names its task's return to (returnTo) ends the key when the completion
	// names one, for the reason the verdict is in it: the workflow commits its refusal of a step it
	// may not name (RETURN_REFUSED) as processed, so the same fail naming another step must be a
	// fact of its own. A completion naming none keeps the key it had before returnTo existed.
	//
	// Who completed is in the key by its role, and by its claim's agent where that is not the role
	// (completionWho): two claims of one issue can hold one role (record.WorkerClaim), and the same
	// report from each is a fact of its own, so the workflow's refusal of the one recorded under the
	// key (HANDOFF_NOT_THE_STEPS_WORKER) never answers the other's completion as its duplicate. A
	// role's own claim keeps the key it had.
	reported, received := req.Commit, "at commit "+req.Commit
	if recordBacked {
		reported, received = req.HandoffID, fmt.Sprintf("naming handoff record %s (%s version %d)", req.HandoffID, word, req.HandoffVersion)
	}
	counted := fmt.Sprint(pass)
	if position.task != "" {
		counted = position.task + ":" + counted
	}
	eventID := fmt.Sprintf("handoff:%s:%d:%d:%d:%s:%s:%s:%s:%s", grant.Issue, treeGeneration, issue.Generation, serving, completionWho(grant), issue.Phase, counted, reported, req.Verdict)
	returnTo := 0
	if req.ReturnTo != nil {
		returnTo = *req.ReturnTo
		eventID += fmt.Sprintf(":%d", returnTo)
	}
	// The phase's last handoff is stored text, so what this completion reports is compared as the
	// store would keep it (storetext.Text). The implementer's row is completing, read above. A
	// completion the route could not read GitHub for says so on its fact
	// (intake.HandoffComplete.GitHubUnread), which the workflow holds to the record.
	githubUnread := false
	if grant.Role == claim.RoleImplementer && issue.Phase == phase.Implementing && !position.lingers &&
		storetext.Text(reported) != completing.LastHandoff {
		var goesOn bool
		if goesOn, githubUnread = s.implementationPullRequest(w, r, issue, position.branch, position.pullRequest, req.Commit, eventID); !goesOn {
			return
		}
	}
	// The rating rides the fact as the completion named it, beside whether the claim must rate,
	// and the workflow judges both (PlanRatingContract). It is left out of the key as the summary
	// is: the first completion the workflow took is what stands, so a retry that rates again is
	// answered already received and the first rating stands, and a completion the workflow
	// refused for its rating leaves the key unspent, so the same completion, corrected, applies.
	result, err := s.apply(r.Context(), "api", eventID, intake.HandoffComplete{Generation: serving, Issue: grant.Issue, Role: grant.Role, Claim: grant.Claim, Task: position.task,
		Summary: req.Summary, Verdict: req.Verdict, Commit: req.Commit, GitHubUnread: githubUnread,
		HandoffRecord: req.HandoffID, HandoffVersion: req.HandoffVersion, PlanRating: rating, MustRate: c.PluginContract >= PlanRatingContract,
		ReturnTo: returnTo, Entry: entry})
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "FACT_APPLY_FAILED", "could not apply handoff fact")
		return
	}
	if result.Duplicate {
		// The pass is the completing task's own (completionPosition), so for an issue with plan
		// rows the refusal names that task beside its phase; one with none names no task, as before.
		phaseOf := string(issue.Phase)
		if position.task != "" {
			phaseOf += " of task " + position.task
		}
		s.writeFailure(w, r, http.StatusConflict, "HANDOFF_ALREADY_RECORDED", fmt.Sprintf(
			"the %s completion of phase %s (pass %d through it) %s was already received; this call changed nothing",
			grant.Role, phaseOf, pass, received))
		return
	}
	if result.Refusal != nil {
		s.writeFailure(w, r, result.Refusal.Status, result.Refusal.Code, result.Refusal.Message)
		return
	}
	// The completion is recorded and its transaction committed, so the daemon's read of the pull
	// request of the task whose step completed judges what this phase left; the hook only queues
	// that read, which runs on the daemon's own goroutine, so this answer waits for no GitHub call.
	if s.handoffCompleted != nil {
		s.handoffCompleted(grant.Issue, position.task)
	}
	s.writeAnswer(w, r, AnswerHandoffComplete, http.StatusOK, HandoffCompleteResponse{})
	return
}

// completionWho is who completed, as a completion's key names it (answerCompletion): the grant's
// role, and `@<agent>` after it where the grant's claim is an agent of another name than the role,
// a numbered agent on that role's step (record.WorkerClaim).
func completionWho(grant credential.Grant) string {
	who := string(grant.Role)
	if _, agent, ok := grant.Claim.Cut(); ok && string(agent) != string(grant.Role) {
		who += "@" + string(agent)
	}
	return who
}

// returnToRefusal holds a completion's returnTo to its rule, and is nil when the completion
// names none or names one it may. failsAStep is whether the completion fails a step (a tester's
// verdict fail, which VERDICT_ROLE_FORBIDDEN leaves to the tester alone), and what names the
// completion in a refusal. Every refusal is a 400 its caller writes before anything is recorded,
// so the same completion sent again, corrected, is taken:
//
//   - INVALID_RETURN_TO: returnTo below 1, which names no step of a task.
//   - RETURN_TO_NEEDS_FAIL: a completion that fails no step names returnTo: a pass, another role's
//     completion, or a production check's report, which is no step. Dropping it unread would let
//     an agent believe it had sent the task back.
func returnToRefusal(req HandoffCompleteRequest, failsAStep bool, what string) *intake.Refusal {
	switch {
	case req.ReturnTo == nil:
		return nil
	case *req.ReturnTo < 1:
		return &intake.Refusal{Status: http.StatusBadRequest, Code: "INVALID_RETURN_TO", Message: fmt.Sprintf(
			"returnTo is %d, and it names a step of the task by its place, 1 for its first; nothing was recorded", *req.ReturnTo)}
	case !failsAStep:
		return &intake.Refusal{Status: http.StatusBadRequest, Code: "RETURN_TO_NEEDS_FAIL", Message: fmt.Sprintf(
			"%s names returnTo, and only the completion of a step that failed, with the verdict fail, names the step its task returns to: send it again without returnTo; nothing was recorded", what)}
	}
	return nil
}

// handoffRecord reads the Dispatch handoff record a completion of issue's file-backed phase of,
// whose handoff word is word, names, and holds it to the completion: the record must be the
// issue's, of the phase's word, at the version reported, and written by session, the session the
// claim registered. Every refusal is written before the fact is applied, so nothing is recorded
// and the corrected or retried call is applied:
//
//   - HANDOFF_RECORD_REQUIRED: the completion names no record (handoffId) or no positive version.
//   - HANDOFF_RECORD_NOT_FOUND: Dispatch has no such record (its 404, or another refusal of the id).
//   - DISPATCH_READ_FAILED: Dispatch did not answer the read, or answered it with a refusal that
//     says nothing of the id (a 5xx, a credential answer; dispatch.PermanentRefusal); the worker
//     completes again once Dispatch answers.
//   - HANDOFF_RECORD_MISMATCH: the record is another issue's, another phase's, or another version.
//   - HANDOFF_SESSION_MISMATCH: another session wrote it, or no session did. A record carried
//     from before handoffs moved to the Dispatch issue is under the daemon's own session, the
//     session of its own Dispatch project (dispatch.DaemonSession), so it is refused this way too,
//     and the refusal says to read it and write it again from the worker's session.
//
// The claim holds session as the store keeps it (supervise's register), so the record Dispatch
// answers is compared as the store would keep it (storetext.Strings).
func (s *server) handoffRecord(w http.ResponseWriter, r *http.Request, session string, issue *record.Issue, of phase.Phase, word string, req HandoffCompleteRequest) bool {
	write := fmt.Sprintf("`dispatch handoff-write --issue %s --phase %s --body-file <file>`", issue.Key, word)
	read := fmt.Sprintf("`dispatch handoff-read --issue %s --phase %s`", issue.Key, word)
	if req.HandoffID == "" || req.HandoffVersion < 1 {
		s.writeFailure(w, r, http.StatusBadRequest, "HANDOFF_RECORD_REQUIRED", fmt.Sprintf(
			"phase %s of %s ends with its %s handoff recorded on the Dispatch issue, and this completion names no record (handoffId and a positive handoffVersion): write it with %s, then complete again; this completion changed nothing",
			of, issue.Key, word, write))
		return false
	}
	if s.dispatch == nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "DISPATCH_UNAVAILABLE", "Dispatch is unavailable")
		return false
	}
	handoff, err := s.dispatch.Handoff(r.Context(), req.HandoffID)
	if err != nil {
		if _, permanent := dispatch.PermanentRefusal(err); permanent || dispatch.Missing(err) {
			s.writeFailure(w, r, http.StatusNotFound, "HANDOFF_RECORD_NOT_FOUND", fmt.Sprintf(
				"Dispatch has no handoff record %s (%v): name the record %s shows, or write one with %s, then complete again; this completion changed nothing",
				req.HandoffID, err, read, write))
			return false
		}
		s.log.Warn("api: read the handoff record a completion names", "issue", issue.Key, "handoff", req.HandoffID, "error", err)
		s.writeFailure(w, r, http.StatusBadGateway, "DISPATCH_READ_FAILED", fmt.Sprintf(
			"Dispatch did not answer the read of handoff record %s (%v): complete again once Dispatch answers; this completion changed nothing",
			req.HandoffID, err))
		return false
	}
	handoff = storetext.Strings(handoff)
	if handoff.IssueKey != issue.Key || handoff.Phase != word || handoff.Version != req.HandoffVersion {
		s.writeFailure(w, r, http.StatusConflict, "HANDOFF_RECORD_MISMATCH", fmt.Sprintf(
			"handoff record %s is version %d of %s's %s handoff, and this completion is of %s's %s handoff at version %d: name the record %s shows; this completion changed nothing",
			req.HandoffID, handoff.Version, handoff.IssueKey, handoff.Phase, issue.Key, word, req.HandoffVersion, read))
		return false
	}
	if handoff.Author.IsSession(session) {
		return true
	}
	if handoff.Author.IsSession(dispatch.DaemonSession(s.dispatchProject)) {
		s.writeFailure(w, r, http.StatusForbidden, "HANDOFF_SESSION_MISMATCH", fmt.Sprintf(
			"handoff record %s (%s version %d) was written by the daemon's own session %s, as a record carried from before handoffs moved to the Dispatch issue is, not by this claim's session %s: read it with %s, write it again with %s from this session, then complete naming the new record; this completion changed nothing",
			req.HandoffID, word, handoff.Version, handoff.Author.ID, session, read, write))
		return false
	}
	s.writeFailure(w, r, http.StatusForbidden, "HANDOFF_SESSION_MISMATCH", fmt.Sprintf(
		"handoff record %s (%s version %d) was written by %s %s, not by this claim's session %s: write the handoff again with %s from this session, then complete naming the new record; this completion changed nothing",
		req.HandoffID, word, handoff.Version, handoff.Author.Kind, handoff.Author.ID, session, write))
	return false
}

// claimServes is the run and the phase entry a completion from claim c of issue is of, and, where
// that run is 0, why: what the claim holds instead of the issue's current task
// (heldTaskNotCurrent). The run and the entry are the ones every reader of what a claim owes its
// phase reads (supervise.Claim.ServingAt, which says why a claim that has retired no run takes
// them from the issue's own current task it holds), and this function has two readers. The
// completion route (answerCompletion) refuses a completion of run 0 HANDOFF_NO_RUN with that
// reason (noRunCompletion), one of a run the issue has left HANDOFF_STALE_GENERATION
// (staleCompletion), and holds one of the current run to the entry its role's phases row stands
// on (intake.EntryFence). The owed route (owedBy) reads the same answers for the first and the
// third term of what a claim owes (dispatch://INFRA-2746 R1), so a claim it tells it owes a
// completion is one this function attributes to the issue's current run and to the entry the row
// stands on.
//
// The fallback to the held task is narrow: a held task of another run, of another phase, or of no
// phase at all is none of the work a completion could be of, and answers run 0. Why the held task
// is not the issue's current task is one question with one answer (heldTaskNotCurrent), and this
// function is its one reader, so the 409 can never describe a rule the route does not apply. The
// reason is asked wherever the run is 0, the fallback's or not: a claim that has retired no run
// and holds a task the agent read or a turn confirmed, which carries no run — an operator's own,
// or the daemon's own delivery of what its relaunch ended (supervise.Delivery.Relaunch), which the
// turn that reads it confirms — serves no run either, and the refusal says what the claim holds
// rather than giving no reason.
//
// What the narrowness does not buy is a claim with no earlier run to confuse a completion with.
// Nothing on the completion route confirms a delivery or retires a run, so a claim whose held
// task stays unconfirmed still answers from that same task after a completion the fallback
// admitted, and a later entry of the same generation and the same phase takes it again. What
// keeps such an entry's completion from being the entry before it is the held task's own entry —
// each entry hands the role a task of its own number, and the entry fence compares the task's
// against the row's — and, for a phase that ends with a handoff record, the workflow's
// HANDOFF_NOT_NEW, which refuses a completion naming the record the role wrote for its previous
// entry. Neither fence is the fallback's doing; they are the ones every completion passes.
//
// Every other fence of the route reads what it read before. The adopted run is the issue's own
// generation, so the stale-generation refusal and its two tails never fire for it, and the phase
// the engine holds the completion to, the session the handoff record was written under, the
// record's own checks, the implementer's pull-request check and the idempotency key, whose run is
// the issue's generation, are untouched.
func claimServes(c supervise.Claim, issue record.Issue) (serving uint64, entry int64, notCurrent string) {
	serving, entry = c.ServingAt(issue.Generation, issue.Phase)
	if serving == 0 {
		notCurrent = heldTaskNotCurrent(issue.Key, issue.Generation, issue.Phase, c.Pending)
	}
	return serving, entry, notCurrent
}

// heldTaskNotCurrent says why the task a claim is holding is not the issue's current task — it is
// of another run, of another phase, or there is no task at all — and answers "" when it is that
// task: one of the issue's own generation and its own phase (supervise.HoldsTaskOf, the test the
// run a claim serves reads, supervise.Claim.ServingAt). The HANDOFF_NO_RUN refusal is written from
// the answer itself (noRunCompletion), so a change to which held task may back a completion cannot
// leave the 409 describing a rule the route no longer applies.
//
// Every case after the first reads a task: the first asks supervise.HoldsTask. A claim holds
// none when it holds nothing and when it holds only the daemon's own delivery of a relaunch's
// record (supervise.Delivery.Relaunch), which carries the sentence of what the relaunch ended and
// no work; the reason says which, so that delivery is said as what it is rather than read as a
// task of no run, which is an operator's own.
func heldTaskNotCurrent(issue string, current uint64, p phase.Phase, pending *supervise.Delivery) string {
	switch {
	case !supervise.HoldsTask(pending):
		if pending == nil {
			return fmt.Sprintf("this claim holds no task at all, and %s is on generation %d in %s", issue, current, p)
		}
		return fmt.Sprintf("this claim holds no task, only the daemon's own delivery of what its relaunch ended (%s), and %s is on generation %d in %s",
			pending.ID, issue, current, p)
	case pending.Generation != current:
		run := fmt.Sprintf("generation %d's", pending.Generation)
		if pending.Generation == 0 {
			run = "no run's (an operator's own task carries no generation)"
		}
		return fmt.Sprintf("the task this claim holds (%s) is %s, and %s is on generation %d", pending.ID, run, issue, current)
	case pending.Phase != p:
		of := "names no phase"
		if pending.Phase != "" {
			of = fmt.Sprintf("is the %s phase's", pending.Phase)
		}
		return fmt.Sprintf("the task this claim holds (%s) %s, and %s is in %s", pending.ID, of, issue, p)
	}
	return ""
}

// noRunCompletion is the refusal of a completion the route can attribute to no run: the claim has
// retired none, and held is heldTaskNotCurrent's answer for the task it is holding — the very
// reason the fallback that would have taken the run and the entry from that task does not
// apply. It says what the claim holds, that nothing was recorded, and what the worker does next,
// which is what skills/legion-worker/SKILL.md tells it for this code: push nothing further, end
// the turn without completing, tell the architect, and call the same completion in the turn the
// issue's own task arrives in rather than redoing the work.
func noRunCompletion(issue string, current uint64, p phase.Phase, held string) string {
	return fmt.Sprintf("this completion belongs to no run of %s: %s; nothing was recorded. Push nothing further, end this turn without completing and tell the architect; if the daemon queues this claim a generation-%d %s task (none may: this run's phase can be another claim's) and its work and handoff are already done, call the same handoff_complete in that task's turn, and never redo the work or write a second handoff",
		issue, held, current, p)
}

// staleCompletion is the refusal of a completion attributed to a run the issue has left. It names
// the current run's task when the claim holds one, which the worker's turn began before: that task
// is sent as the worker's next prompt, and the same completion in its turn is applied.
func staleCompletion(issue string, current, serving uint64, pending *supervise.Delivery) string {
	stale := fmt.Sprintf("%s is on generation %d and this completion is generation %d's; nothing was recorded", issue, current, serving)
	if pending != nil && pending.Generation == current {
		return fmt.Sprintf("%s: your turn began before the daemon's generation-%d task (%s) reached this session. End this turn without completing; that task arrives as your next prompt, and the same handoff_complete in its turn is applied",
			stale, current, pending.ID)
	}
	return fmt.Sprintf("%s: the daemon has queued no task of generation %d for this claim, and may queue none (the new run's phase may be another claim's). End this turn without completing and tell the architect; if that task arrives, call the same handoff_complete in its turn", stale, current)
}

// implementationPullRequest is the implementer's completion's read of GitHub: in implementing, a
// completion moves its issue to its task's next step (testing, in the default steps) only on a
// pull request recorded open or merged for it (workflow's TriggerImplementationReady), and only
// the opened webhook, or the daemon's per-issue read standing in for one that webhook lost
// (readIssuePullRequest), records one open. So before the completion is applied, the open pull
// request on branch, the completing task's (completionPosition.branch: the issue's own,
// claim.IssueBranch, for an issue with no plan rows), is read as the implement App, minted for the
// owner of the issue's repository in GitHub's spelling (record.Issue.GitHubRepo, which the
// webhook's facts name it by), and it says whether the completion goes on. commit is the
// completion's: the head its handoff record names, which the next step's task names.
//
//   - one open at commit: when the record does not already hold it open, the
//     intake.PullRequestOpened its webhook would have carried is applied first, a reopen when the
//     record holds the same pull request closed, under the read's stable id (intake.OpenedRead).
//     The completion then moves the issue to its task's next step. A failure to apply it is
//     FACT_APPLY_FAILED, with the completion not applied.
//   - one open at another head: HANDOFF_NO_PULL_REQUEST, 409, naming both heads, and nothing is
//     applied, not even the pull request's opened: the move would hand the issue's next step a
//     commit the pull request does not hold. The refusal names both heads and the way on for each
//     of the two ways they part, each one the `legion` tool takes, which holds an implementing
//     round's record to the commit the workspace stands on, `@-`, and that commit to the branch at
//     origin: where the pull request's head holds the completion's commit, stand on that head and
//     write the record there; where the completion's commit is newer, GitHub did not move the pull
//     request onto the push, so carry it with an empty commit, push it and complete there.
//   - none, with the record holding the pull request merged: the completion is applied and moves
//     the issue to its task's next step. The work landed, its merge told the architect
//     (pr-merged), and the workflow runs on.
//   - none otherwise: HANDOFF_NO_PULL_REQUEST, 409, and nothing is applied, so the completion at
//     the same commit is applied once the pull request is open at it. When the record holds the
//     pull request closed without merging, the refusal names it: the close told the architect,
//     which decides the phase.
//   - unreadable (a repository the record cannot name, a failed token mint or a failed read,
//     GitHub's rate limit among them): logged WARN, and the completion is applied as it was before
//     this read, so GitHub's trouble never blocks it; the per-issue read records the pull request
//     when it finds one. The fact says GitHub went unread (intake.HandoffComplete.GitHubUnread),
//     so the workflow moves the issue on it only on a pull request the record holds open at its
//     commit, or merged, and holds it otherwise until a pull request event records one open at
//     its commit (workflow's heldImplementationReady).
//
// A completion the workflow refuses whatever GitHub shows reads nothing: the route calls this only
// for one that is not already applied (eventID, its key, read with intake.Applied), whose tree does
// not linger and whose handoff record is not the one the implementer named for its previous phase
// (workflow's HANDOFF_NOT_NEW). It answers whether the completion goes on, false when it wrote the
// answer, and whether it goes on with GitHub unread. Its mint and its read count as
// handoffPullRequestCaller's (githubrate.WithCaller).
func (s *server) implementationPullRequest(w http.ResponseWriter, r *http.Request, issue *record.Issue, branch string, recorded *record.PullRequest, commit, eventID string) (goesOn, unread bool) {
	ctx := githubrate.WithCaller(r.Context(), handoffPullRequestCaller)
	applied, err := intake.Applied(ctx, s.pool, "api", []string{eventID})
	if err != nil {
		s.logRequestFailure(r, err, "api: read whether a completion is already applied", "issue", issue.Key)
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read whether this completion was already received")
		return false, false
	}
	if applied[eventID] {
		return true, false
	}
	if s.tokens == nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "GITHUB_TOKEN_SOURCE_UNAVAILABLE", "GitHub token source is unavailable")
		return false, false
	}
	goesOnUnread := func(err error) (bool, bool) {
		attributes := []any{"issue", issue.Key, "repo", issue.GitHubRepo, "branch", branch, "error", err}
		var answer *githubrest.Answer
		if errors.As(err, &answer) {
			attributes = append(attributes, "status", answer.Status)
		}
		s.log.Warn("api: read the open pull request on a completing implementer's branch; the completion is applied unread, and the per-issue read records the pull request it finds", attributes...)
		return true, true
	}
	recordedRepo, err := ghrepo.Parse("the GitHub repository of "+issue.Key, issue.GitHubRepo)
	if err != nil {
		return goesOnUnread(err)
	}
	// This read is GitHub's own, so it is minted for and addressed at the repository GitHub holds
	// the recorded one under now (ghrepo.Renames.Serving, whose doc says why both halves are
	// taken): the token is the half the old owner cannot supply, since after a transfer the
	// installation covering the repository is the owner it moved to's. The log line above and the
	// fact applied below go on naming issue.GitHubRepo, the name the record is held under.
	repository := s.serving(recordedRepo)
	lease, err := s.tokens.Token(ctx, appauth.Implement, repository.Owner())
	if err != nil {
		return goesOnUnread(fmt.Errorf("mint the implement App token for %s: %w", repository, err))
	}
	github := githubrest.Client{Token: lease.Token, API: githubrest.RepositoryAPI(s.githubAPI, repository)}
	// The owner this asks under is the resolved repository's, and it has to be: the read is the
	// `head=<owner>:<branch>` query, and GitHub translates no part of it across a transfer, so a
	// query naming the owner a record was written under answers an empty list on the repository
	// that moved rather than the pull request on it. That empty list is the production refusal
	// this rule was changed for: every implementer handoff of a tree opened before the transfer
	// was refused HANDOFF_NO_PULL_REQUEST below. A listed pull request whose head is not in its own
	// base repository, a fork under the same owner, is not the branch's
	// (githubrest.OpenPullRequestOn).
	pull, found, err := github.OpenPullRequestOn(ctx, repository.Owner(), branch)
	if err != nil {
		return goesOnUnread(err)
	}
	if !found {
		// This read is GitHub's own answer on an open pull request, so of the states that let the
		// implementation move on (record.LetsImplementationMove) only merged still does here: a
		// record holding the pull request open is one GitHub closed or merged since the daemon last
		// heard, and the completion waits for whichever of the two the daemon records next.
		if record.LetsImplementationMove(recorded) && recorded.State != record.PullRequestOpen {
			return true, false
		}
		message := fmt.Sprintf("no open pull request on %s %s; nothing was recorded. Open the pull request and complete again.", issue.GitHubRepo, branch)
		if recorded != nil && recorded.State == record.PullRequestClosed {
			message += fmt.Sprintf(" pull request #%d is closed; your architect was told and decides this issue's phase.", recorded.Number)
		}
		s.writeFailure(w, r, http.StatusConflict, "HANDOFF_NO_PULL_REQUEST", message)
		return false, false
	}
	if pull.Head.SHA != commit {
		s.writeFailure(w, r, http.StatusConflict, "HANDOFF_NO_PULL_REQUEST", fmt.Sprintf(
			"the open pull request #%d on %s %s is at head %s, not at this completion's commit %s; nothing was recorded. "+
				"If %s holds %s, stand on it (`jj -R \"$LEGION_WORKSPACE\" git fetch`, then `jj -R \"$LEGION_WORKSPACE\" new %s@origin`), write the handoff record with `head` set to %s, and complete again. "+
				"If %s is newer, GitHub did not move the pull request onto your push: carry it with an empty commit of your own (`jj -R \"$LEGION_WORKSPACE\" new --no-edit --insert-after @- -m '%s: carry the pull request to the pushed commit'`), push it, write the handoff record with `head` set to that new `@-`, and complete there.",
			pull.Number, issue.GitHubRepo, branch, pull.Head.SHA, commit, pull.Head.SHA, commit, branch, pull.Head.SHA, commit, issue.Key))
		return false, false
	}
	if recorded != nil && recorded.State == record.PullRequestOpen && recorded.Number == pull.Number {
		return true, false
	}
	// The completion that follows in this request decides the issue, so the opened its read
	// stands for tells nothing of a completion held at another head: OpenedRead marks it for the
	// completion (intake.PullRequestOpened.ForCompletion).
	fact, read := intake.OpenedRead(issue.Project, issue.GitHubRepo, branch, pull, issue.Generation, recorded)
	if _, err := s.apply(ctx, "github", read, fact); err != nil {
		s.logRequestFailure(r, err, "api: apply the open pull request a completing implementer's branch shows", "issue", issue.Key, "pullRequest", pull.Number)
		s.writeFailure(w, r, http.StatusInternalServerError, "FACT_APPLY_FAILED", "could not apply the open pull request read from GitHub; this completion changed nothing")
		return false, false
	}
	return true, false
}

// handoffPullRequestCaller is the caller kind of implementationPullRequest's GitHub calls, which
// the daemon's rate reading counts its calls on each installation by.
const handoffPullRequestCaller = "handoff_pull_request"

// checkReport records a report on the current look of the check explicitly named by
// CheckOpenedAt, the look the report's look id names. Before any fact, in this order, it refuses:
//
//   - CHECK_NOT_OPEN: no check at that opening, or one closed since, with the current look of
//     another open check of the issue where one is open (intake.AnotherCheckOpen).
//   - CHECK_ROLE_MISMATCH: another role's check.
//   - CHECK_LOOK_ID_REQUIRED (400): a report that gives no lookId.
//   - CHECK_LOOK_NOT_OPEN (409): a lookId that is not the current look's id
//     (record.ProductionCheck.CurrentLookID): a made-up id, the id of a look a later look
//     replaced, the id of a look of another check of the issue, the id a look held before the boot
//     gave it a new id and a new task, or any id while the current look has none yet, which is a
//     look an older daemon started, until the boot gives it one.
//
// The id is compared in constant time (namesCurrentLook), so the time an answer takes says nothing
// of how much of an id matched. The open check's other answer and the id's two answers name the
// current look's number and the rule (intake.LookIDRule), and no answer holds a look id, neither
// the one the report gave nor the current one (R3 of dispatch://INFRA-3518). Nothing of the claim
// is read: the task it holds, whether a turn confirmed that task and what the claim was left
// serving decide nothing, since a turn names no prompt (Oh My Pi's agent_start carries no delivery
// id) and the turn match is a guess. So a report that gives the current look's id is recorded
// whatever the turn, a turn of a phase task of a run the issue runs again included, and a report
// that does not is recorded from no turn. A look that ended with no report (its bound, a hold its
// start met, a failed claim) is the current look until the next one starts, so its report is
// recorded (workflow's checkReported).
//
// The remaining refusals validate the report's fields, not which kind of call the request is.
//   - CHECK_VERDICT_REQUIRED: the verdict is not one of pass, pending or fail.
//   - CHECK_WAKE_REQUIRED: a pending on a look that is not the check's last (Last) names no
//     wakeAt. The checking agent names its own next look, and nothing else would start one.
//   - CHECK_WAKE_UNEXPECTED: a wakeAt where no look follows it — on a pass or a fail, each of
//     which closes the check, or on a pending on the check's last look, after which the check
//     closes as not run.
//   - CHECK_PHASE_FIELDS_UNEXPECTED: a commit, handoffId or handoffVersion, which only a phase
//     completion carries.
//   - PLAN_RATING_UNEXPECTED: a planRating or a planReason, whatever its form, which only the
//     completion that ends the retro carries (intake.PlanRatingUnexpected).
//
// A commit or handoff is refused: the look pushed nothing and completed no phase. No phase run is
// read. The fact carries the check opening and the look number, so a change before the fact's
// transaction cannot redirect the report. The event key is the issue, the check ID
// (record.ProductionCheck.ID, which identifies the opening), the look number and the verdict.
// Each merge's check counts looks from one. A retry of the same report keeps its key, and a
// refusal leaves the key unspent. A report on the next look is a new event even for the same verdict.
func (s *server) checkReport(w http.ResponseWriter, r *http.Request, grant credential.Grant, check, newestOpen *record.ProductionCheck, req HandoffCompleteRequest) {
	if check == nil || !check.Open() || !check.OpenedAt.Equal(*req.CheckOpenedAt) {
		message := fmt.Sprintf("%s has no open production check opened at %s; this completion changed nothing",
			grant.Issue, req.CheckOpenedAt.UTC().Format(time.RFC3339Nano))
		if newestOpen != nil {
			message += ". " + intake.AnotherCheckOpen(newestOpen.Looks)
		}
		s.writeFailure(w, r, http.StatusConflict, "CHECK_NOT_OPEN", message)
		return
	}
	if grant.Role != check.Role {
		s.writeFailure(w, r, http.StatusConflict, "CHECK_ROLE_MISMATCH", fmt.Sprintf(
			"%s's production check is the %s's, and this completion is the %s's: only the role the check records reports on it; the record is unchanged, so the check's own role may send this report",
			grant.Issue, check.Role, grant.Role))
		return
	}
	if req.LookID == "" || !namesCurrentLook(*check, req.LookID) {
		status, code, gives := http.StatusConflict, "CHECK_LOOK_NOT_OPEN", "gives a look id that is not the id of the current look"
		if req.LookID == "" {
			status, code, gives = http.StatusBadRequest, "CHECK_LOOK_ID_REQUIRED", "gives no lookId"
		}
		s.writeFailure(w, r, status, code, fmt.Sprintf(
			"This report on %s's production check %s. The current look of the check is look %d. %s Nothing was recorded. Send the report again with the look id from the task of look %d.",
			grant.Issue, gives, check.Looks, intake.LookIDRule, check.Looks))
		return
	}
	if req.Verdict != "pass" && req.Verdict != "pending" && req.Verdict != "fail" {
		s.writeFailure(w, r, http.StatusBadRequest, "CHECK_VERDICT_REQUIRED", "a production check report names a verdict of pass, pending or fail")
		return
	}
	if req.Verdict == "pending" && req.WakeAt == nil && !check.Last {
		s.writeFailure(w, r, http.StatusBadRequest, "CHECK_WAKE_REQUIRED", fmt.Sprintf(
			"a pending report names wakeAt, when the next look of %s's production check is due; look %d stays open and nothing was recorded, so send this report again with a time",
			grant.Issue, check.Looks))
		return
	}
	if req.WakeAt != nil && (req.Verdict != "pending" || check.Last) {
		why := fmt.Sprintf("a %s report closes the check", req.Verdict)
		if req.Verdict == "pending" {
			why = fmt.Sprintf("look %d is the check's last, after which it closes as not run", check.Looks)
		}
		s.writeFailure(w, r, http.StatusBadRequest, "CHECK_WAKE_UNEXPECTED", fmt.Sprintf(
			"this report names wakeAt and no look follows it: %s; send it again without a time, and nothing was recorded", why))
		return
	}
	if req.Commit != "" || req.HandoffID != "" || req.HandoffVersion != 0 {
		s.writeFailure(w, r, http.StatusBadRequest, "CHECK_PHASE_FIELDS_UNEXPECTED",
			"a check report carries no commit, handoffId or handoffVersion. Remove those phase fields and send the report again. Nothing was recorded.")
		return
	}
	what := fmt.Sprintf("this report on look %d of %s's production check", check.Looks, grant.Issue)
	if req.PlanRating != nil || req.PlanReason != nil {
		refusal := intake.PlanRatingUnexpected(what)
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return
	}
	// A look is no step of a task, so its report fails none and names no step to return to.
	if refusal := returnToRefusal(req, false, what); refusal != nil {
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return
	}
	eventID := fmt.Sprintf("check:%s:%s:%d:%s", grant.Issue, check.ID(), check.Looks, req.Verdict)
	result, err := s.apply(r.Context(), "api", eventID, intake.CheckReport{Issue: grant.Issue, Claim: grant.Claim, Look: check.Looks,
		OpenedAt: check.OpenedAt, Verdict: req.Verdict, Summary: req.Summary, WakeAt: req.WakeAt})
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "FACT_APPLY_FAILED", "could not apply handoff fact")
		return
	}
	if result.Duplicate {
		s.writeFailure(w, r, http.StatusConflict, "HANDOFF_ALREADY_RECORDED", fmt.Sprintf(
			"the %s report on look %d of %s's production check was already received; this call changed nothing", req.Verdict, check.Looks, grant.Issue))
		return
	}
	if result.Refusal != nil {
		s.writeFailure(w, r, result.Refusal.Status, result.Refusal.Code, result.Refusal.Message)
		return
	}
	s.writeAnswer(w, r, AnswerHandoffComplete, http.StatusOK, HandoffCompleteResponse{})
}

// namesCurrentLook says whether lookID is the id of check's current look
// (record.ProductionCheck.CurrentLookID), compared in constant time (crypto/subtle), so the time
// of the answer says nothing of how much of the id matched. A current look with no id yet, which
// an older daemon started, is named by no id.
func namesCurrentLook(check record.ProductionCheck, lookID string) bool {
	current := check.CurrentLookID()
	return current != "" && subtle.ConstantTimeCompare([]byte(lookID), []byte(current)) == 1
}

// servedRetroRun is the run of the retro of no phase, after an issue's close or beside its merge,
// that claim c, whose token is caller, serves, and 0 for none. It is the retro whose task the
// claim's worker took (supervise.Claim.ServingRetro), or the retro's own turn that was running at
// the close: that turn took the task of the retro phase before the close, which names no retro
// after a close, and the record of the retro the close kept names its phase entry
// (record.RunRetro.Entry), so a completion of the claim of the retro's agent serving that run and
// that entry is that retro's report. Without it, the close of an issue in its retro would refuse
// the very report the close kept the turn for.
func servedRetroRun(c supervise.Claim, caller claim.Token, retro *record.RunRetro) uint64 {
	if run := c.ServingRetro(); run > 0 {
		return uint64(run)
	}
	if retro != nil && retro.Open() && retro.Entry > 0 && retro.Agent == caller &&
		c.ServingRun() == retro.Generation && c.ServingEntry() == retro.Entry {
		return retro.Generation
	}
	return 0
}

// retroReportRecorded says whether retro, the newest record of an issue that holds a retro of no
// phase (completionPosition.retro), is run's and ended by its own report (record.RetroEndReport).
// A completion that carries no rating from a claim serving that retro is then no report of it
// (answerCompletion): the report is in, and only the same report sent again, rated, is still read
// as that retro's, to be answered as already recorded. The claim keeps the retro's marker until a
// turn confirms a phase's or a look's task (supervise.Claim.ServingRetro), so the unrated
// completion is the worker's other work: a phase completion whose task still waits behind the
// retro's turn, which the phase path answers (HANDOFF_STALE_GENERATION, naming that task, where
// the issue moved on to a later run), or a completion of a done issue (doneNotServed). A retro
// that ended any other way holds no report, so a late report of it, rated or not, still reaches
// retroReport and is refused RETRO_NOT_OPEN.
func retroReportRecorded(retro *record.RunRetro, run uint64) bool {
	return retro != nil && retro.Generation == run && retro.EndedAt != nil && retro.EndedBy == record.RetroEndReport
}

// retroReport records the report of the retro of no phase the caller's own live assignment is
// (servedRetroRun), as intake.RetroReport: the rating of the plan the run ran, and nothing else.
// That retro is the one Legion runs after the close of the issue's run, or the retro beside the
// merge, which the pass of its task's last step gives the implementer while issue, the record as
// the route read it, stands in merging, which goes on while a failed merger's claim holds the issue
// from merging and after the merge takes the issue to verifying, where it waits for its close on
// its checks, which comes later and does not wait for the retro. Each refusal names it as
// record.RetroName does, by
// where issue stood at the run the report names. Every refusal below is written before the fact is
// applied — the apply marks the event processed before any handler runs (intake.ApplyFact) — so a
// refused report changes nothing, leaves the retro open, and the report sent again, corrected, is
// recorded:
//
//   - RETRO_NOT_OPEN: the issue holds no retro of no phase of that run — none was opened, or a
//     later run's replaced it — or that retro ended at its 24-hour bound
//     (workflow.RetroAfterCloseBound), at a todo that took the issue into a new run, when the
//     merger sent the work back, or when a next change of the issue started, each named. A retro
//     its own report ended is left to the apply, so
//     the same report sent again is answered as already received, as a phase completion's is.
//   - RETRO_AGENT_MISMATCH: the grant is not the claim of the retro's agent (record.RunRetro.Agent).
//   - RETRO_VERDICT_UNEXPECTED: a verdict, which no retro gives: its report rates the plan.
//   - CHECK_WAKE_UNEXPECTED: a wakeAt, which belongs to a production check's pending report.
//   - INVALID_RETURN_TO, RETURN_TO_NEEDS_FAIL: a returnTo (returnToRefusal), since the retro after a
//     close moves the issue nowhere.
//   - PLAN_RATING_INPUT: a rating or a reason of the wrong form (planRatingOf), and
//     PLAN_RATING_REQUIRED: no rating at all. The report of a retro is what rates the plan, so it is
//     required whatever contract the caller's plugin declared: a plugin from before the rating
//     sends no report of a retro after a close, and that retro ends at its bound.
//   - RETRO_COMMIT_UNEXPECTED: a commit on the report of a retro whose issue is out of the
//     workflow, the retro after a close, which pushes nothing.
//   - HANDOFF_RECORD_MISMATCH: a handoff record on the report of a retro whose issue is out of the
//     workflow, which a retro ends without, as the phase path refuses one for a phase that ends
//     with none.
//
// The report of a retro whose issue is still in the workflow, the retro beside the merge, is taken
// with a commit and a handoff record or without them, and neither is recorded anywhere: a plugin
// of the release before reads the implementer in merging as in its retro and attaches the `@-` its
// workspace stands on, and reads the implementer held from merging as in implementing and attaches
// the implement record's handoffId, handoffVersion and head (handoff-record.ts completedPhase). The
// daemon and the plugins do not deploy together, so a refusal would end that retro at its bound
// with no rating.
//
// The rating is read before the commit and the handoff record because a plugin attaches those two
// to a call that leaves out the rating (legion-phase-ops.ts completeHandoff takes its step path and
// attaches what findHandoffReport reports), and the agent can add the rating but cannot take them
// away. The wake and the returnTo stay before the rating, as the verdict does: each is a field the
// agent gave itself and no plugin attaches to a call with no rating (the plugin refuses wake_at on
// its step path before it posts, and sends returnTo only when the agent named return_to), so a
// refusal that names either asks for a change the agent can make.
//
// No GitHub read is made and no status is written: the retro pushes nothing and moves the issue
// nowhere. The event is the issue and the run, so the report sent again is answered
// HANDOFF_ALREADY_RECORDED, and one the workflow refuses under the fact's lock (the retro ended in
// between, or its agent is another claim) leaves the event unspent.
func (s *server) retroReport(w http.ResponseWriter, r *http.Request, grant credential.Grant, issue record.Issue, retro *record.RunRetro, run uint64, req HandoffCompleteRequest) {
	name := record.RetroName(issue, run)
	if retro == nil || retro.Generation != run || (retro.EndedAt != nil && retro.EndedBy != record.RetroEndReport) {
		s.writeFailure(w, r, http.StatusConflict, "RETRO_NOT_OPEN", retroNotOpen(grant.Issue, run, retro, name))
		return
	}
	if grant.Claim != retro.Agent {
		s.writeFailure(w, r, http.StatusConflict, "RETRO_AGENT_MISMATCH", fmt.Sprintf(
			"the %s of %s run %d is the %s's, and this completion is the %s's: only that agent reports it; nothing was recorded",
			name, grant.Issue, run, agentRole(retro.Agent), grant.Role))
		return
	}
	what := fmt.Sprintf("this report of the %s of %s run %d", name, grant.Issue, run)
	if req.Verdict != "" {
		s.writeFailure(w, r, http.StatusBadRequest, "RETRO_VERDICT_UNEXPECTED", fmt.Sprintf(
			"%s names verdict %q, and a retro gives none: it rates the plan in planRating and planReason; send it again without the verdict, and nothing was recorded",
			what, req.Verdict))
		return
	}
	if req.WakeAt != nil {
		s.writeFailure(w, r, http.StatusBadRequest, "CHECK_WAKE_UNEXPECTED", fmt.Sprintf(
			"%s names wakeAt, which belongs to the pending report of a production check's look and to nothing else; send it again without a time, and nothing was recorded", what))
		return
	}
	if refusal := returnToRefusal(req, false, what); refusal != nil {
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return
	}
	rating, refusal := planRatingOf(req)
	if refusal == nil && rating == nil {
		refusal = intake.PlanRatingRequired(what)
	}
	if refusal != nil {
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return
	}
	afterClose := !record.InWorkflow(issue)
	if afterClose && req.Commit != "" {
		s.writeFailure(w, r, http.StatusBadRequest, "RETRO_COMMIT_UNEXPECTED", fmt.Sprintf(
			"%s names commit %s, and the retro after a close pushes nothing; send it again without the commit, and nothing was recorded", what, req.Commit))
		return
	}
	if afterClose && (req.HandoffID != "" || req.HandoffVersion != 0) {
		s.writeFailure(w, r, http.StatusConflict, "HANDOFF_RECORD_MISMATCH", fmt.Sprintf(
			"%s names a handoff record, and a retro ends with none: send it again without handoffId and handoffVersion; this completion changed nothing", what))
		return
	}
	result, err := s.apply(r.Context(), "api", fmt.Sprintf("retro-after-close:%s:%d", grant.Issue, run), intake.RetroReport{Issue: grant.Issue,
		Claim: grant.Claim, Generation: run, PlanRating: *rating})
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "FACT_APPLY_FAILED", "could not apply handoff fact")
		return
	}
	if result.Duplicate {
		s.writeFailure(w, r, http.StatusConflict, "HANDOFF_ALREADY_RECORDED", fmt.Sprintf(
			"the report of the %s of %s run %d was already received; this call changed nothing", name, grant.Issue, run))
		return
	}
	if result.Refusal != nil {
		s.writeFailure(w, r, result.Refusal.Status, result.Refusal.Code, result.Refusal.Message)
		return
	}
	s.writeAnswer(w, r, AnswerHandoffComplete, http.StatusOK, HandoffCompleteResponse{})
}

// retroNotOpen is why a report of the retro of no phase of key's run, called name
// (record.RetroName), is refused, retro being the newest record of key that holds such a retro (nil
// for none): the issue holds none, the one it holds is another run's, or it ended, by what and how.
func retroNotOpen(key string, run uint64, retro *record.RunRetro, name string) string {
	switch {
	case retro == nil:
		return fmt.Sprintf("%s holds no %s, and this report is of run %d's; nothing was recorded", key, name, run)
	case retro.Generation != run:
		return fmt.Sprintf("the %s of %s is run %d's, and this report is of run %d's; nothing was recorded", name, key, retro.Generation, run)
	}
	return fmt.Sprintf("the %s of %s run %d ended %s %s, and takes no report now; nothing was recorded", name, key, run, retro.Outcome, retro.EndedHow())
}

// doneNotServed is the refusal of a completion of key, a done issue, that names no check with
// checkOpenedAt and comes from a session that works no retro Legion runs after its close
// (CHECK_LOOK_NOT_SERVED), or, where reported is set, that carries no rating and comes from the
// session whose retro after the close already holds its report (retroReportRecorded), which the
// refusal says rather than that the session works no retro. It says nothing was recorded and
// whose report the issue takes, so a report of either from any other session says who has one to
// make: the check's role, which reports on a look with a verdict and the check_opened_at and
// look_id its look's task gives (intake.LookIDRule), and the retro's agent, which reports the
// retro with a rating of the plan. It holds no look id. A retro that ended at its bound is named
// as ended, so its agent's late report reads as late rather than as one nobody asked for. An
// issue with neither has nothing for any role to report.
func doneNotServed(key string, check *record.ProductionCheck, retro *record.RunRetro, reported bool) string {
	var whose []string
	if check != nil && check.Open() {
		whose = append(whose, fmt.Sprintf(
			"Its production check is the %s's. Only that role reports on it, with the verdict pass, pending or fail. "+intake.LookIDRule,
			check.Role))
	}
	if retro != nil && retro.Open() {
		whose = append(whose, fmt.Sprintf(
			"The retro Legion runs after its close (of run %d) is the %s's, and only a turn of that agent's own retro task reports it, with planRating and planReason and no verdict.",
			retro.Generation, agentRole(retro.Agent)))
	}
	says := strings.Join(whose, " ") + " Every other role has nothing to report here."
	if len(whose) == 0 {
		says = "It has no open production check and no open retro after its close, so there is nothing here for any role to report."
		if retro != nil && retro.EndedBy == record.RetroEndBound {
			says = fmt.Sprintf("It has no open production check, and the retro Legion ran after its close (of run %d) ended %s, so there is nothing here for any role to report.",
				retro.Generation, retro.EndedHow())
		}
	}
	works := "this session works no retro after its close"
	if reported {
		works = "the retro after its close that this session works already holds its report, and a completion with no rating does not report it again"
	}
	return fmt.Sprintf("%s is done, and no phase of it is open. This completion names no check with checkOpenedAt, and %s. This completion reported on nothing and recorded nothing. %s",
		key, works, says)
}

// finishedTaskCompletion is the 409 HANDOFF_NOT_CURRENT_PHASE refusal of role's completion of
// task of issue, a task of a plan of several tasks whose state is done or left while its issue runs
// its other tasks: the code of a completion of no phase that runs (intake.NotCurrentPhase), in
// words that name the task and why no phase of it is open, as a finished task's refusal of an act
// names them (intake.FinishedTask).
func finishedTaskCompletion(role claim.Role, issue, task string, state record.TaskState) *intake.Refusal {
	stands := "is done"
	if state == record.TaskLeft {
		stands = "left the workflow with its issue before it was done"
	}
	return &intake.Refusal{Status: http.StatusConflict, Code: "HANDOFF_NOT_CURRENT_PHASE", Message: fmt.Sprintf(
		"task %s of %s %s, so the %s runs no phase of it; this completion changed nothing", task, issue, stands, role)}
}

// agentRole is the name of the agent agent's claim token ends in (claim.Token.Cut), as a refusal
// names whose report a retro is — the role an agent is named for, a key's agent's first step's —
// or the token itself where it names no agent of an issue.
func agentRole(agent claim.Token) string {
	if _, name, ok := agent.Cut(); ok {
		return string(name)
	}
	return string(agent)
}
