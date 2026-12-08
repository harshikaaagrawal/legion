package api

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/dispatchbody"

	"github.com/sjawhar/legion/daemon/internal/backoff"
	"github.com/sjawhar/legion/daemon/internal/blockers"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/credential"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/store/storetext"
)

// EmptyResponse is every accepted mutating route whose caller needs no result beyond success.
type EmptyResponse struct{}

// GateRegisterRequest records the document version an architect asked a human to approve, for one
// step of the tree's design gate. Step is the step the document is for, which a deployment that
// gates one step alone may leave out; the deployment's list says which steps it takes, with
// criteria beside a list that names spec and not criteria (registeredStep), and each step binds
// to a document of its own (gateRegister).
//
// BasisArtifactID, BasisVersion and Reason name a basis: the same step's document of an ancestor on
// the issue's Dispatch child_of chain, at its latest version, where Dispatch reports a person's
// approval standing for that version, whatever version the person approved (R5 of
// dispatch://INFRA-6065), or where an open approval request asks a person to approve it, and the
// architect's reason, which the daemon posts on the issue (dispatch://INFRA-3320, R1). The three
// come together or not at all (refuseBasisInput), and the daemon checks the basis against what
// Dispatch shows before it records it (registrationBasis).
type GateRegisterRequest struct {
	GrantID         string            `json:"grantId"`
	Issue           string            `json:"issue"`
	ArtifactID      string            `json:"artifactId"`
	Version         int               `json:"version"`
	Step            record.DesignStep `json:"step,omitempty"`
	BasisArtifactID string            `json:"basisArtifactId,omitempty"`
	BasisVersion    int               `json:"basisVersion,omitempty"`
	Reason          string            `json:"reason,omitempty"`
}

// GateRegisterResponse confirms the gate registration fact committed.
type GateRegisterResponse struct{}

// WaveReleaseRequest asks an architect to move selected children in its tree to todo.
type WaveReleaseRequest struct {
	GrantID string   `json:"grantId"`
	Issues  []string `json:"issues"`
}

// WaveReleaseResponse answers release_children. A release is accepted whatever the children's
// links say, so released is every issue the request named, each once, in the order the request
// first named it: no child of a wave is lost, and the architect is never asked to send the request
// again. started and held then say what the release did with each of them: started compares each
// child's record read before the request's writes with its record read after them
// (startedByRelease), and held is judged from the blockers Dispatch showed the request, against
// the mirror (blockers.UnfinishedOf) — the same list the child's own todo event carries — not from
// the child's record.
//
// started names children whose first phase began since the request's first read. held names
// children that did not start because they wait on unfinished issues, and names those issues.
// A child withheld by a closed design gate is in released alone until the gate opens.
// If a child joins a line the last rank decision does not cover, the daemon reads the next
// decision outside the request's transaction. The pass that applies it can start the child
// when a slot is free. The response lists the child in started only if that start commits
// before the request reads the child again. Otherwise the child is in released alone.
// The lists follow the request's order.
type WaveReleaseResponse struct {
	Released []string    `json:"released"`
	Started  []string    `json:"started"`
	Held     []HeldChild `json:"held"`
}

// MarshalJSON keeps `released`, `started` and `held` arrays on the wire, empty rather than `null`:
// the plugin's parse of this answer refuses a null where it reads an array.
func (wr WaveReleaseResponse) MarshalJSON() ([]byte, error) {
	type wire WaveReleaseResponse
	out := wire(wr)
	if out.Released == nil {
		out.Released = []string{}
	}
	if out.Started == nil {
		out.Started = []string{}
	}
	if out.Held == nil {
		out.Held = []HeldChild{}
	}
	return json.Marshal(out)
}

// HeldChild is one released child the daemon did not start, and the issues it waits on that are
// not done — the keys of its Dispatch blocked-by links, including any the daemon has not yet
// observed as an issue of its own. It is record.BlockedIssue, the row the state's `blocked` and
// a tick controller notice carry: one issue and what it waits on, declared once below all three
// and validated by the one schema the plugin reads them all through. Its own MarshalJSON is what
// keeps `blockedBy` an array here too, empty rather than `null`.
type HeldChild = record.BlockedIssue

// PhaseBackwardRequest asks a phase worker to return its own issue to an earlier phase, or an
// architect to return an issue it owns from accepting. An architect may own more issues than its
// own, so it names the issue; a phase worker's grant names its own, so issue may be left out and,
// when given, must be the grant's. Task names the task of the issue's plan the architect's move is
// of (intake.BackwardMove.Task), optional: one that names none is of the one task at accepting. A
// phase worker's move is of the task of the step its claim's agent runs, so its task may be left
// out and, when given, must be that one (TASK_NOT_GRANTS). An issue with no plan rows holds no
// task, and either move that names one there is refused (TASK_NOT_AT_PHASE).
type PhaseBackwardRequest struct {
	GrantID string      `json:"grantId"`
	To      phase.Phase `json:"to"`
	Reason  string      `json:"reason"`
	Issue   string      `json:"issue,omitempty"`
	Task    string      `json:"task,omitempty"`
}

// PhaseBackwardResponse confirms the phase-backward fact committed.
type PhaseBackwardResponse struct{}

// PhaseRetryRequest records the retry-or-escalate choice of the architect that owns a held issue.
// Reason is why the architect made it, and both decisions carry it: a retry writes it into the
// task the restarted role is given and into the daemon's own log line for the release, and an
// escalation sends it to the controller in the held notice, beside the cause that hold already
// names (record.Notice.Escalation). A request naming none leaves the daemon's own words in the
// restarted role's task and the escalation's notice without the field, so it is optional. Task
// is the held task of the issue's plan the decision is of (intake.RetryOrEscalate.Task), optional
// too: a request that names none is of the one held task, and the workflow refuses it where two
// or more are held (TASK_REQUIRED), and a named task that is not held (TASK_NOT_AT_PHASE).
type PhaseRetryRequest struct {
	GrantID  string                         `json:"grantId"`
	Issue    string                         `json:"issue"`
	Decision intake.RetryOrEscalateDecision `json:"decision"`
	Reason   string                         `json:"reason,omitempty"`
	Task     string                         `json:"task,omitempty"`
}

// PhaseRetryResponse confirms the retry-or-escalate fact committed.
type PhaseRetryResponse struct{}

// SignOffRequest records the owning architect's acceptance of an issue in accepting. Task names
// the task of the issue's plan it accepts (intake.SignOff.Task), optional: one that names none is
// of the one task at accepting.
type SignOffRequest struct {
	GrantID string `json:"grantId"`
	Issue   string `json:"issue"`
	Task    string `json:"task,omitempty"`
}

// SignOffResponse confirms the sign-off fact committed.
type SignOffResponse struct{}

// RootCloseRequest is a root architect's close of its tree before the tree's first phase starts,
// with the reason posted on the issue.
type RootCloseRequest struct {
	GrantID string `json:"grantId"`
	Issue   string `json:"issue"`
	Reason  string `json:"reason"`
}

// ChildRequest names the child of the architect's tree that rerun_child runs again.
type ChildRequest struct {
	GrantID string `json:"grantId"`
	Issue   string `json:"issue"`
}

// architectGrant is the grant of an owner, the role claim.OwnsPlan names, which the plan routes
// take (planOwner) and which every operation of a tree's architect takes too (architectForIssue):
// today those are one set of grants, since each owner is an architect and each architect owns the
// plans of its tree's issues. A release that makes an owner of another role splits them here: the
// plan routes keep this check, and a tree architect's operations take a check of the architect
// role, which claim.OwnsPlan then no longer names.
func (s *server) architectGrant(w http.ResponseWriter, r *http.Request, id string) (credential.Grant, bool) {
	grant, ok := s.redeem(w, r, id)
	if !ok {
		return credential.Grant{}, false
	}
	if grant.Controller || !claim.OwnsPlan(grant.Role) {
		s.writeFailure(w, r, http.StatusForbidden, "ARCHITECT_REQUIRED", "architect grant required")
		return credential.Grant{}, false
	}
	return grant, true
}

func (s *server) phaseWorkerGrant(w http.ResponseWriter, r *http.Request, id string) (credential.Grant, bool) {
	grant, ok := s.redeem(w, r, id)
	if !ok {
		return credential.Grant{}, false
	}
	if grant.Controller || !isPhaseWorker(grant.Role) {
		s.writeFailure(w, r, http.StatusForbidden, "PHASE_WORKER_REQUIRED", "phase worker grant required")
		return credential.Grant{}, false
	}
	return grant, true
}

func isPhaseWorker(role claim.Role) bool {
	switch role {
	case claim.RolePlanner, claim.RoleImplementer, claim.RoleTester, claim.RoleReviewer, claim.RoleMerger:
		return true
	default:
		return false
	}
}

// recordedIssue reads the issue record, whose tree root is the single source of tree membership
// after Task 3.15. The read authorizes the caller; the fact itself still enters workflow through
// ApplyFact's one write transaction.
func (s *server) recordedIssue(ctx context.Context, issue string) (*record.Issue, error) {
	if s.pool == nil {
		return nil, errors.New("record dependencies are unavailable")
	}
	var recorded *record.Issue
	err := store.TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		recorded, err = s.records.Issue(ctx, tx, issue)
		return err
	})
	return recorded, err
}

// ownedIssue reads the issue record and whether architect owns it, an architect of its tree now
// (record.ArchitectOfTree), in one read-only transaction: the one rule of who owns an issue, which
// the workflow holds the giver of a stored plan to at the issue's first step. owned is false where
// the daemon has not recorded the issue.
func (s *server) ownedIssue(ctx context.Context, issue string, architect claim.Token) (recorded *record.Issue, owned bool, err error) {
	recorded, _, owned, err = s.readOwnedIssue(ctx, issue, architect, false)
	return recorded, owned, err
}

// ownedIssueInTree is ownedIssue that also answers members, every record of the issue's tree, read
// in the same transaction and judged over (record.ArchitectOfTreeIn): what childOfTree judges the
// rest of its request over, so that request reads the tree once.
func (s *server) ownedIssueInTree(ctx context.Context, issue string, architect claim.Token) (recorded *record.Issue, members []record.Issue, owned bool, err error) {
	return s.readOwnedIssue(ctx, issue, architect, true)
}

// readOwnedIssue is ownedIssue, and with tree ownedIssueInTree.
func (s *server) readOwnedIssue(ctx context.Context, issue string, architect claim.Token, tree bool) (recorded *record.Issue, members []record.Issue, owned bool, err error) {
	if s.pool == nil || s.records == nil {
		return nil, nil, false, errors.New("record dependencies are unavailable")
	}
	err = store.TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		if recorded, err = s.records.Issue(ctx, tx, issue); err != nil || recorded == nil {
			return err
		}
		if tree {
			if members, err = s.records.TreeIssues(ctx, tx, recorded.Tree); err != nil {
				return err
			}
			owned, err = record.ArchitectOfTreeIn(architect, *recorded, members)
		} else {
			owned, err = record.ArchitectOfTree(ctx, s.records, tx, architect, *recorded)
		}
		return err
	})
	if err != nil || recorded == nil {
		return nil, nil, false, err
	}
	return recorded, members, owned, nil
}

// treeMembers is every record of tree, read in one short read-only transaction: what a handler
// that judges work against the tree it enters reads once and asks record.AcceptedAncestorIn of,
// rather than opening a transaction and reading the tree again per child it answers for
// (release_children over a whole wave).
func (s *server) treeMembers(ctx context.Context, tree string) ([]record.Issue, error) {
	if s.pool == nil || s.records == nil {
		return nil, errors.New("record dependencies are unavailable")
	}
	var members []record.Issue
	err := store.TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		members, err = s.records.TreeIssues(ctx, tx, tree)
		return err
	})
	return members, err
}

// childUnderAcceptedParent is what release_children and rerun_child answer for an issue whose
// ancestor the daemon has already accepted, naming the ancestor and what undoes the refusal.
// Both routes say one sentence, because they refuse for one reason: a parent is accepted only once
// no issue beneath it has work still to happen (record.WorkBeneath), so nothing enters the workflow
// beneath an issue already accepted. The head is the one the last step of the ancestor's task
// passed, which is what record.Accepted means for every plan (a plan with no reviewer step has no
// reviewed head). operation is what the caller would do again once the ancestor has closed.
func childUnderAcceptedParent(child, ancestor, operation string) string {
	return fmt.Sprintf("%[1]s is beneath %[2]s, whose head the last step of its task passed and the daemon has already accepted, and work entering the workflow beneath %[2]s now would let it merge a head that does not carry that work; %[3]s once %[2]s has closed, where %[2]s is not the tree's root",
		child, ancestor, operation)
}

// architectForIssue authorizes an architect's operation on a recorded issue it owns, an architect
// of the issue's tree now (architectOfRecord), and returns the grant and that record.
func (s *server) architectForIssue(w http.ResponseWriter, r *http.Request, grantID, issue string) (credential.Grant, record.Issue, bool) {
	grant, recorded, ok := s.architectOfRecord(w, r, grantID, issue)
	if !ok || s.notRecorded(w, r, recorded) {
		return credential.Grant{}, record.Issue{}, false
	}
	return grant, *recorded, true
}

// architectOfRecord authorizes an architect's grant for issue, and answers the daemon's record of
// issue, nil where it holds none, which each caller answers in its own way. A recorded issue is
// the grant's only where its architect is an architect of the issue's tree now (ownedIssue,
// record.ArchitectOfTree), the rule every architect operation holds it to; any other is refused
// 403 ISSUE_OUTSIDE_TREE (notOwned).
func (s *server) architectOfRecord(w http.ResponseWriter, r *http.Request, grantID, issue string) (credential.Grant, *record.Issue, bool) {
	grant, ok := s.architectGrant(w, r, grantID)
	if !ok {
		return credential.Grant{}, nil, false
	}
	recorded, owned, err := s.ownedIssue(r.Context(), issue, grant.Claim)
	if s.notOwned(w, r, recorded, owned, err) {
		return credential.Grant{}, nil, false
	}
	return grant, recorded, true
}

// notOwned answers the refusal of an architect's request on an issue whose read of ownership
// (ownedIssue, ownedIssueInTree) failed, or found the issue recorded and owned by an architect of
// another tree, and says whether it refused.
func (s *server) notOwned(w http.ResponseWriter, r *http.Request, recorded *record.Issue, owned bool, err error) bool {
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read issue tree membership")
		return true
	}
	if recorded != nil && !owned {
		s.writeFailure(w, r, http.StatusForbidden, "ISSUE_OUTSIDE_TREE", "issue is outside the architect tree")
		return true
	}
	return false
}

// notRecorded refuses an architect's request on an issue the daemon holds no record of, and says
// whether it refused.
func (s *server) notRecorded(w http.ResponseWriter, r *http.Request, recorded *record.Issue) bool {
	if recorded == nil {
		s.writeFailure(w, r, http.StatusNotFound, "ISSUE_NOT_FOUND", "issue is not recorded")
		return true
	}
	return false
}

// requestFactID names one API request's fact. A grant serves every request its command makes, so
// the grant cannot name the request: each request is its own fact, applied by its one exchange.
func requestFactID(route string) string {
	return "api:" + route + ":" + rand.Text()
}

// applyFact applies one fact of a fact route and answers the empty object every fact route
// answers (AnswerEmptyObject), or the refusal the workflow committed.
func (s *server) applyFact(w http.ResponseWriter, r *http.Request, eventID string, fact intake.Fact, response any) {
	if s.factTaken(w, r, eventID, fact) {
		s.writeAnswer(w, r, AnswerEmptyObject, http.StatusOK, response)
	}
}

// factTaken applies one fact of a fact route and says whether the workflow took it, or writes the
// failure of the apply or the refusal the workflow committed and answers false. A route whose
// answer is not the empty object, register_plan's (AnswerPlanRegister), reads what it answers once
// the fact is taken and writes that itself.
func (s *server) factTaken(w http.ResponseWriter, r *http.Request, eventID string, fact intake.Fact) bool {
	if s.pool == nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "FACTS_UNAVAILABLE", "fact intake is unavailable")
		return false
	}
	result, err := s.apply(r.Context(), "api", eventID, fact)
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "FACT_APPLY_FAILED", "could not apply fact")
		return false
	}
	if result.Refusal != nil {
		s.writeRefusal(w, r, result.Refusal)
		return false
	}
	return true
}

func (s *server) gateRegister(w http.ResponseWriter, r *http.Request) {
	var req GateRegisterRequest
	if !s.readBody(w, r, &req, s.redeemIdentityCheck) || !s.requireFailureFields(w, r,
		field{"grantId", req.GrantID},
		field{"issue", req.Issue},
		field{"artifactId", req.ArtifactID},
	) {
		return
	}
	if !claim.IsIssueKey(req.Issue) {
		s.writeFailure(w, r, http.StatusBadRequest, "INVALID_ISSUE", "issue is not an issue key")
		return
	}
	if !validUUID(req.ArtifactID) {
		s.writeFailure(w, r, http.StatusBadRequest, "INVALID_ARTIFACT_ID", "artifactId must be a UUID")
		return
	}
	if req.Version < 1 {
		s.writeFailure(w, r, http.StatusBadRequest, "INVALID_VERSION", "version must be positive")
		return
	}
	if s.refuseBasisInput(w, r, req) {
		return
	}
	artifactID := strings.ToLower(req.ArtifactID)
	grant, recorded, ok := s.architectForIssue(w, r, req.GrantID, req.Issue)
	// The gate is the tree root's: its opening lets each issue of the whole tree start its task's
	// first step, so a child's document cannot stand in for the root's review.
	if !ok || !s.rootArchitectOf(w, r, grant, recorded, gateRoute) {
		return
	}
	step, ok := s.registeredStep(w, r, req.Step)
	if !ok {
		return
	}
	// The issue is read before the approval, so every review that read does not show has a later
	// event sequence: a review the gate applies after this read places after it. The same read
	// names the issue's parent, which a basis and the view fact walk up from. The read's own time
	// is taken before the approval too, so the verdict it carries is marked no earlier than the
	// moment Dispatch gave it.
	root, ok := s.gateIssue(w, r, req.Issue)
	if !ok {
		return
	}
	since, readAt := root.LastSeq, time.Now().UTC()
	approval, ok := s.documentOfIssue(w, r, artifactID, req.Issue, "register_gate")
	if !ok {
		return
	}
	// Each step records its own document, so a registration of another of the issue's documents
	// would hold the step open for ever with a document no approval of it opens. A deployment
	// that gates no step asks nobody, so nothing turns on which document its one record names,
	// and it takes whatever the architect registers, as it always has under `gates.design: off`.
	if len(s.steps) > 0 && !stepDocument(step, approval) {
		s.writeFailure(w, r, http.StatusConflict, "GATE_STEP_DOCUMENT_MISMATCH", fmt.Sprintf(
			"%s is not the %s step's document of %s; that step records the issue's %s", artifactID, step, req.Issue, step.Document()))
		return
	}
	// The version registered is the caller's; only Dispatch's read says the document has it. A
	// version Dispatch does not show would record a gate no person's review can open.
	if req.Version > approval.LatestVersion {
		s.writeFailure(w, r, http.StatusConflict, "VERSION_NOT_IN_DISPATCH", fmt.Sprintf(
			"Dispatch shows %s at version %d, not %d; register the version you requested approval of", artifactID, approval.LatestVersion, req.Version))
		return
	}
	// What this read found of the person's review, and who gave it, travels with the registration,
	// so a spec a person approved or asked changes of before the architect registered is applied at
	// once: the gate opens, or closes with the architect told. The read's own start is its sequence
	// alone: no time this read shows is the read's own (the latest review's time is that review's),
	// and every act Dispatch records after the read carries a later sequence. The approval request
	// the read found open, and whose turn it waits on, travel with it too, for the registration to
	// mirror.
	//
	// What the read records is the one rule the gate seed applies too (intake.ReadApproval), so the
	// two record the same of one Dispatch body: with a Dispatch that sends digest_owed, the
	// approval Dispatch shows at the version the person approved, which can be below the latest,
	// with its reviewer, also while the digest is owed (R3 of dispatch://INFRA-6065), and, where
	// no digest is owed, the verdict at the latest version, marked by the read: the root's sequence
	// and the read's own time, each raised to the review's where Dispatch's runs ahead, so no review
	// the read shows is marked after the verdict it gave (registeredVerdict in the workflow).
	read := intake.ReadApproval(approval, since, readAt, false)
	fact := intake.GateRegistered{Issue: req.Issue, Step: step, ArtifactID: artifactID, Version: req.Version, ReviewedBy: read.Actor,
		DispatchVersion: approval.LatestVersion, Since: record.EventMark{Seq: since},
		RequestAsk: approval.AskID, RequestWaitsOnAgent: approval.AskID != "" && approval.WaitingOn == "agent",
		DigestOwed: read.DigestOwed, Verdict: read.Verdict, VerdictMark: read.VerdictMark, CurrentSHA256: read.CurrentSHA256,
		By: grant.Claim, Generation: recorded.Generation}
	switch read.Kind {
	case intake.DispatchArtifactApproved:
		fact.ApprovedVersion, fact.ApprovedMark = read.Version, read.Mark
	case intake.DispatchArtifactChangesRequested:
		fact.ChangesRequestedVersion, fact.ChangesReason, fact.ChangesRequestedMark = read.Version, read.Reason, read.Mark
	}
	// A basis is checked against everything Dispatch shows of it and of the root, and recorded with
	// the registration, or the call is refused and records nothing. Every registration of the spec
	// step records the view fact (R4): on a basis, the ancestor it rests on, which the basis check
	// read the root as a view on; otherwise whatever viewFact reads.
	if req.basisNamed() {
		if fact.Basis, ok = s.registrationBasis(w, r, grant, req, step, root, artifactID, approval); !ok {
			return
		}
	}
	switch {
	case step != record.DesignStepSpec:
	case fact.Basis != nil:
		fact.ViewOf = fact.Basis.Issue
	default:
		if fact.ViewOf, ok = s.viewFact(w, r, root); !ok {
			return
		}
	}
	// A re-admitted root's architect registers its spec again, often at the same version: each
	// generation's registration is its own fact. The fact's id names the read as well as the
	// version: a second registration at one version carries what Dispatch showed when it ran, so a
	// retry of one read stays one fact while a new read — a review or a version since — is a new
	// fact the handlers see. It names what the read found of Dispatch's hash gate as well
	// (dispatch.Approval.DigestFound), so a read whose only change is the digest Dispatch filled
	// since is a new fact, while a read of a Dispatch that sends no digest field keeps the id it
	// always had. The
	// ancestor's document is read too, and moves on no event of the root's, so the id names what
	// was read of it: the basis document, its version and the request a pending basis waits on,
	// and the ancestor the view fact names. A registration with no basis
	// after one with a basis at the same version and sequence is a new fact, not a duplicate that
	// answers 200 and changes nothing. The record is read as well: the id names how many times the
	// step's basis has moved (record.DesignGate.BasisMoves, stepBasisMoves), so a call made
	// again over a step whose basis a registration has moved since, as a registration with no basis
	// over a step a pending basis left waiting, or one on that pending basis again after the wait
	// ended, is a new fact the handlers apply, while a call made again over a step whose basis its
	// first attempt left as it was stays one.
	var basisMoves int
	if basisMoves, ok = s.stepBasisMoves(w, r, req.Issue, step); !ok {
		return
	}
	id := fmt.Sprintf("gate:%s:%d:%s:%s:%d:%d", req.Issue, recorded.Generation, step, artifactID, req.Version, since) + approval.DigestFound()
	if fact.Basis != nil {
		id += fmt.Sprintf(":basis:%s:%d", fact.Basis.ArtifactID, fact.Basis.Version)
		if fact.Basis.Pending != nil {
			id += ":pending:" + fact.Basis.Pending.Ask
		}
	}
	if fact.ViewOf != "" {
		id += ":view-of:" + fact.ViewOf
	}
	if basisMoves > 0 {
		id += fmt.Sprintf(":basis-moves:%d", basisMoves)
	}
	if s.gateRead != nil {
		s.gateRead(r.Context(), req.Issue)
	}
	s.applyFact(w, r, id, fact, GateRegisterResponse{})
}

// stepBasisMoves is how many times the basis of step of issue has moved in its generation, as
// the record shows it now (record.DesignGate.BasisMoves), zero for a step with no row, which a
// register_gate fact's id names (gateRegister). A failed read refuses the call with
// RECORD_UNAVAILABLE and records nothing.
func (s *server) stepBasisMoves(w http.ResponseWriter, r *http.Request, issue string, step record.DesignStep) (int, bool) {
	if s.pool == nil || s.records == nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read the design gate of "+issue)
		return 0, false
	}
	var moves int
	if err := store.TransactWith(r.Context(), s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		gates, err := s.records.GatesOf(ctx, tx, issue)
		moves = gates[step].BasisMoves
		return err
	}); err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read the design gate of "+issue)
		return 0, false
	}
	return moves, true
}

// registeredStep is the design-gate step a registration records, from the step the call named and
// the steps the deployment gates.
//
// A deployment that gates no step records the step spec and the registration opens it at once,
// whatever step the call named: no person approves anything there, so the step the call names
// decides nothing. A deployment that gates one step takes a call that names none as that step,
// which is every call a one-step deployment's architect makes. A deployment of several steps
// needs the call to say which one it registers, since the document alone would leave the daemon
// guessing.
//
// A deployment that gates spec and not criteria also takes criteria, for the root's Verification
// document (record.TakesStep): that step is not one every root must register, and a root that
// registers it is held on it as on the spec (record.TreeSteps), so one approval of both documents
// opens the tree. Any other step the deployment does not gate is refused.
func (s *server) registeredStep(w http.ResponseWriter, r *http.Request, named record.DesignStep) (record.DesignStep, bool) {
	switch {
	case len(s.steps) == 0:
		return record.DesignStepSpec, true
	case named == "" && len(s.steps) == 1:
		return s.steps[0], true
	case named == "":
		s.writeFailure(w, r, http.StatusBadRequest, "GATE_STEP_REQUIRED", fmt.Sprintf(
			"this deployment gates the design-gate steps %s; name the step this document is for", stepNames(s.steps)))
		return "", false
	case !record.TakesStep(s.steps, named):
		s.writeFailure(w, r, http.StatusConflict, "GATE_STEP_NOT_CONFIGURED", fmt.Sprintf(
			"this deployment does not gate the design-gate step %s; it gates %s", named, stepNames(s.steps)))
		return "", false
	}
	return named, true
}

// stepNames is steps as a refusal names them, in the order the deployment gates them.
func stepNames(steps []record.DesignStep) string {
	return strings.Join(record.StepNames(steps), ", ")
}

// stepDocument says whether document is the one the step records of its issue (stepRecords).
func stepDocument(step record.DesignStep, document dispatch.Approval) bool {
	return stepRecords(step, document.Primary, document.Role)
}

// stepRecords says whether a document that is its issue's primary document or not (primary) and
// plays role beside it is the one step records of its issue: the issue's primary document for
// spec, and its Verification document for criteria. It is the one statement of that binding,
// which a registration's document (stepDocument) and the parts a view is read by (documentPart)
// both read.
func stepRecords(step record.DesignStep, primary bool, role string) bool {
	switch step {
	case record.DesignStepSpec:
		return primary
	case record.DesignStepCriteria:
		return role == dispatch.ArtifactRoleVerification
	}
	return false
}

// gateIssue reads the issue a registration is for as Dispatch shows it: its latest event sequence,
// its parent and its documents. A failed read records nothing, so the architect's register_gate
// retries.
func (s *server) gateIssue(w http.ResponseWriter, r *http.Request, issue string) (dispatch.Issue, bool) {
	if s.dispatch == nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "DISPATCH_UNAVAILABLE", "Dispatch is unavailable")
		return dispatch.Issue{}, false
	}
	current, err := s.dispatch.IssueRow(r.Context(), issue)
	if err != nil {
		s.refuseFailedRead(w, r, &readFailure{what: issue, err: err})
		return dispatch.Issue{}, false
	}
	return current, true
}

// documentOfIssue refuses a document the issue does not carry, as the shipped daemon does: an
// already-approved document of any other issue would otherwise open this gate, or give this issue
// another issue's plan. A failed read records nothing, so the architect's operation, which the
// refusal names, retries. It returns the approval it read.
func (s *server) documentOfIssue(w http.ResponseWriter, r *http.Request, artifactID, issue, operation string) (dispatch.Approval, bool) {
	if s.dispatch == nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "DISPATCH_UNAVAILABLE", "Dispatch is unavailable")
		return dispatch.Approval{}, false
	}
	approval, err := s.dispatch.Approval(r.Context(), artifactID)
	switch {
	case dispatch.Missing(err), err == nil && approval.IssueKey != issue:
		s.writeFailure(w, r, http.StatusNotFound, "ARTIFACT_NOT_ON_ISSUE", fmt.Sprintf("%s is not a document of %s", artifactID, issue))
		return dispatch.Approval{}, false
	case err != nil:
		s.refuseDispatchRead(w, r, artifactID, operation)
		return dispatch.Approval{}, false
	}
	return approval, true
}

// releasableChild accepts an issue of the architect's tree that has not entered the workflow and
// that the architect owns: a triage, backlog, or icebox issue whose Dispatch parent chain reaches
// the grant's tree through issues of its own project alone, through the grant's own issue for a
// sub-architect. The record cannot answer, since it holds a child only once the child is todo,
// and a root that queued in admission before a person made it a child of the tree is recorded in
// a tree of its own until the release adopts it
// (adoptReleasedChildren); the shipped daemon checks the same membership over its mirrored issue
// graph. An issue already in the workflow is refused, since writing todo would move an in-progress
// child back.
//
// A sub-architect releases only issues under its own, as it runs again only those
// (childOfTree): the tree root, its own issue, a sibling of it and an issue under a sibling
// are another architect's, and are refused ISSUE_NOT_OWNED. That is judged before the status, so a
// sub-architect that names the running root or a running sibling is told the issue is not its own,
// not that it already runs; a chain that never reaches the tree is outside it, whoever asks. The
// tree root's architect owns every issue of its tree, and its answers come in this order: the
// status, then the tree.
//
// A child already todo is neither: todo is what this call writes, so it needs no write. It is
// accepted, which is what makes the architect's retry of a wave Dispatch failed part way through
// finish it, and waveRelease records it if nothing has (enterTodoChild).
func (s *server) releasableChild(w http.ResponseWriter, r *http.Request, grant credential.Grant, key string, read issueReader) (child dispatch.Issue, write bool, ok bool) {
	child, found := read(w, r, key)
	if !found {
		return dispatch.Issue{}, false, false
	}
	// inTree walks the child's Dispatch parent chain up to the tree root (treeChain), and says
	// whether the chain passed the grant's own issue on the way.
	inTree := func() (throughGrant, ok bool) {
		below, ok := s.treeChain(w, r, key, child, grant.Tree, read)
		return slices.Contains(below, grant.Issue), ok
	}
	byRoot := claim.IsTreeRoot(grant.Issue, grant.Tree)
	if !byRoot {
		// The tree root is in the tree and under no issue of it; any other issue is in the tree
		// when its chain reaches the root.
		under := false
		if key != grant.Tree {
			if under, ok = inTree(); !ok {
				return dispatch.Issue{}, false, false
			}
		}
		if !under {
			s.notUnder(w, r, "release_children", key, grant)
			return dispatch.Issue{}, false, false
		}
	}
	write = true
	switch child.Status {
	case "triage", "backlog", "icebox":
	case "todo":
		write = false
	default:
		s.writeFailure(w, r, http.StatusConflict, "ISSUE_ALREADY_RELEASED", fmt.Sprintf("%s is %s; release_children releases only a triage, backlog, or icebox child", key, child.Status))
		return dispatch.Issue{}, false, false
	}
	if byRoot {
		if _, ok = inTree(); !ok {
			return dispatch.Issue{}, false, false
		}
	}
	return child, write, true
}

// treeChain walks the Dispatch parent chain of key, as read shows it (issue), up to tree, the
// architect's, and answers the ancestors it passed below tree, nearest first: the membership of an
// issue the record cannot answer for, since it holds a child only once the child is todo. It is
// the one walk release_children (releasableChild) and register_plan (planOwner) make, reading each
// ancestor through read, which answers its own failures. A chain that ends, or comes round on
// itself, before tree is answered 403 ISSUE_OUTSIDE_TREE.
//
// The walk ends before the first ancestor of another project than key's, by the one rule for the
// project of a key (claim.KeyOfProject), as the daemon's own read of a queued root's chain does
// (daemon's chainOf): that ancestor's own project's daemon runs its tree, so an issue under it is at
// the top of a tree of its own, outside every tree above it, and an issue of another project is in
// no tree of this one. That end is answered 403 ISSUE_OUTSIDE_TREE too, and its message says why
// and what runs the issue: it names that ancestor, the issue at the top of a tree of its own just
// below it (key, or the last ancestor the walk passed) and key's project (claim.ProjectOfKey), whose
// daemon runs that tree once that issue has the legion label and is todo.
func (s *server) treeChain(w http.ResponseWriter, r *http.Request, key string, issue dispatch.Issue, tree string, read issueReader) (below []string, ok bool) {
	project := claim.ProjectOfKey(key)
	var why string
	for parent := issue.Parent; parent != nil && *parent != key && !slices.Contains(below, *parent); {
		if !claim.KeyOfProject(project, *parent) {
			top, under := key, "its parent "+*parent+" is of another project"
			if len(below) > 0 {
				top = below[len(below)-1]
				under = fmt.Sprintf("it is under %s, whose parent %s is of another project", top, *parent)
			}
			why = fmt.Sprintf(": %s, so %s is at the top of a tree of its own, which the daemon of its own project, %s, runs once %s has the legion label and is todo",
				under, top, project, top)
			break
		}
		if *parent == tree {
			return below, true
		}
		below = append(below, *parent)
		ancestor, found := read(w, r, *parent)
		if !found {
			return nil, false
		}
		parent = ancestor.Parent
	}
	s.writeFailure(w, r, http.StatusForbidden, "ISSUE_OUTSIDE_TREE", fmt.Sprintf("%s is outside the architect tree %s%s", key, tree, why))
	return nil, false
}

// maxChildReleaseAttempts and childReleaseBackoff bound release_children's retries of a todo child
// whose parent is not yet recorded (scheduleChildReleaseRetry).
const (
	maxChildReleaseAttempts = 3
	childReleaseBackoff     = time.Second
)

// enterTodoChild records a released child Dispatch already shows todo that the daemon has no
// record of. The workflow records a child from an observation of it in todo while its tree is live
// (workflow's recordChildUnderLiveTree), and a child set todo before its tree was live, by a person
// or another session, has none: the release writes it nothing, and Dispatch would make no event for
// a status the issue already has. So the release applies Dispatch's view of the child, as just read,
// as that observation, at the child's own Dispatch sequence: the child takes the path its todo event
// would, recorded under the live tree and started once its gate is open, and a live event of it
// from before the read stops at the sequence fence. The view applies only while the child stays
// unrecorded (intake.DispatchIssue.Observed): an event that recorded it meanwhile has the record
// carried on by the child's own events, each with its actor. A child already recorded in the
// grant's tree — by the earlier attempt of a wave this call retries, or by the release's adoption
// of a root that queued in admission (adoptReleasedChildren) — has had that observation. One
// recorded in any other tree is not that tree's, and is answered CHILD_IN_OTHER_TREE; the adoption
// leaves none.
//
// The workflow records a child only under a recorded parent. A parent this same wave writes todo is
// recorded by its own write first (waveRelease, releaseOrder); one outside the wave, or one the
// record could not take, may still be unrecorded. A child the observation did not record is
// answered CHILD_NOT_RECORDED, retryable: each attempt is its own fact (requestFactID), so the
// retry applies the observation again once the parent is recorded. Its durable retry record bounds
// attempts with exponential backoff; after the limit, it queues one notice to the architect that
// released the child (scheduleChildReleaseRetry) instead of asking an architect to retry forever.
//
// A child the apply did not record while it, or an unrecorded issue of its parent chain up to the
// first recorded one, resolves to a repository left out because GitHub did not answer its read of
// the repository — its GitHub App installation read, or its default-branch read past GitHub's rate
// limit — (Options.RepositoryUnread) ends nothing, and is answered by what the daemon will do once
// GitHub answers and it recovers that repository's issues from Dispatch's listing. When every
// unrecorded issue of that chain is todo (Dispatch shows it, or this wave writes it: todoNow), on
// any repository, the chain is recorded under the recorded one, parents first, by the recovery or
// by those issues' own events (one on a served repository whose event the consumer has not
// applied yet, or one on another unread repository that recovers later): the child stands
// released, neither started nor held, with nothing to retry, and the recovery tells the architect
// that owns the child's parent, else the tree root's architect, if it did not record it after all.
// Otherwise the chain stops at a parent that is not todo (one in backlog, say), which nothing will
// record: the child stands released too, and the architect that released it is told at once that
// it waits for that parent's release. Either way the wave goes on: the answer is the unread
// repository (the child pending), and ok is false only when the answer was written (a read
// failed).
// CHILD_NOT_RECORDED's few quick retries would run out in seconds of an outage and say the parent
// never reached the daemon, and an error would leave the rest of the wave unreleased.
func (s *server) enterTodoChild(w http.ResponseWriter, r *http.Request, grant credential.Grant, child dispatch.Issue, read issueReader, todoNow func(string) bool) (string, bool) {
	recorded, err := s.recordedIssue(r.Context(), child.Key)
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", fmt.Sprintf("could not read the record of %s", child.Key))
		return "", false
	}
	if recorded != nil && recorded.Tree != grant.Tree {
		refusal := intake.ChildInOtherTree(child.Key, recorded.Tree, grant.Tree)
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return "", false
	}
	if recorded != nil {
		return "", s.clearChildReleaseRetry(w, r, child.Key)
	}
	observed := intake.ObservedIssue(child)
	if s.prepare != nil {
		prepared, err := s.prepare(r.Context(), observed)
		var later *intake.RetryLater
		switch {
		case errors.As(err, &later):
			s.writeFailure(w, r, http.StatusConflict, "CHILD_RELEASE_BACKOFF", fmt.Sprintf("%s: %v; retry after %s", child.Key, err, later.After))
			return "", false
		case err != nil:
			s.writeFailure(w, r, http.StatusBadGateway, "REPOSITORY_READ_FAILED", fmt.Sprintf("could not read the repository of %s: %v; retry release_children", child.Key, err))
			return "", false
		}
		observed = prepared
	}
	if _, err := s.apply(r.Context(), "api", requestFactID("waves/release"), observed); err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "FACT_APPLY_FAILED", fmt.Sprintf("could not record %s", child.Key))
		return "", false
	}
	if recorded, err = s.recordedIssue(r.Context(), child.Key); err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", fmt.Sprintf("could not read the record of %s", child.Key))
		return "", false
	}
	if recorded != nil {
		return "", s.clearChildReleaseRetry(w, r, child.Key)
	}
	parent := observed.Parent
	if s.unread != nil {
		repo, ok, handled := s.enterOnUnreadRepository(w, r, grant, child, observed.ResolvedRepo, read, todoNow)
		if handled {
			return repo, ok
		}
	}
	return "", s.scheduleChildReleaseRetry(w, r, grant, child, parent)
}

// enterOnUnreadRepository is enterTodoChild's answer for a todo child its apply did not record,
// on resolved, when it or its parent chain is on an unread repository (handled); a child neither
// is on is not its to answer. It walks the chain up from the child's parent to the first recorded
// issue, reading each from Dispatch (read), and answers as enterTodoChild says: the unread
// repository, and whether the wave goes on (false once a read failed and its answer is written).
func (s *server) enterOnUnreadRepository(w http.ResponseWriter, r *http.Request, grant credential.Grant, child dispatch.Issue, resolved string, read issueReader, todoNow func(string) bool) (repo string, ok, handled bool) {
	if s.unread(resolved) {
		repo = resolved
	}
	// chain is every unrecorded issue from the child's parent up to the first recorded one.
	var chain []dispatch.Issue
	seen := map[string]bool{child.Key: true}
	for key := intake.ObservedIssue(child).Parent; key != "" && !seen[key]; {
		seen[key] = true
		above, err := s.recordedIssue(r.Context(), key)
		if err != nil {
			s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", fmt.Sprintf("could not read the record of %s", key))
			return "", false, true
		}
		if above != nil {
			break
		}
		issue, read := read(w, r, key)
		if !read {
			return "", false, true
		}
		chain = append(chain, issue)
		if repo == "" && issue.ResolvedRepo != "" && s.unread(issue.ResolvedRepo) {
			repo = issue.ResolvedRepo
		}
		key = intake.ObservedIssue(issue).Parent
	}
	if repo == "" {
		return "", false, false
	}
	parent := intake.ObservedIssue(child).Parent
	var stop *dispatch.Issue
	for i := range chain {
		if chain[i].Status != "todo" && !todoNow(chain[i].Key) {
			stop = &chain[i]
			break
		}
	}
	// Every unrecorded issue up to the recorded one is todo: the recovery, or those issues' own
	// events on a served repository (a consumer behind, or another repository that recovers
	// later), record the chain under the recorded one, parents first. Nothing is told now: a child
	// still unrecorded when the repository's recovery has run is named then (tellReleaseWaits).
	if stop == nil {
		if !s.clearChildReleaseRetry(w, r, child.Key) {
			return "", false, true
		}
		ok := s.tellReleaseWait(w, r, grant, child, parent, repo, "")
		if ok {
			s.log.Info("api: release_children's todo child waits for GitHub to answer its repository's installation or default-branch read; the daemon records it then",
				"issue", child.Key, "tree", grant.Tree, "repo", repo)
		}
		return repo, ok, true
	}
	blocker := *stop
	if !s.clearChildReleaseRetry(w, r, child.Key) {
		return "", false, true
	}
	return repo, s.tellReleaseWait(w, r, grant, child, parent, repo, fmt.Sprintf(
		"%s is todo but not recorded: the daemon records a child only under a recorded parent, and %s, on its parent chain, is %s and not recorded, so the recovery of %s (left out for now because GitHub did not answer its App installation read, or its default-branch read past GitHub's rate limit) will not record %s either. Release %s first, then release %s again.",
		child.Key, blocker.Key, blocker.Status, repo, child.Key, blocker.Key, child.Key)), true
}

// tellReleaseWait leaves child, released in grant's tree under parent, to the recovery of the
// unread repo (Options.AwaitRecovery), which tells an architect if it is still unrecorded then,
// and, when reason is given, tells the architect that released it at once in a
// child-release-stalled notice. The notice answers that architect's own release, so it is queued
// on that architect's own issue (grant.Issue): the owner walk takes it to that architect while it
// holds its role, and on up the tree once it does not, where a notice queued on the tree root
// would reach the root's architect even for a sub-architect's release. It reports whether the
// wave goes on: false once an answer is written, the notice's write having failed or the retry
// scheduled.
//
// The daemon may refuse the wait: repo was unread when this request read it, and its recovery has
// stopped waiting on GitHub for it since (Options.AwaitRecovery answering false). A child left to
// that recovery would be read by no pass and named to no architect, while this route had answered
// it released, so it is answered as a child on no unread repository is, with the child-release
// retry (scheduleChildReleaseRetry), and the notice is not written: its reason says the
// repository is left out, which the daemon has just said it no longer is.
func (s *server) tellReleaseWait(w http.ResponseWriter, r *http.Request, grant credential.Grant, child dispatch.Issue, parent, repo, reason string) bool {
	if s.await != nil && !s.await(repo, grant.Tree, child.Key, parent) {
		s.log.Info("api: release_children's child was on a repository the daemon no longer holds unread, so its release is retried rather than left to a recovery",
			"issue", child.Key, "tree", grant.Tree, "repo", repo)
		return s.scheduleChildReleaseRetry(w, r, grant, child, parent)
	}
	if reason == "" {
		return true
	}
	// The notice is its own transaction, so it owns the commit hook its write registers (the
	// daemon's projectRecords, store.OnCommit), as ApplyFact does for a fact's rows.
	if err := store.Transact(r.Context(), s.pool, func(ctx context.Context, tx pgx.Tx) error {
		row, err := record.NewOutboxRow(grant.Issue, record.Notice{Kind: "child-release-stalled", Role: claim.RoleArchitect, Reason: reason}, time.Now().UTC())
		if err != nil {
			return err
		}
		return s.records.Enqueue(ctx, tx, row)
	}); err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "NOTICE_UNAVAILABLE", fmt.Sprintf("could not tell the architect that %s waits", child.Key))
		return false
	}
	return true
}

// pendingAncestor is the nearest issue of child's parent chain, through the wave's own children
// (byKey), that pending names, and the unread repository it waits on; none when the chain leaves
// the wave first.
func pendingAncestor(child dispatch.Issue, byKey map[string]releasedChild, pending map[string]string) (string, string) {
	seen := map[string]bool{child.Key: true}
	for parent := child.Parent; parent != nil && !seen[*parent]; {
		if repo, waits := pending[*parent]; waits {
			return *parent, repo
		}
		above, inWave := byKey[*parent]
		if !inWave {
			return "", ""
		}
		seen[*parent] = true
		parent = above.view.Parent
	}
	return "", ""
}

func (s *server) clearChildReleaseRetry(w http.ResponseWriter, r *http.Request, issue string) bool {
	if err := store.Transact(r.Context(), s.pool, func(ctx context.Context, tx pgx.Tx) error {
		return s.records.DeleteReleaseRetry(ctx, tx, issue)
	}); err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", fmt.Sprintf("could not clear the release retry of %s", issue))
		return false
	}
	return true
}

// scheduleChildReleaseRetry answers a todo child the release could not record because its parent
// has not reached the daemon: CHILD_NOT_RECORDED with the backoff before the next attempt, the
// backoff itself while one runs, and after maxChildReleaseAttempts CHILD_RELEASE_STALLED, with one
// child-release-stalled notice queued on the releasing architect's own issue (grant.Issue), as
// tellReleaseWait queues its own. The retry is the child's, and every architect that may release
// the child shares it, so only the call that runs out the attempts queues the notice, and only its
// answer names the architect it told. A later call is told the notice was queued when the attempts
// ran out, naming no issue: the retry does not record whose call that was.
func (s *server) scheduleChildReleaseRetry(w http.ResponseWriter, r *http.Request, grant credential.Grant, child dispatch.Issue, parent string) bool {
	now := time.Now().UTC()
	var retry record.ReleaseRetry
	var exhausted, told, backoff bool
	// The retry is its own transaction, so it owns the commit hook the stalled notice's write
	// registers (the daemon's projectRecords, store.OnCommit), as ApplyFact does for a fact's rows.
	if err := store.Transact(r.Context(), s.pool, func(ctx context.Context, tx pgx.Tx) error {
		current, err := s.records.ReleaseRetry(ctx, tx, child.Key)
		if err != nil {
			return err
		}
		switch {
		case current != nil && current.Sequence == child.LastSeq && current.Exhausted:
			retry, exhausted = *current, true
			return nil
		case current != nil && current.Sequence == child.LastSeq && now.Before(current.NextAt):
			retry, backoff = *current, true
			return nil
		case current != nil && current.Sequence == child.LastSeq:
			retry = *current
			retry.Attempts++
		default:
			retry = record.ReleaseRetry{Issue: child.Key, Sequence: child.LastSeq, Attempts: 1}
		}
		retry.NextAt = now.Add(childReleaseBackoff << (retry.Attempts - 1))
		retry.Exhausted = retry.Attempts >= maxChildReleaseAttempts
		if retry.Exhausted {
			row, err := record.NewOutboxRow(grant.Issue, record.Notice{Kind: "child-release-stalled", Role: claim.RoleArchitect,
				Reason: fmt.Sprintf("%s is todo but its parent %s has not reached the daemon after %d releases; inspect the tree before trying again", child.Key, parent, retry.Attempts)}, now)
			if err != nil {
				return err
			}
			if err := s.records.Enqueue(ctx, tx, row); err != nil {
				return err
			}
			exhausted, told = true, true
		}
		return s.records.PutReleaseRetry(ctx, tx, retry)
	}); err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RETRY_UNAVAILABLE", fmt.Sprintf("could not record the release retry of %s", child.Key))
		return false
	}
	if exhausted {
		notified := "a child-release-stalled notice was queued when the attempts ran out"
		if told {
			notified = fmt.Sprintf("the architect of %s was notified", grant.Issue)
		}
		s.writeFailure(w, r, http.StatusConflict, "CHILD_RELEASE_STALLED", fmt.Sprintf("%s is todo but its parent %s has not reached the daemon after %d attempts; %s", child.Key, parent, retry.Attempts, notified))
		return false
	}
	if backoff {
		s.writeFailure(w, r, http.StatusConflict, "CHILD_RELEASE_BACKOFF", fmt.Sprintf("%s is waiting for %s's release; retry after %s", child.Key, parent, time.Until(retry.NextAt).Round(time.Millisecond)))
		return false
	}
	s.writeFailure(w, r, http.StatusConflict, "CHILD_NOT_RECORDED", fmt.Sprintf("%s is todo but not recorded: the daemon records a child only under a recorded parent (%s) of a live tree; retry after %s", child.Key, parent, childReleaseBackoff<<(retry.Attempts-1)))
	return false
}

// issueReader reads one issue for a request, answering its own failures.
type issueReader func(w http.ResponseWriter, r *http.Request, key string) (dispatch.Issue, bool)

// cachedIssueReader reads each issue from Dispatch once per request. A wave's children share the
// ancestors between them and the tree root, and the membership walk read every one of them again
// for every child.
//
// An issue whose read fails (dispatch.Client.IssueRow), other than one Dispatch says does not
// exist, is read from the project's listing instead, once per request (listedIssues). The read of
// one issue can fail while the listing, which the daemon's boot reads in full, still carries the
// issue; reading it from the listing keeps release_children from answering 502 for such a child
// and leaving it, already todo, unrecorded. A release needs only what the listing carries: the
// status, the parent chain, the blockers and the issue's sequence. An issue the listing does not
// carry either is a failed read, answered 502 with both errors and the operation, which retries.
func (s *server) cachedIssueReader(operation string) issueReader {
	seen := map[string]dispatch.Issue{}
	var listed map[string]dispatch.IssueSummary
	var listErr error
	return func(w http.ResponseWriter, r *http.Request, key string) (dispatch.Issue, bool) {
		if issue, read := seen[key]; read {
			return issue, true
		}
		issue, err := s.dispatch.IssueRow(r.Context(), key)
		switch {
		case dispatch.Missing(err):
			s.writeFailure(w, r, http.StatusNotFound, "ISSUE_NOT_FOUND", fmt.Sprintf("%s is not a Dispatch issue", key))
			return dispatch.Issue{}, false
		case err != nil:
			if listed == nil && listErr == nil {
				listed, listErr = s.listedIssues(r.Context())
			}
			summary, inListing := listed[key]
			if !inListing {
				listing := "does not carry it"
				if listErr != nil {
					listing = fmt.Sprintf("failed too (%v)", listErr)
				}
				s.writeFailure(w, r, http.StatusBadGateway, "DISPATCH_FAILED", fmt.Sprintf("Dispatch read of %s failed (%v), and the project listing %s; retry %s", key, err, listing, operation))
				return dispatch.Issue{}, false
			}
			s.log.Warn("api: Dispatch's read of an issue failed, so the architect's operation read it from the project listing", "issue", key, "operation", operation, "error", err)
			issue = summary.Issue()
		}
		seen[key] = issue
		return issue, true
	}
}

// listedIssues is Dispatch's listing of the daemon's project, by key.
func (s *server) listedIssues(ctx context.Context) (map[string]dispatch.IssueSummary, error) {
	summaries, err := s.dispatch.ListIssues(ctx, s.dispatchProject, nil)
	if err != nil {
		return nil, err
	}
	listed := make(map[string]dispatch.IssueSummary, len(summaries))
	for _, summary := range summaries {
		listed[summary.Key] = summary
	}
	return listed, nil
}

// releaseChildrenRoute is release_children as a refusal and a status write name it, the operation
// the caller retries.
const releaseChildrenRoute = "release_children"

// waveRelease releases children of the architect's tree into its run. First every named key is
// taken through the project step (issueOfOwnProject): a key that is no issue key, or an issue of
// another Dispatch project, refuses the whole wave before any child is read, so no child of it is
// adopted, recorded or written. Then every child is checked (releasableChild: in the tree, owned by
// the calling architect, which for a sub-architect means under its own issue, and not yet in the
// workflow) before anything is written, so a wave that names one issue the architect does not own
// releases none; then a child recorded outside the tree joins it (adoptReleasedChildren), or the
// release answers why it cannot and writes nothing; then each triage, backlog or icebox child is
// written todo in Dispatch at the sequence of the request's own reading of it (setDispatchStatus)
// and recorded from its own write (recordOwnStatusWrite), and each child already todo is recorded
// (enterTodoChild). So a child is in the tree when the release answers it released, except a
// written child the record could not take yet, which its todo event records. A child that changed
// in Dispatch after the request read it refuses its write 409 ISSUE_CHANGED (releaseChanged), and
// what the request did before that write stands.
func (s *server) waveRelease(w http.ResponseWriter, r *http.Request) {
	var req WaveReleaseRequest
	if !s.readBody(w, r, &req, s.redeemIdentityCheck) || !s.requireFailureFields(w, r, field{"grantId", req.GrantID}) {
		return
	}
	grant, ok := s.architectGrant(w, r, req.GrantID)
	if !ok {
		return
	}
	if s.dispatch == nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "DISPATCH_UNAVAILABLE", "Dispatch is unavailable")
		return
	}
	if req.Issues == nil {
		req.Issues = []string{}
	}
	// A wave that names a child twice releases it once, at its first place: a second write would
	// make Dispatch append another todo event for the same move, the answer would name the child
	// twice, and releaseOrder would add up the child's depth once per naming, so it could sort the
	// child after a child of its own, which would then be applied before its parent is recorded.
	named := make(map[string]bool, len(req.Issues))
	req.Issues = slices.DeleteFunc(req.Issues, func(key string) bool {
		twice := named[key]
		named[key] = true
		return twice
	})
	for _, issue := range req.Issues {
		if !s.issueOfOwnProject(w, r, issue) {
			return
		}
	}
	// One wave's children share ancestors, and the walk to the tree root re-read each of them
	// per child: the reads are cached for the life of this request.
	read := s.cachedIssueReader(releaseChildrenRoute)
	children := make([]releasedChild, 0, len(req.Issues))
	for _, issue := range req.Issues {
		child, write, ok := s.releasableChild(w, r, grant, issue, read)
		if !ok {
			return
		}
		children = append(children, releasedChild{view: child, write: write})
	}
	// The records are read before the adoption writes anything, so releaseOutcome counts a child
	// the adoption started as one this request started.
	if err := s.readReleasedBefore(r.Context(), children); err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read the records of the children to release")
		return
	}
	// No child enters the workflow beneath an ancestor the daemon has already accepted: that
	// ancestor's own head is approved and on its way to the merge queue, and work released under
	// it now would let it merge a head that does not carry that work (dispatch://INFRA-980,
	// "Children first"). The whole wave is refused rather than part of it, as every other
	// refusal here is, so the architect retries one call. The chain is read from the records of
	// the architect's tree, starting at the Dispatch parent of a child the records do not hold
	// yet, and walks past a parent already done to whichever issue above it still merges. The
	// tree is read once for the whole wave, as every other read of this request is cached for
	// its life: one wave's children share their ancestors, and a transaction and a read of every
	// record of the tree per child bought nothing.
	if len(children) > 0 {
		members, err := s.treeMembers(r.Context(), grant.Tree)
		if err != nil {
			s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read the tree of the children to release")
			return
		}
		for _, child := range children {
			// Dispatch's parent is compared with the tree's records, so it is taken as the store
			// would keep it (storetext.Text).
			parent := storetext.Text(intake.ObservedIssue(child.view).Parent)
			if ancestor := record.AcceptedAncestorIn(members, grant.Tree, child.view.Key, parent); ancestor != "" {
				s.writeFailure(w, r, http.StatusConflict, "CHILD_UNDER_ACCEPTED_PARENT", childUnderAcceptedParent(child.view.Key, ancestor, "release it again"))
				return
			}
		}
	}
	if !s.adoptReleasedChildren(w, r, grant.Tree, children) {
		return
	}
	// A child the release writes todo under none of the wave's todo children is written, then
	// recorded from its own write in this request (recordOwnStatusWrite), not when the write's event
	// comes back through the Dispatch consumer; all of these are written before any is recorded, so
	// none holds back another's release. The rest go in one pass in releaseOrder, which takes a
	// parent the wave releases before its child (the workflow records a child only under a recorded
	// parent): each child Dispatch already showed todo is recorded from Dispatch's view of it
	// (enterTodoChild), which answers the request when it cannot record one (CHILD_NOT_RECORDED and
	// the like), and each child to write under one of those, directly or through other children to
	// write, is written and recorded after its parent. Neither its record nor its write goes before
	// that parent is recorded: a child applied then, from the request or from its write's event
	// delivered by a consumer that keeps up, would be recorded by no handler of the workflow, and
	// admission, which applies after it, would take one carrying the legion label for an orphan and
	// record it as a root of its own. A written child the record does not take still stands
	// released: Dispatch shows it todo, and its write's event records it when the consumer delivers
	// it, so that failure is logged and does not fail the release. A child the adoption moved into
	// the tree is written and recorded here like any other, already in the tree.
	//
	// Each child is written at the sequence of the request's own reading of it (child.view), the
	// reading the release judged it on, so a change Dispatch recorded since, a person's icebox among
	// them, refuses that write rather than being written over. The release then answers at once
	// (releaseChanged), and what it did before that write stands.
	ordered := releaseOrder(children)
	underTodo := underTodoChild(children)
	written := make(map[string]dispatch.Issue, len(ordered))
	// wrote is each child this request wrote todo, in the order written, which a refused write's
	// answer names.
	var wrote []string
	route := statusWriteRoute{name: releaseChildrenRoute, changed: func(reading dispatch.Issue) string { return releaseChanged(reading, wrote) }}
	caller := callerOf(grant)
	write := func(child releasedChild) bool {
		issue, ok := s.setDispatchStatus(w, r, route, caller, child.view, "todo")
		if ok {
			written[child.view.Key] = issue
			wrote = append(wrote, child.view.Key)
		}
		return ok
	}
	record := func(child releasedChild) {
		if failure := s.recordOwnStatusWrite(r.Context(), written[child.view.Key], claim.RoleArchitect, ""); failure != nil {
			s.log.Warn("api: release_children wrote a child todo, but the record did not take the write; the write's event will record it",
				"issue", child.view.Key, "code", failure.code, "reason", failure.message)
		}
	}
	for _, child := range ordered {
		if child.write && !underTodo[child.view.Key] && !write(child) {
			return
		}
	}
	for _, child := range ordered {
		if child.write && !underTodo[child.view.Key] {
			record(child)
		}
	}
	// A todo child left unrecorded because a repository it or its parent chain resolves to is
	// unread (Options.RepositoryUnread) ends nothing: enterTodoChild answers it as the recovery will
	// leave it and the wave goes on (pending, by key, with the unread repository). A child to write
	// under one of those is not written, since its parent is not recorded, and the architect that
	// released it is told to release it again; the recovery of that repository tells the architect
	// that owns each such child's parent, else the tree root's architect, of each child it left
	// unrecorded (the daemon's tellReleaseWaits).
	byKey := make(map[string]releasedChild, len(children))
	for _, child := range children {
		byKey[child.view.Key] = child
	}
	todoNow := func(key string) bool {
		if _, done := written[key]; done {
			return true
		}
		child, inWave := byKey[key]
		return inWave && !child.write
	}
	pending := map[string]string{}
	for _, child := range ordered {
		switch {
		case !child.write:
			repo, ok := s.enterTodoChild(w, r, grant, child.view, read, todoNow)
			if !ok {
				return
			}
			if repo != "" {
				pending[child.view.Key] = repo
			}
		case underTodo[child.view.Key]:
			if above, repo := pendingAncestor(child.view, byKey, pending); above != "" {
				pending[child.view.Key] = repo
				parent := intake.ObservedIssue(child.view).Parent
				if !s.tellReleaseWait(w, r, grant, child.view, parent, repo, fmt.Sprintf(
					"%s was not written todo: it is under %s, which is not recorded, and the daemon records a child only under a recorded parent; %s is left out for now because GitHub did not answer its App installation read, or its default-branch read past GitHub's rate limit. Release %s again once %s is recorded. If %s is still not recorded when the daemon recovers %s, the daemon tells the architect that owns %s, or the tree root's architect if %s is not recorded in this tree then.",
					child.view.Key, above, repo, child.view.Key, above, child.view.Key, repo, parent, parent)) {
					return
				}
				continue
			}
			if !write(child) {
				return
			}
			record(child)
		}
	}
	started, held, err := s.releaseOutcome(r.Context(), children)
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read what the released children wait on")
		return
	}
	s.writeAnswer(w, r, AnswerWaveRelease, http.StatusOK, WaveReleaseResponse{Released: req.Issues, Started: started, Held: held})
}

// releaseChanged is release_children's answer to Dispatch's ISSUE_CHANGED: the child at reading
// changed in Dispatch after the release read it, so its todo was refused and nothing of it was
// written. The release answers at once, and what it did before that write stands: the children it
// wrote todo, which wrote names in order, each recorded at the latest from its write's event; a
// child it adopted into the tree; and the record of a child that was already todo. The record takes
// nothing from the refused write. The architect reads the child again and calls the same wave
// again, which finds the children already written todo.
func releaseChanged(reading dispatch.Issue, wrote []string) string {
	before := "This request wrote no child todo before it."
	if len(wrote) > 0 {
		before = fmt.Sprintf("This request wrote %s todo before it: those writes stand, and the daemon records each of those children, at the latest from its write's event.",
			strings.Join(wrote, ", "))
	}
	return fmt.Sprintf("%[1]s changed in Dispatch after this release read it at sequence %[2]d, so %[1]s was not written todo, and the record takes nothing from that write. %[3]s "+
		"What else this request did before the refused write stands too: a child it adopted into the tree, and the record of a child that was already todo. "+
		"Read %[1]s again (dispatch read --issue %[1]s), decide again, and call release_children again with the same wave.",
		reading.Key, reading.LastSeq, before)
}

// releasedChild is one child of a release as its answer judges it: Dispatch's view of it as the
// request read it (releasableChild), whether the request writes it todo or finds it todo already,
// and its record as it stood before any of the request's writes (readReleasedBefore).
type releasedChild struct {
	view   dispatch.Issue
	write  bool
	before *record.Issue
}

// readReleasedBefore reads each child's record before the release writes anything, in one
// read-only transaction, so releaseOutcome can tell a first phase this request started from one
// the child was already in.
func (s *server) readReleasedBefore(ctx context.Context, children []releasedChild) error {
	if s.pool == nil {
		return errors.New("record dependencies are unavailable")
	}
	return store.TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		for i := range children {
			var err error
			if children[i].before, err = s.records.Issue(ctx, tx, children[i].view.Key); err != nil {
				return err
			}
		}
		return nil
	})
}

// releaseOrder is the wave in the request's order, except that each child comes after every child
// of the wave on its Dispatch parent chain: the workflow records a child only under a recorded
// parent, so a parent the wave releases must be recorded before its child is applied. A chain is
// followed through the wave's own children only, since a parent outside the wave is recorded or not
// whatever the order.
func releaseOrder(children []releasedChild) []releasedChild {
	byKey := make(map[string]releasedChild, len(children))
	for _, child := range children {
		byKey[child.view.Key] = child
	}
	depth := make(map[string]int, len(children))
	for _, child := range children {
		seen := map[string]bool{child.view.Key: true}
		for parent := child.view.Parent; parent != nil && !seen[*parent]; {
			above, inWave := byKey[*parent]
			if !inWave {
				break
			}
			seen[*parent] = true
			depth[child.view.Key]++
			parent = above.view.Parent
		}
	}
	ordered := slices.Clone(children)
	slices.SortStableFunc(ordered, func(a, b releasedChild) int { return cmp.Compare(depth[a.view.Key], depth[b.view.Key]) })
	return ordered
}

// underTodoChild names the written children of the wave that sit under a child of the wave Dispatch
// already showed todo, directly or through written children of the wave: those the release records
// only once enterTodoChild has recorded that todo child. A chain is followed through the wave's own
// children only.
func underTodoChild(children []releasedChild) map[string]bool {
	byKey := make(map[string]releasedChild, len(children))
	for _, child := range children {
		byKey[child.view.Key] = child
	}
	under := make(map[string]bool, len(children))
	for _, child := range children {
		if !child.write {
			continue
		}
		seen := map[string]bool{child.view.Key: true}
		for parent := child.view.Parent; parent != nil && !seen[*parent]; {
			above, inWave := byKey[*parent]
			if !inWave {
				break
			}
			if !above.write {
				under[child.view.Key] = true
				break
			}
			seen[*parent] = true
			parent = above.view.Parent
		}
	}
	return under
}

// releaseOutcome answers what this request did with each of its children, once its writes and
// observations are in, in the request's own order. It reads each child's record again and the
// mirror rows of the issues the children wait on with one query (blockers.Load), in one read-only
// transaction: a wave's children share the issues they wait on.
//
// A child is started when this request started its first phase (startedByRelease): the request
// records every child it releases, one it writes todo — out of backlog, or parked at done — by its
// own write (recordOwnStatusWrite), and one Dispatch already shows todo by Dispatch's view of it
// (enterTodoChild). Otherwise it is held when it waits on an issue that is not done, unless it is
// running a phase it was already in: what it waits on is judged from the blockers Dispatch showed
// the request (blockers.UnfinishedOf), which the workflow's enterChild held a recorded child at
// phase.Admitted on, and which still answers for a written child the workflow could not record yet
// (a parent outside the wave that the daemon does not record), whose write's event, when the
// consumer delivers it, enters it on that same wait.
//
// A child in neither started nor held can be waiting for its design gate, its written event,
// a decision that covers its line, or a free slot. A child already running before this request
// is also in neither list.
func (s *server) releaseOutcome(ctx context.Context, children []releasedChild) ([]string, []HeldChild, error) {
	if s.pool == nil {
		return nil, nil, errors.New("record dependencies are unavailable")
	}
	var waitedOn []string
	for _, child := range children {
		waitedOn = append(waitedOn, child.view.BlockedBy...)
	}
	// The mirror's rows are keyed by the Dispatch project key the issues are filed under, never
	// by the claim project token: a read with the token finds nothing wherever the two differ,
	// which in a deployment is always (Options.Project, Options.DispatchProject).
	started, held := []string{}, []HeldChild{}
	err := store.TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		rows, err := blockers.Load(ctx, tx, s.records, s.dispatchProject, waitedOn)
		if err != nil {
			return err
		}
		for _, child := range children {
			after, err := s.records.Issue(ctx, tx, child.view.Key)
			if err != nil {
				return err
			}
			switch {
			case startedByRelease(child.before, after):
				started = append(started, child.view.Key)
			case runsPhase(after):
			default:
				// The mirror's rows are keyed as the store keeps the keys (storetext.Strings).
				if unfinished := blockers.UnfinishedOf(rows, storetext.Strings(child.view.BlockedBy)); len(unfinished) > 0 {
					held = append(held, HeldChild{Issue: child.view.Key, BlockedBy: unfinished})
				}
			}
		}
		return nil
	})
	return started, held, err
}

// startedByRelease says whether the release started a child's first phase: its record after the
// release runs a phase of a run that, before it, had none — the child was unrecorded, still at
// phase.Admitted, or in an earlier run (a parked child at done) that the release's todo re-entered
// as a new generation. A record already running the same run, or a parked one the todo event has
// not reached yet, was started by no part of this request.
func startedByRelease(before, after *record.Issue) bool {
	if !runsPhase(after) {
		return false
	}
	return before == nil || before.Phase == phase.Admitted || before.Generation != after.Generation
}

// runsPhase says whether a recorded child is in a phase of a run: past phase.Admitted, where it
// waits to start, and short of phase.Done, where it stands out of the workflow until a todo
// re-enters it.
func runsPhase(issue *record.Issue) bool {
	return issue != nil && issue.Phase != phase.Admitted && issue.Phase != phase.Done
}

// adoptReleasedChildren moves into tree each released child recorded in another tree: a root that
// queued in admission (its own tree) before a person made it a child of tree, which no Dispatch
// event moves (admit's recordObservation keeps a recorded tree). The children are applied as one
// ChildAdoption fact, under the Dispatch parent the release read, and admission adopts them all
// or refuses the fact, writing nothing: a refusal is the release's answer, naming the child and
// why, and nothing more is written, Dispatch included. A wave with no such child applies no fact.
// An adopted child that waits on an unfinished Dispatch issue joins the tree and is held there,
// never started (blockers.Holds); releaseOutcome names it held.
func (s *server) adoptReleasedChildren(w http.ResponseWriter, r *http.Request, tree string, children []releasedChild) bool {
	outside := recordedOutside(tree, children)
	if len(outside) == 0 {
		return true
	}
	result, err := s.apply(r.Context(), "api", requestFactID("waves/adopt"), intake.ChildAdoption{Tree: tree, Children: outside})
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "FACT_APPLY_FAILED", "could not adopt the released children")
		return false
	}
	if result.Refusal != nil {
		s.writeFailure(w, r, result.Refusal.Status, result.Refusal.Code, result.Refusal.Message)
		return false
	}
	return true
}

// recordedOutside returns each released child whose record, as the release read it before its
// writes (readReleasedBefore), is in a tree other than tree, with the Dispatch parent and the
// blocked-by links the release read. Admission reads each record again under the fact lock before
// it adopts, but it cannot read Dispatch there, and its mirror of those links can be older than
// this request's own read — a person's re-parent and link are one edit, and the daemon's consumer
// may not have delivered its event — so the links travel with the fact and hold the adopted child
// as the mirror's own do (workflow's enterChild, dispatch://INFRA-714/spec R3).
func recordedOutside(tree string, children []releasedChild) []intake.AdoptedChild {
	var outside []intake.AdoptedChild
	for _, child := range children {
		if child.before != nil && child.before.Tree != tree {
			outside = append(outside, intake.AdoptedChild{Issue: child.view.Key, Parent: intake.ObservedIssue(child.view).Parent,
				Status: child.view.Status, BlockedBy: child.view.BlockedBy, Seq: child.view.LastSeq})
		}
	}
	return outside
}

// phaseBackward applies a backward move: a phase worker's on its own issue (the grant's), or an
// architect's on an issue it owns (architectOwns, as sign_off), named by the request, from
// accepting. The workflow decides whether the requester runs the phase (BACKWARD_REFUSED), so a
// move it applies ends the requester's own step — the worker's phase, or accepting, the owning
// architect's — which apply waits for the requester's stream before. A phase worker's move carries
// the entry its claim serves (intake.BackwardMove.PhaseEntry), which the workflow holds to the
// worker's phases row under the fact's lock, since the phase can be handed to the role again
// between the turn's decision and the fact; an architect's carries the run of accepting its read
// found (intake.BackwardMove.Entry), which the workflow holds to the run that stands.
func (s *server) phaseBackward(w http.ResponseWriter, r *http.Request) {
	var req PhaseBackwardRequest
	if !s.readBody(w, r, &req, s.redeemIdentityCheck) || !s.requireFailureFields(w, r,
		field{"grantId", req.GrantID},
		field{"to", string(req.To)},
		field{"reason", req.Reason},
	) {
		return
	}
	if !validPhase(req.To) {
		s.writeFailure(w, r, http.StatusBadRequest, "INVALID_PHASE", "to is not a phase")
		return
	}
	if req.Issue != "" && !claim.IsIssueKey(req.Issue) {
		s.writeFailure(w, r, http.StatusBadRequest, "INVALID_ISSUE", "issue is not an issue key")
		return
	}
	grant, ok := s.redeem(w, r, req.GrantID)
	if !ok {
		return
	}
	if !grant.Controller && grant.Role == claim.RoleArchitect {
		if !s.requireFailureFields(w, r, field{"issue", req.Issue}) {
			return
		}
		architect, recorded, ok := s.architectForIssue(w, r, req.GrantID, req.Issue)
		if !ok || !s.architectOwns(w, r, architect, recorded, "request_backward_move") {
			return
		}
		entry, ok := s.openStep(w, r, req.Issue)
		if !ok {
			return
		}
		s.applyFact(w, r, requestFactID("phase/backward"),
			intake.BackwardMove{Issue: req.Issue, Requester: claim.RoleArchitect, To: req.To, Reason: req.Reason,
				By: architect.Claim, Generation: recorded.Generation, Entry: entry, Task: req.Task}, PhaseBackwardResponse{})
		return
	}
	grant, ok = s.phaseWorkerGrant(w, r, req.GrantID)
	if !ok {
		return
	}
	if req.Issue != "" && req.Issue != grant.Issue {
		s.writeFailure(w, r, http.StatusBadRequest, "ISSUE_NOT_GRANTS", fmt.Sprintf("a phase worker moves only its own issue %s, not %s", grant.Issue, req.Issue))
		return
	}
	// A phase worker's move is of the task of the step its claim's agent runs, which the route
	// reads rather than takes from the request, for a plan of any count of tasks: a task the
	// request names must be that one. A run with no plan rows holds no task, so a task the request
	// names there is refused before any fact, as the workflow refuses it (TaskOfNoPlan).
	task, planned, err := s.taskOfAgent(r.Context(), grant.Issue, grant.Claim)
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read the issue record")
		return
	}
	if req.Task != "" && req.Task != task {
		switch {
		case !planned:
			refusal := intake.TaskOfNoPlan(grant.Issue, req.Task)
			s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		case task == "":
			s.writeFailure(w, r, http.StatusBadRequest, "TASK_NOT_GRANTS", fmt.Sprintf("a phase worker moves only the task of its own step of %s, and its agent runs no step of %s, so not %q", grant.Issue, grant.Issue, req.Task))
		default:
			s.writeFailure(w, r, http.StatusBadRequest, "TASK_NOT_GRANTS", fmt.Sprintf("a phase worker moves only the task of its own step of %s, %q, not %q", grant.Issue, task, req.Task))
		}
		return
	}
	var entry int64
	if machine, running := s.supervisor.Machine(grant.Claim); running {
		entry = machine.Claim().ServingEntry()
	}
	s.applyFact(w, r, requestFactID("phase/backward"),
		intake.BackwardMove{Issue: grant.Issue, Requester: grant.Role, To: req.To, Reason: req.Reason, By: grant.Claim, PhaseEntry: entry, Task: task}, PhaseBackwardResponse{})
}

// taskOfAgent is the task of the plan of issue key whose step the claim token runs (by the name of
// each step's claim, record.Issue.StepOfClaimAgent), read in a snapshot of its own, for a plan of
// any count of tasks, and whether the issue's run has plan rows: "" and false for an issue with no
// plan rows and an issue the record does not hold, whose move is the issue's as before, and "" and
// true for a claim that runs no step, whose move the workflow refuses.
func (s *server) taskOfAgent(ctx context.Context, key string, token claim.Token) (string, bool, error) {
	var task string
	var planned bool
	err := store.TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		issue, err := s.records.Issue(ctx, tx, key)
		if err != nil || issue == nil {
			return err
		}
		stored, err := s.records.Plan(ctx, tx, key, issue.Generation)
		if err != nil || stored == nil {
			return err
		}
		planned = true
		_, agent, _ := token.Cut()
		if step, ok := issue.StepOfClaimAgent(agent); ok {
			task = step.Task
		}
		return nil
	})
	return task, planned, err
}

func (s *server) phaseRetry(w http.ResponseWriter, r *http.Request) {
	var req PhaseRetryRequest
	if !s.readBody(w, r, &req, s.redeemIdentityCheck) || !s.requireFailureFields(w, r,
		field{"grantId", req.GrantID},
		field{"issue", req.Issue},
		field{"decision", string(req.Decision)},
	) {
		return
	}
	if !claim.IsIssueKey(req.Issue) {
		s.writeFailure(w, r, http.StatusBadRequest, "INVALID_ISSUE", "issue is not an issue key")
		return
	}
	if req.Decision != intake.RetryDecision && req.Decision != intake.EscalateDecision {
		s.writeFailure(w, r, http.StatusBadRequest, "INVALID_DECISION", "decision must be retry or escalate")
		return
	}
	grant, recorded, ok := s.architectForIssue(w, r, req.GrantID, req.Issue)
	if !ok || !s.architectOwns(w, r, grant, recorded, "retry_or_escalate") {
		return
	}
	s.applyFact(w, r, requestFactID("phase/retry"),
		intake.RetryOrEscalate{Issue: req.Issue, Decision: req.Decision, Reason: req.Reason, By: grant.Claim, Generation: recorded.Generation, Task: req.Task}, PhaseRetryResponse{})
}

// signOff is the owning architect's sign-off of an issue in accepting. A sign-off that accepts the
// issue, moving it into retro, or into merging on the line of the retro beside the merge, writes
// retro, the status of both, in Dispatch before the daemon records it
// (acceptStatus): so the acceptance this sign-off makes is in Dispatch before the daemon records
// it, another project's daemon refuses a registration on the issue (register_gate's
// BASIS_ACCEPTED) from that moment, and Dispatch refuses the write while a child of another
// project is open under the issue, also one filed after the last controller tick: the two checks
// on an ancestor's acceptance hold across projects too. A sign-off whose plan moves the issue to a
// later step, a tester's or a reviewer's, accepts nothing, so it writes nothing ahead and is
// applied as any fact.
func (s *server) signOff(w http.ResponseWriter, r *http.Request) {
	var req SignOffRequest
	if !s.readBody(w, r, &req, s.redeemIdentityCheck) || !s.requireFailureFields(w, r, field{"grantId", req.GrantID}, field{"issue", req.Issue}) {
		return
	}
	if !claim.IsIssueKey(req.Issue) {
		s.writeFailure(w, r, http.StatusBadRequest, "INVALID_ISSUE", "issue is not an issue key")
		return
	}
	grant, recorded, ok := s.architectForIssue(w, r, req.GrantID, req.Issue)
	if !ok || !s.architectOwns(w, r, grant, recorded, "sign_off") {
		return
	}
	entry, ok := s.openStep(w, r, req.Issue)
	if !ok {
		return
	}
	fact := intake.SignOff{Issue: req.Issue, By: grant.Claim, Generation: recorded.Generation, Entry: entry, Task: req.Task}
	var judge acceptJudge
	if s.acceptance != nil {
		judge = func(ctx context.Context, tx pgx.Tx) (*intake.Refusal, bool, error) {
			return s.acceptance.SignOffRefusal(ctx, tx, fact)
		}
	}
	s.acceptStatus(w, r, acceptAct{act: "sign_off", issue: req.Issue, status: "retro", judge: judge, written: s.signOffWritten,
		route: "signoff", fact: fact, response: SignOffResponse{}})
}

// closeRoot ends the architect's tree while its root has started no phase — admitted, or waiting
// on a person (workflow's closeRoot): the root's own architect only, with a reason Dispatch takes
// as a message. It writes done in Dispatch before the daemon records the close (acceptStatus), as
// signOff writes retro, so Dispatch refuses it while a child of another project is open.
func (s *server) closeRoot(w http.ResponseWriter, r *http.Request) {
	var req RootCloseRequest
	if !s.readBody(w, r, &req, s.redeemIdentityCheck) || !s.requireFailureFields(w, r, field{"grantId", req.GrantID}, field{"issue", req.Issue}, field{"reason", req.Reason}) {
		return
	}
	if !claim.IsIssueKey(req.Issue) {
		s.writeFailure(w, r, http.StatusBadRequest, "INVALID_ISSUE", "issue is not an issue key")
		return
	}
	fact := intake.CloseRoot{Issue: req.Issue, Reason: req.Reason}
	// The route writes done, and then the close's own status row posts the reason on the issue,
	// which Dispatch takes on a closed issue, and finds done already written (the outbox's status
	// row). Dispatch refuses a body past the bounds it publishes, so a reason it would refuse is
	// refused here, before anything is written or recorded. Refused on the post instead, the
	// reason would be on no issue while Dispatch and the daemon's record both read done. The text
	// measured is the post the outbox makes, not the reason alone (record.LongestPost), and the
	// reader is the server's own, so the daemon refuses exactly what Dispatch refuses
	// (dispatchbody.Check). That one read answers the ask block too: the post's marker is an
	// HTML comment, which the document parser refuses, and the server reads a refused body for the
	// card its reader would draw all the same (pmdoc.FindDecisionCard).
	if over := dispatchbody.Check(record.LongestPost(fact.Message())); over != nil {
		// What the reason is refused for decides what the architect does about it. An ask block
		// is refused however short the reason is, since a question in a message is one nobody can
		// answer, so the refusal names the block as the cause and where the question belongs
		// rather than asking for a shorter reason.
		if dispatchbody.IsDecisionBlock(over) {
			s.writeFailure(w, r, http.StatusBadRequest, "CLOSE_REASON_DECISION_BLOCK",
				fmt.Sprintf("the reason holds an ask block, and the close posts the reason on the issue as a message, where nobody can answer one: %s; the close was not applied, so close again with a reason that states the decision rather than asking for it", over))
			return
		}
		s.writeFailure(w, r, http.StatusBadRequest, "CLOSE_REASON_TOO_LONG",
			fmt.Sprintf("the reason makes a message Dispatch refuses: %s; shorten it", over))
		return
	}
	grant, recorded, ok := s.architectForIssue(w, r, req.GrantID, req.Issue)
	if !ok || !s.rootArchitectOf(w, r, grant, recorded, closeRootRoute) {
		return
	}
	fact.By, fact.Generation = grant.Claim, recorded.Generation
	var judge acceptJudge
	if s.acceptance != nil {
		judge = func(ctx context.Context, tx pgx.Tx) (*intake.Refusal, bool, error) {
			refusal, err := s.acceptance.CloseRootRefusal(ctx, tx, fact)
			return refusal, true, err
		}
	}
	s.acceptStatus(w, r, acceptAct{act: "close_root", issue: req.Issue, status: record.DoneStatus, judge: judge, route: "roots-close",
		fact: fact, response: EmptyResponse{}})
}

// acceptJudge is the workflow's judgement of an acceptance's fact (acceptAct.judge).
type acceptJudge func(ctx context.Context, tx pgx.Tx) (refusal *intake.Refusal, writes bool, err error)

// acceptAct is one of the two acts that accept or close an issue, as acceptStatus carries it
// out: act names it in a refusal (sign_off, close_root); status is what it writes in Dispatch
// (retro, done); judge is the workflow's judgement of its fact as the daemon records the issue now
// (the refusal, and whether the act writes status ahead of its fact), nil to judge nothing and
// write (a server built with no workflow); written is the test seam told once the status is
// written (AfterSignOffStatusWrite), nil for none; route names its fact's id; fact is the fact it
// applies; and response is its answer.
type acceptAct struct {
	act, issue, status, route string
	judge                     acceptJudge
	written                   func(ctx context.Context, issue string)
	fact                      intake.Fact
	response                  any
}

// acceptStatus writes the status of an acceptance in Dispatch before the daemon records it:
//
//  1. It takes the issue's lock as an acceptance (issuelock.Locks.Accept), the one the outbox's
//     status rows take and the status repair asks of, and holds it to its end. A second sign_off
//     or close_root of the issue reads Dispatch only once this one has settled, and never reads
//     this one's write as the status to write back; no status row of the issue writes between
//     this act's write and its fact, and a row queued before reads the record as the fact left
//     it; and the status repair leaves the issue alone while this act stands between the two.
//  2. It reads the status Dispatch shows the issue in, and then, in one read-only transaction, the
//     daemon's record of the issue and the workflow's judgement of the act's fact (a.judge), the
//     fences of the architect's request among it (its claim, generation and run), answering the
//     workflow's refusal before anything is written; a read of the record, the judgement's
//     included, that fails is answered 500 RECORD_UNAVAILABLE, and nothing is written. Where
//     the judgement says the act writes no status ahead (a sign-off its plan moves to a later
//     step), the fact is applied as any fact, and nothing more is done in Dispatch here. Where
//     Dispatch shows a status the record has not taken (moveNotTaken), a person's close or park
//     whose event the consumer has not applied yet, nothing is written over it and the act is
//     answered 409 ISSUE_CHANGED: written over, a close would be reopened as the act's status,
//     and the close's own event, once applied, would take the record out of the workflow while
//     Dispatch kept that status, which the status repair, reading only issues in the workflow,
//     would never put back.
//  3. It queues, before each request it sends, the request's set-back (queueSetBack): the status
//     step 2 read written back over a.status, observed at the sequence the request is fenced on.
//     The fact, taken, drops it in its own transaction; every end that leaves the write unsettled
//     or unrecorded leaves it standing, for the outbox to run once this act releases the issue's
//     lock: a daemon that stopped between the write and the fact, an answer Dispatch never
//     settled, and a write back that failed. A set-back that cannot be queued is answered 500
//     RECORD_UNAVAILABLE: its request is not sent, and nothing is written or recorded.
//  4. It writes a.status with refuse_open_foreign_children (dispatch.Client.SetAcceptanceStatus),
//     at the sequence of the read of step 2, under an Idempotency-Key of the request's own
//     (sendAcceptance), and reads Dispatch's answer as the agents' client reads a keyed answer
//     (dispatch.KeyedVerdict). An answer that settles nothing is sent again under the same key and
//     bytes; Dispatch's keyed layer answers a repeat with how the first attempt ended, and never
//     commits an attempt whose key a repeat took over. Dispatch refuses the write while a child of
//     another project is open under the issue, under the lock every parent write takes, so no
//     child is filed between its check and its write (FOREIGN_CHILD_OPEN); where its parent status
//     rule is on, it refuses a done over any child not done first (PARENT_STATUS_CONFLICT). Either
//     refusal is answered 409 SIGNOFF_CHILD_OPEN, naming each child that holds the act
//     (foreignChildOpenRefusal), and nothing is written or recorded. Where someone moved the
//     issue since that read, nothing is written over the move, and the act is answered 409
//     ISSUE_CHANGED naming the status Dispatch shows now; an event that kept the status has the act
//     send a new request, under a new key, at a fresh read's sequence, and a fresh read that fails
//     is answered 502 DISPATCH_FAILED as that read's failure, not as a refusal of the write. A write
//     Dispatch did not settle within the act is answered 502, its set-back left to the outbox; any
//     other refusal of Dispatch's is answered 502 under its code, or DISPATCH_FAILED where it
//     names none, naming the next step.
//  5. It tells the test seam, if any, and applies the act's fact. From the write on, the act runs
//     on a context its caller's going away does not cancel: a write that may have landed in
//     Dispatch is the daemon's to record, or to write back, whoever is still listening.
//  6. A fact the workflow refuses, or that fails, leaves Dispatch showing an acceptance the daemon
//     does not record, so the status read in step 2 is written back over the act's own write, and
//     over nothing written after it (writeBack), and the refusal is answered, or 500
//     FACT_APPLY_FAILED for the failure, each naming a write back that could not be made. That
//     read is the one to write back, not the status of the phase the issue stands in
//     (workflow.PhaseStatus), which is none for admitted and awaiting_person, the two phases
//     close_root takes.
//
// So the acceptance or the close that sign_off or close_root makes is in Dispatch before the
// daemon records it, and every other project's daemon reads it so. The judgement of step 2 can
// pass and the fact's own refuse, when the record moves between the two; the write back covers
// that window, and step 3's set-back covers a write back that could not be made.
func (s *server) acceptStatus(w http.ResponseWriter, r *http.Request, a acceptAct) {
	if s.pool == nil || s.records == nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "FACTS_UNAVAILABLE", "fact intake is unavailable")
		return
	}
	if s.dispatch == nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "DISPATCH_UNAVAILABLE", "Dispatch is unavailable")
		return
	}
	defer s.issueLocks.Accept(a.issue)()
	shown, err := s.dispatch.IssueRow(r.Context(), a.issue)
	if err != nil {
		s.writeFailure(w, r, http.StatusBadGateway, "DISPATCH_FAILED",
			fmt.Sprintf("the Dispatch read of %s before its %s failed, so nothing was written or recorded: %v; retry %s", a.issue, a.act, err, a.act))
		return
	}
	recorded, refusal, writes, err := s.readAndJudge(r.Context(), a.issue, a.judge)
	if err != nil {
		s.log.Error("api: an acceptance's record could not be read to judge it; nothing was written or recorded", "issue", a.issue, "act", a.act, "error", err)
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE",
			fmt.Sprintf("the daemon could not read its record of %s to judge this %s, so nothing was written or recorded. The daemon's log names the cause; retry %s", a.issue, a.act, a.act))
		return
	}
	if refusal != nil {
		s.writeFailure(w, r, refusal.Status, refusal.Code, refusal.Message)
		return
	}
	if !writes {
		// The act moves the issue to a step that is no acceptance, so Dispatch is not told of one:
		// the fact's own status row writes that step's status once the fact is taken.
		s.applyFact(w, r, requestFactID(a.route), a.fact, a.response)
		return
	}
	if recorded != nil && moveNotTaken(*recorded, shown) {
		mover, err := s.statusMoverSince(r.Context(), a.issue, recorded.LastDispatchSeq)
		if err != nil {
			s.writeFailure(w, r, http.StatusBadGateway, "DISPATCH_FAILED",
				fmt.Sprintf("Dispatch shows %s %s, past what the daemon's record took, and its events after sequence %d could not be read to tell whose move that is, so nothing was written or recorded: %v; retry %s",
					a.issue, shown.Status, recorded.LastDispatchSeq, err, a.act))
			return
		}
		if mover != nil {
			s.writeFailure(w, r, http.StatusConflict, "ISSUE_CHANGED", fmt.Sprintf("Dispatch shows %s %s at sequence %d, a move %s made at sequence %d that the daemon has not taken yet: its record last took sequence %d, "+
				"which showed %s, and holds the issue at %s. So the %s write was not made over that move and nothing was recorded; once read_record shows the move, "+
				"make the %s again only where it still stands for it",
				a.issue, shown.Status, shown.LastSeq, cmp.Or(mover.Actor.Name(), "someone Dispatch does not name"), mover.Seq, recorded.LastDispatchSeq,
				recorded.DispatchStatus, recorded.Status, a.status, a.act))
			return
		}
	}
	// The write may land in Dispatch however the call to it ends, so from here the act is finished
	// whether or not its caller is still there: a caller that went away does not leave Dispatch
	// showing a status the daemon neither records nor settles. Each Dispatch call is bounded by
	// the client's own timeout, and the fact's wait for the requester's stream by its own bound
	// (apply).
	ctx := context.WithoutCancel(r.Context())
	written, pending, now, err := s.sendAcceptance(ctx, a, shown)
	if children, open := dispatch.ForeignChildrenOpen(err); open {
		s.writeFailure(w, r, http.StatusConflict, "SIGNOFF_CHILD_OPEN", foreignChildOpenRefusal(a, children, err))
		return
	}
	var dispatchError *dispatch.Error
	switch {
	case errors.Is(err, errQueueSetBack):
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE",
			fmt.Sprintf("could not queue the set-back of the %s of %s before its %s write, so nothing was written or recorded: %v; retry %s", a.act, a.issue, a.status, err, a.act))
		return
	case errors.Is(err, errUnsettled):
		s.writeFailure(w, r, http.StatusBadGateway, "DISPATCH_FAILED",
			fmt.Sprintf("Dispatch did not settle the %s write of %s's %s (%v), so nothing was recorded. The daemon fences that write once Dispatch answers, and writes %s back if it landed; retry %s",
				a.status, a.issue, a.act, err, shown.Status, a.act))
		return
	case errors.Is(err, errStatusMoved):
		s.writeFailure(w, r, http.StatusConflict, "ISSUE_CHANGED", fmt.Sprintf("Dispatch shows %s %s, moved since this %s read it at %s, so the %s write was not made over that move and nothing was recorded; "+
			"read the issue, and make the %s again only where it still stands for it", a.issue, now.Status, a.act, shown.Status, a.status, a.act))
		return
	case errors.Is(err, errChangedUnderEachRead):
		s.writeFailure(w, r, http.StatusConflict, "ISSUE_CHANGED", fmt.Sprintf("%s changed in Dispatch under each of the %d %s writes of its %s, so none was made and nothing was recorded; retry %s",
			a.issue, statusWriteAttempts, a.status, a.act, a.act))
		return
	case errors.Is(err, errRereadFailed):
		s.writeFailure(w, r, http.StatusBadGateway, "DISPATCH_FAILED",
			fmt.Sprintf("the Dispatch read of %s after Dispatch refused the %s write of its %s (ISSUE_CHANGED) failed, so nothing was written or recorded: %v; retry %s", a.issue, a.status, a.act, err, a.act))
		return
	case errors.As(err, &dispatchError):
		// Dispatch's message is one clause of the sentence, so a period closing it is dropped.
		s.writeFailure(w, r, http.StatusBadGateway, cmp.Or(dispatchError.Code, "DISPATCH_FAILED"),
			fmt.Sprintf("Dispatch refused the %s write of %s's %s, so nothing was recorded: %s; read the issue, and make the %s again only once that cause is gone",
				a.status, a.issue, a.act, strings.TrimSuffix(dispatchError.Message, "."), a.act))
		return
	case err != nil:
		s.writeFailure(w, r, http.StatusBadGateway, "DISPATCH_FAILED", fmt.Sprintf("the %s write of %s's %s did not land, so nothing was recorded: %v; retry %s", a.status, a.issue, a.act, err, a.act))
		return
	}
	if a.written != nil {
		a.written(ctx, a.issue)
	}
	result, err := s.apply(ctx, "api", requestFactID(a.route), a.fact)
	if err == nil && result.Refusal == nil {
		s.writeAnswer(w, r, AnswerEmptyObject, http.StatusOK, a.response)
		return
	}
	if err != nil {
		// The cause is logged before the write back's own lines, which follow from it.
		s.log.Error("api: an acceptance's status is written in Dispatch, and its fact could not be applied", "issue", a.issue, "act", a.act, "error", err)
	}
	back := s.writeBack(ctx, a, shown, written)
	if back == "" {
		// The status the write back settled is what Dispatch shows now, so the request's set-back
		// has nothing left to undo. A write back that failed leaves it to the outbox.
		s.retireSetBack(ctx, a, pending)
	}
	if err != nil {
		if back != "" {
			// The write back's sentence follows the cause's.
			back = "." + back
		}
		s.writeFailure(w, r, http.StatusInternalServerError, "FACT_APPLY_FAILED",
			fmt.Sprintf("the daemon could not record the %s of %s, and the daemon's log names the cause%s; the retry is safe, since the daemon refuses a second %s if it did record this one after all: retry %s",
				a.act, a.issue, back, a.act, a.act))
		return
	}
	s.writeFailure(w, r, result.Refusal.Status, result.Refusal.Code, result.Refusal.Message+back)
}

// Errors of sendAcceptance: errQueueSetBack, the request's set-back could not be queued before the
// write, so nothing was sent; and errUnsettled, Dispatch answered nothing that settles the request,
// whose set-back stands for the outbox to settle.
var (
	errQueueSetBack = errors.New("the request's set-back could not be queued")
	errUnsettled    = errors.New("Dispatch did not settle the write under its key")
)

// keyedSendAttempts bounds how often one request is sent under its key within the act while
// Dispatch's answers settle nothing (dispatch.Unsettled): a key still in flight, an outage or a lost
// answer. Past it the request's set-back is left to the outbox, which fences the request and writes
// the status before the act back if the request landed (queueSetBack).
const keyedSendAttempts = 3

// sendAcceptance sends a's status over shown in Dispatch, each request under a key of its own and
// with its set-back queued first (queueSetBack), and answers how Dispatch settled it, read as the
// agents' client reads a keyed answer (dispatch.KeyedVerdict):
//
//   - landed: the issue as the write left it, and the set-back's id, which the fact drops once
//     taken, or the route once its write back landed;
//   - refused because the issue changed (ISSUE_CHANGED): the request's set-back is retired, the issue
//     read again, and a request at that read's sequence made under a new key while the read still
//     shows shown's status (an event that kept the status, a message); errStatusMoved where the
//     read shows another status, errChangedUnderEachRead after statusWriteAttempts refusals, and
//     errRereadFailed where that read fails;
//   - refused otherwise: Dispatch's refusal, the request's set-back retired, since no attempt under
//     its key ever lands;
//   - committed (KEY_COMMITTED): the issue's event log after the request's sequence decides, since
//     a close commits its documents' settlement before its status; a status change of the daemon's
//     there is the write landing, and none, or a read of the log or of the issue after it that
//     fails, leaves the request unsettled (errUnsettled, naming which of the three), its set-back
//     standing;
//   - unsettled after keyedSendAttempts sends of the same request under its key: errUnsettled, its
//     set-back left standing for the outbox to settle.
func (s *server) sendAcceptance(ctx context.Context, a acceptAct, shown dispatch.Issue) (dispatch.Issue, int64, dispatch.Issue, error) {
	var pending int64
	written, read, err := s.writeAtRead(ctx, shown, func(ctx context.Context, read dispatch.Issue) (dispatch.Issue, error) {
		write := dispatch.AcceptanceWrite{Key: acceptanceKey(a), Issue: a.issue, Status: a.status, Sequence: read.LastSeq}
		// Dispatch naming no status, or showing the act's status already, leaves nothing to set back.
		if shown.Status != "" && shown.Status != a.status {
			id, err := s.queueSetBack(ctx, write, shown.Status)
			if err != nil {
				return dispatch.Issue{}, fmt.Errorf("%w: %v", errQueueSetBack, err)
			}
			pending = id
		}
		written, err := s.sendKeyed(ctx, write)
		switch dispatch.VerdictOf(err) {
		case dispatch.Landed:
			return written, nil
		case dispatch.Unsettled:
			// The cause is kept as text alone: an unechoed refusal is no verdict on the request, so no
			// reader may take its code (ForeignChildrenOpen) for one.
			return dispatch.Issue{}, fmt.Errorf("%w: %v", errUnsettled, err)
		case dispatch.Committed:
			// A status change of the daemon's after the request's sequence is the write landing. With
			// none, the key's request committed something else first (a close's settlement of its
			// documents), and its status may still commit: the set-back stands, for the outbox's fence
			// to settle.
			landed, err := s.committedStatus(ctx, write)
			if err != nil {
				return dispatch.Issue{}, fmt.Errorf("%w: %v", errUnsettled, err)
			}
			return landed, nil
		}
		// Dispatch's verdict on this exact request: it never lands, so its set-back goes, and an
		// ISSUE_CHANGED has writeAtRead send a new request at a fresh read's sequence.
		s.retireSetBack(ctx, a, pending)
		pending = 0
		return dispatch.Issue{}, err
	})
	return written, pending, read, err
}

// sendKeyed sends write, and again under the same key and bytes while Dispatch's answer settles
// nothing (dispatch.Unsettled), keyedSendAttempts times at most, a beat apart (acceptanceRetryWait),
// and answers the last answer.
func (s *server) sendKeyed(ctx context.Context, write dispatch.AcceptanceWrite) (dispatch.Issue, error) {
	var written dispatch.Issue
	var err error
	for attempt := range keyedSendAttempts {
		if attempt > 0 && backoff.Sleep(ctx, s.acceptanceRetryWait) != nil {
			return written, err
		}
		if written, err = s.dispatch.SetAcceptanceStatus(ctx, write); dispatch.VerdictOf(err) != dispatch.Unsettled {
			return written, err
		}
	}
	return written, err
}

// committedStatus says whether write, answered KEY_COMMITTED, landed its status: whether the
// issue's event log after write's sequence holds a status change the daemon made
// (intake.FirstStatusChange), and the issue as Dispatch shows it where it does. It answers an error
// that names why the write is not known to have landed: the log could not be read, it holds no
// status change of the daemon's, or it holds one and the issue could not be read after it.
func (s *server) committedStatus(ctx context.Context, write dispatch.AcceptanceWrite) (dispatch.Issue, error) {
	events, err := s.dispatch.EventsAfter(ctx, write.Issue, write.Sequence)
	var change *intake.StatusChange
	if err == nil {
		change, err = intake.FirstStatusChange(events, true)
	}
	if err != nil {
		return dispatch.Issue{}, fmt.Errorf("KEY_COMMITTED, and the issue's event log after the request's sequence could not be read (%v)", err)
	}
	if change == nil {
		return dispatch.Issue{}, errors.New("KEY_COMMITTED, and the log after the request's sequence shows no status change of the daemon's yet")
	}
	issue, err := s.dispatch.IssueRow(ctx, write.Issue)
	if err != nil {
		return dispatch.Issue{}, fmt.Errorf("KEY_COMMITTED, and the log after the request's sequence shows the daemon's status change, but the issue could not be read (%v)", err)
	}
	return issue, nil
}

// acceptanceKey is a fresh Idempotency-Key for one request of a's act: the act, the issue and a
// random part, well inside Dispatch's bound (dispatch.IdempotencyKeyMax).
func acceptanceKey(a acceptAct) string {
	return "legion:" + a.act + ":" + a.issue + ":" + uuid.NewString()
}

// readAndJudge reads the record of issue, nil for none, and asks judge of the act, in one
// read-only transaction of its own. writes is the judgement's word on whether the act writes its
// status ahead of its fact, true where judge is nil.
func (s *server) readAndJudge(ctx context.Context, issue string, judge acceptJudge) (*record.Issue, *intake.Refusal, bool, error) {
	var recorded *record.Issue
	var refusal *intake.Refusal
	writes := true
	err := store.TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		if recorded, err = s.records.Issue(ctx, tx, issue); err != nil {
			return err
		}
		if judge != nil {
			refusal, writes, err = judge(ctx, tx)
		}
		return err
	})
	if err != nil {
		return nil, nil, false, err
	}
	return recorded, refusal, writes, nil
}

// queueSetBack queues, before one request of an act is sent, the daemon's set-back of observed,
// the status Dispatch showed before the act, over write.Status, observed at write.Sequence, the
// sequence that request is fenced on (record.ReassertStatusWrite), and answers its id. It is the
// undo of a write the daemon does not record: a daemon that stops between the write and the fact,
// an answer Dispatch did not settle within the act, and a write back that failed each leave it
// standing, for the outbox to run once the act releases the issue's lock. Where Dispatch still
// stands at write.Sequence when it runs, the outbox first posts a fence, after which no request
// fenced on that sequence lands, and judges the read after it (the outbox's fenceUnlanded); it
// writes observed back only where Dispatch shows write.Status and no one but the daemon changed the
// status after write.Sequence (setBackOwed). So it never resends the request, and needs nothing of
// its key. A sign-off that is taken drops it in its fact's transaction (Store.DropSetBacksOver), a
// close that is taken drops every status row (workflow's closeRoot); a refusal of this exact
// request, and a write back that landed, retire it here (retireSetBack). It is a set-back as
// every release decodes one, so a rollback to the release before runs it as its own.
func (s *server) queueSetBack(ctx context.Context, write dispatch.AcceptanceWrite, observed string) (int64, error) {
	var id int64
	err := store.Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		row, err := record.NewOutboxRow(write.Issue, record.ReassertStatusWrite(observed, write.Status, write.Sequence), time.Now().UTC())
		if err != nil {
			return err
		}
		id, err = s.records.EnqueueID(ctx, tx, row)
		return err
	})
	return id, err
}

// retireSetBack deletes the set-back of a's request (queueSetBack), once nothing is left to undo.
// A row it could not delete runs in the outbox, which finds Dispatch at the status the row writes,
// or past the request, and writes nothing over it.
func (s *server) retireSetBack(ctx context.Context, a acceptAct, row int64) {
	if row == 0 {
		return
	}
	if err := store.Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		return s.records.DropOutboxRows(ctx, tx, []int64{row})
	}); err != nil {
		s.log.Warn("could not delete the set-back of a settled request; the outbox runs it, finds Dispatch at its status or past the request, and writes nothing",
			"issue", a.issue, "act", a.act, "row", row, "error", err)
	}
}

// moveNotTaken says whether Dispatch shows the issue (shown) at a status its record has not
// taken: one past the newest event the record applied (LastDispatchSeq) that is neither the status
// that event showed (DispatchStatus) nor the one the daemon holds the issue at (Status), which it
// has queued and Dispatch can show before the write's echo comes back. Such a status is a move the
// consumer has not applied, as the outbox's status row reads one (daemon's statusMoved); an event
// that kept the status, a message, is none. Whose move it is the event log says
// (statusMoverSince): the daemon's own earlier write, a status row whose event is still on its way,
// is no move to refuse over.
func moveNotTaken(recorded record.Issue, shown dispatch.Issue) bool {
	return shown.LastSeq > recorded.LastDispatchSeq && shown.Status != recorded.DispatchStatus && shown.Status != recorded.Status
}

// statusMoverSince is the first event of issue's Dispatch log after seq that changed its status
// and that the daemon did not make (intake.FirstStatusChange), nil for none: a person's or a
// session's move, as the outbox's set-back reads one (daemon's setBackOwed). Only the log names who
// made a change, because the act runs before the consumer can apply the change's event.
func (s *server) statusMoverSince(ctx context.Context, issue string, seq int64) (*intake.StatusChange, error) {
	events, err := s.dispatch.EventsAfter(ctx, issue, seq)
	if err != nil {
		return nil, err
	}
	return intake.FirstStatusChange(events, false)
}

// statusWriteAttempts bounds how often one write of an acceptance's status, or of its write back,
// is refused because the issue changed since the read it was made at (ISSUE_CHANGED) and reads
// the issue again: every event moves the sequence, a message on the issue among them, so a refusal
// usually says only that the read was overtaken, as for the outbox's status row
// (statusWriteReads).
const statusWriteAttempts = 3

// Errors of writeAtRead: errStatusMoved, the issue's status moved off the one its first read
// showed; errChangedUnderEachRead, the issue changed under each of its writes; and errRereadFailed,
// the read after a refusal because the issue changed failed.
var (
	errStatusMoved          = errors.New("the issue's status moved since it was read")
	errChangedUnderEachRead = errors.New("the issue changed under each write")
	errRereadFailed         = errors.New("the issue could not be read again after it changed under the write")
)

// writeAtRead makes write at the sequence of read, and again at the sequence of a fresh read each
// time Dispatch refuses it because the issue changed (ISSUE_CHANGED), while that fresh read still
// shows read's status: an event that kept the status, a message, leaves the write to make. It
// answers the issue as Dispatch answered the write and the last read. It answers errStatusMoved,
// with the read that shows another status, where someone moved the issue since, which no write
// here lands over; errChangedUnderEachRead after statusWriteAttempts refusals; errRereadFailed
// where a fresh read fails, the read's error kept as text alone, so that no caller takes a code of
// the read (a 404, a 503) for Dispatch's refusal of the write; and any other error as write
// answered it. sendAcceptance calls it with a write that makes each request under a key of its
// own.
func (s *server) writeAtRead(ctx context.Context, read dispatch.Issue, write func(context.Context, dispatch.Issue) (dispatch.Issue, error)) (dispatch.Issue, dispatch.Issue, error) {
	from := read.Status
	for range statusWriteAttempts {
		written, err := write(ctx, read)
		var refusal *dispatch.Error
		if !errors.As(err, &refusal) || refusal.Code != "ISSUE_CHANGED" {
			return written, read, err
		}
		reread, err := s.dispatch.IssueRow(ctx, read.Key)
		if err != nil {
			return dispatch.Issue{}, read, fmt.Errorf("%w: %v", errRereadFailed, err)
		}
		if read = reread; read.Status != from {
			return dispatch.Issue{}, read, errStatusMoved
		}
	}
	return dispatch.Issue{}, read, errChangedUnderEachRead
}

// writeBack writes the status Dispatch showed before the act's own write (shown) back in Dispatch
// once the act's fact did not take, and applies that write to the record as the daemon's own
// (recordOwnStatusWrite): the record then stands at the write back's sequence, so the event of the
// act's own write, which is older, changes nothing when the consumer delivers it, where it would
// otherwise take the issue on to the status retro, which the retro and merging both show, or out of
// the workflow at done. It answers a sentence the
// refusal carries where the write back could not be made or recorded, and "" otherwise.
//
// It writes back over the act's own write alone, and over nothing that came after it:
//
//   - Nothing, where the record no longer holds the issue in the workflow (record.InWorkflow): the
//     issue was closed since, by that event or by someone, and the done Dispatch shows is right.
//   - Nothing, where the record holds the issue accepted (record.Accepted): another acceptance of
//     the issue recorded since took it to retro, or to merging on the line of the retro beside the
//     merge, whose status, retro, Dispatch shows already. Any other
//     phase the record moved the issue to holds no acceptance, so the act's write is written
//     back: the start of a root a close was judged at admitted on, which the event of the close's
//     own done leaves in the workflow (workflow's closeRootWriteAhead), among them. A move that
//     writes a status of its own, the admission pass's move to awaiting_children among them
//     (workflow's awaitChildren queues PhaseStatus(phase.AwaitingChildren), in_progress, a row that
//     runs after this write back, under the issue's lock), finds Dispatch back at the status it
//     read, or the status repair queues it at its next run (workflow's correctStatuses).
//   - Only at the sequence of a read that shows the act's status (writeAtRead), the first being
//     the act's own write's answer (written), so Dispatch refuses the write back (ISSUE_CHANGED)
//     where anything was recorded on the issue since. A read at another status is someone's later
//     move, a person's close among them, and is left as it is.
//
// Two limits stand at this undo, each documented and neither observed. Each needs a sign_off's or
// a close_root's Dispatch write that its fact then refuses, so that this write back undoes it.
// Both run through the pending-basis seed: an event that is a cue for a step waiting on the
// ancestor's request queues it (workflow's readBasisOnCue), and its read of Dispatch decides
// (workflow's pendingBasisRead, judgeBasisRead):
//
//   - sign_off: while Dispatch showed the ancestor retro, a root's pending registration on the
//     ancestor may end, in this project or another, when a seed reads Dispatch in that window:
//     judgeBasisRead takes the retro Dispatch shows as the ancestor having left R1's first
//     condition, with the person's approval of the version present or not. In this project the
//     seed is queued by another cue in that window, such as the person's approval of the
//     ancestor's document, since the act's own retro event is no cue (workflow's
//     signOffWriteAhead); in another project, by that project's controller tick. The root's
//     architect gets a basis-ended notice naming the ancestor, and registers again once the
//     ancestor is open, which the write back makes it.
//   - close_root: Dispatch's done withdrew the ancestor's open approval requests, and the close
//     of each request is a cue whose seed reads the request closed (workflow's RequestClosed),
//     which ends every root's pending registration on them, here and in other projects. Each
//     root's architect gets a basis-ended notice naming the close, and registers again, or the
//     ancestor's architect requests approval again, once the ancestor is open.
//
// Holding either would need the daemons of two projects to agree on one act, which nothing here
// does: TestARootWhoseWaitARefusedAcceptanceEndedRegistersAgainOnceTheAncestorIsOpen pins the
// recovery.
func (s *server) writeBack(ctx context.Context, a acceptAct, shown, written dispatch.Issue) string {
	recorded, err := s.recordedIssue(ctx, a.issue)
	if err != nil {
		s.log.Error("api: an acceptance's fact did not take, and the record could not be read to write its status back", "issue", a.issue, "act", a.act, "error", err)
		return fmt.Sprintf(" Dispatch shows %s %s, which the daemon does not record, since its record could not be read to write %s back: %v", a.issue, a.status, shown.Status, err)
	}
	if recorded == nil || !record.InWorkflow(*recorded) {
		return ""
	}
	if record.Accepted(*recorded) {
		s.log.Info("api: an acceptance's fact did not take, and the record holds the issue accepted since; its status write stands",
			"issue", a.issue, "act", a.act, "wrote", a.status, "phase", recorded.Phase)
		return ""
	}
	if shown.Status == "" {
		s.log.Error("api: an acceptance's fact did not take, and Dispatch's read before its write named no status to write back", "issue", a.issue, "act", a.act, "wrote", a.status)
		return fmt.Sprintf(" Dispatch shows %s %s, which the daemon does not record, since Dispatch's read before the write named no status to write back", a.issue, a.status)
	}
	read := written
	if read.LastSeq <= 0 {
		if read, err = s.dispatch.IssueRow(ctx, a.issue); err != nil {
			s.log.Error("api: an acceptance's fact did not take, and the issue could not be read to write its status back", "issue", a.issue, "act", a.act,
				"wrote", a.status, "back", shown.Status, "error", err)
			return fmt.Sprintf(" Dispatch shows %s %s, which the daemon does not record, since the issue could not be read to write %s back: %v", a.issue, a.status, shown.Status, err)
		}
	}
	if read.Status != a.status {
		s.log.Info("api: an acceptance's fact did not take, and Dispatch was moved off its status since its write; nothing is written back",
			"issue", a.issue, "act", a.act, "wrote", a.status, "dispatch", read.Status)
		return ""
	}
	back, now, err := s.writeAtRead(ctx, read, func(ctx context.Context, read dispatch.Issue) (dispatch.Issue, error) {
		return s.dispatch.SetStatusAt(ctx, read, shown.Status)
	})
	switch {
	case errors.Is(err, errStatusMoved):
		s.log.Info("api: an acceptance's fact did not take, and Dispatch was moved off its status since its write; nothing is written back",
			"issue", a.issue, "act", a.act, "wrote", a.status, "dispatch", now.Status)
		return ""
	case err != nil:
		s.log.Error("api: an acceptance's fact did not take, and the status it wrote in Dispatch could not be written back", "issue", a.issue, "act", a.act,
			"wrote", a.status, "back", shown.Status, "error", err)
		return fmt.Sprintf(" Dispatch shows %s %s, which the daemon does not record, since writing %s back failed: %v", a.issue, a.status, shown.Status, err)
	}
	// The write back is the architect's act undone (sign_off or close_root), so its event names the
	// architect as who asked, as release_children's does.
	if failure := s.recordOwnStatusWrite(ctx, back, claim.RoleArchitect, ""); failure != nil {
		s.log.Warn("api: an acceptance's status was written back in Dispatch, but the record did not take the write; the event of the acceptance's own write may still reach it",
			"issue", a.issue, "act", a.act, "status", shown.Status, "code", failure.code, "reason", failure.message)
	}
	return ""
}

// foreignChildOpenRefusal is the SIGNOFF_CHILD_OPEN refusal of a's act that Dispatch's refusal of
// its status write makes, naming each child that holds it with its project and status, as Dispatch
// named them (dispatch.ForeignChildrenOpen). Dispatch refuses it two ways, and both are one
// refusal here, since each says the same to the daemon: a child holds the act, the write was not
// made, and nothing is recorded or written back. ForeignChildOpen names each open child of another
// project, which holds until it is done or in icebox. ParentStatusConflict, the parent status
// rule (R24) that Dispatch judges first where it is on, names each child that is not done, in any
// project, an iceboxed child of another project included, which holds until it is done. A
// ForeignChildOpen that names no child, each one in a private project Dispatch's credential cannot
// name, still names the act's next step.
func foreignChildOpenRefusal(a acceptAct, children []dispatch.ForeignChild, cause error) string {
	verb, again := "accepted", "Sign off again"
	if a.act == "close_root" {
		verb, again = "closed", "Close the tree again"
	}
	if len(children) == 0 {
		return fmt.Sprintf("Dispatch refused the %s write of %s's %s while a child of another project is open, so nothing was recorded: %v. %s once each open child of another project is done or in icebox",
			a.status, a.issue, a.act, cause, again)
	}
	named := make([]string, len(children))
	for i, child := range children {
		named[i] = fmt.Sprintf("%s (%s, %s)", child.Key, child.Project, child.Status)
	}
	var refusal *dispatch.Error
	if errors.As(cause, &refusal) && refusal.Code == dispatch.ParentStatusConflict {
		return fmt.Sprintf("%s is not %s while these Dispatch children of it are not done: %s. Dispatch's parent status rule refused the %s write, so nothing was recorded. "+
			"A parent is %s after its children; a child of another project is run by that project's daemon, and its own architect or a person moves it. "+
			"%s once each one is done",
			a.issue, verb, strings.Join(named, ", "), a.status, verb, again)
	}
	return fmt.Sprintf("%s is not %s while these Dispatch children of it in other projects are open: %s. Dispatch refused the %s write, so nothing was recorded. "+
		"A parent is %s after its children, a child of another project included; that project's daemon runs the child, and its own architect or a person moves it. "+
		"%s once each one is done or in icebox",
		a.issue, verb, strings.Join(named, ", "), a.status, verb, again)
}

// rootRoute is a route an architect takes only on its tree's root: its refusal code, and its two
// refusals, each a whole message whose one verb is the tree root: forChild when the grant names a
// child of the tree, notOwner when its architect does not own the root. rule follows forChild as
// plain text and is never read as a format. close_root's rule says how a child leaves instead, by
// its owning architect's status write (record.EndChildRule).
type rootRoute struct{ code, forChild, rule, notOwner string }

var (
	gateRoute = rootRoute{code: "GATE_ROOT_ONLY",
		forChild: "the design gate belongs to the tree root %s; register it there",
		notOwner: "the design gate belongs to the tree root %s; its root architect registers it"}
	closeRootRoute = rootRoute{code: "ROOT_REQUIRED",
		forChild: "close_root ends the tree root %s. ", rule: record.EndChildRule,
		notOwner: "close_root ends the tree root %s; its root architect closes it"}
)

// rootArchitectOf says whether grant acts on recorded, an issue of its tree, as a route that only
// the tree root's own architect takes: recorded is the root, and the grant's architect owns it
// (architectOwns), which for the root only its own architect does. It writes the route's 403
// otherwise.
func (s *server) rootArchitectOf(w http.ResponseWriter, r *http.Request, grant credential.Grant, recorded record.Issue, route rootRoute) bool {
	if !claim.IsTreeRoot(recorded.Key, grant.Tree) {
		s.writeFailure(w, r, http.StatusForbidden, route.code, fmt.Sprintf(route.forChild, grant.Tree)+route.rule)
		return false
	}
	owns, err := s.owns(r.Context(), grant, recorded)
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read issue tree membership")
		return false
	}
	if !owns {
		s.writeFailure(w, r, http.StatusForbidden, route.code, fmt.Sprintf(route.notOwner, grant.Tree))
	}
	return owns
}

// architectOwns says whether grant's architect owns recorded, an issue of its tree, for the
// operation op, writing a 403 ISSUE_NOT_OWNED when it does not (owns). The fact the route then
// applies names the architect and the generation read here, and the workflow judges the same rule
// again under the fact lock (workflow's requestRefusal), so this is the early refusal. rerun_child,
// which moves an issue into the workflow and which a sub-architect takes only below its own issue,
// judges its child over the tree's records instead (childOfTree).
func (s *server) architectOwns(w http.ResponseWriter, r *http.Request, grant credential.Grant, recorded record.Issue, op string) bool {
	owns, err := s.owns(r.Context(), grant, recorded)
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read issue tree membership")
		return false
	}
	if !owns {
		s.writeFailure(w, r, http.StatusForbidden, "ISSUE_NOT_OWNED", fmt.Sprintf("%s of %s belongs to its own architect or one above it in the tree, not the architect of %s", op, recorded.Key, grant.Issue))
	}
	return owns
}

// notUnder refuses grant's sub-architect op on key, an issue of its tree that is not under the
// grant's own issue (childOfTree, releasableChild), with architectOwns' status and code (403
// ISSUE_NOT_OWNED), naming op, in a message of its own.
func (s *server) notUnder(w http.ResponseWriter, r *http.Request, op, key string, grant credential.Grant) {
	s.writeFailure(w, r, http.StatusForbidden, "ISSUE_NOT_OWNED", fmt.Sprintf("%s of %s is refused: the architect of %s takes it only on an issue under %s", op, key, grant.Issue, grant.Issue))
}

// owns says whether grant's architect owns recorded, an issue of its tree: the issue's own
// architect or one above it in its tree (record.ArchitectAbove, the one statement of that rule,
// which the workflow judges again under the fact lock), read in one read-only transaction.
func (s *server) owns(ctx context.Context, grant credential.Grant, recorded record.Issue) (bool, error) {
	if s.pool == nil || s.records == nil {
		return false, errors.New("record dependencies are unavailable")
	}
	var owns bool
	err := store.TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		owns, err = record.ArchitectAbove(ctx, s.records, tx, grant.Claim, recorded)
		return err
	})
	if err != nil {
		return false, err
	}
	return owns, nil
}

// openStep is the run of the step issue stands in (record.Store.OpenStep), read in one read-only
// transaction: what a request about accepting, sign_off and request_backward_move, names on its
// fact, so the workflow refuses it where another run of accepting stands under the fact lock. A
// failed read is answered 500 RECORD_UNAVAILABLE.
func (s *server) openStep(w http.ResponseWriter, r *http.Request, issue string) (record.StepEntry, bool) {
	entry, err := func() (record.StepEntry, error) {
		if s.pool == nil || s.records == nil {
			return record.StepEntry{}, errors.New("record dependencies are unavailable")
		}
		var entry record.StepEntry
		err := store.TransactWith(r.Context(), s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
			var err error
			entry, err = s.records.OpenStep(ctx, tx, issue)
			return err
		})
		return entry, err
	}()
	if err != nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read the step the issue stands in")
		return record.StepEntry{}, false
	}
	return entry, true
}

// removedChildRoute answers an older plugin's call of a child route that this daemon no longer
// serves. The owning architect now takes a child out of the workflow by its own status write in
// Dispatch, and the daemon takes that write from its event (workflow's sessionStatusWrite). So the
// route reads no body, applies no fact and writes nothing to Dispatch. It answers 410
// ROUTE_REMOVED with a reason that says which status to write, followed by the rules of that
// write (record.EndChildRule). An older plugin's tool gives its agent the code and the reason of
// any 4xx as the result of the call. A 502 or a 503 would be retried, and STALE_PLUGIN_CONTRACT
// would end the plugin. The reason names the child by a placeholder, because the route reads no
// body.
func (s *server) removedChildRoute(w http.ResponseWriter, r *http.Request) {
	s.writeFailure(w, r, http.StatusGone, "ROUTE_REMOVED", "This route is removed. Write backlog, icebox or done on the child in Dispatch "+
		"(dispatch issue-update --issue <KEY> --status <status>). Add --reason when the status is done. "+
		"The daemon takes the move from the Dispatch event of that write. "+record.EndChildRule)
}

// rerunChild runs a child the architect owns (childOfTree: for a sub-architect, an issue under its
// own) again once it is out of the workflow, by moving it to todo in Dispatch, the move a human
// would make, and applies that move to the record before it answers (applyOwnStatusWrite), as the
// move's event would: the child's next run enters its tree at admitted (the workflow's
// ReenterChild), and its slot starts the first step of its plan, the newest plan its owner gave or
// the project's default steps; the event, once delivered, changes nothing. A child still in the
// workflow is refused (childRunning). A lingering tree runs nothing more, since a todo it reached
// anyway would admit the child as an orphan root of its own.
//
// It is refused while an ancestor of the child has already been accepted
// (CHILD_UNDER_ACCEPTED_PARENT): work entering the workflow beneath such an ancestor would let
// that ancestor merge a head that does not carry it, which is the order children-first keeps.
// The ancestor is named, and the chain is walked past a parent already done, so a grandchild
// under a done parent is refused by whichever issue above it is still merging.
//
// The tree is read once and every judgement of the request is made over those records, as
// release_children judges a whole wave over one read of them: the architect's ownership of the
// child (childOfTree), the root whose linger stops a rerun, and the chain the ancestor is found on
// (record.AcceptedAncestorIn).
//
// Only after those judgements does it read the child from Dispatch, through the request's cached
// reader, which reads a child whose detail read fails from the project listing, as
// release_children does. A reading whose status is not the Dispatch status the record holds
// (record.Issue.DispatchStatus) is a move the daemon has not taken yet, a person's icebox among
// them: the rerun answers 409 ISSUE_CHANGED naming both statuses and writes nothing
// (rerunUntaken). Otherwise it writes todo at the sequence of that reading (setDispatchStatus), not
// at the record's: a comment or a role-holder change on the child moves its sequence with no status
// event the record would take. A change Dispatch recorded after the reading refuses the write 409
// ISSUE_CHANGED, and the record takes nothing from it.
func (s *server) rerunChild(w http.ResponseWriter, r *http.Request) {
	tree, ok := s.childOfTree(w, r)
	if !ok {
		return
	}
	child := tree.issue
	if child.Phase != phase.Done {
		s.writeFailure(w, r, http.StatusConflict, "CHILD_RUNNING", s.childRunning(r.Context(), child))
		return
	}
	at := slices.IndexFunc(tree.members, func(member record.Issue) bool { return member.Key == child.Tree })
	if at < 0 {
		s.writeFailure(w, r, http.StatusInternalServerError, "RECORD_UNAVAILABLE", "could not read the tree root")
		return
	}
	if root := tree.members[at]; root.Lingers() {
		s.writeFailure(w, r, http.StatusConflict, "TREE_LINGERING", fmt.Sprintf("the tree %s is lingering after it left the workflow, so %s cannot run in it again", root.Key, child.Key))
		return
	}
	if ancestor := record.AcceptedAncestorIn(tree.members, child.Tree, child.Key, ""); ancestor != "" {
		s.writeFailure(w, r, http.StatusConflict, "CHILD_UNDER_ACCEPTED_PARENT", childUnderAcceptedParent(child.Key, ancestor, "run it again"))
		return
	}
	if s.dispatch == nil {
		s.writeFailure(w, r, http.StatusInternalServerError, "DISPATCH_UNAVAILABLE", "Dispatch is unavailable")
		return
	}
	reading, ok := s.cachedIssueReader(rerunChildRoute.name)(w, r, child.Key)
	if !ok {
		return
	}
	if reading.Status != child.DispatchStatus {
		s.writeFailure(w, r, http.StatusConflict, "ISSUE_CHANGED", rerunUntaken(child, reading))
		return
	}
	if written, ok := s.setDispatchStatus(w, r, rerunChildRoute, callerOf(tree.grant), reading, "todo"); ok && s.applyOwnStatusWrite(w, r, written, claim.RoleArchitect, "") {
		s.writeAnswer(w, r, AnswerEmptyObject, http.StatusOK, EmptyResponse{})
	}
}

// rerunUntaken is rerun_child's 409 ISSUE_CHANGED for a child whose reading in the request shows
// another status than the Dispatch status its record took: a move the daemon has not taken yet,
// which a rerun would write over. It stands while Dispatch's status and the record's differ: it
// clears once the record takes the move from its Dispatch event, or once Dispatch shows the
// record's status again. read_record withholds the record's Dispatch status, so the text names
// what the architect can read, the child in Dispatch, and when the same call is refused.
func rerunUntaken(child record.Issue, reading dispatch.Issue) string {
	return fmt.Sprintf("Dispatch shows %[1]s %[2]s, but the daemon's record took %[3]s: a move that the daemon has not taken yet. Nothing was written. "+
		"The daemon takes that move from its Dispatch event. Read %[1]s in Dispatch (dispatch read --issue %[1]s), decide on what it shows, "+
		"and call rerun_child again once the daemon has taken that move; the same call is refused this way while Dispatch's status and the daemon's record differ.",
		child.Key, reading.Status, child.DispatchStatus)
}

// childRunning is why rerun_child refuses child, which the record holds in the workflow
// (CHILD_RUNNING), told as what the architect does next. The restart of a running child is the
// owning architect's backlog, then rerun_child, and the daemon takes that backlog from its
// Dispatch event (workflow's sessionStatusWrite), which the event consumer can deliver late
// (dispatch://INFRA-3178/spec R1). So the refusal reads the child from Dispatch once. Where
// Dispatch already shows a status that takes the child out of the workflow (record.OutOfWorkflow),
// the architect wrote its move and the daemon has not taken it yet, so the architect calls again
// once read_record shows the child at phase done. That move can also be one the daemon sets back,
// and then Dispatch stops showing it, so the reason also says which writes the daemon sets back
// and that the architect then writes backlog first. Anywhere else the architect writes backlog
// first. A read that fails gives that second reason: the refusal stands without the read, so it
// never fails 502. A rerun the record takes reads the child too, once its judgements pass, for the
// reading it writes at (rerunChild).
func (s *server) childRunning(ctx context.Context, child record.Issue) string {
	if s.dispatch != nil {
		shown, err := s.dispatch.IssueRow(ctx, child.Key)
		if err == nil && record.OutOfWorkflow(shown.Status) {
			return fmt.Sprintf("Dispatch shows %s for %s, but the daemon has not taken that move yet. The record still shows %s in phase %s. "+
				"Call rerun_child again when read_record shows %s at phase done. "+
				"If dispatch read --issue %s no longer shows %s, the daemon set the move back. "+
				"In that case, write backlog on %s first (dispatch issue-update --issue %s --status backlog). "+
				"The daemon sets back a phase worker's write and a write by an architect that does not own %s. "+
				"It also sets back a write of the status that Dispatch already showed.",
				shown.Status, child.Key, child.Key, child.Phase, child.Key, child.Key, shown.Status, child.Key, child.Key, child.Key)
		}
		if err != nil {
			s.log.Warn("api: rerun_child could not read the running child from Dispatch, so its refusal says to write backlog first", "issue", child.Key, "error", err)
		}
	}
	return fmt.Sprintf("%s is in phase %s, so rerun_child cannot run it again now. The restart of a running child is backlog, then rerun_child. "+
		"Write backlog on %s first (dispatch issue-update --issue %s --status backlog). Then call rerun_child again when read_record shows %s at phase done.",
		child.Key, child.Phase, child.Key, child.Key, child.Key)
}

// treeChild is rerun_child's child as childOfTree authorized it: its record, every record of its
// tree read with it, and the architect's grant.
type treeChild struct {
	issue   record.Issue
	members []record.Issue
	grant   credential.Grant
}

// childOfTree reads rerun_child's ChildRequest and authorizes it: an architect's grant, and an
// issue of its tree that the architect owns for the rerun (record.OwnsUnder) other than the tree
// root, which leaves the workflow only with the whole tree. A sub-architect owns only the issues
// under its own issue, never its own issue, the root, a sibling or an issue under a sibling: an
// issue's run is moved by an architect above it, as one released it (releasableChild). The rule is
// record.OwnsUnder, which the engine also asks before it takes the owning architect's status on a
// child (workflow's sessionStatusWrite), so the API and the engine agree on the owner.
//
// It reads the issue and its tree once (ownedIssueInTree), judges the architect's place in the tree
// and its ownership over those records, then answers them, so rerunChild makes every judgement of
// the request over that one read. Before that read, and after the architect's grant, it takes the
// project step (issueOfOwnProject): an issue of another Dispatch project is refused 403
// ISSUE_OF_ANOTHER_PROJECT, so the record of a foreign child, where the record holds one, is never
// read and never moved. Ownership is judged first among the record's judgements, so a
// sub-architect that names an issue not under its own is told only that, whatever the issue's run.
// The tree root's architect owns every issue of its tree, so it gets each of the route's answers,
// CHILD_REQUIRED for the root included. It answers the architect's grant beside the child, since
// the rerun's status write names the claim it was minted for (callerOf).
func (s *server) childOfTree(w http.ResponseWriter, r *http.Request) (treeChild, bool) {
	var req ChildRequest
	if !s.readBody(w, r, &req, s.redeemIdentityCheck) || !s.requireFailureFields(w, r, field{"grantId", req.GrantID}, field{"issue", req.Issue}) {
		return treeChild{}, false
	}
	if !claim.IsIssueKey(req.Issue) {
		s.writeFailure(w, r, http.StatusBadRequest, "INVALID_ISSUE", "issue is not an issue key")
		return treeChild{}, false
	}
	grant, ok := s.architectGrant(w, r, req.GrantID)
	if !ok {
		return treeChild{}, false
	}
	if !s.issueOfOwnProject(w, r, req.Issue) {
		return treeChild{}, false
	}
	recorded, members, owned, err := s.ownedIssueInTree(r.Context(), req.Issue, grant.Claim)
	if s.notOwned(w, r, recorded, owned, err) || s.notRecorded(w, r, recorded) {
		return treeChild{}, false
	}
	child := *recorded
	if !record.OwnsUnder(members, child.Tree, grant.Issue, child) {
		s.notUnder(w, r, "rerun_child", child.Key, grant)
		return treeChild{}, false
	}
	if claim.IsTreeRoot(child.Key, child.Tree) {
		s.writeFailure(w, r, http.StatusForbidden, "CHILD_REQUIRED", fmt.Sprintf("%s is the tree root. rerun_child takes a child of it.", child.Key))
		return treeChild{}, false
	}
	return treeChild{issue: child, members: members, grant: grant}, true
}

func validPhase(value phase.Phase) bool {
	return slices.Contains(phase.All, value)
}

func validUUID(value string) bool {
	if len(value) != 36 {
		return false
	}
	for index, character := range value {
		if index == 8 || index == 13 || index == 18 || index == 23 {
			if character != '-' {
				return false
			}
			continue
		}
		if !((character >= '0' && character <= '9') || (character >= 'a' && character <= 'f') ||
			(character >= 'A' && character <= 'F')) {
			return false
		}
	}
	return true
}
