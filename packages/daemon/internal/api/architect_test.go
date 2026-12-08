package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/dispatchbody"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/credential"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// Each mutating architecture operation must be explicitly registered. A 404 here silently turns
// an agent action into a no-op at its caller, while a 400 identifies that the API received it and
// rejected the missing capability before it can mutate anything.
func TestArchitectFactRoutesRejectMissingGrantID(t *testing.T) {
	h := newHarness(t)
	for _, route := range []string{
		"/legion/v1/gates/register",
		"/legion/v1/plans/register",
		"/legion/v1/tasks/stop",
		"/legion/v1/waves/release",
		"/legion/v1/phase/backward",
		"/legion/v1/phase/retry",
		"/legion/v1/signoff",
		"/legion/v1/children/rerun",
	} {
		t.Run(route, func(t *testing.T) {
			recorder := h.request(http.MethodPost, route, map[string]any{}, nil)
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body %s", recorder.Code, recorder.Body)
			}
		})
	}
}

type factRecorder struct {
	mu      sync.Mutex
	facts   []intake.Fact
	refusal *intake.Refusal
	// err, when set, is every apply's answer instead: the handler fails, so the fact's transaction
	// rolls back (intake.ApplyFact) and the fact is not among facts.
	err error
	// told is each issue and task the completion route's hook was told of (HandoffCompleted), in
	// order.
	told []toldCompletion
}

// toldCompletion is one call of the completion route's hook: the issue, and the task of the plan
// whose step completed ("" for an issue with no plan rows).
type toldCompletion struct {
	issue, task string
}

// Apply records fact and answers the refusal the recorder holds. A report or a withdrawal of a
// defect it takes is answered as the workflow answers one it takes (intake.Result.Defect), since
// the two routes answer what the workflow did with the defect.
func (r *factRecorder) Apply(_ context.Context, _ pgx.Tx, fact intake.Fact) (intake.Result, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return intake.Result{}, r.err
	}
	r.facts = append(r.facts, fact)
	result := intake.Result{Refusal: r.refusal}
	if r.refusal == nil {
		switch fact.(type) {
		case intake.DefectReport:
			result.Defect = &intake.DefectAnswer{Defect: 1, State: intake.DefectRecorded, NextChange: 2}
		case intake.DefectWithdrawal:
			result.Defect = &intake.DefectAnswer{Defect: 1, State: intake.DefectWithdrawn}
		}
	}
	return result, nil
}

func (r *factRecorder) recorded() []intake.Fact {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]intake.Fact(nil), r.facts...)
}

// completed is the completion route's hook (Options.HandoffCompleted), which records what it is told.
func (r *factRecorder) completed(issue, task string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.told = append(r.told, toldCompletion{issue: issue, task: task})
}

// completions is each call of the completion route's hook, in order.
func (r *factRecorder) completions() []toldCompletion {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]toldCompletion(nil), r.told...)
}

// statusWrite is one status write Dispatch took: the issue, the status, and the issue's sequence
// the write was made at. A write (SetStatusAt) lands only at the sequence of the reading it names,
// which Dispatch holds to the issue's last_seq, so a person's move since the caller's read refuses
// it.
type statusWrite struct {
	issue  string
	status string
	seq    int64
}

type statusRecorder struct {
	// err, when set, is every status write's answer instead, Dispatch's trouble.
	err    error
	writes []statusWrite
	// foreignOpen names, by issue, the open children of another project an acceptance write of that
	// issue is refused for (409 FOREIGN_CHILD_OPEN), as Dispatch refuses it; acceptances is each
	// acceptance write the fake took, as `<issue>=<status>`, which writes keeps as well.
	foreignOpen map[string][]dispatch.ForeignChild
	acceptances []string
	// lostAnswer, when set, is the answer of an acceptance write the fake took all the same, as a
	// write whose answer was lost on its way back (a timeout, a body cut short); and writeBackErr,
	// when set, is the answer of every write fenced on a sequence that is no acceptance write, an
	// acceptance's write back.
	lostAnswer   error
	writeBackErr error
	// keys is each key the fake's keyed layer holds with its first run's answer, and keyedRuns
	// how many keyed requests ran (SetAcceptanceStatus).
	keys      map[string]keyedAnswer
	keyedRuns int
	// acceptanceCalls is every acceptance write sent, in order, and beforeAcceptance, when set,
	// is asked of each before the fake's own keyed layer, with how many were sent so far: one it
	// handles is answered as it says.
	acceptanceCalls  []dispatch.AcceptanceWrite
	beforeAcceptance func(write dispatch.AcceptanceWrite, attempt int) (dispatch.Issue, bool, error)
	// beforeRead, when set, runs before each issue read: what someone does after the route read the
	// record and before it reads Dispatch.
	beforeRead func(ctx context.Context, issue string)
	// before maps an issue key to a person's act in Dispatch that lands between the route's read
	// of the issue and its status write of it: it runs once, at the start of the next status write
	// of that issue, before Dispatch's fence compares the write's sequence, as interleaving does for
	// the outbox's status row (internal/daemon).
	before map[string]func()
	// taken is every other Dispatch write the fake took, in order, as `<method> <issue or
	// project>`: a message, a document upload, a role-holder publication, and a write of the
	// gated steps, the design gates, a step, a step's rating, a step's experiment or a plan. It
	// keeps none of them.
	taken []string
	// documents maps each Dispatch document id this fake knows to the issue carrying it.
	documents map[string]string
	// approved maps a document id to the version Dispatch shows approved, its latest; absent means
	// no approval.
	approved map[string]int
	// approvals maps a document id to the whole approval Dispatch shows for it, read ahead of
	// approved.
	approvals map[string]dispatch.Approval
	issues    map[string]dispatch.Issue
	// artifacts maps an issue key to the documents and files Dispatch lists for it; reviews maps a
	// document id to its reviews, newest first, as Dispatch lists them, so a case can give a
	// document a session's approval or Dispatch's own; and versions maps a document id to the
	// markdown of each of its versions, by number. An issue or a document a case leaves out has
	// none, and a version it gives no text is Dispatch's 404. None of these reads is logged in reads.
	artifacts map[string][]dispatch.Artifact
	reviews   map[string][]dispatch.Review
	versions  map[string]map[int]string
	// artifactFails names the issues whose artifacts read fails with the error given, as Dispatch's
	// trouble.
	artifactFails map[string]error
	// handoffs is each Dispatch handoff record this fake knows, by id; handoffErr, when set, is
	// every handoff read's answer instead, Dispatch's trouble.
	handoffs   map[string]dispatch.Handoff
	handoffErr error
	// readFails names the issues whose detail read fails with the error given, as Dispatch's did
	// for some children in a deployment; the listing still carries them unless listFails is set.
	readFails map[string]error
	listFails error
	// plans is each version of a plan document this fake knows, by planVersion(id, version), and
	// planErr, when set, every such read's answer instead.
	plans   map[string]dispatch.DocumentVersion
	planErr error
	// reads is every issue and document read, in order: `issue:<key>`, `approval:<id>` and
	// `plan:<id>@<version>`.
	reads []string
	// events is each issue's Dispatch event log, by key, as EventsAfter serves it: each event's
	// seq, type, actor and payload. An issue it leaves out has none. eventsErr, when set, is every
	// log read's answer instead, Dispatch's trouble.
	events    map[string][]statusEvent
	eventsErr error
}

// planVersion keys statusRecorder.plans: one version of one document.
func planVersion(artifactID string, version int) string {
	return fmt.Sprintf("%s@%d", artifactID, version)
}

// PlanDocument answers Dispatch's read of one version of a document with its blocks: the version
// the case gave, or Dispatch's 404 for one it did not.
func (r *statusRecorder) PlanDocument(_ context.Context, artifactID string, version int) (dispatch.DocumentVersion, error) {
	r.reads = append(r.reads, "plan:"+planVersion(artifactID, version))
	if r.planErr != nil {
		return dispatch.DocumentVersion{}, r.planErr
	}
	document, ok := r.plans[planVersion(artifactID, version)]
	if !ok {
		return dispatch.DocumentVersion{}, &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "version not found"}
	}
	return document, nil
}

// ListIssues answers Dispatch's project listing: every issue the fake knows, in key order, as the
// listing summarizes it.
func (r *statusRecorder) ListIssues(context.Context, string, []string) ([]dispatch.IssueSummary, error) {
	r.reads = append(r.reads, "listing")
	if r.listFails != nil {
		return nil, r.listFails
	}
	keys := make([]string, 0, len(r.issues))
	for key := range r.issues {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	summaries := make([]dispatch.IssueSummary, 0, len(keys))
	for _, key := range keys {
		issue := r.issues[key]
		summaries = append(summaries, dispatch.IssueSummary{Key: issue.Key, Title: issue.Title, Status: issue.Status, Parent: issue.Parent, Rank: issue.Rank,
			HandedOver: issue.HandedOver, LastSeq: issue.LastSeq, ResolvedRepo: issue.ResolvedRepo, BlockedBy: issue.BlockedBy,
			ClaimedBy: issue.Claim.Holder(), ClaimUnread: issue.ClaimUnread})
	}
	return summaries, nil
}

// ListChildren answers Dispatch's list of an issue's children in every project: every issue the
// fake knows whose parent is parent, in key order. No route of the daemon's API reads it, so it
// records no read.
func (r *statusRecorder) ListChildren(_ context.Context, parent string) ([]dispatch.IssueSummary, error) {
	keys := make([]string, 0, len(r.issues))
	for key, issue := range r.issues {
		if issue.Parent != nil && *issue.Parent == parent {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	children := make([]dispatch.IssueSummary, 0, len(keys))
	for _, key := range keys {
		issue := r.issues[key]
		children = append(children, dispatch.IssueSummary{Key: issue.Key, Title: issue.Title, Status: issue.Status, Parent: issue.Parent, Rank: issue.Rank,
			HandedOver: issue.HandedOver, LastSeq: issue.LastSeq, ResolvedRepo: issue.ResolvedRepo, BlockedBy: issue.BlockedBy,
			ClaimedBy: issue.Claim.Holder(), ClaimUnread: issue.ClaimUnread})
	}
	return children, nil
}

// ParkedLabelled answers no issue: no route of the API prepares a person's approval.
func (r *statusRecorder) ParkedLabelled(context.Context, string) ([]dispatch.IssueSummary, error) {
	return nil, nil
}

func (r *statusRecorder) IssueRow(ctx context.Context, key string) (dispatch.Issue, error) {
	if r.beforeRead != nil {
		r.beforeRead(ctx, key)
	}
	r.reads = append(r.reads, "issue:"+key)
	if err, fails := r.readFails[key]; fails {
		return dispatch.Issue{}, err
	}
	issue, ok := r.issues[key]
	if !ok {
		return dispatch.Issue{}, &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "issue not found"}
	}
	return issue, nil
}

// SetStatusAt answers as Dispatch's PATCH with expected_sequence does: a write whose reading is
// not at the issue's last_seq is refused 409 ISSUE_CHANGED and changes nothing, since Dispatch
// compares the two for equality (packages/envoy/internal/dispatch/api/issue_patch.go); any other
// is written at the issue's sequence. It first takes the issue's before act, a person's move
// between the caller's read and its write.
func (r *statusRecorder) SetStatusAt(_ context.Context, reading dispatch.Issue, status string) (dispatch.Issue, error) {
	r.actBefore(reading.Key)
	if r.writeBackErr != nil {
		return dispatch.Issue{}, r.writeBackErr
	}
	if err := r.changedSince(reading); err != nil {
		return dispatch.Issue{}, err
	}
	return r.write(reading.Key, status), nil
}

// SetStatusMarked is this fake's own SetStatusAt too: the marked write is a status write.
func (r *statusRecorder) SetStatusMarked(ctx context.Context, reading dispatch.Issue, status, _ string, _ int) (dispatch.Issue, error) {
	return r.SetStatusAt(ctx, reading, status)
}

// changedSince is Dispatch's refusal of a write fenced on reading's sequence where the issue the
// fake keeps stands at another one (409 ISSUE_CHANGED), and r.err, Dispatch's trouble, before it.
func (r *statusRecorder) changedSince(reading dispatch.Issue) error {
	if r.err != nil {
		return r.err
	}
	if reading.LastSeq != r.issues[reading.Key].LastSeq {
		return &dispatch.Error{Status: http.StatusConflict, Code: "ISSUE_CHANGED", Message: "the issue changed since the sequence you read"}
	}
	return nil
}

// actBefore runs the act a case gave key's next status write (before), once.
func (r *statusRecorder) actBefore(key string) {
	if act, ok := r.before[key]; ok {
		delete(r.before, key)
		act()
	}
}

// write is a status write Dispatch took, at the sequence the issue stands at: it answers the issue
// as the write left it, its sequence moved on by the one event every status write makes, the
// issue's own status included. The fake keeps the written issue, so a later read sees the write.
func (r *statusRecorder) write(key, status string) dispatch.Issue {
	written, ok := r.issues[key]
	if !ok {
		written = dispatch.Issue{Key: key}
	}
	r.writes = append(r.writes, statusWrite{issue: key, status: status, seq: written.LastSeq})
	written.Status = status
	written.LastSeq++
	if r.issues == nil {
		r.issues = map[string]dispatch.Issue{}
	}
	r.issues[key] = written
	return written
}

// moved is a person's move of key to status in Dispatch: the one event it makes moves the issue's
// sequence on by one.
func (r *statusRecorder) moved(key, status string) {
	issue := r.issues[key]
	issue.Status, issue.LastSeq = status, issue.LastSeq+1
	r.issues[key] = issue
}

// eventWithoutStatus is an event of key in Dispatch that leaves its status as it is, a comment or
// a role-holder change: it moves the issue's sequence on by one, and no status event follows it.
func (r *statusRecorder) eventWithoutStatus(key string) {
	issue := r.issues[key]
	issue.LastSeq++
	r.issues[key] = issue
}

// SetAcceptanceStatus is Dispatch's keyed PATCH as the acceptance makes it. A key the fake holds
// answers its first run's answer again, replayed. Otherwise the request runs, judged in Dispatch's
// order: r.err, Dispatch's trouble, answers it unstored, as the keyed layer stores no 5xx and no
// transport failure; then 409 ISSUE_CHANGED where the issue stands at another sequence than the
// request's; then Dispatch's 409 FOREIGN_CHILD_OPEN where foreignOpen names children of the issue;
// and otherwise the write is taken and kept as write keeps a status write, and in acceptances. Each
// stored answer names the key back. lostAnswer, once a write is taken, is answered in its place,
// unstored, as an answer lost on its way back; keyedRuns counts the requests that ran.
func (r *statusRecorder) SetAcceptanceStatus(_ context.Context, write dispatch.AcceptanceWrite) (dispatch.Issue, error) {
	r.acceptanceCalls = append(r.acceptanceCalls, write)
	r.actBefore(write.Issue)
	if r.beforeAcceptance != nil {
		if issue, handled, err := r.beforeAcceptance(write, len(r.acceptanceCalls)); handled {
			return issue, err
		}
	}
	if held, ok := r.keys[write.Key]; ok {
		var refusal *dispatch.Error
		if errors.As(held.err, &refusal) {
			replayed := *refusal
			replayed.Replayed = true
			return dispatch.Issue{}, &replayed
		}
		return held.issue, nil
	}
	if r.err != nil {
		// A handler's coded 4xx is the key's stored answer, naming the key back; a 5xx and a
		// transport failure are stored by no keyed layer, and name nothing back.
		var refusal *dispatch.Error
		if errors.As(r.err, &refusal) && refusal.Code != "" && refusal.Status/100 == 4 {
			echoed := *refusal
			echoed.Echoed = true
			return dispatch.Issue{}, &echoed
		}
		return dispatch.Issue{}, r.err
	}
	r.keyedRuns++
	issue := dispatch.Issue{Key: write.Issue, LastSeq: write.Sequence}
	store := func(written dispatch.Issue, err error) (dispatch.Issue, error) {
		if r.keys == nil {
			r.keys = map[string]keyedAnswer{}
		}
		var refusal *dispatch.Error
		if errors.As(err, &refusal) {
			refusal.Echoed = true
		}
		r.keys[write.Key] = keyedAnswer{issue: written, err: err}
		return written, err
	}
	if err := r.changedSince(issue); err != nil {
		return store(dispatch.Issue{}, err)
	}
	if children := r.foreignOpen[issue.Key]; len(children) > 0 {
		return store(dispatch.Issue{}, &dispatch.Error{Status: http.StatusConflict, Code: dispatch.ForeignChildOpen,
			Message: issue.Key + " has an open child of another project", Issues: children})
	}
	written := r.write(issue.Key, write.Status)
	r.acceptances = append(r.acceptances, issue.Key+"="+write.Status)
	store(written, nil)
	if r.lostAnswer != nil {
		return dispatch.Issue{}, r.lostAnswer
	}
	return written, nil
}

// sentKeys is each key an acceptance write was sent under, once, in the order first sent.
func (r *statusRecorder) sentKeys() []string {
	var keys []string
	for _, call := range r.acceptanceCalls {
		if !slices.Contains(keys, call.Key) {
			keys = append(keys, call.Key)
		}
	}
	return keys
}

// keyedAnswer is the first answer the fake's keyed layer stored for a key: the issue a write that
// landed left, or the refusal its request met.
type keyedAnswer struct {
	issue dispatch.Issue
	err   error
}

func (r *statusRecorder) HandOver(context.Context, dispatch.Issue, string) error {
	return errors.New("the architect routes hand nothing over")
}

func (r *statusRecorder) ReleaseClaim(context.Context, string) error {
	return errors.New("the architect routes release no claim")
}

func (r *statusRecorder) PostMessage(_ context.Context, key, _ string) error {
	r.taken = append(r.taken, "PostMessage "+key)
	return nil
}
func (r *statusRecorder) MessageBodiesSince(context.Context, string, time.Time) ([]string, error) {
	return nil, nil
}

// EventsAfter answers each event of key's log after seq, in order, as Dispatch encodes one, or
// eventsErr where it is set.
func (r *statusRecorder) EventsAfter(_ context.Context, key string, after int64) ([]json.RawMessage, error) {
	if r.eventsErr != nil {
		return nil, r.eventsErr
	}
	var events []json.RawMessage
	for _, event := range r.events[key] {
		if event.seq <= after {
			continue
		}
		encoded, err := json.Marshal(map[string]any{"issue_key": key, "seq": event.seq, "type": "issue.updated",
			"actor": map[string]string{"kind": event.kind, "id": event.id}, "payload": map[string]any{"changed": []string{"status"}}})
		if err != nil {
			return nil, err
		}
		events = append(events, encoded)
	}
	return events, nil
}

// statusEvent is one status change of an issue's Dispatch log: its sequence and its actor.
type statusEvent struct {
	seq      int64
	kind, id string
}

// Approval answers Dispatch's document read. A document this fake knows that the case under test
// gave neither a role nor a slug is its issue's primary document, which is what the spec step of
// the design gate binds to and what nearly every registration here registers; a case that drives
// another step says so by setting the role or the slug it gave the document.
func (r *statusRecorder) Approval(_ context.Context, artifactID string) (dispatch.Approval, error) {
	r.reads = append(r.reads, "approval:"+artifactID)
	issue, ok := r.documents[artifactID]
	if !ok {
		return dispatch.Approval{}, &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "artifact not found"}
	}
	primary := func(approval dispatch.Approval) dispatch.Approval {
		approval.IssueKey = issue
		approval.Primary = approval.Role == "" && approval.Slug == ""
		return approval
	}
	if approval, shown := r.approvals[artifactID]; shown {
		return primary(approval), nil
	}
	if version, approved := r.approved[artifactID]; approved {
		return primary(dispatch.Approval{State: "approved", LatestVersion: version, Version: &version, By: dispatch.Actor{Kind: "user", ID: "alice"}}), nil
	}
	return primary(dispatch.Approval{State: "none", LatestVersion: 1}), nil
}

// Ask answers Dispatch's 404 for every ask: no route of the API reads an ask by its id.
func (r *statusRecorder) Ask(context.Context, string) (dispatch.Ask, error) {
	return dispatch.Ask{}, &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "ask not found"}
}

// Artifacts answers Dispatch's list of an issue's documents and files: those the case under test
// gave the issue.
func (r *statusRecorder) Artifacts(_ context.Context, key string) ([]dispatch.Artifact, error) {
	if err, fails := r.artifactFails[key]; fails {
		return nil, err
	}
	return r.artifacts[key], nil
}

// Reviews answers a document's review list, newest first: those the case under test gave the
// document. A document this fake does not know is Dispatch's 404, as its approval read is.
func (r *statusRecorder) Reviews(_ context.Context, artifactID string) ([]dispatch.Review, error) {
	if _, ok := r.documents[artifactID]; !ok {
		return nil, &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "artifact not found"}
	}
	return r.reviews[artifactID], nil
}

// DocumentVersion answers the markdown the case under test gave the document's version, and
// Dispatch's 404 for a document this fake does not know or a version it holds no text for.
func (r *statusRecorder) DocumentVersion(_ context.Context, artifactID string, version int) (string, error) {
	if _, ok := r.documents[artifactID]; !ok {
		return "", &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "artifact not found"}
	}
	markdown, ok := r.versions[artifactID][version]
	if !ok {
		return "", &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "not found"}
	}
	return markdown, nil
}

func (r *statusRecorder) Handoff(_ context.Context, id string) (dispatch.Handoff, error) {
	if r.handoffErr != nil {
		return dispatch.Handoff{}, r.handoffErr
	}
	handoff, ok := r.handoffs[id]
	if !ok {
		return dispatch.Handoff{}, &dispatch.Error{Status: http.StatusNotFound, Code: "HANDOFF_NOT_FOUND", Message: "handoff not found"}
	}
	return handoff, nil
}

func (r *statusRecorder) WebhookAppInstalled(context.Context, string) (bool, error) {
	return true, nil
}
func (r *statusRecorder) DeliveryRank(context.Context, string, []string, []string, []string, []string) (dispatch.DeliveryRankAnswer, error) {
	return dispatch.DeliveryRankAnswer{}, dispatch.ErrNoDeliveryRankRoute
}
func (r *statusRecorder) ArtifactChanges(context.Context, string, int, int) (dispatch.ArtifactChanges, error) {
	return dispatch.ArtifactChanges{}, nil
}
func (r *statusRecorder) ApprovedVersionBefore(context.Context, string, int) (int, error) {
	return 0, nil
}

func (r *statusRecorder) PutGatedSteps(_ context.Context, project string, _ []string) error {
	r.taken = append(r.taken, "PutGatedSteps "+project)
	return nil
}

func (r *statusRecorder) PutStep(_ context.Context, key, _ string, _ dispatch.StepWrite) error {
	r.taken = append(r.taken, "PutStep "+key)
	return nil
}
func (r *statusRecorder) PutStepRating(_ context.Context, key, _ string, _ dispatch.StepWrite, _ dispatch.PlanRating) error {
	r.taken = append(r.taken, "PutStepRating "+key)
	return nil
}
func (r *statusRecorder) PutStepExperiment(_ context.Context, key, _ string, _ dispatch.StepWrite, _ dispatch.StepExperiment) error {
	r.taken = append(r.taken, "PutStepExperiment "+key)
	return nil
}
func (r *statusRecorder) PutPlan(_ context.Context, key, _ string, _ dispatch.PlanWrite) error {
	r.taken = append(r.taken, "PutPlan "+key)
	return nil
}
func (r *statusRecorder) PutDesignGates(_ context.Context, key string, _ []dispatch.DesignGateDocument) error {
	r.taken = append(r.taken, "PutDesignGates "+key)
	return nil
}

// IssueResults and IssueResultsAt answer the issue's results with no check. No route of this
// package reads an issue's results.
func (r *statusRecorder) IssueResults(_ context.Context, key string) (dispatch.IssueResults, error) {
	return dispatch.IssueResults{Issue: key, Checks: []dispatch.CheckBlock{}}, nil
}
func (r *statusRecorder) IssueResultsAt(_ context.Context, key, _ string) (dispatch.IssueResults, error) {
	return dispatch.IssueResults{Issue: key, Checks: []dispatch.CheckBlock{}}, nil
}

// IssueChildren answers that the issue has no child. No route of this package reads an issue's
// children.
func (r *statusRecorder) IssueChildren(context.Context, string) ([]dispatch.IssueChild, error) {
	return nil, nil
}

// UploadArtifact answers an upload with the slug Dispatch files the name under, and keeps no
// document. No route of this package writes a document of an issue's.
func (r *statusRecorder) UploadArtifact(_ context.Context, key, name, _ string) (string, error) {
	r.taken = append(r.taken, "UploadArtifact "+key)
	return name, nil
}

// ArtifactToken finds no document, and UploadArtifactOver answers an upload as UploadArtifact
// does. No route of this package reads or writes a document of an issue's.
func (r *statusRecorder) ArtifactToken(context.Context, string, string) (dispatch.DocumentToken, error) {
	return dispatch.DocumentToken{}, dispatch.ErrDocumentNotFound
}
func (r *statusRecorder) UploadArtifactOver(_ context.Context, key, name, _, _ string) (string, error) {
	r.taken = append(r.taken, "UploadArtifactOver "+key)
	return name, nil
}

// PutRoleHolders takes a role-holder publication and keeps none. No route of this package
// publishes a role holder.
func (r *statusRecorder) PutRoleHolders(_ context.Context, key string, _ []dispatch.RoleHolder) error {
	r.taken = append(r.taken, "PutRoleHolders "+key)
	return nil
}

var _ dispatch.Client = (*statusRecorder)(nil)

func newArchitectHarness(t *testing.T, grants *credential.Grants, refusal *intake.Refusal) (*harness, *factRecorder, *statusRecorder) {
	t.Helper()
	return newArchitectHarnessGating(t, nil, grants, refusal)
}

// newArchitectHarnessGating is newArchitectHarness for a deployment gating steps, which is what
// register_gate resolves a registration's step against; nil steps take the shipped default, the
// one step spec. The server is the daemon of testDispatchProject, and its log is the harness's
// (serverLog).
func newArchitectHarnessGating(t *testing.T, steps []record.DesignStep, grants *credential.Grants, refusal *intake.Refusal) (*harness, *factRecorder, *statusRecorder) {
	t.Helper()
	h := newHarness(t)
	if grants == nil {
		grants = credential.New(nil)
	}
	// Dispatch shows the tree root LEGION-208 at event sequence 7, which register_gate reads before
	// the approval; a test that reads other issues replaces the map.
	facts, statuses := &factRecorder{refusal: refusal}, &statusRecorder{issues: map[string]dispatch.Issue{"LEGION-208": {Key: "LEGION-208", LastSeq: 7}}}
	h.handler = NewServer("127.0.0.1", 8437, Options{
		Supervisor:          h.supervisor,
		BootTokens:          h.tokens,
		Project:             testProject,
		DispatchProject:     testDispatchProject,
		OperatorToken:       testOperatorToken,
		Controller:          h.store,
		Steps:               steps,
		Grants:              grants,
		Pool:                h.store.Pool(),
		Record:              record.NewStore(),
		Handlers:            []intake.Handler{facts},
		Dispatch:            statuses,
		AcceptanceRetryWait: time.Millisecond,
		Log:                 slog.New(slog.NewTextHandler(h.serverLog, nil)),
	}).Handler
	return h, facts, statuses
}

func seedTree(t *testing.T, h *harness, root string, children ...string) {
	t.Helper()
	records := record.NewStore()
	err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		if err := records.PutIssue(context.Background(), tx, record.Issue{
			Key: root, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: testProject, Title: root, Phase: phase.Planning, Status: "in_progress",
		}); err != nil {
			return err
		}
		for _, child := range children {
			parent := root
			if err := records.PutIssue(context.Background(), tx, record.Issue{
				Key: child, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: testProject, Title: child, Parent: &parent,
				Phase: phase.Planning, Status: "in_progress",
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed tree: %v", err)
	}
}

type liveClaim struct {
	h       *harness
	token   claim.Token
	session string
	secret  string
	tree    string
	issue   string
}

func newLiveClaim(t *testing.T, h *harness, issue string, role claim.Role) liveClaim {
	t.Helper()
	return newLiveClaimIn(t, h, issue, issue, role)
}

// newLiveClaimIn is newLiveClaim for an issue of tree: a sub-architect or a worker on a child.
func newLiveClaimIn(t *testing.T, h *harness, tree, issue string, role claim.Role) liveClaim {
	t.Helper()
	token, boot := h.launchIn(tree, issue, role)
	session := "ses_" + string(role) + "_" + issue
	registration := h.registered(boot, session)
	c := liveClaim{h: h, token: token, session: session, secret: registration.Secret, tree: tree, issue: issue}
	// A worker reports a completion inside the turn of the task it was given, and the daemon
	// attributes the completion to that delivery, so a live claim in these tests holds one.
	working(t, h, token, issue)
	return c
}

// working hands the claim a task of the run the issue is on and starts its turn, which is what a
// pane looks like when it calls handoff complete. A test that wants a worker still holding an
// older run's task delivers that one itself.
func working(t *testing.T, h *harness, token claim.Token, issue string) {
	t.Helper()
	machine, ok := h.supervisor.Machine(token)
	if !ok {
		t.Fatalf("no machine for %s", token)
	}
	generation := issueGeneration(t, h, issue)
	if err := machine.Handle(context.Background(), supervise.RequestReady{Claim: token, Generation: machine.Claim().Generation, Session: machine.Claim().Session}); err != nil {
		t.Fatalf("ready %s: %v", token, err)
	}
	id := "outbox:" + string(token)
	if err := machine.Handle(context.Background(), supervise.RequestDeliver{Claim: token, Task: "the task", ID: id, Generation: generation}); err != nil {
		t.Fatalf("deliver to %s: %v", token, err)
	}
	if err := machine.Handle(context.Background(), supervise.StreamTurnStart{Claim: token, DeliveryID: id}); err != nil {
		t.Fatalf("start the turn on %s: %v", token, err)
	}
}

// issueGeneration is the run the issue is recorded on, which is the run a task delivered now
// belongs to. An issue no workflow records — an operator's own claim — has none, and its task
// carries the first run, which is what the daemon's own first start would deliver.
func issueGeneration(t *testing.T, h *harness, issue string) uint64 {
	t.Helper()
	var generation uint64
	err := h.store.Pool().QueryRow(context.Background(),
		"select generation from issues where key = $1", issue).Scan(&generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return 1
	}
	if err != nil {
		t.Fatalf("read the generation of %s: %v", issue, err)
	}
	return generation
}

// replaceRegistration registers the claim's session again, which issues a new secret and so revokes
// every grant the previous registration minted.
func (c *liveClaim) replaceRegistration(t *testing.T) {
	t.Helper()
	c.secret = c.h.registered(c.h.bootToken(c.token), c.session).Secret
}

func (c liveClaim) grant(t *testing.T) string {
	t.Helper()
	recorder := c.h.request(http.MethodPost, "/legion/v1/grants", GrantRequest{
		SessionID: c.session, Secret: c.secret, Tree: c.tree, Issue: c.issue,
	}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("mint grant = %d: %s", recorder.Code, recorder.Body)
	}
	var response GrantResponse
	decodeInto(t, recorder, &response)
	return response.GrantID
}

func assertProcessedEvent(t *testing.T, h *harness, eventID string) {
	t.Helper()
	var count int
	err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(context.Background(),
			"select count(*) from processed_events where source = 'api' and event_id = $1", eventID,
		).Scan(&count)
	})
	if err != nil {
		t.Fatalf("read processed event: %v", err)
	}
	if count != 1 {
		t.Fatalf("processed event %q count = %d, want 1", eventID, count)
	}
}

func TestArchitectAndPhaseRoutesApplyTheRequiredFacts(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	statuses.documents = map[string]string{"d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093": "LEGION-208"}
	statuses.approvals = map[string]dispatch.Approval{"d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093": {State: "none", LatestVersion: 7}}
	seedTree(t, h, "LEGION-208", "LEGION-209")
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)

	gateGrant := architect.grant(t)
	gate := h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
		"grantId": gateGrant, "issue": "LEGION-208",
		"artifactId": "D2F1C6B4-8E07-4A53-9C1D-6B8F2E5A7093", "version": 7,
	}, nil)
	if gate.Code != http.StatusOK {
		t.Fatalf("gate register = %d: %s", gate.Code, gate.Body)
	}
	// The id names the step and the read as well as the version: Dispatch shows LEGION-208 at
	// sequence 7.
	assertProcessedEvent(t, h, "gate:LEGION-208:0:spec:d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093:7:7")

	retryGrant := architect.grant(t)
	retry := h.request(http.MethodPost, "/legion/v1/phase/retry", map[string]any{
		"grantId": retryGrant, "issue": "LEGION-209", "decision": "retry", "task": "b",
	}, nil)
	if retry.Code != http.StatusOK {
		t.Fatalf("phase retry = %d: %s", retry.Code, retry.Body)
	}

	signoffGrant := architect.grant(t)
	signoff := h.request(http.MethodPost, "/legion/v1/signoff", map[string]any{
		"grantId": signoffGrant, "issue": "LEGION-208", "task": "a",
	}, nil)
	if signoff.Code != http.StatusOK {
		t.Fatalf("signoff = %d: %s", signoff.Code, signoff.Body)
	}

	worker := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	backwardGrant := worker.grant(t)
	backward := h.request(http.MethodPost, "/legion/v1/phase/backward", map[string]any{
		"grantId": backwardGrant, "to": "implementing", "reason": "review requested changes",
	}, nil)
	if backward.Code != http.StatusOK {
		t.Fatalf("phase backward = %d: %s", backward.Code, backward.Body)
	}

	// One command's grant serves each of its requests, and each is its own fact.
	againGrant := worker.grant(t)
	for _, to := range []string{"implementing", "planning"} {
		if again := h.request(http.MethodPost, "/legion/v1/phase/backward", map[string]any{
			"grantId": againGrant, "to": to, "reason": "one command, two moves",
		}, nil); again.Code != http.StatusOK {
			t.Fatalf("phase backward to %s on a reused grant = %d: %s", to, again.Code, again.Body)
		}
	}

	got := facts.recorded()
	if len(got) != 6 {
		t.Fatalf("facts = %#v, want six", got)
	}
	if fact, ok := got[0].(intake.GateRegistered); !ok || fact.Issue != "LEGION-208" ||
		fact.ArtifactID != "d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093" || fact.Version != 7 {
		t.Fatalf("gate fact = %#v", got[0])
	}
	if fact, ok := got[1].(intake.RetryOrEscalate); !ok || fact.Issue != "LEGION-209" ||
		fact.Decision != intake.RetryDecision || fact.Task != "b" {
		t.Fatalf("retry fact = %#v", got[1])
	}
	if fact, ok := got[2].(intake.SignOff); !ok || fact.Issue != "LEGION-208" || fact.Task != "a" {
		t.Fatalf("signoff fact = %#v", got[2])
	}
	if fact, ok := got[3].(intake.BackwardMove); !ok || fact.Issue != "LEGION-208" ||
		fact.Requester != claim.RoleImplementer || fact.To != phase.Implementing {
		t.Fatalf("backward fact = %#v", got[3])
	}
	for i, to := range []phase.Phase{phase.Implementing, phase.Planning} {
		if fact, ok := got[4+i].(intake.BackwardMove); !ok || fact.To != to || fact.Reason != "one command, two moves" {
			t.Fatalf("backward fact %d on the reused grant = %#v, want the move to %s", 4+i, got[4+i], to)
		}
	}
}

func TestArchitectRoutesRefuseWrongRoleAndForeignTree(t *testing.T) {
	h, facts, _ := newArchitectHarness(t, nil, nil)
	seedTree(t, h, "LEGION-208", "LEGION-209")
	worker := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	refused(t, h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
		"grantId": worker.grant(t), "issue": "LEGION-208",
		"artifactId": "d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093", "version": 1,
	}, nil), http.StatusForbidden, "ARCHITECT_REQUIRED")

	foreign := newLiveClaim(t, h, "LEGION-999", claim.RoleArchitect)
	refused(t, h.request(http.MethodPost, "/legion/v1/signoff", map[string]any{
		"grantId": foreign.grant(t), "issue": "LEGION-209",
	}, nil), http.StatusForbidden, "ISSUE_OUTSIDE_TREE")

	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	refused(t, h.request(http.MethodPost, "/legion/v1/phase/backward", map[string]any{
		"grantId": architect.grant(t), "to": "planning", "reason": "architect names no issue",
	}, nil), http.StatusBadRequest, "MISSING_FIELD")
	refused(t, h.request(http.MethodPost, "/legion/v1/phase/backward", map[string]any{
		"grantId": worker.grant(t), "to": "planning", "reason": "a worker names another issue", "issue": "LEGION-209",
	}, nil), http.StatusBadRequest, "ISSUE_NOT_GRANTS")
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("refused calls applied facts %#v", got)
	}
}

// sign_off and retry_or_escalate are the owning architect's: its own issue or one under it. A
// sub-architect holds a grant for the whole tree and can name any issue of it, but the root is
// the root architect's and a sibling is another architect's (record.ArchitectAbove); both are
// refused, and nothing applies. The root's architect owns every issue of its tree, and a
// sub-architect its own.
func TestSignOffAndRetryAreTheOwningArchitects(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	seedTree(t, h, "LEGION-208", "LEGION-209", "LEGION-210")
	// sign_off reads each issue's Dispatch status before it writes retro there, and the record has
	// taken the event that showed it, so the status is no move the daemon has not taken.
	for _, key := range []string{"LEGION-209", "LEGION-210"} {
		statuses.issues[key] = dispatch.Issue{Key: key, Status: "needs_review", LastSeq: 3}
		recordSaw(t, h, key, "in_progress", "needs_review", 3)
	}
	root := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	subArchitect := newLiveClaimIn(t, h, "LEGION-208", "LEGION-209", claim.RoleArchitect)
	for n, route := range []struct {
		path, op string
		extra    map[string]any
	}{{"/legion/v1/signoff", "sign_off", nil}, {"/legion/v1/phase/retry", "retry_or_escalate", map[string]any{"decision": "retry"}}} {
		body := func(grant, issue string) map[string]any {
			request := map[string]any{"grantId": grant, "issue": issue}
			for key, value := range route.extra {
				request[key] = value
			}
			return request
		}
		for _, issue := range []string{"LEGION-208", "LEGION-210"} {
			refusal := h.request(http.MethodPost, route.path, body(subArchitect.grant(t), issue), nil)
			if want := route.op + " of " + issue; !strings.Contains(refusal.Body.String(), want) {
				t.Fatalf("%s refusal %s does not name %q", route.path, refusal.Body, want)
			}
			refused(t, refusal, http.StatusForbidden, "ISSUE_NOT_OWNED")
		}
		if got := len(facts.recorded()); got != 3*n {
			t.Fatalf("%s: refused calls applied facts %#v", route.path, facts.recorded()[3*n:])
		}
		for _, allowed := range []struct {
			grant liveClaim
			issue string
		}{{subArchitect, "LEGION-209"}, {root, "LEGION-208"}, {root, "LEGION-210"}} {
			if got := h.request(http.MethodPost, route.path, body(allowed.grant.grant(t), allowed.issue), nil); got.Code != http.StatusOK {
				t.Fatalf("%s by the architect of %s on %s = %d: %s", route.path, allowed.grant.issue, allowed.issue, got.Code, got.Body)
			}
		}
		if got := len(facts.recorded()); got != 3*(n+1) {
			t.Fatalf("%s: %d facts applied, want one per owning architect's call", route.path, got-3*n)
		}
	}
}

// The architect's send-back from accepting takes the backward route with the issue named: its
// grant serves the whole tree, so the request says which issue, and the fact carries that issue
// with the architect as its requester. Ownership is sign_off's: a sub-architect moves its own
// issue, not the root or a sibling. A phase worker's grant keeps its own issue whether or not the
// request names it.
func TestTheArchitectsBackwardMoveNamesItsIssue(t *testing.T) {
	h, facts, _ := newArchitectHarness(t, nil, nil)
	seedTree(t, h, "LEGION-208", "LEGION-209", "LEGION-210")
	root := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	subArchitect := newLiveClaimIn(t, h, "LEGION-208", "LEGION-209", claim.RoleArchitect)
	body := func(grant, issue string) map[string]any {
		return map[string]any{"grantId": grant, "to": "implementing", "reason": "the evidence does not cover the migration", "issue": issue}
	}
	for _, issue := range []string{"LEGION-208", "LEGION-210"} {
		refusal := h.request(http.MethodPost, "/legion/v1/phase/backward", body(subArchitect.grant(t), issue), nil)
		if want := "request_backward_move of " + issue; !strings.Contains(refusal.Body.String(), want) {
			t.Fatalf("refusal %s does not name %q", refusal.Body, want)
		}
		refused(t, refusal, http.StatusForbidden, "ISSUE_NOT_OWNED")
	}
	refused(t, h.request(http.MethodPost, "/legion/v1/phase/backward", body(root.grant(t), "not-a-key"), nil), http.StatusBadRequest, "INVALID_ISSUE")
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("refused calls applied facts %#v", got)
	}
	for _, allowed := range []struct {
		grant liveClaim
		issue string
	}{{subArchitect, "LEGION-209"}, {root, "LEGION-208"}, {root, "LEGION-210"}} {
		if got := h.request(http.MethodPost, "/legion/v1/phase/backward", body(allowed.grant.grant(t), allowed.issue), nil); got.Code != http.StatusOK {
			t.Fatalf("backward move by the architect of %s on %s = %d: %s", allowed.grant.issue, allowed.issue, got.Code, got.Body)
		}
	}
	worker := newLiveClaim(t, h, "LEGION-210", claim.RoleTester)
	if got := h.request(http.MethodPost, "/legion/v1/phase/backward", body(worker.grant(t), "LEGION-210"), nil); got.Code != http.StatusOK {
		t.Fatalf("backward move by the tester naming its own issue = %d: %s", got.Code, got.Body)
	}
	got := facts.recorded()
	if len(got) != 4 {
		t.Fatalf("facts = %#v, want four", got)
	}
	for i, want := range []struct {
		issue     string
		requester claim.Role
	}{{"LEGION-209", claim.RoleArchitect}, {"LEGION-208", claim.RoleArchitect}, {"LEGION-210", claim.RoleArchitect}, {"LEGION-210", claim.RoleTester}} {
		fact, ok := got[i].(intake.BackwardMove)
		if !ok || fact.Issue != want.issue || fact.Requester != want.requester || fact.To != phase.Implementing || fact.Reason != "the evidence does not cover the migration" {
			t.Fatalf("backward fact %d = %#v, want the %s's move of %s to implementing with its reason", i, got[i], want.requester, want.issue)
		}
	}
}

// A child whose parent chain leaves the tree before reaching an architect's issue - no parent, or a
// parent not recorded, as one human re-parent in Dispatch leaves it - is the tree root's, as the
// notice router decides (record.OwningArchitect): the root architect the reviewer's phase-finished
// notice reaches may accept it and retry it, and a sub-architect still may not.
func TestABrokenParentChainIsTheTreeRootArchitects(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	seedTree(t, h, "LEGION-208", "LEGION-209")
	// sign_off reads each issue's Dispatch status before it writes retro there.
	for _, key := range []string{"LEGION-211", "LEGION-212"} {
		statuses.issues[key] = dispatch.Issue{Key: key, Status: "needs_review", LastSeq: 3}
	}
	unrecorded := "LEGION-999"
	records := record.NewStore()
	if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		for _, child := range []record.Issue{
			{Key: "LEGION-211", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Project: testProject, Title: "no parent", Phase: phase.Accepting, Status: "needs_review"},
			{Key: "LEGION-212", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Project: testProject, Title: "unrecorded parent", Parent: &unrecorded, Phase: phase.Accepting, Status: "needs_review"},
		} {
			if err := records.PutIssue(context.Background(), tx, child); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	root := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	subArchitect := newLiveClaimIn(t, h, "LEGION-208", "LEGION-209", claim.RoleArchitect)
	for _, issue := range []string{"LEGION-211", "LEGION-212"} {
		for _, route := range []struct {
			path  string
			extra map[string]any
		}{{"/legion/v1/signoff", nil}, {"/legion/v1/phase/retry", map[string]any{"decision": "retry"}}} {
			request := func(grant string) map[string]any {
				body := map[string]any{"grantId": grant, "issue": issue}
				for key, value := range route.extra {
					body[key] = value
				}
				return body
			}
			before := len(facts.recorded())
			refused(t, h.request(http.MethodPost, route.path, request(subArchitect.grant(t)), nil), http.StatusForbidden, "ISSUE_NOT_OWNED")
			if got := h.request(http.MethodPost, route.path, request(root.grant(t)), nil); got.Code != http.StatusOK {
				t.Fatalf("%s on %s by the root architect = %d: %s", route.path, issue, got.Code, got.Body)
			}
			if got := len(facts.recorded()) - before; got != 1 {
				t.Fatalf("%s on %s applied %d facts, want the root architect's one", route.path, issue, got)
			}
		}
	}
}

// A refused fact is answered with its refusal, and the grant still authenticates a repeated call.
// sign_off writes retro in Dispatch before its fact, so a refusal of the fact writes back the
// status Dispatch showed before that write.
func TestArchitectureRouteRefusalsExposeTheFactResultAndGrantState(t *testing.T) {
	now := time.Date(2026, 9, 23, 12, 0, 0, 0, time.UTC)
	h, _, statuses := newArchitectHarness(t, credential.New(func() time.Time { return now }),
		&intake.Refusal{Status: http.StatusConflict, Code: "PHASE_HELD", Message: "phase is held"})
	statuses.issues["LEGION-208"] = dispatch.Issue{Key: "LEGION-208", Status: "needs_review", LastSeq: 7}
	seedTree(t, h, "LEGION-208")
	recordSaw(t, h, "LEGION-208", "needs_review", "needs_review", 7)
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	grant := architect.grant(t)
	now = now.Add(time.Minute)
	refused(t, h.request(http.MethodPost, "/legion/v1/signoff", map[string]any{
		"grantId": grant, "issue": "LEGION-208",
	}, nil), http.StatusForbidden, "GRANT_EXPIRED")
	if len(statuses.writes) != 0 {
		t.Fatalf("a sign-off refused before its fact wrote %+v to Dispatch, want nothing", statuses.writes)
	}

	now = now.Add(-time.Minute)
	grant = architect.grant(t)
	refused(t, h.request(http.MethodPost, "/legion/v1/signoff", map[string]any{
		"grantId": grant, "issue": "LEGION-208",
	}, nil), http.StatusConflict, "PHASE_HELD")
	if want := []statusWrite{{"LEGION-208", "retro", 7}, {"LEGION-208", "needs_review", 8}}; !reflect.DeepEqual(statuses.writes, want) {
		t.Fatalf("Dispatch writes of a sign-off whose fact was refused = %+v, want retro and then needs_review written back: %+v", statuses.writes, want)
	}
	// The grant still authenticates a repeated call, and the repeated fact is refused again rather
	// than answered as though it had applied.
	refused(t, h.request(http.MethodPost, "/legion/v1/signoff", map[string]any{
		"grantId": grant, "issue": "LEGION-208",
	}, nil), http.StatusConflict, "PHASE_HELD")
	architect.replaceRegistration(t)
	refused(t, h.request(http.MethodPost, "/legion/v1/signoff", map[string]any{
		"grantId": grant, "issue": "LEGION-208",
	}, nil), http.StatusForbidden, "GRANT_REVOKED")

	invalid := architect.grant(t)
	refused(t, h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
		"grantId": invalid, "issue": "LEGION-208", "artifactId": "not-a-uuid", "version": 1,
	}, nil), http.StatusBadRequest, "INVALID_ARTIFACT_ID")
}

// release_children exists for children the architect created and has not yet released, which the
// record does not hold: it records a child only once the child is todo under a live tree. So tree
// membership is read over Dispatch's issue graph, as the shipped daemon checks it over the mirrored
// graph (routes/issues.ts handleWaveRelease). A child already in the workflow is refused, since
// writing todo would move an in-progress child back.
func TestWaveReleaseReleasesUnreleasedChildrenOfTheTreeOverTheDispatchGraph(t *testing.T) {
	h, _, statuses := newArchitectHarness(t, nil, nil)
	seedTree(t, h, "LEGION-208")
	root, child := "LEGION-208", "LEGION-209"
	statuses.issues = map[string]dispatch.Issue{
		"LEGION-208": {Key: "LEGION-208", ResolvedRepo: "acme/widgets", Status: "in_progress", LastSeq: 7},
		"LEGION-209": {Key: "LEGION-209", ResolvedRepo: "acme/widgets", Status: "backlog", Parent: &root, LastSeq: 5},
		"LEGION-210": {Key: "LEGION-210", ResolvedRepo: "acme/widgets", Status: "triage", Parent: &child, LastSeq: 6},
		"LEGION-211": {Key: "LEGION-211", ResolvedRepo: "acme/widgets", Status: "in_progress", Parent: &root, LastSeq: 8},
		"LEGION-212": {Key: "LEGION-212", ResolvedRepo: "acme/widgets", Status: "backlog", LastSeq: 9},
	}
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	recorder := h.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{
		"grantId": architect.grant(t), "issues": []string{"LEGION-209", "LEGION-210"},
	}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("wave release = %d: %s", recorder.Code, recorder.Body)
	}
	var response WaveReleaseResponse
	decodeInto(t, recorder, &response)
	if len(response.Released) != 2 || response.Released[0] != "LEGION-209" || response.Released[1] != "LEGION-210" {
		t.Fatalf("released = %#v", response.Released)
	}
	if len(statuses.writes) != 2 || statuses.writes[0] != (statusWrite{issue: "LEGION-209", status: "todo", seq: 5}) || statuses.writes[1] != (statusWrite{issue: "LEGION-210", status: "todo", seq: 6}) {
		t.Fatalf("Dispatch writes = %#v", statuses.writes)
	}

	for _, tc := range []struct {
		issue  string
		status int
		code   string
	}{
		{issue: "LEGION-211", status: http.StatusConflict, code: "ISSUE_ALREADY_RELEASED"},
		{issue: "LEGION-212", status: http.StatusForbidden, code: "ISSUE_OUTSIDE_TREE"},
		{issue: "LEGION-213", status: http.StatusNotFound, code: "ISSUE_NOT_FOUND"},
	} {
		refused(t, h.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{
			"grantId": architect.grant(t), "issues": []string{"LEGION-209", tc.issue},
		}, nil), tc.status, tc.code)
	}
	foreign := newLiveClaim(t, h, "LEGION-999", claim.RoleArchitect)
	refused(t, h.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{
		"grantId": foreign.grant(t), "issues": []string{"LEGION-209"},
	}, nil), http.StatusForbidden, "ISSUE_OUTSIDE_TREE")
	if len(statuses.writes) != 2 {
		t.Fatalf("Dispatch writes after refusals = %#v, want only the released pair", statuses.writes)
	}
}

// release_children's walk of a child's Dispatch chain ends before the first ancestor of another
// project, as the daemon's own read of a queued root's chain does (daemon's chainOf): that
// ancestor's own project's daemon runs its tree, so an issue under it is at the top of a tree of
// its own, and the architect of a live tree of the issue's project above that ancestor does not
// reach it. A child that reaches the tree through its own project's issues alone is released, the
// control.
func TestWaveReleaseEndsTheChainBeforeAnAncestorOfAnotherProject(t *testing.T) {
	h, _, statuses := newArchitectHarness(t, nil, nil)
	root, foreign := "LEGION-1", "OTHR-6"
	seedTree(t, h, root)
	statuses.issues = map[string]dispatch.Issue{
		root:        {Key: root, Project: "LEGION", ResolvedRepo: "acme/widgets", Status: "in_progress", LastSeq: 7},
		foreign:     {Key: foreign, Project: "OTHR", ResolvedRepo: "acme/other", Status: "in_progress", Parent: &root, LastSeq: 4},
		"LEGION-12": {Key: "LEGION-12", Project: "LEGION", ResolvedRepo: "acme/widgets", Status: "backlog", Parent: &foreign, LastSeq: 5},
		"LEGION-13": {Key: "LEGION-13", Project: "LEGION", ResolvedRepo: "acme/widgets", Status: "backlog", Parent: &root, LastSeq: 6},
	}
	architect := newLiveClaim(t, h, root, claim.RoleArchitect)

	refused(t, h.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{
		"grantId": architect.grant(t), "issues": []string{"LEGION-12"},
	}, nil), http.StatusForbidden, "ISSUE_OUTSIDE_TREE")
	if len(statuses.writes) != 0 {
		t.Fatalf("Dispatch writes after the refusal = %#v, want none: LEGION-12's chain ends before %s, an issue of another project", statuses.writes, foreign)
	}

	if recorder := h.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{
		"grantId": architect.grant(t), "issues": []string{"LEGION-13"},
	}, nil); recorder.Code != http.StatusOK {
		t.Fatalf("the release of LEGION-13, a child of %s, = %d: %s", root, recorder.Code, recorder.Body)
	}
	if len(statuses.writes) != 1 || statuses.writes[0] != (statusWrite{issue: "LEGION-13", status: "todo", seq: 6}) {
		t.Fatalf("Dispatch writes = %#v, want LEGION-13 written todo alone", statuses.writes)
	}
}

// release_children's refusal of an issue whose walk ends before a parent of another project says
// why, and what runs the issue: the issue at the top of a tree of its own, which the daemon of its
// own project runs once that issue has the legion label and is todo. An issue under such an issue
// is told the issue at the top of the tree it is in. The issue of another project itself is refused
// before the walk (issueOfOwnProject), so its own project's daemon alone releases or runs it.
func TestReleaseOfAChildOfAnotherProjectNamesItsProject(t *testing.T) {
	h, _, statuses := newArchitectHarness(t, nil, nil)
	root, foreign, top := "LEGION-208", "OTHR-5", "LEGION-210"
	seedTree(t, h, root)
	statuses.issues = map[string]dispatch.Issue{
		root:         {Key: root, Project: "LEGION", ResolvedRepo: "acme/widgets", Status: "in_progress"},
		foreign:      {Key: foreign, Project: "OTHR", ResolvedRepo: "acme/other", Status: "in_progress", Parent: &root},
		top:          {Key: top, Project: "LEGION", ResolvedRepo: "acme/widgets", Status: "backlog", Parent: &foreign},
		"LEGION-211": {Key: "LEGION-211", Project: "LEGION", ResolvedRepo: "acme/widgets", Status: "backlog", Parent: &top},
	}
	architect := newLiveClaim(t, h, root, claim.RoleArchitect)

	for _, tc := range []struct{ issue, message string }{
		{issue: top, message: "LEGION-210 is outside the architect tree LEGION-208: its parent OTHR-5 is of another project, " +
			"so LEGION-210 is at the top of a tree of its own, which the daemon of its own project, LEGION, runs once LEGION-210 has the legion label and is todo"},
		{issue: "LEGION-211", message: "LEGION-211 is outside the architect tree LEGION-208: it is under LEGION-210, whose parent OTHR-5 is of another project, " +
			"so LEGION-210 is at the top of a tree of its own, which the daemon of its own project, LEGION, runs once LEGION-210 has the legion label and is todo"},
	} {
		refusedSaying(t, h.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{
			"grantId": architect.grant(t), "issues": []string{tc.issue},
		}, nil), http.StatusForbidden, "ISSUE_OUTSIDE_TREE", tc.message)
	}
	refused(t, h.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{
		"grantId": architect.grant(t), "issues": []string{foreign},
	}, nil), http.StatusForbidden, "ISSUE_OF_ANOTHER_PROJECT")
	if len(statuses.writes) != 0 {
		t.Fatalf("Dispatch writes after the refusals = %#v, want none", statuses.writes)
	}
}

// release_children writes one child at a time, so a Dispatch failure part way through leaves the
// earlier children released and answers 502. The architect's retry is the whole wave again, and a
// child already todo is exactly what this call produces: it is released, not refused, and is not
// written a second time. Before, the retry met ISSUE_ALREADY_RELEASED on its own earlier work and
// no retry could ever finish the wave.
func TestWaveReleaseRetryFinishesAWaveAPartialFailureLeftHalfReleased(t *testing.T) {
	h, _, statuses := newArchitectHarness(t, nil, nil)
	seedTree(t, h, "LEGION-208", "LEGION-209") // the first attempt's todo event recorded LEGION-209
	root := "LEGION-208"
	statuses.issues = map[string]dispatch.Issue{
		"LEGION-208": {Key: "LEGION-208", ResolvedRepo: "acme/widgets", Status: "in_progress", LastSeq: 7},
		"LEGION-209": {Key: "LEGION-209", ResolvedRepo: "acme/widgets", Status: "todo", Parent: &root, LastSeq: 6},    // the first attempt released it
		"LEGION-210": {Key: "LEGION-210", ResolvedRepo: "acme/widgets", Status: "backlog", Parent: &root, LastSeq: 5}, // its write is the one that failed
	}
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)

	recorder := h.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{
		"grantId": architect.grant(t), "issues": []string{"LEGION-209", "LEGION-210"},
	}, nil)

	if recorder.Code != http.StatusOK {
		t.Fatalf("wave release retry = %d: %s", recorder.Code, recorder.Body)
	}
	var response WaveReleaseResponse
	decodeInto(t, recorder, &response)
	if len(response.Released) != 2 {
		t.Fatalf("released = %#v, want the whole wave", response.Released)
	}
	if len(statuses.writes) != 1 || statuses.writes[0] != (statusWrite{issue: "LEGION-210", status: "todo", seq: 5}) {
		t.Fatalf("Dispatch writes = %#v, want only the child the failed attempt had not released", statuses.writes)
	}
}

// A wave that names a child twice releases it once: one Dispatch write, and the answer names it
// once, at its first place. Before, the child was written todo twice, each write a todo event of its
// own, and the answer named it twice.
func TestWaveReleaseOfAChildNamedTwiceWritesItOnce(t *testing.T) {
	h, _, statuses := newArchitectHarness(t, nil, nil)
	seedTree(t, h, "LEGION-208")
	root := "LEGION-208"
	statuses.issues = map[string]dispatch.Issue{
		"LEGION-208": {Key: "LEGION-208", ResolvedRepo: "acme/widgets", Status: "in_progress", LastSeq: 7},
		"LEGION-209": {Key: "LEGION-209", ResolvedRepo: "acme/widgets", Status: "backlog", Parent: &root, LastSeq: 5},
		"LEGION-210": {Key: "LEGION-210", ResolvedRepo: "acme/widgets", Status: "backlog", Parent: &root, LastSeq: 6},
	}
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)

	recorder := h.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{
		"grantId": architect.grant(t), "issues": []string{"LEGION-209", "LEGION-210", "LEGION-209"},
	}, nil)

	if recorder.Code != http.StatusOK {
		t.Fatalf("wave release = %d: %s", recorder.Code, recorder.Body)
	}
	var response WaveReleaseResponse
	decodeInto(t, recorder, &response)
	if want := []string{"LEGION-209", "LEGION-210"}; !reflect.DeepEqual(response.Released, want) {
		t.Errorf("released = %#v, want %#v", response.Released, want)
	}
	if want := []statusWrite{{issue: "LEGION-209", status: "todo", seq: 5}, {issue: "LEGION-210", status: "todo", seq: 6}}; !reflect.DeepEqual(statuses.writes, want) {
		t.Errorf("Dispatch writes = %#v, want each child written once: %#v", statuses.writes, want)
	}
}

// An architect runs a child that is out of the workflow again by the same Dispatch status a person
// would move it by: todo. The route applies its own write in the request, as the write's event, at
// the sequence Dispatch answered it with and with the daemon's own actor, so it takes the person's
// move's path through the workflow, which starts the child's next run under the live tree
// (reenterChild), without waiting for the event. The tree root is never a child, a running child
// is refused until its owning architect writes backlog on it, an issue of another tree is outside
// the architect's, a lingering tree runs nothing more, and a refused write applies nothing.
func TestRerunMovesAChildOfTheTreeByItsDispatchStatus(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	seedTree(t, h, "LEGION-208", "LEGION-209", "LEGION-210")
	setIssue(t, h, "LEGION-210", func(issue *record.Issue) {
		issue.Phase, issue.Status, issue.DispatchStatus = phase.Done, "done", "done"
	})
	// Dispatch shows the done child at its own sequence, which the rerun reads and writes it at.
	statuses.issues["LEGION-210"] = dispatch.Issue{Key: "LEGION-210", Status: "done", LastSeq: 4}
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	rerun := func(issue string) *httptest.ResponseRecorder {
		return h.request(http.MethodPost, "/legion/v1/children/rerun", map[string]any{"grantId": architect.grant(t), "issue": issue}, nil)
	}

	if recorder := rerun("LEGION-210"); recorder.Code != http.StatusOK || strings.TrimSpace(recorder.Body.String()) != "{}" {
		t.Fatalf("rerun = %d %s, want 200 {}", recorder.Code, recorder.Body)
	}
	want := statusWrite{issue: "LEGION-210", status: "todo", seq: 4}
	if len(statuses.writes) != 1 || statuses.writes[0] != want {
		t.Fatalf("Dispatch writes = %#v, want %#v", statuses.writes, want)
	}

	for _, tc := range []struct {
		issue  string
		status int
		code   string
	}{
		{issue: "LEGION-208", status: http.StatusForbidden, code: "CHILD_REQUIRED"},
		{issue: "LEGION-209", status: http.StatusConflict, code: "CHILD_RUNNING"},
		{issue: "LEGION-777", status: http.StatusNotFound, code: "ISSUE_NOT_FOUND"},
		{issue: "not a key", status: http.StatusBadRequest, code: "INVALID_ISSUE"},
	} {
		t.Run(tc.issue, func(t *testing.T) {
			recorder := rerun(tc.issue)
			if tc.status != http.StatusBadRequest && tc.status != http.StatusNotFound && !strings.Contains(recorder.Body.String(), tc.issue) {
				t.Fatalf("refusal %s does not name %s", recorder.Body, tc.issue)
			}
			refused(t, recorder, tc.status, tc.code)
		})
	}
	foreign := newLiveClaim(t, h, "LEGION-999", claim.RoleArchitect)
	refused(t, h.request(http.MethodPost, "/legion/v1/children/rerun", map[string]any{
		"grantId": foreign.grant(t), "issue": "LEGION-210",
	}, nil), http.StatusForbidden, "ISSUE_OUTSIDE_TREE")
	worker := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	refused(t, h.request(http.MethodPost, "/legion/v1/children/rerun", map[string]any{
		"grantId": worker.grant(t), "issue": "LEGION-210",
	}, nil), http.StatusForbidden, "ARCHITECT_REQUIRED")

	until := time.Date(2026, 9, 25, 12, 0, 0, 0, time.UTC)
	setIssue(t, h, "LEGION-208", func(issue *record.Issue) { issue.Phase, issue.LingerUntil = phase.Done, &until })
	refused(t, rerun("LEGION-210"), http.StatusConflict, "TREE_LINGERING")
	setIssue(t, h, "LEGION-208", func(issue *record.Issue) { issue.Phase, issue.LingerUntil = phase.Implementing, nil })

	// The harness's handler only records the fact, so the record still holds the child done after
	// the rerun's todo. A person moves it back to done in Dispatch, so each rerun below reads the
	// status the record holds and reaches the write that Dispatch fails.
	statuses.moved("LEGION-210", "done")
	statuses.err = &dispatch.Error{Status: http.StatusServiceUnavailable, Code: "UNAVAILABLE", Message: "Dispatch is down"}
	refused(t, rerun("LEGION-210"), http.StatusBadGateway, "UNAVAILABLE")
	statuses.err = errors.New("connection refused")
	refused(t, rerun("LEGION-210"), http.StatusBadGateway, "DISPATCH_FAILED")

	if len(statuses.writes) != 1 {
		t.Fatalf("Dispatch writes after refusals = %#v, want only the rerun", statuses.writes)
	}
	wantFacts := []intake.Fact{intake.DispatchIssue{Key: want.issue, Seq: 5, Type: "issue.updated", Status: want.status, DaemonActor: true,
		Requester: claim.RoleArchitect, StatusMove: true, ClaimKnown: true}}
	if got := facts.recorded(); !reflect.DeepEqual(got, wantFacts) {
		t.Fatalf("facts = %#v, want the route's own write, as its event, and nothing for a refused write: %#v", got, wantFacts)
	}
}

// setIssue rewrites one recorded issue in place.
func setIssue(t *testing.T, h *harness, key string, change func(*record.Issue)) {
	t.Helper()
	err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		records := record.NewStore()
		issue, err := records.Issue(context.Background(), tx, key)
		if err != nil {
			return err
		}
		change(issue)
		return records.PutIssue(context.Background(), tx, *issue)
	})
	if err != nil {
		t.Fatalf("set issue %s: %v", key, err)
	}
}

// readmitRoot is the re-admission of root's tree: the root's next generation, and the tree's run
// raised with it, as the re-admission's clear of the whole tree raises it
// (record.Postgres.ClearTreeGeneration). PutIssue alone writes a root's next change, which leaves
// the tree's run.
func readmitRoot(t *testing.T, h *harness, root string) {
	t.Helper()
	setIssue(t, h, root, func(issue *record.Issue) { issue.Generation++ })
	if _, err := h.store.Pool().Exec(context.Background(), `update issues set tree_generation = generation where key = $1 and tree = key`, root); err != nil {
		t.Fatalf("raise the tree's run of %s: %v", root, err)
	}
}

// The design gate is the only human checkpoint before the tree's first step, so it opens only on the tree
// root's own document. A document another issue carries is refused naming both, as the shipped
// daemon refuses it (routes/issues.ts seedGateFromDispatch), and so is a gate on a child, whose
// gate would advance the whole tree; neither reaches the workflow.
func TestGateRegistrationRefusesAnotherIssuesDocumentAndAChildIssue(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	seedTree(t, h, "LEGION-208", "LEGION-209")
	statuses.documents = map[string]string{
		"0b7e6a2c-4f1d-4c8e-9a35-2d6f1e8b7c40": "LEGION-777",
		"5c3d9e1f-7a2b-4e6c-8d40-1f9b3a7e2c65": "LEGION-209",
	}
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)

	foreign := h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
		"grantId": architect.grant(t), "issue": "LEGION-208", "artifactId": "0b7e6a2c-4f1d-4c8e-9a35-2d6f1e8b7c40", "version": 1,
	}, nil)
	if body := foreign.Body.String(); !strings.Contains(body, "0b7e6a2c-4f1d-4c8e-9a35-2d6f1e8b7c40") || !strings.Contains(body, "LEGION-208") {
		t.Fatalf("refusal %s does not name the document and the issue", body)
	}
	refused(t, foreign, http.StatusNotFound, "ARTIFACT_NOT_ON_ISSUE")
	refused(t, h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
		"grantId": architect.grant(t), "issue": "LEGION-208", "artifactId": "9e8d7c6b-5a4f-4e3d-8c2b-1a0f9e8d7c6b", "version": 1,
	}, nil), http.StatusNotFound, "ARTIFACT_NOT_ON_ISSUE")
	refused(t, h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
		"grantId": architect.grant(t), "issue": "LEGION-209", "artifactId": "5c3d9e1f-7a2b-4e6c-8d40-1f9b3a7e2c65", "version": 1,
	}, nil), http.StatusForbidden, "GATE_ROOT_ONLY")
	// The root's gate is its own architect's to register: a sub-architect of the tree holding the
	// root document's id is refused too.
	statuses.documents["7d1e4f2a-3b5c-4d6e-8f70-9a1b2c3d4e5f"] = "LEGION-208"
	subArchitect := newLiveClaimIn(t, h, "LEGION-208", "LEGION-209", claim.RoleArchitect)
	refusal := h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
		"grantId": subArchitect.grant(t), "issue": "LEGION-208", "artifactId": "7d1e4f2a-3b5c-4d6e-8f70-9a1b2c3d4e5f", "version": 1,
	}, nil)
	if body := refusal.Body.String(); !strings.Contains(body, "its root architect registers it") {
		t.Fatalf("sub-architect refusal %s does not say the root architect registers the gate", body)
	}
	refused(t, refusal, http.StatusForbidden, "GATE_ROOT_ONLY")
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("facts = %#v, want no gate registered", got)
	}
}

// A re-admitted root is a new generation whose architect registers its spec again, often at the
// version generation 1 registered. That registration is its own fact and reaches the workflow;
// a duplicate of generation 1's would be answered as accepted while it changed nothing, leaving
// the tree admitted with no gate.
func TestGateRegistrationIsItsOwnFactInEachGeneration(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	statuses.documents = map[string]string{"d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093": "LEGION-208"}
	seedTree(t, h, "LEGION-208")
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	register := func() {
		t.Helper()
		if recorder := h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
			"grantId": architect.grant(t), "issue": "LEGION-208", "artifactId": "d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093", "version": 1,
		}, nil); recorder.Code != http.StatusOK {
			t.Fatalf("gate register = %d: %s", recorder.Code, recorder.Body)
		}
	}
	register()
	readmitRoot(t, h, "LEGION-208")
	register()
	if got := facts.recorded(); len(got) != 2 {
		t.Fatalf("gate facts = %#v, want one registration per generation", got)
	}
}

// A person who approved the spec from the document header before its architect registered it:
// register_gate's own read of the document sees the approval, and carries it into the fact, so the
// workflow opens the gate at registration.
func TestGateRegistrationCarriesAnApprovalDispatchAlreadyShows(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	statuses.documents = map[string]string{
		"d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093": "LEGION-208",
		"4a6b8c0d-2e4f-4a6b-8c0d-2e4f6a8b0c1d": "LEGION-208",
	}
	statuses.approved = map[string]int{"d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093": 3}
	statuses.approvals = map[string]dispatch.Approval{"4a6b8c0d-2e4f-4a6b-8c0d-2e4f6a8b0c1d": {State: "none", LatestVersion: 3}}
	seedTree(t, h, "LEGION-208")
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	for _, artifact := range []string{"d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093", "4a6b8c0d-2e4f-4a6b-8c0d-2e4f6a8b0c1d"} {
		if recorder := h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
			"grantId": architect.grant(t), "issue": "LEGION-208", "artifactId": artifact, "version": 3,
		}, nil); recorder.Code != http.StatusOK {
			t.Fatalf("gate register %s = %d: %s", artifact, recorder.Code, recorder.Body)
		}
	}
	want := []intake.Fact{
		intake.GateRegistered{Issue: "LEGION-208", Step: record.DesignStepSpec, ArtifactID: "d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093", Version: 3, ApprovedVersion: 3,
			ReviewedBy: dispatch.Actor{Kind: "user", ID: "alice"}, DispatchVersion: 3, Since: record.EventMark{Seq: 7}, By: rootArchitect208},
		intake.GateRegistered{Issue: "LEGION-208", Step: record.DesignStepSpec, ArtifactID: "4a6b8c0d-2e4f-4a6b-8c0d-2e4f6a8b0c1d", Version: 3, DispatchVersion: 3, Since: record.EventMark{Seq: 7}, By: rootArchitect208},
	}
	if got := facts.recorded(); !reflect.DeepEqual(got, want) {
		t.Fatalf("gate facts = %#v, want the approved document to carry its approval and the other none", got)
	}
}

// register_gate carries a changes request Dispatch shows on the document's latest version, with its
// reason, who asked it and the review's place in the issue's event log, so a request given between
// the architect's approval request and its registration closes the gate with the architect told. An
// open request carries no review, and a changes request a newer version superseded carries nothing.
// Each registration reads the issue's event sequence before the approval, and the read begins at
// that sequence alone: the latest review's time is that review's, never the read's.
func TestGateRegistrationCarriesAChangesRequestDispatchAlreadyShows(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	const changed, open, superseded = "d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093", "4a6b8c0d-2e4f-4a6b-8c0d-2e4f6a8b0c1d", "7c1e3a5b-9d2f-4b6a-8e0c-1d3f5a7b9c2e"
	statuses.documents = map[string]string{changed: "LEGION-208", open: "LEGION-208", superseded: "LEGION-208"}
	reason := "name the rollback path"
	reviewed := time.Date(2026, 10, 23, 17, 0, 0, 123456000, time.UTC)
	statuses.approvals = map[string]dispatch.Approval{
		changed:    {State: "changes_requested", LatestVersion: 4, Version: new(4), Reason: &reason, At: reviewed, Seq: 6, By: dispatch.Actor{Kind: "user", ID: "bob"}},
		open:       {State: "awaiting", LatestVersion: 4, Version: new(3), At: reviewed},
		superseded: {State: "changes_requested", LatestVersion: 5, Version: new(4), Reason: &reason, At: reviewed, Seq: 5, By: dispatch.Actor{Kind: "user", ID: "bob"}},
	}
	seedTree(t, h, "LEGION-208")
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	for _, artifact := range []string{changed, open, superseded} {
		if recorder := h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
			"grantId": architect.grant(t), "issue": "LEGION-208", "artifactId": artifact, "version": 4,
		}, nil); recorder.Code != http.StatusOK {
			t.Fatalf("gate register %s = %d: %s", artifact, recorder.Code, recorder.Body)
		}
	}
	since := record.EventMark{Seq: 7}
	want := []intake.Fact{
		intake.GateRegistered{Issue: "LEGION-208", Step: record.DesignStepSpec, ArtifactID: changed, Version: 4, ChangesRequestedVersion: 4, ChangesReason: reason,
			ChangesRequestedMark: record.EventMark{Seq: 6, At: reviewed}, ReviewedBy: dispatch.Actor{Kind: "user", ID: "bob"}, DispatchVersion: 4, Since: since, By: rootArchitect208},
		intake.GateRegistered{Issue: "LEGION-208", Step: record.DesignStepSpec, ArtifactID: open, Version: 4, DispatchVersion: 4, Since: since, By: rootArchitect208},
		intake.GateRegistered{Issue: "LEGION-208", Step: record.DesignStepSpec, ArtifactID: superseded, Version: 4, DispatchVersion: 5, Since: since, By: rootArchitect208},
	}
	if got := facts.recorded(); !reflect.DeepEqual(got, want) {
		t.Fatalf("gate facts = %#v, want %#v", got, want)
	}
	wantReads := []string{"issue:LEGION-208", "approval:" + changed, "issue:LEGION-208", "approval:" + open, "issue:LEGION-208", "approval:" + superseded}
	if !reflect.DeepEqual(statuses.reads, wantReads) {
		t.Fatalf("Dispatch reads = %q, want the issue's sequence read before each approval: %q", statuses.reads, wantReads)
	}
}

// A read that shows an approval request open names it on the registration, with whose turn it
// waits on, so the registration mirrors it as the read found it; a request waiting on the person
// is not the agent's.
func TestGateRegistrationCarriesTheOpenRequestAndItsTurn(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	const withPerson, withAgent = "d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093", "4a6b8c0d-2e4f-4a6b-8c0d-2e4f6a8b0c1d"
	statuses.documents = map[string]string{withPerson: "LEGION-208", withAgent: "LEGION-208"}
	statuses.approvals = map[string]dispatch.Approval{
		withPerson: {State: "awaiting", LatestVersion: 4, AskID: "ask-person", WaitingOn: "human"},
		withAgent:  {State: "awaiting", LatestVersion: 4, AskID: "ask-agent", WaitingOn: "agent"},
	}
	seedTree(t, h, "LEGION-208")
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	for _, artifact := range []string{withPerson, withAgent} {
		if recorder := h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
			"grantId": architect.grant(t), "issue": "LEGION-208", "artifactId": artifact, "version": 4,
		}, nil); recorder.Code != http.StatusOK {
			t.Fatalf("gate register %s = %d: %s", artifact, recorder.Code, recorder.Body)
		}
	}
	since := record.EventMark{Seq: 7}
	want := []intake.Fact{
		intake.GateRegistered{Issue: "LEGION-208", Step: record.DesignStepSpec, ArtifactID: withPerson, Version: 4, DispatchVersion: 4, Since: since, RequestAsk: "ask-person", By: rootArchitect208},
		intake.GateRegistered{Issue: "LEGION-208", Step: record.DesignStepSpec, ArtifactID: withAgent, Version: 4, DispatchVersion: 4, Since: since, RequestAsk: "ask-agent", RequestWaitsOnAgent: true, By: rootArchitect208},
	}
	if got := facts.recorded(); !reflect.DeepEqual(got, want) {
		t.Fatalf("gate facts = %#v, want %#v", got, want)
	}
}

// register_gate refuses a version Dispatch does not show for the document: the caller names the
// version, and a gate recorded past the document's own latest version is one no person's review
// can open.
func TestGateRegistrationRefusesAVersionDispatchDoesNotShow(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	const artifact = "d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093"
	statuses.documents = map[string]string{artifact: "LEGION-208"}
	statuses.approvals = map[string]dispatch.Approval{artifact: {State: "awaiting", LatestVersion: 4}}
	seedTree(t, h, "LEGION-208")
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	refused(t, h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
		"grantId": architect.grant(t), "issue": "LEGION-208", "artifactId": artifact, "version": 5,
	}, nil), http.StatusConflict, "VERSION_NOT_IN_DISPATCH")
	if got := facts.recorded(); len(got) != 0 {
		t.Fatalf("gate facts = %#v, want none for a refused registration", got)
	}
}

// Two registrations of one version are two facts when their reads of Dispatch differ: the second
// carries a review the first could not see, and the fact's id names the read it began at, so the
// handlers see it. A retry of one read stays one fact.
func TestASecondRegistrationAtOneVersionCarriesWhatItsOwnReadFound(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	const artifact = "d2f1c6b4-8e07-4a53-9c1d-6b8f2e5a7093"
	statuses.documents = map[string]string{artifact: "LEGION-208"}
	statuses.approvals = map[string]dispatch.Approval{artifact: {State: "awaiting", LatestVersion: 4}}
	seedTree(t, h, "LEGION-208")
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	register := func() {
		t.Helper()
		response := h.request(http.MethodPost, "/legion/v1/gates/register", map[string]any{
			"grantId": architect.grant(t), "issue": "LEGION-208", "artifactId": artifact, "version": 4,
		}, nil)
		if response.Code != http.StatusOK {
			t.Fatalf("register gate = %d: %s", response.Code, response.Body)
		}
	}

	register()
	register()
	if got := facts.recorded(); len(got) != 1 {
		t.Fatalf("facts after two registrations of one read = %#v, want the retry deduplicated", got)
	}

	// The person requests changes, which moves the issue's sequence, and the architect registers
	// the same version again.
	statuses.issues["LEGION-208"] = dispatch.Issue{Key: "LEGION-208", LastSeq: 11}
	statuses.approvals[artifact] = dispatch.Approval{State: "changes_requested", LatestVersion: 4, Version: new(4), Reason: new("name the rollback path"), Seq: 11}
	register()
	got := facts.recorded()
	if len(got) != 2 {
		t.Fatalf("facts after a registration carrying a new review = %#v, want two", got)
	}
	registered, ok := got[1].(intake.GateRegistered)
	if !ok || registered.ChangesRequestedVersion != 4 || registered.ChangesRequestedMark.Seq != 11 || registered.Since.Seq != 11 {
		t.Fatalf("second registration fact = %#v, want the changes request at sequence 11 and a read beginning there", got[1])
	}
}

// rootArchitect208 is the claim of LEGION-208's architect, which names each request its routes
// record of that root (the harness's tree records the root at generation 0).
const rootArchitect208 = claim.Token("legion-legion-legion-208-architect")

// A root architect ends its own tree before its first phase starts: a human decided no change at
// the design gate, or the issue is moot. The route takes the reason; nothing else ends an admitted
// root from the architect's side, since sign_off needs the production check and a backward move
// needs a phase worker. It writes done in Dispatch before it applies the close.
func TestAnArchitectClosesItsAdmittedRoot(t *testing.T) {
	h, facts, statuses := newArchitectHarness(t, nil, nil)
	seedTree(t, h, "LEGION-208", "LEGION-209")
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	closed := h.request(http.MethodPost, "/legion/v1/roots/close", map[string]any{
		"grantId": architect.grant(t), "issue": "LEGION-208", "reason": "The human decided no change is needed.",
	}, nil)
	if closed.Code != http.StatusOK {
		t.Fatalf("close = %d: %s", closed.Code, closed.Body)
	}
	if got := facts.recorded(); len(got) != 1 || got[0] != (intake.CloseRoot{Issue: "LEGION-208", Reason: "The human decided no change is needed.", By: architect.token}) {
		t.Fatalf("close facts = %#v, want the close", got)
	}
	if want := []string{"LEGION-208=done"}; !slices.Equal(statuses.acceptances, want) {
		t.Fatalf("acceptance writes = %q, want %q", statuses.acceptances, want)
	}

	// A child is not the root, a sub-architect of the tree is not the root's architect, and a
	// phase worker is not the architect.
	refused(t, h.request(http.MethodPost, "/legion/v1/roots/close", map[string]any{
		"grantId": architect.grant(t), "issue": "LEGION-209", "reason": "moot",
	}, nil), http.StatusForbidden, "ROOT_REQUIRED")
	subArchitect := newLiveClaimIn(t, h, "LEGION-208", "LEGION-209", claim.RoleArchitect)
	refused(t, h.request(http.MethodPost, "/legion/v1/roots/close", map[string]any{
		"grantId": subArchitect.grant(t), "issue": "LEGION-208", "reason": "a sub-architect closing the root",
	}, nil), http.StatusForbidden, "ROOT_REQUIRED")
	worker := newLiveClaim(t, h, "LEGION-208", claim.RoleImplementer)
	refused(t, h.request(http.MethodPost, "/legion/v1/roots/close", map[string]any{
		"grantId": worker.grant(t), "issue": "LEGION-208", "reason": "moot",
	}, nil), http.StatusForbidden, "ARCHITECT_REQUIRED")

	// The close's row posts the reason as a message once the route has written done, so a reason
	// whose one block passes Dispatch's bound is refused here, naming the bound and how far over it
	// is. Nothing is written or recorded: Dispatch takes no write, no fact reached the intake, and
	// no outbox row carries the close.
	overBlock := strings.Repeat("x", dispatchbody.BlockUnits)
	// The first close's set-back stands, since this harness's fact handler records the fact and
	// drops nothing; the refused close adds no row to it.
	before := outboxRowsOf(t, h, "LEGION-208")
	refusal := refused(t, h.request(http.MethodPost, "/legion/v1/roots/close", map[string]any{
		"grantId": architect.grant(t), "issue": "LEGION-208", "reason": overBlock,
	}, nil), http.StatusBadRequest, "CLOSE_REASON_TOO_LONG")
	if want := "block 1 (text) is 48 characters over the 32000-character block limit"; !strings.Contains(refusal, want) {
		t.Fatalf("refusal = %q, want it naming %q", refusal, want)
	}
	if got := facts.recorded(); len(got) != 1 || len(statuses.acceptances) != 1 {
		t.Fatalf("the refused close applied %#v and wrote %q, want nothing beyond the first close", got[1:], statuses.acceptances[1:])
	}
	if rows := outboxRowsOf(t, h, "LEGION-208"); rows != before {
		t.Fatalf("outbox rows after the refused close = %d, want the %d before it", rows, before)
	}

	// The bound is on a block, not on the reason: one written as blocks Dispatch takes is applied
	// whole, however long it is. The record takes the first close's done, as its fact makes the
	// daemon's take it, so the done Dispatch shows is no move the daemon has not taken.
	recordSaw(t, h, "LEGION-208", "done", "done", 8)
	long := strings.TrimSuffix(strings.Repeat(strings.Repeat("y", 6665)+"\n\n", 6), "\n\n")
	closedLong := h.request(http.MethodPost, "/legion/v1/roots/close", map[string]any{
		"grantId": architect.grant(t), "issue": "LEGION-208", "reason": long,
	}, nil)
	if closedLong.Code != http.StatusOK {
		t.Fatalf("close with a reason of six blocks = %d: %s", closedLong.Code, closedLong.Body)
	}
	if got := facts.recorded(); len(got) != 2 || got[1] != (intake.CloseRoot{Issue: "LEGION-208", Reason: long, By: architect.token}) {
		t.Fatalf("close facts = %#v, want the 40,000-character reason applied whole", got)
	}
}

// theDecisionBlock is an ask block as a writer writes one into a text the daemon posts: a
// question and its options inside an `ask` directive, which the reader draws a decision card for
// and nobody can answer where it stands.
const theDecisionBlock = ":::ask{urgency=\"med\"}\n" +
	"Which transport should we expose?\n\n- REST: the platform's own\n- gRPC: streaming\n:::"

// The outbox posts a close reason as the row's message with the row's own marker after it
// (record.MessagePost.Posted), so the route measures the bounds over that post and not over the
// reason alone, and it answers the code the reason earns. Two reasons Dispatch takes on their own
// make a post it refuses: one of exactly as many lines as Dispatch holds a body to blocks, where
// the marker is one block more, and one ending inside an open code fence, where the marker is
// code inside the last block and carries it over the unit bound; each is CLOSE_REASON_TOO_LONG,
// naming the bound. A reason holding an ask block is CLOSE_REASON_DECISION_BLOCK however
// short it is, since a question in a message is one nobody can answer; that refusal names the
// block and where the question belongs, and asks neither for a shorter reason nor for less of
// what the reason quotes (INFRA-1201). Its post is refused too, and for the same block: the
// marker the outbox appends is an HTML comment, which the document parser refuses, and the
// server reads a refused body for the card its reader would draw all the same
// (pmdoc.FindDecisionCard). Each refusal records nothing: no fact and no outbox row, so the
// architect's corrected close is applied.
func TestAnArchitectsCloseIsRefusedForWhatItsPostHolds(t *testing.T) {
	h, facts, _ := newArchitectHarness(t, nil, nil)
	seedTree(t, h, "LEGION-208", "LEGION-209")
	architect := newLiveClaim(t, h, "LEGION-208", claim.RoleArchitect)
	for _, tc := range []struct {
		name, reason, code    string
		takenAlone, postTaken bool
		want, absent          []string
	}{
		{name: "a reason of as many lines with text in them as Dispatch holds a body to blocks",
			reason: strings.TrimSuffix(strings.Repeat("y\n\n", dispatchbody.ItemBlocks), "\n\n"), code: "CLOSE_REASON_TOO_LONG", takenAlone: true,
			want: []string{fmt.Sprintf("body is 1 blocks over the %d-block limit", dispatchbody.ItemBlocks)}},
		{name: "a reason that ends inside an open code fence",
			reason: "see log\n\n```\n" + strings.Repeat("y", 31980), code: "CLOSE_REASON_TOO_LONG", takenAlone: true,
			want: []string{fmt.Sprintf("block 2 (code_block) is 28 characters over the %d-character block limit", dispatchbody.BlockUnits)}},
		// The two sentences after the daemon's own are Dispatch's reader's (dispatchbody.Check),
		// which spells the block its own way; the daemon passes them on as they are.
		{name: "a reason holding an ask block",
			reason: "The transport is still open.\n\n" + theDecisionBlock + "\n", code: "CLOSE_REASON_DECISION_BLOCK",
			want: []string{"the reason holds an ask block", "body block 2 (ask) holds an ask block, which nobody can answer where it stands",
				"ask the question in the issue's own document, as an ask block there, or open an ask with `dispatch ask`"},
			absent: []string{"shorten", "quot"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fact := intake.CloseRoot{Issue: "LEGION-208", Reason: tc.reason}
			if onItsOwn := dispatchbody.Check(fact.Message()); (onItsOwn == nil) != tc.takenAlone {
				t.Fatalf("the reason on its own = %v, want Dispatch taking it alone %t", onItsOwn, tc.takenAlone)
			}
			if post := dispatchbody.Check(record.LongestPost(fact.Message())); (post == nil) != tc.postTaken {
				t.Fatalf("the post of the reason = %v, want Dispatch taking the post %t", post, tc.postTaken)
			}
			refusal := refused(t, h.request(http.MethodPost, "/legion/v1/roots/close", map[string]any{
				"grantId": architect.grant(t), "issue": "LEGION-208", "reason": tc.reason,
			}, nil), http.StatusBadRequest, tc.code)
			for _, want := range tc.want {
				if !strings.Contains(refusal, want) {
					t.Fatalf("refusal = %q, want it naming %q", refusal, want)
				}
			}
			for _, absent := range tc.absent {
				if strings.Contains(refusal, absent) {
					t.Fatalf("refusal = %q, want no word of %q: the reason is refused for what it holds, not for its length", refusal, absent)
				}
			}
			if got := facts.recorded(); len(got) != 0 {
				t.Fatalf("the refused close applied %#v, want nothing recorded", got)
			}
			if rows := outboxRowsOf(t, h, "LEGION-208"); rows != 0 {
				t.Fatalf("outbox rows after the refused close = %d, want none", rows)
			}
		})
	}
}

// outboxRowsOf is how many rows the outbox holds for issue.
func outboxRowsOf(t *testing.T, h *harness, issue string) int {
	t.Helper()
	var rows int
	if err := h.store.Pool().QueryRow(context.Background(), "select count(*) from outbox where issue = $1", issue).Scan(&rows); err != nil {
		t.Fatalf("count the outbox rows of %s: %v", issue, err)
	}
	return rows
}

// ownerActTaskSeed describes one task seeded in TestOwnerActsNameTheirTask.
type ownerActTaskSeed struct {
	id    string
	steps []struct {
		role, key string
		typ       plan.Type
		agent     claim.Agent
	}
	needs []string
	state record.TaskState
	place int
	hold  record.HoldReason
}

// seedOwnerActPlan writes tasks of key at generation 1 through the store directly: plans of
// several tasks stay refused by register_plan in this release.
func seedOwnerActPlan(t *testing.T, h *harness, key string, seeds ...ownerActTaskSeed) {
	t.Helper()
	ctx, records := context.Background(), record.NewStore()
	v := record.PlanVersion{Issue: key, Generation: 1, Version: 1, ArtifactID: "plan-" + key, Source: record.PlanSourceOwner,
		GivenBy: "owner", GivenAt: time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)}
	var tasks []record.PlanTask
	var steps []record.PlanStep
	for _, seed := range seeds {
		tasks = append(tasks, record.PlanTask{Issue: key, Generation: 1, Task: seed.id, PlanVersion: 1,
			BlockText: "Task " + seed.id + ".", Needs: seed.needs, State: record.TaskWaiting})
		for i, step := range seed.steps {
			steps = append(steps, record.PlanStep{Issue: key, Generation: 1, Task: seed.id, Position: i + 1,
				Role: step.role, AgentKey: step.key, Type: step.typ, Agent: step.agent})
		}
	}
	if err := store.Transact(ctx, h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		if err := records.PutPlan(ctx, tx, v, tasks, steps); err != nil {
			return err
		}
		for _, seed := range seeds {
			if seed.place == 0 {
				continue
			}
			if err := records.MoveTask(ctx, tx, key, 1, seed.id, record.TaskPlace{Kind: record.PlaceStep, Position: seed.place}, record.TaskRunning); err != nil {
				return err
			}
			if seed.state == record.TaskHeld {
				if err := records.HoldTask(ctx, tx, key, 1, seed.id, seed.hold); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed the plan of %s: %v", key, err)
	}
}

// planTasksOf reads the stored plan tasks of key at generation 1, keyed by task id.
func planTasksOf(t *testing.T, h *harness, key string) map[string]record.PlanTask {
	t.Helper()
	var stored *record.StoredPlan
	if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		var err error
		stored, err = record.NewStore().Plan(ctx, tx, key, 1)
		return err
	}); err != nil {
		t.Fatalf("read the plan of %s: %v", key, err)
	}
	byID := make(map[string]record.PlanTask, len(stored.Tasks))
	for _, row := range stored.Tasks {
		byID[row.Task] = row
	}
	return byID
}

// TestOwnerActsNameTheirTask is the table test of the three owner routes — POST /legion/v1/signoff,
// POST /legion/v1/phase/backward and POST /legion/v1/phase/retry (retry and escalate) — across the
// six task cases:
//   - no task named with one task at the act: taken;
//   - no task named with two tasks at the act: refused 409 TASK_REQUIRED, naming both tasks, nothing moved;
//   - a named task not at the act (standing elsewhere or absent from the plan): refused 409
//     TASK_NOT_AT_PHASE, naming where it stands, nothing moved;
//   - a named task at the act: taken on that task alone, leaving the other task at the act;
//   - a named task on a run with no plan rows, which holds no task: refused 409 TASK_NOT_AT_PHASE,
//     saying the issue has no plan of tasks, nothing moved;
//   - no task named on a run with no plan rows: taken on the issue, as before plans.
//
// It also covers a phase worker's move back naming its own task (taken) vs another task, or a task
// while its agent runs no step (refused 400 TASK_NOT_GRANTS), and on a run with no plan rows naming
// a task (refused 409 TASK_NOT_AT_PHASE, no fact recorded) or none (taken).
func TestOwnerActsNameTheirTask(t *testing.T) {
	acceptingSteps := func(impl, test claim.Agent) []struct {
		role, key string
		typ       plan.Type
		agent     claim.Agent
	} {
		return []struct {
			role, key string
			typ       plan.Type
			agent     claim.Agent
		}{
			{role: "implementer", typ: plan.TypeImplementation, agent: impl},
			{role: "acceptance", key: "owner", typ: plan.TypeReview, agent: ""},
			{role: "tester", typ: plan.TypeTesting, agent: test},
		}
	}
	heldSteps := func(impl, rev claim.Agent) []struct {
		role, key string
		typ       plan.Type
		agent     claim.Agent
	} {
		return []struct {
			role, key string
			typ       plan.Type
			agent     claim.Agent
		}{
			{role: "implementer", typ: plan.TypeImplementation, agent: impl},
			{role: "reviewer", typ: plan.TypeReview, agent: rev},
		}
	}
	newActHarness := func(t *testing.T, key string, issuePhase phase.Phase, hold *record.Hold, seeds ...ownerActTaskSeed) (*harness, liveClaim) {
		t.Helper()
		h, _, _ := newWorkflowHarness(t, workflow.Config{Project: testProject, Repositories: testRepositories,
			Steps: config.DesignGateRootIssues.Steps()})
		h.recordIssue(record.Issue{Key: key, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
			Tree: key, Project: testProject, Title: key, Phase: issuePhase, Hold: hold, Generation: 1, Status: "in_progress", Rank: "U"})
		// The sign_off route reads the issue in Dispatch before the workflow judges the act
		// (acceptStatus): Dispatch shows it at the status the record holds, so no move stands
		// between the two, and a refusal of the judgement writes nothing there.
		h.handoffs.issues = map[string]dispatch.Issue{key: {Key: key, Status: "in_progress", LastSeq: 1}}
		// No seed is a run with no plan rows.
		if len(seeds) > 0 {
			seedOwnerActPlan(t, h, key, seeds...)
		}
		return h, newLiveClaim(t, h, key, claim.RoleArchitect)
	}

	type actSpec struct {
		name      string
		route     string
		atPhase   phase.Phase
		body      func(grant, issue, task string) map[string]any
		seedOne   func(t *testing.T, key string) (*harness, liveClaim)
		seedTwo   func(t *testing.T, key string) (*harness, liveClaim)
		checkA    func(t *testing.T, h *harness, key string)
		checkHeld func(t *testing.T, h *harness, key string, ids ...string)
		// noPlan and noPlanHold are where the act's issue stands on a run with no plan rows, and
		// noPlanTaken checks that issue after the act that names no task.
		noPlan      phase.Phase
		noPlanHold  *record.Hold
		noPlanTaken func(t *testing.T, issue *record.Issue)
	}
	acts := []actSpec{
		{
			name:    "sign_off",
			route:   "/legion/v1/signoff",
			atPhase: phase.Accepting,
			body: func(grant, issue, task string) map[string]any {
				b := map[string]any{"grantId": grant, "issue": issue}
				if task != "" {
					b["task"] = task
				}
				return b
			},
			seedOne: func(t *testing.T, key string) (*harness, liveClaim) {
				return newActHarness(t, key, phase.Accepting, nil,
					ownerActTaskSeed{id: "a", steps: acceptingSteps("implementer", "tester"), state: record.TaskRunning, place: 2})
			},
			seedTwo: func(t *testing.T, key string) (*harness, liveClaim) {
				return newActHarness(t, key, phase.Implementing, nil,
					ownerActTaskSeed{id: "a", steps: acceptingSteps("implementer", "tester"), state: record.TaskRunning, place: 2},
					ownerActTaskSeed{id: "b", steps: acceptingSteps("implementer-2", "tester-2"), state: record.TaskRunning, place: 2},
					ownerActTaskSeed{id: "c", steps: heldSteps("implementer-3", "reviewer"), state: record.TaskRunning, place: 1},
					ownerActTaskSeed{id: "d", steps: heldSteps("implementer", "reviewer-2"), needs: []string{"a", "b", "c"}, state: record.TaskWaiting})
			},
			checkA: func(t *testing.T, h *harness, key string) {
				if got := planTasksOf(t, h, key)["a"]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 3}) {
					t.Fatalf("task a after sign_off = %+v, want running at step 3", got)
				}
			},
			checkHeld: func(t *testing.T, h *harness, key string, ids ...string) {
				tasks := planTasksOf(t, h, key)
				for _, id := range ids {
					if got := tasks[id]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 2}) {
						t.Fatalf("task %s = %+v, want still running at step 2", id, got)
					}
				}
			},
			noPlan: phase.Accepting,
			noPlanTaken: func(t *testing.T, issue *record.Issue) {
				if issue.Phase == phase.Accepting || issue.Hold != nil {
					t.Fatalf("%s after sign_off stands at %s (hold %+v), want past accepting", issue.Key, issue.Phase, issue.Hold)
				}
			},
		},
		{
			name:    "request_backward_move",
			route:   "/legion/v1/phase/backward",
			atPhase: phase.Accepting,
			body: func(grant, issue, task string) map[string]any {
				b := map[string]any{"grantId": grant, "issue": issue, "to": "implementing", "reason": "needs another pass"}
				if task != "" {
					b["task"] = task
				}
				return b
			},
			seedOne: func(t *testing.T, key string) (*harness, liveClaim) {
				return newActHarness(t, key, phase.Accepting, nil,
					ownerActTaskSeed{id: "a", steps: acceptingSteps("implementer", "tester"), state: record.TaskRunning, place: 2})
			},
			seedTwo: func(t *testing.T, key string) (*harness, liveClaim) {
				return newActHarness(t, key, phase.Implementing, nil,
					ownerActTaskSeed{id: "a", steps: acceptingSteps("implementer", "tester"), state: record.TaskRunning, place: 2},
					ownerActTaskSeed{id: "b", steps: acceptingSteps("implementer-2", "tester-2"), state: record.TaskRunning, place: 2},
					ownerActTaskSeed{id: "c", steps: heldSteps("implementer-3", "reviewer"), state: record.TaskRunning, place: 1},
					ownerActTaskSeed{id: "d", steps: heldSteps("implementer", "reviewer-2"), needs: []string{"a", "b", "c"}, state: record.TaskWaiting})
			},
			checkA: func(t *testing.T, h *harness, key string) {
				if got := planTasksOf(t, h, key)["a"]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 1}) {
					t.Fatalf("task a after backward move = %+v, want running at step 1", got)
				}
			},
			checkHeld: func(t *testing.T, h *harness, key string, ids ...string) {
				tasks := planTasksOf(t, h, key)
				for _, id := range ids {
					if got := tasks[id]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 2}) {
						t.Fatalf("task %s = %+v, want still running at step 2", id, got)
					}
				}
			},
			noPlan: phase.Accepting,
			noPlanTaken: func(t *testing.T, issue *record.Issue) {
				if issue.Phase != phase.Implementing || issue.Hold != nil {
					t.Fatalf("%s after backward move stands at %s (hold %+v), want implementing", issue.Key, issue.Phase, issue.Hold)
				}
			},
		},
		{
			name:    "retry_or_escalate/retry",
			route:   "/legion/v1/phase/retry",
			atPhase: phase.Held,
			body: func(grant, issue, task string) map[string]any {
				b := map[string]any{"grantId": grant, "issue": issue, "decision": "retry", "reason": "try again"}
				if task != "" {
					b["task"] = task
				}
				return b
			},
			seedOne: func(t *testing.T, key string) (*harness, liveClaim) {
				return newActHarness(t, key, phase.Held, &record.Hold{From: phase.Reviewing},
					ownerActTaskSeed{id: "a", steps: heldSteps("implementer", "reviewer"), state: record.TaskHeld, place: 2})
			},
			seedTwo: func(t *testing.T, key string) (*harness, liveClaim) {
				return newActHarness(t, key, phase.Implementing, nil,
					ownerActTaskSeed{id: "a", steps: heldSteps("implementer", "reviewer"), state: record.TaskHeld, place: 2},
					ownerActTaskSeed{id: "b", steps: heldSteps("implementer-2", "reviewer-2"), state: record.TaskHeld, place: 2},
					ownerActTaskSeed{id: "c", steps: heldSteps("implementer-3", "tester"), state: record.TaskRunning, place: 1},
					ownerActTaskSeed{id: "d", steps: heldSteps("implementer", "tester-2"), needs: []string{"a", "b", "c"}, state: record.TaskWaiting})
			},
			checkA: func(t *testing.T, h *harness, key string) {
				if got := planTasksOf(t, h, key)["a"]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 2}) {
					t.Fatalf("task a after retry = %+v, want running at step 2", got)
				}
			},
			checkHeld: func(t *testing.T, h *harness, key string, ids ...string) {
				tasks := planTasksOf(t, h, key)
				for _, id := range ids {
					if got := tasks[id]; got.State != record.TaskHeld || got.HoldReason != "" {
						t.Fatalf("task %s = %+v, want still held with no reason", id, got)
					}
				}
			},
			noPlan:     phase.Held,
			noPlanHold: &record.Hold{From: phase.Reviewing},
			noPlanTaken: func(t *testing.T, issue *record.Issue) {
				if issue.Phase != phase.Reviewing || issue.Hold != nil {
					t.Fatalf("%s after retry stands at %s (hold %+v), want reviewing with no hold", issue.Key, issue.Phase, issue.Hold)
				}
			},
		},
		{
			name:    "retry_or_escalate/escalate",
			route:   "/legion/v1/phase/retry",
			atPhase: phase.Held,
			body: func(grant, issue, task string) map[string]any {
				b := map[string]any{"grantId": grant, "issue": issue, "decision": "escalate", "reason": "controller must look"}
				if task != "" {
					b["task"] = task
				}
				return b
			},
			seedOne: func(t *testing.T, key string) (*harness, liveClaim) {
				return newActHarness(t, key, phase.Held, &record.Hold{From: phase.Reviewing},
					ownerActTaskSeed{id: "a", steps: heldSteps("implementer", "reviewer"), state: record.TaskHeld, place: 2})
			},
			seedTwo: func(t *testing.T, key string) (*harness, liveClaim) {
				return newActHarness(t, key, phase.Implementing, nil,
					ownerActTaskSeed{id: "a", steps: heldSteps("implementer", "reviewer"), state: record.TaskHeld, place: 2},
					ownerActTaskSeed{id: "b", steps: heldSteps("implementer-2", "reviewer-2"), state: record.TaskHeld, place: 2},
					ownerActTaskSeed{id: "c", steps: heldSteps("implementer-3", "tester"), state: record.TaskRunning, place: 1},
					ownerActTaskSeed{id: "d", steps: heldSteps("implementer", "tester-2"), needs: []string{"a", "b", "c"}, state: record.TaskWaiting})
			},
			checkA: func(t *testing.T, h *harness, key string) {
				if got := planTasksOf(t, h, key)["a"]; got.State != record.TaskHeld || got.HoldReason != record.HoldEscalated {
					t.Fatalf("task a after escalate = %+v, want held with reason escalated", got)
				}
			},
			checkHeld: func(t *testing.T, h *harness, key string, ids ...string) {
				tasks := planTasksOf(t, h, key)
				for _, id := range ids {
					if got := tasks[id]; got.State != record.TaskHeld || got.HoldReason != "" {
						t.Fatalf("task %s = %+v, want still held with no reason", id, got)
					}
				}
			},
			noPlan:     phase.Held,
			noPlanHold: &record.Hold{From: phase.Reviewing},
			noPlanTaken: func(t *testing.T, issue *record.Issue) {
				if issue.Phase != phase.Held || issue.Hold == nil || issue.Hold.Reason != record.HoldEscalated {
					t.Fatalf("%s after escalate stands at %s (hold %+v), want held with reason escalated", issue.Key, issue.Phase, issue.Hold)
				}
			},
		},
	}

	const key = "LEGION-208"
	noPlanWords := func(task string) string {
		return fmt.Sprintf("%s has no plan of tasks in Legion's record, so it has no task %s; a call that names no task acts on %s itself. This call changed nothing.", key, task, key)
	}
	// unmoved fails unless key stands at at with hold, as seeded, and the outbox holds the outbox rows
	// of key it held before the refused call.
	unmoved := func(t *testing.T, h *harness, at phase.Phase, hold *record.Hold, outbox int) {
		t.Helper()
		got := readIssue(t, h, key)
		if got.Phase != at || (got.Hold == nil) != (hold == nil) || hold != nil && (got.Hold.From != hold.From || got.Hold.Reason != hold.Reason) {
			t.Fatalf("%s after the refused call stands at %s (hold %+v), want %s (hold %+v)", key, got.Phase, got.Hold, at, hold)
		}
		if rows := outboxRowsOf(t, h, key); rows != outbox {
			t.Fatalf("the refused call left %d outbox rows of %s, want the %d before it", rows, key, outbox)
		}
	}
	for _, act := range acts {
		t.Run(act.name+"/one task, no task named", func(t *testing.T) {
			h, architect := act.seedOne(t, key)
			resp := h.request(http.MethodPost, act.route, act.body(architect.grant(t), key, ""), nil)
			if resp.Code != http.StatusOK {
				t.Fatalf("%s = %d: %s", act.name, resp.Code, resp.Body)
			}
			act.checkA(t, h, key)
		})
		t.Run(act.name+"/two tasks, no task named refused TASK_REQUIRED", func(t *testing.T) {
			h, architect := act.seedTwo(t, key)
			msg := refused(t, h.request(http.MethodPost, act.route, act.body(architect.grant(t), key, ""), nil),
				http.StatusConflict, "TASK_REQUIRED")
			if want := fmt.Sprintf("tasks a, b of %s each stand at %s: name the task with task.", key, act.atPhase); msg != want {
				t.Fatalf("TASK_REQUIRED message = %q, want %q", msg, want)
			}
			act.checkHeld(t, h, key, "a", "b")
		})
		t.Run(act.name+"/named task not at act refused TASK_NOT_AT_PHASE", func(t *testing.T) {
			h, architect := act.seedTwo(t, key)
			msg := refused(t, h.request(http.MethodPost, act.route, act.body(architect.grant(t), key, "c"), nil),
				http.StatusConflict, "TASK_NOT_AT_PHASE")
			if want := fmt.Sprintf("task c of %s stands at implementing, not at %s.", key, act.atPhase); msg != want {
				t.Fatalf("TASK_NOT_AT_PHASE message = %q, want %q", msg, want)
			}
			unknown := refused(t, h.request(http.MethodPost, act.route, act.body(architect.grant(t), key, "z"), nil),
				http.StatusConflict, "TASK_NOT_AT_PHASE")
			if want := fmt.Sprintf("the plan of %s holds no task z, so it stands at no %s.", key, act.atPhase); unknown != want {
				t.Fatalf("TASK_NOT_AT_PHASE unknown message = %q, want %q", unknown, want)
			}
			act.checkHeld(t, h, key, "a", "b")
		})
		t.Run(act.name+"/named task at act taken", func(t *testing.T) {
			h, architect := act.seedTwo(t, key)
			resp := h.request(http.MethodPost, act.route, act.body(architect.grant(t), key, "a"), nil)
			if resp.Code != http.StatusOK {
				t.Fatalf("%s for task a = %d: %s", act.name, resp.Code, resp.Body)
			}
			act.checkA(t, h, key)
			act.checkHeld(t, h, key, "b")
		})
		t.Run(act.name+"/no plan rows, task named refused TASK_NOT_AT_PHASE", func(t *testing.T) {
			h, architect := newActHarness(t, key, act.noPlan, act.noPlanHold)
			outbox := outboxRowsOf(t, h, key)
			msg := refused(t, h.request(http.MethodPost, act.route, act.body(architect.grant(t), key, "a"), nil),
				http.StatusConflict, "TASK_NOT_AT_PHASE")
			if want := noPlanWords("a"); msg != want {
				t.Fatalf("TASK_NOT_AT_PHASE message = %q, want %q", msg, want)
			}
			unmoved(t, h, act.noPlan, act.noPlanHold, outbox)
		})
		t.Run(act.name+"/no plan rows, no task named taken", func(t *testing.T) {
			h, architect := newActHarness(t, key, act.noPlan, act.noPlanHold)
			resp := h.request(http.MethodPost, act.route, act.body(architect.grant(t), key, ""), nil)
			if resp.Code != http.StatusOK {
				t.Fatalf("%s naming no task with no plan rows = %d: %s", act.name, resp.Code, resp.Body)
			}
			act.noPlanTaken(t, readIssue(t, h, key))
		})
	}

	t.Run("phase worker backward move names its own task or is refused TASK_NOT_GRANTS", func(t *testing.T) {
		testingSteps := func(impl, test claim.Agent) []struct {
			role, key string
			typ       plan.Type
			agent     claim.Agent
		} {
			return []struct {
				role, key string
				typ       plan.Type
				agent     claim.Agent
			}{
				{role: "implementer", typ: plan.TypeImplementation, agent: impl},
				{role: "tester", typ: plan.TypeTesting, agent: test},
			}
		}
		seedWorkerTwo := func(t *testing.T) (*harness, *factRecorder, liveClaim) {
			t.Helper()
			h, _, facts := newWorkflowHarness(t, workflow.Config{Project: testProject, Repositories: testRepositories,
				Steps: config.DesignGateRootIssues.Steps()})
			h.recordIssue(record.Issue{Key: key, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
				Tree: key, Project: testProject, Title: key, Phase: phase.Testing, Generation: 1, Status: "in_progress", Rank: "U"})
			seedOwnerActPlan(t, h, key,
				ownerActTaskSeed{id: "a", steps: testingSteps("implementer", "tester"), state: record.TaskRunning, place: 2},
				ownerActTaskSeed{id: "b", steps: testingSteps("implementer-2", "tester-2"), state: record.TaskRunning, place: 2},
				ownerActTaskSeed{id: "c", steps: heldSteps("implementer-3", "reviewer-2"), needs: []string{"a", "b"}, state: record.TaskWaiting})
			return h, facts, newLiveClaim(t, h, key, claim.RoleTester)
		}

		t.Run("worker of a naming b is refused TASK_NOT_GRANTS", func(t *testing.T) {
			h, facts, tester := seedWorkerTwo(t)
			resp := h.request(http.MethodPost, "/legion/v1/phase/backward", map[string]any{
				"grantId": tester.grant(t), "to": "implementing", "reason": "wrong task", "task": "b",
			}, nil)
			tasks := planTasksOf(t, h, key)
			if got := tasks["b"]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 2}) {
				t.Errorf("task b after refused move = %+v, want unchanged at step 2 (response %d: %s)", got, resp.Code, resp.Body)
			}
			if got := tasks["a"]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 2}) {
				t.Errorf("task a after refused move = %+v, want unchanged at step 2", got)
			}
			if got := facts.recorded(); len(got) != 0 {
				t.Errorf("the refused backward move applied %#v, want no fact recorded", got)
			}
			refused(t, resp, http.StatusBadRequest, "TASK_NOT_GRANTS")
		})

		t.Run("worker of a naming a moves a", func(t *testing.T) {
			h, _, tester := seedWorkerTwo(t)
			resp := h.request(http.MethodPost, "/legion/v1/phase/backward", map[string]any{
				"grantId": tester.grant(t), "to": "implementing", "reason": "tests failed", "task": "a",
			}, nil)
			if resp.Code != http.StatusOK {
				t.Fatalf("worker backward move naming its own task = %d: %s", resp.Code, resp.Body)
			}
			tasks := planTasksOf(t, h, key)
			if got := tasks["a"]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 1}) {
				t.Fatalf("task a after worker backward move = %+v, want running at step 1", got)
			}
			if got := tasks["b"]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 2}) {
				t.Fatalf("task b = %+v, want unchanged at step 2", got)
			}
		})

		t.Run("worker of a naming no task moves a", func(t *testing.T) {
			h, _, tester := seedWorkerTwo(t)
			resp := h.request(http.MethodPost, "/legion/v1/phase/backward", map[string]any{
				"grantId": tester.grant(t), "to": "implementing", "reason": "tests failed",
			}, nil)
			if resp.Code != http.StatusOK {
				t.Fatalf("worker backward move naming no task = %d: %s", resp.Code, resp.Body)
			}
			tasks := planTasksOf(t, h, key)
			if got := tasks["a"]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 1}) {
				t.Fatalf("task a after worker backward move = %+v, want running at step 1", got)
			}
			if got := tasks["b"]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 2}) {
				t.Fatalf("task b = %+v, want unchanged at step 2", got)
			}
		})

		t.Run("worker whose agent runs no step naming a is refused TASK_NOT_GRANTS", func(t *testing.T) {
			h, facts, _ := seedWorkerTwo(t)
			reviewer := newLiveClaim(t, h, key, claim.RoleReviewer)
			resp := h.request(http.MethodPost, "/legion/v1/phase/backward", map[string]any{
				"grantId": reviewer.grant(t), "to": "implementing", "reason": "wrong task", "task": "a",
			}, nil)
			if got := facts.recorded(); len(got) != 0 {
				t.Errorf("the refused backward move applied %#v, want no fact recorded", got)
			}
			msg := refused(t, resp, http.StatusBadRequest, "TASK_NOT_GRANTS")
			if want := fmt.Sprintf("a phase worker moves only the task of its own step of %s, and its agent runs no step of %s, so not %q", key, key, "a"); msg != want {
				t.Fatalf("TASK_NOT_GRANTS message = %q, want %q", msg, want)
			}
		})

		seedWorkerNoPlan := func(t *testing.T) (*harness, *factRecorder, liveClaim) {
			t.Helper()
			h, _, facts := newWorkflowHarness(t, workflow.Config{Project: testProject, Repositories: testRepositories,
				Steps: config.DesignGateRootIssues.Steps()})
			h.recordIssue(record.Issue{Key: key, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
				Tree: key, Project: testProject, Title: key, Phase: phase.Testing, Generation: 1, Status: "in_progress", Rank: "U"})
			return h, facts, newLiveClaim(t, h, key, claim.RoleTester)
		}

		t.Run("worker on a run with no plan rows naming a is refused TASK_NOT_AT_PHASE", func(t *testing.T) {
			h, facts, tester := seedWorkerNoPlan(t)
			outbox := outboxRowsOf(t, h, key)
			resp := h.request(http.MethodPost, "/legion/v1/phase/backward", map[string]any{
				"grantId": tester.grant(t), "to": "implementing", "reason": "tests failed", "task": "a",
			}, nil)
			if got := facts.recorded(); len(got) != 0 {
				t.Errorf("the refused backward move applied %#v, want no fact recorded", got)
			}
			if msg := refused(t, resp, http.StatusConflict, "TASK_NOT_AT_PHASE"); msg != noPlanWords("a") {
				t.Fatalf("TASK_NOT_AT_PHASE message = %q, want %q", msg, noPlanWords("a"))
			}
			unmoved(t, h, phase.Testing, nil, outbox)
		})

		t.Run("worker on a run with no plan rows naming no task moves the issue", func(t *testing.T) {
			h, _, tester := seedWorkerNoPlan(t)
			resp := h.request(http.MethodPost, "/legion/v1/phase/backward", map[string]any{
				"grantId": tester.grant(t), "to": "implementing", "reason": "tests failed",
			}, nil)
			if resp.Code != http.StatusOK {
				t.Fatalf("worker backward move naming no task with no plan rows = %d: %s", resp.Code, resp.Body)
			}
			if got := readIssue(t, h, key); got.Phase != phase.Implementing {
				t.Fatalf("%s after the worker's backward move stands at %s, want implementing", key, got.Phase)
			}
		})
	})

	t.Run("merger backward move from merging without task moves the task to implementing", func(t *testing.T) {
		h, _ := newActHarness(t, key, phase.Merging, nil,
			ownerActTaskSeed{id: "a", steps: heldSteps("implementer", "reviewer"), state: record.TaskRunning, place: 1})
		if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
			return record.NewStore().MoveTask(ctx, tx, key, 1, "a", record.TaskPlace{Kind: record.PlaceMerge}, record.TaskRunning)
		}); err != nil {
			t.Fatalf("move task a to merge: %v", err)
		}
		merger := newLiveClaim(t, h, key, claim.RoleMerger)
		resp := h.request(http.MethodPost, "/legion/v1/phase/backward", map[string]any{
			"grantId": merger.grant(t), "to": "implementing", "reason": "merge needs a logic fix",
		}, nil)
		if resp.Code != http.StatusOK {
			t.Fatalf("merger backward move = %d: %s", resp.Code, resp.Body)
		}
		if got := planTasksOf(t, h, key)["a"]; got.State != record.TaskRunning || got.Place != (record.TaskPlace{Kind: record.PlaceStep, Position: 1}) {
			t.Fatalf("task a after merger backward move = %+v, want running at step 1", got)
		}
	})
}
