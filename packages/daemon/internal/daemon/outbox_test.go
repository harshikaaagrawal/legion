package daemon

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/admit"
	"github.com/sjawhar/legion/daemon/internal/appauth"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/notify"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/supervise/supervisetest"
	"github.com/sjawhar/legion/daemon/internal/testwait"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
	"github.com/sjawhar/legion/daemon/internal/workflow"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

func TestOutboxDropsSupersededStatusWrite(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	row := leasedOutboxRow(t, pool, records, mustOutboxRow(t, "LEGION-208", record.OrdinaryStatusWrite("in_progress", "todo", ""), time.Now()))
	client := &outboxDispatch{issue: dispatch.Issue{Key: "LEGION-208", Status: "backlog"}}
	runner := &outbox{pool: pool, records: records, log: quietLogger(), dispatch: client}

	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(client.statuses) != 0 {
		t.Fatalf("status writes = %#v, want superseded row dropped", client.statuses)
	}
}

// A person's handover row (record.PersonHandoverStatusRow) answers a person's legion label on a
// triage root, or a person's approval of a parked labelled root's spec. Its delivery writes todo
// only while the issue still shows the status the row answered and still carries the label: a
// person who parked the root since is let stand silently, as any superseded status write is, and
// one who took the label off withdrew the handover, which is dropped with one log line (R4 of
// dispatch://LEGION-755 and the plan's D2). A hand-over row of the workflow
// (record.HandOverStatusRow) is not held to the label:
// TestAHandOverWritesTheStatusAndTheLabelTogether's unlabelled cases PATCH it on.
func TestOutboxWritesAPersonsHandoverOnlyWhileItsLabelAndStatusStand(t *testing.T) {
	t.Parallel()
	const dropped = "outbox: a person's handover is not written; the label is gone"
	for _, tc := range []struct {
		name     string
		shown    dispatch.Issue
		statuses []string
		logged   int
	}{
		{name: "parked since", shown: dispatch.Issue{Key: "LEGION-208", Status: "backlog", Labels: []string{"legion"}, HandedOver: true}},
		{name: "label gone", shown: dispatch.Issue{Key: "LEGION-208", Status: "triage"}, logged: 1},
		{name: "label and status stand", shown: dispatch.Issue{Key: "LEGION-208", Status: "triage", Labels: []string{"legion"}, HandedOver: true}, statuses: []string{"todo"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			row := leasedOutboxRow(t, pool, records, mustOutboxRow(t, "LEGION-208", record.PersonHandoverStatusWrite("todo", "triage"), time.Now()))
			client := &outboxDispatch{issue: tc.shown}
			var logs bytes.Buffer
			runner := &outbox{pool: pool, records: records, log: slog.New(slog.NewJSONHandler(&logs, nil)), dispatch: client}

			if err := runner.execute(context.Background(), row); err != nil {
				t.Fatalf("execute: %v", err)
			}
			if !slices.Equal(client.statuses, tc.statuses) {
				t.Fatalf("status writes = %v, want %v", client.statuses, tc.statuses)
			}
			lines := loggedLines(t, logs.String(), dropped)
			if len(lines) != tc.logged {
				t.Fatalf("logged %q %d times, want %d: %s", dropped, len(lines), tc.logged, logs.String())
			}
			if tc.logged == 1 && lines[0]["issue"] != "LEGION-208" {
				t.Fatalf("the drop line names issue %v, want LEGION-208", lines[0]["issue"])
			}
		})
	}
}

func TestOutboxFinishesMessageAlreadyPostedBeforeCrash(t *testing.T) {
	t.Parallel()
	row, err := record.NewOutboxRow("LEGION-208", record.MessagePost{Body: "Pull request checks are blocked."}, time.Now())
	if err != nil {
		t.Fatalf("new outbox row: %v", err)
	}
	row.ID = 44
	client := &outboxDispatch{bodies: []string{"Pull request checks are blocked.\n\n<!-- legion-outbox:44 -->"}}
	runner := &outbox{log: quietLogger(), dispatch: client}

	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(client.messages) != 0 {
		t.Fatalf("posts = %#v, want marker to suppress duplicate", client.messages)
	}
}

type outboxDispatch struct {
	noArtifacts
	issue        dispatch.Issue
	statuses     []string
	handOvers    []string
	handOverHook func() error
	bodies       []string
	messages     []string
	getErr       error
	statusErr    error
	// statusApplied makes a SetStatusAt take the status on the issue the fake's reads answer with,
	// whatever statusErr then answers: the write Dispatch committed and whose answer was lost.
	statusApplied  bool
	messageReadErr error
	postErr        error
	approval       dispatch.Approval
	approvalErr    error
	// gatedSteps is each list a gated_steps_publish row published, gatedStepsOf the project each
	// went to, and gatedStepsErr what the publish answers.
	gatedSteps    [][]string
	gatedStepsOf  []string
	gatedStepsErr error
	// recordErr is what a step record's write and a plan's write answer.
	recordErr error
	// acceptanceWrites is every keyed acceptance write sent (SetAcceptanceStatus), and events the
	// issue's event log after any sequence (EventsAfter).
	acceptanceWrites []dispatch.AcceptanceWrite
	events           []json.RawMessage
	// markedWrites is every marked status write sent (SetStatusMarked), beforeMarked what runs at
	// each before it is answered (a write of someone else's that overtakes its read, or an earlier
	// request of the row's that commits meanwhile), and markedAnswers the answer of each in turn
	// (markedAnswer). With markedAnswers nil a marked write is answered as SetStatusAt answers;
	// with it set, a marked write past its last answer is answered with an error naming it.
	markedWrites  []markedWrite
	beforeMarked  func(markedWrite)
	markedAnswers []markedAnswer
	// statusSeqs is the sequence each SetStatusAt was fenced on (dispatch.Issue.LastSeq).
	statusSeqs []int64
	// eventLog, where set, is the issue's whole event log, of which EventsAfter answers the events
	// after the sequence it is asked for in place of events; a scripted marked write that lands
	// appends its event to it. eventsErr is what EventsAfter fails with, and afters is each
	// sequence it was asked for.
	eventLog  []json.RawMessage
	eventsErr error
	afters    []int64
	// issueRead runs at each issue read (IssueRow) before it answers: a change a test makes between
	// a status row's read of its lease and its write.
	issueRead func()
}

// markedWrite is one marked status write outboxDispatch took: the status, the UUID and the key's
// round it carried, and the sequence it was fenced on.
type markedWrite struct {
	status, writeID string
	seq             int64
	round           int
}

// markedAnswer is one scripted answer of outboxDispatch's marked status write: err is what the
// write answers, and landed whether Dispatch committed it, whatever err says (a reply lost after
// the commit): the issue then shows the write's status at the sequence after the one it showed,
// and the event log holds the write's event there, carrying its UUID.
type markedAnswer struct {
	err    error
	landed bool
}

// markedStatusEvent is the event of key's Dispatch event log at seq that a write of status made, as
// Dispatch's events route serves it: the daemon's, carrying writeID where the write was marked
// with it, and no write_id where writeID is empty.
func markedStatusEvent(key string, seq int64, status, writeID string) json.RawMessage {
	payload := map[string]any{"key": key, "status": status, "changed": []string{"status"}, "last_seq": seq}
	if writeID != "" {
		payload["write_id"] = writeID
	}
	return issueEvent(key, seq, "issue.updated", dispatch.Actor{Kind: "session", ID: dispatch.DaemonSession(key)}, payload)
}

func (d *outboxDispatch) ListIssues(context.Context, string, []string) ([]dispatch.IssueSummary, error) {
	return nil, nil
}
func (d *outboxDispatch) ListChildren(context.Context, string) ([]dispatch.IssueSummary, error) {
	return nil, nil
}
func (d *outboxDispatch) IssueRow(context.Context, string) (dispatch.Issue, error) {
	if d.issueRead != nil {
		d.issueRead()
	}
	return d.issue, d.getErr
}

// SetStatusAt is the fenced write the outbox's status row makes, which this stand-in takes at any
// sequence: a test that drives the sequence fence runs against the real Dispatch
// (status_scratch_dispatch_test.go).
func (d *outboxDispatch) SetStatusAt(_ context.Context, issue dispatch.Issue, status string) (dispatch.Issue, error) {
	d.statuses = append(d.statuses, status)
	d.statusSeqs = append(d.statusSeqs, issue.LastSeq)
	if d.statusApplied {
		d.issue.Status = status
	}
	return dispatch.Issue{}, d.statusErr
}

// SetAcceptanceStatus records write, which no outbox row sends: a set-back settles its act's
// request from Dispatch alone, and acceptanceWrites lets a test say so. It is answered as this
// stand-in's own SetStatusAt.
func (d *outboxDispatch) SetAcceptanceStatus(ctx context.Context, write dispatch.AcceptanceWrite) (dispatch.Issue, error) {
	d.acceptanceWrites = append(d.acceptanceWrites, write)
	return d.SetStatusAt(ctx, dispatch.Issue{Key: write.Issue, LastSeq: write.Sequence}, write.Status)
}

// SetStatusMarked is the marked write a next change's status row makes, answered as markedAnswers
// says, or as this stand-in's own SetStatusAt where it says nothing.
func (d *outboxDispatch) SetStatusMarked(ctx context.Context, issue dispatch.Issue, status, writeID string, keyRound int) (dispatch.Issue, error) {
	write := markedWrite{status: status, writeID: writeID, seq: issue.LastSeq, round: keyRound}
	d.markedWrites = append(d.markedWrites, write)
	if d.beforeMarked != nil {
		d.beforeMarked(write)
	}
	if d.markedAnswers == nil {
		return d.SetStatusAt(ctx, issue, status)
	}
	if len(d.markedWrites) > len(d.markedAnswers) {
		return dispatch.Issue{}, fmt.Errorf("outboxDispatch: marked write %d of %s at sequence %d has no scripted answer", len(d.markedWrites), issue.Key, issue.LastSeq)
	}
	answer := d.markedAnswers[len(d.markedWrites)-1]
	if answer.landed {
		d.issue.Status, d.issue.LastSeq = status, d.issue.LastSeq+1
		d.eventLog = append(d.eventLog, markedStatusEvent(d.issue.Key, d.issue.LastSeq, status, writeID))
	}
	return d.issue, answer.err
}
func (d *outboxDispatch) HandOver(_ context.Context, issue dispatch.Issue, status string) error {
	d.handOvers = append(d.handOvers, fmt.Sprintf("%s %s %v", issue.Key, status, issue.Labels))
	if d.handOverHook != nil {
		return d.handOverHook()
	}
	return d.statusErr
}
func (d *outboxDispatch) ReleaseClaim(context.Context, string) error { return nil }
func (d *outboxDispatch) PostMessage(_ context.Context, _ string, body string) error {
	d.messages = append(d.messages, body)
	return d.postErr
}
func (d *outboxDispatch) MessageBodiesSince(context.Context, string, time.Time) ([]string, error) {
	return d.bodies, d.messageReadErr
}
func (d *outboxDispatch) EventsAfter(_ context.Context, _ string, after int64) ([]json.RawMessage, error) {
	d.afters = append(d.afters, after)
	if d.eventsErr != nil || d.eventLog == nil {
		return d.events, d.eventsErr
	}
	var events []json.RawMessage
	for _, raw := range d.eventLog {
		var event struct {
			Seq int64 `json:"seq"`
		}
		if err := json.Unmarshal(raw, &event); err != nil {
			return nil, err
		}
		if event.Seq > after {
			events = append(events, raw)
		}
	}
	return events, nil
}
func (d *outboxDispatch) Approval(context.Context, string) (dispatch.Approval, error) {
	return d.approval, d.approvalErr
}
func (d *outboxDispatch) Handoff(context.Context, string) (dispatch.Handoff, error) {
	return dispatch.Handoff{}, nil
}
func (d *outboxDispatch) WebhookAppInstalled(context.Context, string) (bool, error) { return true, nil }
func (d *outboxDispatch) ArtifactChanges(context.Context, string, int, int) (dispatch.ArtifactChanges, error) {
	return dispatch.ArtifactChanges{}, nil
}
func (d *outboxDispatch) ApprovedVersionBefore(context.Context, string, int) (int, error) {
	return 0, nil
}
func (d *outboxDispatch) PutGatedSteps(_ context.Context, project string, steps []string) error {
	d.gatedStepsOf = append(d.gatedStepsOf, project)
	d.gatedSteps = append(d.gatedSteps, append(make([]string, 0, len(steps)), steps...))
	return d.gatedStepsErr
}
func (d *outboxDispatch) PutStep(context.Context, string, string, dispatch.StepWrite) error {
	return d.recordErr
}
func (d *outboxDispatch) PutStepRating(context.Context, string, string, dispatch.StepWrite, dispatch.PlanRating) error {
	return d.recordErr
}
func (d *outboxDispatch) PutStepExperiment(context.Context, string, string, dispatch.StepWrite, dispatch.StepExperiment) error {
	return d.recordErr
}
func (d *outboxDispatch) PutPlan(context.Context, string, string, dispatch.PlanWrite) error {
	return d.recordErr
}
func (d *outboxDispatch) PutDesignGates(context.Context, string, []dispatch.DesignGateDocument) error {
	return nil
}

// noArtifacts is the issue's documents as a fake Dispatch that keeps none: the read of an issue's
// artifacts answers none, a document's reviews none, a version of a document Dispatch's 404, the
// read of a document's token finds no document, an upload answers the slug Dispatch files the name
// under, which for a message's document is its name (record.MessageArtifact) and for
// close-wait.md its slug, a read of a plan document at a version finds none, since no executor of
// the outbox reads one, and a read of an ask by its id Dispatch's 404, since it keeps no ask
// either. The results read answers an issue with no Verification document, so no check, and the
// read of an issue's children no child. It also takes every role-holder publication and keeps
// none, and lists no parked labelled issue, so a person's approval prepared over it queues
// nothing. Every fake of the client that no test drives through a message's document,
// close-wait.md, the results read, the children's read, an ask's read, a role-holder publication
// or a person's handover by approval embeds it.
type noArtifacts struct{}

func (noArtifacts) DeliveryRank(_ context.Context, project string, returned, starting, holding, waiting []string) (dispatch.DeliveryRankAnswer, error) {
	return dispatch.DeliveryRankAnswer{Decision: fixtureRank(project, returned, starting, holding, waiting, nil)}, nil
}

func (noArtifacts) IssueResults(_ context.Context, key string) (dispatch.IssueResults, error) {
	return dispatch.IssueResults{Issue: key, Checks: []dispatch.CheckBlock{}}, nil
}
func (noArtifacts) IssueResultsAt(_ context.Context, key, _ string) (dispatch.IssueResults, error) {
	return dispatch.IssueResults{Issue: key, Checks: []dispatch.CheckBlock{}}, nil
}
func (noArtifacts) IssueChildren(context.Context, string) ([]dispatch.IssueChild, error) {
	return nil, nil
}

func (noArtifacts) Artifacts(context.Context, string) ([]dispatch.Artifact, error) {
	return nil, nil
}
func (noArtifacts) Reviews(context.Context, string) ([]dispatch.Review, error) { return nil, nil }
func (noArtifacts) DocumentVersion(context.Context, string, int) (string, error) {
	return "", &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "not found"}
}
func (noArtifacts) UploadArtifact(_ context.Context, _, name, _ string) (string, error) {
	return name, nil
}
func (noArtifacts) ArtifactToken(_ context.Context, _, slug string) (dispatch.DocumentToken, error) {
	return dispatch.DocumentToken{}, fmt.Errorf("%w: %w", dispatch.ErrDocumentNotFound,
		&dispatch.Error{Status: http.StatusNotFound, Code: dispatch.ArtifactNotFound, Message: "document " + slug + " not found by slug"})
}
func (noArtifacts) UploadArtifactOver(_ context.Context, _, name, _, _ string) (string, error) {
	if name == record.CloseWaitDocumentName {
		return record.CloseWaitDocumentSlug, nil
	}
	return name, nil
}
func (noArtifacts) PlanDocument(context.Context, string, int) (dispatch.DocumentVersion, error) {
	return dispatch.DocumentVersion{}, &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "artifact not found"}
}
func (noArtifacts) Ask(context.Context, string) (dispatch.Ask, error) {
	return dispatch.Ask{}, &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "ask not found"}
}
func (noArtifacts) PutRoleHolders(context.Context, string, []dispatch.RoleHolder) error { return nil }
func (noArtifacts) ParkedLabelled(context.Context, string) ([]dispatch.IssueSummary, error) {
	return nil, nil
}

func TestOutboxStatusWriteCallsDispatchOnlyForItsObservedStatus(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	row := leasedOutboxRow(t, pool, records, mustOutboxRow(t, "LEGION-208", record.OrdinaryStatusWrite("in_progress", "todo", ""), time.Now()))
	client := &outboxDispatch{issue: dispatch.Issue{Key: row.Issue, Status: "todo"}}

	if err := (&outbox{pool: pool, records: records, dispatch: client}).execute(context.Background(), row); err != nil {
		t.Fatalf("execute status write: %v", err)
	}
	if got := client.statuses; len(got) != 1 || got[0] != "in_progress" {
		t.Fatalf("status writes = %v, want one in_progress write", got)
	}

	client.getErr = errors.New("Dispatch unavailable")
	if err := (&outbox{pool: pool, records: records, dispatch: client}).execute(context.Background(), row); err == nil || !strings.Contains(err.Error(), "Dispatch unavailable") {
		t.Fatalf("status write failure = %v, want Dispatch read failure", err)
	}
}

// A hand-over writes its status and the legion label together, in one Dispatch write that keeps
// the labels the issue carries, and still writes the label where Dispatch already shows the status.
// An issue that already carries the label takes the plain status write, and one a person moved
// since the write was queued takes none. The write is fenced on the linger that ended: a root a
// person set todo again before it runs, re-admitted at its next generation, keeps its child, and so
// does a child no longer that tree's — neither is written.
func TestAHandOverWritesTheStatusAndTheLabelTogether(t *testing.T) {
	t.Parallel()
	const root, child = "LEGION-207", "LEGION-208"
	until := time.Date(2026, 9, 24, 12, 0, 0, 0, time.UTC)
	parent := root
	lingering := record.Issue{Key: root, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: root, Phase: phase.Done, Generation: 3, Status: "done", LingerUntil: &until}
	reopened := lingering
	reopened.Generation, reopened.LingerUntil, reopened.Phase, reopened.Status = 4, nil, phase.Admitted, "in_progress"
	member := record.Issue{Key: child, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: child, Parent: &parent, Phase: phase.Implementing, Generation: 1, Status: "in_progress"}
	orphaned := member
	orphaned.Tree = child
	row := mustOutboxRow(t, child, record.HandOverStatusWrite("todo", "in_progress", root, 3), time.Now())
	for _, tc := range []struct {
		name                string
		root, child         record.Issue
		shown               dispatch.Issue
		statuses, handOvers []string
	}{
		{name: "unlabelled, mid-run", root: lingering, child: member, shown: dispatch.Issue{Key: child, Status: "in_progress", Labels: []string{"repo:x"}},
			handOvers: []string{"LEGION-208 todo [repo:x]"}},
		{name: "unlabelled, already todo", root: lingering, child: member, shown: dispatch.Issue{Key: child, Status: "todo"},
			handOvers: []string{"LEGION-208 todo []"}},
		{name: "labelled, mid-run", root: lingering, child: member, shown: dispatch.Issue{Key: child, Status: "in_progress", Labels: []string{"Legion"}, HandedOver: true},
			handOvers: []string{"LEGION-208 todo [Legion]"}},
		{name: "labelled, already todo", root: lingering, child: member, shown: dispatch.Issue{Key: child, Status: "todo", Labels: []string{"legion"}, HandedOver: true}},
		{name: "moved by a person", root: lingering, child: member, shown: dispatch.Issue{Key: child, Status: "backlog"}},
		{name: "root reopened since", root: reopened, child: member, shown: dispatch.Issue{Key: child, Status: "in_progress"}},
		{name: "child no longer the tree's", root: lingering, child: orphaned, shown: dispatch.Issue{Key: child, Status: "in_progress"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
				if err := records.PutIssue(context.Background(), tx, tc.root); err != nil {
					return err
				}
				if err := records.PutIssue(context.Background(), tx, tc.child); err != nil {
					return err
				}
				return records.PutHandover(context.Background(), tx, record.Handover{Issue: child, Tree: root, Generation: 3})
			}); err != nil {
				t.Fatalf("seed the tree: %v", err)
			}
			client := &outboxDispatch{issue: tc.shown}
			if err := (&outbox{pool: pool, records: records, dispatch: client, log: quietLogger()}).execute(context.Background(), leasedOutboxRow(t, pool, records, row)); err != nil {
				t.Fatalf("execute the hand-over: %v", err)
			}
			if !slices.Equal(client.statuses, tc.statuses) || !slices.Equal(client.handOvers, tc.handOvers) {
				t.Fatalf("status writes %v and hand-overs %v, want %v and %v", client.statuses, client.handOvers, tc.statuses, tc.handOvers)
			}
		})
	}
}

// The outbox can verify a hand-over fence, then lose the root to a reopen before its PATCH reaches
// Dispatch. The daemon event from that late PATCH is still fenced in intake: re-admission cancels
// the persistent hand-over, so the child stays in the reopened root's tree rather than restarting
// there or becoming an orphan.
func TestAReopenBetweenTheHandOverCheckAndItsPatchKeepsTheChild(t *testing.T) {
	t.Parallel()
	const root, child = "LEGION-207", "LEGION-208"
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	until := time.Now().Add(time.Hour)
	parent := root
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		for _, put := range []error{
			records.PutIssue(context.Background(), tx, record.Issue{Key: root, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: root, Phase: phase.Done, Generation: 1, Status: "done", LingerUntil: &until}),
			records.PutIssue(context.Background(), tx, record.Issue{Key: child, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: child, Parent: &parent, Phase: phase.Planning, Generation: 1, Status: "in_progress", Rank: "B", LastDispatchSeq: 1}),
			records.PutHandover(context.Background(), tx, record.Handover{Issue: child, Tree: root, Generation: 1}),
		} {
			if put != nil {
				return put
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed hand-over: %v", err)
	}
	engine := workflow.New(records, workflow.Config{Project: "LEGION", Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps()}, quietLogger())
	admission := admit.New(records, engine, 1, "LEGION", quietLogger())
	reopen := func() error {
		_, err := intake.ApplyFact(context.Background(), pool, "dispatch", "root-reopened", intake.DispatchIssue{
			Key: root, ResolvedRepo: "acme/widgets", Seq: 2, Type: "issue.updated", Status: "todo", Title: root, Rank: "A", HandedOver: true,
		}, engine, admission)
		return err
	}
	client := &outboxDispatch{issue: dispatch.Issue{Key: child, Status: "in_progress"}, handOverHook: reopen}
	row := leasedOutboxRow(t, pool, records, mustOutboxRow(t, child, record.HandOverStatusWrite("todo", "in_progress", root, 1), time.Now()))
	if err := (&outbox{pool: pool, records: records, dispatch: client, log: quietLogger()}).execute(context.Background(), row); err != nil {
		t.Fatalf("write the hand-over: %v", err)
	}
	if _, err := intake.ApplyFact(context.Background(), pool, "dispatch", "late-handover", intake.DispatchIssue{
		Key: child, ResolvedRepo: "acme/widgets", Seq: 2, Type: "issue.updated", Status: "todo", Title: child, Parent: root, Rank: "B", HandedOver: true, DaemonActor: true,
	}, engine, admission); err != nil {
		t.Fatalf("consume the late hand-over: %v", err)
	}
	var got *record.Issue
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		got, err = records.Issue(context.Background(), tx, child)
		return err
	}); err != nil {
		t.Fatalf("read child: %v", err)
	}
	if got.Tree != root || got.Phase != phase.Planning || got.Generation != 1 || got.Status != "in_progress" {
		t.Fatalf("child after reopen race = %#v, want its live root's planning run", got)
	}
}

// When Dispatch already shows both todo and legion, PATCH would make no event. The status executor
// consumes the durable fence through an intake.Handover fact instead; the child still becomes its
// own carried-state root and the row finishes.
func TestAnAlreadyTodoAndLabelledChildConsumesItsHandover(t *testing.T) {
	t.Parallel()
	const root, child = "LEGION-207", "LEGION-208"
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	until := time.Now().Add(time.Hour)
	parent := root
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		for _, put := range []error{
			records.PutIssue(context.Background(), tx, record.Issue{Key: root, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: root, Phase: phase.Done, Generation: 1, Status: "done", LingerUntil: &until}),
			records.PutIssue(context.Background(), tx, record.Issue{Key: child, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: child, Parent: &parent, Phase: phase.Planning, Generation: 1, Status: "in_progress", Rank: "B"}),
			records.PutHandover(context.Background(), tx, record.Handover{Issue: child, Tree: root, Generation: 1}),
		} {
			if put != nil {
				return put
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed hand-over: %v", err)
	}
	engine := workflow.New(records, workflow.Config{Project: "LEGION", Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps()}, quietLogger())
	admission := admit.New(records, engine, 1, "LEGION", quietLogger())
	client := &outboxDispatch{issue: dispatch.Issue{Key: child, Status: "todo", HandedOver: true, Labels: []string{"legion"}}}
	row := leasedOutboxRow(t, pool, records, mustOutboxRow(t, child, record.HandOverStatusWrite("todo", "in_progress", root, 1), time.Now()))
	if err := (&outbox{pool: pool, records: records, dispatch: client, handlers: []intake.Handler{engine, admission}, log: quietLogger()}).execute(context.Background(), row); err != nil {
		t.Fatalf("consume already-todo hand-over: %v", err)
	}
	drainFixtureRank(t, pool, admission, client, engine, admission)
	var got *record.Issue
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		got, err = records.Issue(context.Background(), tx, child)
		return err
	}); err != nil {
		t.Fatalf("read child: %v", err)
	}
	if got.Tree != child || got.Generation != 2 || got.Phase != phase.Planning || got.Status != "in_progress" {
		t.Fatalf("already-todo hand-over child = %#v, want its own carried planning root", got)
	}
}

// A hand-over write Dispatch takes is consumed by the outbox at once, with the same intake.Handover
// fact the already-todo path applies, rather than only by the event the write makes. That event can
// be lost to a restart: a boot read records the sequence before the live event arrives, and the
// event then stops at the sequence fence. This holds for both writes a hand-over can make: the PATCH
// that adds the label to an unlabelled child, and the status write alone for a child a person
// already labelled, each on the issue's sequence. The fact is idempotent, so the event, when it does
// come, changes nothing more.
func TestAHandOverWriteIsConsumedWithoutWaitingForItsEvent(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                string
		shown               dispatch.Issue
		handOvers, statuses int
	}{
		{name: "unlabelled: the hand-over PATCH", shown: dispatch.Issue{Key: "LEGION-208", Status: "in_progress", LastSeq: 4}, handOvers: 1},
		{name: "already labelled: the hand-over's status write", shown: dispatch.Issue{Key: "LEGION-208", Status: "in_progress", Labels: []string{"legion"}, HandedOver: true, LastSeq: 4}, handOvers: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const root, child = "LEGION-207", "LEGION-208"
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			until := time.Now().Add(time.Hour)
			parent := root
			if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
				for _, put := range []error{
					records.PutIssue(context.Background(), tx, record.Issue{Key: root, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: root, Phase: phase.Done, Generation: 1, Status: "done", LingerUntil: &until}),
					records.PutIssue(context.Background(), tx, record.Issue{Key: child, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: child, Parent: &parent, Phase: phase.Planning, Generation: 1, Status: "in_progress", Rank: "B"}),
					records.PutHandover(context.Background(), tx, record.Handover{Issue: child, Tree: root, Generation: 1}),
				} {
					if put != nil {
						return put
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("seed hand-over: %v", err)
			}
			engine := workflow.New(records, workflow.Config{Project: "LEGION", Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps()}, quietLogger())
			admission := admit.New(records, engine, 1, "LEGION", quietLogger())
			client := &outboxDispatch{issue: tc.shown}
			row := leasedOutboxRow(t, pool, records, mustOutboxRow(t, child, record.HandOverStatusWrite("todo", "in_progress", root, 1), time.Now()))
			if err := (&outbox{pool: pool, records: records, dispatch: client, handlers: []intake.Handler{engine, admission}, log: quietLogger()}).execute(context.Background(), row); err != nil {
				t.Fatalf("write the hand-over: %v", err)
			}
			drainFixtureRank(t, pool, admission, client, engine, admission)
			if len(client.handOvers) != tc.handOvers || len(client.statuses) != tc.statuses {
				t.Fatalf("hand-over PATCHes %v and status writes %v, want %d and %d", client.handOvers, client.statuses, tc.handOvers, tc.statuses)
			}
			read := func() *record.Issue {
				t.Helper()
				var got *record.Issue
				if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
					var err error
					got, err = records.Issue(context.Background(), tx, child)
					return err
				}); err != nil {
					t.Fatalf("read child: %v", err)
				}
				return got
			}
			if got := read(); got.Tree != child || got.Generation != 2 || got.Phase != phase.Planning || got.Status != "in_progress" {
				t.Fatalf("child after its hand-over write = %#v, want its own carried planning root without waiting for the event", got)
			}
			// The write's own event, arriving afterward, changes nothing more.
			if _, err := intake.ApplyFact(context.Background(), pool, "dispatch", "handover-event", intake.DispatchIssue{
				Key: child, ResolvedRepo: "acme/widgets", Seq: 5, Type: "issue.updated", Status: "todo", Title: child, Parent: root, Rank: "B", HandedOver: true, DaemonActor: true,
			}, engine, admission); err != nil {
				t.Fatalf("apply the hand-over's event: %v", err)
			}
			drainFixtureRank(t, pool, admission, client, engine, admission)
			if got := read(); got.Tree != child || got.Generation != 2 || got.Phase != phase.Planning || got.Status != "in_progress" {
				t.Fatalf("child after the hand-over's event = %#v, want it unchanged", got)
			}
		})
	}
}

// A person's status move after the executor read the issue is caught by Dispatch's expected
// sequence under its row lock, on either hand-over write: the PATCH that adds the label, and the
// status write for a child a person already labelled. The outbox keeps the row for that transient
// conflict, then observes the person's status and drops the hand-over fence without overwriting it.
func TestAPersonMoveBetweenTheHandOverReadAndPatchStands(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		labels []string
	}{
		{name: "unlabelled: the hand-over PATCH"},
		{name: "already labelled: the hand-over's status write", labels: []string{"legion"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const root, child = "LEGION-207", "LEGION-208"
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			now := time.Now()
			until := now.Add(time.Hour)
			parent := root
			if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
				for _, put := range []error{
					records.PutIssue(context.Background(), tx, record.Issue{Key: root, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: root, Phase: phase.Done, Generation: 1, Status: "done", LingerUntil: &until}),
					records.PutIssue(context.Background(), tx, record.Issue{Key: child, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: child, Parent: &parent, Phase: phase.Testing, Generation: 1, Status: "testing", Rank: "B"}),
					records.PutHandover(context.Background(), tx, record.Handover{Issue: child, Tree: root, Generation: 1}),
				} {
					if put != nil {
						return put
					}
				}
				row, err := record.NewOutboxRow(child, record.HandOverStatusWrite("todo", "testing", root, 1), now)
				if err != nil {
					return err
				}
				return records.Enqueue(context.Background(), tx, row)
			}); err != nil {
				t.Fatalf("seed hand-over: %v", err)
			}
			client := &outboxDispatch{issue: dispatch.Issue{Key: child, Status: "testing", Labels: tc.labels, HandedOver: tc.labels != nil, LastSeq: 7}}
			client.handOverHook = func() error {
				client.issue.Status, client.issue.LastSeq = "backlog", 8
				return &dispatch.Error{Status: http.StatusConflict, Code: "ISSUE_CHANGED", Message: "issue changed"}
			}
			runner := &outbox{pool: pool, records: records, dispatchProject: "LEGION", dispatch: client, now: func() time.Time { return now }, log: quietLogger()}
			if err := runner.RunOnce(context.Background()); err != nil {
				t.Fatalf("the sequence conflict is retried, not a tick failure: %v", err)
			}
			if rows := outboxRows(t, pool); rows != 1 {
				t.Fatalf("rows after the sequence conflict = %d, want the hand-over retained", rows)
			}
			client.handOverHook = nil
			runner.now = func() time.Time { return now.Add(time.Minute) }
			if err := runner.RunOnce(context.Background()); err != nil {
				t.Fatalf("observe the person's move: %v", err)
			}
			if rows := outboxRows(t, pool); rows != 0 {
				t.Fatalf("rows after the person's move = %d, want the hand-over finished", rows)
			}
			if len(client.handOvers) != 1 || len(client.statuses) != 0 {
				t.Fatalf("hand-over writes %v and unconditional status writes %v, want the one conditional attempt alone", client.handOvers, client.statuses)
			}
			if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
				handover, err := records.Handover(context.Background(), tx, child)
				if err != nil || handover != nil {
					t.Fatalf("hand-over fence after the person move = %#v, %v, want none", handover, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A hand-over row only ever removes its own fence. A row from an earlier linger (a root that came
// back, then closed and lingered out again) still in the outbox meets the newer linger's fence on
// the same child. Whether Dispatch shows a person's move, or the newer fence is itself cancelled
// (its own row's to clear), the stale row finishes without deleting the newer fence.
func TestAStaleHandOverRowLeavesANewerLingersFence(t *testing.T) {
	t.Parallel()
	const root, child = "LEGION-207", "LEGION-208"
	for _, tc := range []struct {
		name      string
		shown     dispatch.Issue
		cancelled bool
	}{
		{name: "a person moved the child", shown: dispatch.Issue{Key: child, Status: "backlog"}},
		{name: "the newer fence is cancelled", shown: dispatch.Issue{Key: child, Status: "in_progress"}, cancelled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			until := time.Now().Add(time.Hour)
			parent := root
			if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
				for _, put := range []error{
					records.PutIssue(context.Background(), tx, record.Issue{Key: root, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: root, Phase: phase.Done, Generation: 2, Status: "done", LingerUntil: &until}),
					records.PutIssue(context.Background(), tx, record.Issue{Key: child, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: child, Parent: &parent, Phase: phase.Planning, Generation: 1, Status: "in_progress", Rank: "B"}),
					records.PutHandover(context.Background(), tx, record.Handover{Issue: child, Tree: root, Generation: 2}),
					func() error {
						if !tc.cancelled {
							return nil
						}
						return records.CancelTreeHandovers(context.Background(), tx, root, 2)
					}(),
				} {
					if put != nil {
						return put
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("seed the newer linger's fence: %v", err)
			}
			client := &outboxDispatch{issue: tc.shown}
			stale := leasedOutboxRow(t, pool, records, mustOutboxRow(t, child, record.HandOverStatusWrite("todo", "in_progress", root, 1), time.Now()))
			if err := (&outbox{pool: pool, records: records, dispatch: client, log: quietLogger()}).execute(context.Background(), stale); err != nil {
				t.Fatalf("execute the stale hand-over row: %v", err)
			}
			if len(client.handOvers) != 0 || len(client.statuses) != 0 {
				t.Fatalf("stale row wrote hand-overs %v and statuses %v, want none", client.handOvers, client.statuses)
			}
			if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
				fence, err := records.Handover(context.Background(), tx, child)
				if err != nil || fence == nil || fence.Generation != 2 || fence.Cancelled != tc.cancelled {
					t.Fatalf("newer linger's fence after the stale row = %#v, %v; want it left at generation 2 (cancelled %t)", fence, err, tc.cancelled)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A hand-over Dispatch refuses permanently (the child is gone from Dispatch) never lands, so no
// admission ever consumes its fence. The refused row is finished as any refused status write is,
// and its fence goes with it in the same transaction: left behind, the fence would name the child's
// own tree as its Sandbox's home for good, and the orphan sweep would keep that Sandbox forever.
func TestAPermanentlyRefusedHandOverDropsItsFence(t *testing.T) {
	t.Parallel()
	const root, child = "LEGION-207", "LEGION-208"
	ctx := context.Background()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	st, err := store.Open(ctx, pool.Config().ConnString())
	if err != nil {
		t.Fatalf("open the store: %v", err)
	}
	t.Cleanup(st.Close)
	until := time.Now().Add(time.Hour)
	parent := root
	if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		for _, put := range []error{
			records.PutIssue(ctx, tx, record.Issue{Key: root, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: root, Phase: phase.Done, Generation: 3, Status: "done", LingerUntil: &until}),
			records.PutIssue(ctx, tx, record.Issue{Key: child, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: root, Project: "LEGION", Title: child, Parent: &parent, Phase: phase.Implementing, Generation: 1, Status: "in_progress", Rank: "B"}),
			records.PutHandover(ctx, tx, record.Handover{Issue: child, Tree: root, Generation: 3}),
		} {
			if put != nil {
				return put
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed the hand-over: %v", err)
	}
	if home, err := st.IssueSandboxHome(ctx, "legion", child); err != nil || home != child {
		t.Fatalf("the child's Sandbox home while its hand-over is pending = %q, %v; want %s", home, err, child)
	}
	enqueueOutbox(t, pool, records, mustOutboxRow(t, child, record.HandOverStatusWrite("todo", "in_progress", root, 3), time.Now()))
	client := &outboxDispatch{issue: dispatch.Issue{Key: child, Status: "in_progress"}, handOverHook: func() error {
		return &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "issue not found"}
	}}
	runner := &outbox{pool: pool, records: records, dispatchProject: "LEGION", dispatch: client, now: time.Now, log: quietLogger()}
	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(client.handOvers) != 1 || outboxRows(t, pool) != 0 {
		t.Fatalf("hand-over writes %v, %d rows left; want the one refused write and its row finished", client.handOvers, outboxRows(t, pool))
	}
	if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		fence, err := records.Handover(ctx, tx, child)
		if err != nil || fence != nil {
			t.Fatalf("the fence after its refused hand-over = %#v, %v; want none", fence, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if home, err := st.IssueSandboxHome(ctx, "legion", child); err != nil || home == child {
		t.Fatalf("the child's Sandbox home after its refused hand-over = %q, %v; want it no longer its own tree", home, err)
	}
}

// A done write with a reason posts the reason on the issue before it writes the status, so the
// reason is there before the close, and no status is written until the message posts.
// The message is the row's own, under its marker, so a retry after a failed status write finds it
// and posts none.
func TestADoneWriteWithAReasonPostsItFirstAndOnce(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	row := leasedOutboxRow(t, pool, records, mustOutboxRow(t, "LEGION-208", record.OrdinaryStatusWrite("done", "in_progress", "Closed by its architect before its first phase: no change"), time.Now()))
	client := &outboxDispatch{issue: dispatch.Issue{Key: row.Issue, Status: "in_progress"}, postErr: errors.New("Dispatch refused the message")}
	runner := &outbox{pool: pool, records: records, dispatch: client}

	if err := runner.execute(context.Background(), row); err == nil || !strings.Contains(err.Error(), "refused the message") {
		t.Fatalf("first attempt = %v, want the message's failure", err)
	}
	if len(client.statuses) != 0 {
		t.Fatalf("status writes %v after the message failed, want none", client.statuses)
	}

	client.postErr, client.statusErr = nil, errors.New("Dispatch refused the status")
	if err := runner.execute(context.Background(), row); err == nil || !strings.Contains(err.Error(), "refused the status") {
		t.Fatalf("second attempt = %v, want the status write's failure", err)
	}
	posted := fmt.Sprintf("Closed by its architect before its first phase: no change\n\n<!-- legion-outbox:%d -->", row.ID)
	if len(client.messages) != 2 || client.messages[1] != posted {
		t.Fatalf("messages %q, want the reason under the row's marker", client.messages)
	}

	client.bodies, client.statusErr = []string{posted}, nil
	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("third attempt: %v", err)
	}
	if len(client.messages) != 2 || fmt.Sprint(client.statuses) != "[done done]" {
		t.Fatalf("messages %q, statuses %v; want no second post and the done write retried", client.messages, client.statuses)
	}
}

// A workflow move that nothing else on Dispatch explains, here a worker's backward move, carries
// its reason on an ordinary row (workflow's moveReason): the runner posts it on the issue, under
// the row's marker, before it moves the issue, as it does a done write's.
func TestAWorkflowMoveWithAReasonPostsItBeforeItMovesTheIssue(t *testing.T) {
	t.Parallel()
	reason := "Legion moved this issue from testing back to implementing at the tester's request: the fix does not cover the empty list."
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	row := leasedOutboxRow(t, pool, records, mustOutboxRow(t, "LEGION-208", record.OrdinaryStatusWrite("in_progress", "testing", reason), time.Now()))
	client := &outboxDispatch{issue: dispatch.Issue{Key: row.Issue, Status: "testing"}, postErr: errors.New("Dispatch refused the message")}
	runner := &outbox{pool: pool, records: records, dispatch: client}

	if err := runner.execute(context.Background(), row); err == nil || !strings.Contains(err.Error(), "refused the message") {
		t.Fatalf("first attempt = %v, want the message's failure", err)
	}
	if len(client.statuses) != 0 {
		t.Fatalf("status writes %v after the reason failed to post, want none: the reason goes on the issue first", client.statuses)
	}

	client.postErr = nil
	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("second attempt: %v", err)
	}
	if want := fmt.Sprintf("%s\n\n<!-- legion-outbox:%d -->", reason, row.ID); len(client.messages) != 2 || client.messages[1] != want {
		t.Fatalf("messages %q, want the reason posted again under the row's marker", client.messages)
	}
	if fmt.Sprint(client.statuses) != "[in_progress]" {
		t.Fatalf("statuses %v, want the one move to in_progress once its reason is on the issue", client.statuses)
	}
}

func TestOutboxMessagePostsItsMarkerAndReturnsReadFailure(t *testing.T) {
	t.Parallel()
	row := mustOutboxRow(t, "LEGION-208", record.MessagePost{Body: "Dispatch message."}, time.Now())
	row.ID = 55
	client := &outboxDispatch{}

	if err := (&outbox{dispatch: client}).execute(context.Background(), row); err != nil {
		t.Fatalf("execute message post: %v", err)
	}
	if got := client.messages; len(got) != 1 || got[0] != "Dispatch message.\n\n<!-- legion-outbox:55 -->" {
		t.Fatalf("messages = %#v, want marker-appended post", got)
	}

	client.messageReadErr = errors.New("event history unavailable")
	if err := (&outbox{dispatch: client}).execute(context.Background(), row); err == nil || !strings.Contains(err.Error(), "event history unavailable") {
		t.Fatalf("message read failure = %v, want event history failure", err)
	}
}

// artifactDispatch is outboxDispatch with the issue's documents: the slugs of those the artifact
// read answers (slugsErr in their place when set), each upload it took, and what an upload
// answers: uploadErr, or the slug filedAs names, or else the name, which it then lists as Dispatch
// would.
type artifactDispatch struct {
	*outboxDispatch
	slugs     []string
	slugsErr  error
	uploads   []record.MessageArtifact
	uploadErr error
	filedAs   string
}

func (d *artifactDispatch) Artifacts(context.Context, string) ([]dispatch.Artifact, error) {
	if d.slugsErr != nil {
		return nil, d.slugsErr
	}
	artifacts := make([]dispatch.Artifact, len(d.slugs))
	for i, slug := range d.slugs {
		artifacts[i] = dispatch.Artifact{Slug: slug}
	}
	return artifacts, nil
}
func (d *artifactDispatch) UploadArtifact(_ context.Context, _, name, content string) (string, error) {
	d.uploads = append(d.uploads, record.MessageArtifact{Name: name, Content: content})
	if d.uploadErr != nil {
		return "", d.uploadErr
	}
	slug := cmp.Or(d.filedAs, name)
	d.slugs = append(d.slugs, slug)
	return slug, nil
}

// rescueListRow is a message row whose body links its own document: the row an older daemon's
// rescue message queued, the one producer of MessagePost.Artifact a database can still hold.
func rescueListRow(t *testing.T) (record.OutboxRow, record.MessageArtifact) {
	t.Helper()
	document := record.MessageArtifact{Name: "rescue-pod-9d3f0c7a", Content: "```\nbranch: legion/LEGION-208-rescue\n```\n"}
	row := mustOutboxRow(t, "LEGION-208", record.MessagePost{Body: "The full list is in this document: dispatch://LEGION-208/artifact/rescue-pod-9d3f0c7a", Artifact: &document}, time.Now())
	row.ID = 61
	return row, document
}

// A message that links a document puts it on the issue before it posts, so the link never names
// a document that is not there. The upload is made only where the issue holds no document of
// that name: a row whose post failed after its upload runs again and posts, with no second
// version of the document, and a row whose document is already there uploads nothing.
func TestAMessagePutsItsDocumentOnTheIssueOnceBeforeItPosts(t *testing.T) {
	t.Parallel()
	row, document := rescueListRow(t)
	posted := "The full list is in this document: dispatch://LEGION-208/artifact/rescue-pod-9d3f0c7a\n\n<!-- legion-outbox:61 -->"

	client := &artifactDispatch{outboxDispatch: &outboxDispatch{postErr: &dispatch.Error{Status: http.StatusServiceUnavailable, Code: "UNAVAILABLE", Message: "Dispatch is down"}}}
	runner := &outbox{dispatch: client, log: quietLogger()}
	if err := runner.execute(context.Background(), row); err == nil || permanentRefusal(row, err) {
		t.Fatalf("a post Dispatch failed = %v, want a failure the row runs again on", err)
	}
	if !reflect.DeepEqual(client.uploads, []record.MessageArtifact{document}) {
		t.Fatalf("uploads = %+v, want the row's document once, before the post", client.uploads)
	}
	client.postErr = nil
	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("the row's second run: %v", err)
	}
	if len(client.uploads) != 1 {
		t.Fatalf("uploads = %d after the row ran again, want the one upload: a second would write the document a second version", len(client.uploads))
	}
	if want := []string{posted, posted}; !slices.Equal(client.messages, want) {
		t.Fatalf("posts = %q, want the failed post and the one that went through, each the body and its marker alone", client.messages)
	}

	there := &artifactDispatch{outboxDispatch: &outboxDispatch{}, slugs: []string{"plan-md", document.Name}}
	if err := (&outbox{dispatch: there, log: quietLogger()}).execute(context.Background(), row); err != nil {
		t.Fatalf("a row whose document is already there: %v", err)
	}
	if len(there.uploads) != 0 || !slices.Equal(there.messages, []string{posted}) {
		t.Fatalf("uploads %+v and posts %q, want no upload and the one post", there.uploads, there.messages)
	}
}

// A document Dispatch refuses the same way on every run costs the message nothing: the message is
// posted with one more sentence, which says Dispatch refused the full list and gives its status
// and code, and the refusal is logged. The message may be the issue's one word on what its
// document lists, so it always posts (dispatch://INFRA-2704).
func TestAMessageWhoseDocumentDispatchRefusesStillPostsAndSaysSo(t *testing.T) {
	t.Parallel()
	const line = "outbox Dispatch message's document refused by Dispatch; the message is posted and says so"
	row, _ := rescueListRow(t)
	for _, tc := range []struct {
		name     string
		client   *artifactDispatch
		uploaded int
	}{
		{name: "the upload refused", uploaded: 1, client: &artifactDispatch{outboxDispatch: &outboxDispatch{},
			uploadErr: &dispatch.Error{Status: http.StatusRequestEntityTooLarge, Code: "CAP_EXCEEDED", Message: "a markdown document is at most 1 MiB"}}},
		{name: "the read of the issue's documents refused", client: &artifactDispatch{outboxDispatch: &outboxDispatch{},
			slugsErr: &dispatch.Error{Status: http.StatusRequestEntityTooLarge, Code: "CAP_EXCEEDED", Message: "a markdown document is at most 1 MiB"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			runner := &outbox{dispatch: tc.client, log: slog.New(slog.NewJSONHandler(&logs, nil))}
			if err := runner.execute(context.Background(), row); err != nil {
				t.Fatalf("execute: %v, want the message posted", err)
			}
			want := "The full list is in this document: dispatch://LEGION-208/artifact/rescue-pod-9d3f0c7a\n\n" +
				"Dispatch refused the full list that this message links, with status 413 and code CAP_EXCEEDED.\n\n<!-- legion-outbox:61 -->"
			if !slices.Equal(tc.client.messages, []string{want}) || len(tc.client.uploads) != tc.uploaded {
				t.Fatalf("posts %q after %d uploads, want one post that says Dispatch refused the list, after %d", tc.client.messages, len(tc.client.uploads), tc.uploaded)
			}
			lines := loggedLines(t, logs.String(), line)
			if len(lines) != 1 || lines[0]["artifact"] != "rescue-pod-9d3f0c7a" || lines[0]["code"] != "CAP_EXCEEDED" {
				t.Fatalf("logged %v, want one line naming the document and Dispatch's code:\n%s", lines, logs.String())
			}
		})
	}
}

// An upload that fails for any reason but a refusal, and an upload Dispatch filed under another
// slug than the link names, fail the run: nothing is posted, and the row runs again rather than
// being finished refused.
func TestAMessageWhoseDocumentIsNotOnTheIssueIsLeftToRunAgain(t *testing.T) {
	t.Parallel()
	row, document := rescueListRow(t)
	for _, tc := range []struct {
		name   string
		client *artifactDispatch
		want   string
	}{
		{name: "Dispatch down", want: "Dispatch is down", client: &artifactDispatch{outboxDispatch: &outboxDispatch{},
			uploadErr: &dispatch.Error{Status: http.StatusServiceUnavailable, Code: "UNAVAILABLE", Message: "Dispatch is down"}}},
		{name: "no answer", want: "connection refused", client: &artifactDispatch{outboxDispatch: &outboxDispatch{},
			uploadErr: &dispatch.TransientError{Err: errors.New("dial tcp: connection refused")}}},
		{name: "a credential Dispatch did not take", want: "token expired", client: &artifactDispatch{outboxDispatch: &outboxDispatch{},
			slugsErr: &dispatch.Error{Status: http.StatusUnauthorized, Code: "UNAUTHORIZED", Message: "token expired"}}},
		{name: "filed under another slug", want: "filed it under rescue-pod-9d3f0c7a-2", client: &artifactDispatch{outboxDispatch: &outboxDispatch{},
			filedAs: "rescue-pod-9d3f0c7a-2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := (&outbox{dispatch: tc.client, log: quietLogger()}).execute(context.Background(), row)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), document.Name) {
				t.Fatalf("execute = %v, want a failure naming the document and %q", err, tc.want)
			}
			if permanentRefusal(row, err) {
				t.Fatalf("execute = %v is finished refused, want the row run again", err)
			}
			if len(tc.client.messages) != 0 {
				t.Fatalf("posts = %q, want none before the document is on the issue", tc.client.messages)
			}
		})
	}
}

// A Dispatch message post Dispatch refuses the same way on every attempt — one block of the body
// over Dispatch's own block bound — is finished refused with its architect's notice, as a refused
// status write is, rather than retried on a backoff for ever with nobody told. An outage is no
// refusal and still retries.
func TestAMessagePostDispatchRefusesIsFinishedAndItsArchitectTold(t *testing.T) {
	t.Parallel()
	row := mustOutboxRow(t, "LEGION-208", record.MessagePost{Body: "READY #42 at head\n\nthe rest of the packet"}, time.Now())
	refusal := &dispatch.Error{Status: http.StatusBadRequest, Code: "CAP_EXCEEDED",
		Message: "body block 2 (paragraph) is 1 characters over the 32000-character block limit (32001/32000)"}
	if !permanentRefusal(row, fmt.Errorf("post Dispatch message for LEGION-208: %w", refusal)) {
		t.Fatal("a CAP_EXCEEDED post is retried, want it finished refused")
	}
	outage := &dispatch.Error{Status: http.StatusServiceUnavailable, Code: "UNAVAILABLE", Message: "Dispatch is down"}
	if permanentRefusal(row, fmt.Errorf("post Dispatch message for LEGION-208: %w", outage)) {
		t.Fatal("a 503 post is finished refused, want it retried")
	}
	notice := messagePostRefused("LEGION-208", record.MessagePost{Body: "READY #42 at head\n\nthe rest of the packet"}, refusal)
	if notice.Kind != "message-refused" || notice.Role != claim.RoleArchitect ||
		!strings.Contains(notice.Reason, "LEGION-208") || !strings.Contains(notice.Reason, "READY #42 at head") ||
		strings.Contains(notice.Reason, "the rest of the packet") || !strings.Contains(notice.Reason, refusal.Error()) {
		t.Fatalf("the notice = %+v, want message-refused to the architect naming the issue, the first line alone and Dispatch's refusal", notice)
	}
}

// A done write posts its reason as a message before it writes the status, and Dispatch refuses a
// body past its own bounds on every attempt. The row finishes, and the status is written all the
// same: it is what the issue's lifecycle stands on, and the daemon's own record already reads
// done. The architect is told what Dispatch refused, that the status stands, and how the reason
// began, since the reason is on no issue and nothing else would say so.
func TestAStatusWriteWhoseReasonDispatchRefusesStillSetsTheStatusAndTellsTheArchitect(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	now := time.Now().UTC()
	const reason = "Closed by its architect before its first phase: the human decided no change.\nThe rest of the reason."
	enqueueOutbox(t, pool, records, mustOutboxRow(t, "LEGION-208",
		record.OrdinaryStatusWrite("done", "in_progress", reason), now))
	refusal := &dispatch.Error{Status: http.StatusBadRequest, Code: "CAP_EXCEEDED",
		Message: "body block 1 (paragraph) is 1 characters over the 32000-character block limit (32001/32000)"}
	client := &outboxDispatch{issue: dispatch.Issue{Key: "LEGION-208", Status: "in_progress"}, postErr: refusal}
	runner := &outbox{
		dispatchProject: "LEGION", log: quietLogger(),
		pool: pool, records: records, dispatch: client,
		now: func() time.Time { return now },
	}

	if err := runner.RunOnce(context.Background()); err != nil {
		t.Fatalf("run the outbox: %v", err)
	}

	if fmt.Sprint(client.statuses) != "[done]" {
		t.Fatalf("statuses written = %v, want done written though its reason was refused", client.statuses)
	}
	var kind string
	var payload []byte
	if err := pool.QueryRow(context.Background(), "select kind, payload from outbox where "+notStateRows).Scan(&kind, &payload); err != nil {
		t.Fatalf("read the row left behind: %v", err)
	}
	if kind != string(record.OutboxKindNotice) {
		t.Fatalf("the one row left is a %s row, want the status row finished and its architect's notice in its place", kind)
	}
	var notice record.Notice
	if err := json.Unmarshal(payload, &notice); err != nil {
		t.Fatalf("decode the notice: %v", err)
	}
	if notice.Kind != "message-refused" || notice.Role != claim.RoleArchitect ||
		!strings.Contains(notice.Reason, "The status done was set on the issue all the same") ||
		!strings.Contains(notice.Reason, "Closed by its architect before its first phase: the human decided no change.") ||
		strings.Contains(notice.Reason, "The rest of the reason.") ||
		!strings.Contains(notice.Reason, refusal.Error()) {
		t.Fatalf("the notice = %+v, want it naming the status it set, the reason's first line alone and Dispatch's refusal", notice)
	}
}

// The status Dispatch itself refuses is set by nothing: the issue keeps the status it has while
// the daemon's record reads the one the row wrote, and the architect is told that the two
// disagree from here on.
func TestAStatusWriteDispatchRefusesTellsTheArchitectTheStatusDidNotLand(t *testing.T) {
	t.Parallel()
	refusal := &dispatch.Error{Status: http.StatusBadRequest, Code: "INVALID_STATUS", Message: "no such status"}
	notice := statusWriteRefused("LEGION-208", record.OrdinaryStatusWrite("done", "", ""),
		fmt.Errorf("set Dispatch issue LEGION-208 to done: %w", refusal), statusWrites{})
	if notice.Kind != "message-refused" || notice.Role != claim.RoleArchitect ||
		!strings.Contains(notice.Reason, "The status done is not set, so the issue keeps the status it has") ||
		!strings.Contains(notice.Reason, "the daemon's own record reads done") {
		t.Fatalf("the notice = %+v, want it saying the status did not land and that the record disagrees", notice)
	}
	if strings.Contains(notice.Reason, "begins") {
		t.Fatalf("the notice = %+v, want no reason quoted for a write that carried none", notice)
	}
}

// A status Dispatch refuses for good after the reason beside it posted leaves the reason on the
// issue and the status unwritten, so the architect is told two things the other outcomes do not
// say: that the reason is there already, which nobody should post a second time, and that the
// issue keeps its old status while the daemon's record reads the new one, a disagreement no
// retry of the daemon's will settle.
func TestAStatusRefusedAfterItsReasonPostedTellsTheArchitectTheReasonStands(t *testing.T) {
	t.Parallel()
	const reason = "Closed by its architect before its first phase: the human decided no change."
	refusal := &dispatch.Error{Status: http.StatusNotFound, Code: "ISSUE_NOT_FOUND", Message: "no such issue"}
	notice := statusWriteRefused("LEGION-208", record.OrdinaryStatusWrite("done", "", reason),
		fmt.Errorf("set Dispatch issue LEGION-208 to done: %w", refusal), statusWrites{reason: true})
	if notice.Kind != "message-refused" || notice.Role != claim.RoleArchitect ||
		!strings.Contains(notice.Reason, "The status done is not set") ||
		!strings.Contains(notice.Reason, "the daemon's own record reads done") {
		t.Fatalf("the notice = %+v, want it saying the status did not land and that the record and Dispatch disagree", notice)
	}
	if !strings.Contains(notice.Reason, "is on the issue already") || strings.Contains(notice.Reason, "is on no issue") {
		t.Fatalf("the notice = %+v, want it saying the reason posted beside the status is on the issue", notice)
	}
}

// The status of a row whose reason Dispatch refused for good is written by the row itself, so
// Dispatch failing that write at that moment costs nothing: the failure is no refusal, the row
// goes back to the outbox on its backoff, and its next run posts the reason again (refused
// again), writes the status, and finishes the row with its architect's notice. Written once
// inside the finish, a 5xx at that moment would leave the issue at the status it had while the
// daemon's record read done, with nobody told.
func TestAStatusWriteRetriesUntilTheStatusLandsAfterItsReasonIsRefused(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	now := time.Now().UTC()
	const reason = "Closed by its architect before its first phase: the human decided no change."
	enqueueOutbox(t, pool, records, mustOutboxRow(t, "LEGION-208",
		record.OrdinaryStatusWrite("done", "in_progress", reason), now))
	refusal := &dispatch.Error{Status: http.StatusBadRequest, Code: "CAP_EXCEEDED",
		Message: "body block 1 (paragraph) is 1 characters over the 32000-character block limit (32001/32000)"}
	outage := &dispatch.Error{Status: http.StatusServiceUnavailable, Code: "UNAVAILABLE", Message: "Dispatch is down"}
	client := &outboxDispatch{issue: dispatch.Issue{Key: "LEGION-208", Status: "in_progress"}, postErr: refusal, statusErr: outage}
	runner := &outbox{
		dispatchProject: "LEGION", log: quietLogger(),
		pool: pool, records: records, dispatch: client,
		now: func() time.Time { return now },
	}

	if err := runner.RunOnce(context.Background()); err != nil {
		t.Fatalf("run the outbox: %v", err)
	}
	if fmt.Sprint(client.statuses) != "[done]" {
		t.Fatalf("statuses written = %v, want the one attempt the first run made", client.statuses)
	}
	var kind string
	var attempts int
	if err := pool.QueryRow(context.Background(), "select kind, attempts from outbox where "+notStateRows).Scan(&kind, &attempts); err != nil {
		t.Fatalf("read the row after the failed status write: %v", err)
	}
	if kind != string(record.OutboxKindDispatchStatus) || attempts != 1 {
		t.Fatalf("the one row is a %s row on attempt %d, want the status row back in the outbox after one attempt", kind, attempts)
	}

	// Dispatch takes the status on the row's next run, and the row finishes refused with the
	// architect's notice in its place: the status it set, and the reason that is on no issue.
	client.statusErr = nil
	now = now.Add(time.Hour)
	if err := runner.RunOnce(context.Background()); err != nil {
		t.Fatalf("run the outbox again: %v", err)
	}
	if fmt.Sprint(client.statuses) != "[done done]" {
		t.Fatalf("statuses written = %v, want the retry's write after the first attempt failed", client.statuses)
	}
	var payload []byte
	if err := pool.QueryRow(context.Background(), "select kind, payload from outbox where "+notStateRows).Scan(&kind, &payload); err != nil {
		t.Fatalf("read the row left behind: %v", err)
	}
	if kind != string(record.OutboxKindNotice) {
		t.Fatalf("the one row left is a %s row, want the status row finished and its architect's notice in its place", kind)
	}
	var notice record.Notice
	if err := json.Unmarshal(payload, &notice); err != nil {
		t.Fatalf("decode the notice: %v", err)
	}
	if !strings.Contains(notice.Reason, "The status done was set on the issue all the same") ||
		!strings.Contains(notice.Reason, refusal.Error()) {
		t.Fatalf("the notice = %+v, want it naming the status it set and Dispatch's refusal of the reason", notice)
	}
}

// A status write Dispatch takes and commits can still answer a failure — a timeout, a reset —
// and the row, which records nothing of itself until it finishes, retries. Its next run finds
// the issue already at the status it writes, so there is no second status write to make; the
// reason beside it is the write still outstanding, and the run that ends the row posts it. A run
// that returned at the status it found would finish the row as a write that went through, with
// the close reason on no issue and its architect never told.
func TestAStatusWriteWhoseAnswerWasLostStillTellsTheArchitectItsRefusedReason(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	now := time.Now().UTC()
	const reason = "Closed by its architect before its first phase: the human decided no change."
	enqueueOutbox(t, pool, records, mustOutboxRow(t, "LEGION-208",
		record.OrdinaryStatusWrite("done", "in_progress", reason), now))
	refusal := &dispatch.Error{Status: http.StatusBadRequest, Code: "CAP_EXCEEDED",
		Message: "body block 1 (paragraph) is 1 characters over the 32000-character block limit (32001/32000)"}
	lost := &dispatch.Error{Status: http.StatusServiceUnavailable, Code: "UNAVAILABLE", Message: "Dispatch is down"}
	// Dispatch takes the first run's status write (statusApplied) and answers the outage all the
	// same, so the row retries against an issue that already reads done.
	client := &outboxDispatch{issue: dispatch.Issue{Key: "LEGION-208", Status: "in_progress"},
		postErr: refusal, statusErr: lost, statusApplied: true}
	runner := &outbox{
		dispatchProject: "LEGION", log: quietLogger(),
		pool: pool, records: records, dispatch: client,
		now: func() time.Time { return now },
	}

	if err := runner.RunOnce(context.Background()); err != nil {
		t.Fatalf("run the outbox: %v", err)
	}
	if fmt.Sprint(client.statuses) != "[done]" || client.issue.Status != "done" {
		t.Fatalf("statuses written = %v and the issue reads %s; want the write Dispatch took before it answered the outage",
			client.statuses, client.issue.Status)
	}

	now = now.Add(time.Hour)
	if err := runner.RunOnce(context.Background()); err != nil {
		t.Fatalf("run the outbox again: %v", err)
	}
	if fmt.Sprint(client.statuses) != "[done]" {
		t.Fatalf("statuses written = %v, want no second write of the status Dispatch already holds", client.statuses)
	}
	if len(client.messages) != 2 {
		t.Fatalf("messages %q, want the reason attempted again on the run that ends the row", client.messages)
	}
	var kind string
	var payload []byte
	if err := pool.QueryRow(context.Background(), "select kind, payload from outbox where "+notStateRows).Scan(&kind, &payload); err != nil {
		t.Fatalf("read the row left behind: %v", err)
	}
	if kind != string(record.OutboxKindNotice) {
		t.Fatalf("the one row left is a %s row, want the status row finished and its architect's notice in its place", kind)
	}
	var notice record.Notice
	if err := json.Unmarshal(payload, &notice); err != nil {
		t.Fatalf("decode the notice: %v", err)
	}
	if notice.Kind != "message-refused" || notice.Role != claim.RoleArchitect ||
		!strings.Contains(notice.Reason, "The status done was set on the issue all the same") ||
		!strings.Contains(notice.Reason, reason) || !strings.Contains(notice.Reason, refusal.Error()) {
		t.Fatalf("the notice = %+v, want it naming the status that stands, the refused reason and Dispatch's refusal", notice)
	}
}

// A controller notice row goes to the role topic of the daemon's own project's controller, once
// the registered controller session holds that role live, and to no issue topic, under the row's
// own key, as the Notice it is.
func TestOutboxControllerNoticeGoesToTheControllersRoleTopicAlone(t *testing.T) {
	t.Parallel()
	row := mustOutboxRow(t, "LEGION-2", record.ControllerNotice{Kind: "held", Role: claim.RolePlanner, Phase: phase.Planning}, time.Now())
	row.ID = 57
	pool := isolatedOutboxPool(t)
	registerProjectControllerAs(t, pool.Config().ConnString(), "legion", "ses_controller")
	publisher := &outboxPublisher{}
	publisher.holds(legionController, "ses_controller")

	if err := (&outbox{project: "legion", dispatchProject: "LEGION", pool: pool, records: record.NewStore(), notices: publisher}).execute(context.Background(), row); err != nil {
		t.Fatalf("execute controller notice: %v", err)
	}
	if got := publisher.topics(); fmt.Sprint(got) != "["+controllerRoleTopic+"]" {
		t.Fatalf("controller notice topics = %v, want the controller's role topic alone", got)
	}
	if got := publisher.keys(); fmt.Sprint(got) != "[legion-outbox:57]" {
		t.Fatalf("controller notice keys = %v, want the row's own key", got)
	}
	if got, want := publisher.payloads()[0], (record.Notice{Kind: "held", Role: claim.RolePlanner, Phase: phase.Planning}); !reflect.DeepEqual(got, want) {
		t.Fatalf("controller notice payload = %+v, want the notice %+v", got, want)
	}
}

func TestOutboxNoticeReturnsPublisherFailure(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	putOutboxIssue(t, pool, records, record.Issue{Key: "LEGION-2", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-2", Title: "Root", Phase: phase.Planning, Generation: 1, Status: "in_progress"})
	row := leasedOutboxRow(t, pool, records, mustOutboxRow(t, "LEGION-2", record.Notice{Kind: "held", Role: claim.RolePlanner, Phase: phase.Planning}, time.Now()))
	publisher := &outboxPublisher{err: errors.New("listener unavailable")}
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())

	if err := (&outbox{pool: pool, dispatchProject: "LEGION", records: records, notices: publisher, supervisor: sup}).execute(context.Background(), row); err == nil || !strings.Contains(err.Error(), "listener unavailable") {
		t.Fatalf("notice failure = %v, want listener failure", err)
	}
}

// A role holder the listener calls unresponsive still holds the role: its session is past the live
// window and inside the gone horizon, so the message is kept and retried on the row's backoff
// rather than dropped as a message to a role nobody holds (dispatch://INFRA-392). The refusal comes
// from a listener answering as the real one does, since what the message's fate turns on is how
// that body is read.
func TestOutboxRoleMessageKeptForAnUnresponsiveHolder(t *testing.T) {
	t.Parallel()
	row := mustOutboxRow(t, "LEGION-2", record.RoleMessage{Role: "implementer", Body: "CI settled at head"}, time.Now())
	row.ID = 61
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"error":"role implementer holder ses_impl lapsed; claim retained","reason":"holder_lapsed",`+
			`"holder":"ses_impl","holder_state":"unresponsive","last_seen":1,"claim_released":false}`)
	}))
	defer server.Close()
	client := &outboxDispatch{}
	runner := &outbox{notices: notify.New(server.URL, ""), dispatch: client, now: func() time.Time { return time.Date(2026, 9, 25, 3, 4, 5, 0, time.UTC) }}

	if err := runner.execute(context.Background(), row); !errors.Is(err, notify.ErrHolderUnresponsive) {
		t.Fatalf("execute = %v, want the message kept for an unresponsive holder", err)
	}
	if len(client.messages) != 0 {
		t.Fatalf("Dispatch messages = %q, want none while the role's holder is only unresponsive", client.messages)
	}
}

// A role whose holder does not advertise the message's delivery mode (403 capability) refuses
// every attempt until another session holds the role, and the listener's own NATS grant denies
// every forward (403 with no reason) until an operator changes it, as a role with no holder does:
// the row is done either way, since the message reports a moment that has passed by then. A holder
// that did not confirm the message in time (504 receipt_timeout or delivery_failed) is retried.
func TestOutboxRoleMessageAnswersOfTheConfirmedPublishRoute(t *testing.T) {
	t.Parallel()
	row := mustOutboxRow(t, "LEGION-2", record.RoleMessage{Role: "implementer", Body: "CI settled at head"}, time.Now())
	row.ID = 59
	publisher := &outboxPublisher{err: fmt.Errorf(`publish notice to notifications.role.implementer: listener returned 403 Forbidden: {"reason":"capability","holder":"ses_impl"}: %w`,
		notify.ErrRefusedByHolder{Holder: "ses_impl"})}
	client := &outboxDispatch{}
	runner := &outbox{log: quietLogger(), notices: publisher, dispatch: client}

	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("execute a role message its holder refused: %v", err)
	}
	const denial = `envoy: the message bus denied the publish under this listener's own permissions: bus: NATS denied the publish to "notifications.agent.ses_impl"`
	publisher.err = fmt.Errorf(`publish notice to notifications.role.implementer: listener returned 403 Forbidden: {"error":%q}: %w`, denial, notify.ErrPublishDenied{Message: denial})
	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("execute a role message the listener was denied: %v", err)
	}
	for _, reason := range []string{notify.ReasonReceiptTimeout, notify.ReasonDeliveryFailed} {
		publisher.err = fmt.Errorf("publish notice to notifications.role.implementer: listener returned 504 Gateway Timeout: %w", notify.ErrNotDelivered{Reason: reason, Holder: "ses_impl"})
		var notDelivered notify.ErrNotDelivered
		if err := runner.execute(context.Background(), row); !errors.As(err, &notDelivered) || notDelivered.Reason != reason {
			t.Fatalf("a role message answered %s = %v, want the answer as a failure, retried", reason, err)
		}
	}
	if got := client.messages; len(got) != 0 {
		t.Fatalf("Dispatch messages = %q, want none: a role message posts nothing to the issue", got)
	}
}

// A role message only informs - of a CI settlement, a design gate's move, an approved round stuck
// on its merge state - so a role whose pod was released is told nothing and is not woken for it:
// the row ends before any publish. Published, it would meet the listener's answer for a role
// nobody holds, which raises the role's wake, and the pod would come back for a message the row
// had already dropped.
func TestOutboxRoleMessageToAReleasedRoleEndsWithoutAWake(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	publisher := &outboxPublisher{}
	runner, sup, pool := hookRunner(t, publisher)
	implementer := releasedClaim(t, sup, claim.RoleImplementer)
	token := mustClaimToken(t, "LEGION-208", claim.RoleImplementer)
	enqueueOutbox(t, pool, runner.records, mustOutboxRow(t, "LEGION-208",
		record.RoleMessage{Role: string(token), Body: "CI settled at head"}, time.Now().Add(-time.Minute)))

	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("drain the role message: %v", err)
	}

	if published := publisher.publishes(); len(published) != 0 {
		t.Fatalf("publishes = %#v, want none: the released role is not told", published)
	}
	if left := outboxRows(t, pool); left != 0 {
		t.Fatalf("outbox rows left = %d, want the message finished", left)
	}
	// The row ends without a wake as well as without a publish: a wake here would bring the pod
	// back for a message the row has already dropped.
	if held := implementer.Claim(); !held.Released() {
		t.Fatalf("the implementer is %s by %s, want it still released: the message is no wake", held.State, held.SuspendedBy)
	}
	if resumes := podResumes(t, pool, "LEGION-208"); resumes != 0 {
		t.Fatalf("recorded wakes = %d, want none: the message is no wake", resumes)
	}
}

// startedClaim creates role's claim on LEGION-208 as a launch that has not registered yet, so a
// start queued for it finds it and hands it its task: what the claim then holds is what the start
// delivered.
func startedClaim(t *testing.T, sup *supervisor, role claim.Role) *supervise.Machine {
	t.Helper()
	machine, _, err := sup.Create(context.Background(), supervise.Claim{Token: mustClaimToken(t, "LEGION-208", role), Project: "legion",
		Tree: "LEGION-208", Issue: "LEGION-208", Role: role, State: supervise.StateQueued}, "")
	if err != nil {
		t.Fatalf("create the %s's claim: %v", role, err)
	}
	return machine
}

// A role whose claim this daemon supervises and has not released is published to as before: the
// claim read stops only the message to a released pod.
func TestOutboxRoleMessageToAClaimNotReleasedIsPublished(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	publisher := &outboxPublisher{}
	runner, sup, pool := hookRunner(t, publisher)
	startedClaim(t, sup, claim.RoleImplementer)
	token := mustClaimToken(t, "LEGION-208", claim.RoleImplementer)
	enqueueOutbox(t, pool, runner.records, mustOutboxRow(t, "LEGION-208",
		record.RoleMessage{Role: string(token), Body: "CI settled at head"}, time.Now().Add(-time.Minute)))

	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("drain the role message: %v", err)
	}

	published := publisher.publishes()
	if len(published) != 1 || published[0].topic != notify.RoleTopicPrefix+string(token) || published[0].message != "CI settled at head" {
		t.Fatalf("publishes = %#v, want the one message to %s", published, notify.RoleTopicPrefix+string(token))
	}
	if left := outboxRows(t, pool); left != 0 {
		t.Fatalf("outbox rows left = %d, want the message finished", left)
	}
}

func TestOutboxGateSeedAppliesApprovedFactAndReturnsApprovalFailure(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	handler := &outboxFactHandler{}
	row := mustOutboxRow(t, "LEGION-208", record.GateSeed{ArtifactID: "artifact-208", Version: 3}, time.Now())
	version := new(int)
	*version = 3
	client := &outboxDispatch{approval: dispatch.Approval{State: "approved", LatestVersion: 3, Version: version, By: dispatch.Actor{Kind: "user", ID: "alice"}}}
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, dispatch: client, handlers: []intake.Handler{handler}, now: time.Now}

	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("execute gate seed: %v", err)
	}
	if got := handler.facts(); len(got) != 1 || got[0] != (intake.DispatchArtifact{Key: "LEGION-208", ArtifactID: "artifact-208", Kind: intake.DispatchArtifactApproved, Version: 3, Latest: 3,
		Actor: dispatch.Actor{Kind: "user", ID: "alice"}}) {
		t.Fatalf("gate facts = %#v, want approved artifact naming who approved it", got)
	}

	client.approvalErr = errors.New("Dispatch unavailable")
	if err := runner.execute(context.Background(), row); err == nil || !strings.Contains(err.Error(), "Dispatch unavailable") {
		t.Fatalf("gate seed failure = %v, want approval failure", err)
	}
}

// The seed reads the version Dispatch holds, which may be later than the one the architect
// registered: a later version it did not see is still the current one, as the shipped daemon
// raises the gate to Dispatch's latest version. Approved at that latest version, the gate opens
// there; approved only at an earlier one, the gate moves to the latest version and stays closed; a
// changes request on it closes the gate with its reason. A review carries its reviewer, and a bare
// version names nobody, since no person's review moved it.
func TestOutboxGateSeedRaisesTheGateToTheVersionDispatchHolds(t *testing.T) {
	t.Parallel()
	two, one, reason := 2, 1, "name the rollback path"
	bob := dispatch.Actor{Kind: "user", ID: "bob"}
	for _, tc := range []struct {
		name     string
		approval dispatch.Approval
		want     intake.DispatchArtifact
	}{
		{name: "approved at the later version", approval: dispatch.Approval{State: "approved", LatestVersion: 2, Version: &two, By: bob},
			want: intake.DispatchArtifact{Key: "LEGION-208", ArtifactID: "artifact-208", Kind: intake.DispatchArtifactApproved, Version: 2, Latest: 2, Actor: bob}},
		{name: "approved at the registered version only", approval: dispatch.Approval{State: "stale", LatestVersion: 2, Version: &one, By: bob},
			want: intake.DispatchArtifact{Key: "LEGION-208", ArtifactID: "artifact-208", Kind: intake.DispatchArtifactVersion, Version: 2, Latest: 2}},
		{name: "changes requested at the later version", approval: dispatch.Approval{State: "changes_requested", LatestVersion: 2, Version: &two, Reason: &reason, By: bob},
			want: intake.DispatchArtifact{Key: "LEGION-208", ArtifactID: "artifact-208", Kind: intake.DispatchArtifactChangesRequested, Version: 2, Latest: 2, Reason: reason, Actor: bob}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := isolatedOutboxPool(t)
			handler := &outboxFactHandler{}
			row := mustOutboxRow(t, "LEGION-208", record.GateSeed{ArtifactID: "artifact-208", Version: 1}, time.Now())
			runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: record.NewStore(), dispatch: &outboxDispatch{approval: tc.approval}, handlers: []intake.Handler{handler}, now: time.Now}
			if err := runner.execute(context.Background(), row); err != nil {
				t.Fatalf("execute gate seed: %v", err)
			}
			if got := handler.facts(); len(got) != 1 || got[0] != tc.want {
				t.Fatalf("gate facts = %#v, want %#v", got, tc.want)
			}
		})
	}
}

// The seed applies a changes request Dispatch shows on the version registered (or a later one),
// with its reason and the review's place in the issue's event log, so a request whose own event
// was lost still reaches the gate and its architect. The review's place names the fact, so a
// second seed of one version that reads a newer review is a fact of its own, and a seed that reads
// the same review again is not.
func TestOutboxGateSeedAppliesAChangesRequestWithItsMark(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	handler := &outboxFactHandler{}
	reason := "name the rollback path"
	reviewed := time.Date(2026, 10, 23, 17, 0, 0, 0, time.UTC)
	client := &outboxDispatch{approval: dispatch.Approval{State: "changes_requested", LatestVersion: 3, Version: new(3), Reason: &reason, At: reviewed, Seq: 9}}
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: record.NewStore(), dispatch: client, handlers: []intake.Handler{handler}, now: time.Now}
	seed := func() {
		t.Helper()
		if err := runner.execute(context.Background(), mustOutboxRow(t, "LEGION-208", record.GateSeed{ArtifactID: "artifact-208", Version: 3}, time.Now())); err != nil {
			t.Fatalf("execute gate seed: %v", err)
		}
	}
	seed()
	seed()
	first := intake.DispatchArtifact{Key: "LEGION-208", ArtifactID: "artifact-208", Kind: intake.DispatchArtifactChangesRequested, Version: 3, Latest: 3, Reason: reason,
		Mark: record.EventMark{Seq: 9, At: reviewed}}
	if got := handler.facts(); len(got) != 1 || got[0] != first {
		t.Fatalf("gate facts after two seeds of one review = %#v, want the changes request once: %#v", got, first)
	}
	client.approval.Seq, client.approval.At = 12, reviewed.Add(time.Minute)
	seed()
	if got := handler.facts(); len(got) != 2 || got[1].(intake.DispatchArtifact).Mark.Seq != 12 {
		t.Fatalf("gate facts after a seed that read a newer review = %#v, want that review as a second fact", got)
	}
}

// A gate recorded above every version Dispatch holds for its document (a daemon that registered
// the caller's version unchecked could record one) is reset by the next gate seed that reads
// Dispatch below it, the seed a registration of the real version queues at the gate's version, and
// the review the seed read there applies: approved, the gate opens at Dispatch's version; changes
// requested, it stays closed there with the request told. Left above, every review of the real
// latest version would be dropped as a review of an older one.
func TestTheGateSeedResetsAGateAboveTheVersionDispatchHolds(t *testing.T) {
	t.Parallel()
	reason := "name the rollback path"
	for _, tc := range []struct {
		name     string
		approval dispatch.Approval
		open     bool
		told     int
	}{
		{name: "approved at Dispatch's version", approval: dispatch.Approval{State: "approved", LatestVersion: 4, Version: new(4), Seq: 9}, open: true},
		{name: "changes requested at Dispatch's version", approval: dispatch.Approval{State: "changes_requested", LatestVersion: 4, Version: new(4), Reason: &reason, Seq: 9}, told: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			ctx := context.Background()
			putOutboxIssue(t, pool, records, record.Issue{Key: "LEGION-208", Tree: "LEGION-208", Project: "LEGION", Title: "root", Phase: phase.Planning, Generation: 1,
				Status: "in_progress", Rank: "U", HandedOver: true, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets"})
			if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
				return records.PutGate(ctx, tx, record.DesignGate{Issue: "LEGION-208", ArtifactID: "artifact-208", LatestVersion: 7})
			}); err != nil {
				t.Fatalf("seed the gate above Dispatch's version: %v", err)
			}
			engine := workflow.New(records, workflow.Config{Project: "LEGION", Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps()}, quietLogger())
			runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, dispatch: &outboxDispatch{approval: tc.approval},
				handlers: []intake.Handler{engine}, now: time.Now}
			if err := runner.execute(ctx, mustOutboxRow(t, "LEGION-208", record.GateSeed{ArtifactID: "artifact-208", Version: 7, Generation: 1}, time.Now())); err != nil {
				t.Fatalf("execute gate seed: %v", err)
			}
			var gate *record.DesignGate
			if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
				gates, err := records.GatesOf(ctx, tx, "LEGION-208")
				gate = record.SpecGate(gates)
				return err
			}); err != nil || gate == nil {
				t.Fatalf("read the gate: %#v, %v", gate, err)
			}
			open := gate.ApprovedVersion != nil && *gate.ApprovedVersion == gate.LatestVersion
			if gate.LatestVersion != 4 || open != tc.open {
				t.Fatalf("gate after the seed = %#v, want it at Dispatch's version 4 with open=%t", gate, tc.open)
			}
			var told int
			if err := pool.QueryRow(ctx, `select count(*) from outbox where kind = 'notice' and issue = 'LEGION-208' and payload->>'kind' = 'design-changes-requested'`).Scan(&told); err != nil || told != tc.told {
				t.Fatalf("design-changes-requested notices = %d, %v; want %d", told, err, tc.told)
			}
		})
	}
}

func TestOutboxLingerAppliesExpirationAndReturnsHandlerFailure(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	handler := &outboxFactHandler{}
	row := mustOutboxRow(t, "LEGION-208", record.LingerClose{Generation: 7}, time.Now())
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", handlers: []intake.Handler{handler}}

	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("execute linger close: %v", err)
	}
	if got := handler.facts(); len(got) != 1 || got[0] != (intake.LingerExpired{Issue: "LEGION-208", Generation: 7}) {
		t.Fatalf("linger facts = %#v, want expiration", got)
	}

	runner.handlers = []intake.Handler{&outboxFactHandler{err: errors.New("record unavailable")}}
	failingRow := mustOutboxRow(t, "LEGION-208", record.LingerClose{Generation: 8}, time.Now())
	if err := runner.execute(context.Background(), failingRow); err == nil || !strings.Contains(err.Error(), "record unavailable") {
		t.Fatalf("linger failure = %v, want handler failure", err)
	}
}

func TestOutboxWorkspaceRemovalUsesDeterministicLocationAndReturnsFailure(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	// A workspace removal is the expiry of the tree's linger, so the tree lingers when it runs.
	until := time.Now().Add(-time.Minute)
	issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Done, Generation: 2, Status: "done", LingerUntil: &until}
	putOutboxIssue(t, pool, records, issue)
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
	row := mustOutboxRow(t, issue.Key, record.WorkspaceRemove{Linger: issue.Generation}, time.Now())
	var removed workspace.Workspace
	var runner *outbox
	runner = &outbox{
		dispatchProject: "LEGION",
		pool:            pool, records: records, supervisor: sup, project: "legion", log: quietLogger(),
		stateDir: t.TempDir(),
		remove: func(_ context.Context, got workspace.Workspace, store sync.Locker) error {
			removed = got
			// The removal is handed its repository's store lock, the one its provisions are, not
			// held: workspace.Remove takes it, and lets it go before it deletes the workspace's files.
			shared, release := runner.provisions.stores.take(got.Clone)
			if store != sync.Locker(shared) {
				release()
				t.Errorf("the removal was handed store lock %p, want its repository's %p", store, shared)
			} else if !takenFree(lockBeside(shared, release)) {
				t.Error("the removal was handed its repository's store lock held, want it free for workspace.Remove to take")
			}
			return nil
		},
	}

	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("execute workspace removal: %v", err)
	}
	if want, _ := workspace.Location(runner.stateDir, ghrepo.MustParse(issue.Repo), row.Issue); removed != want {
		t.Fatalf("removed workspace = %#v, want %#v", removed, want)
	}

	runner.remove = func(context.Context, workspace.Workspace, sync.Locker) error { return errors.New("remove failed") }
	if err := runner.execute(context.Background(), row); err == nil || !strings.Contains(err.Error(), "remove failed") {
		t.Fatalf("workspace removal failure = %v, want remove failure", err)
	}
}

func TestOutboxSuperviseStartsResumesSuspendsStopsAndDeduplicatesDelivery(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Planning, Generation: 1, Status: "in_progress"}
	putOutboxIssue(t, pool, records, issue)
	sup, runtime := newOutboxSupervisor(t, "legion", t.TempDir())
	provisioned := 0
	runner := &outbox{log: quietLogger(),
		dispatchProject: "LEGION",
		pool:            pool, records: records, supervisor: sup, trees: outboxTreeStore(t, pool, issue.Tree), tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
			provisioned++
			return workspace.Workspace{Dir: t.TempDir(), Bookmark: "legion/LEGION-208"}, nil
		},
	}
	row := mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "start", Tree: issue.Tree, Role: claim.RolePlanner, Task: "Plan it.", Generation: issue.Generation}, time.Now())
	row.ID = 57

	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("start claim: %v", err)
	}
	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("repeat start delivery: %v", err)
	}
	token, err := claim.NewToken("legion", issue.Key, claim.RolePlanner)
	if err != nil {
		t.Fatalf("claim token: %v", err)
	}
	machine, found := sup.Machine(token)
	if !found {
		t.Fatal("supervisor has no created planner claim")
	}
	if got := machine.Claim(); got.State != supervise.StateLaunching || got.Pending == nil || got.Pending.ID != "outbox:57" || provisioned != 1 || len(runtime.CallsOf("Spawn")) != 1 {
		t.Fatalf("started claim = %+v, provisions=%d spawns=%d", got, provisioned, len(runtime.CallsOf("Spawn")))
	}
	if err := machine.Handle(context.Background(), supervise.RequestRegister{Claim: token, Generation: 1, Session: "ses-plan", SessionFile: "/tmp/plan.jsonl"}); err != nil {
		t.Fatalf("register planner: %v", err)
	}
	if err := machine.Handle(context.Background(), supervise.RequestReady{Claim: token, Generation: 1, Session: "ses-plan"}); err != nil {
		t.Fatalf("ready planner: %v", err)
	}
	if err := runner.execute(context.Background(), mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "suspend", Tree: issue.Tree, Role: claim.RolePlanner, Generation: issue.Generation}, time.Now())); err != nil {
		t.Fatalf("suspend planner: %v", err)
	}
	if got := machine.Claim().State; got != supervise.StateSuspended {
		t.Fatalf("claim state after suspend = %s, want suspended", got)
	}
	if err := runner.execute(context.Background(), mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "start", Tree: issue.Tree, Role: claim.RolePlanner, Generation: issue.Generation}, time.Now())); err != nil {
		t.Fatalf("resume planner: %v", err)
	}
	if len(runtime.CallsOf("Resume")) != 1 {
		t.Fatalf("resume calls = %d, want one", len(runtime.CallsOf("Resume")))
	}
	// A tree's close is the expiry of its linger.
	until := time.Now().Add(-time.Minute)
	issue.Phase, issue.Status, issue.LingerUntil = phase.Done, "done", &until
	putOutboxIssue(t, pool, records, issue)
	if err := runner.execute(context.Background(), mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "tree_close", Tree: issue.Tree, Role: claim.RolePlanner, Generation: issue.Generation, Linger: issue.Generation}, time.Now())); err != nil {
		t.Fatalf("close the planner's tree: %v", err)
	}
	if got := machine.Claim().State; got != supervise.StateRetired {
		t.Fatalf("claim state after its tree's close = %s, want retired", got)
	}
}

// The stop of a task stops the process of the step it ran with the session kept (workflow's
// stopTask holds the issue, then writes the op step_stop): the executor suspends the claim as a
// suspend row does, with the daemon as the source, so the session stays, the runtime's process is
// suspended once, and an idle release that reaches the claim afterwards cannot take the
// suspension over, since a release ranks below the daemon (supervise's suspendedAgain). The
// suspend row is the twin: one body serves both ops.
func TestAStepStopSuspendsTheClaimAsTheDaemonAndKeepsItsSession(t *testing.T) {
	t.Parallel()
	for _, op := range []record.SuperviseOp{"step_stop", "suspend"} {
		t.Run(string(op), func(t *testing.T) {
			ctx := context.Background()
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Testing, Generation: 1, Status: "testing"}
			putOutboxIssue(t, pool, records, issue)
			sup, rt := newOutboxSupervisor(t, "legion", t.TempDir())
			runner := &outbox{log: quietLogger(), dispatchProject: "LEGION",
				pool: pool, records: records, supervisor: sup, trees: outboxTreeStore(t, pool, issue.Tree), tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
				provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
					return workspace.Workspace{Dir: t.TempDir(), Bookmark: "legion/LEGION-208"}, nil
				},
			}
			start := mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "start", Tree: issue.Tree, Role: claim.RoleTester, Task: "Test it.", Generation: issue.Generation}, time.Now())
			start.ID = 57
			if err := runner.execute(ctx, start); err != nil {
				t.Fatalf("start the tester: %v", err)
			}
			token, err := claim.NewToken("legion", issue.Key, claim.RoleTester)
			if err != nil {
				t.Fatal(err)
			}
			machine, found := sup.Machine(token)
			if !found {
				t.Fatal("the supervisor has no tester claim")
			}
			if err := machine.Handle(ctx, supervise.RequestRegister{Claim: token, Generation: 1, Session: "ses-test", SessionFile: "/tmp/test.jsonl"}); err != nil {
				t.Fatalf("register the tester: %v", err)
			}
			if err := machine.Handle(ctx, supervise.RequestReady{Claim: token, Generation: 1, Session: "ses-test"}); err != nil {
				t.Fatalf("ready the tester: %v", err)
			}
			// The stop holds the issue before it stops the step, in the fact's transaction.
			issue.Phase, issue.Hold = phase.Held, &record.Hold{From: phase.Testing, Reason: record.HoldTaskStopped}
			putOutboxIssue(t, pool, records, issue)
			stop := mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: op, Tree: issue.Tree, Role: claim.RoleTester, Generation: issue.Generation,
				Reason: "task a of LEGION-208 was stopped by its owner"}, time.Now())
			stop.ID = 58
			if err := runner.execute(ctx, stop); err != nil {
				t.Fatalf("run the %s row: %v", op, err)
			}
			if got := machine.Claim(); got.State != supervise.StateSuspended || got.SuspendedBy != supervise.SuspendedByDaemon ||
				got.Session != "ses-test" || got.SessionFile != "/tmp/test.jsonl" || len(rt.CallsOf("Suspend")) != 1 {
				t.Fatalf("after the %s row the tester is %s by %q on %q (%q) after %d suspensions, want suspended once by the daemon with its session kept",
					op, got.State, got.SuspendedBy, got.Session, got.SessionFile, len(rt.CallsOf("Suspend")))
			}
			if err := machine.Handle(ctx, supervise.RequestSuspend{Claim: token, Reason: "the pod is idle", By: supervise.SuspendedByReleased}); err != nil {
				t.Fatalf("an idle release of the stopped tester: %v", err)
			}
			if got := machine.Claim(); got.State != supervise.StateSuspended || got.SuspendedBy != supervise.SuspendedByDaemon || got.Session != "ses-test" {
				t.Fatalf("after an idle release the tester is %s by %q on %q, want the daemon's suspension kept with its session", got.State, got.SuspendedBy, got.Session)
			}
		})
	}
}

// A start queued before its tree closed, backing off, reaches its claim after the close's suspend.
// Linger holds the member where it stood, so the start finishes without resuming the worker, and
// records no start, so the close's suspend still applies if it runs later. Once re-admission ends
// the linger, the same start resumes the worker.
func TestAStartOnALingeringTreeResumesNothing(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	ctx := context.Background()
	until := time.Now().Add(time.Hour)
	root := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "root", Phase: phase.Done, Generation: 1, Status: "done", Rank: "U", LingerUntil: &until}
	putOutboxIssue(t, pool, records, root)
	parent := root.Key
	child := record.Issue{Key: "LEGION-209", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: root.Key, Parent: &parent, Title: "child", Phase: phase.Testing, Generation: 1, Status: "testing", Rank: "V"}
	putOutboxIssue(t, pool, records, child)
	sup, rt := newOutboxSupervisor(t, "legion", t.TempDir())
	token, err := claim.NewToken("legion", child.Key, claim.RoleTester)
	if err != nil {
		t.Fatal(err)
	}
	machine, _, err := sup.Create(ctx, supervise.Claim{Token: token, Project: "legion", Tree: root.Key, Issue: child.Key, Role: claim.RoleTester, Generation: 1,
		State: supervise.StateSuspended, SuspendedBy: supervise.SuspendedByDaemon, Session: "ses_tester", SessionFile: "/sessions/tester.jsonl"}, "")
	if err != nil {
		t.Fatal(err)
	}
	runner := &outbox{pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(), log: quietLogger(), now: time.Now}
	start := mustOutboxRow(t, child.Key, record.SuperviseRequest{Op: "start", Tree: root.Key, Role: claim.RoleTester, Generation: 1, Phase: phase.Testing, Task: "Carry on testing."}, time.Now())
	start.ID = 57

	if err := runner.execute(ctx, start); err != nil {
		t.Fatalf("start on the lingering tree = %v, want finished without acting", err)
	}
	if got := machine.Claim(); got.State != supervise.StateSuspended || got.LastStartRow != 0 || len(rt.CallsOf("Resume")) != 0 {
		t.Fatalf("tester after a start on the lingering tree = %s with last start %d and %d resumes, want suspended, no start recorded, none",
			got.State, got.LastStartRow, len(rt.CallsOf("Resume")))
	}
	root.LingerUntil = nil
	putOutboxIssue(t, pool, records, root)
	if err := runner.execute(ctx, start); err != nil {
		t.Fatalf("start once the tree runs again: %v", err)
	}
	if got := machine.Claim(); got.LastStartRow != 57 || len(rt.CallsOf("Resume")) != 1 {
		t.Fatalf("tester once the tree runs again = %s with last start %d and %d resumes, want resumed by row 57", got.State, got.LastStartRow, len(rt.CallsOf("Resume")))
	}
}

// The architect's retry of a held phase enqueues a start for the claim that failed. The executor
// relaunches it; before, it went straight to the delivery, which a failed claim refuses, and the row
// retried forever while the issue sat in its phase with no worker.
func TestOutboxStartRelaunchesAFailedClaim(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Implementing, Generation: 1, Status: "in_progress"}
	putOutboxIssue(t, pool, records, issue)
	sup, runtime := newOutboxSupervisor(t, "legion", t.TempDir())
	token, err := claim.NewToken("legion", issue.Key, claim.RoleImplementer)
	if err != nil {
		t.Fatalf("claim token: %v", err)
	}
	machine, _, err := sup.Create(context.Background(), supervise.Claim{
		Token: token, Project: "legion", Tree: issue.Tree, Issue: issue.Key, Role: claim.RoleImplementer, State: supervise.StateQueued,
	}, "")
	if err != nil {
		t.Fatalf("create implementer claim: %v", err)
	}
	runtime.ScriptSpawn(fake.SpawnResult{Err: errors.New("pane launch failed")}, fake.SpawnResult{Err: errors.New("pane launch failed")})
	_ = machine.Handle(context.Background(), supervise.RequestSpawn{Claim: token})
	if got := machine.Claim().State; got != supervise.StateFailed {
		t.Fatalf("claim state = %s, want failed", got)
	}
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir()}
	row := mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "start", Tree: issue.Tree, Role: claim.RoleImplementer, Task: "Continue. Reason: retry held phase.", Generation: issue.Generation}, time.Now())
	row.ID = 91

	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("start the failed claim: %v", err)
	}
	if got := machine.Claim(); got.State != supervise.StateLaunching || got.Budgets != (supervise.Budgets{}) || got.Pending == nil || got.Pending.ID != "outbox:91" {
		t.Fatalf("retried claim = %+v, want launching with fresh budgets and the retry task pending", got)
	}
}

// A claim that holds its phase's task when a re-admitted tree's promotion starts it (its launches
// failed, the tree's close retired it, or it never got past queued) is given that task once it is
// ready. The promotion's start carries the phase's resume task, which is not delivered as well,
// whichever of the start and the close's queued suspend runs first: one prompt, not two.
func TestAResumeStartGivesAClaimHoldingThePhasesTaskThatTaskOnce(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		hold func(t *testing.T, machine *supervise.Machine, token claim.Token, rt *fake.Runtime)
	}{
		{name: "failed", hold: failTheClaim},
		{name: "retired by the tree's close", hold: func(t *testing.T, machine *supervise.Machine, token claim.Token, rt *fake.Runtime) {
			failTheClaim(t, machine, token, rt)
			if err := machine.Handle(context.Background(), supervise.RequestTreeClose{Claim: token}); err != nil {
				t.Fatalf("close the failed claim's tree: %v", err)
			}
		}},
		{name: "booting", hold: func(*testing.T, *supervise.Machine, claim.Token, *fake.Runtime) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			ctx := context.Background()
			issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Testing, Generation: 1, Status: "testing"}
			putOutboxIssue(t, pool, records, issue)
			sup, rt := newOutboxSupervisor(t, "legion", t.TempDir())
			token, err := claim.NewToken("legion", issue.Key, claim.RoleTester)
			if err != nil {
				t.Fatal(err)
			}
			machine, _, err := sup.Create(ctx, supervise.Claim{Token: token, Project: "legion", Tree: issue.Tree, Issue: issue.Key, Role: claim.RoleTester, State: supervise.StateQueued}, "")
			if err != nil {
				t.Fatal(err)
			}
			if err := machine.Handle(ctx, supervise.RequestDeliver{Claim: token, Task: "Test it.", ID: "outbox:40", Phase: phase.Testing, Generation: 1}); err != nil {
				t.Fatalf("queue the tester's task: %v", err)
			}
			tc.hold(t, machine, token, rt)
			if got := machine.Claim().Pending; got == nil || got.ID != "outbox:40" {
				t.Fatalf("tester's pending task = %+v, want it holding outbox:40", got)
			}
			runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
				provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
					return workspace.Workspace{Dir: t.TempDir(), Bookmark: "legion/LEGION-208"}, nil
				},
			}
			suspend := mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "suspend", Tree: issue.Tree, Role: claim.RoleTester, Generation: 1}, time.Now())
			suspend.ID = 60
			start := mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "start", Tree: issue.Tree, Role: claim.RoleTester, Generation: 1, Phase: phase.Testing,
				Task: "Carry on testing.", ResumeTask: true}, time.Now())
			start.ID = 92

			// The close's suspend may run first: it finishes without acting on a claim that runs
			// nothing, and a booting claim refuses it until its agent registers.
			_ = runner.execute(ctx, suspend)
			if err := runner.execute(ctx, start); err != nil {
				t.Fatalf("resume start = %v, want it finished with the held task left to go", err)
			}
			if err := runner.execute(ctx, suspend); err != nil {
				t.Fatalf("the close's suspend after the start = %v, want it finished as superseded", err)
			}
			if got := machine.Claim(); got.State != supervise.StateLaunching || got.Pending == nil || got.Pending.ID != "outbox:40" || got.Pending.Task != "Test it." {
				t.Fatalf("tester after the resume start = %s holding %+v, want launching holding outbox:40 alone", got.State, got.Pending)
			}
		})
	}
}

// failTheClaim fails a queued claim's launches until it is failed.
func failTheClaim(t *testing.T, machine *supervise.Machine, token claim.Token, rt *fake.Runtime) {
	t.Helper()
	rt.ScriptSpawn(fake.SpawnResult{Err: errors.New("pane launch failed")}, fake.SpawnResult{Err: errors.New("pane launch failed")})
	_ = machine.Handle(context.Background(), supervise.RequestSpawn{Claim: token})
	if got := machine.Claim().State; got != supervise.StateFailed {
		t.Fatalf("tester after its launches failed = %s, want failed", got)
	}
}

// A resume start holds back its task only for a held task the claim will still work: one of the
// same generation and phase, not yet confirmed or confirmed in the turn the claim is working. A
// held task of an earlier phase or generation is not the phase's task, and a confirmed task on a
// launch whose outcome was uncertain is over (its relaunch retires it). In each of those the start
// tries to deliver its own task, and its row is retried until the claim can take it.
func TestAResumeStartDeliversItsTaskUnlessTheClaimHoldsTheOneItResumes(t *testing.T) {
	t.Parallel()
	confirmed := time.Now().Add(-time.Minute)
	for _, tc := range []struct {
		name  string
		claim supervise.Claim
	}{
		{name: "a held task of an earlier phase", claim: supervise.Claim{State: supervise.StateQueued,
			Pending: &supervise.Delivery{ID: "outbox:30", Task: "Implement it.", Generation: 1, Phase: phase.Implementing}}},
		{name: "a held task of an earlier generation", claim: supervise.Claim{State: supervise.StateQueued,
			Pending: &supervise.Delivery{ID: "outbox:30", Task: "Run the retro.", Generation: 0, Phase: phase.Retro}}},
		{name: "a confirmed task on an uncertain launch", claim: supervise.Claim{State: supervise.StateLaunchUncertain, Session: "ses_impl", SessionFile: "/sessions/impl.jsonl",
			Pending: &supervise.Delivery{ID: "outbox:30", Task: "Run the retro.", Generation: 1, Phase: phase.Retro, ConfirmedAt: confirmed}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			ctx := context.Background()
			issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Retro, Generation: 1, Status: "retro"}
			putOutboxIssue(t, pool, records, issue)
			sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
			token, err := claim.NewToken("legion", issue.Key, claim.RoleImplementer)
			if err != nil {
				t.Fatal(err)
			}
			held := tc.claim
			held.Token, held.Project, held.Tree, held.Issue, held.Role = token, "legion", issue.Tree, issue.Key, claim.RoleImplementer
			if _, _, err := sup.Create(ctx, held, ""); err != nil {
				t.Fatal(err)
			}
			runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir()}
			start := mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "start", Tree: issue.Tree, Role: claim.RoleImplementer, Generation: 1, Phase: phase.Retro,
				Task: "Carry on the retro.", ResumeTask: true}, time.Now())
			start.ID = 92

			if err := runner.execute(ctx, start); err == nil || !strings.Contains(err.Error(), "deliver to claim") {
				t.Fatalf("resume start = %v, want it to deliver its own task and be retried until the claim takes it", err)
			}
		})
	}
}

// A death in a turn takes the task back unconfirmed and marked interrupted, for the relaunch to
// send behind the sentence saying so; one that keeps dying is held (failed) with that task. When a
// re-admitted tree's promotion then starts the claim, its resume task is the same work, so the
// start delivers nothing more: the claim, relaunched, holds the interrupted task alone.
func TestAResumeStartMeetingATaskADeathTookBackDeliversNothingMore(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		state supervise.ClaimState
	}{
		{name: "relaunching after the death", state: supervise.StateLaunching},
		{name: "held after deaths kept coming", state: supervise.StateFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			ctx := context.Background()
			issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Implementing, Generation: 2, Status: "in_progress"}
			putOutboxIssue(t, pool, records, issue)
			sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
			token, err := claim.NewToken("legion", issue.Key, claim.RoleImplementer)
			if err != nil {
				t.Fatal(err)
			}
			interrupted := supervise.Delivery{ID: "interrupted-task", Task: "Implement it.", Phase: phase.Implementing, Generation: issue.Generation,
				QueuedAt: time.Now(), DeliveredAt: time.Now(), Interrupted: true}
			held := supervise.Claim{Token: token, Project: "legion", Tree: issue.Tree, Issue: issue.Key, Role: claim.RoleImplementer, State: tc.state,
				Generation: 3, Session: "ses-impl", SessionFile: "/tmp/impl.jsonl", Pending: &interrupted}
			if tc.state == supervise.StateFailed {
				held.Budgets = supervise.Budgets{Deaths: 3}
			}
			machine, _, err := sup.Create(ctx, held, "")
			if err != nil {
				t.Fatal(err)
			}
			runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir()}
			start := mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "start", Tree: issue.Tree, Role: claim.RoleImplementer, Generation: issue.Generation, Phase: phase.Implementing,
				Task: "Carry on implementing.", ResumeTask: true}, time.Now())
			start.ID = 92

			if err := runner.execute(ctx, start); err != nil {
				t.Fatalf("resume start = %v, want it finished with the interrupted task left to go", err)
			}
			if got := machine.Claim(); got.State != supervise.StateLaunching || got.Pending == nil || got.Pending.ID != interrupted.ID || !got.Pending.Interrupted {
				t.Fatalf("implementer after the resume start = %s holding %+v, want launching with the interrupted task alone", got.State, got.Pending)
			}
		})
	}
}

// A resume start holds back its task for a confirmed task of its generation and phase while the
// claim is working that task's turn: the claim is doing the work the resume task asks for.
func TestAResumeStartHoldsBackItsTaskForTheTurnTheClaimIsWorking(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	ctx := context.Background()
	issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Retro, Generation: 1, Status: "retro"}
	putOutboxIssue(t, pool, records, issue)
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
	token, err := claim.NewToken("legion", issue.Key, claim.RoleImplementer)
	if err != nil {
		t.Fatal(err)
	}
	machine, _, err := sup.Create(ctx, supervise.Claim{Token: token, Project: "legion", Tree: issue.Tree, Issue: issue.Key, Role: claim.RoleImplementer,
		State: supervise.StateWorking, Session: "ses_impl", SessionFile: "/sessions/impl.jsonl",
		Pending: &supervise.Delivery{ID: "outbox:30", Task: "Run the retro.", Generation: 1, Phase: phase.Retro, ConfirmedAt: time.Now().Add(-time.Minute)}}, "")
	if err != nil {
		t.Fatal(err)
	}
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir()}
	start := mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "start", Tree: issue.Tree, Role: claim.RoleImplementer, Generation: 1, Phase: phase.Retro,
		Task: "Carry on the retro.", ResumeTask: true}, time.Now())
	start.ID = 92

	if err := runner.execute(ctx, start); err != nil {
		t.Fatalf("resume start = %v, want it finished with the working turn's task left alone", err)
	}
	if got := machine.Claim(); got.State != supervise.StateWorking || got.Pending == nil || got.Pending.ID != "outbox:30" {
		t.Fatalf("implementer after the resume start = %s holding %+v, want working on outbox:30", got.State, got.Pending)
	}
}

// A tree's close and its workspace removal belong to the linger they expired. A row still backing
// off when re-admission ends the linger (a release the runtime refused) finishes without acting:
// it neither retires the claim the tree's new run relaunched, with the task it holds, nor removes
// the workspace that run works in.
func TestALingerExpiryRowAfterReadmissionActsOnNothing(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	ctx := context.Background()
	issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Testing, Generation: 1, Status: "testing"}
	putOutboxIssue(t, pool, records, issue)
	sup, rt := newOutboxSupervisor(t, "legion", t.TempDir())
	removals := 0
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup, trees: outboxTreeStore(t, pool, issue.Tree), tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
			return workspace.Workspace{Dir: t.TempDir(), Bookmark: "legion/LEGION-208"}, nil
		},
		remove: func(context.Context, workspace.Workspace, sync.Locker) error { removals++; return nil },
	}
	if err := runner.execute(ctx, mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "start", Tree: issue.Tree, Role: claim.RoleTester, Generation: 1, Phase: phase.Testing,
		Task: "Carry on testing.", ResumeTask: true}, time.Now())); err != nil {
		t.Fatalf("the new run's start: %v", err)
	}
	token, err := claim.NewToken("legion", issue.Key, claim.RoleTester)
	if err != nil {
		t.Fatal(err)
	}
	machine, _ := sup.Machine(token)

	if err := runner.execute(ctx, mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "tree_close", Tree: issue.Tree, Role: claim.RoleTester, Generation: 1, Linger: 1}, time.Now())); err != nil {
		t.Fatalf("the late tree close = %v, want it finished without acting", err)
	}
	if got := machine.Claim(); got.State != supervise.StateLaunching || got.Pending == nil || len(rt.CallsOf("Release")) != 0 {
		t.Fatalf("tester after the late tree close = %s holding %+v with %d releases, want launching with its task, none", got.State, got.Pending, len(rt.CallsOf("Release")))
	}
	if err := runner.execute(ctx, mustOutboxRow(t, issue.Key, record.WorkspaceRemove{Linger: 1}, time.Now())); err != nil {
		t.Fatalf("the late workspace removal = %v, want it finished without acting", err)
	}
	if removals != 0 {
		t.Fatalf("workspace removals after re-admission = %d, want none", removals)
	}
}

// A child keeps its generation across re-admission, so a linger's expiry rows name the root
// generation whose linger they expire. When the re-admitted tree is closed again, a row the first
// linger's expiry wrote, still backing off, acts on nothing in the second linger: it neither
// retires the relaunched worker nor removes its workspace. The second linger's own rows do.
func TestAnEarlierLingersRowsActOnNothingInALaterLinger(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	ctx := context.Background()
	until := time.Now().Add(2 * time.Hour)
	root := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "root", Phase: phase.Done, Generation: 4, Status: "done", Rank: "U", LingerUntil: &until}
	putOutboxIssue(t, pool, records, root)
	parent := root.Key
	child := record.Issue{Key: "LEGION-209", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: root.Key, Parent: &parent, Title: "child", Phase: phase.Testing, Generation: 1, Status: "testing", Rank: "V"}
	putOutboxIssue(t, pool, records, child)
	sup, rt := newOutboxSupervisor(t, "legion", t.TempDir())
	token, err := claim.NewToken("legion", child.Key, claim.RoleTester)
	if err != nil {
		t.Fatal(err)
	}
	machine, _, err := sup.Create(ctx, supervise.Claim{Token: token, Project: "legion", Tree: root.Key, Issue: child.Key, Role: claim.RoleTester, State: supervise.StateQueued}, "")
	if err != nil {
		t.Fatal(err)
	}
	removals := 0
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup, trees: outboxTreeStore(t, pool, root.Key), tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		remove: func(context.Context, workspace.Workspace, sync.Locker) error { removals++; return nil },
	}
	closeOf := func(linger uint64) record.OutboxRow {
		return mustOutboxRow(t, child.Key, record.SuperviseRequest{Op: "tree_close", Tree: root.Key, Role: claim.RoleTester, Generation: child.Generation, Linger: linger}, time.Now())
	}
	removalOf := func(linger uint64) record.OutboxRow {
		return mustOutboxRow(t, child.Key, record.WorkspaceRemove{Linger: linger}, time.Now())
	}

	for _, row := range []record.OutboxRow{closeOf(3), removalOf(3)} {
		if err := runner.execute(ctx, row); err != nil {
			t.Fatalf("the first linger's %s row in the second linger = %v, want it finished without acting", row.Kind, err)
		}
	}
	if got := machine.Claim().State; got != supervise.StateQueued || removals != 0 || len(rt.CallsOf("Release")) != 0 {
		t.Fatalf("after the first linger's rows: tester %s, %d removals, %d releases; want it untouched", got, removals, len(rt.CallsOf("Release")))
	}
	for _, row := range []record.OutboxRow{closeOf(4), removalOf(4)} {
		if err := runner.execute(ctx, row); err != nil {
			t.Fatalf("the second linger's %s row: %v", row.Kind, err)
		}
	}
	if got := machine.Claim().State; got != supervise.StateRetired || removals != 1 {
		t.Fatalf("after the second linger's rows: tester %s, %d removals; want retired and the workspace removed", got, removals)
	}
}

// A queued root that never ran joins the live tree it is made a child of. A workspace removal its
// own former tree's linger queued, still backing off, names that tree, and finishes without acting
// even when its new tree lingers at the same root generation: the adopted work goes on in its
// workspace. A removal its new tree's linger queued removes it.
func TestAWorkspaceRemovalOfATreeTheIssueLeftActsOnNothing(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	ctx := context.Background()
	until := time.Now().Add(2 * time.Hour)
	root := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "root", Phase: phase.Done, Generation: 4, Status: "done", Rank: "U", LingerUntil: &until}
	putOutboxIssue(t, pool, records, root)
	parent := root.Key
	adopted := record.Issue{Key: "LEGION-209", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: root.Key, Parent: &parent, Title: "adopted", Phase: phase.Planning, Generation: 5, Status: "in_progress", Rank: "V"}
	putOutboxIssue(t, pool, records, adopted)
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
	removals := 0
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup, trees: outboxTreeStore(t, pool, root.Key), tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		remove: func(context.Context, workspace.Workspace, sync.Locker) error { removals++; return nil },
	}

	if err := runner.execute(ctx, mustOutboxRow(t, adopted.Key, record.WorkspaceRemove{Linger: root.Generation, Tree: adopted.Key}, time.Now())); err != nil {
		t.Fatalf("the former tree's removal = %v, want it finished without acting", err)
	}
	if removals != 0 {
		t.Fatalf("workspace removals after the former tree's row = %d, want none", removals)
	}
	if err := runner.execute(ctx, mustOutboxRow(t, adopted.Key, record.WorkspaceRemove{Linger: root.Generation, Tree: root.Key}, time.Now())); err != nil {
		t.Fatalf("the new tree's removal: %v", err)
	}
	if removals != 1 {
		t.Fatalf("workspace removals after the new tree's row = %d, want the workspace removed", removals)
	}
}

// A linger's workspace removal waits until the close has retired every claim of the issue. A
// worker whose release the runtime refused still runs in that workspace. The close reserved the
// tree's cleanup before its release failed, so the tree's re-admission waits for that cleanup: the
// removal of the ended linger then finishes without acting, and the retried close retires the
// worker and confirms the cleanup, after which the tree's next run relaunches the retired worker
// and provisions its workspace again.
func TestAWorkspaceIsRemovedOnlyOnceTheCloseRetiredEveryClaim(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	ctx := context.Background()
	until := time.Now().Add(-time.Minute)
	root := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "root", Phase: phase.Done, Generation: 3, Status: "done", Rank: "U", LingerUntil: &until}
	putOutboxIssue(t, pool, records, root)
	parent := root.Key
	child := record.Issue{Key: "LEGION-209", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: root.Key, Parent: &parent, Title: "child", Phase: phase.Testing, Generation: 1, Status: "testing", Rank: "V"}
	putOutboxIssue(t, pool, records, child)
	sup, rt := newOutboxSupervisor(t, "legion", t.TempDir())
	token, err := claim.NewToken("legion", child.Key, claim.RoleTester)
	if err != nil {
		t.Fatal(err)
	}
	machine, _, err := sup.Create(ctx, supervise.Claim{Token: token, Project: "legion", Tree: root.Key, Issue: child.Key, Role: claim.RoleTester, State: supervise.StateQueued}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := machine.Handle(ctx, supervise.RequestSpawn{Claim: token}); err != nil {
		t.Fatalf("launch the tester: %v", err)
	}
	rt.FailReleaseOf(token, errors.New("the pane did not exit"))
	removals := 0
	trees := outboxTreeStore(t, pool, root.Key)
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup, trees: trees, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		remove: func(context.Context, workspace.Workspace, sync.Locker) error { removals++; return nil },
	}
	closeRow := mustOutboxRow(t, child.Key, record.SuperviseRequest{Op: "tree_close", Tree: root.Key, Role: claim.RoleTester, Generation: 1, Linger: 3}, time.Now())
	removal := mustOutboxRow(t, child.Key, record.WorkspaceRemove{Linger: 3}, time.Now())

	if err := runner.execute(ctx, closeRow); err == nil {
		t.Fatal("the close with the release refused = nil, want the refusal so the row retries")
	}
	if err := runner.execute(ctx, removal); err == nil || removals != 0 {
		t.Fatalf("the removal with the tester still %s = %v after %d removals, want it waiting for the close", machine.Claim().State, err, removals)
	}
	root.Generation, root.Phase, root.Status, root.LingerUntil = 4, phase.Admitted, "in_progress", nil
	putOutboxIssue(t, pool, records, root)
	if _, err := trees.OpenTreeLifecycle(ctx, "legion", root.Key, treelifecycle.AuthorityWorkflow); !errors.Is(err, treelifecycle.ErrCleanupReserved) {
		t.Fatalf("re-admission while the close's cleanup is reserved = %v, want the reservation's wait", err)
	}
	if err := runner.execute(ctx, removal); err != nil || removals != 0 {
		t.Fatalf("the ended linger's removal = %v after %d removals, want it finished without acting", err, removals)
	}
	rt.FailReleaseOf(token, nil)
	if err := runner.execute(ctx, closeRow); err != nil {
		t.Fatalf("the reserved close retried after re-admission: %v", err)
	}
	if got := machine.Claim().State; got != supervise.StateRetired {
		t.Fatalf("tester after the reserved close's retry = %s, want retired", got)
	}
	if opened, err := trees.OpenTreeLifecycle(ctx, "legion", root.Key, treelifecycle.AuthorityWorkflow); err != nil || opened.Epoch != 2 {
		t.Fatalf("re-admission once the cleanup confirmed = %+v, %v; want the tree's epoch 2", opened, err)
	}
}

// The architect's retry of a held phase writes a start carrying the retry task. The relaunched
// claim still holds the task it was started with, so the retry task waits behind it and its row
// is retried until that task's turn is over. That turn can finish the phase: the implementer
// completes, the transition starts the tester, and the implementer stays live, idle once its turn
// ends. The waiting start was written for a phase the issue has left, and it neither relaunches the
// implementer nor hands it that phase, which would have it push to the pull request its tester is
// testing.
func TestOutboxRetryStartForAPhaseTheIssueLeftRelaunchesNothing(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	ctx := context.Background()
	issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Held, Hold: &record.Hold{From: phase.Implementing}, Generation: 1, Status: "in_progress"}
	putOutboxIssue(t, pool, records, issue)
	if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		return records.PutPullRequest(ctx, tx, record.PullRequest{Issue: issue.Key, Repo: "acme/widgets", Number: 114, Branch: "legion/LEGION-208", HeadSHA: "f8f30933", Failing: []string{}, State: record.PullRequestOpen})
	}); err != nil {
		t.Fatalf("put the pull request: %v", err)
	}
	sup, rt := newOutboxSupervisor(t, "legion", t.TempDir())
	token, err := claim.NewToken("legion", issue.Key, claim.RoleImplementer)
	if err != nil {
		t.Fatalf("claim token: %v", err)
	}
	// The held implementer: its launch budget spent, its session kept, and the task it was started
	// with still pending.
	machine, _, err := sup.Create(ctx, supervise.Claim{
		Token: token, Project: "legion", Tree: issue.Tree, Issue: issue.Key, Role: claim.RoleImplementer, State: supervise.StateFailed,
		Generation: 3, Session: "ses-impl", SessionFile: "/tmp/impl.jsonl",
		Pending: &supervise.Delivery{ID: "outbox:60", Task: "Continue Workflow. Issue: LEGION-208. Phase: implementing.", QueuedAt: time.Now()},
	}, "")
	if err != nil {
		t.Fatalf("create the held implementer: %v", err)
	}
	conn := fake.NewConn()
	sup.deps.Conns.(*fake.Conns).Register(token, conn)
	engine := workflow.New(records, workflow.Config{Project: "legion", Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps()}, quietLogger())
	clock := time.Now().Add(time.Minute)
	runner := &outbox{
		dispatchProject: "LEGION",
		pool:            pool, records: records, supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		dispatch: &outboxDispatch{issue: dispatch.Issue{Key: issue.Key, Status: "in_progress"}}, notices: &outboxPublisher{},
		handlers: []intake.Handler{engine}, now: func() time.Time { return clock }, log: quietLogger(),
		provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
			return workspace.Workspace{Dir: t.TempDir(), Bookmark: "legion/LEGION-208"}, nil
		},
	}

	// The architect retries the held phase, and the outbox relaunches the implementer's session.
	// The retry puts the issue back at work, so admission's own pass gives it the slot its worker
	// needs (holdSlot); without it the start carrying the retry task would wait in the outbox for
	// one and never be the row this test watches being retried.
	if _, err := intake.ApplyFact(ctx, pool, "api", "retry:LEGION-208", intake.RetryOrEscalate{Issue: issue.Key, Decision: intake.RetryDecision}, engine); err != nil {
		t.Fatalf("apply the retry: %v", err)
	}
	holdSlot(t, pool, issue.Key)
	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("run the retry's start: %v", err)
	}
	if got := machine.Claim().State; got != supervise.StateLaunching {
		t.Fatalf("the retried implementer is %s, want launching", got)
	}

	// The relaunched implementer works the task it is handed and completes the phase within that
	// turn; the issue moves to testing.
	generation := machine.Claim().Generation
	for _, ev := range []supervise.Event{
		supervise.StreamHello{Claim: token, Generation: generation},
		supervise.RequestRegister{Claim: token, Generation: generation, Session: "ses-impl", SessionFile: "/tmp/impl.jsonl"},
		supervise.RequestReady{Claim: token, Generation: generation, Session: "ses-impl"},
	} {
		if err := machine.Handle(ctx, ev); err != nil {
			t.Fatalf("handle %T: %v", ev, err)
		}
	}
	testwait.Eventually(t, "the relaunched implementer's task to be acknowledged", func() bool {
		p := machine.Claim().Pending
		return p != nil && !p.DeliveredAt.IsZero()
	})
	if err := machine.Handle(ctx, supervise.StreamTurnStart{Claim: token}); err != nil {
		t.Fatalf("start the turn: %v", err)
	}
	result, err := intake.ApplyFact(ctx, pool, "api", "handoff:LEGION-208:implementer:implementing", intake.HandoffComplete{Generation: 1, Issue: issue.Key, Role: claim.RoleImplementer, Claim: token, Commit: "952c3514", HandoffRecord: "implement-1", HandoffVersion: 1}, engine)
	if err != nil || result.Refusal != nil {
		t.Fatalf("complete implementing = %+v, %v", result.Refusal, err)
	}
	endTurn(ctx, t, machine, token)
	implementerLaunches := func() int {
		n := 0
		for _, call := range rt.Calls() {
			if (call.Method == "Spawn" || call.Method == "Resume") && call.Spec.Claim == token {
				n++
			}
		}
		return n
	}
	launches, suspends := implementerLaunches(), len(rt.CallsOf("Suspend"))
	prompts := len(conn.Prompts())

	// The transition's effects run first — the tester is started, and the implementer stays live —
	// and then every row still waiting comes due.
	clock = time.Now().Add(10 * time.Second)
	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("run the transition's effects: %v", err)
	}
	if got := machine.Claim().State; got != supervise.StateIdle {
		t.Fatalf("after the move to testing the implementer is %s, want idle on its process", got)
	}
	clock = time.Now().Add(time.Hour)
	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("run the waiting rows: %v", err)
	}

	got := machine.Claim()
	stopped := len(rt.CallsOf("Suspend")) - suspends
	if relaunched := implementerLaunches() - launches; relaunched != 0 || got.State != supervise.StateIdle || stopped != 0 {
		t.Fatalf("after its phase ended the implementer was launched %d more times, suspended %d times, and is %s, want no launch, no stop, and idle",
			relaunched, stopped, got.State)
	}
	if got.Pending != nil || len(conn.Prompts()) != prompts {
		t.Fatalf("after its phase ended the implementer holds %+v and was prompted %d more times, want no task", got.Pending, len(conn.Prompts())-prompts)
	}
	if remaining := outboxRows(t, pool); remaining != 0 {
		t.Fatalf("outbox rows left = %d, want the start written for the left phase finished, not retried", remaining)
	}
}

// A task handed to a claim waits as its pending delivery until a turn confirms it. An agent that
// refuses the prompt after acknowledging it — it was already in the turn a human's steer started —
// has the delivery taken back, and it can finish the phase inside that turn. The worker stays live,
// so when that turn ends the task is still pending on a claim that can be prompted: it was queued
// for a phase the issue has left, so it is dropped rather than sent (PhaseHolds), and the claim's
// next start, for the issue's next phase or round, hands the live worker the new start's own task
// rather than the finished phase's — for the next round, or for retro once the architect accepts
// the approved head, never "Phase: implementing" again — without relaunching it.
func TestAResidentWorkerIsHandedItsNewPhaseNotATaskLeftPendingFromTheLast(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		review intake.PullRequestReview
		accept bool
		want   string
	}{
		{name: "approved, accepted into retro", review: intake.PullRequestReview{State: "APPROVED"}, accept: true, want: "Phase: retro."},
		{name: "changes requested into the next round", review: intake.PullRequestReview{State: "CHANGES_REQUESTED", Body: "scripted changes requested, round 3"}, want: "round 3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			ctx := context.Background()
			issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Reviewing, Generation: 1, Status: "needs_review"}
			putOutboxIssue(t, pool, records, issue)
			// Seed a slot so the starts in reviewing, implementing and testing can be claimed.
			// In the approval case the effective review writes a live binding, so workflow.StartOrOwe
			// marks the retro start for a slot (record.SlotRule.KeepsSlotAt). The slot seeded here
			// also lets that marked start be claimed.
			holdSlot(t, pool, issue.Key)
			// The head is spelled as GitHub spells one, since a review the review App submits
			// decides a round only when its Legion footer names the pull request's head
			// (workflow's refusesRound).
			const head = "16973163c4b8a90d2e5f1736a8b0c4d9e2f51637"
			if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
				// The settlement is the head's own, which the approval reads nothing of; GitHub's
				// merge state for it is clean, which an approval of it advances on.
				return records.PutPullRequest(ctx, tx, record.PullRequest{Issue: issue.Key, Repo: "acme/widgets", Number: 118, Branch: "legion/LEGION-208", HeadSHA: head, CheckedHead: head, Failing: []string{}, State: record.PullRequestOpen,
					Mergeability: record.MergeabilityMergeable, MergeState: record.MergeStateClean})
			}); err != nil {
				t.Fatalf("put the pull request: %v", err)
			}
			// The reviewer's claim, which the daemon started it on, under the token it names the
			// claim by, holding the session its agent registered, which the review's footer names
			// (workflow's ReviewerSession): its completion arrives after its own review has moved
			// the issue, and is recorded on its row (workflow's leftItsPhase).
			const reviewerClaim = "legion-legion-legion-208-reviewer"
			seedReviewerSession(t, pool, "LEGION", "LEGION-208", "ses-reviewer")
			if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
				return records.PutPhase(ctx, tx, record.PhaseRow{Issue: issue.Key, Role: claim.RoleReviewer, Claim: reviewerClaim, Entry: 1, EntryTask: "review this change"})
			}); err != nil {
				t.Fatal(err)
			}
			sup, rt := newOutboxSupervisor(t, "legion", t.TempDir())
			sup.deps.PhaseHolds = (&workflowRuntime{pool: pool, records: records}).phaseHolds // exactly what the daemon wires
			const reviewApp = "legion-reviewer[bot]"
			engine := workflow.New(records, workflow.Config{Project: "legion", Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps(), ReviewRoundCap: 10, ReviewAppLogin: reviewApp}, quietLogger())
			clock := time.Now()
			runner := &outbox{
				dispatchProject: "LEGION",
				pool:            pool, records: records, supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
				dispatch: &outboxDispatch{issue: dispatch.Issue{Key: issue.Key, Status: "needs_review"}}, notices: &outboxPublisher{},
				handlers: []intake.Handler{engine}, now: func() time.Time { return clock }, log: quietLogger(),
				provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
					return workspace.Workspace{Dir: t.TempDir(), Bookmark: "legion/LEGION-208"}, nil
				},
			}
			apply := func(id string, fact intake.Fact) {
				t.Helper()
				result, err := intake.ApplyFact(ctx, pool, "api", id, fact, engine)
				if err != nil || result.Refusal != nil {
					t.Fatalf("apply %s = %+v, %v", id, result.Refusal, err)
				}
			}
			due := func(what string) {
				t.Helper()
				clock = clock.Add(time.Hour)
				if err := runner.RunOnce(ctx); err != nil {
					t.Fatalf("run %s: %v", what, err)
				}
			}
			implementer, err := claim.NewToken("legion", issue.Key, claim.RoleImplementer)
			if err != nil {
				t.Fatalf("implementer claim token: %v", err)
			}
			tester, err := claim.NewToken("legion", issue.Key, claim.RoleTester)
			if err != nil {
				t.Fatalf("tester claim token: %v", err)
			}
			conn := fake.NewConn()
			sup.deps.Conns.(*fake.Conns).Register(implementer, conn)

			// The reviewer asks for round 2, and the implementer starts on its task.
			apply("review:round-2", intake.PullRequestReview{Repo: "acme/widgets", Number: 118, State: "CHANGES_REQUESTED", CommitID: head, HeadSHA: head, Author: reviewApp,
				Body: "scripted changes requested, round 2" + legionFooter("ses-reviewer", head)})
			// The review itself ended the round; the reviewer's completion follows it, recorded on
			// the reviewer's own row with the issue already in implementing.
			apply("handoff:reviewer:reviewing:1", intake.HandoffComplete{Generation: 1, Issue: issue.Key, Role: claim.RoleReviewer,
				Claim: reviewerClaim, HandoffRecord: "review-round-1", HandoffVersion: 1})
			due("the round-2 start")
			machine, found := sup.Machine(implementer)
			if !found {
				t.Fatal("the round-2 start created no implementer claim")
			}
			ready := func() {
				t.Helper()
				generation := machine.Claim().Generation
				for _, ev := range []supervise.Event{
					supervise.StreamHello{Claim: implementer, Generation: generation},
					supervise.RequestRegister{Claim: implementer, Generation: generation, Session: "ses-impl", SessionFile: "/tmp/impl.jsonl"},
					supervise.RequestReady{Claim: implementer, Generation: generation, Session: "ses-impl"},
				} {
					if err := machine.Handle(ctx, ev); err != nil {
						t.Fatalf("handle %T: %v", ev, err)
					}
				}
			}
			ready()
			testwait.Eventually(t, "the round-2 task to be acknowledged", func() bool {
				p := machine.Claim().Pending
				return p != nil && !p.DeliveredAt.IsZero()
			})

			// The agent is already in the turn a human's steer started: that turn confirms the task,
			// and the agent then refuses the acknowledged prompt, which takes the task back.
			if err := machine.Handle(ctx, supervise.StreamTurnStart{Claim: implementer}); err != nil {
				t.Fatalf("start the steer's turn: %v", err)
			}
			if err := machine.Handle(ctx, supervise.StreamLateRefusal{Claim: implementer, DeliveryID: machine.Claim().Pending.ID,
				Error: "Agent is already processing. Use steer() or followUp() to queue messages, or wait for completion."}); err != nil {
				t.Fatalf("refuse the acknowledged prompt: %v", err)
			}

			// Inside that turn the implementer finishes round 2, and its turn ends after the issue
			// moved to testing: the round-2 task still pending is the finished phase's, and is dropped.
			apply("handoff:implementer:implementing:2", intake.HandoffComplete{Generation: 1, Issue: issue.Key, Role: claim.RoleImplementer, Claim: implementer, Commit: "impl-round-2", HandoffRecord: "implement-round-2", HandoffVersion: 2})
			due("the move to testing")
			endTurn(ctx, t, machine, implementer)
			if got := machine.Claim(); got.State != supervise.StateIdle || got.Pending != nil || len(rt.CallsOf("Suspend")) != 0 {
				t.Fatalf("after round 2's turn the implementer is %s holding %+v with %d suspensions, want idle, holding nothing, never stopped",
					got.State, got.Pending, len(rt.CallsOf("Suspend")))
			}

			// The tester passes, and the reviewer decides.
			apply("handoff:tester:testing:2", intake.HandoffComplete{Generation: 1, Issue: issue.Key, Role: claim.RoleTester, Claim: tester, HandoffRecord: "test-round-2", HandoffVersion: 1, Verdict: "pass"})
			due("the move to reviewing")
			review := tc.review
			review.Repo, review.Number, review.CommitID, review.HeadSHA, review.Author = "acme/widgets", 118, head, head, reviewApp
			review.Body += legionFooter("ses-reviewer", head)
			apply("review:after-round-2", review)
			apply("handoff:reviewer:reviewing:2", intake.HandoffComplete{Generation: 1, Issue: issue.Key, Role: claim.RoleReviewer,
				Claim: reviewerClaim, HandoffRecord: "review-round-2", HandoffVersion: 2})
			if tc.accept {
				// The sign-off names the root's architect, the generation and the run of accepting,
				// as the route reads them (api's signOff).
				architect, err := claim.NewToken("legion", issue.Key, claim.RoleArchitect)
				if err != nil {
					t.Fatal(err)
				}
				var entry record.StepEntry
				if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
					entry, err = records.OpenStep(ctx, tx, issue.Key)
					return err
				}); err != nil {
					t.Fatalf("read the run of accepting: %v", err)
				}
				apply("signoff", intake.SignOff{Issue: issue.Key, By: architect, Generation: issue.Generation, Entry: entry})
			}
			implementerLaunches := func() int {
				n := 0
				for _, call := range rt.Calls() {
					if (call.Method == "Spawn" || call.Method == "Resume") && call.Spec.Claim == implementer {
						n++
					}
				}
				return n
			}
			launches := implementerLaunches()
			prompted := len(conn.Prompts())
			due("the implementer's next start")
			if got := implementerLaunches() - launches; got != 0 {
				t.Fatalf("the implementer's next start launched it %d times, want none: the implementer is still live", got)
			}
			due("the rows still waiting")
			testwait.Eventually(t, "the resident implementer to be handed a task", func() bool { return len(conn.Prompts()) > prompted })

			handed := conn.Prompts()[prompted:]
			if !strings.Contains(handed[0].Message, tc.want) {
				t.Fatalf("for its next start, the implementer was first handed %q, want the task naming %q", handed[0].Message, tc.want)
			}
			for _, p := range handed {
				if strings.Contains(p.Message, "round 2") {
					t.Fatalf("for its next start, the implementer was handed the finished round's task %q", p.Message)
				}
			}
		})
	}
}

func TestOutboxSuperviseReturnsProvisioningFailure(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Planning, Generation: 1, Status: "in_progress"}
	putOutboxIssue(t, pool, records, issue)
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
	row := mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "start", Tree: issue.Tree, Role: claim.RolePlanner, Generation: issue.Generation}, time.Now())
	runner := &outbox{
		dispatchProject: "LEGION",
		pool:            pool, records: records, supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
			return workspace.Workspace{}, errors.New("provision failed")
		},
	}

	if err := runner.execute(context.Background(), row); err == nil || !strings.Contains(err.Error(), "provision failed") {
		t.Fatalf("supervise failure = %v, want provisioning failure", err)
	}
}

func TestTerminalReplayAfterPersistedFailureHoldsOnceAndEmitsOneWorkerDiedNotice(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Planner failure", Phase: phase.Planning, Generation: 1, Status: "in_progress"}
	putOutboxIssue(t, pool, records, issue)
	sup, runtime := newOutboxSupervisor(t, "legion", t.TempDir())
	sup.deps.Limits.LaunchFailures = 1
	token, err := claim.NewToken("legion", issue.Key, claim.RolePlanner)
	if err != nil {
		t.Fatalf("claim token: %v", err)
	}
	runtime.ScriptSpawn(fake.SpawnResult{Err: errors.New("pane launch failed")})
	machine, _, err := sup.Create(context.Background(), supervise.Claim{
		Token: token, Project: "legion", Tree: issue.Tree, Issue: issue.Key, Role: claim.RolePlanner, State: supervise.StateQueued,
	}, "")
	if err != nil {
		t.Fatalf("create planner claim: %v", err)
	}
	if err := machine.Handle(context.Background(), supervise.RequestSpawn{Claim: token}); err == nil {
		t.Fatal("launch with exhausted budget returned no error")
	}
	persisted := machine.Claim()
	if persisted.State != supervise.StateFailed {
		t.Fatalf("persisted claim state = %s, want failed before the terminal hook", persisted.State)
	}

	engine := workflow.New(records, workflow.Config{Project: issue.Project, Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps()}, quietLogger())
	restarted := &workflowRuntime{pool: pool, records: records, handlers: []intake.Handler{engine}, log: quietLogger()}
	if err := restarted.replayTerminal(context.Background(), []supervise.Claim{persisted}, bootTimeout); err != nil {
		t.Fatalf("replay persisted failure: %v", err)
	}
	if err := restarted.replayTerminal(context.Background(), []supervise.Claim{persisted}, bootTimeout); err != nil {
		t.Fatalf("repeat replay persisted failure: %v", err)
	}

	var held string
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		stored, err := records.Issue(context.Background(), tx, issue.Key)
		if err != nil {
			return err
		}
		if stored == nil {
			return errors.New("workflow issue missing")
		}
		held = string(stored.Phase)
		return nil
	}); err != nil {
		t.Fatalf("read held workflow issue: %v", err)
	}
	if held != string(phase.Held) {
		t.Fatalf("workflow phase after replay = %s, want held", held)
	}
	rows, err := pool.Query(context.Background(), `select payload->>'kind' || case when kind = $2 then ' (controller)' else '' end
		from outbox where kind in ($1, $2) order by id`, string(record.OutboxKindNotice), string(record.OutboxKindControllerNotice))
	if err != nil {
		t.Fatalf("read failure notices: %v", err)
	}
	defer rows.Close()
	var notices []string
	for rows.Next() {
		var kind string
		if err := rows.Scan(&kind); err != nil {
			t.Fatalf("scan failure notice: %v", err)
		}
		notices = append(notices, kind)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate failure notices: %v", err)
	}
	if fmt.Sprint(notices) != "[held worker-died]" {
		t.Fatalf("failure notices = %v, want held and worker-died to the issue, each once, and no copy to the controller (#4065)", notices)
	}
}

// A production check has no later wake after the role that works it exhausts a failed launch. The
// architect receives the launch failure immediately instead of waiting for the look's bound.
func TestAProductionCheckLaunchFailureNotifiesTheArchitect(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	root := checkRoot()
	putOutboxIssue(t, pool, records, root)
	putProductionCheck(t, pool, records, openCheck(root, "a1b2c3d4"))
	sup, runtime := newOutboxSupervisor(t, "legion", t.TempDir())
	sup.deps.Limits.LaunchFailures = 1
	runtime.ScriptResume(fake.SpawnResult{Err: errors.New("workspace-init could not fetch the clone")})
	engine := workflow.New(records, workflow.Config{Project: root.Project, Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps()}, quietLogger())
	active := &workflowRuntime{pool: pool, records: records, handlers: []intake.Handler{engine}, log: quietLogger()}
	sup.OnDurableState(active.claimDurableState)
	_, _ = suspendedImplementer(t, sup, root, supervise.SuspendedByDaemon)
	runner := &outbox{pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(), log: quietLogger(), now: time.Now}

	if err := runner.execute(context.Background(), checkStart(t, root, 1)); err == nil {
		t.Fatal("check start succeeded after the implementer's launch failed")
	}
	var kind, reason string
	if err := pool.QueryRow(context.Background(), `select payload->>'kind', payload->>'reason'
		from outbox where issue = $1 and kind = $2`, root.Key, string(record.OutboxKindNotice)).Scan(&kind, &reason); err != nil {
		t.Fatalf("read the architect notice: %v", err)
	}
	if kind != "worker-died" || !strings.Contains(reason, "workspace-init could not fetch the clone") {
		t.Fatalf("architect notice = kind %q, reason %q; want worker-died naming the launch failure", kind, reason)
	}
}

func TestTerminalReplayAppliesPersistedReadyFactOnce(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	handler := &outboxFactHandler{}
	restarted := &workflowRuntime{pool: pool, handlers: []intake.Handler{handler}, log: quietLogger()}
	persisted := supervise.Claim{
		Token: mustClaimToken(t, "LEGION-208", claim.RolePlanner), Project: "legion", Issue: "LEGION-208", Role: claim.RolePlanner, Generation: 4,
		State: supervise.StateReady,
	}

	if err := restarted.replayTerminal(context.Background(), []supervise.Claim{persisted}, bootTimeout); err != nil {
		t.Fatalf("replay persisted ready claim: %v", err)
	}
	if err := restarted.replayTerminal(context.Background(), []supervise.Claim{persisted}, bootTimeout); err != nil {
		t.Fatalf("repeat replay persisted ready claim: %v", err)
	}
	if got := handler.facts(); len(got) != 1 || got[0] != (intake.ClaimReady{Issue: persisted.Issue, Role: persisted.Role, Launch: persisted.Generation}) {
		t.Fatalf("ready facts = %#v, want exactly one replayed ClaimReady", got)
	}
}

// The daemon's controller holds a claim on no issue, so its ready and its failure are no workflow
// facts: neither a live terminal nor a replayed one reaches the workflow, which would otherwise look
// for an issue record no controller has and stop the daemon on the error. Its relaunch is the
// controller keeper's (controllerKeeper).
func TestTheControllersTerminalStatesNeverReachTheWorkflow(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	handler := &outboxFactHandler{}
	w := &workflowRuntime{pool: pool, handlers: []intake.Handler{handler}, log: quietLogger(), failed: make(chan error, 1)}
	controller := supervise.Claim{Token: claim.ControllerToken("legion"), Project: "legion", Role: claim.RoleController, Generation: 2}
	for _, state := range []supervise.ClaimState{supervise.StateReady, supervise.StateFailed} {
		controller.State = state
		if err := w.replayTerminal(context.Background(), []supervise.Claim{controller}, bootTimeout); err != nil {
			t.Fatalf("replay the controller's %s: %v", state, err)
		}
		w.terminal(controller, state)
	}
	if got := handler.facts(); len(got) != 0 {
		t.Fatalf("workflow facts = %#v, want none for the controller", got)
	}
	select {
	case err := <-w.failed:
		t.Fatalf("the workflow failed on the controller's terminal state: %v", err)
	default:
	}
}

// The answer supervise asks for before it sends a queued task: is the issue still in the phase
// and run the task was queued for. The role is not what is compared — one role runs several
// phases — and a task of no phase never reaches this answer at all, which is supervise's own rule.
func TestPhaseHoldsAnswersFromTheIssuesCurrentPhase(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	putOutboxIssue(t, pool, records, record.Issue{
		Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Project: "LEGION", Title: "phase holds",
		Phase: phase.Implementing, Generation: 2, Status: "in_progress", Rank: "00000",
	})
	// The implementer's phases row stands at entry 3, so a task of an entry below it is work a later
	// entry of the phase has superseded (entryHolds).
	putPhaseRow(t, pool, records, record.PhaseRow{Issue: "LEGION-208", Role: claim.RoleImplementer,
		Claim: mustClaimToken(t, "LEGION-208", claim.RoleImplementer), StepTask: "p", StepPlace: 1, Entry: 3})
	holds := (&workflowRuntime{pool: pool, records: records}).phaseHolds

	for _, tc := range []struct {
		name       string
		issue      string
		queuedFor  phase.Phase
		generation uint64
		entry      int64
		want       bool
	}{
		{name: "the issue's own phase and run", issue: "LEGION-208", queuedFor: phase.Implementing, generation: 2, want: true},
		{name: "a phase the issue has not reached", issue: "LEGION-208", queuedFor: phase.Testing, generation: 2, want: false},
		// One role works several phases — the implementer implementing and retro, and the role the
		// check records each of its looks — and a task written for one of them is not the work of
		// another, which the role alone cannot tell.
		{name: "another phase of the same role", issue: "LEGION-208", queuedFor: phase.Retro, generation: 2, want: false},
		// A re-admission restarts the issue in the phase it stood in: the run that is over's task
		// of that phase is not the new run's work.
		{name: "the issue's phase of a run that is over", issue: "LEGION-208", queuedFor: phase.Implementing, generation: 1, want: false},
		{name: "a task of no run in the issue's phase", issue: "LEGION-208", queuedFor: phase.Implementing, generation: 0, want: true},
		// The workflow never deletes an issue, so no record means the claim is not the workflow's:
		// an operator spawn, whose task the workflow has no standing to drop.
		{name: "an issue the workflow never recorded", issue: "LEGION-999", queuedFor: phase.Implementing, generation: 1, want: true},
		// A task of an entry below the role's phases row is work a later entry of the same phase has
		// superseded, dropped rather than sent; a task of the entry the row stands at holds.
		{name: "a task of an entry below the role's row", issue: "LEGION-208", queuedFor: phase.Implementing, generation: 2, entry: 1, want: false},
		{name: "a task of the entry the role stands at", issue: "LEGION-208", queuedFor: phase.Implementing, generation: 2, entry: 3, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := holds(context.Background(), supervise.Claim{Issue: tc.issue, Role: claim.RoleImplementer},
				supervise.Delivery{Phase: tc.queuedFor, Generation: tc.generation, Entry: tc.entry})
			if err != nil {
				t.Fatalf("phaseHolds: %v", err)
			}
			if got != tc.want {
				t.Fatalf("phaseHolds(%s, %s, %d) = %v, want %v", tc.issue, tc.queuedFor, tc.generation, got, tc.want)
			}
		})
	}

	putOutboxIssue(t, pool, records, record.Issue{
		Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Project: "LEGION", Title: "phase holds",
		Phase: phase.Testing, Generation: 2, Status: "testing", Rank: "00000",
	})
	implementing, err := holds(context.Background(), supervise.Claim{Issue: "LEGION-208", Role: claim.RoleImplementer},
		supervise.Delivery{Phase: phase.Implementing, Generation: 2})
	if err != nil {
		t.Fatalf("phaseHolds after the phase moved: %v", err)
	}
	if implementing {
		t.Fatal("the implementing task still holds after the issue reached testing")
	}
}

// The answer supervise asks for before it sends or replaces a production check look's task: does
// the check's current look still hold for that check instance and look id while the issue is out
// of the workflow (record.LookHolds). The first row makes every condition of record.LookHolds true,
// and the task holds. In every other row the task does not hold, and each condition has a row in
// which it alone is false, so that row fails if the condition is removed. Two rows make two
// conditions false. A check's row references its issue, so a store with no issue has no check
// either, and no row makes the issue's condition false alone. A delivery an older daemon queued
// gives no look id while the check holds one, so neither id condition holds for it.
func TestLookHoldsAnswersFromTheCheckRecord(t *testing.T) {
	t.Parallel()
	opened := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	const lookID = "LOOKID00000000000000000002"
	baseIssue := record.Issue{
		Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
		Tree: "LEGION-208", Project: "LEGION", Title: "look holds",
		Phase: phase.Done, Generation: 2, Status: "done", Rank: "00000",
	}
	baseCheck := record.ProductionCheck{
		Issue: "LEGION-208", Project: "LEGION", Tree: "LEGION-208", Repo: "acme/widgets",
		Number: 42, MergeSHA: "merge-42", Role: claim.RoleTester,
		OpenedAt: opened, BoundAt: opened.Add(48 * time.Hour),
		Looks: 2, LookOpen: true, LookWakeAt: &opened,
		LookID: lookID, LookIDLook: 2, LookIDOpenedAt: opened, OpenedGeneration: 2,
	}
	baseLook := supervise.CheckLook{Look: 2, OpenedAt: opened}

	for _, tc := range []struct {
		name    string
		noIssue bool
		noCheck bool
		mutate  func(*record.Issue, *record.ProductionCheck)
		look    supervise.CheckLook
		lookID  string
		want    bool
	}{
		{
			name:   "all clauses true",
			look:   baseLook,
			lookID: lookID,
			want:   true,
		},
		{
			name:    "no recorded issue, and so no production check",
			noIssue: true,
			noCheck: true,
			look:    baseLook,
			lookID:  lookID,
			want:    false,
		},
		{
			name:    "no production check",
			noCheck: true,
			look:    baseLook,
			lookID:  lookID,
			want:    false,
		},
		{
			name: "check is closed",
			mutate: func(_ *record.Issue, c *record.ProductionCheck) {
				closed := opened.Add(time.Hour)
				c.ClosedAt = &closed
				c.Outcome = record.CheckRecorded
			},
			look:   baseLook,
			lookID: lookID,
			want:   false,
		},
		{
			name:   "check opened at another instant",
			look:   supervise.CheckLook{Look: 2, OpenedAt: opened.Add(-time.Hour)},
			lookID: lookID,
			want:   false,
		},
		{
			name:   "look is not the current look",
			look:   supervise.CheckLook{Look: 1, OpenedAt: opened},
			lookID: lookID,
			want:   false,
		},
		{
			name: "look is not open",
			mutate: func(_ *record.Issue, c *record.ProductionCheck) {
				c.LookOpen = false
			},
			look:   baseLook,
			lookID: lookID,
			want:   false,
		},
		{
			name: "issue is in the workflow",
			mutate: func(i *record.Issue, _ *record.ProductionCheck) {
				i.Phase = phase.Testing
				i.Status = "testing"
			},
			look:   baseLook,
			lookID: lookID,
			want:   false,
		},
		{
			name: "neither the delivery nor the check holds a look id",
			mutate: func(_ *record.Issue, c *record.ProductionCheck) {
				c.LookID = ""
			},
			look:   baseLook,
			lookID: "",
			want:   false,
		},
		{
			name:   "delivery an older daemon queued carries no look id, and the check holds one",
			look:   baseLook,
			lookID: "",
			want:   false,
		},
		{
			name: "the task names no look",
			mutate: func(_ *record.Issue, c *record.ProductionCheck) {
				c.Looks, c.LookIDLook = 0, 0
			},
			look:   supervise.CheckLook{Look: 0, OpenedAt: opened},
			lookID: lookID,
			want:   false,
		},
		{
			name:   "delivery carries another look id",
			look:   baseLook,
			lookID: "WRONGID0000000000000000000",
			want:   false,
		},
		{
			name: "stored look id was made for an earlier look",
			mutate: func(_ *record.Issue, c *record.ProductionCheck) {
				c.LookIDLook = 1
			},
			look:   baseLook,
			lookID: lookID,
			want:   false,
		},
		{
			name: "stored look id was made for an earlier check",
			mutate: func(_ *record.Issue, c *record.ProductionCheck) {
				c.LookIDOpenedAt = opened.Add(-time.Hour)
			},
			look:   baseLook,
			lookID: lookID,
			want:   false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			issue := baseIssue
			check := baseCheck
			if tc.mutate != nil {
				tc.mutate(&issue, &check)
			}
			if !tc.noIssue {
				putOutboxIssue(t, pool, records, issue)
			}
			if !tc.noCheck {
				putProductionCheck(t, pool, records, check)
			}
			holds := (&workflowRuntime{pool: pool, records: records}).lookHolds
			got, err := holds(context.Background(), baseIssue.Key, tc.look, tc.lookID)
			if err != nil {
				t.Fatalf("lookHolds: %v", err)
			}
			if got != tc.want {
				t.Fatalf("lookHolds(%s, %+v, %q) = %v, want %v", baseIssue.Key, tc.look, tc.lookID, got, tc.want)
			}
		})
	}
}

func putOutboxIssue(t *testing.T, pool *store.Pool, records record.Store, issue record.Issue) {
	t.Helper()
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		return records.PutIssue(context.Background(), tx, issue)
	}); err != nil {
		t.Fatalf("put workflow issue: %v", err)
	}
}

// readmitOutboxRoot records root at the generation a re-admission gave it and raises its tree's run
// with it, as the re-admission's clear of the whole tree does (record.Postgres.ClearTreeGeneration):
// PutIssue alone writes a root's next change, which leaves the tree's run.
func readmitOutboxRoot(t *testing.T, pool *store.Pool, records record.Store, root record.Issue) {
	t.Helper()
	if err := putReadmittedRoot(context.Background(), pool, records, root); err != nil {
		t.Fatalf("re-admit %s at generation %d: %v", root.Key, root.Generation, err)
	}
}

// putReadmittedRoot is readmitOutboxRoot's write, for a caller that reports its own failure.
func putReadmittedRoot(ctx context.Context, pool *store.Pool, records record.Store, root record.Issue) error {
	return store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		if err := records.PutIssue(ctx, tx, root); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `update issues set tree_generation = generation where key = $1 and tree = key`, root.Key)
		return err
	})
}

// holdSlot gives each of issues the admission slot its promotion grants it (admit's promoteHolds).
// A start of a phase worker now queues the row that carries the task with NeedsSlot set, and that
// row stays unclaimable while no slots row names its issue (record.Store's outboxInOrder), so a
// fixture whose issue has a worker at work grants it the slot that worker's task is delivered
// under. Each slot takes the next free index, as the promotion does: the column is unique across
// every project's slots.
func holdSlot(t *testing.T, pool *store.Pool, issues ...string) {
	t.Helper()
	ctx := context.Background()
	if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		records := record.NewStore()
		slots, err := records.Slots(ctx, tx)
		if err != nil {
			return err
		}
		for index, issue := range issues {
			if err := records.PutSlot(ctx, tx, record.Slot{Issue: issue, Index: len(slots) + index, AdmittedAt: time.Now().UTC()}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("give %v the admission slots their work holds: %v", issues, err)
	}
}

// openTree opens tree's lifecycle under the workflow's authority, as admission's promotion of a
// root does in the transaction that admits it. That row, and not a slot, is what says a tree runs
// (record.TreeLive) now that a slot counts one issue at work rather than one tree, so every
// fixture that seeds a running tree opens it as well as granting whatever slots its issues hold.
// project is the Dispatch project key its issues are recorded under; the lifecycle is keyed by
// the claim token of it, as every claim and runtime key is.
func openTree(t *testing.T, pool *store.Pool, project, tree string) {
	t.Helper()
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		return openTreeTx(context.Background(), tx, project, tree)
	}); err != nil {
		t.Fatalf("open the tree lifecycle of %s: %v", tree, err)
	}
}

// openTreeTx is openTree inside a transaction the caller owns, for a fixture that seeds a tree's
// record, its slots and its lifecycle in one write as the promotion does.
func openTreeTx(ctx context.Context, tx pgx.Tx, project, tree string) error {
	token, err := claim.ProjectToken(project)
	if err != nil {
		return fmt.Errorf("project token of %s: %w", project, err)
	}
	_, err = record.NewStore().OpenTreeLifecycle(ctx, tx, token, tree, treelifecycle.AuthorityWorkflow)
	return err
}

// outboxTreeStore is the daemon's store on pool, the outbox's tree barrier as production wires it
// (newOutbox's trees), with each root's tree lifecycle opened as admission opens it: every workflow
// tree the daemon runs was admitted.
func outboxTreeStore(t *testing.T, pool *store.Pool, roots ...string) *store.Store {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, pool.Config().ConnString())
	if err != nil {
		t.Fatalf("open the store: %v", err)
	}
	t.Cleanup(st.Close)
	for _, root := range roots {
		if _, err := st.OpenTreeLifecycle(ctx, "legion", root, treelifecycle.AuthorityWorkflow); err != nil {
			t.Fatalf("admit the tree of %s: %v", root, err)
		}
	}
	return st
}

// outboxPublisher is the listener as a publish that it answers with err meets it: every publish
// is recorded, kept or not, and a kept publish (PublishKept) is answered as a live holder's 200
// when err is nil, never as kept. Its role read is fakeRoleListener's: no holder of any role until
// a test names one (holds).
type outboxPublisher struct {
	fakeRoleListener
	mu      sync.Mutex
	publish []outboxPublish
	err     error
}

// outboxPublish is one publish a fake publisher recorded. keep is that the publish asked the
// listener to keep the message for the role's next holder (notify.Publisher.PublishKept); holder
// is the session a delivered publish was stored for, "" where the fake names none.
type outboxPublish struct {
	topic, message, key string
	payload             any
	keep                bool
	holder              string
}

func (p *outboxPublisher) Publish(_ context.Context, topic, message string, payload any, key string) (string, error) {
	return "", p.record(outboxPublish{topic: topic, message: message, key: key, payload: payload})
}

func (p *outboxPublisher) PublishKept(_ context.Context, topic, message string, payload any, key string) (bool, error) {
	return false, p.record(outboxPublish{topic: topic, message: message, key: key, payload: payload, keep: true})
}

func (p *outboxPublisher) record(published outboxPublish) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.publish = append(p.publish, published)
	return p.err
}

func (p *outboxPublisher) publishes() []outboxPublish {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]outboxPublish(nil), p.publish...)
}

func (p *outboxPublisher) topics() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	topics := make([]string, len(p.publish))
	for i, published := range p.publish {
		topics[i] = published.topic
	}
	return topics
}

func (p *outboxPublisher) keys() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	keys := make([]string, len(p.publish))
	for i, published := range p.publish {
		keys[i] = published.key
	}
	return keys
}

func (p *outboxPublisher) payloads() []any {
	p.mu.Lock()
	defer p.mu.Unlock()
	payloads := make([]any, len(p.publish))
	for i, published := range p.publish {
		payloads[i] = published.payload
	}
	return payloads
}

type outboxFactHandler struct {
	mu       sync.Mutex
	recorded []intake.Fact
	err      error
}

func (h *outboxFactHandler) Apply(_ context.Context, _ pgx.Tx, fact intake.Fact) (intake.Result, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.recorded = append(h.recorded, fact)
	return intake.Result{}, h.err
}

func (h *outboxFactHandler) facts() []intake.Fact {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]intake.Fact(nil), h.recorded...)
}

type outboxTokens struct{}

func (outboxTokens) Token(context.Context, appauth.AppRole, string) (appauth.Lease, error) {
	return appauth.Lease{Token: "outbox-token", ExpiresAt: time.Now().Add(time.Hour)}, nil
}

func (t outboxTokens) ReadToken(context.Context, appauth.AppRole, string) (appauth.Lease, error) {
	return appauth.Lease{Token: "outbox-token-read", ExpiresAt: time.Now().Add(time.Hour)}, nil
}

// InstalledOwners is the owners each App is installed on, which a bundle reads from GitHub at
// every build (appauth.OwnerInstallations): the one account these rigs' project serves its
// repository under.
func (outboxTokens) InstalledOwners(context.Context, appauth.AppRole) ([]string, error) {
	return []string{"legion"}, nil
}

// servesLegion is the `served` predicate of a project that has prepared one repository,
// legion/legion, as the sandbox rigs here name it (repositories.servesRepository), and legionDirs
// the gh directories a bundle built over it holds. legionInstalled is the record those bundles
// write and legionDirs reads, as the daemon's own three share one (appauth.Installed,
// sandboxRuntime): before the first bundle of an App it names no directory for that App and no pod
// is moved, as it does for a bundle it cannot describe.
var legionInstalled = appauth.NewInstalled()

func servesLegion(repo ghrepo.Repository) bool {
	return strings.EqualFold(repo.String(), "legion/legion")
}

func legionDirs(repo ghrepo.Repository, roles []appauth.AppRole) []string {
	return appauth.GitHubDirs(servesLegion, ghrepo.Renames{}, legionInstalled, nil, roles, repo)
}

type outboxSpecs struct{}

func (outboxSpecs) SpawnSpec(context.Context, supervise.Claim) (runtime.SpawnSpec, error) {
	return runtime.SpawnSpec{}, nil
}

type outboxClaimStore struct {
	mu         sync.Mutex
	claims     map[claim.Token]supervise.Claim
	deliveries map[claim.Token]supervise.Delivery
	// Holds holds each session name for the first claim that records it, as the store's
	// claim_sessions table does (supervise.Store.HoldSessions).
	supervisetest.Holds
	// refused is the error every claim write answers while it is set, which is how a case drives
	// a decision the store would not take (the stall backstop's own relaunch).
	refused error
	// onPut runs after each claim write while it is set, outside the store's lock, with the claim
	// written: a case's hook into the moment a machine stores its claim (afterPut).
	onPut func(supervise.Claim)
}

// afterPut sets, or clears, the hook every later claim write runs (onPut).
func (s *outboxClaimStore) afterPut(hook func(supervise.Claim)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onPut = hook
}

// refuse sets, or clears, the error this store answers every claim write with.
func (s *outboxClaimStore) refuse(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refused = err
}

func (s *outboxClaimStore) PutClaim(_ context.Context, c supervise.Claim) error {
	s.mu.Lock()
	if s.refused != nil {
		defer s.mu.Unlock()
		return s.refused
	}
	if s.claims == nil {
		s.claims = map[claim.Token]supervise.Claim{}
	}
	s.claims[c.Token] = c
	hook := s.onPut
	s.mu.Unlock()
	if hook != nil {
		hook(c)
	}
	return nil
}

func (s *outboxClaimStore) ReleaseHolds(ctx context.Context, c supervise.Claim, holds []supervise.Hold) ([]supervise.Hold, error) {
	return s.Holds.ReleaseWith(ctx, s.PutClaim, c, holds)
}

func (s *outboxClaimStore) AdmitClaim(ctx context.Context, c supervise.Claim) (supervise.Claim, error) {
	return c, s.PutClaim(ctx, c)
}

func (s *outboxClaimStore) CheckLaunch(context.Context, supervise.Claim) error { return nil }

func (s *outboxClaimStore) PutDelivery(_ context.Context, token claim.Token, delivery supervise.Delivery) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deliveries == nil {
		s.deliveries = map[claim.Token]supervise.Delivery{}
	}
	s.deliveries[token] = delivery
	return nil
}

func (s *outboxClaimStore) PutClaimAndDelivery(ctx context.Context, c supervise.Claim, d supervise.Delivery) error {
	if err := s.PutClaim(ctx, c); err != nil {
		return err
	}
	return s.PutDelivery(ctx, c.Token, d)
}

func (s *outboxClaimStore) RetireDelivery(ctx context.Context, c supervise.Claim, _ string) error {
	if err := s.PutClaim(ctx, c); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.deliveries, c.Token)
	return nil
}

// MarkDeliveryRan sets Ran on the delivery the row holds under id and writes nothing else,
// refused as the store refuses it (supervise.Store.MarkDeliveryRan): ErrNoSuchDelivery where the
// row holds no delivery, ErrOtherDelivery where it holds another.
func (s *outboxClaimStore) MarkDeliveryRan(_ context.Context, token claim.Token, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	held, ok := s.deliveries[token]
	switch {
	case !ok:
		return fmt.Errorf("mark delivery %s ran on %s: %w", id, token, supervise.ErrNoSuchDelivery)
	case held.ID != id:
		return fmt.Errorf("mark delivery %s ran on %s: the row holds delivery %s: %w", id, token, held.ID, supervise.ErrOtherDelivery)
	}
	held.Ran = true
	s.deliveries[token] = held
	return nil
}

// PutClaimStep records the step columns alone, as the store's own narrow write does; these
// tests read none of them.
func (s *outboxClaimStore) PutClaimStep(_ context.Context, token claim.Token, step supervise.StepRecord) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, known := s.claims[token]
	if !known {
		return false, nil
	}
	c.Step = step
	s.claims[token] = c
	return true, nil
}

// ReadClaim is the row and its delivery, as the store's own read answers them, and false for a
// token no row holds.
func (s *outboxClaimStore) ReadClaim(_ context.Context, token claim.Token) (supervise.Claim, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, known := s.claims[token]
	if !known {
		return supervise.Claim{}, false, nil
	}
	if d, ok := s.deliveries[token]; ok {
		c.Pending = &d
	}
	return c, true, nil
}

func newOutboxSupervisor(t *testing.T, project, stateDir string) (*supervisor, *fake.Runtime) {
	t.Helper()
	rt := fake.NewRuntime()
	sup := newSupervisor(context.Background(), nil, project, stateDir, quietLogger())
	sup.deps = supervise.Deps{
		Runtime: rt, Conns: fake.NewConns(), Store: &outboxClaimStore{}, Specs: outboxSpecs{}, Clock: &hourClock{}, Log: quietLogger(),
		Limits:         supervise.Limits{LaunchFailures: 2, PromptFailures: 2, PromptRetires: 2},
		Timeouts:       supervise.Timeouts{Boot: time.Second, RegistrationIntervals: 2, RPC: time.Second, Probe: time.Second, Stop: time.Second, LaunchBackoff: time.Millisecond},
		PluginContract: 24,
		RefreshGate:    supervise.NewRefreshGate(0),
	}
	t.Cleanup(sup.stop)
	return sup, rt
}

// A closed tree set back to todo runs again. Its linger expiry retired every claim and removed the
// workspaces; admission re-admits the root, and the architect's start must provision the workspace
// again and relaunch the kept session. Before, the start met a retired claim and finished having
// done nothing: the tree held a slot, in_progress, with no architect.
func TestAClosedTreeSetBackToTodoRelaunchesItsArchitect(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	ctx := context.Background()
	root := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Implementing, Generation: 3, Status: "in_progress", Rank: "U", LastDispatchSeq: 5}
	// The record is written twice: the architect's start below is a start of the tree while it ran,
	// and a start of a closed issue starts nothing, so the root stands in the workflow for it and
	// takes its closed shape only afterwards.
	putOutboxIssue(t, pool, records, root)
	sup, runtime := newOutboxSupervisor(t, "legion", t.TempDir())
	provisioned, removed := 0, 0
	engine := workflow.New(records, workflow.Config{Project: "legion", Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps()}, quietLogger())
	admission := admit.New(records, engine, 2, "legion", quietLogger())
	runner := &outbox{
		dispatchProject: "LEGION",
		pool:            pool, records: records, supervisor: sup, trees: outboxTreeStore(t, pool, root.Key), tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		githubAPI: newBranchGitHub(t, nil, branchExists).url,
		dispatch:  &outboxDispatch{issue: dispatch.Issue{Key: root.Key, Status: "todo"}}, handlers: []intake.Handler{engine, admission},
		now: func() time.Time { return time.Now().Add(time.Hour) }, log: quietLogger(),
		provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
			provisioned++
			return workspace.Workspace{Dir: t.TempDir(), Bookmark: "legion/LEGION-208"}, nil
		},
		remove: func(context.Context, workspace.Workspace, sync.Locker) error { removed++; return nil },
	}

	// The tree's architect ran on a session before the tree closed.
	if err := runner.execute(ctx, mustOutboxRow(t, root.Key, record.SuperviseRequest{Op: "start", Tree: root.Tree, Role: claim.RoleArchitect, Generation: root.Generation}, time.Now())); err != nil {
		t.Fatalf("start the architect: %v", err)
	}
	token, err := claim.NewToken("legion", root.Key, claim.RoleArchitect)
	if err != nil {
		t.Fatalf("claim token: %v", err)
	}
	machine, _ := sup.Machine(token)
	if err := machine.Handle(ctx, supervise.RequestRegister{Claim: token, Generation: machine.Claim().Generation, Session: "ses-architect", SessionFile: "/tmp/architect.jsonl"}); err != nil {
		t.Fatalf("register the architect: %v", err)
	}

	// The tree closes and lingers, then its linger expires: every claim stops and the workspace goes.
	until := time.Now().Add(-time.Minute)
	root.Phase, root.Status, root.LingerUntil = phase.Done, "done", &until
	putOutboxIssue(t, pool, records, root)
	if _, err := intake.ApplyFact(ctx, pool, "outbox", "linger:LEGION-208:3", intake.LingerExpired{Issue: root.Key, Generation: 3}, engine, admission); err != nil {
		t.Fatalf("apply linger expiry: %v", err)
	}
	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("run the linger effects: %v", err)
	}
	if got := machine.Claim().State; got != supervise.StateRetired || removed != 1 {
		t.Fatalf("after linger expiry the architect is %s with %d workspace removals, want retired and one", got, removed)
	}

	// The human sets the closed root back to todo.
	if _, err := intake.ApplyFact(ctx, pool, "dispatch", "todo-again", intake.DispatchIssue{Key: root.Key, ResolvedRepo: "acme/widgets", Seq: 6, Type: "issue.updated", Status: "todo", Title: root.Title, Rank: root.Rank, HandedOver: true}, engine, admission); err != nil {
		t.Fatalf("apply the todo: %v", err)
	}
	drainFixtureRank(t, pool, admission, runner.dispatch, engine, admission)
	// The first run creates the re-admitted root's branch, which its architect's start waits for;
	// the second runs that start.
	for range 2 {
		if err := runner.RunOnce(ctx); err != nil {
			t.Fatalf("run the re-admission effects: %v", err)
		}
	}
	got := machine.Claim()
	if got.State != supervise.StateLaunching || provisioned != 2 {
		t.Fatalf("re-admitted architect is %s after %d provisions, want launching on a provisioned workspace", got.State, provisioned)
	}
	resumes := runtime.CallsOf("Resume")
	if len(resumes) != 1 || resumes[0].Spec.ResumeSessionFile != "/tmp/architect.jsonl" {
		t.Fatalf("resume calls = %+v, want the kept session relaunched once", resumes)
	}
}

// A tree's workspace removal serves the generation whose linger expired. One still waiting out its
// backoff when the tree is re-admitted finishes without acting: the workspace there now is the next
// generation's, just provisioned for the relaunched architect. That holds even when the re-admitted
// generation has closed and lingers in turn before the old removal retries (its backoff can reach
// 64 seconds): the tree lingers again, but the removal serves the earlier generation.
func TestAnEarlierGenerationsWorkspaceRemovalLeavesTheReadmittedTreesWorkspace(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	ctx := context.Background()
	until := time.Now().Add(-time.Minute)
	root := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Done, Generation: 3, Status: "done", Rank: "U", LingerUntil: &until, LastDispatchSeq: 5}
	putOutboxIssue(t, pool, records, root)
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
	engine := workflow.New(records, workflow.Config{Project: "legion", Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps()}, quietLogger())
	admission := admit.New(records, engine, 2, "legion", quietLogger())
	clock := time.Now().Add(time.Hour)
	removals, busy := 0, true
	runner := &outbox{
		dispatchProject: "LEGION",
		pool:            pool, records: records, supervisor: sup, trees: outboxTreeStore(t, pool, root.Key), tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		dispatch: &outboxDispatch{issue: dispatch.Issue{Key: root.Key, Status: "todo"}}, handlers: []intake.Handler{engine, admission},
		now: func() time.Time { return clock }, log: quietLogger(),
		provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
			return workspace.Workspace{Dir: t.TempDir(), Bookmark: "legion/LEGION-208"}, nil
		},
		remove: func(context.Context, workspace.Workspace, sync.Locker) error {
			removals++
			if busy {
				return errors.New("jj workspace forget: the repository is locked")
			}
			return nil
		},
	}
	if _, err := intake.ApplyFact(ctx, pool, "outbox", "linger:LEGION-208:3", intake.LingerExpired{Issue: root.Key, Generation: 3}, engine, admission); err != nil {
		t.Fatalf("apply linger expiry: %v", err)
	}
	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("run the linger effects: %v", err)
	}
	if removals != 1 || workspaceRemovals(t, pool) != 1 {
		t.Fatalf("after a failed removal: %d attempts, %d rows, want one attempt and its row waiting", removals, workspaceRemovals(t, pool))
	}

	busy = false
	if _, err := intake.ApplyFact(ctx, pool, "dispatch", "todo-again", intake.DispatchIssue{Key: root.Key, ResolvedRepo: "acme/widgets", Seq: 6, Type: "issue.updated", Status: "todo", Title: root.Title, Rank: root.Rank, HandedOver: true}, engine, admission); err != nil {
		t.Fatalf("apply the todo: %v", err)
	}
	if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		readmitted, err := records.Issue(ctx, tx, root.Key)
		if err != nil || readmitted == nil {
			return err
		}
		if readmitted.Generation != 4 {
			t.Errorf("re-admitted generation = %d, want 4", readmitted.Generation)
		}
		lingering := time.Now().Add(time.Hour)
		readmitted.Phase, readmitted.Status, readmitted.LingerUntil = phase.Done, "done", &lingering
		return records.PutIssue(ctx, tx, *readmitted)
	}); err != nil {
		t.Fatalf("close the re-admitted generation: %v", err)
	}
	clock = clock.Add(2 * time.Minute)
	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("run the re-admission effects: %v", err)
	}
	if removals != 1 || workspaceRemovals(t, pool) != 0 {
		t.Fatalf("after re-admission: %d removal attempts, %d rows, want the first generation's row finished without removing", removals, workspaceRemovals(t, pool))
	}
}

// Under a runtime that provisions each claim's workspace in its own pod (C4), the daemon provisions
// none and removes none: a start spawns the claim with no workspace on the host, a retired claim's
// relaunch provisions nothing, and a tree's removal row finishes without acting.
func TestARuntimeThatProvisionsInItsPodsLeavesTheHostWithoutWorkspaces(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	ctx := context.Background()
	issue := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Planning, Generation: 1, Status: "in_progress"}
	putOutboxIssue(t, pool, records, issue)
	sup, rt := newOutboxSupervisor(t, "legion", t.TempDir())
	rt.InPod = true
	provisions, removals := 0, 0
	runner := &outbox{
		dispatchProject: "LEGION",
		pool:            pool, records: records, supervisor: sup, trees: outboxTreeStore(t, pool, issue.Tree), project: "legion", stateDir: t.TempDir(), log: quietLogger(),
		provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
			provisions++
			return workspace.Workspace{}, nil
		},
		remove: func(context.Context, workspace.Workspace, sync.Locker) error { removals++; return nil },
	}

	start := record.SuperviseRequest{Op: "start", Tree: issue.Tree, Role: claim.RoleArchitect, Generation: issue.Generation}
	if err := runner.execute(ctx, mustOutboxRow(t, issue.Key, start, time.Now())); err != nil {
		t.Fatalf("start the architect: %v", err)
	}
	// The tree's linger expires: its close and its workspace removal run while it lingers.
	until := time.Now().Add(-time.Minute)
	issue.LingerUntil = &until
	putOutboxIssue(t, pool, records, issue)
	if err := runner.execute(ctx, mustOutboxRow(t, issue.Key, record.SuperviseRequest{Op: "tree_close", Tree: issue.Tree, Role: claim.RoleArchitect, Generation: issue.Generation, Linger: issue.Generation}, time.Now())); err != nil {
		t.Fatalf("close the tree: %v", err)
	}
	if err := runner.execute(ctx, mustOutboxRow(t, issue.Key, record.WorkspaceRemove{Linger: issue.Generation}, time.Now())); err != nil {
		t.Fatalf("remove the workspace: %v", err)
	}
	// Re-admission ends the linger, and the retired architect is relaunched.
	issue.LingerUntil = nil
	putOutboxIssue(t, pool, records, issue)
	if err := runner.execute(ctx, mustOutboxRow(t, issue.Key, start, time.Now())); err != nil {
		t.Fatalf("relaunch the retired architect: %v", err)
	}
	if launches := len(rt.CallsOf("Spawn")) + len(rt.CallsOf("Resume")); launches != 2 {
		t.Errorf("the runtime saw %d launches, want the start and the relaunch", launches)
	}
	if provisions != 0 || removals != 0 {
		t.Errorf("the daemon provisioned %d and removed %d host workspaces, want none", provisions, removals)
	}
	if _, err := os.Stat(filepath.Join(runner.stateDir, "workspaces")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the state directory has a workspaces directory (%v), want none", err)
	}
}

func workspaceRemovals(t *testing.T, pool *store.Pool) int {
	t.Helper()
	var count int
	if err := pool.QueryRow(context.Background(), `select count(*) from outbox where kind = 'workspace_remove'`).Scan(&count); err != nil {
		t.Fatalf("count workspace removal rows: %v", err)
	}
	return count
}

// A re-admission starts the root's architect again. The linger suspended it, so the start normally
// resumes it and the resume's ready tells it its tree. It is still running in two cases: its claim
// was mid-launch when the linger's suspend ran, which the machine ignores while launching, so it
// came up during the linger and was told nothing; or the re-admission's start ran before the
// linger's suspend. Then the start finds it working and only records itself: no ready follows, and
// without a catch-up the architect would sit through the new generation untold. The start tells
// it, as a ready would, for the launch that runs. A start that launches the claim tells nothing:
// its ready will.
func TestAStartThatFindsTheRootArchitectRunningTellsItItsTree(t *testing.T) {
	t.Parallel()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	ctx := context.Background()
	root := record.Issue{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION", Tree: "LEGION-208", Title: "Workflow", Phase: phase.Admitted, Generation: 1, Status: "in_progress", Rank: "U", LastDispatchSeq: 5}
	putOutboxIssue(t, pool, records, root)
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
	engine := workflow.New(records, workflow.Config{Project: "legion", Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps()}, quietLogger())
	admission := admit.New(records, engine, 2, "legion", quietLogger())
	runner := &outbox{
		dispatchProject: "LEGION",
		pool:            pool, records: records, supervisor: sup, tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		handlers: []intake.Handler{engine, admission}, now: time.Now, log: quietLogger(),
		provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
			return workspace.Workspace{Dir: t.TempDir(), Bookmark: "legion/LEGION-208"}, nil
		},
	}
	if err := runner.execute(ctx, mustOutboxRow(t, root.Key, record.SuperviseRequest{Op: "start", Tree: root.Tree, Role: claim.RoleArchitect, Generation: 1}, time.Now())); err != nil {
		t.Fatalf("start the architect: %v", err)
	}
	catchUpReasons := func() []string {
		t.Helper()
		rows, err := pool.Query(ctx, "select (payload->>'reason') || ' launch=' || (payload->'catch_up'->>'launch') from outbox where kind = 'notice' and payload->>'kind' = 'catch-up' order by id")
		if err != nil {
			t.Fatalf("read the catch-ups: %v", err)
		}
		told, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatalf("scan the catch-ups: %v", err)
		}
		return told
	}
	if told := catchUpReasons(); len(told) != 0 {
		t.Fatalf("the start that launched the architect queued catch-ups %q; want none before its ready", told)
	}
	token, err := claim.NewToken("legion", root.Key, claim.RoleArchitect)
	if err != nil {
		t.Fatalf("claim token: %v", err)
	}
	machine, _ := sup.Machine(token)
	launch := machine.Claim().Generation
	for _, ev := range []supervise.Event{
		supervise.StreamHello{Claim: token, Generation: launch},
		supervise.RequestRegister{Claim: token, Generation: launch, Session: "ses-architect", SessionFile: "/tmp/architect.jsonl"},
		supervise.RequestReady{Claim: token, Generation: launch, Session: "ses-architect"},
	} {
		if err := machine.Handle(ctx, ev); err != nil {
			t.Fatalf("handle %T: %v", ev, err)
		}
	}

	// The tree is re-admitted at generation 2 while that architect still runs.
	root.Generation = 2
	readmitOutboxRoot(t, pool, records, root)
	start := mustOutboxRow(t, root.Key, record.SuperviseRequest{Op: "start", Tree: root.Tree, Role: claim.RoleArchitect, Generation: 2}, time.Now())
	if err := runner.execute(ctx, start); err != nil {
		t.Fatalf("start the running architect for generation 2: %v", err)
	}
	told := catchUpReasons()
	want := fmt.Sprintf("the tree of LEGION-208 at generation 2 as the daemon records it now; start or resume it as your role says launch=%d", launch)
	if len(told) != 1 || told[0] != want || machine.Claim().State != supervise.StateReady {
		t.Fatalf("after the generation 2 start, catch-ups %q with the architect %s; want one, %q, and the architect left running", told, machine.Claim().State, want)
	}

	// That catch-up is delivered, and the same start row runs again (a retry after a lost finish).
	if _, err := pool.Exec(ctx, "delete from outbox"); err != nil {
		t.Fatalf("deliver the queued notices: %v", err)
	}
	if err := runner.execute(ctx, start); err != nil {
		t.Fatalf("retry the generation 2 start: %v", err)
	}
	if told := catchUpReasons(); len(told) != 0 {
		t.Fatalf("the retried start queued catch-ups %q; want none, the row having told the architect already", told)
	}
}

// A Dispatch write queued while its issue was open, which Dispatch then refuses with 409
// ISSUE_CLOSED because the issue was closed before the row ran, ends on that attempt instead of
// retrying for ever. The code is not PARENT_CONTENDED, so dispatch.PermanentRefusal calls the
// refusal permanent, and both Dispatch kinds take that reading (permanentRefusal): each row is
// finished with its architect's notice written in the finish's own transaction. Before, one
// dispatch_message row of a closed issue failed ISSUE_CLOSED once a minute for days with nobody
// told. The issue's tree has finished here, which is how a Dispatch issue usually comes to be
// closed, so neither notice reaches anyone either: the architect stopped with the tree
// (stoppedWithTree), and each notice is finished undelivered with its own line rather than
// published. So a closed issue costs the outbox one attempt per row and leaves it empty.
func TestADispatchRowForAnIssueClosedAfterItWasQueuedEndsAfterOneAttempt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	now := time.Now().UTC()
	// The root LEGION-1 lingers (its tree has finished) and its architect is suspended with it,
	// the pair stoppedWithTree reads. LEGION-2's notices are that root architect's, since
	// LEGION-2 has no sub-architect of its own running.
	noticeTree(t, pool, records, true)
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
	architectClaim(t, sup, "LEGION-1", supervise.StateSuspended)
	const body = "READY #42 at head\n\nthe rest of the packet"
	enqueueOutbox(t, pool, records, mustOutboxRow(t, "LEGION-2", record.MessagePost{Body: body}, now))
	// The status write carries no reason, so it makes the one Dispatch call its status is. Every
	// status row carries the kind whose rule the runner reads it by (record.StatusRowKind), so it
	// is built by that kind's own constructor rather than as a bare struct.
	enqueueOutbox(t, pool, records, mustOutboxRow(t, "LEGION-2",
		record.OrdinaryStatusWrite("done", "in_progress", ""), now))
	refusal := &dispatch.Error{Status: http.StatusConflict, Code: "ISSUE_CLOSED", Message: "issue is closed"}
	client := &outboxDispatch{issue: dispatch.Issue{Key: "LEGION-2", Status: "in_progress"}, postErr: refusal, statusErr: refusal}
	publisher := &holderPublisher{}
	logs := &syncBuffer{}
	runner := &outbox{
		project: "legion", dispatchProject: "LEGION", log: slog.New(slog.NewJSONHandler(logs, nil)),
		pool: pool, records: records, dispatch: client, notices: publisher, supervisor: sup,
		now: func() time.Time { return now },
	}

	// dispatchRows is every Dispatch row the outbox holds, by id, with the attempts it has made
	// and when it next runs: a finished row leaves none of itself, a retried row leaves one.
	type dispatchRow struct {
		Kind     string
		Attempts int
		NextAt   time.Time
	}
	dispatchRows := func() map[int64]dispatchRow {
		t.Helper()
		rows, err := pool.Query(ctx, `select id, kind, attempts, next_at from outbox
			where kind = any($1::text[]) order by id`,
			[]string{string(record.OutboxKindDispatchMessage), string(record.OutboxKindDispatchStatus)})
		if err != nil {
			t.Fatalf("read the Dispatch rows: %v", err)
		}
		defer rows.Close()
		held := map[int64]dispatchRow{}
		for rows.Next() {
			var id int64
			var row dispatchRow
			if err := rows.Scan(&id, &row.Kind, &row.Attempts, &row.NextAt); err != nil {
				t.Fatalf("read the Dispatch rows: %v", err)
			}
			held[id] = row
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("read the Dispatch rows: %v", err)
		}
		return held
	}
	var messageRow, statusRow int64
	queued := dispatchRows()
	for id, row := range queued {
		switch row.Kind {
		case string(record.OutboxKindDispatchMessage):
			messageRow = id
		case string(record.OutboxKindDispatchStatus):
			statusRow = id
		}
	}
	if messageRow == 0 || statusRow == 0 {
		t.Fatalf("queued Dispatch rows %+v, want one message and one status write", queued)
	}

	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("run the outbox: %v", err)
	}

	// Each row made its one call and met the refusal there.
	if len(client.messages) != 1 || !strings.Contains(client.messages[0], "READY #42 at head") {
		t.Fatalf("messages posted = %q, want the one attempt the refused message is", client.messages)
	}
	if fmt.Sprint(client.statuses) != "[done]" {
		t.Fatalf("statuses written = %v, want the one attempt the refused status write is", client.statuses)
	}
	// The rows' attempts never reached 2, read from what the run left: a row the outbox finished
	// is deleted, so no Dispatch row is in the outbox at all — none retried with attempts 1 and a
	// next_at past this run, none with more — and the one call each above is every call either
	// row will ever make. A retry would leave its row here, which is what this reports.
	if left := dispatchRows(); len(left) != 0 {
		t.Fatalf("Dispatch rows left after one run at %s: %+v; want both finished on their first attempt rather than retried",
			now.Format(time.RFC3339Nano), left)
	}

	// refusalNotice is one of the notices the refusals wrote, by row id, so that the two can be
	// told apart from the rows left behind later.
	type refusalNotice struct {
		id     int64
		notice record.Notice
	}
	refusalNotices := func() []refusalNotice {
		t.Helper()
		rows, err := pool.Query(ctx, "select id, payload from outbox where kind = $1 order by id", string(record.OutboxKindNotice))
		if err != nil {
			t.Fatalf("read the notice rows: %v", err)
		}
		defer rows.Close()
		var written []refusalNotice
		for rows.Next() {
			var row refusalNotice
			var payload []byte
			if err := rows.Scan(&row.id, &payload); err != nil {
				t.Fatalf("read the notice rows: %v", err)
			}
			if err := json.Unmarshal(payload, &row.notice); err != nil {
				t.Fatalf("decode the notice of row %d: %v", row.id, err)
			}
			written = append(written, row)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("read the notice rows: %v", err)
		}
		return written
	}
	var messageNotice, statusNotice refusalNotice
	written := refusalNotices()
	for _, row := range written {
		switch {
		case strings.Contains(row.notice.Reason, "READY #42 at head"):
			messageNotice = row
		case strings.Contains(row.notice.Reason, "The status done is not set"):
			statusNotice = row
		}
	}
	if len(written) != 2 || messageNotice.id == 0 || statusNotice.id == 0 {
		t.Fatalf("notice rows after the run = %+v, want one naming the refused message and one the refused status write", written)
	}
	for _, tc := range []struct {
		name string
		row  refusalNotice
	}{
		{"the refused message", messageNotice},
		{"the refused status write", statusNotice},
	} {
		if tc.row.notice.Kind != "message-refused" || tc.row.notice.Role != claim.RoleArchitect ||
			!strings.Contains(tc.row.notice.Reason, refusal.Error()) {
			t.Fatalf("the notice of %s = %+v, want a message-refused notice to the architect carrying %q",
				tc.name, tc.row.notice, refusal.Error())
		}
	}

	// rowOf is the outbox row a log line names.
	rowOf := func(line map[string]any) int64 {
		t.Helper()
		number, ok := line["row"].(float64)
		if !ok {
			t.Fatalf("the log line %v names no row", line)
		}
		return int64(number)
	}
	for _, tc := range []struct {
		name, text string
		row        int64
	}{
		{"the refused message", "outbox Dispatch message refused and dropped; its architect is told", messageRow},
		{"the refused status write", "outbox status write refused by Dispatch; its architect is told what the issue holds now", statusRow},
	} {
		lines := loggedLines(t, logs.String(), tc.text)
		if len(lines) != 1 {
			t.Fatalf("logged %q %d times for %s, want once: %s", tc.text, len(lines), tc.name, logs.String())
		}
		if rowOf(lines[0]) != tc.row || lines[0]["issue"] != "LEGION-2" ||
			!strings.Contains(fmt.Sprint(lines[0]["error"]), refusal.Error()) {
			t.Fatalf("the line for %s = %v, want it naming row %d, LEGION-2 and Dispatch's %q",
				tc.name, lines[0], tc.row, refusal.Error())
		}
	}

	// The notices the finishes wrote run on the next drain, and reach nobody: the architect that
	// owns them stopped with the tree that finished, so each is finished undelivered with its own
	// line rather than published.
	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("run the outbox notices: %v", err)
	}
	if attempts, delivered := publisher.snapshot(); attempts != 0 || len(delivered) != 0 {
		t.Fatalf("published %d notices (%+v), want none to an architect stopped with its finished tree", attempts, delivered)
	}
	const undelivered = "outbox notice finished undelivered: its architect stopped with its finished tree"
	told := map[int64]bool{}
	lines := loggedLines(t, logs.String(), undelivered)
	for _, line := range lines {
		told[rowOf(line)] = true
	}
	if len(lines) != 2 || !told[messageNotice.id] || !told[statusNotice.id] {
		t.Fatalf("logged %q for rows %v, want it once for the refused message's notice %d and once for the status write's %d: %s",
			undelivered, told, messageNotice.id, statusNotice.id, logs.String())
	}
	if remaining := outboxRows(t, pool); remaining != 0 {
		t.Fatalf("%d rows left in the outbox, want the refusals and their notices all finished", remaining)
	}
}

// The router's 404 of a Dispatch with no route for a write ("no route for …", dispatch.NoRoute)
// ends a status write, a message post and a claim release on their first attempt, each with its
// follow-up, as any coded 404 does (dispatch.PermanentRefusal): their routes stand on every
// Dispatch, so that answer means a dispatch_url that reaches no Dispatch of the project's, and a
// status write left waiting would hold every later status write of its issue behind it (the
// store's outboxInOrder). The status write's finish queues the architect's notice that the status
// is not set, the message post's the architect's notice of the message it did not post, and the
// claim release's tells nobody; each logs its line. A step record that meets the same answer in the
// same run waits (waitsForTheRoute): it stays for its retry, logged as a wait and never as a
// failure, since a Dispatch older than the record lane serves no route of it yet.
func TestTheRoutersNotFoundEndsADispatchWriteAndAStepRecordWaitsOnIt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		kind    record.OutboxKind
		payload record.OutboxPayload
		// route is the request the write makes, and meets gives that request the router's 404.
		route string
		meets func(d *outboxDispatch, noRoute error)
		// logged is the line the finish logs, and told a part of the architect's notice it queues,
		// "" where it queues none.
		logged, told string
	}{
		{name: "a status write", kind: record.OutboxKindDispatchStatus, payload: record.OrdinaryStatusWrite("done", "in_progress", ""),
			route: "PATCH /api/v1/issues/LEGION-2", meets: func(d *outboxDispatch, noRoute error) { d.statusErr = noRoute },
			logged: "outbox status write refused by Dispatch; its architect is told what the issue holds now", told: "The status done is not set"},
		{name: "a message post", kind: record.OutboxKindDispatchMessage, payload: record.MessagePost{Body: "READY #42 at head\n\nthe rest of the packet"},
			route: "POST /api/v1/issues/LEGION-2/messages", meets: func(d *outboxDispatch, noRoute error) { d.postErr = noRoute },
			logged: "outbox Dispatch message refused and dropped; its architect is told", told: "READY #42 at head"},
		{name: "a claim release", kind: record.OutboxKindClaimRelease, payload: record.ClaimRelease{},
			route: "GET /api/v1/issues/LEGION-2", meets: func(d *outboxDispatch, noRoute error) { d.getErr = noRoute },
			logged: claimRefusedLine},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := isolatedOutboxPool(t)
			records := record.NewStore()
			now := time.Now().UTC()
			noticeTree(t, pool, records, true)
			sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
			architectClaim(t, sup, "LEGION-1", supervise.StateSuspended)
			started := now.Add(-time.Minute)
			enqueueOutbox(t, pool, records, mustOutboxRow(t, "LEGION-2", tc.payload, now))
			enqueueOutbox(t, pool, records, mustOutboxRow(t, "LEGION-2", record.StepRecord{ID: "1f2e3d4c-5b6a-5978-8a9b-0c1d2e3f4a5b",
				Task: "default", Step: 2, Kind: "step", Role: "implementer", Type: "implementation",
				Agent: "legion-legion-legion-2-implementer", Generation: 1, StartedAt: &started}, now))
			noRoute := &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND", Message: "no route for " + tc.route}
			noStepRoute := &dispatch.Error{Status: http.StatusNotFound, Code: "NOT_FOUND",
				Message: "no route for PUT /api/v1/issues/LEGION-2/steps/1f2e3d4c-5b6a-5978-8a9b-0c1d2e3f4a5b"}
			client := &outboxDispatch{issue: dispatch.Issue{Key: "LEGION-2", Status: "in_progress"}, recordErr: noStepRoute}
			tc.meets(client, noRoute)
			logs := &syncBuffer{}
			runner := &outbox{
				project: "legion", dispatchProject: "LEGION", log: slog.New(slog.NewJSONHandler(logs, nil)),
				pool: pool, records: records, dispatch: client, notices: &holderPublisher{}, supervisor: sup,
				now: func() time.Time { return now },
			}
			if err := runner.RunOnce(ctx); err != nil {
				t.Fatalf("run the outbox: %v", err)
			}

			attemptsOf := func(kind record.OutboxKind) []int {
				t.Helper()
				rows, err := pool.Query(ctx, `select attempts from outbox where kind = $1 order by id`, string(kind))
				if err != nil {
					t.Fatalf("read the %s rows: %v", kind, err)
				}
				attempts, err := pgx.CollectRows(rows, pgx.RowTo[int])
				if err != nil {
					t.Fatalf("read the %s rows: %v", kind, err)
				}
				return attempts
			}
			if left := attemptsOf(tc.kind); len(left) != 0 {
				t.Errorf("the row of %s stands after the router's 404 with attempts %v, want it ended on its first attempt", tc.name, left)
			}
			if lines := loggedLines(t, logs.String(), tc.logged); len(lines) != 1 || !strings.Contains(fmt.Sprint(lines[0]["error"]), noRoute.Message) {
				t.Errorf("logged %q %d times, want once naming the router's %q: %s", tc.logged, len(lines), noRoute.Message, logs.String())
			}
			rows, err := pool.Query(ctx, "select payload from outbox where kind = $1 order by id", string(record.OutboxKindNotice))
			if err != nil {
				t.Fatalf("read the notice rows: %v", err)
			}
			payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
			if err != nil {
				t.Fatalf("read the notice rows: %v", err)
			}
			var told []record.Notice
			for _, payload := range payloads {
				var notice record.Notice
				if err := json.Unmarshal(payload, &notice); err != nil {
					t.Fatalf("decode a notice: %v", err)
				}
				told = append(told, notice)
			}
			switch {
			case tc.told == "" && len(told) != 0:
				t.Errorf("notices queued = %+v, want none: the finish of %s tells nobody", told, tc.name)
			case tc.told != "" && (len(told) != 1 || told[0].Kind != "message-refused" || told[0].Role != claim.RoleArchitect ||
				!strings.Contains(told[0].Reason, tc.told) || !strings.Contains(told[0].Reason, noRoute.Message)):
				t.Errorf("notices queued = %+v, want the architect's one message-refused notice saying %q, naming %q", told, tc.told, noRoute.Message)
			}

			if left := attemptsOf(record.OutboxKindStepRecord); !slices.Equal(left, []int{1}) {
				t.Errorf("the step record's rows after the router's 404 have attempts %v, want the one row kept for its retry after 1", left)
			}
			waited := loggedLines(t, logs.String(), `"msg":"outbox row waits"`)
			if len(waited) != 1 || !strings.Contains(fmt.Sprint(waited[0]), "step_record") {
				t.Errorf("logged %d waits, want the step record's one: %s", len(waited), logs.String())
			}
			if failed := loggedLines(t, logs.String(), "outbox row failed"); len(failed) != 0 {
				t.Errorf("logged %d failed attempts, want none: the row of %s ended and the step record waits: %s", len(failed), tc.name, logs.String())
			}
		})
	}
}

// openOutboxStore is a store on the test database pool answers, for a rig whose supervisor reads
// a claim through the store itself rather than through its machines (supervisor.Step).
func openOutboxStore(t *testing.T, pool *store.Pool) *store.Store {
	t.Helper()
	st, err := store.Open(context.Background(), pool.Config().ConnString())
	if err != nil {
		t.Fatalf("open a store on the test database: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}
