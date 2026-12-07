package api

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/admit"
	"github.com/sjawhar/legion/daemon/internal/blockers"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/credential"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/testrank"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// adoptionTree is the live tree each release here releases into, and adoptionChild the issue that
// queued in admission as a root of its own before a person made it a child of that tree.
// adoptionFiller is the root of another live tree, at work and holding an admission slot of its
// own (newAdoptionHarness says why).
const adoptionTree, adoptionChild, adoptionFiller = "LEGION-168", "LEGION-214", "LEGION-160"

// adoptionHarness is the API wired to the daemon's two handlers, the workflow's and admission's,
// with adoptionTree holding an admission slot and its design gate approved, so a todo child that
// enters the tree starts planning at once.
type adoptionHarness struct {
	*harness
	records   record.Store
	engine    *workflow.Engine
	admission *admit.Admission
	statuses  *statusRecorder
	architect liveClaim
}

func newAdoptionHarness(t *testing.T, cap int) *adoptionHarness {
	t.Helper()
	h := newHarness(t)
	records := record.NewStore()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	engine := workflow.New(records, workflow.Config{Project: testDispatchProject, Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps(), Linger: time.Hour}, log)
	admission := admit.New(records, engine, cap, testDispatchProject, log)
	statuses := &statusRecorder{issues: map[string]dispatch.Issue{
		adoptionTree: {Key: adoptionTree, ResolvedRepo: "acme/widgets", Status: "in_progress"},
	}}
	// The engine and admission file this harness's issues, and so their mirror rows, under
	// testDispatchProject; the release reads what its children wait on from the same rows. The
	// handlers are the daemon's own, in its order (daemon/workflow.go): the mirror writes what each
	// observation says an issue waits on before the engine behind it judges that issue.
	h.serveWith(Options{
		Steps:      config.DesignGateRootIssues.Steps(),
		Supervisor: h.supervisor, BootTokens: h.tokens, Project: testProject, DispatchProject: testDispatchProject, OperatorToken: testOperatorToken,
		Controller: h.store, Grants: credential.New(nil), Pool: h.store.Pool(), Record: records,
		Handlers: []intake.Handler{blockers.NewMirror(records, testDispatchProject), engine, admission}, Dispatch: statuses,
	})
	approved := 1
	h.recordIssue(record.Issue{Key: adoptionTree, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: adoptionTree, Project: testDispatchProject, Title: adoptionTree, Phase: phase.Planning, Generation: 1, Status: "in_progress", HandedOver: true, Rank: "A"})
	if err := store.Transact(context.Background(), h.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		if err := records.PutSlot(context.Background(), tx, record.Slot{Issue: adoptionTree, Index: 0, AdmittedAt: time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC)}); err != nil {
			return err
		}
		return records.PutGate(context.Background(), tx, record.DesignGate{Issue: adoptionTree, ArtifactID: "7d1e3a5c-9b2f-4c6e-8a40-3f5d7b9e1c26", LatestVersion: 1, ApprovedVersion: &approved})
	}); err != nil {
		t.Fatalf("seed the live tree: %v", err)
	}
	h.openTree(t, testDispatchProject, adoptionTree)
	// Where the cap is the root's one slot, another tree's issue at work holds a slot too. The root
	// an adopted child joins under now waits on that open child in awaiting_children and holds no
	// slot (dispatch://INFRA-3320 R11), so its own row would go to the child; this issue keeps the
	// cap full for what those tests check, which is the adoption and the wait in the line. A harness
	// of a larger cap seeds none, for the tests that read one of its slots standing free. The
	// slot's index is one no test seeds a slot of its own at.
	if cap == 1 {
		h.recordIssue(record.Issue{Key: adoptionFiller, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: adoptionFiller, Project: testDispatchProject, Title: adoptionFiller, Phase: phase.Implementing, Generation: 1, Status: "in_progress", HandedOver: true, Rank: "0"})
		if err := store.Transact(context.Background(), h.store.Pool(), func(_ context.Context, tx pgx.Tx) error {
			return records.PutSlot(context.Background(), tx, record.Slot{Issue: adoptionFiller, Index: 9, AdmittedAt: time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC)})
		}); err != nil {
			t.Fatalf("seed the slot of %s: %v", adoptionFiller, err)
		}
		h.openTree(t, testDispatchProject, adoptionFiller)
	}
	return &adoptionHarness{harness: h, records: records, engine: engine, admission: admission, statuses: statuses,
		architect: newLiveClaim(t, h, adoptionTree, claim.RoleArchitect)}
}

// apply applies fact through both handlers, as the daemon's intake does.
func (a *adoptionHarness) apply(id string, fact intake.Fact) {
	a.t.Helper()
	if _, err := intake.ApplyFact(context.Background(), a.store.Pool(), "test", id, fact, a.rankHandlers...); err != nil {
		a.t.Fatalf("apply %s: %v", id, err)
	}
	testrank.Drain(a.t, a.store.Pool(), a.rankHandlers...)
}

// observe applies one Dispatch event of key under no parent or parent.
func (a *adoptionHarness) observe(key string, seq int64, status, parent string, handed bool) {
	a.t.Helper()
	a.apply(fmt.Sprintf("%s-%d-%s", key, seq, status), intake.DispatchIssue{Key: key, ResolvedRepo: "acme/widgets", Seq: seq, Type: "issue.updated",
		Status: status, Title: key, Parent: parent, Rank: "B", HandedOver: handed})
}

// shows makes Dispatch show key at status under parent, at sequence seq.
func (a *adoptionHarness) shows(key, status, parent string, seq int64, handed bool) {
	a.statuses.issues[key] = dispatch.Issue{Key: key, ResolvedRepo: "acme/widgets", Title: key, Status: status, Parent: &parent, Rank: "B", HandedOver: handed, LastSeq: seq}
}

// release is the architect's wave release of keys, answered: a caller holds a refusal to its code
// with refused.
func (a *adoptionHarness) release(keys ...string) *httptest.ResponseRecorder {
	a.t.Helper()
	return a.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{"grantId": a.architect.grant(a.t), "issues": keys}, nil)
}

// assertTheArchitectsBacklogStands is the architect of adoptionTree writing backlog on key in
// Dispatch (ownersBacklog). The daemon takes that write as a person's move because that architect
// owns key in its tree: key leaves the workflow as a child of adoptionTree, at phase done with no
// linger of its own.
func (a *adoptionHarness) assertTheArchitectsBacklogStands(key string) {
	a.t.Helper()
	ownersBacklog(a.t, a.harness, []intake.Handler{blockers.NewMirror(a.records, testDispatchProject), a.engine, a.admission}, a.statuses, a.architect, key)
	if got := a.record(key); got.Tree != adoptionTree || got.Lingers() {
		a.t.Fatalf("%s after the backlog of the architect of %s = %#v, want it out of the workflow as a child of that tree, with no linger of its own", key, adoptionTree, got)
	}
}

func (a *adoptionHarness) record(key string) record.Issue {
	a.t.Helper()
	got := recordedChild(a.t, a.harness, key)
	if got == nil {
		a.t.Fatalf("%s is not recorded", key)
	}
	return *got
}

// count is the number of rows query counts.
func (a *adoptionHarness) count(query string, args ...any) int {
	a.t.Helper()
	var n int
	if err := a.store.Pool().QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		a.t.Fatalf("count %q: %v", query, err)
	}
	return n
}

// plannerStarts is the number of planner starts queued for key in tree at generation that carry
// a task. A phase worker's start is one such row (workflow.StartOrOwe); a start with no task is
// a role admission brings back beside it, which asks that role nothing.
func (a *adoptionHarness) plannerStarts(key, tree string, generation uint64) int {
	a.t.Helper()
	return a.count(`select count(*) from outbox where issue = $1 and kind = 'supervise' and payload->>'op' = 'start'
		and payload->>'role' = $2 and payload->>'tree' = $3 and (payload->>'generation')::bigint = $4
		and coalesce(payload->>'task', '') <> ''`, key, string(claim.RolePlanner), tree, int64(generation))
}

func (a *adoptionHarness) slotted(key string) bool {
	a.t.Helper()
	return a.count(`select count(*) from slots where issue = $1`, key) > 0
}

// waiting is the keys of admission's waiting line, judged by blockers.JudgeLine from the stored
// state: the held set (record.LineFacts.Held), the children-first waits
// (record.LineFacts.ChildWaits) and the waits of started issues (record.LineFacts.Waits). It
// runs none of the releases a pass runs before it judges the line.
func (a *adoptionHarness) waiting() []string {
	a.t.Helper()
	var keys []string
	if err := store.Transact(context.Background(), a.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		issues, err := a.records.Issues(context.Background(), tx)
		if err != nil {
			return err
		}
		slots, err := a.records.Slots(context.Background(), tx)
		if err != nil {
			return err
		}
		facts, err := record.ReadLineFacts(context.Background(), tx, a.records, testDispatchProject, issues, nil)
		if err != nil {
			return err
		}
		_, _, line, _, err := blockers.JudgeLine(context.Background(), tx, a.records, testDispatchProject, issues, slots, facts, nil, time.Now())
		if err != nil {
			return err
		}
		for _, entry := range line {
			keys = append(keys, entry.Issue.Key)
		}
		return nil
	}); err != nil {
		a.t.Fatalf("read the waiting line: %v", err)
	}
	return keys
}

// assertJoinedAndWaiting asserts key has joined adoptionTree at generation and stands where the
// adoption left it: at admitted, with no planner start, waiting in the line for a slot of its
// own. A child is an issue the admission cap counts now, so a tree whose one slot its root holds
// starts nothing more until a slot frees; the adoption's job is to put the issue in the tree,
// and the line's is to start it.
func (a *adoptionHarness) assertJoinedAndWaiting(key string, generation uint64) {
	a.t.Helper()
	got := a.record(key)
	if got.Tree != adoptionTree || got.Phase != phase.Admitted || got.Generation != generation {
		a.t.Fatalf("%s = %#v, want it admitted in the tree of %s at generation %d", key, got, adoptionTree, generation)
	}
	if starts := a.plannerStarts(key, adoptionTree, generation); starts != 0 {
		a.t.Fatalf("%s has %d planner starts queued in %s at generation %d, want none until it holds a slot", key, starts, adoptionTree, generation)
	}
	if a.slotted(key) || !slices.Contains(a.waiting(), key) {
		a.t.Fatalf("%s holds a slot or is not in the line (waiting %q), want it waiting for one in the tree of %s", key, a.waiting(), adoptionTree)
	}
}

// assertJoinedAndPlanning asserts key runs in adoptionTree, planning at generation under its open
// gate with its planner's start queued, and holds a slot of its own, out of the waiting line:
// planning keeps a slot (record.SlotRule.PhaseKeepsSlot).
func (a *adoptionHarness) assertJoinedAndPlanning(key string, generation uint64) {
	a.t.Helper()
	got := a.record(key)
	if got.Tree != adoptionTree || got.Phase != phase.Planning || got.Generation != generation {
		a.t.Fatalf("%s = %#v, want it planning in the tree of %s at generation %d", key, got, adoptionTree, generation)
	}
	if starts := a.plannerStarts(key, adoptionTree, generation); starts != 1 {
		a.t.Fatalf("%s has %d planner starts queued in %s at generation %d, want one", key, starts, adoptionTree, generation)
	}
	// A child at work holds a slot of its own now, since the cap counts the issues at work
	// rather than the trees, and an issue that holds one is never in the line.
	if !a.slotted(key) || slices.Contains(a.waiting(), key) {
		a.t.Fatalf("%s holds no slot or is in the line (waiting %q), want it holding one and out of the line: it runs in the tree of %s", key, a.waiting(), adoptionTree)
	}
}

// A labelled root that queued in admission and was then made a child of a live tree in Dispatch,
// whose re-parent event has not reached the daemon, is adopted by one release: Dispatch already
// shows it todo, so the release writes nothing, and the answer comes once the record runs it in the
// tree, planning under the open gate. Before, the release counted the record as released whatever
// its tree, and park_child answered ISSUE_OUTSIDE_TREE (INFRA-214).
func TestReleaseAdoptsAQueuedRootDispatchShowsTodo(t *testing.T) {
	a := newAdoptionHarness(t, 1)
	a.observe(adoptionChild, 1, "todo", "", true)
	if got := a.record(adoptionChild); got.Tree != adoptionChild || got.Parent != nil || !reflect.DeepEqual(a.waiting(), []string{adoptionChild}) {
		t.Fatalf("%s = %#v, waiting %q; want it queued as a root of its own with no parent recorded", adoptionChild, got, a.waiting())
	}
	a.shows(adoptionChild, "todo", adoptionTree, 2, true)

	if recorder := a.release(adoptionChild); recorder.Code != http.StatusOK {
		t.Fatalf("release of %s = %d %s, want released", adoptionChild, recorder.Code, recorder.Body)
	}
	a.assertJoinedAndWaiting(adoptionChild, 2)
	if got := a.record(adoptionChild); got.Parent == nil || *got.Parent != adoptionTree {
		t.Fatalf("%s's parent = %v, want %s, the parent the release read", adoptionChild, got.Parent, adoptionTree)
	}
	if len(a.statuses.writes) != 0 {
		t.Fatalf("Dispatch writes = %#v, want none: the child is already todo", a.statuses.writes)
	}
	a.assertTheArchitectsBacklogStands(adoptionChild)
}

// A queued root the release adopts that waits on an unfinished Dispatch issue joins the tree and
// is held there by its blocker, never started: the release answers it released and held, naming
// the issue it waits on, and started names it only for a child the adoption actually started.
func TestReleaseAdoptsAQueuedRootThatWaitsOnAnUnfinishedIssueAndAnswersItHeld(t *testing.T) {
	a := newAdoptionHarness(t, 1)
	const blocker = "LEGION-400"
	a.observe(adoptionChild, 1, "todo", "", true)
	if err := store.Transact(context.Background(), a.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		for _, reading := range []record.DispatchReading{
			{Key: adoptionChild, Project: testDispatchProject, Seq: 1,
				Status: record.Carry("todo"), Parent: record.Carry(""), Blockers: record.Carry([]string{blocker})},
			{Key: blocker, Project: testDispatchProject, Seq: 1,
				Status: record.Carry("in_progress"), Parent: record.Carry(""), Blockers: record.Carry[[]string](nil)},
		} {
			if err := a.records.PutDispatchIssue(context.Background(), tx, reading); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed the mirror: %v", err)
	}
	a.shows(adoptionChild, "todo", adoptionTree, 2, true)
	shown := a.statuses.issues[adoptionChild]
	shown.BlockedBy = []string{blocker}
	a.statuses.issues[adoptionChild] = shown

	recorder := a.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{"grantId": a.architect.grant(t), "issues": []string{adoptionChild}}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("release of %s = %d: %s", adoptionChild, recorder.Code, recorder.Body)
	}
	var response WaveReleaseResponse
	decodeInto(t, recorder, &response)
	want := WaveReleaseResponse{Released: []string{adoptionChild}, Started: []string{}, Held: []HeldChild{{Issue: adoptionChild, BlockedBy: []string{blocker}}}}
	if !reflect.DeepEqual(response, want) {
		t.Fatalf("release answer = %#v, want %#v", response, want)
	}
	if got := a.record(adoptionChild); got.Tree != adoptionTree || got.Phase != phase.Admitted || got.Generation != 2 {
		t.Fatalf("%s = %#v, want it held admitted in the tree of %s at generation 2", adoptionChild, got, adoptionTree)
	}
	if starts := a.plannerStarts(adoptionChild, adoptionTree, 2); starts != 0 {
		t.Fatalf("%s has %d planner starts queued, want none while %s is unfinished", adoptionChild, starts, blocker)
	}
	if a.slotted(adoptionChild) || slices.Contains(a.waiting(), adoptionChild) {
		t.Fatalf("%s holds or waits for a slot (waiting %q), want neither: it is held in the tree of %s", adoptionChild, a.waiting(), adoptionTree)
	}
}

// A queued root that left the line for backlog, lingering as a root of its own, and was then made
// a child of a live tree is in the tree when its release answers, and runs there from the release's
// own todo write, which the record takes in the request (recordOwnStatusWrite), as it takes any
// parked child's todo; that write's event, once delivered, changes nothing.
func TestReleaseAdoptsAQueuedRootFromBacklog(t *testing.T) {
	a := newAdoptionHarness(t, 1)
	a.observe(adoptionChild, 1, "todo", "", true)
	a.observe(adoptionChild, 2, "backlog", "", true)
	if got := a.record(adoptionChild); got.Tree != adoptionChild || got.Phase != phase.Done || !got.Lingers() {
		t.Fatalf("%s = %#v, want its own tree lingering at done", adoptionChild, got)
	}
	a.shows(adoptionChild, "backlog", adoptionTree, 3, true)

	if recorder := a.release(adoptionChild); recorder.Code != http.StatusOK {
		t.Fatalf("release of %s = %d %s, want released", adoptionChild, recorder.Code, recorder.Body)
	}
	if got := a.record(adoptionChild); got.Tree != adoptionTree || got.Generation != 3 || got.Phase != phase.Admitted || got.LastDispatchSeq != 4 || got.Lingers() {
		t.Fatalf("%s when the release answered = %#v, want it admitted in the tree of %s at generation 3, at its write's sequence 4, no linger of its own", adoptionChild, got, adoptionTree)
	}
	if want := []statusWrite{{issue: adoptionChild, status: "todo", seq: 3}}; !reflect.DeepEqual(a.statuses.writes, want) {
		t.Fatalf("Dispatch writes = %#v, want %#v", a.statuses.writes, want)
	}

	// The daemon's own todo write reaches the daemon as Dispatch's event.
	a.apply("todo-echo", intake.DispatchIssue{Key: adoptionChild, ResolvedRepo: "acme/widgets", Seq: 4, Type: "issue.updated",
		Status: "todo", Title: adoptionChild, Parent: adoptionTree, Rank: "B", HandedOver: true, DaemonActor: true})
	got := a.record(adoptionChild)
	a.assertJoinedAndWaiting(adoptionChild, got.Generation)
	a.assertTheArchitectsBacklogStands(adoptionChild)
}

// The state INFRA-214 reached: queued with the label, moved to backlog (its own tree lingers), the
// label taken off, then todo again, which re-admits nothing without the label and leaves the record
// todo at done, its linger's close and suspend still queued. One release runs it in the live tree,
// and that old linger's expiry closes nothing of it.
func TestReleaseAdoptsTheStateInfra214Reached(t *testing.T) {
	a := newAdoptionHarness(t, 1)
	a.observe(adoptionChild, 1, "todo", "", true)
	a.observe(adoptionChild, 2, "backlog", "", true)
	a.observe(adoptionChild, 3, "backlog", "", false)
	a.observe(adoptionChild, 4, "todo", "", false)
	queued := a.record(adoptionChild)
	g := queued.Generation
	if queued.Tree != adoptionChild || queued.Status != "todo" || queued.HandedOver || queued.Phase != phase.Done || !queued.Lingers() {
		t.Fatalf("%s = %#v, want its own tree, todo without the label, done and lingering", adoptionChild, queued)
	}
	if closes := a.count(`select count(*) from outbox where issue = $1 and kind = 'linger_close' and (payload->>'generation')::bigint = $2`, adoptionChild, int64(g)); closes != 1 {
		t.Fatalf("%s has %d linger closes at generation %d queued, want one", adoptionChild, closes, g)
	}
	if suspends := a.count(`select count(*) from outbox where issue = $1 and kind = 'issue_suspend' and payload->>'tree' = $1 and (payload->>'generation')::bigint = $2`, adoptionChild, int64(g)); suspends != 1 {
		t.Fatalf("%s has %d issue suspends of its own tree at generation %d queued, want one", adoptionChild, suspends, g)
	}
	a.shows(adoptionChild, "todo", adoptionTree, 5, false)

	if recorder := a.release(adoptionChild); recorder.Code != http.StatusOK {
		t.Fatalf("release of %s = %d %s, want released", adoptionChild, recorder.Code, recorder.Body)
	}
	a.assertJoinedAndWaiting(adoptionChild, g+1)
	if len(a.statuses.writes) != 0 {
		t.Fatalf("Dispatch writes = %#v, want none: the child is already todo", a.statuses.writes)
	}
	adopted := a.record(adoptionChild)

	a.apply("old-linger-expired", intake.LingerExpired{Issue: adoptionChild, Generation: g})
	if closes := a.count(`select count(*) from outbox where issue = $1 and kind = 'supervise' and payload->>'op' = 'tree_close'`, adoptionChild); closes != 0 {
		t.Fatalf("%s has %d tree closes queued after its old linger expired, want none", adoptionChild, closes)
	}
	if removals := a.count(`select count(*) from outbox where issue = $1 and kind = 'workspace_remove'`, adoptionChild); removals != 0 {
		t.Fatalf("%s has %d workspace removals queued after its old linger expired, want none", adoptionChild, removals)
	}
	if got := a.record(adoptionChild); !reflect.DeepEqual(got, adopted) {
		t.Fatalf("%s after its old linger expired = %#v, want it unchanged from %#v", adoptionChild, got, adopted)
	}
	a.assertTheArchitectsBacklogStands(adoptionChild)
}

// A labelled todo issue under a backlog child of the live tree, which the tree's architect has not
// released, is recorded as a root of its own that waits for no slot (its preparation read the tree
// above its unrecorded parent). One release of it runs it in the tree, planning under the open
// gate, its parent recorded as the backlog child it sits under.
func TestReleaseAdoptsAHeldRootUnderAnUnreleasedChild(t *testing.T) {
	const parent = "LEGION-169"
	a := newAdoptionHarness(t, 2)
	a.apply("queued", intake.DispatchIssue{Key: adoptionChild, ResolvedRepo: "acme/widgets", Seq: 1, Type: "issue.updated", Status: "todo",
		Title: adoptionChild, Parent: parent, Rank: "B", HandedOver: true, Ancestry: []string{parent, adoptionTree}})
	if got := a.record(adoptionChild); got.Tree != adoptionChild || a.slotted(adoptionChild) || len(a.waiting()) != 0 {
		t.Fatalf("%s = %#v, waiting %q; want it recorded as a root of its own that waits for no slot", adoptionChild, got, a.waiting())
	}
	a.shows(adoptionChild, "todo", parent, 1, true)
	a.shows(parent, "backlog", adoptionTree, 1, false)

	if recorder := a.release(adoptionChild); recorder.Code != http.StatusOK {
		t.Fatalf("release of %s = %d %s, want released", adoptionChild, recorder.Code, recorder.Body)
	}
	a.assertJoinedAndPlanning(adoptionChild, 2)
	if got := a.record(adoptionChild); got.Parent == nil || *got.Parent != parent {
		t.Fatalf("%s's parent = %v, want %s", adoptionChild, got.Parent, parent)
	}
	if len(a.statuses.writes) != 0 {
		t.Fatalf("Dispatch writes = %#v, want none: the child is already todo", a.statuses.writes)
	}
	a.assertTheArchitectsBacklogStands(adoptionChild)
}

// A child the release cannot adopt is refused with the reason, naming the child, and nothing is
// written: a root that ran as a tree of its own, one the operator runs a tree under, one carrying
// a run handed over to it, and a child running in another live tree. In a wave, one such child
// refuses the whole wave: an adoptable child beside it stays queued where it was, takes no slot
// that stands free, and no Dispatch write is made.
func TestReleaseRefusesAChildItCannotAdopt(t *testing.T) {
	const other, otherChild = "LEGION-300", "LEGION-301"
	project, err := claim.ProjectToken(testProject)
	if err != nil {
		t.Fatal(err)
	}
	queuedRoot := func(key, rank string) record.Issue {
		return record.Issue{Key: key, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: testDispatchProject, Title: key, Tree: key,
			Phase: phase.Admitted, Generation: 1, Status: "todo", DispatchStatus: "todo", Rank: rank, HandedOver: true, LastDispatchSeq: 1}
	}
	seed := func(a *adoptionHarness, write func(tx pgx.Tx) error) {
		a.t.Helper()
		if err := store.Transact(context.Background(), a.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
			return write(tx)
		}); err != nil {
			a.t.Fatalf("seed: %v", err)
		}
	}
	for _, tc := range []struct {
		name, child, code, reason string
		seed                      func(*adoptionHarness)
	}{
		{name: "a root that ran as a tree of its own", child: adoptionChild, code: "CHILD_NOT_ADOPTABLE", reason: "it ran as a tree of its own",
			seed: func(a *adoptionHarness) {
				a.recordIssue(queuedRoot(adoptionChild, "B"))
				seed(a, func(tx pgx.Tx) error {
					_, err := a.records.OpenTreeLifecycle(context.Background(), tx, project, adoptionChild, treelifecycle.AuthorityWorkflow)
					return err
				})
				a.shows(adoptionChild, "todo", adoptionTree, 2, true)
			}},
		{name: "a root the operator runs a tree under", child: adoptionChild, code: "CHILD_NOT_ADOPTABLE", reason: "the operator runs a tree under its key",
			seed: func(a *adoptionHarness) {
				a.recordIssue(queuedRoot(adoptionChild, "B"))
				seed(a, func(tx pgx.Tx) error {
					_, err := a.records.OpenTreeLifecycle(context.Background(), tx, project, adoptionChild, treelifecycle.AuthorityOperator)
					return err
				})
				a.shows(adoptionChild, "todo", adoptionTree, 2, true)
			}},
		{name: "a root carrying a handed-over run", child: adoptionChild, code: "CHILD_NOT_ADOPTABLE", reason: "it carries a run handed over to it as a root of its own",
			seed: func(a *adoptionHarness) {
				// A hand-over carries a run only from a phase, whose start marked the run
				// (record.Issue.TakenBack); re-admission keeps the mark with the carried run.
				handed := queuedRoot(adoptionChild, "B")
				handed.TakenBack = true
				a.recordIssue(handed)
				seed(a, func(tx pgx.Tx) error {
					return a.records.PutHandedOverRoot(context.Background(), tx, record.HandedOverRoot{Issue: adoptionChild, Generation: 1})
				})
				a.shows(adoptionChild, "todo", adoptionTree, 2, true)
			}},
		{name: "a root handed over without a run", child: adoptionChild, code: "CHILD_NOT_ADOPTABLE",
			reason: adoptionChild + " cannot join the tree of " + adoptionTree + ": it was handed over as a root of its own",
			seed: func(a *adoptionHarness) {
				// A child its finished tree handed over carrying no run: it stands admitted with no
				// mark and took no slot, but re-admission recorded the tree it left.
				handed := queuedRoot(adoptionChild, "B")
				handed.Generation, handed.HandedOverFrom = 2, "LEGION-100"
				a.recordIssue(handed)
				a.shows(adoptionChild, "todo", adoptionTree, 2, true)
			}},
		{name: "a child running in another live tree", child: otherChild, code: "CHILD_IN_OTHER_TREE", reason: "runs in the tree of " + other + ", not " + adoptionTree,
			seed: func(a *adoptionHarness) {
				parent := other
				a.recordIssue(record.Issue{Key: other, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: other, Project: testDispatchProject, Title: other,
					Phase: phase.Planning, Generation: 1, Status: "in_progress", HandedOver: true, Rank: "C"})
				a.recordIssue(record.Issue{Key: otherChild, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: other, Project: testDispatchProject, Title: otherChild,
					Parent: &parent, Phase: phase.Done, Generation: 1, Status: "backlog", DispatchStatus: "backlog", Rank: "D", LastDispatchSeq: 1})
				seed(a, func(tx pgx.Tx) error {
					return a.records.PutSlot(context.Background(), tx, record.Slot{Issue: other, Index: 1, AdmittedAt: time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC)})
				})
				a.shows(otherChild, "backlog", adoptionTree, 2, false)
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAdoptionHarness(t, 1)
			tc.seed(a)
			before := a.record(tc.child)

			if message := refused(t, a.release(tc.child), http.StatusConflict, tc.code); !strings.Contains(message, tc.child) || !strings.Contains(message, tc.reason) {
				t.Fatalf("release of %s says %q, want it to name %s and %q", tc.child, message, tc.child, tc.reason)
			}
			if got := a.record(tc.child); !reflect.DeepEqual(got, before) {
				t.Fatalf("%s after the refusal = %#v, want it unchanged from %#v", tc.child, got, before)
			}
			if len(a.statuses.writes) != 0 {
				t.Fatalf("Dispatch writes = %#v, want none", a.statuses.writes)
			}
		})
	}

	t.Run("a wave with one refused child writes nothing", func(t *testing.T) {
		const adoptable, fresh, unadoptable = "LEGION-215", "LEGION-216", "LEGION-217"
		a := newAdoptionHarness(t, 2)
		a.recordIssue(queuedRoot(adoptable, "B"))
		a.recordIssue(queuedRoot(unadoptable, "C"))
		seed(a, func(tx pgx.Tx) error {
			_, err := a.records.OpenTreeLifecycle(context.Background(), tx, project, unadoptable, treelifecycle.AuthorityWorkflow)
			return err
		})
		a.shows(adoptable, "todo", adoptionTree, 2, true)
		a.shows(fresh, "backlog", adoptionTree, 1, false)
		a.shows(unadoptable, "todo", adoptionTree, 2, true)
		before := a.record(adoptable)
		if a.count(`select count(*) from slots`) != 1 {
			t.Fatalf("slots before the release = %d, want only %s's, leaving one of two free", a.count(`select count(*) from slots`), adoptionTree)
		}

		if message := refused(t, a.release(adoptable, fresh, unadoptable), http.StatusConflict, "CHILD_NOT_ADOPTABLE"); !strings.Contains(message, unadoptable) {
			t.Fatalf("release of the wave says %q, want it to name %s", message, unadoptable)
		}
		if got := a.record(adoptable); !reflect.DeepEqual(got, before) {
			t.Fatalf("%s after the refused wave = %#v, want it as it was, %#v", adoptable, got, before)
		}
		if a.slotted(adoptable) {
			t.Fatalf("%s took the free slot, want no promotion on a refused wave", adoptable)
		}
		if len(a.statuses.writes) != 0 {
			t.Fatalf("Dispatch writes = %#v, want none", a.statuses.writes)
		}
		if got := recordedChild(t, a.harness, fresh); got != nil {
			t.Fatalf("%s = %#v, want it unrecorded", fresh, got)
		}
	})
}

// One release_children wave that names a member of a closed tree is accepted whole: the member's
// record stands in the closed tree when the request starts, so the wave's own read of it after
// the adoption fact (enterTodoChild) would answer CHILD_IN_OTHER_TREE had the adoption not
// already moved it. That is what this proves — the adoption's write lands before that read — and
// with it the rest of C4 of dispatch://INFRA-3107 end to end: the member joins the live tree at
// the generation it had raised by one, on the repository it was recorded with, a root of none,
// and the open gate starts it planning at the slot that stands free.
func TestReleaseOfAClosedTreesMemberIsAcceptedWhole(t *testing.T) {
	const closed, member = "LEGION-500", "LEGION-501"
	a := newAdoptionHarness(t, 2)
	// A tree whose root is finished with no linger left to run, holding one member that never
	// started a phase, recorded on a repository of its own.
	a.recordIssue(record.Issue{Key: closed, Repo: "sjawhar/legion", DefaultBranch: "main", GitHubRepo: "sjawhar/legion",
		Tree: closed, Project: testDispatchProject, Title: closed, Phase: phase.Done, Generation: 3,
		Status: record.DoneStatus, DispatchStatus: record.DoneStatus, Rank: "C", HandedOver: true, LastDispatchSeq: 1})
	a.recordIssue(record.Issue{Key: member, Repo: "sjawhar/legion", DefaultBranch: "main", GitHubRepo: "sjawhar/legion",
		Tree: closed, Project: testDispatchProject, Title: member, Parent: record.ParentOf(closed), Phase: phase.Admitted,
		Generation: 3, Status: "todo", DispatchStatus: "todo", Rank: "B", HandedOver: true, LastDispatchSeq: 1})
	a.shows(member, "todo", adoptionTree, 2, true)

	recorder := a.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{"grantId": a.architect.grant(t), "issues": []string{member}}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("release of %s = %d: %s", member, recorder.Code, recorder.Body)
	}
	var response WaveReleaseResponse
	decodeInto(t, recorder, &response)
	// The release accepts the whole wave. The new line needs a rank decision before
	// its member starts, which the harness supplies after the response is written.
	want := WaveReleaseResponse{Released: []string{member}, Started: []string{}, Held: []HeldChild{}}
	if !reflect.DeepEqual(response, want) {
		t.Fatalf("release answer = %#v, want %#v: the whole wave is accepted", response, want)
	}
	a.assertJoinedAndPlanning(member, 4)
	got := a.record(member)
	if got.Repo != "sjawhar/legion" || got.DefaultBranch != "main" || got.GitHubRepo != "sjawhar/legion" {
		t.Fatalf("%s = %#v, want it on the repository it was recorded with", member, got)
	}
	if got.Parent == nil || *got.Parent != adoptionTree {
		t.Fatalf("%s's parent = %v, want %s, the parent the release read", member, got.Parent, adoptionTree)
	}
	if lifecycles := a.count(`select count(*) from tree_lifecycles where tree = $1`, member); lifecycles != 0 {
		t.Fatalf("%s has %d tree lifecycles, want none: the release made a root of it", member, lifecycles)
	}
	if len(a.statuses.writes) != 0 {
		t.Fatalf("Dispatch writes = %#v, want none: the member is already todo", a.statuses.writes)
	}
	// The member is the taking tree's now: its architect's backlog of it stands, as on any child of it.
	a.assertTheArchitectsBacklogStands(member)
}

// A closed tree's member whose only blocker is the one the release's own Dispatch read showed —
// the mirror's row of it names none, because the edit that linked it has not reached the daemon —
// is held on that blocker once it joins the live tree, as a released root is: the read travels
// with the adoption (intake.AdoptedChild.BlockedBy), the mirror takes it before the adoption
// judges the member, and the member waits at admitted out of the line, with no planner started,
// until the blocker closes. This is where #2539's union of the release's read and the mirror meets
// C4's adoption of a member (workflow's AdoptMember), so a member no read held would start.
func TestReleaseHoldsAClosedTreesMemberOnTheBlockersItsOwnReadShowed(t *testing.T) {
	const closed, member, blocker = "LEGION-500", "LEGION-501", "LEGION-402"
	a := newAdoptionHarness(t, 2)
	a.recordIssue(record.Issue{Key: closed, Repo: "sjawhar/legion", DefaultBranch: "main", GitHubRepo: "sjawhar/legion",
		Tree: closed, Project: testDispatchProject, Title: closed, Phase: phase.Done, Generation: 3,
		Status: record.DoneStatus, DispatchStatus: record.DoneStatus, Rank: "C", HandedOver: true, LastDispatchSeq: 1})
	a.recordIssue(record.Issue{Key: member, Repo: "sjawhar/legion", DefaultBranch: "main", GitHubRepo: "sjawhar/legion",
		Tree: closed, Project: testDispatchProject, Title: member, Parent: record.ParentOf(closed), Phase: phase.Admitted,
		Generation: 3, Status: "todo", DispatchStatus: "todo", Rank: "B", HandedOver: true, LastDispatchSeq: 1})
	// The mirror knows the blocker is unfinished and nothing of the link to it.
	if err := store.Transact(context.Background(), a.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return a.records.PutDispatchIssue(context.Background(), tx, record.DispatchReading{Key: blocker, Project: testDispatchProject, Seq: 1,
			Status: record.Carry("in_progress"), Parent: record.Carry(""), Blockers: record.Carry[[]string](nil)})
	}); err != nil {
		t.Fatalf("seed the blocker's mirror row: %v", err)
	}
	if waits := a.mirroredBlockers(member); len(waits) != 0 {
		t.Fatalf("the mirror of %s waits on %q, want nothing: the link's event has not reached the daemon", member, waits)
	}
	a.shows(member, "todo", adoptionTree, 2, true)
	shown := a.statuses.issues[member]
	shown.BlockedBy = []string{blocker}
	a.statuses.issues[member] = shown

	recorder := a.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{"grantId": a.architect.grant(t), "issues": []string{member}}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("release of %s = %d: %s", member, recorder.Code, recorder.Body)
	}
	var response WaveReleaseResponse
	decodeInto(t, recorder, &response)
	want := WaveReleaseResponse{Released: []string{member}, Started: []string{}, Held: []HeldChild{{Issue: member, BlockedBy: []string{blocker}}}}
	if !reflect.DeepEqual(response, want) {
		t.Fatalf("release answer = %#v, want %#v", response, want)
	}
	if got := a.record(member); got.Tree != adoptionTree || got.Phase != phase.Admitted || got.Generation != 4 {
		t.Fatalf("%s = %#v, want it held admitted in the tree of %s at generation 4", member, got, adoptionTree)
	}
	if starts := a.plannerStarts(member, adoptionTree, 4); starts != 0 {
		t.Fatalf("%s has %d planner starts queued, want none while %s is unfinished", member, starts, blocker)
	}
	if waits := a.mirroredBlockers(member); !reflect.DeepEqual(waits, []string{blocker}) {
		t.Fatalf("the mirror of %s waits on %q after the release, want %s: the release's own read is mirrored", member, waits, blocker)
	}
	if slices.Contains(a.waiting(), member) {
		t.Fatalf("%s is in the waiting line (%q) while %s is unfinished, want it held out of it", member, a.waiting(), blocker)
	}

	a.apply("blocker-done", intake.DispatchIssue{Key: blocker, ResolvedRepo: "acme/widgets", Seq: 2, Type: "issue.closed",
		Status: "done", Title: blocker, Rank: "C"})

	// The close lets it into the line or onto its slot.
	if got := a.record(member); got.Tree != adoptionTree || got.Generation != 4 {
		t.Fatalf("%s = %#v after %s closed, want it still in the tree of %s at generation 4", member, got, blocker, adoptionTree)
	}
	if !slices.Contains(a.waiting(), member) && a.plannerStarts(member, adoptionTree, 4) == 0 {
		t.Fatalf("%s is neither in the waiting line (%q) nor started after %s closed", member, a.waiting(), blocker)
	}
}

// The three roots dispatch://INFRA-714 found started with their work blocked: a person re-parented
// each under a running tree and linked it to an open issue in one edit of Dispatch, and the
// daemon, judging by its own mirror of those links, which that edit's event had not reached,
// answered them released and ran them. The release carries the blockers its own Dispatch read
// showed into the adoption, so the root is held at admitted on them whatever the mirror holds; the
// read is mirrored in the same request, so the passes that follow hold it too, and its blocker's
// close starts it (dispatch://INFRA-714/spec R3).
func TestReleaseHoldsAnAdoptedRootOnTheBlockersItsOwnReadShowed(t *testing.T) {
	a := newAdoptionHarness(t, 1)
	const blocker = "LEGION-401"
	a.observe(adoptionChild, 1, "todo", "", true)
	// The mirror knows the blocker is unfinished and nothing of the link to it: the child's own
	// row is the one its event wrote, under no parent and waiting on nothing.
	if err := store.Transact(context.Background(), a.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		return a.records.PutDispatchIssue(context.Background(), tx, record.DispatchReading{Key: blocker, Project: testDispatchProject, Seq: 1,
			Status: record.Carry("in_progress"), Parent: record.Carry(""), Blockers: record.Carry[[]string](nil)})
	}); err != nil {
		t.Fatalf("seed the blocker's mirror row: %v", err)
	}
	if waits := a.mirroredBlockers(adoptionChild); len(waits) != 0 {
		t.Fatalf("the mirror of %s waits on %q, want nothing: the re-parent's event has not reached the daemon", adoptionChild, waits)
	}
	a.shows(adoptionChild, "todo", adoptionTree, 2, true)
	shown := a.statuses.issues[adoptionChild]
	shown.BlockedBy = []string{blocker}
	a.statuses.issues[adoptionChild] = shown

	recorder := a.request(http.MethodPost, "/legion/v1/waves/release", map[string]any{"grantId": a.architect.grant(t), "issues": []string{adoptionChild}}, nil)
	if recorder.Code != http.StatusOK {
		t.Fatalf("release of %s = %d: %s", adoptionChild, recorder.Code, recorder.Body)
	}
	var response WaveReleaseResponse
	decodeInto(t, recorder, &response)
	want := WaveReleaseResponse{Released: []string{adoptionChild}, Started: []string{}, Held: []HeldChild{{Issue: adoptionChild, BlockedBy: []string{blocker}}}}
	if !reflect.DeepEqual(response, want) {
		t.Fatalf("release answer = %#v, want %#v", response, want)
	}
	if got := a.record(adoptionChild); got.Tree != adoptionTree || got.Phase != phase.Admitted || got.Generation != 2 {
		t.Fatalf("%s = %#v, want it held admitted in the tree of %s at generation 2", adoptionChild, got, adoptionTree)
	}
	if starts := a.plannerStarts(adoptionChild, adoptionTree, 2); starts != 0 {
		t.Fatalf("%s has %d planner starts queued, want none while %s is unfinished", adoptionChild, starts, blocker)
	}
	if waits := a.mirroredBlockers(adoptionChild); !reflect.DeepEqual(waits, []string{blocker}) {
		t.Fatalf("the mirror of %s waits on %q after the release, want %s: the release's own read is mirrored", adoptionChild, waits, blocker)
	}

	// Out of the line altogether, not merely behind the cap: the line is what starts a child's
	// first phase now (record.Waiting), so a blocker that left it there would start it.
	if slices.Contains(a.waiting(), adoptionChild) {
		t.Fatalf("%s is in the waiting line (%q) while %s is unfinished, want it held out of it", adoptionChild, a.waiting(), blocker)
	}

	a.apply("blocker-done", intake.DispatchIssue{Key: blocker, ResolvedRepo: "acme/widgets", Seq: 2, Type: "issue.closed",
		Status: "done", Title: blocker, Rank: "C"})

	// The close puts it in the line, where its own slot starts its first phase.
	a.assertJoinedAndWaiting(adoptionChild, 2)
}

// mirroredBlockers is what the daemon's mirror says key waits on.
func (a *adoptionHarness) mirroredBlockers(key string) []string {
	a.t.Helper()
	var waits []string
	if err := store.Transact(context.Background(), a.store.Pool(), func(ctx context.Context, tx pgx.Tx) error {
		rows, err := a.records.DispatchIssuesOf(context.Background(), tx, []string{key})
		if err != nil {
			return err
		}
		for _, row := range rows {
			if row.Key == key {
				waits = row.Blockers
			}
		}
		return nil
	}); err != nil {
		a.t.Fatalf("read the mirror of %s: %v", key, err)
	}
	return waits
}

// A queued root the release adopts and starts, waiting on nothing, is named started: the records
// the answer compares are read before the adoption writes anything.
