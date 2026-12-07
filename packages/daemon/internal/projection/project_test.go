package projection

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/capabilities"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
)

type projectionStore struct {
	record.Store
	issues       []record.Issue
	phases       map[string][]record.PhaseRow
	slots        []record.Slot
	pullRequests map[string]*record.PullRequest
	checks       []record.ProductionCheck
	held         []record.HeldRow
	// waitingForPod is each issue's roles whose start waits for its pod
	// (record.Store.StartsWaitingForPod).
	waitingForPod map[string][]claim.Role
	// mirror is what Dispatch says each issue of the project waits on, as the store lists it: by
	// key, which is the order the state's `blocked` is judged from. DispatchIssuesOf serves the rows
	// of the keys asked for and of what they wait on, as the real store does.
	mirror []record.DispatchIssueRow
	// lifecycles names the trees whose lifecycle stands open under the workflow, which is what
	// says a tree runs (record.TreeLive); gates is each issue's design gates by step, as
	// record.Store.Gates answers them; owed is the start each issue owes
	// a worker of it, which is a returning issue's place in the waiting line. The three are what
	// record.ReadLineFacts reads for the line.
	lifecycles []string
	gates      map[string]map[record.DesignStep]record.DesignGate
	owed       []record.OwedStart
	rank       record.RankState
	// assignments is every experiment answer the store holds, by the key of the unit it covers,
	// in experiment order, as record.Store.Assignments answers them.
	assignments map[string][]record.Assignment
	// planTasks is the task of each issue that has plan rows at its generation, as
	// record.Store.PlanTasksOf answers them.
	planTasks []record.PlanTask
	// branchRefusals is the refusal of each issue's branch row at the generation it stands in, as
	// record.Store.BranchRefusals answers them.
	branchRefusals []record.BranchRefusal
}

func (s projectionStore) RankState(context.Context, pgx.Tx, string) (record.RankState, error) {
	return s.rank, nil
}

func (s projectionStore) PlanTasksOf(context.Context, pgx.Tx, string) ([]record.PlanTask, error) {
	return s.planTasks, nil
}

func (s projectionStore) BranchRefusals(context.Context, pgx.Tx, string) ([]record.BranchRefusal, error) {
	return s.branchRefusals, nil
}

func (s projectionStore) Assignments(context.Context, pgx.Tx, string) (map[string][]record.Assignment, error) {
	return s.assignments, nil
}

func (s projectionStore) TreeLifecycles(_ context.Context, _ pgx.Tx, project string, trees []string) (map[string]treelifecycle.Lifecycle, error) {
	open := make(map[string]treelifecycle.Lifecycle, len(s.lifecycles))
	for _, tree := range s.lifecycles {
		if slices.Contains(trees, tree) {
			open[tree] = treelifecycle.Lifecycle{Project: project, Tree: tree, Epoch: 1, Authority: treelifecycle.AuthorityWorkflow}
		}
	}
	return open, nil
}

func (s projectionStore) Gates(_ context.Context, _ pgx.Tx, trees []string) (map[string]map[record.DesignStep]record.DesignGate, error) {
	gates := make(map[string]map[record.DesignStep]record.DesignGate, len(s.gates))
	for _, tree := range trees {
		if rows, held := s.gates[tree]; held {
			gates[tree] = rows
		}
	}
	return gates, nil
}

func (s projectionStore) OwedStarts(context.Context, pgx.Tx, string) ([]record.OwedStart, error) {
	return s.owed, nil
}

func (s projectionStore) Issues(context.Context, pgx.Tx) ([]record.Issue, error) {
	return s.issues, nil
}
func (s projectionStore) Slots(context.Context, pgx.Tx) ([]record.Slot, error) { return s.slots, nil }
func (projectionStore) PendingStatusWrites(context.Context, pgx.Tx, string) ([]record.OutboxRow, error) {
	return nil, nil
}
func (s projectionStore) HeldRows(context.Context, pgx.Tx, string, string, time.Time) ([]record.HeldRow, error) {
	return s.held, nil
}
func (s projectionStore) StartsWaitingForPod(context.Context, pgx.Tx, string) (map[string][]claim.Role, error) {
	return s.waitingForPod, nil
}

// AllPhases is every issue's phases rows, by issue, as the real store answers them in one
// statement for the project's issues (record.Postgres.AllPhases). Every issue of this store is
// the project's.
func (s projectionStore) AllPhases(context.Context, pgx.Tx, string) (map[string][]record.PhaseRow, error) {
	return s.phases, nil
}

// PullRequestsOf is the pull request of each of issues this store holds, by issue, as the real
// store reads them in one statement: an issue with none has no entry.
func (s projectionStore) PullRequestsOf(_ context.Context, _ pgx.Tx, issues []string) (map[string]record.PullRequest, error) {
	requests := make(map[string]record.PullRequest, len(issues))
	for _, issue := range issues {
		if pr := s.pullRequests[issue]; pr != nil {
			requests[issue] = *pr
		}
	}
	return requests, nil
}

// OpenIntakeGiveUps answers no give-up open: the projection's reading of real records is
// intake_giveups_test.go's, on PostgreSQL.
func (projectionStore) OpenIntakeGiveUps(context.Context, pgx.Tx, string, int) (record.IntakeGiveUps, error) {
	return record.IntakeGiveUps{}, nil
}
func (s projectionStore) OpenProductionChecks(context.Context, pgx.Tx) ([]record.ProductionCheck, error) {
	return s.checks, nil
}
func (s projectionStore) DispatchIssuesOf(_ context.Context, _ pgx.Tx, keys []string) ([]record.DispatchIssueRow, error) {
	wanted := make(map[string]bool, len(keys))
	for _, key := range keys {
		wanted[key] = true
	}
	for _, row := range s.mirror {
		if wanted[row.Key] {
			for _, blocker := range row.Blockers {
				wanted[blocker] = true
			}
		}
	}
	var rows []record.DispatchIssueRow
	for _, row := range s.mirror {
		if wanted[row.Key] {
			rows = append(rows, row)
		}
	}
	return rows, nil
}

// DispatchChildren groups the mirror's rows under the parent each names, as the real store does:
// the children-first judgement reads it for every issue whose own first phase has not started
// (record.ChildWaitsOf).
func (s projectionStore) DispatchChildren(_ context.Context, _ pgx.Tx, parents []string) (map[string][]record.DispatchIssueRow, error) {
	children := make(map[string][]record.DispatchIssueRow, len(parents))
	for _, row := range s.mirror {
		if row.Parent != "" && slices.Contains(parents, row.Parent) {
			children[row.Parent] = append(children[row.Parent], row)
		}
	}
	return children, nil
}

// IssuesOf is the record of each of keys this store holds, as the real store reads them by
// primary key: the children-first judgement reads the record of every child it judges, which
// may be a member that has left the workflow and so is not among the live issues.
func (s projectionStore) IssuesOf(_ context.Context, _ pgx.Tx, _ string, keys []string) ([]record.Issue, error) {
	var issues []record.Issue
	for _, issue := range s.issues {
		if slices.Contains(keys, issue.Key) {
			issues = append(issues, issue)
		}
	}
	return issues, nil
}

// LiveIssues is every record of project that is not finished, by key, as the real store reads
// them (record.Postgres.LiveIssues): each not in phase done, each set back to todo, and each done
// one that still holds a slot. It is the read the admission block is judged from
// (blockers.JudgeAdmission).
func (s projectionStore) LiveIssues(_ context.Context, _ pgx.Tx, project string) ([]record.Issue, error) {
	slotted := make(map[string]bool, len(s.slots))
	for _, slot := range s.slots {
		slotted[slot.Issue] = true
	}
	var live []record.Issue
	for _, issue := range s.issues {
		if issue.Project == project && (issue.Phase != phase.Done || issue.Status == "todo" || slotted[issue.Key]) {
			live = append(live, issue)
		}
	}
	slices.SortFunc(live, func(a, b record.Issue) int { return cmp.Compare(a.Key, b.Key) })
	return live, nil
}

// AncestorsOf is the record of each of keys and of every issue above it on the chain of recorded
// parents, for the issues of project, by key, as the real store walks it: the read the line's facts
// make of a done parent the live records leave out (record.ReadParents).
func (s projectionStore) AncestorsOf(_ context.Context, _ pgx.Tx, project string, keys []string) ([]record.Issue, error) {
	byKey := make(map[string]record.Issue, len(s.issues))
	for _, issue := range s.issues {
		if issue.Project == project {
			byKey[issue.Key] = issue
		}
	}
	chain := map[string]record.Issue{}
	for _, key := range keys {
		for issue, ok := byKey[key]; ok; {
			if _, walked := chain[issue.Key]; walked {
				break
			}
			chain[issue.Key] = issue
			if issue.Parent == nil {
				break
			}
			issue, ok = byKey[*issue.Parent]
		}
	}
	return slices.SortedFunc(maps.Values(chain), func(a, b record.Issue) int { return cmp.Compare(a.Key, b.Key) }), nil
}

// GatesRestingOn is every gate this store holds that rests on one of ancestors
// (record.DesignGate.RestsOnIssue), in issue and then step order, as the real store reads them:
// the read of the roots that rest on a parent held before its retro (record.RestingRootsOn).
func (s projectionStore) GatesRestingOn(_ context.Context, _ pgx.Tx, ancestors ...string) ([]record.DesignGate, error) {
	var resting []record.DesignGate
	for _, issue := range slices.Sorted(maps.Keys(s.gates)) {
		for _, step := range record.DesignSteps {
			gate, held := s.gates[issue][step]
			if held && slices.ContainsFunc(ancestors, gate.RestsOnIssue) {
				resting = append(resting, gate)
			}
		}
	}
	return resting, nil
}

// IssuesByKey is the record of each of keys this store holds, as the real store reads them by
// primary key.
func (s projectionStore) IssuesByKey(ctx context.Context, tx pgx.Tx, keys []string) ([]record.Issue, error) {
	return s.IssuesOf(ctx, tx, "", keys)
}

// projectedAt is the fixed instant every test here projects at.
var projectedAt = time.Date(2026, 9, 23, 0, 0, 0, 0, time.UTC)

func TestProjectShowsOnlySlotlessTodoIssuesInDispatchRankOrder(t *testing.T) {
	now := projectedAt
	store := projectionStore{
		issues: []record.Issue{
			{Key: "LEGION-210", Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-210", Phase: phase.Done, Status: "done", Rank: "00000"},
			{Key: "LEGION-211", Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-211", Phase: phase.Admitted, Status: "backlog", Rank: "00001"},
			{Key: "LEGION-212", Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-212", Phase: phase.Admitted, Status: "todo", Rank: "00004", LastDispatchSeq: 1, HandedOver: true},
			// A root another tree handed over carrying the phase it ran there waits for its tree
			// to be opened like any other: its promotion opens it and starts that phase's role.
			{Key: "LEGION-213", Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-213", Status: "todo", Rank: "00003", LastDispatchSeq: 10, Phase: phase.Implementing, HandedOver: true, HandedOverFrom: "LEGION-200"},
			{Key: "LEGION-214", Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-214", Phase: phase.Admitted, Status: "todo", Rank: "00002", HandedOver: true},
		},
		slots: []record.Slot{{Issue: "LEGION-214", Index: 0, AdmittedAt: now}},
		rank: record.RankState{Decision: &record.RankDecision{
			Project: "LEGION", Setting: record.PriorityFirst, ReadAt: projectedAt,
			Bands: []record.RankBand{{Band: "none", Starting: []string{"LEGION-213", "LEGION-212"}}},
			First: "LEGION-213", Waiting: []string{"LEGION-212", "LEGION-213"},
			Holders: []record.RankHolder{{Issue: "LEGION-214"}},
		}},
	}
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Claims: []supervise.Claim{}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	if !reflect.DeepEqual(got.Admission.Active, []string{"LEGION-214"}) {
		t.Fatalf("active = %#v, want the slotted issue", got.Admission.Active)
	}
	if !reflect.DeepEqual(got.Admission.Waiting, []string{"LEGION-213", "LEGION-212"}) {
		t.Fatalf("waiting = %#v, want slotless todo issues in rank order", got.Admission.Waiting)
	}
	if got.Issues["LEGION-213"].Phase != phase.Implementing {
		t.Fatalf("projected phase = %q, want %q", got.Issues["LEGION-213"].Phase, phase.Implementing)
	}
	var _ api.State = got
}

// A root in awaiting_person shows what it waits on: the question, or the spec version of the gate
// shape, when the wait began, and the answer only once a person gave one. A root in any other
// phase shows no wait, even with a stale Awaiting on its record.
func TestProjectShowsWhatAnAwaitingRootWaitsOn(t *testing.T) {
	since := projectedAt.Add(-time.Hour)
	answeredAt := projectedAt.Add(-time.Minute)
	store := projectionStore{issues: []record.Issue{
		{
			Key: "LEGION-ASK", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-ASK",
			Phase: phase.AwaitingPerson, Status: "in_progress", Rank: "A", HandedOver: true,
			Awaiting: &record.Awaiting{
				Ask: "ask-1", Since: record.EventMark{Seq: 9, At: since},
				AnsweredAt: &answeredAt, AnsweredBy: record.AnsweredByReply,
			},
		},
		{
			Key: "LEGION-GATE", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-GATE",
			Phase: phase.AwaitingPerson, Status: "in_progress", Rank: "B", HandedOver: true,
			Awaiting: &record.Awaiting{GateVersion: 4, Artifact: "artifact-gate"},
		},
		{
			Key: "LEGION-RUN", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-RUN",
			Phase: phase.Admitted, Status: "in_progress", Rank: "C", HandedOver: true,
			Awaiting: &record.Awaiting{Ask: "ask-2"},
		},
	}}

	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	ask := got.Issues["LEGION-ASK"].WaitingOn
	if ask == nil || ask.Kind != "ask" || ask.Ask != "ask-1" || ask.Since == nil || !ask.Since.Equal(since) ||
		ask.AnsweredAt == nil || !ask.AnsweredAt.Equal(answeredAt) || ask.AnsweredBy != record.AnsweredByReply {
		t.Fatalf("ask waitingOn = %#v, want ask-1 since %s answered by reply at %s", ask, since, answeredAt)
	}
	gate := got.Issues["LEGION-GATE"].WaitingOn
	if gate == nil || gate.Kind != "gate" || gate.GateVersion != 4 || gate.ArtifactID != "artifact-gate" ||
		gate.Since != nil || gate.AnsweredAt != nil || gate.AnsweredBy != "" {
		t.Fatalf("gate waitingOn = %#v, want unanswered gate version 4 of artifact-gate with no start time", gate)
	}
	if run := got.Issues["LEGION-RUN"].WaitingOn; run != nil {
		t.Fatalf("admitted root waitingOn = %#v, want none", run)
	}
}

func TestProjectShowsOperatorSpawnedClaimsWithoutRecordIssue(t *testing.T) {
	const issue = "S2-1"
	architect := claim.Token("legion-s2-1-architect")
	implementer := claim.Token("legion-s2-1-implementer")
	got, err := Project(context.Background(), Inputs{Store: projectionStore{}, Project: "LEGION", Claims: []supervise.Claim{
		{Token: architect, Issue: issue, Role: claim.RoleArchitect, State: supervise.StateReady, Session: "session-1"},
		{Token: implementer, Issue: issue, Role: claim.RoleImplementer, State: supervise.StateIdle, Session: "session-2"},
	}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	view, ok := got.Issues[issue]
	if !ok {
		t.Fatalf("operator-spawned issue %q is absent from the projected state", issue)
	}
	if view.Key != issue {
		t.Fatalf("operator-spawned issue key = %q, want %q", view.Key, issue)
	}
	// No round is open over either claim, which every claim view says of itself
	// (api.UpdateStateOf).
	architectView := api.ClaimView{Session: "session-1", State: string(supervise.StateReady), UpdateState: api.UpdateStateNone}
	if !reflect.DeepEqual(view.Architect, &architectView) {
		t.Fatalf("operator-spawned architect = %#v, want %#v", view.Architect, &architectView)
	}
	implementerView := api.ClaimView{Session: "session-2", State: string(supervise.StateIdle), UpdateState: api.UpdateStateNone}
	if got, want := view.Workers[claim.RoleImplementer], (api.PhaseView{Claim: implementerView}); !reflect.DeepEqual(got, want) {
		t.Fatalf("operator-spawned implementer = %#v, want %#v", got, want)
	}
	// The row is listed for the claim's sake and says the workflow does not record its issue.
	// Empty strings here refuse the whole state document at every client — no phase enum value is
	// empty — and the contract's own parse of that document is packages/contracts'
	// state-operator-claim fixture.
	if view.Phase != api.Unrecorded || view.Status != string(api.Unrecorded) {
		t.Fatalf("operator-spawned issue = phase %q status %q, want both %q", view.Phase, view.Status, api.Unrecorded)
	}
}

// A claim's recorded plugin contract passes through to its view, 0 when nothing was recorded.
func TestProjectShowsEachClaimsPluginContract(t *testing.T) {
	const issue = "S2-2"
	architect := claim.Token("legion-s2-2-architect")
	implementer := claim.Token("legion-s2-2-implementer")
	got, err := Project(context.Background(), Inputs{Store: projectionStore{}, Project: "LEGION", Claims: []supervise.Claim{
		{Token: architect, Issue: issue, Role: claim.RoleArchitect, State: supervise.StateReady, Session: "session-1", PluginContract: 24},
		{Token: implementer, Issue: issue, Role: claim.RoleImplementer, State: supervise.StateIdle, Session: "session-2"},
	}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	view := got.Issues[issue]
	if view.Architect.PluginContract != 24 {
		t.Fatalf("architect pluginContract = %d, want 24", view.Architect.PluginContract)
	}
	if got := view.Workers[claim.RoleImplementer].Claim.PluginContract; got != 0 {
		t.Fatalf("unregistered implementer pluginContract = %d, want 0", got)
	}
}

// Each claim's view names the wake the daemon's pacing holds for that claim — its kind and the
// moment it runs — from the one list the state names under `wakesWaiting`, so the two readings
// of one wave cannot disagree. A claim the pacing holds nothing for carries no wake at all.
//
// The view names where the claim's update round stands beside it, read from the claim's own
// columns. The planner here is the case `updateHead` alone cannot read: it is queued, no round
// has ever asked it, and its launch waits in the pacing, so it is reported as a claim nobody
// asked with the wake that will start its process.
func TestProjectNamesEachClaimsOwnWakeAndRoundState(t *testing.T) {
	const issue = "S2-3"
	architect := claim.Token("legion-s2-3-architect")
	planner := claim.Token("legion-s2-3-planner")
	implementer := claim.Token("legion-s2-3-implementer")
	round := supervise.PodRound("8c1f2e5a-7b93-4d06-9e4a-1c2b3d4e5f60")
	asked, answered := projectedAt.Add(-2*time.Minute), projectedAt.Add(-time.Minute)
	wakes := []api.WakeWaiting{
		{Claim: architect, Issue: issue, Role: claim.RoleArchitect, Kind: supervise.WakeCatchUp, DueAt: projectedAt.Add(time.Minute)},
		{Claim: planner, Issue: issue, Role: claim.RolePlanner, Kind: supervise.WakeLaunch, DueAt: projectedAt.Add(2 * time.Minute)},
	}

	got, err := Project(context.Background(), Inputs{Store: projectionStore{}, Project: "LEGION", Claims: []supervise.Claim{
		{Token: architect, Issue: issue, Role: claim.RoleArchitect, State: supervise.StateReady, Session: "session-1"},
		{Token: planner, Issue: issue, Role: claim.RolePlanner, State: supervise.StateQueued},
		{
			Token: implementer, Issue: issue, Role: claim.RoleImplementer, State: supervise.StateIdle, Session: "session-3",
			UpdateRound: round, UpdateOpenedAt: &asked, UpdateTaskedAt: &asked, UpdateSignalledAt: &answered,
		},
	}, Wakes: wakes, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}

	if !reflect.DeepEqual(got.WakesWaiting, wakes) {
		t.Fatalf("wakesWaiting = %#v, want the list the daemon joined, %#v", got.WakesWaiting, wakes)
	}
	view := got.Issues[issue]
	wantArchitect := &api.WakeView{Kind: supervise.WakeCatchUp, DueAt: wakes[0].DueAt}
	if !reflect.DeepEqual(view.Architect.Wake, wantArchitect) {
		t.Errorf("the architect's wake = %#v, want %#v", view.Architect.Wake, wantArchitect)
	}
	if view.Architect.UpdateState != api.UpdateStateNone {
		t.Errorf("the architect's updateState = %q, want %q: no round is open over it", view.Architect.UpdateState, api.UpdateStateNone)
	}
	waiting := view.Workers[claim.RolePlanner].Claim
	wantPlanner := &api.WakeView{Kind: supervise.WakeLaunch, DueAt: wakes[1].DueAt}
	if !reflect.DeepEqual(waiting.Wake, wantPlanner) {
		t.Errorf("the planner's wake = %#v, want the launch the pacing holds, %#v", waiting.Wake, wantPlanner)
	}
	if waiting.UpdateState != api.UpdateStateNone || waiting.UpdateRound != "" {
		t.Errorf("the planner reads %q in round %q, want %q and no round: nothing ever asked it",
			waiting.UpdateState, waiting.UpdateRound, api.UpdateStateNone)
	}
	answeredView := view.Workers[claim.RoleImplementer].Claim
	if answeredView.Wake != nil {
		t.Errorf("the implementer's wake = %#v, want none: the pacing holds nothing for it", answeredView.Wake)
	}
	if answeredView.UpdateState != api.UpdateStateAnswered {
		t.Errorf("the implementer reads %q, want %q", answeredView.UpdateState, api.UpdateStateAnswered)
	}
}

// A launch the daemon holds out of the pacing for its claim's failed launches is in the list of
// every wake a claim waits on, and the state's `wakesWaiting` leaves it out: that list is every
// wake the pacing holds, and the held launch takes no turn. The claim's own view names it, kind
// `launch-held`, due at the moment the hold ends, beside a paced launch that both name.
func TestProjectNamesALaunchHeldForItsFailedLaunchesOnItsClaimAlone(t *testing.T) {
	const issue = "S2-4"
	planner := claim.Token("legion-s2-4-planner")
	reviewer := claim.Token("legion-s2-4-reviewer")
	paced := api.WakeWaiting{Claim: planner, Issue: issue, Role: claim.RolePlanner, Kind: supervise.WakeLaunch, DueAt: projectedAt.Add(time.Minute)}
	held := api.WakeWaiting{Claim: reviewer, Issue: issue, Role: claim.RoleReviewer, Kind: supervise.WakeLaunchHeld, DueAt: projectedAt.Add(40 * time.Minute)}

	got, err := Project(context.Background(), Inputs{Store: projectionStore{}, Project: "LEGION", Claims: []supervise.Claim{
		{Token: planner, Issue: issue, Role: claim.RolePlanner, State: supervise.StateQueued},
		{Token: reviewer, Issue: issue, Role: claim.RoleReviewer, State: supervise.StateLaunching},
	}, Wakes: []api.WakeWaiting{paced, held}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}

	if want := []api.WakeWaiting{paced}; !reflect.DeepEqual(got.WakesWaiting, want) {
		t.Fatalf("wakesWaiting = %#v, want the paced launch alone, %#v", got.WakesWaiting, want)
	}
	view := got.Issues[issue]
	if want := (&api.WakeView{Kind: supervise.WakeLaunch, DueAt: paced.DueAt}); !reflect.DeepEqual(view.Workers[claim.RolePlanner].Claim.Wake, want) {
		t.Errorf("the planner's wake = %#v, want %#v", view.Workers[claim.RolePlanner].Claim.Wake, want)
	}
	if want := (&api.WakeView{Kind: supervise.WakeLaunchHeld, DueAt: held.DueAt}); !reflect.DeepEqual(view.Workers[claim.RoleReviewer].Claim.Wake, want) {
		t.Errorf("the reviewer's wake = %#v, want its held launch due at the hold's end, %#v", view.Workers[claim.RoleReviewer].Claim.Wake, want)
	}
}

func TestProjectShowsLaunchUncertainClaimsWithoutALocator(t *testing.T) {
	token := claim.Token("legion-208-architect")
	store := projectionStore{
		issues: []record.Issue{{Key: "LEGION-208", Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Status: "todo", Rank: "00042U"}},
		phases: map[string][]record.PhaseRow{
			"LEGION-208": {{Issue: "LEGION-208", Role: claim.RoleArchitect, Claim: token}},
		},
	}
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Claims: []supervise.Claim{{
		Token: token, Issue: "LEGION-208", Role: claim.RoleArchitect, State: supervise.StateLaunchUncertain,
	}}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	view := got.Issues["LEGION-208"].Architect
	if view == nil {
		t.Fatal("launch_uncertain architect is absent from the projected state")
	}
	if view.State != string(supervise.StateLaunchUncertain) || view.Locator != nil {
		t.Fatalf("launch_uncertain architect = %#v, want its state with no locator", view)
	}
}

// A worker's view shows the handoff of its current phase as its completion left it: the Dispatch
// handoff record a file-backed phase's completion named, with its version, and the commit a
// completion reported; a worker whose phase has not completed shows neither.
func TestProjectShowsTheHandoffRecordAWorkerNamed(t *testing.T) {
	const record1 = "6f1d2c3b-4a5e-4f60-8a7b-9c0d1e2f3a4b"
	tester, implementer, reviewer := claim.Token("legion-208-tester"), claim.Token("legion-208-implementer"), claim.Token("legion-208-reviewer")
	store := projectionStore{
		issues: []record.Issue{{Key: "LEGION-208", Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Status: "needs_review", Phase: phase.Reviewing}},
		phases: map[string][]record.PhaseRow{"LEGION-208": {
			{Issue: "LEGION-208", Role: claim.RoleImplementer, Claim: implementer, HandoffCommit: "head", HandoffRecord: "implement-record", HandoffVersion: 2, Rounds: 1},
			{Issue: "LEGION-208", Role: claim.RoleTester, Claim: tester, HandoffRecord: record1, HandoffVersion: 3},
			{Issue: "LEGION-208", Role: claim.RoleReviewer, Claim: reviewer, LastHandoff: "review-record"},
		}},
	}
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Claims: []supervise.Claim{
		{Token: implementer, Issue: "LEGION-208", Role: claim.RoleImplementer, State: supervise.StateIdle, Session: "ses_implementer"},
		{Token: tester, Issue: "LEGION-208", Role: claim.RoleTester, State: supervise.StateIdle, Session: "ses_tester"},
		{Token: reviewer, Issue: "LEGION-208", Role: claim.RoleReviewer, State: supervise.StateIdle, Session: "ses_reviewer"},
	}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	workers := got.Issues["LEGION-208"].Workers
	if got, want := workers[claim.RoleTester].HandoffRecord, (&api.HandoffRecordView{ID: record1, Version: 3}); !reflect.DeepEqual(got, want) || workers[claim.RoleTester].HandoffCommit != "" {
		t.Fatalf("the tester's handoff = record %+v, commit %q; want %+v and no commit", got, workers[claim.RoleTester].HandoffCommit, want)
	}
	if got, want := workers[claim.RoleImplementer].HandoffRecord, (&api.HandoffRecordView{ID: "implement-record", Version: 2}); !reflect.DeepEqual(got, want) || workers[claim.RoleImplementer].HandoffCommit != "head" {
		t.Fatalf("the implementer's handoff = record %+v, commit %q; want %+v at head", got, workers[claim.RoleImplementer].HandoffCommit, want)
	}
	if got := workers[claim.RoleReviewer]; got.HandoffRecord != nil || got.HandoffCommit != "" {
		t.Fatalf("the reviewer mid-round shows handoff %+v, commit %q; want none: the record it named last round is not this round's", got.HandoffRecord, got.HandoffCommit)
	}
}

// The pull request's review decision on the state route is the latest review round's, the one the
// workflow ends the round on when the reviewer completes - whether or not the reviewer's pane is
// running - and no decision shows before a review in a round decides.
func TestProjectShowsTheReviewRoundsDecisionOnThePullRequest(t *testing.T) {
	store := projectionStore{
		issues: []record.Issue{
			{Key: "LEGION-208", Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208", Status: "needs_review", Phase: phase.Reviewing},
			{Key: "LEGION-209", Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-209", Status: "needs_review", Phase: phase.Reviewing},
		},
		phases: map[string][]record.PhaseRow{
			"LEGION-208": {{Issue: "LEGION-208", Role: claim.RoleReviewer, Claim: "gone-reviewer",
				Decision: &record.ReviewDecision{State: "changes_requested", Body: "rename it", Head: "head"}}},
			"LEGION-209": {{Issue: "LEGION-209", Role: claim.RoleReviewer, Claim: "gone-reviewer"}},
		},
		pullRequests: map[string]*record.PullRequest{
			"LEGION-208": {Issue: "LEGION-208", Number: 42, HeadSHA: "head-2"},
			"LEGION-209": {Issue: "LEGION-209", Number: 43, HeadSHA: "head"},
		},
	}
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Claims: []supervise.Claim{}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	if pr := got.Issues["LEGION-208"].PullRequest; pr == nil || pr.ReviewDecision != "changes_requested" {
		t.Fatalf("LEGION-208's pull request = %+v, want the round's changes_requested", pr)
	}
	if pr := got.Issues["LEGION-209"].PullRequest; pr == nil || pr.ReviewDecision != "" {
		t.Fatalf("LEGION-209's pull request = %+v, want no decision before one is made", pr)
	}
}

func TestTheStateServesEachOpenCheckOfAnIssue(t *testing.T) {
	first, second := projectedAt.Add(-2*time.Hour), projectedAt.Add(-time.Hour)
	const key = "LEGION-208"
	store := projectionStore{
		issues: []record.Issue{{Key: key, Tree: key, Project: "LEGION", Phase: phase.Done, Status: "done"}},
		checks: []record.ProductionCheck{
			{Issue: key, OpenedAt: first, BoundAt: projectedAt, Number: 42, Role: claim.RoleTester},
			{Issue: key, OpenedAt: second, BoundAt: projectedAt, Number: 43, Role: claim.RoleTester},
		},
	}
	state, err := Project(t.Context(), Inputs{Store: store, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatal(err)
	}
	got := state.Issues[key]
	if len(got.ProductionChecks) != 2 || got.ProductionChecks[0].PullRequest != 42 || got.ProductionChecks[1].PullRequest != 43 {
		t.Fatalf("productionChecks = %+v, want checks #42 then #43", got.ProductionChecks)
	}
	if got.Check == nil || !reflect.DeepEqual(*got.Check, got.ProductionChecks[1]) {
		t.Fatalf("check = %+v, want the newest open check (#43)", got.Check)
	}
}

// An issue's open production check shows on its record as the check view: the repository, pull
// request and merge commit, the role the check records as the one that works it, the looks and
// whether the latest is open, what woke it — absent before a look wakes — the next look as the
// next wake, and whether the last look has started. The next wake is the time the checking agent
// named for itself where one stands (LEGION-208's) and the check's bound where none does
// (LEGION-209's, which has taken no look yet). An issue the store lists no open check for,
// closed or never opened, shows none.
func TestProjectShowsTheOpenProductionCheckOnItsIssue(t *testing.T) {
	opened := projectedAt.Add(-2 * time.Hour)
	woke := projectedAt.Add(-time.Hour)
	bound := opened.Add(336 * time.Hour)
	named := projectedAt.Add(6 * time.Hour)
	store := projectionStore{
		issues: []record.Issue{
			{Key: "LEGION-208", Project: "LEGION", Tree: "LEGION-208", Status: "done", Phase: phase.Done},
			{Key: "LEGION-209", Project: "LEGION", Tree: "LEGION-209", Status: "done", Phase: phase.Done},
			{Key: "LEGION-210", Project: "LEGION", Tree: "LEGION-210", Status: "done", Phase: phase.Done},
		},
		checks: []record.ProductionCheck{
			{Issue: "LEGION-208", Repo: "acme/widgets", Number: 42, MergeSHA: "merge-208", OpenedAt: opened, BoundAt: bound,
				Role: claim.RoleTester, Looks: 2, LookOpen: true, LookWakeAt: &woke, LastWakeKind: "issue.deployed",
				LastWakeDetail: "run 7 completed 2026-09-22T23:00:00Z", LastWakeAt: &woke, WakeAt: &named, Last: true},
			{Issue: "LEGION-209", Repo: "acme/widgets", Number: 43, OpenedAt: opened, BoundAt: bound, Role: claim.RoleImplementer},
		},
	}
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Claims: []supervise.Claim{}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	want := &api.CheckView{
		Repo: "acme/widgets", PullRequest: 42, MergeCommit: "merge-208", OpenedAt: opened, Role: "tester", Looks: 2, LookOpen: true,
		LastWake:   &api.CheckWakeView{Kind: "issue.deployed", Detail: "run 7 completed 2026-09-22T23:00:00Z", At: woke},
		NextWakeAt: named, Last: true,
	}
	if check := got.Issues["LEGION-208"].Check; !reflect.DeepEqual(check, want) {
		t.Fatalf("LEGION-208's check = %+v, want %+v", check, want)
	}
	wantBound := &api.CheckView{Repo: "acme/widgets", PullRequest: 43, OpenedAt: opened, Role: "implementer", NextWakeAt: bound}
	if check := got.Issues["LEGION-209"].Check; !reflect.DeepEqual(check, wantBound) {
		t.Fatalf("LEGION-209's check = %+v, want the check with no wake and no merge commit yet, bound %+v", check, wantBound)
	}
	if check := got.Issues["LEGION-210"].Check; check != nil {
		t.Fatalf("LEGION-210's check = %+v, want none", check)
	}
}

// The state shows an open production check without the look id of its current look
// (record.ProductionCheck.LookID): only that look's task gives the id to the checking role, so no
// field of the projected state, marshalled to the JSON the state route serves, holds the id. The
// check holds the look and the check instance the id was made for, so the id is the current
// look's (CurrentLookID), the one a report gives.
func TestTheProjectedCheckHoldsNoLookID(t *testing.T) {
	const lookID = "LOOKIDOFTHEPROJECTEDCHECK1"
	opened := projectedAt.Add(-2 * time.Hour)
	woke := projectedAt.Add(-time.Hour)
	check := record.ProductionCheck{Issue: "LEGION-208", Project: "LEGION", Tree: "LEGION-208", Repo: "acme/widgets", Number: 42,
		MergeSHA: "merge-208", OpenedAt: opened, BoundAt: opened.Add(336 * time.Hour), Role: claim.RoleTester, Looks: 2, LookOpen: true,
		LookWakeAt: &woke, LastWakeKind: "check wake", LastWakeDetail: "the tester's own wake", LastWakeAt: &woke,
		LookID: lookID, LookIDLook: 2, LookIDOpenedAt: opened, OpenedGeneration: 1}
	if got := check.CurrentLookID(); got != lookID {
		t.Fatalf("the check's current look id = %q, want %q", got, lookID)
	}
	store := projectionStore{
		issues: []record.Issue{{Key: "LEGION-208", Project: "LEGION", Tree: "LEGION-208", Status: "done", Phase: phase.Done}},
		checks: []record.ProductionCheck{check},
	}
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Claims: []supervise.Claim{}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	if view := got.Issues["LEGION-208"].Check; view == nil || view.Looks != 2 || !view.LookOpen {
		t.Fatalf("LEGION-208's check = %+v, want the open check at look 2", view)
	}
	body, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal the projected state: %v", err)
	}
	if strings.Contains(string(body), lookID) {
		t.Fatalf("the projected state holds the look id %q: %s", lookID, body)
	}
}

// A claim's capability report (LEGION-663) shows on its view, whatever process reported it — the
// view carries that process's incarnation for the reader to compare — and a claim no session has
// reported for shows no capabilities rather than an empty report.
func TestProjectShowsACapabilityReportOnlyOnTheClaimThatSentOne(t *testing.T) {
	const issue = "LEGION-208"
	architect := claim.Token("legion-legion-legion-208-architect")
	implementer := claim.Token("legion-legion-legion-208-implementer")
	report := capabilities.Report{
		Claim: implementer, Generation: 2,
		MeasuredAt: time.Date(2026, 10, 10, 2, 18, 59, 0, time.UTC),
		Rows: []capabilities.Row{
			{Name: capabilities.Subagents, OK: true, Detail: "6 task agents discovered"},
			{Name: capabilities.GitHub, Detail: "gh api user: HTTP 401"},
		},
	}
	report.Locator.Incarnation = "7f0c2f9a-6a4b-4f2e-9a1c-2f0d5a3b7e11/1"
	got, err := Project(context.Background(), Inputs{Store: projectionStore{}, Project: "LEGION", Claims: []supervise.Claim{
		{Token: architect, Issue: issue, Role: claim.RoleArchitect, State: supervise.StateReady, Session: "session-1"},
		{Token: implementer, Issue: issue, Role: claim.RoleImplementer, State: supervise.StateWorking, Session: "session-2"},
	}, Reports: map[claim.Token]capabilities.Report{implementer: report}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	view := got.Issues[issue]
	if view.Architect == nil || view.Architect.Capabilities != nil {
		t.Fatalf("architect = %#v, want its view with no capabilities: no session reported for it", view.Architect)
	}
	want := &api.CapabilityReportView{
		MeasuredAt:  report.MeasuredAt,
		Incarnation: "7f0c2f9a-6a4b-4f2e-9a1c-2f0d5a3b7e11/1",
		OK:          []string{"subagents"},
		Open:        []api.CapabilityGap{{Name: "github", Detail: "gh api user: HTTP 401"}},
	}
	if got := view.Workers[claim.RoleImplementer].Claim.Capabilities; !reflect.DeepEqual(got, want) {
		t.Fatalf("implementer capabilities = %#v, want %#v", got, want)
	}
}

// A due lifecycle row held behind its issue's running one (record.Store.HeldRows) shows on the
// state with its id, kind, issue, the row it waits on and how long it has waited, measured from
// the moment it became due; a row due in the future — not yet held, whatever the store says —
// shows no negative wait. The rows keep the store's order, and a state with none carries an empty
// list rather than none.
func TestProjectShowsTheHeldLifecycleRowsWithTheirWaits(t *testing.T) {
	start := record.OutboxRow{ID: 802, Kind: record.OutboxKindSupervise, Issue: "LEGION-208", NextAt: projectedAt.Add(-150 * time.Second)}
	removal := record.OutboxRow{ID: 804, Kind: record.OutboxKindWorkspaceRemove, Issue: "LEGION-209", NextAt: projectedAt.Add(time.Minute)}
	store := projectionStore{
		issues: []record.Issue{{Key: "LEGION-208", Project: "LEGION", Tree: "LEGION-208", Status: "in_progress", Phase: phase.Implementing}},
		held:   []record.HeldRow{{OutboxRow: start, WaitsOn: 801}, {OutboxRow: removal, WaitsOn: 803}},
	}
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	want := []api.HeldOutboxRow{
		{ID: 802, Kind: "supervise", Issue: "LEGION-208", WaitedSeconds: 150, WaitsOn: 801},
		{ID: 804, Kind: "workspace_remove", Issue: "LEGION-209", WaitedSeconds: 0, WaitsOn: 803},
	}
	if !reflect.DeepEqual(got.HeldOutboxRows, want) {
		t.Fatalf("heldOutboxRows = %#v, want %#v", got.HeldOutboxRows, want)
	}
	none, err := Project(context.Background(), Inputs{Store: projectionStore{}, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project with nothing held: %v", err)
	}
	if none.HeldOutboxRows == nil || len(none.HeldOutboxRows) != 0 {
		t.Fatalf("heldOutboxRows with nothing held = %#v, want an empty list", none.HeldOutboxRows)
	}
}

// The state names every issue Legion waits on a Dispatch issue nobody has finished for, judged
// from the project's mirror in the same transaction the rest of the state is read in: here the
// waiting root admission skips and the child the workflow holds at `admitted`, in
// one list sorted by issue key. A root carrying a run is never judged, whatever its links say,
// and a state with nothing blocked carries an empty list rather than none.
func TestProjectNamesWhatEveryBlockedRootAndChildWaitsOn(t *testing.T) {
	store := projectionStore{
		issues: []record.Issue{
			{Key: "LEGION-208", Project: "LEGION", Tree: "LEGION-208", Status: "in_progress", Phase: phase.Implementing},
			{Key: "LEGION-209", Project: "LEGION", Tree: "LEGION-208", Status: "todo", Phase: phase.Admitted},
			{Key: "LEGION-212", Project: "LEGION", Tree: "LEGION-212", Status: "todo", Phase: phase.Admitted, Rank: "00012", HandedOver: true},
			// A root another tree handed over, waiting for a slot with its run already under
			// way: promotion admits it whatever its links say, so the state reports no wait for
			// it either.
			{Key: "LEGION-211", Project: "LEGION", Tree: "LEGION-211", Status: "todo", Phase: phase.Testing, Rank: "00011", HandedOver: true, HandedOverFrom: "LEGION-200"},
		},
		slots: []record.Slot{{Issue: "LEGION-208", Index: 0, AdmittedAt: projectedAt}},
		mirror: []record.DispatchIssueRow{
			{Key: "LEGION-209", Project: "LEGION", Status: "todo", Blockers: []string{"LEGION-300", "LEGION-301"}},
			{Key: "LEGION-211", Project: "LEGION", Status: "todo", Blockers: []string{"LEGION-301"}},
			{Key: "LEGION-212", Project: "LEGION", Status: "todo", Blockers: []string{"LEGION-302"}},
			{Key: "LEGION-300", Project: "LEGION", Status: "done"},
			{Key: "LEGION-301", Project: "LEGION", Status: "in_progress"},
		},
	}
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	// LEGION-302 has no row of its own, which is not a finished issue: the wait stands.
	want := []api.BlockedIssue{
		{Issue: "LEGION-209", BlockedBy: []string{"LEGION-301"}},
		{Issue: "LEGION-212", BlockedBy: []string{"LEGION-302"}},
	}
	if !reflect.DeepEqual(got.Admission.Blocked, want) {
		t.Fatalf("blocked = %#v, want %#v", got.Admission.Blocked, want)
	}
	if !reflect.DeepEqual(got.Admission.Waiting, []string{"LEGION-211", "LEGION-212"}) {
		t.Fatalf("waiting = %#v, want the roots' waiting line unchanged", got.Admission.Waiting)
	}

	none, err := Project(context.Background(), Inputs{Store: projectionStore{}, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project with nothing blocked: %v", err)
	}
	if none.Admission.Blocked == nil || len(none.Admission.Blocked) != 0 {
		t.Fatalf("blocked with nothing waiting on a link = %#v, want an empty list", none.Admission.Blocked)
	}
}

// lineIssue is one record of the waiting line's fixture, carrying the fields the line reads and
// the repository fields every projected issue has. It is internal/admit's own lineIssue
// (line_order_test.go) written for this package, so the two fixtures are read side by side.
func lineIssue(key, tree, status string, stands phase.Phase, rank string) record.Issue {
	return record.Issue{Key: key, Tree: tree, Project: "LEGION", Title: key, Phase: stands, Generation: 1,
		Status: status, DispatchStatus: status, Rank: rank, HandedOver: true,
		Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets"}
}

// A4, read through the projected state rather than through record.Waiting: admission.waiting is
// the line in the line's own order, so a reader of GET /legion/v1/state — the controller, the
// Legion view — sees what admission will promote next and in what order.
//
// The fixture is the one internal/admit's TestTheWaitingLineRunsReturnsFirstThenTheBoardsRank
// proves over record.Waiting, so the two say the same thing about the same facts: the issues
// whose work came back first, oldest first on the one time axis an owed start and a gate's
// approval share, and then the issues whose first phase has never started, by the Dispatch rank
// of their tree's root. A root a person moved back to todo while its own tree runs is in no part
// of it: it holds no slot, and it is no root that never ran.
func TestProjectShowsTheWaitingLineInTheLinesOwnOrder(t *testing.T) {
	opened := projectedAt.Add(-2 * time.Hour)
	approved := 1
	store := projectionStore{
		issues: []record.Issue{
			lineIssue("LEGION-10", "LEGION-10", "in_progress", phase.Admitted, "M"),
			lineIssue("LEGION-11", "LEGION-10", "todo", phase.Admitted, "N"),
			lineIssue("LEGION-12", "LEGION-10", "in_progress", phase.Implementing, "O"),
			lineIssue("LEGION-20", "LEGION-20", "todo", phase.Admitted, "A"),
			lineIssue("LEGION-30", "LEGION-30", "todo", phase.Admitted, "Z"),
			lineIssue("LEGION-50", "LEGION-50", "todo", phase.Accepting, "B"),
		},
		lifecycles: []string{"LEGION-10", "LEGION-50"},
		gates: map[string]map[record.DesignStep]record.DesignGate{
			"LEGION-10": {record.DesignStepSpec: {Issue: "LEGION-10", Step: record.DesignStepSpec, LatestVersion: 1, ApprovedVersion: &approved, ApprovedMark: record.EventMark{Seq: 7, At: opened}, EverOpened: true}},
			"LEGION-50": {record.DesignStepSpec: {Issue: "LEGION-50", Step: record.DesignStepSpec, LatestVersion: 1, ApprovedVersion: &approved, ApprovedMark: record.EventMark{Seq: 8, At: opened}, EverOpened: true}},
		},
		owed: []record.OwedStart{{Issue: "LEGION-12", ID: 42, CreatedAt: projectedAt.Add(-time.Hour)}},
		rank: record.RankState{Decision: &record.RankDecision{
			Project: "LEGION", Setting: record.PriorityFirst, ReadAt: projectedAt,
			Bands: []record.RankBand{{Band: "none", Returned: []string{"LEGION-10", "LEGION-12"},
				Starting: []string{"LEGION-20", "LEGION-11", "LEGION-30"}}},
			First: "LEGION-10", Waiting: []string{"LEGION-10", "LEGION-11", "LEGION-12", "LEGION-20", "LEGION-30"},
			Returned: []string{"LEGION-10", "LEGION-12"},
		}},
	}
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	want := []string{"LEGION-10", "LEGION-12", "LEGION-20", "LEGION-11", "LEGION-30"}
	if !reflect.DeepEqual(got.Admission.Waiting, want) {
		t.Fatalf("admission.waiting = %#v, want %#v: the approved root's own first phase and the returning child first, then the board's rank",
			got.Admission.Waiting, want)
	}

	// The gate opened before the child's start came back, so the root goes first; an approval
	// that lands after it puts the root behind the child, which is the one axis the two share.
	// No key joins or leaves the line, but its returned keys swap their order, which the decision
	// was not read for: it no longer orders the line, which keeps its own order until Dispatch
	// is read again.
	gate := store.gates["LEGION-10"][record.DesignStepSpec]
	gate.ApprovedMark.At = projectedAt
	store.gates["LEGION-10"] = map[record.DesignStep]record.DesignGate{record.DesignStepSpec: gate}
	got, err = Project(context.Background(), Inputs{Store: store, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project with the gate opened last: %v", err)
	}
	if rank := got.Admission.Rank; rank == nil || rank.Unread == nil || rank.Unread.Reason != record.RankReasonLineChanged {
		t.Fatalf("admission.rank with the returned keys swapped = %+v, want the decision not current: %q", rank, record.RankReasonLineChanged)
	}
	if want := []string{"LEGION-12", "LEGION-10", "LEGION-11", "LEGION-20", "LEGION-30"}; !reflect.DeepEqual(got.Admission.Waiting, want) {
		t.Fatalf("admission.waiting with the gate opened last and no current decision = %#v, want the line's own order %#v", got.Admission.Waiting, want)
	}
	if slots := got.Admission.Slots; slots == nil || slots.BelowFirstWaiting != nil {
		t.Fatalf("admission.slots with no current decision = %+v, want no belowFirstWaiting", slots)
	}

	// The decision read for the new order orders the line again.
	store.rank.Decision.Bands[0].Returned = []string{"LEGION-12", "LEGION-10"}
	store.rank.Decision.First, store.rank.Decision.Returned = "LEGION-12", []string{"LEGION-12", "LEGION-10"}
	got, err = Project(context.Background(), Inputs{Store: store, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project with the decision read for the new order: %v", err)
	}
	if want := []string{"LEGION-12", "LEGION-10", "LEGION-20", "LEGION-11", "LEGION-30"}; !reflect.DeepEqual(got.Admission.Waiting, want) {
		t.Fatalf("admission.waiting with the gate opened last = %#v, want %#v", got.Admission.Waiting, want)
	}
}

// The state lists every project's issues, for the sake of a claim on an issue of another, but
// admission is this daemon's project's alone: the cap, the waiting line and the tick judge the
// project's own live records (record.Store.LiveIssues), so `waiting`, `trees` and `blocked` are
// read over those and no others. On a shared database another project's queued root, its
// answered awaiting_person root and whatever either waits on would otherwise reach this
// project's state as work this daemon neither runs nor admits.
func TestProjectJudgesAdmissionOverThisProjectsRecordsAlone(t *testing.T) {
	answeredAt := projectedAt.Add(-time.Hour)
	queuedElsewhere := lineIssue("OTHER-30", "OTHER-30", "todo", phase.Admitted, "A")
	queuedElsewhere.Project = "OTHER"
	answeredElsewhere := lineIssue("OTHER-40", "OTHER-40", "in_progress", phase.AwaitingPerson, "B")
	answeredElsewhere.Project = "OTHER"
	answeredElsewhere.Awaiting = &record.Awaiting{Ask: "ask-1", Since: record.EventMark{Seq: 9},
		AnsweredAt: &answeredAt, AnsweredBy: record.AnsweredByReply}
	store := projectionStore{
		issues: []record.Issue{
			lineIssue("LEGION-20", "LEGION-20", "todo", phase.Admitted, "Z"),
			queuedElsewhere, answeredElsewhere,
		},
		mirror: []record.DispatchIssueRow{
			{Key: "OTHER-30", Project: "OTHER", Status: "todo", Blockers: []string{"OTHER-31"}},
		},
	}

	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	if want := []string{"LEGION-20"}; !reflect.DeepEqual(got.Admission.Waiting, want) {
		t.Fatalf("admission.waiting = %#v, want %#v: this project's own line, with no root of OTHER in it", got.Admission.Waiting, want)
	}
	if want := []string{"LEGION-20"}; !reflect.DeepEqual(got.Admission.Trees, want) {
		t.Fatalf("admission.trees = %#v, want %#v: this project's own live trees", got.Admission.Trees, want)
	}
	if len(got.Admission.Blocked) != 0 {
		t.Fatalf("admission.blocked = %#v, want none: what a root of OTHER waits on is no wait of this project's", got.Admission.Blocked)
	}
	// Every project's issues are still listed, which is what a claim on an issue of another
	// project is shown against.
	for _, key := range []string{"LEGION-20", "OTHER-30", "OTHER-40"} {
		if _, listed := got.Issues[key]; !listed {
			t.Fatalf("the state lists %v, want %s among them: the issue list is every project's", slices.Sorted(maps.Keys(got.Issues)), key)
		}
	}
}

// Every root answers the deployment's gated steps as its own rows stand, a step it holds no row
// for included, and a child answers none: the gate is the root's, and its tree's work is held at
// its steps. A row of a step the deployment no longer gates — here the spec's, under a deployment
// that gates the criteria alone — is kept in the record and is in no entry, while that spec row
// still fills `designGate` beside the list.
func TestProjectAnswersEveryRootsGatedStepsAndNoChildsOwn(t *testing.T) {
	approved := 3
	store := projectionStore{
		issues: []record.Issue{
			{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208",
				Phase: phase.Implementing, Status: "in_progress", Rank: "A", HandedOver: true},
			{Key: "LEGION-209", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208",
				Phase: phase.Admitted, Status: "in_progress", Rank: "B", HandedOver: true},
		},
		gates: map[string]map[record.DesignStep]record.DesignGate{
			"LEGION-208": {
				record.DesignStepSpec: {Issue: "LEGION-208", Step: record.DesignStepSpec, ArtifactID: "spec-doc",
					LatestVersion: 3, ApprovedVersion: &approved},
			},
		},
	}

	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION",
		Steps: []record.DesignStep{record.DesignStepCriteria}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	want := []api.GatedStepView{{Step: record.DesignStepCriteria, Status: api.GatedStepUnregistered}}
	if root := got.Issues["LEGION-208"]; !reflect.DeepEqual(root.GatedSteps, want) {
		t.Errorf("the root's gatedSteps = %+v, want %+v: the one step the deployment gates, and not its spec row", root.GatedSteps, want)
	} else if root.DesignGate == nil || root.DesignGate.ArtifactID != "spec-doc" || root.DesignGate.CurrentVersion != 3 {
		t.Errorf("the root's designGate = %+v, want the spec row beside the list", root.DesignGate)
	}
	if child := got.Issues["LEGION-209"]; len(child.GatedSteps) != 0 {
		t.Errorf("the child's gatedSteps = %+v, want none: its tree is held at its root's steps", child.GatedSteps)
	}
}

// Under `root-issues` a root that registered its Verification document as criteria is held on it
// as on the spec (record.TreeSteps), so it answers two gated steps, the spec's first, and the
// criteria row is waiting on a person; a root that registered none answers the spec alone. The
// list is what a reader of the state or of `read_record` sees of the gate, so a criteria row that
// held work and was in no entry would hold the tree where no reader could see why.
func TestProjectAnswersARootsRegisteredCriteriaRowUnderRootIssues(t *testing.T) {
	approved, approvedBelow := 3, 1
	spec := func(root string) record.DesignGate {
		return record.DesignGate{Issue: root, Step: record.DesignStepSpec, ArtifactID: "spec-" + root, LatestVersion: 3, ApprovedVersion: &approved}
	}
	store := projectionStore{
		issues: []record.Issue{
			{Key: "LEGION-208", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-208",
				Phase: phase.Implementing, Status: "in_progress", Rank: "A", HandedOver: true},
			{Key: "LEGION-300", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Tree: "LEGION-300",
				Phase: phase.Implementing, Status: "in_progress", Rank: "B", HandedOver: true},
		},
		gates: map[string]map[record.DesignStep]record.DesignGate{
			"LEGION-208": {
				record.DesignStepSpec: spec("LEGION-208"),
				record.DesignStepCriteria: {Issue: "LEGION-208", Step: record.DesignStepCriteria, ArtifactID: "verification-LEGION-208",
					LatestVersion: 2, ApprovedVersion: &approvedBelow},
			},
			"LEGION-300": {record.DesignStepSpec: spec("LEGION-300")},
		},
	}

	// The one step spec, the list `gates.design: root-issues` resolves to.
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Steps: []record.DesignStep{record.DesignStepSpec}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	specView := func(root string) api.GatedStepView {
		return api.GatedStepView{Step: record.DesignStepSpec, ArtifactID: "spec-" + root, CurrentVersion: 3, ApprovedVersion: &approved,
			Status: api.GatedStepApproved}
	}
	for _, tc := range []struct {
		root string
		want []api.GatedStepView
	}{
		{root: "LEGION-208", want: []api.GatedStepView{specView("LEGION-208"),
			{Step: record.DesignStepCriteria, ArtifactID: "verification-LEGION-208", CurrentVersion: 2, ApprovedVersion: &approvedBelow,
				Status: api.GatedStepWaiting}}},
		{root: "LEGION-300", want: []api.GatedStepView{specView("LEGION-300")}},
	} {
		if view := got.Issues[tc.root]; !reflect.DeepEqual(view.GatedSteps, tc.want) {
			t.Errorf("%s's gatedSteps = %+v, want %+v", tc.root, view.GatedSteps, tc.want)
		}
	}
}

// Every issue `admission.waiting` names carries its own place in the line and the length of that
// list (contract 58): the places run 1 to the length in the order the list is published in, and
// no two issues stand at the same one. Nothing is filtered out of it — a member a Dispatch link
// blocks, a root a person has answered and a root whose first phase has never started each take
// their place, and what holds the blocked one is `admission.blocked` beside this. An issue
// holding a slot and an issue the line does not name carry no place at all: they stand in no
// line.
//
// The case runs under two Dispatch project keys, with nothing else between the runs: nothing of
// this field reads a project key, so each run gives the same places over the same line.
func TestTheWaitingLinePlaceIsOnEachListedIssue(t *testing.T) {
	for _, project := range []string{"LEGION", "WIDGETS"} {
		t.Run(project, func(t *testing.T) {
			key := func(n int) string { return fmt.Sprintf("%s-%d", project, n) }
			of := func(n int, status string, stands phase.Phase, rank string) record.Issue {
				issue := lineIssue(key(n), key(n), status, stands, rank)
				issue.Project = project
				return issue
			}
			answeredAt := projectedAt.Add(-time.Hour)
			answered := of(40, "in_progress", phase.AwaitingPerson, "D")
			answered.Awaiting = &record.Awaiting{Ask: "ask-1", Since: record.EventMark{Seq: 9},
				AnsweredAt: &answeredAt, AnsweredBy: record.AnsweredByReply}
			elsewhere := lineIssue("OTHER-70", "OTHER-70", "todo", phase.Admitted, "A")
			elsewhere.Project = "OTHER"
			store := projectionStore{
				issues: []record.Issue{
					of(10, "in_progress", phase.Implementing, "B"),
					of(20, "todo", phase.Admitted, "C"),
					of(30, "todo", phase.Admitted, "E"),
					answered, elsewhere,
				},
				slots: []record.Slot{{Issue: key(10), Index: 0, AdmittedAt: projectedAt}},
				// The blocker has no row of its own, which is not a finished issue: the wait stands.
				mirror: []record.DispatchIssueRow{
					{Key: key(30), Project: project, Status: "todo", Blockers: []string{key(99)}},
				},
			}

			got, err := Project(context.Background(), Inputs{Store: store, Project: project, Now: projectedAt})
			if err != nil {
				t.Fatalf("Project: %v", err)
			}
			line := got.Admission.Waiting
			for _, member := range []string{key(20), key(30), key(40)} {
				if !slices.Contains(line, member) {
					t.Fatalf("admission.waiting = %v, want %s among them: the blocked member, the answered root and the queued root all stand in the line", line, member)
				}
			}
			if blocked := got.Admission.Blocked; len(blocked) != 1 || blocked[0].Issue != key(30) {
				t.Fatalf("admission.blocked = %#v, want %s alone: what holds a member is read there, and holds it out of no place", blocked, key(30))
			}
			stands := make(map[int]string, len(line))
			for i, member := range line {
				place := got.Issues[member].WaitingLine
				if place == nil {
					t.Fatalf("%s stands at %d in %v and carries no waitingLine", member, i+1, line)
				}
				if place.Place != i+1 || place.Length != len(line) {
					t.Errorf("%s's waitingLine = %+v, want place %d of %d, its place in %v", member, *place, i+1, len(line), line)
				}
				if taken, twice := stands[place.Place]; twice {
					t.Errorf("%s and %s both stand at place %d of %v", taken, member, place.Place, line)
				}
				stands[place.Place] = member
			}
			for _, member := range []string{key(10), "OTHER-70"} {
				if place := got.Issues[member].WaitingLine; place != nil {
					t.Errorf("%s carries waitingLine %+v, want none: the line does not name it", member, *place)
				}
			}
		})
	}
}

// admission.active is every issue the slots table holds a row for: the projection names the row
// holders it finds and reads no phase of its own. An issue holds one of the cap's rows from the
// moment the daemon starts it while it stands in a phase that keeps one (record.KeepsSlot),
// except while it waits on another issue there, when it gives the row back and is not named here
// (admit's releaseSlotsForWaits), so a root waiting on a person is named there though no worker
// of it is running this second. The fixture gives a row to an issue in accepting and one in
// merging as well, which keep none and whose rows admission's release would take back; the
// projection names them all the same, since it reads the rows. An issue with no row of its own
// waits for nothing here: it stands in neither list.
func TestAdmissionActiveNamesTheIssuesHoldingARow(t *testing.T) {
	waiting := lineIssue("LEGION-10", "LEGION-10", "in_progress", phase.AwaitingPerson, "A")
	waiting.Awaiting = &record.Awaiting{Ask: "ask-q", Since: record.EventMark{Seq: 5, At: projectedAt.Add(-time.Hour)}}
	store := projectionStore{
		issues: []record.Issue{
			waiting,
			lineIssue("LEGION-11", "LEGION-10", "needs_review", phase.Accepting, "B"),
			lineIssue("LEGION-12", "LEGION-10", "retro", phase.Merging, "C"),
			lineIssue("LEGION-13", "LEGION-10", "done", phase.Done, "D"),
		},
		lifecycles: []string{"LEGION-10"},
		slots: []record.Slot{
			{Issue: "LEGION-10", Index: 0, AdmittedAt: projectedAt},
			{Issue: "LEGION-11", Index: 1, AdmittedAt: projectedAt},
			{Issue: "LEGION-12", Index: 2, AdmittedAt: projectedAt},
		},
	}

	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}

	if want := []string{"LEGION-10", "LEGION-11", "LEGION-12"}; !reflect.DeepEqual(got.Admission.Active, want) {
		t.Fatalf("admission.active = %#v, want %#v: each of the three the fixture gives a row holds one, the root waiting on a person among them",
			got.Admission.Active, want)
	}
	if len(got.Admission.Waiting) != 0 {
		t.Fatalf("admission.waiting = %#v, want none: three of the four hold a row already, and the fourth has left the workflow",
			got.Admission.Waiting)
	}
}

// A worker's view carries the counts of the moves back its issue has made, as the implementer's
// row holds them, and a worker whose row counts none carries no counts at all rather than an
// empty map: a reader of the fleet tells an issue that has had no move back from one whose
// counts the daemon holds (api.PhaseView.BackwardMoves).
//
// This is the one read that joins the record's counts to the state route. The route's own proofs
// build the view themselves, so a build that counted every move back and served none - the join
// below left out - passes every one of them and serves a fleet with no counts in it at all.
func TestProjectShowsEachWorkerItsIssuesBackwardMoveCounts(t *testing.T) {
	implementer, tester := claim.Token("legion-208-implementer"), claim.Token("legion-208-tester")
	counts := map[string]int{"testing-implementing": 4, "reviewing-implementing": 2}
	store := projectionStore{
		issues: []record.Issue{{Key: "LEGION-208", Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main",
			GitHubRepo: "acme/widgets", Tree: "LEGION-208", Status: "in_progress", Phase: phase.Implementing}},
		phases: map[string][]record.PhaseRow{"LEGION-208": {
			{Issue: "LEGION-208", Role: claim.RoleImplementer, Claim: implementer, Rounds: 7, ConflictRounds: 1, BackwardMoves: counts},
			{Issue: "LEGION-208", Role: claim.RoleTester, Claim: tester},
		}},
	}

	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Claims: []supervise.Claim{
		{Token: implementer, Issue: "LEGION-208", Role: claim.RoleImplementer, State: supervise.StateIdle, Session: "ses_implementer"},
		{Token: tester, Issue: "LEGION-208", Role: claim.RoleTester, State: supervise.StateIdle, Session: "ses_tester"},
	}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}

	workers := got.Issues["LEGION-208"].Workers
	if !reflect.DeepEqual(workers[claim.RoleImplementer].BackwardMoves, counts) || workers[claim.RoleImplementer].Rounds != 7 {
		t.Fatalf("the implementer's view counts %v over %d rounds, want %v over 7: the counts the record holds are what the route serves",
			workers[claim.RoleImplementer].BackwardMoves, workers[claim.RoleImplementer].Rounds, counts)
	}
	if len(workers[claim.RoleTester].BackwardMoves) != 0 {
		t.Fatalf("the tester's view counts %v, want none: the counts are kept on the implementer's row alone",
			workers[claim.RoleTester].BackwardMoves)
	}
}

// An issue with plan rows counts its returns on its task (record.ReturnCounts), so the implementer's
// view of it shows the task's counts, read for every issue in one statement
// (record.Store.PlanTasksOf); its implementer's phases row counts nothing. An issue with no plan
// rows shows the counts its implementer's phases row holds, as before plans.
func TestProjectShowsATasksCountsAndAnIssueWithNoPlanRowsItsImplementersRow(t *testing.T) {
	planned, unplanned := claim.Token("legion-208-implementer"), claim.Token("legion-209-implementer")
	taskMoves := map[string]int{"reviewing-implementing": 3, "testing-implementing": 2}
	rowMoves := map[string]int{"testing-implementing": 1}
	issue := func(key string) record.Issue {
		return record.Issue{Key: key, Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
			Tree: key, Status: "in_progress", Phase: phase.Implementing, Generation: 1}
	}
	store := projectionStore{
		issues: []record.Issue{issue("LEGION-208"), issue("LEGION-209")},
		phases: map[string][]record.PhaseRow{
			"LEGION-208": {{Issue: "LEGION-208", Role: claim.RoleImplementer, Claim: planned}},
			"LEGION-209": {{Issue: "LEGION-209", Role: claim.RoleImplementer, Claim: unplanned, Pass: 2, Rounds: 1, BackwardMoves: rowMoves}},
		},
		planTasks: []record.PlanTask{{Issue: "LEGION-208", Generation: 1, Task: "a", State: record.TaskRunning,
			Place:  record.TaskPlace{Kind: record.PlaceStep, Position: 1},
			Counts: record.ReturnCounts{Pass: 5, Rounds: 3, BackwardMoves: taskMoves, CapTold: 3}}},
	}

	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Claims: []supervise.Claim{
		{Token: planned, Issue: "LEGION-208", Role: claim.RoleImplementer, State: supervise.StateIdle, Session: "ses_208"},
		{Token: unplanned, Issue: "LEGION-209", Role: claim.RoleImplementer, State: supervise.StateIdle, Session: "ses_209"},
	}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	for _, want := range []struct {
		key          string
		pass, rounds int
		moves        map[string]int
		where        string
	}{
		{"LEGION-208", 5, 3, taskMoves, "its task's"},
		{"LEGION-209", 2, 1, rowMoves, "its implementer's phases row's"},
	} {
		view := got.Issues[want.key].Workers[claim.RoleImplementer]
		if view.Pass != want.pass || view.Rounds != want.rounds || !reflect.DeepEqual(view.BackwardMoves, want.moves) {
			t.Fatalf("the implementer's view of %s counts pass %d, rounds %d, moves %v; want %s %d, %d and %v",
				want.key, view.Pass, view.Rounds, view.BackwardMoves, want.where, want.pass, want.rounds, want.moves)
		}
	}
}

// Every issue of a live tree is served that tree's quiet time (contract 111): `treeMovedAt`, the
// newest movement the daemon has seen anywhere in the tree, and `quietHours`, how long the tree
// has been still at the instant the state is measured at. The pair is the tree's, so the root
// and its child in retro carry the same two values. The child has no live binding and holds
// no slot, but the root does. The child's record has the newest movement, so both issues
// report that movement rather than the newest movement of each issue.
//
// An issue whose tree has left the workflow carries neither key: it is the root of no live tree,
// there is nothing of the deployment's left waiting on it, and a quiet time for it would be the
// age of a finished piece of work rather than a measure of anything that stopped.
func TestTheStateReportsEachTreesQuietTime(t *testing.T) {
	root := lineIssue("LEGION-10", "LEGION-10", "in_progress", phase.Implementing, "A")
	root.MovedAt = projectedAt.Add(-3 * time.Hour)
	child := lineIssue("LEGION-11", "LEGION-10", "retro", phase.Retro, "B")
	child.MovedAt = projectedAt.Add(-90 * time.Minute)
	left := lineIssue("LEGION-20", "LEGION-20", "done", phase.Done, "C")
	left.MovedAt = projectedAt.Add(-10 * time.Minute)
	store := projectionStore{
		issues: []record.Issue{root, child, left},
		// The one tree whose lifecycle stands open under the workflow, which is what makes it
		// live; LEGION-20's closed with its issue, so no root of it is among the live ones.
		lifecycles: []string{"LEGION-10"},
		slots:      []record.Slot{{Issue: "LEGION-10", Index: 0, AdmittedAt: projectedAt.Add(-4 * time.Hour)}},
	}

	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	if trees := got.Admission.Trees; !slices.Equal(trees, []string{"LEGION-10"}) {
		t.Fatalf("admission.trees = %v, want LEGION-10 alone: the tree that left the workflow must be no live root, or this test proves nothing", trees)
	}
	if got.Issues["LEGION-10"].Slot == nil || got.Issues["LEGION-11"].Slot != nil {
		t.Fatalf("the root holds slot %+v and the child in retro holds %+v, want a row on the root and none on the child; this test proves nothing",
			got.Issues["LEGION-10"].Slot, got.Issues["LEGION-11"].Slot)
	}
	for _, key := range []string{"LEGION-10", "LEGION-11"} {
		view := got.Issues[key]
		if view.TreeMovedAt == nil || view.QuietHours == nil {
			t.Fatalf("%s is served movement %v and quiet hours %v, want its tree's measure on both",
				key, view.TreeMovedAt, view.QuietHours)
		}
		if !view.TreeMovedAt.Equal(child.MovedAt) {
			t.Errorf("%s's movement = %s, want %s, the newest movement of its tree, which is the child's",
				key, view.TreeMovedAt, child.MovedAt)
		}
		if *view.QuietHours != 1.5 {
			t.Errorf("%s's quiet hours = %v, want 1.5, the hours between its tree's newest movement and this read",
				key, *view.QuietHours)
		}
	}
	if view := got.Issues["LEGION-20"]; view.TreeMovedAt != nil || view.QuietHours != nil {
		t.Errorf("the issue whose tree left the workflow is served movement %v and quiet hours %v, want neither",
			view.TreeMovedAt, view.QuietHours)
	}
}

// The failure record and the held phase as the projection joins them to the state route
// (dispatch://INFRA-3083): a claim the daemon holds a cause for carries why it failed, keyed on
// the stored cause rather than on the claim's state, so a claim an operator retired after it
// failed carries it still and a claim that never failed carries nothing; and a held issue
// carries the phase its hold took it out of.
//
// The two keys part on one point, which is R4's deliberate difference: `heldFrom` is served
// whatever the issue's tree is doing, while `holdReason` is withheld from a tree that lingers.
// A `todo` on a held root is exactly the act that releases a lingering tree's root, and the
// phase it goes back to is what that act needs, so the phase stands outside the guard the
// reason stands inside.
//
// This is the one read that joins the record to the route: the route's own proofs build the
// views themselves, so a build that recorded every cause and served none passes every one of
// them.
func TestProjectShowsTheFailureRecordAndTheHeldPhase(t *testing.T) {
	running, lingering := claim.Token("legion-220-implementer"), claim.Token("legion-221-implementer")
	unfailed := claim.Token("legion-220-tester")
	lingerUntil := projectedAt.Add(time.Hour)
	failedAt := projectedAt.Add(-10 * time.Minute)
	held := func(key string, from phase.Phase) record.Issue {
		issue := lineIssue(key, key, "in_progress", phase.Held, "A")
		issue.Hold = &record.Hold{From: from, Reason: record.HoldEscalated}
		return issue
	}
	lingers := held("LEGION-221", phase.Testing)
	lingers.LingerUntil = &lingerUntil
	store := projectionStore{
		issues: []record.Issue{held("LEGION-220", phase.Implementing), lingers},
		phases: map[string][]record.PhaseRow{
			"LEGION-220": {
				{Issue: "LEGION-220", Role: claim.RoleImplementer, Claim: running},
				{Issue: "LEGION-220", Role: claim.RoleTester, Claim: unfailed},
			},
			"LEGION-221": {{Issue: "LEGION-221", Role: claim.RoleImplementer, Claim: lingering}},
		},
		lifecycles: []string{"LEGION-220"},
	}
	// The implementer of the running tree failed and nothing has launched it since; the
	// implementer of the lingering tree failed and an operator retired it after, which clears
	// nothing (supervise's launchNow is the only site that does); the tester never failed.
	failed := supervise.Claim{
		Token: running, Issue: "LEGION-220", Role: claim.RoleImplementer, State: supervise.StateFailed,
		Session: "ses_implementer_220", Failure: "launch failures ran out", FailureCause: supervise.CauseDied,
		FailedAt: failedAt, Budgets: supervise.Budgets{LaunchFailures: 3, Deaths: 1},
	}
	retired := supervise.Claim{
		Token: lingering, Issue: "LEGION-221", Role: claim.RoleImplementer, State: supervise.StateRetired,
		Session: "ses_implementer_221", Failure: "prompt retirements ran out",
		FailureCause: supervise.CausePromptRetiresExhausted, FailedAt: failedAt,
		Budgets: supervise.Budgets{PromptFailures: 3, PromptRetires: 2},
	}

	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Claims: []supervise.Claim{
		failed, retired,
		{Token: unfailed, Issue: "LEGION-220", Role: claim.RoleTester, State: supervise.StateIdle, Session: "ses_tester_220"},
	}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}

	runs := got.Issues["LEGION-220"]
	if runs.HeldFrom != string(phase.Implementing) || runs.HoldReason != string(record.HoldEscalated) {
		t.Errorf("the root of the running tree is held from %q for %q, want held from %s for %s",
			runs.HeldFrom, runs.HoldReason, phase.Implementing, record.HoldEscalated)
	}
	if view := runs.Workers[claim.RoleImplementer].Claim.Failure; !reflect.DeepEqual(view, api.FailureViewOf(failed)) {
		t.Errorf("the failed implementer carries %+v, want the record the claim holds, %+v", view, api.FailureViewOf(failed))
	}
	if view := runs.Workers[claim.RoleTester].Claim.Failure; view != nil {
		t.Errorf("the tester carries the failure record %+v, want none: it never failed", view)
	}

	lingered := got.Issues["LEGION-221"]
	if lingered.HeldFrom != string(phase.Testing) || lingered.HoldReason != "" {
		t.Errorf("the root of the lingering tree is held from %q for %q, want held from %s with no reason shown",
			lingered.HeldFrom, lingered.HoldReason, phase.Testing)
	}
	if view := lingered.Workers[claim.RoleImplementer].Claim.Failure; !reflect.DeepEqual(view, api.FailureViewOf(retired)) {
		t.Errorf("the retired implementer carries %+v, want the record its failure wrote, %+v",
			view, api.FailureViewOf(retired))
	}
}

// An issue's view carries a mergeWait object for exactly the review rounds that wait on GitHub's
// answer about merging the head (classify.RoundWaitsOnMergeState over a pull request the record
// holds open), and for no other: an approval standing on a head GitHub has answered nothing for
// yet (LEGION-208) and one standing on a head GitHub will not merge from and the round does not
// end on, `behind`, whose architect and reviewer have been told (LEGION-209, which carries the
// told marks the first does not). A round whose issue is not reviewing (LEGION-210), one no
// approval decided (LEGION-211), one whose head GitHub reports mergeable (LEGION-212), one whose
// pull request the record no longer holds open (LEGION-213) and one whose `blocked` answer ends the
// round (LEGION-215, classify.MergeOutcomeOf) carry none.
//
// checkRuns counts the fence's runs stamped with the current head alone: LEGION-209 counts the
// two reported on its own head and not the third, of a name reported on the head before it, and
// LEGION-208 counts none at all, which is the true account of a head whose push started CI that
// has reported nothing yet. stateReadAt is absent for LEGION-208, whose pull request no read has
// ever answered for: the zero instant is no time a read happened at. It is absent for LEGION-214
// for a reason of its own: that row was written before the migration that added the stamp, so
// the record holds a merge state GitHub gave — `behind` — beside a zero moment, which is the
// row `api.MergeWaitView.StateReadAt` and the schema's `stateReadAt` both describe. Such a view
// carries the state and no `stateReadAt` at all, so a reader is never handed a read at the zero
// instant for a state that was truly read.
func TestProjectShowsWhatAReviewRoundWaitsOnFromGitHub(t *testing.T) {
	read := projectedAt.Add(-20 * time.Minute)
	updated := projectedAt.Add(-3 * time.Hour)
	issue := func(key string, at phase.Phase) record.Issue {
		return record.Issue{Key: key, Project: "LEGION", Repo: "acme/widgets", DefaultBranch: "main",
			GitHubRepo: "acme/widgets", Tree: key, Status: "needs_review", Phase: at}
	}
	reviewer := func(key string, decision *record.ReviewDecision) []record.PhaseRow {
		return []record.PhaseRow{{Issue: key, Role: claim.RoleReviewer, Claim: "gone-reviewer", Decision: decision}}
	}
	approved := func() *record.ReviewDecision {
		return &record.ReviewDecision{State: "approved", Body: "ship it", Head: "h2"}
	}
	behind := func(key string, number int) *record.PullRequest {
		return &record.PullRequest{Issue: key, Repo: "acme/widgets", Number: number, HeadSHA: "h2",
			State: record.PullRequestOpen, MergeState: record.MergeStateBehind, StateReadAt: read, HeadUpdatedAt: updated,
			CheckRuns: []record.AttemptRun{{Name: "unit", ID: 11, Head: "h2"}, {Name: "lint", ID: 12, Head: "h2"},
				{Name: "e2e", ID: 13, Head: "h1"}}}
	}
	told := approved()
	told.ToldStuckHead, told.ToldStuckState = "h2", record.MergeStateBehind
	merged := behind("LEGION-213", 47)
	merged.State = record.PullRequestMerged
	mergeable := behind("LEGION-212", 46)
	mergeable.MergeState = record.MergeStateClean
	// The head GitHub holds `blocked` and MERGEABLE, nothing of it running, once both of its own
	// check runs have concluded, with no review asked for: the merger's merge answers that state,
	// so the approval ends the round.
	concluded := behind("LEGION-215", 49)
	concluded.Mergeability, concluded.MergeState = record.MergeabilityMergeable, record.MergeStateBlocked
	concluded.ReviewsRequested, concluded.HeadChecks, concluded.EvidenceReadAt = new(0), record.HeadChecksConcluded, concluded.StateReadAt
	// The row a daemon wrote before the migration that added the read stamp: GitHub's answer is
	// recorded and the moment of the read is not, which no row written since can be.
	premigration := behind("LEGION-214", 48)
	premigration.StateReadAt = time.Time{}
	store := projectionStore{
		issues: []record.Issue{
			issue("LEGION-208", phase.Reviewing), issue("LEGION-209", phase.Reviewing), issue("LEGION-210", phase.Testing),
			issue("LEGION-211", phase.Reviewing), issue("LEGION-212", phase.Reviewing), issue("LEGION-213", phase.Reviewing),
			issue("LEGION-214", phase.Reviewing), issue("LEGION-215", phase.Reviewing),
		},
		phases: map[string][]record.PhaseRow{
			"LEGION-208": reviewer("LEGION-208", approved()),
			"LEGION-209": reviewer("LEGION-209", told),
			"LEGION-210": reviewer("LEGION-210", approved()),
			"LEGION-211": reviewer("LEGION-211", &record.ReviewDecision{State: "changes_requested", Body: "rename it", Head: "h2"}),
			"LEGION-212": reviewer("LEGION-212", approved()),
			"LEGION-213": reviewer("LEGION-213", approved()),
			"LEGION-214": reviewer("LEGION-214", approved()),
			"LEGION-215": reviewer("LEGION-215", approved()),
		},
		pullRequests: map[string]*record.PullRequest{
			// The head a push has just moved to: GitHub has answered nothing for it, and the
			// fence still holds the run of the head before it.
			"LEGION-208": {Issue: "LEGION-208", Repo: "acme/widgets", Number: 42, HeadSHA: "h2",
				State: record.PullRequestOpen, MergeState: record.MergeStateUnread, HeadUpdatedAt: updated,
				CheckRuns: []record.AttemptRun{{Name: "unit", ID: 9, Head: "h1"}}},
			"LEGION-209": behind("LEGION-209", 43),
			"LEGION-210": behind("LEGION-210", 44),
			"LEGION-211": behind("LEGION-211", 45),
			"LEGION-212": mergeable,
			"LEGION-213": merged,
			"LEGION-214": premigration,
			"LEGION-215": concluded,
		},
	}
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Claims: []supervise.Claim{}, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	waiting := &api.MergeWaitView{WaitsOn: "h2", HeadUpdatedAt: &updated}
	if wait := got.Issues["LEGION-208"].MergeWait; !reflect.DeepEqual(wait, waiting) {
		t.Fatalf("LEGION-208's mergeWait = %+v, want %+v: the round waits for GitHub's first answer about the head, which no read has given and no CI settlement has brought a run for",
			wait, waiting)
	}
	stuck := &api.MergeWaitView{WaitsOn: "h2", MergeState: "behind", StateReadAt: &read, HeadUpdatedAt: &updated,
		CheckRuns: 2, ToldHead: "h2", ToldState: "behind"}
	if wait := got.Issues["LEGION-209"].MergeWait; !reflect.DeepEqual(wait, stuck) {
		t.Fatalf("LEGION-209's mergeWait = %+v, want %+v: the stuck round carries the state read, when it was read, the head's own two check runs and the marks it was told by",
			wait, stuck)
	}
	unstamped := &api.MergeWaitView{WaitsOn: "h2", MergeState: "behind", HeadUpdatedAt: &updated, CheckRuns: 2}
	if wait := got.Issues["LEGION-214"].MergeWait; !reflect.DeepEqual(wait, unstamped) {
		t.Fatalf("LEGION-214's mergeWait = %+v, want %+v: a row written before the migration holds the state GitHub gave with no moment of the read, and the view carries that state without a stateReadAt",
			wait, unstamped)
	}
	for _, tc := range []struct{ key, why string }{
		{"LEGION-210", "the issue is not reviewing"},
		{"LEGION-211", "no approval decided the round"},
		{"LEGION-212", "GitHub reports the head one the issue may advance on"},
		{"LEGION-213", "the record no longer holds the pull request open"},
		{"LEGION-215", "GitHub answers blocked with both of the head's own check runs concluded, which ends the round"},
	} {
		if wait := got.Issues[tc.key].MergeWait; wait != nil {
			t.Fatalf("%s's mergeWait = %+v, want none: %s", tc.key, wait, tc.why)
		}
	}
}

// The served issue names each role whose start waits because the issue's pod was built before the
// deployment defined it: such a role has no claim to show, and its start row waits on its backoff,
// which no other part of the state lists. An issue with no such start names none, and its JSON
// holds no such key.
func TestTheServedIssueNamesTheRoleWhoseStartWaitsForItsPod(t *testing.T) {
	store := projectionStore{
		issues: []record.Issue{
			{Key: "LEGION-208", Project: "LEGION", Tree: "LEGION-208", Status: "in_progress", Phase: phase.Implementing},
			{Key: "LEGION-209", Project: "LEGION", Tree: "LEGION-209", Status: "in_progress", Phase: phase.Implementing},
		},
		waitingForPod: map[string][]claim.Role{"LEGION-208": {"checker"}},
	}
	got, err := Project(context.Background(), Inputs{Store: store, Project: "LEGION", Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	if waiting := got.Issues["LEGION-208"].StartWaitsForPod; !slices.Equal(waiting, []string{"checker"}) {
		t.Errorf("LEGION-208's startWaitsForPod = %v, want [checker]", waiting)
	}
	if waiting := got.Issues["LEGION-209"].StartWaitsForPod; waiting != nil {
		t.Errorf("LEGION-209's startWaitsForPod = %v, want none", waiting)
	}
	waiting, err := json.Marshal(got.Issues["LEGION-208"])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(waiting), `"startWaitsForPod":["checker"]`) {
		t.Errorf("LEGION-208's JSON = %s, want it to hold \"startWaitsForPod\":[\"checker\"]", waiting)
	}
	other, err := json.Marshal(got.Issues["LEGION-209"])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(other), "startWaitsForPod") {
		t.Errorf("LEGION-209's JSON = %s, want no startWaitsForPod key", other)
	}
}

// An issue at step is worked by the role of its running step, which no phase names
// (phase.RoleFor answers none for step), so the served issue names that role (`stepRole`,
// record.Issue.ObservedStepRole) and carries that role's entry and the entry its claim was given, as an
// issue at testing carries its tester's; a child at step carries that role's handshake too, as a
// child at testing carries its tester's. An issue held from step names the role too, as it names
// `heldFrom`, and carries neither number, as every held issue does. An issue at a phase of
// Legion's names no `stepRole`, whatever its plan rows say runs there: its phase names the role.
func TestTheServedStateNamesTheRunningDeploymentRole(t *testing.T) {
	const project, checker = "LEGION", claim.Role("checker")
	// issue stands at p with one running step of role at place 2, the step its phase, or the phase
	// its hold is from, runs (record.RunningStep, as a read of its plan rows answers it), and the
	// step role its last write recorded (record.Issue.ObservedStepRole), which the route serves.
	issue := func(key string, p phase.Phase, running claim.Role) record.Issue {
		at := p
		if p == phase.Held {
			at = phase.Step
		}
		return record.Issue{Key: key, Project: project, Tree: key, Phase: p, Status: "in_progress",
			Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Rank: key,
			Running: []record.RunningStep{{Task: "a", Place: record.TaskPlace{Kind: record.PlaceStep, Position: 2}, Role: running,
				Phase: at, Agent: claim.Agent(running)}},
			ObservedStepRole: running}
	}
	held := issue("LEGION-71", phase.Held, checker)
	held.Hold = &record.Hold{From: phase.Step, Reason: record.HoldEscalated}
	child := issue("LEGION-73", phase.Step, checker)
	child.Tree, child.Generation = "LEGION-70", 1
	queuedAt, confirmedAt := projectedAt.Add(-20*time.Minute), projectedAt.Add(-15*time.Minute)
	store := projectionStore{
		issues: []record.Issue{issue("LEGION-70", phase.Step, checker), held, issue("LEGION-72", phase.Testing, claim.RoleTester), child},
		phases: map[string][]record.PhaseRow{
			"LEGION-70": {
				{Issue: "LEGION-70", Role: claim.RoleImplementer, Claim: realToken("LEGION-70", claim.RoleImplementer), Entry: 2},
				{Issue: "LEGION-70", Role: checker, Claim: realToken("LEGION-70", checker), Entry: 3},
			},
			"LEGION-71": {{Issue: "LEGION-71", Role: checker, Claim: realToken("LEGION-71", checker), Entry: 4}},
			"LEGION-72": {{Issue: "LEGION-72", Role: claim.RoleTester, Claim: realToken("LEGION-72", claim.RoleTester), Entry: 2}},
			"LEGION-73": {{Issue: "LEGION-73", Role: checker, Claim: realToken("LEGION-73", checker), Entry: 2}},
		},
	}
	claims := []supervise.Claim{
		{Token: realToken("LEGION-70", claim.RoleImplementer), Issue: "LEGION-70", Role: claim.RoleImplementer, State: supervise.StateIdle,
			Session: "ses_implementer_70", GivenEntry: 2},
		{Token: realToken("LEGION-70", checker), Issue: "LEGION-70", Role: checker, State: supervise.StateSuspended,
			Session: "ses_checker_70", GivenEntry: 1},
		{Token: realToken("LEGION-71", checker), Issue: "LEGION-71", Role: checker, State: supervise.StateSuspended,
			Session: "ses_checker_71", GivenEntry: 1},
		{Token: realToken("LEGION-72", claim.RoleTester), Issue: "LEGION-72", Role: claim.RoleTester, State: supervise.StateWorking,
			Session: "ses_tester_72", GivenEntry: 2},
		{Token: realToken("LEGION-73", checker), Issue: "LEGION-73", Role: checker, State: supervise.StateWorking,
			Session: "ses_checker_73", GivenEntry: 2,
			Handshake: supervise.EntryHandshake{Entry: 2, Generation: 1, QueuedAt: queuedAt, ConfirmedAt: confirmedAt}},
	}

	got, err := Project(context.Background(), Inputs{Store: store, Project: project, Claims: claims, Now: projectedAt})
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	for _, want := range []struct {
		key                    string
		stepRole, heldFrom     string
		phaseEntry, givenEntry int64
	}{
		// The checker's own row and claim, not the implementer's that ran the step before.
		{key: "LEGION-70", stepRole: "checker", phaseEntry: 3, givenEntry: 1},
		{key: "LEGION-71", stepRole: "checker", heldFrom: "step"},
		{key: "LEGION-72", phaseEntry: 2, givenEntry: 2},
		{key: "LEGION-73", stepRole: "checker", phaseEntry: 2, givenEntry: 2},
	} {
		view, known := got.Issues[want.key]
		if !known {
			t.Fatalf("%s is in no issue of the projected state; this test proves nothing", want.key)
		}
		document := wire(t, view)
		served, carried := document["stepRole"]
		if want.stepRole == "" && carried {
			t.Errorf("%s is served stepRole %v, want no stepRole: its phase names its role", want.key, served)
		}
		if want.stepRole != "" && served != want.stepRole {
			t.Errorf("%s is served stepRole %v, want %q: %s", want.key, served, want.stepRole, canonical(t, document))
		}
		if view.HeldFrom != want.heldFrom || view.PhaseEntry != want.phaseEntry || view.GivenEntry != want.givenEntry {
			t.Errorf("%s is projected held from %q with entry %d given %d, want held from %q with entry %d given %d",
				want.key, view.HeldFrom, view.PhaseEntry, view.GivenEntry, want.heldFrom, want.phaseEntry, want.givenEntry)
		}
	}
	if view := got.Issues["LEGION-73"]; view.EntryQueuedAt == nil || !view.EntryQueuedAt.Equal(queuedAt) ||
		view.EntryConfirmedAt == nil || !view.EntryConfirmedAt.Equal(confirmedAt) {
		t.Errorf("the child LEGION-73 at step carries the handshake queued %v confirmed %v, want its checker's, queued %s confirmed %s",
			view.EntryQueuedAt, view.EntryConfirmedAt, queuedAt, confirmedAt)
	}
}
