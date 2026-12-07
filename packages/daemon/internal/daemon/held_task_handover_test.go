package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/admit"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/workflow"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

const (
	heldTaskRoot    = "LEGION-310"
	heldTaskChild   = "LEGION-311"
	heldTaskProject = "LEGION"
)

// A root architect's start task names the decisions a person made while nobody in the root's tree
// could hear them, and the claim's write of the delivery that task is queued as takes those rows
// from the start row and holds them: they stand where they always stood, under the issue each was
// decided on, and the delivery's confirmation is what tells them. Such a task waits on the claim,
// unsent, while its root is parked, lingering or waiting for its slot (supervise's
// Deps.RootHears), and the root's linger can hand a child of that tree to Legion meanwhile. The
// child is a tree of its own from then on, so a hold of a claim of the tree it left counts for
// nothing and the child's own architect names what was decided on it; the old architect's task
// must stop naming it, or the next run of the tree the child left is told a decision it is owed
// nothing of. The task is re-read where the machine owns it, as it is about to be sent
// (supervise's Deps.RootTask, the daemon's rootTask), and what the record still shows in this
// root's tree is what goes.
func TestAHeldTaskIsSentWithoutTheDecisionsAHandOverGaveToTheChild(t *testing.T) {
	t.Parallel()
	rig := newHeldTaskRig(t)
	rig.waitForSlot()
	onTheRoot := rig.decide(heldTaskRoot)
	onTheChild := rig.decide(heldTaskChild)
	rig.runRow(rig.enqueueStart())
	pending := rig.pending()
	if pending == nil || !strings.Contains(pending.Task, onTheRoot) || !strings.Contains(pending.Task, onTheChild) {
		t.Fatalf("the architect's held task = %#v, want the start's task naming %s and %s", pending, onTheRoot, onTheChild)
	}
	if prompts := rig.conn.Prompts(); len(prompts) != 0 {
		t.Fatalf("the lingering root's architect was prompted %#v, want the task held while nobody hears it", prompts)
	}
	held := keptDecisions(t, rig.pool, rig.records, heldTaskRoot)
	if len(held) != 2 {
		t.Fatalf("%s keeps %s, want both decisions standing, held by the task the claim took: a held task's decisions are "+
			"told at its own confirmation, not when it is queued", heldTaskRoot, keptRefs(held))
	}
	for _, kept := range held {
		if kept.HeldBy.Claim != string(rig.token) || kept.HeldBy.Delivery != pending.ID {
			t.Fatalf("%s keeps %#v, want it held by the delivery the claim queued the task as", heldTaskRoot, kept)
		}
	}

	rig.linger()
	rig.handOver()
	if kept := keptDecisions(t, rig.pool, rig.records, heldTaskChild); len(kept) != 1 || kept[0].Ref != onTheChild {
		t.Fatalf("the handed-over child keeps %s, want the one decision the held task named of it", keptRefs(kept))
	}

	rig.readmit()
	rig.runRow(rig.enqueueStart())
	prompts := rig.conn.Prompts()
	if len(prompts) != 1 {
		t.Fatalf("the architect was prompted %d times, want the held task sent once once its root ran again: %#v", len(prompts), prompts)
	}
	if !strings.Contains(prompts[0].Message, onTheRoot) {
		t.Fatalf("the prompt %q does not name %s, the decision still owed to this root", prompts[0].Message, onTheRoot)
	}
	if strings.Contains(prompts[0].Message, onTheChild) {
		t.Fatalf("the prompt %q names %s, which the hand-over gave to %s's own architect", prompts[0].Message, onTheChild, heldTaskChild)
	}
	// What was sent is what the store holds, so a restart sends no more than this one did.
	sent := rig.storedDelivery()
	if sent == nil || sent.Task != prompts[0].Message {
		t.Fatalf("the stored task = %#v, want the text the prompt carried", sent)
	}
	if named := rig.named(*sent); len(named.Decisions) != 1 || named.Decisions[0].Ref != onTheRoot {
		t.Fatalf("the stored task names %#v, want %s alone", named.Decisions, onTheRoot)
	}
	restored := rig.restoredPending()
	if restored == nil || restored.Task != prompts[0].Message {
		t.Fatalf("the task a restart restores = %#v, want the one this send carried", restored)
	}
}

// A held task the hand-over leaves naming nothing is retired rather than sent: everything it
// carried is owed to the child's architect now, the start row that queued it is recorded on the
// claim (supervise.Claim.DeliveredRows) so no retry gives it again, and a prompt would tell this
// architect a decision of a tree it no longer holds.
func TestAHeldTaskNamingOnlyTheHandedOverChildsDecisionsIsRetired(t *testing.T) {
	t.Parallel()
	rig := newHeldTaskRig(t)
	rig.waitForSlot()
	onTheChild := rig.decide(heldTaskChild)
	rig.runRow(rig.enqueueStart())
	if pending := rig.pending(); pending == nil || !strings.Contains(pending.Task, onTheChild) {
		t.Fatalf("the architect's held task = %#v, want the start's task naming %s", pending, onTheChild)
	}

	rig.linger()
	rig.handOver()
	if kept := keptDecisions(t, rig.pool, rig.records, heldTaskChild); len(kept) != 1 || kept[0].Ref != onTheChild {
		t.Fatalf("the handed-over child keeps %s, want the one decision the held task named of it", keptRefs(kept))
	}

	rig.readmit()
	rig.runRow(rig.enqueueStart())
	if prompts := rig.conn.Prompts(); len(prompts) != 0 {
		t.Fatalf("the architect was prompted %#v, want a task that names nothing of its own tree retired rather than sent", prompts)
	}
	if pending := rig.pending(); pending != nil {
		t.Fatalf("the claim still holds %#v, want the held task retired", pending)
	}
	if stored := rig.storedDelivery(); stored != nil {
		t.Fatalf("the store still holds %#v, want the retired task gone from it", stored)
	}
}

// A held task of a root a hand-over carried in keeps its take-the-phase-up instruction when a
// decision it named leaves it. The root stands in the phase that came with it (implementing), its
// architect's held task is the start task of that shape, naming two decisions, and only one of
// them is still held by the delivery: a newer decision on the other's reference replaced it, so
// the task names it no longer and is narrowed at the send (the daemon's rootTask).
//
// The narrowing reads whether the root was carried from the hand-over row of its generation, as
// the sweep does (workflow.ArchitectCarried). The mark on the issue (record.Issue.HandedOverFrom)
// is gone by then, since the promotion that opened the root's own tree cleared it, and a
// narrowing that read the mark would take every carried root for one past admitted under its
// own power, whose rewrite is the decisions' text alone.
//
// Whether the held task carried the instruction is the entry its delivery is of, and not its
// text (workflow.NarrowRootTask). The held task here ends in words a later release could have
// written in place of the derivation's closing sentence, and the instruction is kept all the same.
// The control is the same delivery of no entry, which a release before the architect held an
// entry queued, and whose narrowing is the decisions' own text alone.
func TestTheHeldTaskOfARootAHandOverCarriedInKeepsItsPhaseWhenADecisionLeaves(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	const key = "LEGION-312"
	steps := config.DesignGateRootIssues.Steps()
	putOutboxIssue(t, pool, records, record.Issue{Key: key, Repo: "acme/widgets", DefaultBranch: "main",
		GitHubRepo: "acme/widgets", Project: heldTaskProject, Tree: key, Title: "Carried", Phase: phase.Implementing,
		Generation: 2, Status: "in_progress", Rank: "A", LastDispatchSeq: 1})
	if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		return records.PutHandedOverRoot(ctx, tx, record.HandedOverRoot{Issue: key, Generation: 2})
	}); err != nil {
		t.Fatalf("record %s as a root a hand-over created at generation 2: %v", key, err)
	}
	root := readIssue(t, pool, key)
	if root == nil || root.HandedOverFrom != "" {
		t.Fatalf("the carried root = %+v, want it recorded with the hand-over mark cleared, as its promotion leaves it", root)
	}

	token := mustClaimToken(t, key, claim.RoleArchitect)
	at := time.Date(2026, 10, 24, 9, 0, 0, 0, time.UTC)
	kept := record.DecisionMark{Issue: key, Ref: "dispatch://" + key + "/ask/ask-0001", Decision: record.DecisionAskAnswered,
		Actor: "user:alice", At: at}
	replaced := record.DecisionMark{Issue: key, Ref: "dispatch://" + key + "/ask/ask-0002", Decision: record.DecisionAskAnswered,
		Actor: "user:alice", At: at.Add(time.Minute)}
	named := record.KeptDecisions{Decisions: []record.DecisionMark{kept, replaced}}
	if _, err := pool.Exec(ctx, `insert into parked_decisions (issue, ref, decision, actor, at, held_by_claim, held_by_delivery)
		values ($1, $2, $3, $4, $5, $6, 'outbox:7'), ($1, $7, $3, $4, $8, null, null)`,
		key, kept.Ref, string(kept.Decision), kept.Actor, kept.At, string(token), replaced.Ref, at.Add(time.Hour)); err != nil {
		t.Fatalf("keep the decisions of %s, the first held by the architect's task: %v", key, err)
	}
	decided, _ := workflow.KeptDecisionsTask(workflow.KeptGates{}, steps, key, named)
	derived := workflow.ArchitectStartTask(workflow.ArchitectStart{Root: *root, Carried: true, Gate: record.TreeGate{Steps: steps},
		Decided: decided})
	if !strings.Contains(derived, workflow.ArchitectCarriedPhaseLabel) {
		t.Fatalf("the derived task = %q, want the carried shape: the case's premise", derived)
	}
	const reworded = " A later release's own closing words."
	held := derived + reworded
	encoded, err := json.Marshal(named)
	if err != nil {
		t.Fatalf("encode what the held task names: %v", err)
	}

	w := &workflowRuntime{pool: pool, records: records, gatedSteps: steps}
	narrow := func(entry int64) string {
		t.Helper()
		task, _, _, err := w.rootTask(ctx, supervise.Claim{Token: token, Project: "legion", Tree: key, Issue: key, Role: claim.RoleArchitect},
			supervise.Delivery{ID: "outbox:7", Task: held, Kept: encoded, Entry: entry})
		if err != nil {
			t.Fatalf("narrow the held task of %s at entry %d: %v", key, entry, err)
		}
		return task
	}
	stays, _ := workflow.KeptDecisionsTask(workflow.KeptGates{}, steps, key, record.KeptDecisions{Decisions: []record.DecisionMark{kept}})
	task := narrow(1)
	want := workflow.ArchitectStartTask(workflow.ArchitectStart{Root: *root, Carried: true, Gate: record.TreeGate{Steps: steps},
		Decided: stays})
	if task != want {
		t.Fatalf("the narrowed task of the carried root = %q, want %q: the take-the-phase-up instruction, naming the one decision the task still holds", task, want)
	}
	if strings.Contains(task, replaced.Ref) || strings.Contains(task, reworded) {
		t.Fatalf("the narrowed task %q still names %s, which a newer decision replaced, or keeps the held text's own words", task, replaced.Ref)
	}
	if task := narrow(0); task != stays {
		t.Fatalf("the narrowed task of a held task of no entry = %q, want the decisions' own text %q", task, stays)
	}
}

// A held task a release before this one queued can carry the approval it kept of that release's
// `decisions` step, a step this release no longer has (record.DesignStep.Valid). When a decision the
// task named leaves it, the narrowing (the daemon's rootTask) writes the task again, and that
// rewrite names no approval: the step names a document no step of this release records, so
// record.DesignStep.Document would call it the primary document with the decisions document's
// version numbers. The record's own read of such a pair leaves it out the same way
// (record.Store.UnclaimedKept), and the rewritten delivery holds no approval either.
func TestTheHeldTaskOfAnEarlierReleaseNamesNoApprovalOfTheDecisionsStepWhenItIsNarrowed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	const key = "LEGION-313"
	steps := config.DesignGateRootIssues.Steps()
	putOutboxIssue(t, pool, records, record.Issue{Key: key, Repo: "acme/widgets", DefaultBranch: "main",
		GitHubRepo: "acme/widgets", Project: heldTaskProject, Tree: key, Title: "Kept of an earlier release",
		Phase: phase.Planning, Generation: 1, Status: "in_progress", Rank: "A", LastDispatchSeq: 1})

	token := mustClaimToken(t, key, claim.RoleArchitect)
	at := time.Date(2026, 10, 24, 9, 0, 0, 0, time.UTC)
	kept := record.DecisionMark{Issue: key, Ref: "dispatch://" + key + "/ask/ask-0001", Decision: record.DecisionAskAnswered,
		Actor: "user:alice", At: at}
	replaced := record.DecisionMark{Issue: key, Ref: "dispatch://" + key + "/ask/ask-0002", Decision: record.DecisionAskAnswered,
		Actor: "user:alice", At: at.Add(time.Minute)}
	const earlierStep = record.DesignStep("decisions")
	if earlierStep.Valid() {
		t.Fatalf("the step %q is one this release records: the case's premise", earlierStep)
	}
	named := record.KeptDecisions{Decisions: []record.DecisionMark{kept, replaced},
		KeptApproval: record.KeptApproval{Step: earlierStep, Approved: 3, Latest: 5}}
	if _, err := pool.Exec(ctx, `insert into parked_decisions (issue, ref, decision, actor, at, held_by_claim, held_by_delivery)
		values ($1, $2, $3, $4, $5, $6, 'outbox:9'), ($1, $7, $3, $4, $8, null, null)`,
		key, kept.Ref, string(kept.Decision), kept.Actor, kept.At, string(token), replaced.Ref, at.Add(time.Hour)); err != nil {
		t.Fatalf("keep the decisions of %s, the first held by the architect's task: %v", key, err)
	}
	encoded, err := json.Marshal(named)
	if err != nil {
		t.Fatalf("encode what the held task names: %v", err)
	}

	w := &workflowRuntime{pool: pool, records: records, gatedSteps: steps}
	task, rewritten, _, err := w.rootTask(ctx, supervise.Claim{Token: token, Project: "legion", Tree: key, Issue: key, Role: claim.RoleArchitect},
		supervise.Delivery{ID: "outbox:9", Task: "The task an earlier release wrote.", Kept: encoded})
	if err != nil {
		t.Fatalf("narrow the held task of %s: %v", key, err)
	}
	want, _ := workflow.KeptDecisionsTask(workflow.KeptGates{}, steps, key, record.KeptDecisions{Decisions: []record.DecisionMark{kept}})
	if task != want {
		t.Fatalf("the narrowed task = %q, want %q: the one decision the task still holds, and no approval of the step %q",
			task, want, earlierStep)
	}
	var holds record.KeptDecisions
	if err := json.Unmarshal(rewritten, &holds); err != nil {
		t.Fatalf("decode what the narrowed delivery holds: %v (%s)", err, rewritten)
	}
	if holds.KeptApproval != (record.KeptApproval{}) || len(holds.Decisions) != 1 || holds.Decisions[0].Ref != kept.Ref {
		t.Fatalf("the narrowed delivery holds %+v, want the one decision %s and no approval", holds, kept.Ref)
	}
}

// heldTaskRig is one root whose architect is up, with a child of its tree, over the real parts the
// daemon wires: the record store on a database of its own, the workflow engine, admission, the
// outbox runner, and a claim supervisor whose Deps.RootHears and Deps.RootTask are the production
// answers (workflowRuntime) and whose claim store is the daemon's own, so the task pending on the
// claim stands in `pending_task_deliveries` where a hand-over reads it.
type heldTaskRig struct {
	t         *testing.T
	ctx       context.Context
	pool      *store.Pool
	records   record.Store
	engine    *workflow.Engine
	admission *admit.Admission
	trees     *store.Store
	sup       *supervisor
	runner    *outbox
	conn      *fake.Conn
	token     claim.Token
	root      record.Issue
	child     record.Issue
	at        time.Time
	decided   int
}

// heldTaskOption sets a part of a heldTaskRig up before newHeldTaskRig launches its architect,
// which is the last moment it can: each claim's machine copies the supervisor's deps when it is
// made (supervise.NewMachine), so a dep changed after the launch reaches no machine of the rig.
type heldTaskOption func(*heldTaskRig)

func newHeldTaskRig(t *testing.T, options ...heldTaskOption) *heldTaskRig {
	t.Helper()
	ctx := context.Background()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	engine := workflow.New(records, workflow.Config{Project: heldTaskProject, Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps()}, quietLogger())
	trees := outboxTreeStore(t, pool, heldTaskRoot)
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
	sup.deps.Store = keptClaimStore{Store: trees}
	answers := &workflowRuntime{pool: pool, records: records, engine: engine}
	sup.deps.RootHears = answers.rootHears
	sup.deps.RootTask = answers.rootTask
	conn := fake.NewConn()
	token := mustClaimToken(t, heldTaskRoot, claim.RoleArchitect)
	sup.deps.Conns.(*fake.Conns).Register(token, conn)
	parent := heldTaskRoot
	rig := &heldTaskRig{
		t: t, ctx: ctx, pool: pool, records: records, engine: engine,
		admission: admit.New(records, engine, 2, heldTaskProject, quietLogger()),
		trees:     trees, sup: sup, conn: conn, token: token,
		at: time.Date(2026, 10, 24, 9, 0, 0, 0, time.UTC),
		root: record.Issue{Key: heldTaskRoot, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
			Project: heldTaskProject, Tree: heldTaskRoot, Title: "Root", Phase: phase.Admitted, Generation: 1,
			Status: "in_progress", Rank: "A", LastDispatchSeq: 1},
		// The child stands in the root's tree in a phase of its own, which is what makes it work
		// the linger's end hands to Legion with its run (record.Issue.CarriesRun).
		child: record.Issue{Key: heldTaskChild, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
			Project: heldTaskProject, Tree: heldTaskRoot, Parent: &parent, Title: "Child", Phase: phase.Planning,
			Generation: 1, Status: "in_progress", Rank: "B", LastDispatchSeq: 1},
	}
	rig.runner = &outbox{
		log: quietLogger(), pool: pool, dispatchProject: heldTaskProject, records: records, supervisor: sup,
		notices: &outboxPublisher{}, handlers: []intake.Handler{engine, rig.admission}, engine: engine, trees: trees,
		tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(), now: time.Now,
		provision: func(context.Context, workspace.Request) (workspace.Workspace, error) {
			return workspace.Workspace{Dir: t.TempDir(), Bookmark: "legion/" + heldTaskRoot}, nil
		},
	}
	rig.put(rig.root)
	rig.put(rig.child)
	for _, option := range options {
		option(rig)
	}
	rig.launchArchitect()
	return rig
}

func (r *heldTaskRig) put(issue record.Issue) {
	r.t.Helper()
	putOutboxIssue(r.t, r.pool, r.records, issue)
}

// launchArchitect creates the root architect's claim, launches it and brings its agent up: the one
// session that goes on running across the root's park and its next run.
func (r *heldTaskRig) launchArchitect() {
	r.t.Helper()
	machine, _, err := r.sup.Create(r.ctx, supervise.Claim{Token: r.token, Project: "legion", Tree: heldTaskRoot,
		Issue: heldTaskRoot, Role: claim.RoleArchitect, State: supervise.StateQueued}, "")
	if err != nil {
		r.t.Fatalf("create the architect claim: %v", err)
	}
	if err := machine.Handle(r.ctx, supervise.RequestSpawn{Claim: r.token}); err != nil {
		r.t.Fatalf("spawn the architect: %v", err)
	}
	r.bootArchitect(machine, "the architect")
	if got := machine.Claim().State; !supervise.SaidReady(got) {
		r.t.Fatalf("the architect after its ready = %s, want a claim that can be prompted", got)
	}
}

// bootArchitect brings the agent of the architect's current launch up: the shim's hello, the
// agent's registration and its ready, as the architect's pod does. who names the architect in a
// failure.
func (r *heldTaskRig) bootArchitect(machine *supervise.Machine, who string) {
	r.t.Helper()
	launch := machine.Claim().Generation
	for _, ev := range []supervise.Event{
		supervise.StreamHello{Claim: r.token, Generation: launch},
		supervise.RequestRegister{Claim: r.token, Generation: launch, Session: "ses-architect", SessionFile: "/tmp/architect.jsonl"},
		supervise.RequestReady{Claim: r.token, Generation: launch, Session: "ses-architect"},
	} {
		if err := machine.Handle(r.ctx, ev); err != nil {
			r.t.Fatalf("handle %T for %s: %v", ev, who, err)
		}
	}
	machine.Wait()
}

// decide is a person deciding on an ask of issue while nobody in the root's tree hears it, kept
// under the root by the one rule both paths that find such a decision follow
// (record.RelayParkedDecision). It returns the reference a start task of the root must name.
func (r *heldTaskRig) decide(issue string) string {
	r.t.Helper()
	r.decided++
	ref := fmt.Sprintf("dispatch://%s/ask/ask-%04d", issue, r.decided)
	r.at = r.at.Add(time.Minute)
	outcome := record.RelayNone
	if err := store.Transact(r.ctx, r.pool, func(ctx context.Context, tx pgx.Tx) error {
		stored, err := r.records.Issue(r.ctx, tx, heldTaskRoot)
		if err != nil || stored == nil {
			return err
		}
		outcome, err = record.RelayParkedDecision(r.ctx, tx, r.records, issue, *stored, true,
			record.ParkedDecision{Ref: ref, Decision: record.DecisionAskAnswered,
				Actor: "user:alice", At: r.at}, record.Notice{}, nil)
		return err
	}); err != nil {
		r.t.Fatalf("keep the decision %s: %v", ref, err)
	}
	if outcome != record.RelayKept && outcome != record.RelaySent {
		r.t.Fatalf("the decision %s on %s was not kept: outcome %v", ref, issue, outcome)
	}
	return ref
}

// waitForSlot is the root handed to Legion and waiting in `todo` for an admission slot, with no
// slot of its own: a root with no architect to hear a person's decision (record.WaitsForSlot,
// workflow.ArchitectHears), which is the reading Deps.RootHears holds a start task to. Its tree is
// not lingering, so the start row of that task runs against the claim rather than finishing
// without acting.
func (r *heldTaskRig) waitForSlot() {
	r.t.Helper()
	r.root.Status, r.root.HandedOver, r.root.LingerUntil = "todo", true, nil
	r.put(r.root)
}

// linger is the root closed with its tree lingering, which is where the end of a linger hands a
// child still in the workflow to Legion (workflow's unfinishedHandOvers).
func (r *heldTaskRig) linger() {
	r.t.Helper()
	until := time.Now().Add(time.Hour)
	r.root.Phase, r.root.Status, r.root.LingerUntil = phase.Done, "done", &until
	r.put(r.root)
}

// readmit is the root's next generation, as admission records one: running again, so its architect
// has a tree to hear for, and its tree's run raised with it (readmitOutboxRoot).
func (r *heldTaskRig) readmit() {
	r.t.Helper()
	r.root.Generation++
	r.root.TreeGeneration = r.root.Generation
	r.root.Phase, r.root.Status, r.root.LingerUntil = phase.Admitted, "in_progress", nil
	readmitOutboxRoot(r.t, r.pool, r.records, r.root)
}

// enqueueStart queues the architect start of the root's generation, naming what the root keeps and
// claiming those rows for that row in one transaction, exactly as admission writes it, and returns
// the row's id.
func (r *heldTaskRig) enqueueStart() int64 {
	r.t.Helper()
	if err := store.Transact(r.ctx, r.pool, func(ctx context.Context, tx pgx.Tx) error {
		task, named, err := r.engine.ParkedDecisionTask(r.ctx, tx, r.root)
		if err != nil {
			return err
		}
		return r.engine.EnqueueNaming(r.ctx, tx, r.root.Key, r.root.Key, record.SuperviseRequest{Op: "start",
			Tree: r.root.Tree, Role: claim.RoleArchitect, Generation: r.root.Generation, Task: task, Kept: named},
			named, time.Now())
	}); err != nil {
		r.t.Fatalf("enqueue the architect start of generation %d: %v", r.root.Generation, err)
	}
	var id int64
	if err := r.pool.QueryRow(r.ctx, "select max(id) from outbox").Scan(&id); err != nil {
		r.t.Fatalf("read the start row just enqueued: %v", err)
	}
	return id
}

// runRow runs one outbox row as its lane runs it: leased, executed, and finished when it acted.
func (r *heldTaskRig) runRow(id int64) {
	r.t.Helper()
	var row record.OutboxRow
	if err := r.pool.QueryRow(r.ctx, "select id, kind, issue, payload from outbox where id = $1",
		id).Scan(&row.ID, &row.Kind, &row.Issue, &row.Payload); err != nil {
		r.t.Fatalf("read outbox row %d: %v", id, err)
	}
	row.LeaseToken = leaseOutboxRow(r.t, r.pool, row.ID)
	if err := r.runner.execute(r.ctx, row); err != nil {
		r.t.Fatalf("run outbox row %d: %v", row.ID, err)
	}
	if err := store.Transact(r.ctx, r.pool, func(ctx context.Context, tx pgx.Tx) error {
		return r.records.FinishOutbox(r.ctx, tx, row.ID, row.LeaseToken)
	}); err != nil {
		r.t.Fatalf("finish outbox row %d: %v", row.ID, err)
	}
	if machine, found := r.sup.Machine(r.token); found {
		machine.Wait()
	}
}

// handOver is the linger's end for the child: the durable fence the workflow writes and the
// labelled todo Dispatch then shows for it, which admission re-admits as an orphan carrying its
// run and promotes into a tree of its own.
func (r *heldTaskRig) handOver() {
	r.t.Helper()
	if err := store.Transact(r.ctx, r.pool, func(ctx context.Context, tx pgx.Tx) error {
		return r.records.PutHandover(r.ctx, tx, record.Handover{Issue: heldTaskChild, Tree: r.root.Tree,
			Generation: r.root.Generation})
	}); err != nil {
		r.t.Fatalf("record the hand-over of %s: %v", heldTaskChild, err)
	}
	seq := r.child.LastDispatchSeq + 1
	applyFact(r.t, r.pool, "dispatch", fmt.Sprintf("hand-over:%s:%d", heldTaskChild, seq),
		intake.DispatchIssue{Key: heldTaskChild, ResolvedRepo: "acme/widgets", Seq: seq, Type: "issue.updated",
			Status: "todo", Title: r.child.Title, Parent: heldTaskRoot, Rank: r.child.Rank, HandedOver: true},
		r.engine, r.admission)
	carried := readIssue(r.t, r.pool, heldTaskChild)
	if carried == nil || carried.Tree != heldTaskChild {
		r.t.Fatalf("the handed-over child = %+v, want a tree of its own", carried)
	}
	r.child = *carried
}

// pending is the task the architect's machine holds now, nil for none.
func (r *heldTaskRig) pending() *supervise.Delivery {
	r.t.Helper()
	machine, found := r.sup.Machine(r.token)
	if !found {
		r.t.Fatalf("%s has no architect claim", heldTaskRoot)
	}
	return machine.Claim().Pending
}

// storedDelivery is the task the claim store holds for the architect, nil for none: what a restart
// would find.
func (r *heldTaskRig) storedDelivery() *supervise.Delivery {
	r.t.Helper()
	stored, err := r.trees.Claims(r.ctx)
	if err != nil {
		r.t.Fatalf("read the stored claims: %v", err)
	}
	for _, c := range stored {
		if c.Token == r.token {
			return c.Pending
		}
	}
	r.t.Fatalf("%s has no stored architect claim", heldTaskRoot)
	return nil
}

// restoredPending is the task a daemon that died and booted holds, rebuilt from the stored claims
// alone, which is the restart path this rewrite has to say the same thing after.
func (r *heldTaskRig) restoredPending() *supervise.Delivery {
	r.t.Helper()
	stored, err := r.trees.Claims(r.ctx)
	if err != nil {
		r.t.Fatalf("read the stored claims: %v", err)
	}
	sup, _ := newOutboxSupervisor(r.t, "legion", r.t.TempDir())
	sup.deps = r.sup.deps
	if _, err := sup.restore(r.ctx, stored); err != nil {
		r.t.Fatalf("restore the stored claims: %v", err)
	}
	machine, found := sup.Machine(r.token)
	if !found {
		r.t.Fatalf("the restored daemon has no architect claim of %s", heldTaskRoot)
	}
	return machine.Claim().Pending
}

// named is what a delivery says it names of what its root keeps (supervise.Delivery.Kept).
func (r *heldTaskRig) named(d supervise.Delivery) record.KeptDecisions {
	r.t.Helper()
	var kept record.KeptDecisions
	if len(d.Kept) == 0 {
		return kept
	}
	if err := json.Unmarshal(d.Kept, &kept); err != nil {
		r.t.Fatalf("decode what the task names: %v", err)
	}
	return kept
}
