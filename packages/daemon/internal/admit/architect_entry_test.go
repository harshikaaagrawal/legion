package admit

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// phaseRow is role's phases row of issue, and the zero row where the record holds none.
func phaseRow(t *testing.T, pool *pgxpool.Pool, issue string, role claim.Role) record.PhaseRow {
	t.Helper()
	var rows []record.PhaseRow
	inTx(t, pool, func(tx pgx.Tx) {
		var err error
		if rows, err = record.NewStore().Phases(context.Background(), tx, issue); err != nil {
			t.Fatalf("read the phase rows of %s: %v", issue, err)
		}
	})
	return record.PhaseRowOf(rows, role)
}

// architectRow is root's architect phases row (phaseRow).
func architectRow(t *testing.T, pool *pgxpool.Pool, root string) record.PhaseRow {
	t.Helper()
	return phaseRow(t, pool, root, claim.RoleArchitect)
}

// putArchitectRow records root's architect phases row as the transition that raised entry left
// it: on that entry, carrying its work (seededArchitectTask) and the moment raisedAt it was raised.
func putArchitectRow(t *testing.T, pool *pgxpool.Pool, root string, entry int64, raisedAt time.Time) {
	t.Helper()
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutPhase(context.Background(), tx, record.PhaseRow{Issue: root, Role: claim.RoleArchitect,
			Claim: architectToken(t, root), Entry: entry, EntryTask: seededArchitectTask(root), EntryRaisedAt: raisedAt}); err != nil {
			t.Fatalf("record the architect's phases row of %s at entry %d: %v", root, entry, err)
		}
	})
}

// seededArchitectTask is the work a seeded architect entry carries: a task the derivation wrote,
// as admission's promotion writes one, on a row that keeps no wait a resume answered, so the
// sweep's send derives it again (workflow.Engine.SendArchitectStart). It is the derivation for a
// generation no fixture's root stands at, so a send that derives again is told apart from one
// that sends the row's text.
func seededArchitectTask(root string) string {
	return workflow.ArchitectStartTask(workflow.ArchitectStart{
		Root: record.Issue{Key: root, Tree: root, Phase: phase.Admitted, Generation: 99}})
}

// architectStartsOf is every architect start the outbox holds for root, oldest first.
func architectStartsOf(t *testing.T, pool *pgxpool.Pool, root string) []record.SuperviseRequest {
	t.Helper()
	var starts []record.SuperviseRequest
	for _, effect := range effects(t, pool) {
		if start, ok := effect.payload.(record.SuperviseRequest); ok && effect.issue == root &&
			start.Op == "start" && start.Role == claim.RoleArchitect {
			starts = append(starts, start)
		}
	}
	return starts
}

// assertArchitectEntry holds the two writes of a root architect's start to each other: the
// architect's phases row names entry, carries the work of that entry and the moment admission
// raised it, and the one architect start of that root carries the same number and the same task.
// It returns that start, for a case that reads what the task says.
func assertArchitectEntry(t *testing.T, pool *pgxpool.Pool, root string, entry int64) record.SuperviseRequest {
	t.Helper()
	starts := architectStartsOf(t, pool, root)
	if len(starts) != 1 {
		t.Fatalf("%s holds %d architect starts, want the one its promotion wrote: %#v", root, len(starts), starts)
	}
	start := starts[0]
	row := raisedArchitectRow(t, pool, root, entry)
	if start.Entry != entry || start.Task != row.EntryTask {
		t.Fatalf("%s's architect start = entry %d carrying %q, want entry %d carrying the %q its row names: the two are written in one transaction",
			root, start.Entry, start.Task, entry, row.EntryTask)
	}
	return start
}

// raisedArchitectRow is root's architect phases row, failing the test unless it names entry and
// carries the work of that entry and the moment admission raised it.
func raisedArchitectRow(t *testing.T, pool *pgxpool.Pool, root string, entry int64) record.PhaseRow {
	t.Helper()
	row := architectRow(t, pool, root)
	if row.Entry != entry || row.EntryTask == "" || !row.EntryRaisedAt.Equal(fixedNow) {
		t.Fatalf("%s's architect row = entry %d, task %q, raised at %s; want entry %d carrying that entry's work, raised at %s",
			root, row.Entry, row.EntryTask, row.EntryRaisedAt, entry, fixedNow)
	}
	return row
}

// assertResumeStart holds the start a resume wrote (workflow.Engine.ResumeAwaitedRoot) to the
// entry it raised: the one architect start of root carries entry, waiting, the wait it answers
// (record.SuperviseRequest.Awaiting), and no text of its own, and rendered as its send renders it
// (startText, under the single step spec that newAdmission's engine gates) it is task, the text
// the resume kept on the architect's row. The send renders it from the record as it stands then,
// and so does the sweep's send when that start is lost (workflow.Engine.SendArchitectStart), which
// builds the same start from the wait the row keeps, since the root's own wait is gone once it
// resumes.
func assertResumeStart(t *testing.T, pool *pgxpool.Pool, root string, entry int64, waiting record.Awaiting, task string) {
	t.Helper()
	starts := architectStartsOf(t, pool, root)
	if len(starts) != 1 {
		t.Fatalf("%s holds %d architect starts, want the one its resume wrote: %#v", root, len(starts), starts)
	}
	start := starts[0]
	if start.Entry != entry || start.Task != "" || !sameWait(start.Awaiting, waiting) {
		t.Fatalf("%s's resume start = entry %d carrying %q answering %+v, want entry %d carrying no text and answering %+v: "+
			"its task is rendered at its send from the wait it answers", root, start.Entry, start.Task, start.Awaiting, entry, waiting)
	}
	if sent := startText(t, pool, root, config.DesignGateRootIssues, start); sent != task {
		t.Fatalf("%s's resume start rendered as its send renders it = %q, want the %q its row keeps: the two are written in one transaction "+
			"from one record", root, sent, task)
	}
}

// sameWait says whether got is the wait want, each moment of it read as an instant: a start
// carries its wait as JSON, which keeps the instant of a moment read back from the record but
// not always the location it was read in.
func sameWait(got *record.Awaiting, want record.Awaiting) bool {
	if got == nil || (got.AnsweredAt == nil) != (want.AnsweredAt == nil) || !got.Since.At.Equal(want.Since.At) ||
		got.AnsweredAt != nil && !got.AnsweredAt.Equal(*want.AnsweredAt) {
		return false
	}
	g, w := *got, want
	g.AnsweredAt, g.Since.At, w.AnsweredAt, w.Since.At = nil, time.Time{}, nil, time.Time{}
	return reflect.DeepEqual(g, w)
}

// A first admission hands a tree's architect its first work, so it raises that architect's phase
// entry, writes the task as the work of that entry on the architect's phases row and carries the
// number on the start it queues (workflow.Engine.StartArchitect, record.SuperviseRequest.Entry).
// A root's architect holds that row exactly as every phase worker does, so the work survives the
// outbox row that carried it: the record alone says what this architect was handed.
func TestAFirstAdmissionRaisesItsArchitectEntryAndCarriesItOnTheStart(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, nil)

	apply(t, pool, admission, "first", intake.DispatchIssue{Key: "LEGION-NEW", ResolvedRepo: "acme/widgets", Seq: 1,
		Type: "issue.created", Status: "todo", Title: "new", Rank: "A", HandedOver: true}, admission.engine)

	start := assertArchitectEntry(t, pool, "LEGION-NEW", 1)
	if want := architectStart(t, pool, admission, "LEGION-NEW", ""); start.Task != want {
		t.Fatalf("the first admission's architect task = %q, want the derivation's %q", start.Task, want)
	}
}

// A queued root a person hands back is admitted again, and that promotion hands its architect
// work again: it raises the entry from where the generation before left it, rather than writing
// a number of its own, and the row carries this generation's own task. The re-admission cleared
// the work the earlier entry named with the rest of that generation
// (workflow.Engine.ClearTreeGeneration), so the record would otherwise name an entry whose work
// nothing could send.
func TestAReadmittedQueuedRootRaisesItsArchitectEntryAgain(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, nil)
	parkedRoot(t, pool)
	// The row the generation before left: the architect was handed its first entry then. The
	// claim token is written rather than minted, because LEGION-ROOT is no issue key.
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutPhase(context.Background(), tx, record.PhaseRow{Issue: "LEGION-ROOT",
			Role: claim.RoleArchitect, Claim: "claim-root-architect", Entry: 1,
			EntryTask: "LEGION-ROOT is yours.", EntryRaisedAt: handedBackAt}); err != nil {
			t.Fatalf("record the architect row of the generation before: %v", err)
		}
	})

	readmitRoot(t, pool, admission)

	start := assertArchitectEntry(t, pool, "LEGION-ROOT", 2)
	if start.Task == "LEGION-ROOT is yours." {
		t.Fatalf("the re-admission's architect task = %q, want this generation's own work", start.Task)
	}
}

// A hand-over carries a root into a tree of its own at the phase it ran in elsewhere, and its
// promotion hands that architect the work of taking that phase up: the entry is raised and the
// start carries it, for a root standing past admitted exactly as for one standing at it.
//
// The hand-over runs as it does in production: the end of the old root's linger fences the child,
// the daemon's labelled todo re-admits it carrying its run, and the same pass promotes it. So
// what says the root was carried is what the record holds at that promotion, and the one reader
// of it, the hand-over row of the root's generation (workflow.ArchitectStartOf), reads the row
// that re-admission wrote in that pass, while the promotion's own write clears the mark on the
// issue. The derived task keeps no wait a resume answered, so a send of that entry again derives
// it once more.
func TestAHandOverRaisesTheCarriedRootsArchitectEntryAtThePhaseItCarries(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := quiet(t, 4)
	const oldRoot, root = "LEGION-700", "LEGION-301"
	until := fixedNow.Add(time.Hour)
	parent := oldRoot
	putIssue(t, pool, record.Issue{Key: oldRoot, Tree: oldRoot, Repo: "acme/widgets", DefaultBranch: "main",
		GitHubRepo: "acme/widgets", Project: testProject, Title: "the root whose linger ends", Phase: phase.Done,
		Generation: 1, Status: "done", LingerUntil: &until})
	putIssue(t, pool, record.Issue{Key: root, Tree: oldRoot, Parent: &parent, Repo: "acme/widgets", DefaultBranch: "main",
		GitHubRepo: "acme/widgets", Project: testProject, Title: "a carried root to promote", Phase: phase.Accepting,
		Generation: 1, Status: "needs_review", Rank: "A", LastDispatchSeq: 1})
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutHandover(context.Background(), tx, record.Handover{Issue: root, Tree: oldRoot, Generation: 1}); err != nil {
			t.Fatalf("fence the hand-over of %s: %v", root, err)
		}
	})

	apply(t, pool, admission, "handover", intake.DispatchIssue{Key: root, ResolvedRepo: "acme/widgets", Seq: 2, Type: "issue.updated",
		Status: "todo", Title: root, Parent: oldRoot, Rank: "A", HandedOver: true, DaemonActor: true}, admission.engine)

	stands := issue(t, pool, root)
	if stands.Tree != root || stands.Generation != 2 || stands.Phase != phase.Accepting || stands.Status != "in_progress" || stands.HandedOverFrom != "" {
		t.Fatalf("the carried root after the hand-over = %#v, want a tree of its own at generation 2, promoted in accepting with its mark cleared", stands)
	}
	inTx(t, pool, func(tx pgx.Tx) {
		handed, err := record.NewStore().HandedOverRoot(context.Background(), tx, root)
		if err != nil || handed == nil || handed.Generation != 2 {
			t.Fatalf("the hand-over row of %s = %#v, %v; want the one the re-admission wrote at generation 2: the case's premise", root, handed, err)
		}
	})
	start := assertArchitectEntry(t, pool, root, 1)
	if !strings.Contains(start.Task, workflow.ArchitectCarriedPhaseLabel) {
		t.Fatalf("the carried root's architect task = %q, want the take-the-phase-up instruction the derivation writes for it", start.Task)
	}
	if row := architectRow(t, pool, root); row.EntryAwaiting != nil {
		t.Fatalf("the carried root's architect row keeps the wait %+v beside %q, want none: its task is derived again", row.EntryAwaiting, row.EntryTask)
	}
}

// The promotion of a root a person answered resumes its architect through ResumeAwaitedRoot, so
// that resume raises the architect's entry and writes the resume task as the work of it, and the
// start the promotion writes carries that number. The answer is then a fact of the record: a
// start row that reaches no claim loses nothing a person said. The start carries the wait it
// answers and no text, since its task is rendered at its send; the row keeps that wait beside the
// text the resume rendered, and the sweep builds the same start from it when that start is lost.
func TestAnAnsweredRootsResumeAwaitedRootRaisesItsArchitectEntry(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, nil)
	seedSlotted(t, pool, "LEGION-RUN", "A")
	root := record.Issue{
		Key: "LEGION-100", Tree: "LEGION-100", Project: testProject, Title: "root", Phase: phase.AwaitingPerson,
		Generation: 1, Status: "in_progress", Rank: "B", HandedOver: true, Repo: "acme/widgets", DefaultBranch: "main",
		GitHubRepo: "acme/widgets", Awaiting: &record.Awaiting{GateVersion: 3, Artifact: "artifact-root"},
	}
	putIssue(t, pool, root)
	seedLifecycle(t, pool, root.Key)
	takeSlot(t, pool, root.Key)
	inTx(t, pool, func(tx pgx.Tx) {
		records := record.NewStore()
		if err := records.PutGate(context.Background(), tx, record.DesignGate{Issue: root.Key, ArtifactID: "artifact-root", LatestVersion: 3}); err != nil {
			t.Fatalf("seed the closed gate: %v", err)
		}
		// The row the start that began this wait left: the architect stands on entry 2.
		if err := records.PutPhase(context.Background(), tx, record.PhaseRow{Issue: root.Key, Role: claim.RoleArchitect,
			Claim: architectToken(t, root.Key), Entry: 2, EntryTask: "Register your spec.", EntryRaisedAt: handedBackAt}); err != nil {
			t.Fatalf("record the architect row of the wait: %v", err)
		}
	})

	applyFact(t, pool, admission, "approved-gate",
		intake.DispatchArtifact{Key: root.Key, ArtifactID: "artifact-root", Kind: intake.DispatchArtifactApproved, Version: 3})

	if resumed := issue(t, pool, root.Key); resumed.Awaiting != nil {
		t.Fatalf("the answered root = %#v, want its wait ended by the promotion that resumed it", resumed)
	}
	row := raisedArchitectRow(t, pool, root.Key, 3)
	answeredAt := fixedNow
	answered := record.Awaiting{GateVersion: 3, Artifact: "artifact-root", AnsweredAt: &answeredAt,
		AnsweredBy: record.AnsweredByApproval, AnsweredDetail: "version 3",
		AnsweredDocument: &record.AnsweredDocument{Version: 3, Artifact: "artifact-root", Step: record.DesignStepSpec}}
	if !sameWait(row.EntryAwaiting, answered) {
		t.Fatalf("%s's architect row after the resume keeps the wait %+v, want %+v: its task names the answer, which the root's record no "+
			"longer holds, so a lost start is built again from it", root.Key, row.EntryAwaiting, answered)
	}
	assertResumeStart(t, pool, root.Key, 3, answered, row.EntryTask)
}

// A root the derivation serves no task is handed nothing by its promotion, so it raises no entry
// (workflow.ArchitectStartTask's second rule: a root past admitted under its own power, whose
// work its own phase's role or the daemon's own resume tells, with nothing decided while its tree
// could not hear it). Raising one would leave the architect's row above every entry its claim was
// ever given, with no work on the row to send it: the start carries no task, so the outbox
// delivers nothing for it.
func TestAQueuedRootTheDerivationServesNoTaskRaisesNoArchitectEntry(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := quiet(t, 4)
	const root = "LEGION-302"
	putIssue(t, pool, record.Issue{Key: root, Tree: root, Repo: "acme/widgets", DefaultBranch: "main",
		GitHubRepo: "acme/widgets", Project: testProject, Title: "a root that finished and came back", Phase: phase.Done,
		Generation: 1, Status: "todo", Rank: "A", HandedOver: true})
	seedMirror(t, pool, root, "todo")

	tick(t, pool, admission, "tick")

	starts := architectStartsOf(t, pool, root)
	if len(starts) != 1 || starts[0].Task != "" {
		t.Fatalf("%s holds the architect starts %#v, want the one its promotion wrote, carrying no task", root, starts)
	}
	if starts[0].Entry != 0 {
		t.Fatalf("the task-less architect start is of entry %d, want none: it hands the architect no work", starts[0].Entry)
	}
	if row := architectRow(t, pool, root); row.Entry != 0 || row.EntryTask != "" {
		t.Fatalf("%s's architect row = entry %d carrying %q, want neither: nothing was handed to it", root, row.Entry, row.EntryTask)
	}
}

// A root parked at admitted while a child of its tree stood in planning, whose architect was given
// its first task and never confirmed it, is a tree that ran at an earlier generation, though its
// architect's claim served nothing: no run and no entry. A person hands it back, and the
// re-admission's promotion gives its architect the earlier generation's shape — register the spec
// again, decompose nothing anew — rather than the fresh tree's, which says nothing in the tree
// runs, asks for every child of a decomposition and closes on nothing else starting it: the same
// promotion starts the planner of that child again (startMidPhaseMembers). What tells it is the
// member that runs (workflow.ArchitectStart.MembersRun, at a generation after the first).
func TestAReadmittedTreeWhoseMemberRunsGetsTheEarlierGenerationsShapeThoughItsArchitectServedNothing(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, nil)
	const root, child = "LEGION-841", "LEGION-842"
	until := fixedNow.Add(72 * time.Hour)
	putIssue(t, pool, record.Issue{Key: root, Tree: root, Project: testProject, Title: "root", Phase: phase.Admitted,
		Generation: 1, Status: "backlog", Rank: "A", HandedOver: true, LingerUntil: &until,
		Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets"})
	token := putWorkerClaim(t, pool, root, root, claim.RoleArchitect, 1, supervise.StateSuspended, supervise.SuspendedByDaemon)
	if _, err := pool.Exec(context.Background(), `update claims set serving_generation = 0, given_entry = 1, served_entry = 0 where token = $1`,
		string(token)); err != nil {
		t.Fatalf("record the architect claim of %s as given its first task and serving nothing: %v", root, err)
	}
	putArchitectRow(t, pool, root, 1, fixedNow.Add(-time.Hour))
	planner := midPhaseChild(t, pool, root, child, phase.Planning, "in_progress")

	apply(t, pool, admission, "readmitted", intake.DispatchIssue{Key: root, ResolvedRepo: "acme/widgets", Seq: 5,
		Type: "issue.updated", Status: "todo", Title: "root", Rank: "A", HandedOver: true}, admission.engine)

	if readmitted := issue(t, pool, root); readmitted.Generation != 2 || readmitted.Phase != phase.Admitted || readmitted.TakenBack {
		t.Fatalf("the re-admitted %s = generation %d at %s, taken back %t; want generation 2 at admitted, its run never in a phase of its own",
			root, readmitted.Generation, readmitted.Phase, readmitted.TakenBack)
	}
	start := assertArchitectEntry(t, pool, root, 2)
	if !strings.Contains(start.Task, workflow.ArchitectReadmittedLabel) {
		t.Fatalf("the re-admission's architect task of %s = %q, want the shape of a tree that ran at an earlier generation, labelled %q",
			root, start.Task, workflow.ArchitectReadmittedLabel)
	}
	for _, untrue := range []string{workflow.ArchitectFreshTreeLabel, workflow.ArchitectDecompositionLabel, "while nothing in it runs",
		"Nothing else starts this tree, and no message is coming."} {
		if strings.Contains(start.Task, untrue) {
			t.Fatalf("the re-admission's architect task of %s = %q; it holds %q, which is false of a tree whose child in planning "+
				"this promotion starts again", root, start.Task, untrue)
		}
	}
	starts := startsOf(t, pool, child)
	if len(starts) != 1 || starts[0].role != claim.RolePlanner || starts[0].task == "" {
		t.Fatalf("the starts of %s = %+v, want its planner's (claim %s), carrying its resume task: the promotion starts the child "+
			"that stood in planning again", child, starts, planner)
	}
}
