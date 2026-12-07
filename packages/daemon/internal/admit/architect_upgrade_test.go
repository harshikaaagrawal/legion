package admit

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/projection"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/reviewround"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/store/migrations"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// architectUpgradeVersion is the version of the migration these tests run
// (internal/store/migrations/20261113182000_architect_entry_upgrade.up.sql), and
// architectUpgradeGeneration the run every root of this file stands at, which the marks the fill
// writes are keyed by.
const (
	architectUpgradeVersion    = 20261113182000
	architectUpgradeGeneration = 1
)

// upgradeMarks is the two arms the fill marks told for each root it settles, the third and the
// first, in the arm order architectWakeMarks reads them.
var upgradeMarks = []record.ArchitectStallArm{record.ArchitectSlowBeforeGate, record.ArchitectTookNothing}

// applyArchitectUpgrade runs that migration's own SQL over the records the pool holds. The pool
// carries every migration already, so the fill ran once over an empty record: each case seeds the
// shape the release before this one leaves and runs the fill over it, which is what the upgrade
// does, and what the case then reads is the migration's own writing rather than a fixture's copy
// of it. The fill's upsert of a phases row names (issue, role) as its conflict target, which no
// unique index answers under the key by step (phaseStepKeyVersion): that key's way back writes the
// key (issue, role) again before the fill, and Migrate writes the key by step again after it.
func applyArchitectUpgrade(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, phaseStepKeyWayBack(t), pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("write the key phases has below migration %d: %v", phaseStepKeyVersion, err)
	}
	if _, err := pool.Exec(ctx, embeddedMigration(t, architectUpgradeVersion)); err != nil {
		t.Fatalf("run the fill of migration %d: %v", architectUpgradeVersion, err)
	}
	st, err := store.Open(ctx, pool.Config().ConnString())
	if err != nil {
		t.Fatalf("open the record store: %v", err)
	}
	defer st.Close()
	if applied, err := st.Migrate(ctx); err != nil || applied != 1 {
		t.Fatalf("migrate the key by step again after the fill: applied %d, %v; want migration %d alone", applied, err, phaseStepKeyVersion)
	}
}

// phaseStepKeyVersion is the migration that keys a phases row by its step
// (internal/store/migrations/20261203085337_phase_step_key.up.sql), whose version stands above
// the architect upgrade's (architectUpgradeVersion), so a rollback past that one runs its way back
// first.
const phaseStepKeyVersion = 20261203085337

// phaseStepKeyWayBack is the way back the header of phaseStepKeyVersion carries
// (migrations.WayBack): it keeps the row of each role with the highest entry, writes the key
// (issue, role) again and deletes the migration's version row.
func phaseStepKeyWayBack(t *testing.T) string {
	t.Helper()
	block, err := migrations.WayBack(phaseStepKeyVersion)
	if err != nil {
		t.Fatalf("read the way back of migration %d: %v", phaseStepKeyVersion, err)
	}
	return block
}

// upgradedRoot is a root as the release before this one left it: at admitted, in the workflow,
// holding one of the cap's slots admitted now, with an architect claim in state and no architect
// phases row at all, since that release raised no entry for an architect and wrote it no row.
func upgradedRoot(key string, state supervise.ClaimState) architectWakeFixture {
	f := architectWakeRoot(key)
	f.generation = architectUpgradeGeneration
	f.state = state
	f.entry, f.given, f.task = 0, 0, false
	return f
}

// sweepAt applies one entry sweep with the pass reading the clock at at, which is how these cases
// cover the gate arm's ninety minutes without waiting them out: the bound is read from the
// admission's own now (architectStalls).
func sweepAt(t *testing.T, pool *pgxpool.Pool, admission *Admission, eventID string, at time.Time) {
	t.Helper()
	admission.now = func() time.Time { return at }
	applySweep(t, pool, admission, eventID)
}

// storedClaims is every claim the record holds, as the daemon reads them for the state and for
// its report of stranded claims (store.Store.Claims, projection.Project's claims).
func storedClaims(t *testing.T, pool *pgxpool.Pool) []supervise.Claim {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, pool.Config().ConnString())
	if err != nil {
		t.Fatalf("open the record store: %v", err)
	}
	defer st.Close()
	claims, err := st.Claims(ctx)
	if err != nil {
		t.Fatalf("read the claims: %v", err)
	}
	return claims
}

// The first passes after the upgrade send no architect its first task and wake the project's
// controller for no root. Three roots stand as the release before this one left them — a tree
// whose work is under way under a phase worker, a root at admitted with no gate rows whose
// architect is working, and a root at admitted whose architect holds nothing — and the fill
// settles all three at entry 1 on the row and on the claim, which is a claim owed nothing
// (workflow.OwedEntry). Without it each of them would be read as owed an entry it was never
// given, and an architect in the middle of writing its tree's spec would be told to take the tree
// up again.
//
// The passes cover ninety minutes of simulated time, which is the gate arm's own bound
// (workflow.ArchitectGateWake): the arm reads a root standing at admitted with no design-gate step
// registered, which is what two of these three roots are, and the mark the fill wrote is what
// keeps that reading from waking anybody.
func TestTheArchitectUpgradeSendsNoTaskAndRaisesNoWakeOnTheFirstPasses(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	registerController(t, pool)
	admission := quiet(t, 3)
	const working, writing, holding = "LEGION-830", "LEGION-831", "LEGION-832"

	// The tree whose work is under way: a root a hand-over carried in, standing in the phase that
	// came with it, with its implementer at the entry the phase entry migration settled it on and
	// holding the task of that entry. A carried root is one the sweep's architect reach serves,
	// so what keeps its architect quiet is the fill and not the reach.
	underWay := upgradedRoot(working, supervise.StateIdle)
	underWay.stands, underWay.carried = phase.Implementing, true
	seedArchitectWakeRoot(t, pool, underWay)
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutPhase(context.Background(), tx, record.PhaseRow{Issue: working,
			Role: claim.RoleImplementer, Claim: "legion-" + working + "-implementer", Entry: seededEntry,
			EntryTask: seededEntryTask(working), EntryRaisedAt: fixedNow}); err != nil {
			t.Fatalf("record the implementer's phases row of %s: %v", working, err)
		}
	})
	worker := putWorkerClaim(t, pool, working, working, claim.RoleImplementer, architectUpgradeGeneration,
		supervise.StateWorking, "")
	markGivenEntry(t, pool, worker, seededEntry)
	putWorkerTask(t, pool, worker, architectUpgradeGeneration, phase.Implementing, true)

	seedArchitectWakeRoot(t, pool, upgradedRoot(writing, supervise.StateWorking))
	seedArchitectWakeRoot(t, pool, upgradedRoot(holding, supervise.StateIdle))

	applyArchitectUpgrade(t, pool)

	for _, pass := range []struct {
		id string
		at time.Time
	}{
		{id: "upgrade-1", at: fixedNow},
		{id: "upgrade-2", at: fixedNow.Add(30 * time.Minute)},
		{id: "upgrade-3", at: fixedNow.Add(insideTheGate)},
		{id: "upgrade-4", at: fixedNow.Add(pastTheGate)},
		{id: "upgrade-5", at: fixedNow.Add(pastTheGate + time.Hour)},
	} {
		sweepAt(t, pool, admission, pass.id, pass.at)
	}

	for _, root := range []string{working, writing, holding} {
		if starts := convergeStarts(t, pool, root); len(starts) != 0 {
			t.Fatalf("the starts written for %s = %+v, want none: the fill settled every role of it at the entry its row names", root, starts)
		}
		if reasons := architectWakes(t, pool, root); len(reasons) != 0 {
			t.Fatalf("the architect wakes of %s = %q, want none: the release wakes the controller for no root it does not repair", root, reasons)
		}
		marks := architectWakeMarks(t, pool, root, architectUpgradeGeneration)
		if !slices.Equal(marks, upgradeMarks) {
			t.Fatalf("the arms %s is marked told for = %v, want the first and the third the fill wrote", root, marks)
		}
		row := architectRow(t, pool, root)
		if row.Entry != 1 || row.EntryTask != "" || !row.EntryRaisedAt.IsZero() {
			t.Fatalf("the architect row of %s = entry %d, task %q, raised at %s; want entry 1 with no task and no moment",
				root, row.Entry, row.EntryTask, row.EntryRaisedAt)
		}
	}
	// The quiet is the fill's and not a fixture the pass never looked at: the sweep's architect
	// reach serves each of these roots, with no resume's entry to keep it, and the two at admitted
	// are exactly what the gate arm reads.
	for _, root := range []string{working, writing, holding} {
		inTx(t, pool, func(tx pgx.Tx) {
			reached, err := workflow.ArchitectAtWork(context.Background(), tx, record.NewStore(), issue(t, pool, root),
				record.PhaseEntry{}, record.RoleRun{})
			if err != nil || !reached {
				t.Fatalf("the architect reach over %s = %t, %v, want the root inside it", root, reached, err)
			}
		})
	}
}

// A claim the fill settled that then fails, and one that is retired, each wake the project's
// controller once. The fill marks the first and the third arm and leaves the second unmarked,
// because the second reports a claim that is failed or retired with no start of its run queued to
// relaunch it: the record states that plainly, no send of the sweep cures it, and the reason the
// fill stands on does not cover it.
func TestTheArchitectUpgradeStillWakesForAClaimThatFailsOrIsRetired(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		state supervise.ClaimState
		why   string
	}{
		{name: "a claim that failed", state: supervise.StateFailed,
			why: "a failed architect claim of a running tree with no start of its run queued is a claim no start will reach"},
		{name: "a claim that is retired", state: supervise.StateRetired,
			why: "the sweep sends a retired claim nothing, and only a start that relaunches it, such as the controller's fresh_session, starts it again"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := migratedPool(t)
			registerController(t, pool)
			admission := quiet(t, 1)
			const root = "LEGION-833"
			seedArchitectWakeRoot(t, pool, upgradedRoot(root, supervise.StateIdle))
			applyArchitectUpgrade(t, pool)
			setArchitectState(t, pool, root, tc.state)

			for _, pass := range []string{"failed-1", "failed-2", "failed-3"} {
				applySweep(t, pool, admission, pass)
			}

			assertArchitectWakes(t, pool, root, []record.ArchitectStallArm{record.ArchitectClaimUnreachable}, tc.why)
			marks := architectWakeMarks(t, pool, root, architectUpgradeGeneration)
			if len(marks) != 3 {
				t.Fatalf("the arms %s is marked told for = %v, want the fill's two and this arm: %s", root, marks, tc.why)
			}
		})
	}
}

// The state of a root the fill settled carries its two entries and neither time. That is how a
// reader tells such a root from one this release served: the fill writes the numbers and no
// delivery, so the claim holds no task of its entry and the handshake has nothing to show
// (api.Issue.EntryQueuedAt, EntryConfirmedAt).
func TestTheArchitectUpgradeLeavesTheStateCarryingTwoEntriesAndNoTimes(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	const root = "LEGION-834"
	seedArchitectWakeRoot(t, pool, upgradedRoot(root, supervise.StateIdle))
	applyArchitectUpgrade(t, pool)

	var state api.State
	claims := storedClaims(t, pool)
	inTx(t, pool, func(tx pgx.Tx) {
		var err error
		state, err = projection.Project(context.Background(), projection.Inputs{
			Tx: tx, Store: record.NewStore(), Project: testProject, Claims: claims, Now: fixedNow,
		})
		if err != nil {
			t.Fatalf("project the state: %v", err)
		}
	})
	view, served := state.Issues[root]
	if !served {
		t.Fatalf("the state carries no view of %s", root)
	}
	if view.PhaseEntry != 1 || view.GivenEntry != 1 {
		t.Fatalf("the state of %s reads phaseEntry %d, givenEntry %d; want 1 and 1: the fill settled the row and the claim together",
			root, view.PhaseEntry, view.GivenEntry)
	}
	if view.EntryQueuedAt != nil || view.EntryConfirmedAt != nil {
		t.Fatalf("the state of %s reads the entry queued %v and confirmed %v, want neither: the fill writes no delivery, and the two "+
			"numbers with no times beside them are what tell a root of the older release from one this release served",
			root, view.EntryQueuedAt, view.EntryConfirmedAt)
	}
}

// A root admitted after the upgrade is owed its first task as any root of this release is, and
// so is a root the older daemon admitted in the window the upgrade leaves: after the migration
// ran and before this daemon served. The fill settles the roots standing when it runs and
// nothing else.
//
// The root this release admits is handed its entry by the promotion itself. The root of the
// window holds an architect claim with no phases row, because the older daemon's promotion
// raised no entry and the fill never saw it: the first pass raises entry 1 with the derivation's
// own task and sends it (workflow.Engine.StartArchitect), and a second pass raises no
// second entry and writes no second row. No mark of the fill stands in the way of either root.
func TestARootAdmittedAfterTheArchitectUpgradeIsOwedItsTask(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmission(t, 3, nil)
	const settled, fresh, window = "LEGION-835", "LEGION-836", "LEGION-838"
	seedArchitectWakeRoot(t, pool, upgradedRoot(settled, supervise.StateIdle))
	applyArchitectUpgrade(t, pool)
	// The root the older daemon admitted after the fill ran: its architect claim stands at this
	// generation and its architect holds no phases row.
	seedArchitectWakeRoot(t, pool, upgradedRoot(window, supervise.StateIdle))

	apply(t, pool, admission, "admitted-after", intake.DispatchIssue{Key: fresh, ResolvedRepo: "acme/widgets", Seq: 1,
		Type: "issue.created", Status: "todo", Title: "new", Rank: "B", HandedOver: true}, admission.engine)

	start := assertArchitectEntry(t, pool, fresh, 1)
	if start.Task == "" {
		t.Fatalf("the architect start of %s carries no task, want the first act the derivation composes", fresh)
	}
	if marks := architectWakeMarks(t, pool, fresh, 1); len(marks) != 0 {
		t.Fatalf("%s is marked told for %v, want no arm: the fill marked the roots standing when it ran and no other", fresh, marks)
	}
	if starts := convergeStarts(t, pool, settled); len(starts) != 0 {
		t.Fatalf("the starts written for the settled %s = %+v, want none", settled, starts)
	}

	opened := assertArchitectEntry(t, pool, window, 1)
	if want := architectStart(t, pool, admission, window, ""); opened.Task != want {
		t.Fatalf("the task the first pass sent %s = %q, want the derivation's %q", window, opened.Task, want)
	}
	if row := architectRow(t, pool, window); row.EntryTask != opened.Task {
		t.Fatalf("the architect row of %s carries %q while its start carries %q, want the one text on both", window, row.EntryTask, opened.Task)
	}
	if marks := architectWakeMarks(t, pool, window, architectUpgradeGeneration); len(marks) != 0 {
		t.Fatalf("%s is marked told for %v, want no arm: the fill ran before that root was admitted", window, marks)
	}

	first := architectSweepStarts(t, pool, window)
	applySweep(t, pool, admission, "window-again")

	assertArchitectEntry(t, pool, window, 1)
	if again := architectSweepStarts(t, pool, window); len(again) != 1 || !slices.Equal(again, first) {
		t.Fatalf("the architect start rows of %s after a second pass = %+v, want the one row %+v the first wrote: a row written again "+
			"is a row of its own", window, again, first)
	}
}

// A root the fill settled and a person then hands back is admitted again, and that re-admission
// raises its architect's entry from the 1 the fill wrote to 2 and carries this run's own work on
// the start. The run it is admitted at is a run of its own, so its bounds start again: the marks
// the fill wrote are of the run before it, and the gate arm wakes the controller once the new run
// has stood its own ninety minutes.
func TestTheArchitectUpgradeReadmissionRaisesTheEntryAgainAndStartsItsOwnBounds(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	registerController(t, pool)
	admission := newAdmission(t, 1, nil)
	const root = "LEGION-837"
	// The root as the park left it, with the architect claim of the run that was parked: the
	// shape parkedRoot records, under a key a claim token can be minted from, since the sweep
	// reads no run of an issue whose key yields none.
	until := fixedNow.Add(72 * time.Hour)
	putIssue(t, pool, record.Issue{Key: root, Tree: root, Project: testProject, Title: "root", Phase: phase.Done,
		Generation: 1, Status: "backlog", Rank: "A", HandedOver: true, LingerUntil: &until,
		Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets"})
	putWorkerClaim(t, pool, root, root, claim.RoleArchitect, 1, supervise.StateIdle, "")
	applyArchitectUpgrade(t, pool)
	if row := architectRow(t, pool, root); row.Entry != 1 {
		t.Fatalf("the architect row of the parked %s = entry %d, want the 1 the fill wrote", root, row.Entry)
	}

	apply(t, pool, admission, "readmitted", intake.DispatchIssue{Key: root, ResolvedRepo: "acme/widgets", Seq: 5,
		Type: "issue.updated", Status: "todo", Title: "root", Rank: "A", HandedOver: true}, admission.engine)

	start := assertArchitectEntry(t, pool, root, 2)
	if start.Task == "" {
		t.Fatalf("the re-admission's architect start of %s carries no task, want this run's own work", root)
	}
	readmitted := issue(t, pool, root)
	if readmitted.Generation != 2 {
		t.Fatalf("the re-admitted %s stands at generation %d, want 2: the marks of the run before say nothing of this one",
			root, readmitted.Generation)
	}

	sweepAt(t, pool, admission, "readmitted-inside", fixedNow.Add(insideTheGate))
	if reasons := architectWakes(t, pool, root); len(reasons) != 0 {
		t.Fatalf("the architect wakes of the re-admitted %s = %q, want none inside its own bound", root, reasons)
	}
	sweepAt(t, pool, admission, "readmitted-past", fixedNow.Add(pastTheGate))

	assertArchitectWakes(t, pool, root, []record.ArchitectStallArm{record.ArchitectSlowBeforeGate},
		"the run after the re-admission has stood its own ninety minutes at admitted with no design gate registered")
	if marks := architectWakeMarks(t, pool, root, 2); !slices.Equal(marks, []record.ArchitectStallArm{record.ArchitectSlowBeforeGate}) {
		t.Fatalf("the arms the re-admitted %s is marked told for = %v, want the gate arm once for its own run", root, marks)
	}
	if marks := architectWakeMarks(t, pool, root, 1); len(marks) != 2 {
		t.Fatalf("the arms the run before is marked told for = %v, want the fill's two, left where they are", marks)
	}
	if starts := architectStartsOf(t, pool, root); len(starts) != 1 {
		t.Fatalf("%s holds %d architect starts after its passes, want the one its re-admission wrote: a start already on its way is "+
			"not written again (workflow.ArchitectStartPending)", root, len(starts))
	}
}

// A tree of the release before that a person parked at admitted after its architect had released
// a child, re-admitted after the upgrade, is a tree whose architect has run. That release's start
// of an architect carried a task only where a person had decided something, so where nobody had
// the claim served no run (serving_generation 0), and the fill settles it at given and served
// entry 1. The re-admission's promotion gives its architect the earlier generation's shape —
// register the spec again, decompose nothing anew — and not the fresh tree's, which says nothing
// in the tree runs and asks for every child of a decomposition: the same promotion starts again
// the child that stood mid-phase (startMidPhaseMembers), so both of those would be false. Two
// facts tell it, each enough for workflow.ArchitectStartTask's fourth rule: the served entry, since
// the claim served no run and the root's run never stood in a phase of its own, and the child the
// promotion starts again (ArchitectStart.MembersRun). So this test passes with either of the two
// taken away, and TestTheArchitectTaskShapeRule and
// TestTheArchitectTaskReadsTheRunItsArchitectServedAndNotItsLaunches pin the served entry alone.
func TestTheArchitectUpgradeReadmissionOfATreeWhoseArchitectServedNoRunIsAnEarlierGenerations(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, nil)
	const root, child = "LEGION-839", "LEGION-840"
	until := fixedNow.Add(72 * time.Hour)
	putIssue(t, pool, record.Issue{Key: root, Tree: root, Project: testProject, Title: "root", Phase: phase.Admitted,
		Generation: 1, Status: "backlog", Rank: "A", HandedOver: true, LingerUntil: &until,
		Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets"})
	token := putWorkerClaim(t, pool, root, root, claim.RoleArchitect, 1, supervise.StateSuspended, supervise.SuspendedByDaemon)
	if _, err := pool.Exec(context.Background(), `update claims set serving_generation = 0 where token = $1`, string(token)); err != nil {
		t.Fatalf("record the architect claim of %s as the release before left it, serving no run: %v", root, err)
	}
	implementer := midPhaseChild(t, pool, root, child, phase.Implementing, "in_progress")
	applyArchitectUpgrade(t, pool)
	var given, served, serving int64
	if err := pool.QueryRow(context.Background(), `select given_entry, served_entry, serving_generation from claims where token = $1`,
		string(token)).Scan(&given, &served, &serving); err != nil {
		t.Fatalf("read the architect claim of %s after the upgrade: %v", root, err)
	}
	if given != 1 || served != 1 || serving != 0 {
		t.Fatalf("the architect claim of %s after the upgrade is given entry %d, served entry %d, serving run %d; want 1, 1 and 0: "+
			"the case's own premise", root, given, served, serving)
	}

	apply(t, pool, admission, "readmitted", intake.DispatchIssue{Key: root, ResolvedRepo: "acme/widgets", Seq: 5,
		Type: "issue.updated", Status: "todo", Title: "root", Rank: "A", HandedOver: true}, admission.engine)

	if readmitted := issue(t, pool, root); readmitted.Generation != 2 || readmitted.Phase != phase.Admitted {
		t.Fatalf("the re-admitted %s = generation %d at %s, want generation 2 at admitted", root, readmitted.Generation, readmitted.Phase)
	}
	start := assertArchitectEntry(t, pool, root, 2)
	if !strings.Contains(start.Task, workflow.ArchitectReadmittedLabel) {
		t.Fatalf("the re-admission's architect task of %s = %q, want the shape of a tree that ran at an earlier generation, labelled %q",
			root, start.Task, workflow.ArchitectReadmittedLabel)
	}
	for _, untrue := range []string{workflow.ArchitectFreshTreeLabel, workflow.ArchitectDecompositionLabel, "while nothing in it runs"} {
		if strings.Contains(start.Task, untrue) {
			t.Fatalf("the re-admission's architect task of %s = %q; it holds %q, which is false of a tree whose architect ran and whose "+
				"mid-phase child this promotion starts again", root, start.Task, untrue)
		}
	}
	starts := startsOf(t, pool, child)
	if len(starts) != 1 || starts[0].role != claim.RoleImplementer || starts[0].task == "" {
		t.Fatalf("the starts of %s = %+v, want its implementer's, carrying its resume task: the promotion starts the mid-phase child "+
			"again (claim %s)", child, starts, implementer)
	}
}

// embeddedMigration is the text of migration version as the binary ships it (migrations.All).
func embeddedMigration(t *testing.T, version int) string {
	t.Helper()
	all, err := migrations.All()
	if err != nil {
		t.Fatalf("read the embedded migrations: %v", err)
	}
	for _, migration := range all {
		if migration.Version == version {
			return migration.SQL
		}
	}
	t.Fatalf("no embedded migration of version %d", version)
	return ""
}

// wayBackHeredoc and wayBackTerminator open and close a way back in a migration's header: a psql
// heredoc whose lines are the one transaction an operator runs, begin and commit included. They
// are the headers' own lines — the phase entry's (20261111225552_phase_entry.up.sql), the one
// this migration's header and 20261113181500_architect_stalled_notices.up.sql's both carry, and
// the reviewed commit's (20261116234034_phase_reviewed_head.up.sql) — and internal/daemon's
// upgrade_phase_entry_way_back_test.go reads the phase entry's the same way.
const (
	wayBackHeredoc    = "PGPASSFILE=<pgpass file> psql '<postgres_url>' -X -v ON_ERROR_STOP=1 <<'SQL'"
	wayBackTerminator = "SQL"
)

// headerWayBack is the way back the header of migration version carries, as the one transaction
// an operator runs: the lines between the heredoc's opener and its terminator, with the comment
// marker and the opener's indent taken off each. The header is the source of that transaction,
// so it is read from the embedded file rather than copied here, and it is sent in one exec, as
// psql sends it.
func headerWayBack(t *testing.T, version int) string {
	t.Helper()
	var lines []string
	indent, open := "", false
	for _, line := range strings.Split(embeddedMigration(t, version), "\n") {
		comment, isComment := strings.CutPrefix(line, "--")
		if !isComment {
			break
		}
		if !open {
			if strings.TrimSpace(comment) == wayBackHeredoc {
				indent, open = comment[:len(comment)-len(strings.TrimLeft(comment, " "))], true
			}
			continue
		}
		text := strings.TrimPrefix(comment, indent)
		if strings.TrimSpace(comment) == "" {
			text = ""
		}
		if text == wayBackTerminator {
			recovery := strings.Join(lines, "\n") + "\n"
			if !strings.HasPrefix(strings.TrimSpace(recovery), "begin;") || !strings.HasSuffix(strings.TrimSpace(recovery), "commit;") {
				t.Fatalf("the way back of migration %d is no transaction from begin to commit: %s", version, recovery)
			}
			return recovery
		}
		lines = append(lines, text)
	}
	t.Fatalf("the header of migration %d carries no %q block closed by %q", version, wayBackHeredoc, wayBackTerminator)
	return ""
}

// phaseEntryVersion is the version of the phase entry's own migration
// (20261111225552_phase_entry.up.sql), whose way back drops the entry columns and re-arms it.
// stalledNoticesVersion is the version of the marks' table
// (20261113181500_architect_stalled_notices.up.sql), claimHandshakeVersion the version of the
// claim's handshake columns (20261114020537_claim_entry_handshake.up.sql) and entryVerbatimVersion
// the version of the phases row's mark that a resume's task is sent again as written
// (20261114061900_phase_entry_verbatim.up.sql), whose way back is this migration's.
const (
	phaseEntryVersion     = 20261111225552
	stalledNoticesVersion = 20261113181500
	claimHandshakeVersion = 20261114020537
	entryVerbatimVersion  = 20261114061900
)

// wayBackVersions is every version the three ways back delete: the key by step's block deletes its
// own, this migration's block deletes its own, the marks' table's, the handshake's and the mark's,
// and the phase entry's block deletes its own. Written here, not read from the blocks' text, so a
// block that stops deleting one of them fails the test rather than moving what it expects.
var wayBackVersions = []int{phaseStepKeyVersion, architectUpgradeVersion, stalledNoticesVersion, claimHandshakeVersion, entryVerbatimVersion, phaseEntryVersion}

// leftStanding is every version the schema_version table records once the ways back have run,
// ascending: each embedded migration but wayBackVersions. It is computed from the migrations the
// binary ships rather than written here: a number written here was true only until the next
// migration landed above these, which neither block deletes (20261114031356_merge_queue_removal
// when #3711 wrote it, 20261116144907_claim_sessions after #4220), and the
// highest version alone cannot see the deletes at all once one such migration stands above them,
// so the test reads every version.
func leftStanding(t *testing.T) []int {
	t.Helper()
	all, err := migrations.All()
	if err != nil {
		t.Fatalf("read the embedded migrations: %v", err)
	}
	var standing []int
	for _, migration := range all {
		if !slices.Contains(wayBackVersions, migration.Version) {
			standing = append(standing, migration.Version)
		}
	}
	return standing
}

// versionsNotIn is every version of a that b does not hold, in a's order.
func versionsNotIn(a, b []int) []int {
	var out []int
	for _, v := range a {
		if !slices.Contains(b, v) {
			out = append(out, v)
		}
	}
	return out
}

// A rollback and the roll-forward after it leave every root architect settled, as the first
// upgrade did. The ways back run in the order docs/kubernetes.md gives an operator, newest first,
// each as the one transaction its header carries: the key by step's (phaseStepKeyWayBack), which
// writes the key (issue, role) again that this migration's fill upserts by; this migration's
// (headerWayBack), which the headers of 20261113181500, 20261114020537 and 20261114061900 carry
// as well; and the phase entry's after it. This migration's block drops the phases row's mark and
// deletes 20261114061900's version row, drops the claim's four handshake columns and deletes
// 20261114020537's version row, deletes its own and 20261113181500's, and drops the marks' table
// and the architect wakes still unsent, so the roll-forward makes the table and the columns again
// and runs this fill again after the phase entry's, and the key by step after both. Then the first
// pass prompts no architect and wakes the controller for no arm, each root is marked again at the
// run it stands at, each architect claim holds no handshake, and each architect row reads as one
// the derivation wrote.
//
// One architect-stalled wake stands unsent before the ways back, as a rollback can find one: the
// release before this one refuses its kind and would retry it for ever, so the block drops it and
// none stands after the blocks. The store between the blocks and the roll-forward holds no
// marks' table, no handshake column and no column of the mark, records every embedded version but
// the six the blocks delete (leftStanding, against wayBackVersions), and reports the highest of
// them; a migration above them stays recorded, since Migrate applies each migration the table has
// not recorded, whatever version stands highest.
//
// The record is the one the older release leaves after the rollback, written with that release's
// own statements: two roots at admitted with no design gate registered, each holding an architect
// claim and no architect phases row, since that release raised no entry for an architect. One of
// them the older daemon re-admitted inside the window, so it stands at generation 2, and the
// marks the first run wrote at generation 1 went with the table. The pass reads the clock past
// the gate arm's own bound, so a mark missing for either root would wake the controller.
//
// The control is the same record with the key by step's way back and the phase entry's run, and
// not this migration's. Migrate then runs the phase entry's fill and the key by step again and not
// this fill, each architect reads entry 0 beside its claim, and the same pass hands every one of
// them a first task at once, which is the defect this migration's way back exists to prevent. The
// unsent wake still stands there, since only this migration's block drops it.
func TestTheArchitectUpgradeRunsAgainAfterTheWayBackAndARollForward(t *testing.T) {
	t.Parallel()
	const settled, readmitted = "LEGION-850", "LEGION-851"
	wayBack := headerWayBack(t, architectUpgradeVersion)
	standing := leftStanding(t)
	for _, version := range []int{stalledNoticesVersion, claimHandshakeVersion, entryVerbatimVersion} {
		if other := headerWayBack(t, version); other != wayBack {
			t.Fatalf("the headers of migrations %d and %d carry two ways back, want the one block both are reversed by:\n%s\nagainst\n%s",
				version, architectUpgradeVersion, other, wayBack)
		}
	}
	for _, tc := range []struct {
		name string
		// rearmed is whether this migration's own way back runs before the phase entry's.
		rearmed bool
	}{
		{name: "both ways back run", rearmed: true},
		{name: "the phase entry's way back alone", rearmed: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := migratedPool(t)
			registerController(t, pool)
			// The wake this release wrote and had not sent when the daemon stopped.
			inTx(t, pool, func(tx pgx.Tx) {
				row, err := record.NewOutboxRow(settled, record.ControllerNotice{Kind: record.ArchitectStalledNotice,
					Role: claim.RoleArchitect, Reason: record.ArchitectTookNothing.Words() + ": unsent when the daemon stopped"}, fixedNow)
				if err != nil {
					t.Fatalf("build the unsent architect wake of %s: %v", settled, err)
				}
				if err := record.NewStore().Enqueue(ctx, tx, row); err != nil {
					t.Fatalf("queue the unsent architect wake of %s: %v", settled, err)
				}
			})
			// A rollback undoes the newest migration first: the key by step's way back writes the key
			// (issue, role) again, which this migration's fill upserts by at the roll forward.
			if _, err := pool.Exec(ctx, phaseStepKeyWayBack(t), pgx.QueryExecModeSimpleProtocol); err != nil {
				t.Fatalf("run the way back of migration %d as its one transaction: %v", phaseStepKeyVersion, err)
			}
			if tc.rearmed {
				if _, err := pool.Exec(ctx, wayBack, pgx.QueryExecModeSimpleProtocol); err != nil {
					t.Fatalf("run this migration's way back as its one transaction: %v", err)
				}
			}
			if _, err := pool.Exec(ctx, headerWayBack(t, phaseEntryVersion), pgx.QueryExecModeSimpleProtocol); err != nil {
				t.Fatalf("run the phase entry's way back as its one transaction: %v", err)
			}

			st, err := store.Open(ctx, pool.Config().ConnString())
			if err != nil {
				t.Fatalf("open the record store: %v", err)
			}
			defer st.Close()
			var unsent int
			if err := pool.QueryRow(ctx, `select count(*) from outbox where kind = $1 and payload->>'kind' = $2`,
				string(record.OutboxKindControllerNotice), string(record.ArchitectStalledNotice)).Scan(&unsent); err != nil {
				t.Fatalf("count the unsent architect wakes after the way back: %v", err)
			}
			if !tc.rearmed {
				if unsent != 1 {
					t.Fatalf("the ways back but this migration's left %d unsent architect wakes, want the 1 only this migration's block drops", unsent)
				}
			} else {
				if unsent != 0 {
					t.Fatalf("the three ways back left %d unsent architect wakes, want none: the older release refuses their kind", unsent)
				}
				var recorded []int
				rows, err := pool.Query(ctx, `select version from schema_version order by version`)
				if err != nil {
					t.Fatalf("read the versions the store records after the way back: %v", err)
				}
				if recorded, err = pgx.CollectRows(rows, pgx.RowTo[int]); err != nil {
					t.Fatalf("read the versions the store records after the way back: %v", err)
				}
				version, err := st.SchemaVersion(ctx)
				if err != nil {
					t.Fatalf("read the version the store reports after the way back: %v", err)
				}
				if !slices.Equal(recorded, standing) || version != standing[len(standing)-1] {
					extra, missing := versionsNotIn(recorded, standing), versionsNotIn(standing, recorded)
					t.Fatalf("after the three ways back the store records %d versions and reports %d; want the %d embedded "+
						"migrations but those the blocks delete, and the highest of them, %d: recorded and not wanted %v, wanted "+
						"and not recorded %v", len(recorded), version, len(standing), standing[len(standing)-1], extra, missing)
				}
				t.Logf("after the three ways back the store records %d versions and reports %d, the highest embedded migration "+
					"no block deletes", len(recorded), version)
				var marksTable, handshakeColumn, markColumn bool
				if err := pool.QueryRow(ctx, `select to_regclass('architect_stalled_notices') is not null`).Scan(&marksTable); err != nil {
					t.Fatalf("look for the marks' table after the way back: %v", err)
				}
				if err := pool.QueryRow(ctx, `select exists (select 1 from information_schema.columns
					where table_schema = current_schema() and table_name = 'claims' and column_name like 'handshake\_%')`).
					Scan(&handshakeColumn); err != nil {
					t.Fatalf("look for the claim's handshake columns after the way back: %v", err)
				}
				if err := pool.QueryRow(ctx, `select exists (select 1 from information_schema.columns
					where table_schema = current_schema() and table_name = 'phases' and column_name = 'entry_verbatim')`).
					Scan(&markColumn); err != nil {
					t.Fatalf("look for the phases row's mark after the way back: %v", err)
				}
				if marksTable || handshakeColumn || markColumn {
					t.Fatalf("after the three ways back the marks' table stands: %v, a handshake column stands: %v, and the "+
						"phases row's mark stands: %v; want none of them", marksTable, handshakeColumn, markColumn)
				}
			}

			// The record the older release leaves: its issues, slots and lifecycles are this
			// release's too, and its claims carry no entry, which the way back has dropped.
			seedArchitectWakeRoot(t, pool, upgradedRoot(settled, supervise.StateIdle))
			again := upgradedRoot(readmitted, supervise.StateWorking)
			again.generation = 2
			seedArchitectWakeRoot(t, pool, again)

			applied, err := st.Migrate(ctx)
			if err != nil {
				t.Fatalf("roll forward onto the record the older release left: %v", err)
			}
			want := 2
			if tc.rearmed {
				want = 6
			}
			if applied != want {
				t.Fatalf("the roll-forward applied %d migrations, want %d: each way back re-arms its own migrations and no other", applied, want)
			}

			admission := quiet(t, 3)
			sweepAt(t, pool, admission, "roll-forward", fixedNow.Add(pastTheGate))

			for _, root := range []struct {
				key        string
				generation uint64
			}{{settled, 1}, {readmitted, 2}} {
				starts := convergeStarts(t, pool, root.key)
				if !tc.rearmed {
					if len(starts) == 0 {
						t.Fatalf("the pass wrote no start for %s with every way back run but this migration's, want the first task this "+
							"migration's way back exists to prevent: the control proves nothing", root.key)
					}
					continue
				}
				if len(starts) != 0 {
					t.Fatalf("the starts written for %s after the roll-forward = %+v, want none: its architect is settled again", root.key, starts)
				}
				if reasons := architectWakes(t, pool, root.key); len(reasons) != 0 {
					t.Fatalf("the architect wakes of %s after the roll-forward = %q, want none of any arm", root.key, reasons)
				}
				marks := architectWakeMarks(t, pool, root.key, root.generation)
				if !slices.Equal(marks, upgradeMarks) {
					t.Fatalf("the arms %s is marked told for at generation %d = %v, want the first and the third the second run wrote",
						root.key, root.generation, marks)
				}
				if row := architectRow(t, pool, root.key); row.Entry != 1 || row.EntryAwaiting != nil {
					t.Fatalf("the architect row of %s after the roll-forward = entry %d, keeping the wait %+v; want the 1 the second run "+
						"wrote and no wait, which the derivation's send reads", root.key, row.Entry, row.EntryAwaiting)
				}
				var given, served, handshakeEntry int64
				var handshakeQueued *time.Time
				if err := pool.QueryRow(ctx, `select given_entry, served_entry, handshake_entry, handshake_queued_at from claims where token = $1`,
					string(architectToken(t, root.key))).Scan(&given, &served, &handshakeEntry, &handshakeQueued); err != nil {
					t.Fatalf("read the architect claim of %s: %v", root.key, err)
				}
				if given != 1 || served != 1 || handshakeEntry != 0 || handshakeQueued != nil {
					t.Fatalf("the architect claim of %s after the roll-forward = given %d, served %d, handshake of entry %d queued at %v; "+
						"want 1 and 1 and no handshake, which the re-added columns hold at their defaults", root.key, given, served, handshakeEntry, handshakeQueued)
				}
			}
		})
	}
}

// phaseReviewedHeadVersion is the version of the migration that keeps the commit the reviewer's
// newest recorded review read (20261116234034_phase_reviewed_head.up.sql,
// record.PhaseRow.ReviewedHead).
const phaseReviewedHeadVersion = 20261116234034

// The reviewed commit's way back, the one transaction its migration's header carries
// (headerWayBack), drops phases.reviewed_head and pending_task_deliveries.round_named, deletes the
// key `roundNamed` from each supervise start row, and deletes the migration's version row, and the
// roll-forward after it adds the two columns again at their defaults: a reviewer's row that held a
// commit comes through both with the rest of its record and reads no commit, so the next round of
// its issue reads the whole change. Without the drops, the roll-forward's adds of columns that stand
// fail; without the delete of the version row, Migrate finds the version recorded and never adds
// them again, and every phases read and every claims read, which name the columns, fail; without
// the key's delete, the earlier release, which decodes an outbox row strictly, retries the row for
// ever. The rest of the start row is left as it was. The way back takes the daemon's last two
// sentences off each task this release stored with them - the reviewer's row, the start row and
// the claim's pending delivery - so each holds the text the earlier release would have written,
// and the roll-forward appends one pair again, the commit `none` and the row's entry: the task
// ends with exactly one pair of the daemon's sentences, never two. The test is in this package
// because headerWayBack, the reader of a header's way back, is a test helper here, which
// internal/store's own tests cannot import.
func TestTheReviewedCommitsWayBackDropsItAndTheRollForwardAddsItAgainEmpty(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := migratedPool(t)
	const key, reviewed = "LEGION-860", "2222222222222222222222222222222222222222"
	sentences := func(commit string) string {
		return " " + reviewround.CommitLabel + ": " + commit + ". " + reviewround.EntryLabel + ": 2."
	}
	base := "Continue " + key + ". Issue: " + key + ". Phase: reviewing."
	held := record.PhaseRow{Issue: key, Role: claim.RoleReviewer, Claim: "reviewer-claim", Entry: 2,
		EntryTask: base + sentences(reviewed), ReviewedHead: reviewed}
	putIssue(t, pool, record.Issue{Key: key, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: testProject,
		Title: key, Tree: key, Phase: phase.Reviewing, Generation: 1, Status: "needs_review", Rank: "A", HandedOver: true})
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutPhase(ctx, tx, held); err != nil {
			t.Fatalf("record the reviewer's row of %s holding the commit its review read: %v", key, err)
		}
	})
	if got := phaseRow(t, pool, key, claim.RoleReviewer).ReviewedHead; got != reviewed {
		t.Fatalf("the reviewer's row before the way back reads the reviewed commit %q, want %s", got, reviewed)
	}
	start := `{"op":"start","tree":"` + key + `","role":"reviewer","task":"Continue.` + sentences(reviewed) + `","generation":1,"phase":"reviewing","entry":2,"roundNamed":true}`
	if _, err := pool.Exec(ctx, `insert into outbox (kind, issue, payload, attempts, next_at, last_error) values ('supervise', $1, $2::jsonb, 0, now(), '')`, key, start); err != nil {
		t.Fatalf("queue the reviewer's start as this release writes it: %v", err)
	}
	if _, err := pool.Exec(ctx, `insert into claims (token, project, tree, issue, role, generation, session, session_file,
		state, launch_failures, prompt_failures, prompt_retires, uncertain_streak)
		values ('reviewer-claim', $1, $2, $2, 'reviewer', 1, 'ses-reviewer', '', 'working', 0, 0, 0, 0)`, testProject, key); err != nil {
		t.Fatalf("record the reviewer's claim: %v", err)
	}
	if _, err := pool.Exec(ctx, `insert into pending_task_deliveries (claim_token, delivery_id, task, queued_at, round_named)
		values ('reviewer-claim', 'outbox:1', $1, now(), true)`, base+sentences(reviewed)); err != nil {
		t.Fatalf("record the reviewer's pending delivery as this release writes it: %v", err)
	}

	if _, err := pool.Exec(ctx, headerWayBack(t, phaseReviewedHeadVersion), pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatalf("run the reviewed commit's way back as its one transaction: %v", err)
	}
	columnStands := func(table, column string) bool {
		t.Helper()
		var stands bool
		if err := pool.QueryRow(ctx, `select exists (select 1 from information_schema.columns
			where table_schema = current_schema() and table_name = $1 and column_name = $2)`, table, column).Scan(&stands); err != nil {
			t.Fatalf("look for %s.%s: %v", table, column, err)
		}
		return stands
	}
	var recorded int
	if err := pool.QueryRow(ctx, `select count(*) from schema_version where version = $1`, phaseReviewedHeadVersion).Scan(&recorded); err != nil {
		t.Fatalf("count the version rows of migration %d after the way back: %v", phaseReviewedHeadVersion, err)
	}
	if columnStands("phases", "reviewed_head") || columnStands("pending_task_deliveries", "round_named") || recorded != 0 {
		t.Fatalf("after the way back phases.reviewed_head stands: %v, pending_task_deliveries.round_named stands: %v, and migration %d's version rows number %d; "+
			"want none of them: the roll-forward adds the columns again only when all are gone",
			columnStands("phases", "reviewed_head"), columnStands("pending_task_deliveries", "round_named"), phaseReviewedHeadVersion, recorded)
	}
	var keyed bool
	var task string
	if err := pool.QueryRow(ctx, `select payload ? 'roundNamed', payload->>'task' from outbox where kind = 'supervise' and issue = $1`, key).Scan(&keyed, &task); err != nil {
		t.Fatalf("read the reviewer's start after the way back: %v", err)
	}
	if keyed || task != "Continue." {
		t.Fatalf("after the way back the reviewer's start carries roundNamed: %v and the task %q; want no such key and the task "+
			"without the daemon's last two sentences, as the earlier release queues it", keyed, task)
	}
	var stored string
	if err := pool.QueryRow(ctx, `select entry_task from phases where issue = $1 and role = 'reviewer'`, key).Scan(&stored); err != nil {
		t.Fatalf("read the reviewer's stored task after the way back: %v", err)
	}
	if stored != base {
		t.Fatalf("after the way back the reviewer's row stores the task %q, want %q, without the daemon's last two sentences", stored, base)
	}
	var delivered string
	if err := pool.QueryRow(ctx, `select task from pending_task_deliveries where claim_token = 'reviewer-claim'`).Scan(&delivered); err != nil {
		t.Fatalf("read the reviewer's pending delivery after the way back: %v", err)
	}
	if delivered != base {
		t.Fatalf("after the way back the reviewer's pending delivery holds %q, want %q, without the daemon's last two sentences", delivered, base)
	}

	st, err := store.Open(ctx, pool.Config().ConnString())
	if err != nil {
		t.Fatalf("open the record store: %v", err)
	}
	defer st.Close()
	applied, err := st.Migrate(ctx)
	if err != nil {
		t.Fatalf("roll forward after the way back: %v", err)
	}
	if applied != 1 {
		t.Fatalf("the roll-forward applied %d migrations, want 1: the way back re-arms its own migration and no other", applied)
	}
	got := phaseRow(t, pool, key, claim.RoleReviewer)
	if want := base + sentences("none"); got.Claim != held.Claim || got.Entry != held.Entry || got.EntryTask != want || got.ReviewedHead != "" {
		t.Fatalf("the reviewer's row after the roll-forward = claim %q, entry %d, task %q, reviewed commit %q; want the row as it was "+
			"with no reviewed commit, the column's default, and the task ending with exactly one pair of the daemon's sentences: %q",
			got.Claim, got.Entry, got.EntryTask, got.ReviewedHead, want)
	}
	if !columnStands("pending_task_deliveries", "round_named") {
		t.Fatal("after the roll-forward pending_task_deliveries.round_named does not stand, want it added again at its default")
	}
}
