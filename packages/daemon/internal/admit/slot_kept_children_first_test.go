package admit

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
)

// keptWorkerStart is the id of key's one start of role's phase worker — the supervise start that
// names a phase and carries that phase's task (workflow.StartOrOwe) — and whether that start is
// marked for the issue's admission slot. It fails unless key holds exactly one such start of role.
func keptWorkerStart(t *testing.T, pool *pgxpool.Pool, key string, role claim.Role) (int64, bool) {
	t.Helper()
	var ids []int64
	var marks []bool
	inTx(t, pool, func(tx pgx.Tx) {
		rows, err := tx.Query(context.Background(), `select id, coalesce(payload->>'needsSlot', '') = 'true' from outbox
			where issue = $1 and kind = 'supervise' and payload->>'op' = 'start' and payload->>'role' = $2
			and payload ? 'task' and payload ? 'phase' order by id`, key, string(role))
		if err != nil {
			t.Fatalf("list the %s's starts of %s: %v", role, key, err)
		}
		defer rows.Close()
		for rows.Next() {
			var id int64
			var marked bool
			if err := rows.Scan(&id, &marked); err != nil {
				t.Fatalf("scan a start of %s: %v", key, err)
			}
			ids, marks = append(ids, id), append(marks, marked)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("read the starts of %s: %v", key, err)
		}
	})
	if len(ids) != 1 {
		t.Fatalf("the %s's phase-worker starts of %s = %v, want one", role, key, ids)
	}
	return ids[0], marks[0]
}

// keptDue says whether the lifecycle lane's listing of key at fixedNow holds row id: record.Store's
// DueRows read in a read-only transaction of its own, as the lane lists its rows (daemon's
// outbox.listDue).
func keptDue(t *testing.T, pool *pgxpool.Pool, key string, id int64) bool {
	t.Helper()
	due := false
	if err := store.TransactWith(context.Background(), pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		rows, err := record.NewStore().DueRows(ctx, tx, testProject, key, []record.OutboxKind{record.OutboxKindSupervise}, fixedNow)
		if err != nil {
			return err
		}
		for _, row := range rows {
			due = due || row.ID == id
		}
		return nil
	}); err != nil {
		t.Fatalf("list what a lane may run for %s: %v", key, err)
	}
	return due
}

// keptClaim is a lane's claim of row id at fixedNow, made in a transaction of its own as the lane
// makes it (daemon's outbox.runRow): the row it leased, and whether the claim was its.
func keptClaim(t *testing.T, pool *pgxpool.Pool, id int64) (record.OutboxRow, bool) {
	t.Helper()
	var row record.OutboxRow
	var claimed bool
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		row, claimed, err = record.NewStore().ClaimRow(ctx, tx, id, fixedNow, time.Minute)
		return err
	}); err != nil {
		t.Fatalf("claim outbox row %d: %v", id, err)
	}
	return row, claimed
}

// keptClaimsStartOf fails unless a lane's claim of row id is its and leases role's start into at,
// and then finishes the row under that lease, as the lane does once it has delivered the task.
func keptClaimsStartOf(t *testing.T, pool *pgxpool.Pool, id int64, role claim.Role, at phase.Phase) {
	t.Helper()
	row, claimed := keptClaim(t, pool, id)
	if !claimed || row.ID != id {
		t.Fatalf("the lane's claim of row %d = %+v, claimed %t; want it claimed", id, row, claimed)
	}
	payload, err := record.DecodeOutboxPayload(row)
	if err != nil {
		t.Fatalf("decode the claimed row %d: %v", id, err)
	}
	if start, ok := payload.(record.SuperviseRequest); !ok || start.Op != "start" || start.Role != role || start.Phase != at || !start.NeedsSlot {
		t.Fatalf("the claimed row %d = %+v, want the %s's start of %s, marked for the issue's slot", id, payload, role, at)
	}
	if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
		return record.NewStore().FinishOutbox(ctx, tx, id, row.LeaseToken)
	}); err != nil {
		t.Fatalf("finish outbox row %d under its lease: %v", id, err)
	}
}

// keptAdmittedNow fails unless key holds a slot granted at fixedNow, the clock of this test's
// passes: a slot an ordinary promotion of this test gave it, not one it carried from before.
func keptAdmittedNow(t *testing.T, pool *pgxpool.Pool, key string) {
	t.Helper()
	for _, slot := range slots(t, pool) {
		if slot.Issue == key {
			if !slot.AdmittedAt.Equal(fixedNow) {
				t.Fatalf("the slot of %s = %#v, want one granted at %v", key, slot, fixedNow)
			}
			return
		}
	}
	t.Fatalf("slots = %#v, want %s holding one", slots(t, pool), key)
}

// A reviewed parent that keeps its slot through its approval gives that slot up to a Dispatch child
// of its own by the children-first protocol, at a cap of one: the child takes the parent's only
// slot as ordinary new work, no other issue takes one, and the parent comes back through the
// ordinary line once the child is done.
//
// What runs: the approval (a maintainer's review applied through the mirror, the engine and the
// admission pass), the architect's sign-off applied by the engine alone, the admission passes, the
// child's done (a Dispatch event applied through the mirror, the engine and the admission pass),
// and the lane's own DueRows and ClaimRow at their transaction boundaries. What is seeded: the
// parent's slot, gate, pull request and reviewer completion (reviewedRoot), the two roots that never
// started (seedWaiting), the child's record at admitted and its Dispatch mirror row (the release of
// a child, written as a project listing writes the mirror), and the finish of the child's branch
// row, which its own lane makes once GitHub holds the branch (runBranchRows).
//
// The readings, in order:
//   - After the approval the parent stands in accepting on the slot tuple it held in reviewing, and
//     the root that never started holds none.
//   - With the child released, the sign-off is refused naming it, and the parent stays in accepting
//     on that tuple.
//   - One ordinary pass moves the parent into awaiting_children holding its acceptance and naming
//     the child, gives the parent's slot up, and starts the child's planning on the only slot as a
//     new grant. The cap counts one holder. No start of the parent is claimable. The child's
//     planner start is marked for its slot, and the lane's listing and claim refuse it while its
//     branch row stands, then list it and claim it.
//   - A root ranked above the parent's tree joins the line and holds no slot while the cap is full.
//   - The child's done returns the parent to testing (record.ReturnStep of a held acceptance) on a
//     new tester entry raised as a move back out of awaiting_children. The parent takes the freed
//     slot as a new grant ahead of the root ranked above its tree, its tester's start is marked,
//     listed and claimed, and the line holds the two roots that never started, in rank order.
func TestAMirroredChildTakesItsParentsOnlySlotAndTheParentComesBackInLine(t *testing.T) {
	t.Parallel()
	const (
		parent = "LEGION-600"
		child  = "LEGION-601"
		above  = "LEGION-680"
		never  = "LEGION-690"
	)
	pool := migratedPool(t)
	admission := pwAdmission(t, 1)
	kept := reviewedRoot(t, pool, parent, 0)
	seedWaiting(t, pool, never, "Z")

	approve(t, pool, admission, parent)
	assertSlots(t, pool, []record.Slot{kept})
	if holdsSlot(t, pool, never) {
		t.Fatalf("slots = %#v, want %s holding none: the cap's one slot is the approved parent's", slots(t, pool), never)
	}

	putIssue(t, pool, record.Issue{Key: child, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
		Project: testProject, Title: child, Tree: parent, Parent: record.ParentOf(parent), Phase: phase.Admitted, Generation: 1,
		Status: "todo", DispatchStatus: "todo", Rank: "B1", LastDispatchSeq: 2})
	seedMirrorChild(t, pool, child, "todo", parent)

	by, generation, entry := rootArchitectsRead(t, pool, parent)
	signOff, err := intake.ApplyFact(context.Background(), pool, "api", "sign-off",
		intake.SignOff{Issue: parent, By: by, Generation: generation, Entry: entry}, admission.engine)
	if err != nil {
		t.Fatalf("apply the sign-off of %s: %v", parent, err)
	}
	if signOff.Refusal == nil || signOff.Refusal.Code != "SIGNOFF_CHILD_IN_WORKFLOW" || !strings.Contains(signOff.Refusal.Message, child) {
		t.Fatalf("the sign-off of %s with %s released beneath it = %+v, want SIGNOFF_CHILD_IN_WORKFLOW naming %s", parent, child, signOff.Refusal, child)
	}
	standsIn(t, pool, parent, phase.Accepting, "a refused sign-off moves nothing")
	assertSlots(t, pool, []record.Slot{kept})

	spPass(t, pool, admission)
	stopped := issue(t, pool, parent)
	if stopped.Phase != phase.AwaitingChildren || stopped.ChildrenWait == nil || stopped.ChildrenWait.Start != phase.Accepting ||
		!slices.Contains(stopped.ChildrenWait.Children, child) {
		t.Fatalf("%s after the pass = phase %s, wait %+v; want awaiting_children holding its acceptance for %s", parent, stopped.Phase, stopped.ChildrenWait, child)
	}
	if got := pnSlotted(t, pool); !slices.Equal(got, []string{child}) {
		t.Fatalf("slots = %v, want %s's alone: the parent's wait gives its slot up, and the child takes it before %s", got, child, never)
	}
	keptAdmittedNow(t, pool, child)
	if held := holdersNow(t, pool); held.Capped != 1 || held.P0 != 0 {
		t.Fatalf("the holders the cap counts = %+v, want one below P0", held)
	}
	if claimableStart(t, pool, parent) {
		t.Fatalf("the starts of %s = %+v, want none claimable while it waits on its child", parent, startsOf(t, pool, parent))
	}
	standsIn(t, pool, child, phase.Planning, "the pass starts the released child's first phase on the slot")
	planner, marked := keptWorkerStart(t, pool, child, claim.RolePlanner)
	if !marked {
		t.Fatalf("the planner's start of %s is not marked for its slot, want it marked: planning keeps one", child)
	}
	if keptDue(t, pool, child, planner) {
		t.Fatalf("the lane lists the planner's start %d of %s while its branch row stands, want it held behind that row", planner, child)
	}
	if _, claimed := keptClaim(t, pool, planner); claimed {
		t.Fatalf("the lane claimed the planner's start %d of %s while its branch row stands, want no claim", planner, child)
	}
	runBranchRows(t, pool, child)
	if !keptDue(t, pool, child, planner) {
		t.Fatalf("the lane does not list the planner's start %d of %s once its branch row is finished, want it listed on the slot %s holds", planner, child, child)
	}
	keptClaimsStartOf(t, pool, planner, claim.RolePlanner, phase.Planning)

	seedWaiting(t, pool, above, "A")
	spPass(t, pool, admission)
	if got := pnSlotted(t, pool); !slices.Equal(got, []string{child}) {
		t.Fatalf("slots = %v, want %s's alone: the cap is full, and neither %s nor %s takes one", got, child, above, never)
	}

	pwApplied(t, pool, admission, "dispatch", "child-done", intake.DispatchIssue{Key: child, ResolvedRepo: "acme/widgets", Seq: 3,
		Type: "issue.updated", Status: "done", Title: child, Parent: parent, Rank: "B1"})
	spPass(t, pool, admission)
	standsIn(t, pool, child, phase.Done, "a person's done takes the child out of the workflow")
	back := issue(t, pool, parent)
	if back.Phase != phase.Testing || back.ChildrenWait != nil {
		t.Fatalf("%s after its child is done = phase %s, wait %+v; want testing, the return of a held acceptance, with no wait", parent, back.Phase, back.ChildrenWait)
	}
	if row := spPhaseRow(t, pool, parent, claim.RoleTester); row.Entry != 1 || !row.EntryMovedBack || row.EntryFrom != phase.AwaitingChildren {
		t.Fatalf("the tester's row of %s = %+v, want entry 1 raised as a move back out of awaiting_children", parent, row)
	}
	if got := pnSlotted(t, pool); !slices.Equal(got, []string{parent}) {
		t.Fatalf("slots = %v, want %s's alone: the returned parent stands ahead of %s and %s", got, parent, above, never)
	}
	keptAdmittedNow(t, pool, parent)
	if held := holdersNow(t, pool); held.Capped != 1 || held.P0 != 0 {
		t.Fatalf("the holders the cap counts = %+v, want one below P0", held)
	}
	tester, marked := keptWorkerStart(t, pool, parent, claim.RoleTester)
	if !marked || !keptDue(t, pool, parent, tester) {
		t.Fatalf("the tester's start %d of %s is marked %t, want it marked and listed on the slot %s holds", tester, parent, marked, parent)
	}
	keptClaimsStartOf(t, pool, tester, claim.RoleTester, phase.Testing)
	var waiting []string
	for _, entry := range spLine(t, pool) {
		waiting = append(waiting, entry.Issue.Key)
	}
	if want := []string{above, never}; !slices.Equal(waiting, want) {
		t.Fatalf("the waiting line = %v, want %v: the two roots that never started, in rank order", waiting, want)
	}
}
