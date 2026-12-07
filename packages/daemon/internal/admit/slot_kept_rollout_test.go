package admit

import (
	"slices"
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
	"github.com/sjawhar/legion/daemon/internal/store/migrations"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// earlierSlotAdmission uses the current engine and store with a test-local copy of the previous
// release's slot rule. Its approvals write no binding and its starts past review wait for no slot.
func earlierSlotAdmission(cap int) *Admission {
	rule := ruleWith(record.MainRule.Name, func(rule *record.SlotRule) {
		rule.KeepsSlotIn = slices.DeleteFunc(rule.KeepsSlotIn, record.PastReviewSlotPhase)
		rule.BindsPastReview = false
	})
	clock := func() time.Time { return fixedNow }
	log := silent()
	records := record.NewStore()
	engine := workflow.New(records, workflow.Config{Project: testProject, Repositories: testRepositories,
		Steps: config.DesignGateRootIssues.Steps(), Clock: clock, SlotRule: rule}, log)
	admission := New(records, engine, cap, testProject, log)
	admission.now = clock
	return admission
}

// TestWorkPastReviewAtTheReleaseKeepsItsOldRule uses an engine and admission running a copy
// of the earlier rule as a stand-in for the previous binary. They share one database with the
// current rule. Only the current approval can keep a slot, even if the earlier writer commits
// after a current pass. The rollback must let the old rule run the one start it would otherwise
// strand, without losing any queued row or retry state or leaving a binding for a roll forward.
func TestWorkPastReviewAtTheReleaseKeepsItsOldRule(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	old, current := earlierSlotAdmission(1), pwAdmission(t, 1)
	const accepting, retro, merging = "LEGION-710", "LEGION-720", "LEGION-730"
	const implementing, approved, late = "LEGION-740", "LEGION-750", "LEGION-760"
	approveWith := func(writer *Admission, key string, number int) record.Slot {
		t.Helper()
		// Each reviewing fixture uses a distinct index, including the late writer
		// that starts while the current approval's slot is still present.
		slot := reviewedRootOnPR(t, pool, key, number, number)
		review := pwReview("APPROVED", "the change is right")
		review.Number = number
		pwApplied(t, pool, writer, "github", "approval-"+key, review)
		standsIn(t, pool, key, phase.Accepting, "the current head was approved")
		return slot
	}

	approveWith(old, accepting, 41)
	// Entering acceptance does not launch the architect. Queue its resumed task as the old
	// engine does when it resumes a phase worker, so this issue too has a start at the release.
	acceptingIssue := issue(t, pool, accepting)
	inTx(t, pool, func(tx pgx.Tx) {
		s, err := old.engine.PromotedScope(t.Context(), tx, acceptingIssue, claim.RoleArchitect)
		if err != nil {
			t.Fatalf("scope the accepting start: %v", err)
		}
		held, err := old.engine.StartPromotedWorker(t.Context(), tx, s, claim.RoleArchitect, false, nil)
		if err != nil || held {
			t.Fatalf("queue the accepting start: held %t, error %v", held, err)
		}
	})
	approveWith(old, retro, 42)
	signOffForKeptSlot(t, pool, old, retro)
	approveWith(old, merging, 43)
	signOffForKeptSlot(t, pool, old, merging)
	runStart(t, pool, merging)
	completeKeptRetro(t, pool, old, merging)
	standsIn(t, pool, merging, phase.Merging, "the old rule completed the retro")

	beforeReview := slottedRoot(t, pool, implementing, phase.Implementing, "in_progress", "A", 0)
	accepted(t, pool, "old-implementer-start", intake.RestartPhase{Issue: implementing, Role: claim.RoleImplementer}, old.engine)
	mergeID, _ := keptWorkerStart(t, pool, merging, claim.RoleMerger)
	retryKeptStart(t, pool, mergeID)

	checkOld := func(key string, at phase.Phase) {
		t.Helper()
		standsIn(t, pool, key, at, "a pass moves no old work past review")
		if got := issue(t, pool, key); got.SlotBinding != nil || holdsSlot(t, pool, key) {
			t.Fatalf("%s holds slots %+v with binding %+v, want neither for an approval by the old writer", key, slots(t, pool), got.SlotBinding)
		}
		claimableWithoutSlot(t, pool, key, phase.RoleFor(at), "old work needs no slot under either rule")
	}
	tick(t, pool, current, "first-pass-under-current-rule")
	assertSlots(t, pool, []record.Slot{beforeReview})
	checkOld(accepting, phase.Accepting)
	checkOld(retro, phase.Retro)
	checkOld(merging, phase.Merging)
	onItsSlot(t, pool, implementing, claim.RoleImplementer, "the pre-review start still needs its slot")

	kept := approveWith(current, approved, 44)
	signOffForKeptSlot(t, pool, current, approved)
	assertSlots(t, pool, []record.Slot{beforeReview, kept})
	onItsSlot(t, pool, approved, claim.RoleImplementer, "the current rule marked the approved start")
	boundID, _ := keptWorkerStart(t, pool, approved, claim.RoleImplementer)
	retryKeptStart(t, pool, boundID)

	// Deliver the old writer's two facts without a project-wide old pass. That pass
	// would release the current approval's slot, which is the rollback control below.
	reviewedRootOnPR(t, pool, late, 45, 45)
	lateReview := pwReview("APPROVED", "the change is right")
	lateReview.Number = 45
	accepted(t, pool, "late-old-approval", lateReview, old.engine)
	standsIn(t, pool, late, phase.Accepting, "the old writer approved the late issue")
	by, generation, entry := rootArchitectsRead(t, pool, late)
	accepted(t, pool, "late-old-sign-off", intake.SignOff{Issue: late, By: by, Generation: generation, Entry: entry}, old.engine)
	tick(t, pool, current, "current-pass-after-late-old-writer")
	assertSlots(t, pool, []record.Slot{beforeReview, kept})
	checkOld(late, phase.Retro)

	// An old pass releases the current approval's slot. Without the way back, that row
	// still waits for a slot neither the pass nor the lane can give it under the old rule.
	tick(t, pool, old, "old-pass-without-way-back")
	assertSlots(t, pool, []record.Slot{beforeReview})
	if _, marked := keptWorkerStart(t, pool, approved, claim.RoleImplementer); !marked || keptDue(t, pool, approved, boundID) {
		t.Fatalf("the current start %d is marked %t, want it marked and not due before the way back", boundID, marked)
	}
	if _, claimed := keptClaim(t, pool, boundID); claimed {
		t.Fatalf("the old release claimed the marked start %d without a slot", boundID)
	}

	want := slotRollbackRows(t, pool)
	for i := range want {
		if want[i].id == boundID {
			want[i].mark = ""
		}
	}
	wayBack, err := migrations.WayBack(20261201135504)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), strings.ReplaceAll(wayBack, "<PROJECT>", testProject)); err != nil {
		t.Fatalf("run the slot binding way back: %v", err)
	}
	if gotID, marked := keptWorkerStart(t, pool, approved, claim.RoleImplementer); gotID != boundID || marked {
		t.Fatalf("after way back: retro start %d is marked %t, want start %d unmarked", gotID, marked, boundID)
	}
	if got := slotRollbackRows(t, pool); !slices.Equal(got, want) {
		t.Fatalf("way back changed more than the current retro's slot mark:\n got %+v\nwant %+v", got, want)
	}
	var bindings int
	if err := pool.QueryRow(t.Context(), `select count(*) from issues where project = $1 and
		num_nonnulls(slot_binding_tree, slot_binding_generation, slot_binding_task, slot_binding_pr,
			slot_binding_entry, slot_binding_head, slot_binding_at, slot_binding_owed) <> 0`, testProject).Scan(&bindings); err != nil || bindings != 0 {
		t.Fatalf("read the project's remaining binding columns: %d issues with a binding, error %v; want none", bindings, err)
	}

	tick(t, pool, old, "old-pass-after-way-back")
	assertSlots(t, pool, []record.Slot{beforeReview})
	claimableWithoutSlot(t, pool, approved, claim.RoleImplementer, "rollback removes the slot mark the earlier rule cannot serve")
	for _, tc := range []struct {
		key string
		at  phase.Phase
	}{{accepting, phase.Accepting}, {retro, phase.Retro}, {merging, phase.Merging}, {late, phase.Retro}} {
		checkOld(tc.key, tc.at)
	}
	onItsSlot(t, pool, implementing, claim.RoleImplementer, "rollback preserves the pre-review slot mark")
	if row, claimed := keptClaim(t, pool, boundID); !claimed || row.ID != boundID || row.Attempts != 1 || !row.NextAt.Equal(fixedNow) {
		t.Fatalf("claim after rollback = %+v, claimed %t, want the same start %d and its retry", row, claimed, boundID)
	}
}

// retryKeptStart has the lane fail a real claim once and schedule it for another try.
func retryKeptStart(t *testing.T, pool *pgxpool.Pool, id int64) {
	t.Helper()
	row, claimed := keptClaim(t, pool, id)
	if !claimed {
		t.Fatalf("could not claim start %d to schedule its retry", id)
	}
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().RetryOutbox(t.Context(), tx, id, row.LeaseToken, fixedNow, "retry the delivery", nil); err != nil {
			t.Fatalf("schedule the retry of start %d: %v", id, err)
		}
	})
}

// slotRollbackRow holds the identity and delivery state that the way back must preserve. Mark
// distinguishes an omitted needsSlot field from an explicit false.
type slotRollbackRow struct {
	id                             int64
	issue, kind, task, phase, mark string
	attempts                       int
	nextAt                         time.Time
	lastError                      string
}

// slotRollbackRows reads every queued row, not just the starts due or marked for a slot.
func slotRollbackRows(t *testing.T, pool *pgxpool.Pool) []slotRollbackRow {
	t.Helper()
	rows, err := pool.Query(t.Context(), `select id, issue, kind, coalesce(payload->>'task', ''),
		coalesce(payload->>'phase', ''), coalesce(payload->>'needsSlot', ''), attempts, next_at, last_error
		from outbox order by id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []slotRollbackRow
	for rows.Next() {
		var row slotRollbackRow
		if err := rows.Scan(&row.id, &row.issue, &row.kind, &row.task, &row.phase, &row.mark, &row.attempts, &row.nextAt, &row.lastError); err != nil {
			t.Fatal(err)
		}
		got = append(got, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}
