package admit

import (
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// TestAHoldBeforeTheRetroTakesASlotOnlyWhereTheRetroMayStart checks that a parent's real
// approval frees its slot while a working child holds it before its retro. The child's close
// restores a bound parent's slot in the same fact that starts its retro. A parent left held
// by the earlier rule starts its retro on the same close, but does not take or wait for a slot.
//
// Two issues whose work came back compete for the slots the hold and the close free: the first
// takes the slot the parent's hold gave back, and the second stands in the line ahead of the
// parent, since its owed start is older than the retro start the child's close writes. So the
// bound parent can hold a slot after that close only through its approval's restore, never
// through the line, and the second competitor takes the slot the child freed only where no
// approval owes the parent one.
func TestAHoldBeforeTheRetroTakesASlotOnlyWhereTheRetroMayStart(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		bound bool
	}{
		{"a current approval restores the slot when the child leaves", true},
		{"a hold from the earlier release starts without a slot", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := migratedPool(t)
			admission := pwAdmission(t, 2)
			const parent, child = "LEGION-610", "LEGION-611"
			parentSlot := reviewedRoot(t, pool, parent, 0)
			seedKeptSlotPlan(t, pool, parent, 2, "implementer", "reviewer")
			midPhaseChild(t, pool, parent, child, phase.Implementing, "in_progress")
			seedMirrorChild(t, pool, child, "in_progress", parent)
			childSlot := record.Slot{Issue: child, Index: 1, AdmittedAt: keptAdmittedAt}
			inTx(t, pool, func(tx pgx.Tx) {
				if err := record.NewStore().PutSlot(t.Context(), tx, childSlot); err != nil {
					t.Fatalf("seed the working child's slot: %v", err)
				}
			})
			assertSlots(t, pool, []record.Slot{parentSlot, childSlot})

			writer := admission
			if !tc.bound {
				writer = earlierSlotAdmission(2)
			}
			pwApplied(t, pool, writer, "github", "approval-of-parent", pwReview("APPROVED", "the change is right"))
			assertHeldForChildren(t, pool, parent, "after the approving fact")
			assertSlots(t, pool, []record.Slot{childSlot})
			tick(t, pool, admission, "pass-while-child-works")
			assertHeldForChildren(t, pool, parent, "after another pass with its child still working")
			assertSlots(t, pool, []record.Slot{childSlot})

			const first, second = "LEGION-620", "LEGION-621"
			competing(t, pool, first)
			tick(t, pool, admission, "pass-gives-the-slot-the-hold-freed")
			if !holdsSlot(t, pool, first) {
				t.Fatalf("slots = %+v, want %s holding the slot the parent's hold gave back", slots(t, pool), first)
			}
			competing(t, pool, second)
			tick(t, pool, admission, "pass-at-a-full-cap")
			assertHeldForChildren(t, pool, parent, "with the cap full and its child still working")
			heldWithNoSlot(t, pool, second)

			pwApplied(t, pool, admission, "dispatch", "last-child-done", intake.DispatchIssue{
				Key: child, ResolvedRepo: "acme/widgets", Seq: 3, Type: "issue.updated", Status: "done", Title: child, Parent: parent, Rank: child,
			})
			// No tick here: a lane can read the start as soon as the child's close commits.
			standsIn(t, pool, child, phase.Done, "the last child left the workflow")
			assertRetroStarted(t, pool, parent, "when its child left")
			id, _ := keptWorkerStart(t, pool, parent, claim.RoleImplementer)
			if tc.bound {
				keptAdmittedNow(t, pool, parent)
				if got := slots(t, pool); len(got) != 2 || !holdsSlot(t, pool, first) {
					t.Fatalf("slots after the child's close = %+v, want %s's slot and the bound parent's new slot", got, first)
				}
				heldWithNoSlot(t, pool, second)
				onItsSlot(t, pool, parent, claim.RoleImplementer, "the restored slot is present when the retro starts")
				keptClaimsStartOf(t, pool, id, claim.RoleImplementer, phase.Retro)
			} else {
				if holdsSlot(t, pool, parent) || !holdsSlot(t, pool, first) || !holdsSlot(t, pool, second) {
					t.Fatalf("slots after the child's close = %+v, want the two competitors holding the cap and %s none", slots(t, pool), parent)
				}
				claimableWithoutSlot(t, pool, parent, claim.RoleImplementer, "the approval predates slot bindings")
				if _, claimed := keptClaim(t, pool, id); !claimed {
					t.Fatalf("the unmarked retro start %d could not be claimed without a slot", id)
				}
			}
		})
	}
}
