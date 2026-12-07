package admit

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/classify"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// The documents of the steps these tests gate: artifact-root is the root's primary document,
// which the spec step binds to, and criteriaDoc is its Verification document. register_gate
// carries no step of its own yet, so a registration writes the row the document it names already
// holds and records the spec step for a document no row holds: a step other than spec is given
// its row once with PutGate, to bind the document to the step, and every fact after that is the
// engine's own.
const criteriaDoc = "artifact-criteria"

// A step the deployment gates that nobody has registered holds the tree's work and asks nobody:
// the root keeps its slot, it does not enter awaiting_person, and no phase starts, because the
// record knows no document of that step to hand to a person. The same root with that step
// registered and still closed enters awaiting_person, which is what tells the two apart. Neither
// tells the controller anything (#4065). It keeps its row through either, since a started
// issue holds one of the cap's slots while it stands in a phase that keeps one (record.KeepsSlot),
// as admitted and awaiting_person do, and this root stands in admitted with a gate that has never
// opened, or in awaiting_person, throughout: those are two of the three roots that keep their row
// even while they wait on another issue (blockers.waitsOf), and the third, a queued root carrying
// the row it held in another tree, is not driven here. It starts once the step is registered and
// approved.
func TestUnregisteredStepHoldsTheWorkAndRaisesNoWait(t *testing.T) {
	t.Parallel()
	steps := []record.DesignStep{record.DesignStepCriteria, record.DesignStepSpec}
	t.Run("the step nobody registered", func(t *testing.T) {
		pool := migratedPool(t)
		admission := newAdmissionWithSteps(t, 1, steps, slog.New(slog.NewTextHandler(io.Discard, nil)))
		runningRoot(t, pool)

		// The spec step is registered with the approval its read of Dispatch found, so it is open
		// and the work stands on the criteria step, which has no row at all.
		applyFact(t, pool, admission, "register-spec", intake.GateRegistered{Issue: "LEGION-100", ArtifactID: "artifact-root",
			Version: 3, ApprovedVersion: 3, RequestAsk: "ask-approval", Since: record.EventMark{Seq: 5}})

		assertAdmittedInItsSlot(t, pool, "a registration of the spec step while the criteria step is unregistered")
		assertNoAwaitingEffects(t, pool, "LEGION-100")
		if starts := phaseStarts(t, pool, "LEGION-100", claim.RolePlanner, phase.Planning); starts != 0 {
			t.Fatalf("the root's planner was started %d times with the criteria step unregistered, want none", starts)
		}

		// Registering and approving the criteria step is what starts the tree.
		seedGate(t, pool, record.DesignGate{Issue: "LEGION-100", Step: record.DesignStepCriteria, ArtifactID: criteriaDoc, LatestVersion: 1})
		applyFact(t, pool, admission, "register-criteria", intake.GateRegistered{Issue: "LEGION-100", Step: record.DesignStepCriteria, ArtifactID: criteriaDoc, Version: 2})
		if got := issue(t, pool, "LEGION-100"); got.Phase != phase.Admitted {
			t.Fatalf("the root = %s with the criteria step registered and closed, want it admitted", got.Phase)
		}
		applyFact(t, pool, admission, "approve-criteria", intake.DispatchArtifact{Key: "LEGION-100", ArtifactID: criteriaDoc,
			Kind: intake.DispatchArtifactApproved, Version: 2, Actor: alice, Mark: seqMark(11)})
		if got := issue(t, pool, "LEGION-100"); got.Phase != phase.Planning {
			t.Fatalf("the root = %s once the criteria step is registered and approved, want planning", got.Phase)
		}
	})

	t.Run("the step registered and unapproved", func(t *testing.T) {
		pool := migratedPool(t)
		admission := newAdmissionWithSteps(t, 1, steps, slog.New(slog.NewTextHandler(io.Discard, nil)))
		runningRoot(t, pool)
		seedGate(t, pool, record.DesignGate{Issue: "LEGION-100", Step: record.DesignStepCriteria, ArtifactID: criteriaDoc, LatestVersion: 1})

		applyFact(t, pool, admission, "register-spec", intake.GateRegistered{Issue: "LEGION-100", ArtifactID: "artifact-root",
			Version: 3, ApprovedVersion: 3, RequestAsk: "ask-approval", Since: record.EventMark{Seq: 5}})
		applyFact(t, pool, admission, "register-criteria", intake.GateRegistered{Issue: "LEGION-100", Step: record.DesignStepCriteria, ArtifactID: criteriaDoc,
			Version: 2, RequestAsk: "ask-criteria", Since: record.EventMark{Seq: 6}})

		waiting := issue(t, pool, "LEGION-100")
		if waiting.Phase != phase.AwaitingPerson || waiting.Awaiting == nil || waiting.Awaiting.Artifact != criteriaDoc ||
			waiting.Awaiting.GateVersion != 2 {
			t.Fatalf("the root = %#v, want it waiting on the Verification document at version 2", waiting.Awaiting)
		}
		assertSlots(t, pool, []record.Slot{{Issue: "LEGION-100", Index: 0, AdmittedAt: fixedNow}})
		if notices := controllerNotices(t, pool); len(notices) != 0 {
			t.Fatalf("controller notices = %#v, want none: the controller's skill does nothing for a root that waits on a person", notices)
		}
	})
}

// A hand-over carries a copy of every step of its old root's gate, each keeping its own step, so
// a tree gated on several steps arrives approved on each of them as the old root was, and the new
// root's phases run on from where the old tree left them.
func TestGatedStepsCarryEveryStepToAHandedOverChild(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmissionWithSteps(t, 1, []record.DesignStep{record.DesignStepCriteria, record.DesignStepSpec},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	const root, child = "LEGION-208", "LEGION-209"
	until := fixedNow.Add(time.Hour)
	parent := root
	inTx(t, pool, func(tx pgx.Tx) {
		records := record.NewStore()
		for _, put := range []error{
			records.PutIssue(context.Background(), tx, record.Issue{Key: root, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
				Tree: root, Project: testProject, Title: root, Phase: phase.Done, Generation: 1, Status: "done", LingerUntil: &until}),
			records.PutIssue(context.Background(), tx, record.Issue{Key: child, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
				Tree: root, Project: testProject, Title: child, Parent: &parent, Phase: phase.Merging, Generation: 1, Status: "retro", Rank: "B",
				LastDispatchSeq: 1}),
			records.PutGate(context.Background(), tx, record.DesignGate{Issue: root, Step: record.DesignStepCriteria,
				ArtifactID: criteriaDoc, LatestVersion: 2, ApprovedVersion: new(2)}),
			records.PutGate(context.Background(), tx, record.DesignGate{Issue: root, Step: record.DesignStepSpec,
				ArtifactID: "artifact-root", LatestVersion: 4, ApprovedVersion: new(4)}),
			records.PutHandover(context.Background(), tx, record.Handover{Issue: child, Tree: root, Generation: 1}),
		} {
			if put != nil {
				t.Fatalf("seed: %v", put)
			}
		}
	})

	apply(t, pool, admission, "handover", intake.DispatchIssue{Key: child, ResolvedRepo: "acme/widgets", Seq: 2, Type: "issue.updated",
		Status: "todo", Title: child, Parent: root, Rank: "B", HandedOver: true, DaemonActor: true}, admission.engine)

	if got := issue(t, pool, child); got.Tree != child || got.Generation != 2 || got.Phase != phase.Merging {
		t.Fatalf("the handed-over child = %#v, want its own tree at generation 2, still merging", got)
	}
	inTx(t, pool, func(tx pgx.Tx) {
		records := record.NewStore()
		gates, err := records.GatesOf(context.Background(), tx, child)
		if err != nil || len(gates) != 2 {
			t.Fatalf("the carried gates = %#v, %v; want one row for each step the old root held", gates, err)
		}
		for step, want := range map[record.DesignStep]record.DesignGate{
			record.DesignStepCriteria: {Issue: child, Step: record.DesignStepCriteria, ArtifactID: criteriaDoc, LatestVersion: 2, ApprovedVersion: new(2)},
			record.DesignStepSpec:     {Issue: child, Step: record.DesignStepSpec, ArtifactID: "artifact-root", LatestVersion: 4, ApprovedVersion: new(4)},
		} {
			got := gates[step]
			if got.Issue != want.Issue || got.Step != want.Step || got.ArtifactID != want.ArtifactID || got.LatestVersion != want.LatestVersion ||
				got.ApprovedVersion == nil || *got.ApprovedVersion != *want.ApprovedVersion {
				t.Fatalf("the carried %s gate = %#v, want %#v", step, got, want)
			}
		}
		if handedRoot, err := records.HandedOverRoot(context.Background(), tx, child); err != nil || handedRoot == nil ||
			handedRoot.Generation != 2 || !handedRoot.GateCarried {
			t.Fatalf("the handed-over root = %#v, %v; want generation 2 with its gate carried", handedRoot, err)
		}
	})
	if starts := phaseStarts(t, pool, child, claim.RoleMerger, phase.Merging); starts != 1 {
		t.Fatalf("the carried root's merger was started %d times, want once: every carried step is open, so its phase runs", starts)
	}
}

// A step nobody has registered holds the tree's work and nothing more: the wait a registered
// step after it raised still reaches the person, and the root keeps the row it holds through
// that wait (record.KeepsSlot). Reading the unregistered step as the step the person has would
// leave this root with no wait left to answer while a person holds its approval request.
func TestUnregisteredStepDoesNotHideTheWaitARegisteredStepRaises(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmissionWithSteps(t, 1, []record.DesignStep{record.DesignStepCriteria, record.DesignStepSpec},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	runningRoot(t, pool)

	// The spec step is registered, unapproved, and its approval request is with the person; the
	// criteria step has no row at all.
	applyFact(t, pool, admission, "register-spec", intake.GateRegistered{Issue: "LEGION-100", ArtifactID: "artifact-root",
		Version: 3, RequestAsk: "ask-approval", Since: record.EventMark{Seq: 5}})

	waiting := issue(t, pool, "LEGION-100")
	if waiting.Phase != phase.AwaitingPerson || waiting.Awaiting == nil || waiting.Awaiting.Artifact != "artifact-root" ||
		waiting.Awaiting.GateVersion != 3 {
		t.Fatalf("the root = %#v, want it waiting on its primary document at version 3", waiting.Awaiting)
	}
	assertSlots(t, pool, []record.Slot{{Issue: "LEGION-100", Index: 0, AdmittedAt: fixedNow}})
}

// The approval a re-admission keeps for the next architect's start carries the step it is of, so
// the start names the document the person reviewed. Under the criteria step and the spec, with
// the Verification document approved below its latest version, that architect is sent to the
// Verification document at the Verification document's versions, not to the spec.
func TestGatedStepsKeepTheStaleApprovalOfItsOwnDocument(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := migratedPool(t)
	admission := newAdmissionWithSteps(t, 1, []record.DesignStep{record.DesignStepCriteria, record.DesignStepSpec},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	parkedRoot(t, pool)
	inTx(t, pool, func(tx pgx.Tx) {
		records := record.NewStore()
		for _, put := range []error{
			records.PutGate(ctx, tx, record.DesignGate{Issue: "LEGION-ROOT", Step: record.DesignStepCriteria,
				ArtifactID: criteriaDoc, LatestVersion: 3, ApprovedVersion: new(2)}),
			records.PutGate(ctx, tx, record.DesignGate{Issue: "LEGION-ROOT", Step: record.DesignStepSpec,
				ArtifactID: "artifact-root", LatestVersion: 5, ApprovedVersion: new(5)}),
		} {
			if put != nil {
				t.Fatalf("seed the gates: %v", put)
			}
		}
	})

	readmitRoot(t, pool, admission)

	want := "A person approved version 2 of the Verification document, and the Verification document is now at version 3. " +
		"Request approval of version 3, as skill://legion-architect/references/design-gate.md (\"The armed gate\") says. " +
		"The other way is to write LEGION-ROOT as a view on an approved ancestor and register the step on that ancestor's approval, as the same page says."
	starts := architectStartRows(t, pool)
	if len(starts) != 1 || starts[0].Task != architectStart(t, pool, admission, "LEGION-ROOT", want) {
		t.Fatalf("architect starts %#v, want one whose task names %q", starts, want)
	}
	if kept := starts[0].Kept; kept == nil || kept.Step != record.DesignStepCriteria || kept.Approved != 2 || kept.Latest != 3 {
		t.Fatalf("the start's kept record %#v, want the criteria step's own pair", kept)
	}
}

// The deployment's step list is read at the boot, before the catch-up applies what Dispatch
// recorded while the daemon was down, so the pass that advances the trees a dropped step
// released decides no tree whose root a hold holds. Such a root's gated document stands at the
// version the record still shows, which the architect has revised since: started there, the tree
// would run on a version nobody approved, and nothing moves a running phase back. Held, it waits
// for the pass after its catch-up's release, which reads what the catch-up applied and leaves it
// where it stands. With nothing held — the same boot, the same record — that pass is what starts
// the root, which is what it is for.
//
// The step a shorter list drops here is spec, the one step a list can drop and read no row of: a
// list that names spec and not criteria still gates a tree on the criteria row its root
// registered (record.TreeSteps), and no step joins a list that names criteria.
func TestABootOnAShorterListHoldsARootItsCatchUpHasNotReached(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// catchUp is whether the boot holds the root for the catch-up of its event window.
		catchUp bool
		// boots is where the boot's own pass leaves the root.
		boots phase.Phase
	}{
		{name: "the boot's catch-up holds the root", catchUp: true, boots: phase.Admitted},
		{name: "nothing holds the root", boots: phase.Planning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := migratedPool(t)
			// This boot gates the criteria step alone. The tree was admitted under the spec step
			// as well, whose row it still holds closed and which this deployment no longer reads,
			// so the criteria row the record shows open is all that holds its work now.
			admission := newAdmissionWithSteps(t, 1, []record.DesignStep{record.DesignStepCriteria},
				slog.New(slog.NewTextHandler(io.Discard, nil)))
			seedSlotted(t, pool, "LEGION-100", "A")
			seedGate(t, pool, record.DesignGate{Issue: "LEGION-100", Step: record.DesignStepSpec,
				ArtifactID: "artifact-root", LatestVersion: 1})
			seedGate(t, pool, record.DesignGate{Issue: "LEGION-100", Step: record.DesignStepCriteria,
				ArtifactID: criteriaDoc, LatestVersion: 4, ApprovedVersion: new(4)})
			if tc.catchUp {
				admission.HoldForCatchUp("LEGION-100")
			}

			// The boot's own pass, with the Dispatch consumer already at the position it
			// measured, so the catch-up hold is the only hold in it.
			reconcileWithPosition(t, pool, admission, []dispatch.IssueSummary{
				{Key: "LEGION-100", ResolvedRepo: "acme/widgets", Title: "LEGION-100", Status: "in_progress",
					Rank: "A", HandedOver: handed, LastSeq: 1},
			}, 1, 1, false)
			if got := issue(t, pool, "LEGION-100").Phase; got != tc.boots {
				t.Fatalf("the root after a boot that drops a step = %s, want %s", got, tc.boots)
			}
			if !tc.catchUp {
				return
			}

			// The catch-up applies the window: version 5 of the Verification document, written
			// while the daemon was down, closes the gate the boot's pass read as open. Then the
			// hold goes and the pass intake.CatchUpApplied drives decides the tree on the record as
			// it now stands.
			applyFact(t, pool, admission, "criteria-v5", intake.DispatchArtifact{Key: "LEGION-100", ArtifactID: criteriaDoc,
				Kind: intake.DispatchArtifactVersion, Version: 5, Mark: seqMark(7)})
			admission.ReleaseCatchUp("LEGION-100")
			applyFact(t, pool, admission, "catch-up-applied", intake.CatchUpApplied{Issue: "LEGION-100", Through: 7})

			if got := issue(t, pool, "LEGION-100").Phase; got != phase.Admitted {
				t.Fatalf("the root once its catch-up applied version 5 = %s, want it still admitted: no person has approved that version", got)
			}
			var gate record.DesignGate
			inTx(t, pool, func(tx pgx.Tx) {
				gates, err := record.NewStore().GatesOf(context.Background(), tx, "LEGION-100")
				if err != nil {
					t.Fatalf("read the gates of LEGION-100: %v", err)
				}
				gate = gates[record.DesignStepCriteria]
			})
			if gate.LatestVersion != 5 || classify.DesignGateOpen(gate) {
				t.Fatalf("the criteria gate after the catch-up = %#v, want it at version 5 and closed", gate)
			}
		})
	}
}
