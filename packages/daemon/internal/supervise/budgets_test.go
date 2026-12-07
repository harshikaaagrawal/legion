package supervise

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
)

func TestLaunchFailuresRunOutIntoFailed(t *testing.T) {
	h := newHarness(t)
	h.launch()
	h.observe(runtime.Gone)
	h.observe(runtime.Gone)
	h.wantState(StateLaunching)
	h.wantBudgets(Budgets{LaunchFailures: 2})

	h.observe(runtime.Gone)

	h.wantState(StateFailed)
	h.wantBudgets(Budgets{LaunchFailures: 3})
	h.wantCalls("Spawn", 3)
	if h.claim().Locator != nil || h.clock.Live() != 0 {
		t.Errorf("failed claim %+v with %d timers, want no locator and nothing armed", h.claim(), h.clock.Live())
	}
	if stored := h.store.load(testToken); stored.State != StateFailed {
		t.Errorf("stored state %s, want failed", stored.State)
	}
}

// A worker that dies with work outstanding — its task's turn running, or the task pending, re-sent
// after an earlier death — is relaunched with that task, and the relaunch reaches ready again
// whatever killed it, so ready cannot bound those deaths. An agent that dies each time before it
// completes a turn — in the task's turn, or ready with the re-sent task not yet begun — is failed at
// the launch failure limit, where the workflow holds its issue, instead of relaunched for ever. Its
// task stays pending, for the retry to send.
func TestAnAgentThatDiesWithWorkOutstandingIsFailedAtTheLimit(t *testing.T) {
	for name, beforeDeath := range map[string]func(*harness){
		"dies in each turn of its task": func(h *harness) {
			h.must(StreamTurnStart{Claim: testToken})
			h.wantState(StateWorking)
		},
		"dies ready, before the re-sent task's turn": func(h *harness) { h.wantState(StateReady) },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.reach(StateReady)
			h.must(RequestDeliver{Claim: testToken, Task: "the task"})
			h.must(StreamTurnStart{Claim: testToken})
			limit := testLimits().LaunchFailures
			for death := 1; death < limit; death++ {
				h.observe(runtime.Gone)
				h.relaunched()
				beforeDeath(h)
			}
			launches := len(h.calls("Resume"))

			h.observe(runtime.Gone)

			h.wantState(StateFailed)
			h.wantCalls("Resume", launches)
			h.wantBudgets(Budgets{Deaths: limit})
			stored := h.store.load(testToken)
			if stored.State != StateFailed || stored.Budgets.Deaths != limit || stored.Pending == nil {
				t.Errorf("stored claim %s with budgets %+v and pending %+v, want it failed at %d deaths with its task kept",
					stored.State, stored.Budgets, stored.Pending, limit)
			}
		})
	}
}

// A death the daemon's orphan sweep reports again, over the process a refused relaunch left the
// claim standing on, is the one death read twice and is charged once (died). The refusal
// kept that dead process and wrote nothing of the claim (relaunchRefused), and what brings such
// a claim back is the next report of the same process: the runtimes stop watching a process once
// they have reported it gone, so that report is the sweep's (the daemon's reconcileOrphans).
//
// The rows are the three the second charge decides. Over a claim's first death it only
// miscounts; over the death its budget would run out on it costs the claim what
// Claim.DeathCharged states. The negative control for those two is the charge made again: the
// second row's claim then comes out failed, with its deaths at the limit, for one dead process.
//
// The third row is the death that had nothing to charge, which is as much a decision made as a
// death charged (died): a claim working a turn of its own with no task owes none, so chargeDeath
// counts nothing, and the task queued while that claim stands over its dead process arrived
// after the process died. Charged at the next report of it, that death would be counted against
// a task the process never had, and the claim would be one death nearer to failing for a crash
// it never had under that task. The negative control is a record kept only where a death was
// counted: the third row's claim then comes back from the sweep's second report carrying one.
func TestADeathReportedAgainOverTheKeptProcessIsChargedOnce(t *testing.T) {
	limit := testLimits().LaunchFailures
	for _, row := range []struct {
		name string
		// before is how many deaths the claim's task already carries when the one below is
		// reported twice.
		before int
		// task is whether the claim holds the task its process dies in the turn of. The death is
		// charged either way on this release, since a turn in flight is work outstanding whether
		// or not a delivery is still owed for it (chargeDeath, dispatch://INFRA-714/spec R7); the
		// task a claim holding none is given after the refusal is one the dead process never had.
		task bool
	}{
		{"the claim's first death", 0, true},
		{"the death its budget would run out on", limit - 2, true},
		{"a death in a turn no delivery is owed for, and a task given after it", 0, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			// The death is charged once whatever the claim holds: the turn the harness starts
			// below is open when the process dies, which is work outstanding on this release.
			deaths := row.before + 1
			h := newHarness(t)
			h.reach(StateReady)
			if row.task {
				h.must(RequestDeliver{Claim: testToken, Task: "the task"})
			}
			h.must(StreamTurnStart{Claim: testToken})
			for range row.before {
				h.observe(runtime.Gone)
				h.relaunched()
				h.must(StreamTurnStart{Claim: testToken})
			}
			dead := h.locator()
			store := &unansweredCheckLaunchStore{memStore: h.store, failing: true}
			h.m.deps.Store = store

			// The first report charges the death and raises the relaunch, and the lifecycle
			// recheck the store will not answer refuses it: the refusal goes back to the report
			// that raised it and leaves the claim over its dead process.
			gone := RuntimeObservation{Observation: runtime.Observation{Locator: dead, Kind: runtime.Gone, At: h.clock.Now()}}
			if err := h.handle(gone); err == nil {
				t.Fatal("the relaunch the death raised was taken, want the lifecycle recheck's refusal of it")
			}

			h.wantState(StateWorking)
			h.wantBudgets(Budgets{Deaths: deaths})
			if got := h.claim(); got.Locator == nil || *got.Locator != dead || !got.ProcessGone {
				t.Fatalf("the refused claim records %+v with ProcessGone %v, want the dead process it kept, %+v, reported gone",
					got.Locator, got.ProcessGone, dead)
			}
			if !row.task {
				h.must(RequestDeliver{Claim: testToken, Task: "the task"})
			}

			// The sweep reports that same process again, which raises the relaunch the refusal
			// left owing. It is the one death the claim has already made its decision for.
			store.failing = false
			h.must(gone)

			h.wantState(StateLaunching)
			h.wantBudgets(Budgets{LaunchFailures: 1, Deaths: deaths})
			h.relaunched()
		})
	}
}

// A death charged before a daemon restart is charged no second time after it. The claim is the
// one both recovery doors are read over: working in the store, standing over the process a
// report found dead, with the relaunch that would replace it refused and nothing but the
// daemon's own orphan sweep to bring it back (Claim.ProcessGone). A restart builds its machine
// again from the store alone, so what that store holds of the death already charged is the
// whole of what the sweep's first report after the restart reads (Claim.DeathCharged, died).
//
// The walk charges the claim's deaths up to one below the limit, so the row measures the end a
// second charge brings rather than a count, and what that end costs is Claim.DeathCharged's.
// The negative control is the record kept in memory alone: the claim then comes out of the
// restart failed, with its deaths at the limit, for one dead process.
//
// The store is read where the charge is made, before the restart, so the same control reaches
// the write itself: died writes the charge with the count it charged, before the relaunch it
// raises, and no step of this window writes the claim after it — the refusal keeps the claim
// exactly as it stands, and a parked relaunch writes nothing until its turn.
func TestADeathChargedBeforeARestartIsNotChargedAgainAfterIt(t *testing.T) {
	limit := testLimits().LaunchFailures
	h := newHarness(t)
	h.reach(StateReady)
	h.must(RequestDeliver{Claim: testToken, Task: "the task"})
	h.must(StreamTurnStart{Claim: testToken})
	for range limit - 2 {
		h.observe(runtime.Gone)
		h.relaunched()
		h.must(StreamTurnStart{Claim: testToken})
	}

	// The death below is the claim's last before the limit, and the lifecycle recheck the store
	// will not answer refuses the relaunch it raises: the claim is left working over its dead
	// process, which is where the restart finds it.
	dead := h.locator()
	store := &unansweredCheckLaunchStore{memStore: h.store, failing: true}
	h.m.deps.Store = store
	gone := RuntimeObservation{Observation: runtime.Observation{Locator: dead, Kind: runtime.Gone, At: h.clock.Now()}}
	if err := h.handle(gone); err == nil {
		t.Fatal("the relaunch the death raised was taken, want the lifecycle recheck's refusal of it")
	}
	h.wantState(StateWorking)
	h.wantBudgets(Budgets{Deaths: limit - 1})

	// died wrote the charge with the count it charged, before the relaunch it raised.
	stored := h.store.load(testToken)
	if stored.Budgets.Deaths != limit-1 || !stored.DeathCharged {
		t.Fatalf("the stored claim carries %d deaths with DeathCharged %v, want %d with the charge recorded: the restart reads this and nothing else",
			stored.Budgets.Deaths, stored.DeathCharged, limit-1)
	}

	h.restart()
	if restored := h.claim(); restored.State != StateWorking || restored.Locator == nil || *restored.Locator != dead {
		t.Fatalf("the restored claim is %s recording %+v, want it working over the dead process %+v",
			restored.State, restored.Locator, dead)
	}

	// The sweep's first report after the restart is the second report of that one death: it
	// raises the relaunch the refusal left owing, and charges no death for it.
	h.must(gone)

	h.wantBudgets(Budgets{LaunchFailures: 1, Deaths: limit - 1})
	h.wantState(StateLaunching)
	h.relaunched()
}

// A report that finds the claim's process running clears the charge in the store, and that
// write is the only thing that keeps the clear over a running process (judge, reportedProcess):
// the window a refused relaunch leaves the claim in is written by no step of its own, so a
// clear made in memory alone dies with the daemon that made it. The negative control is the
// clear left unwritten: the restart after it reads a charge for a process that is running, and
// the death that process dies next is read as a death already charged and charged nothing,
// which is a crash loop the deaths limit no longer bounds (Claim.DeathCharged).
func TestAReportThatFindsTheProcessRunningClearsTheStoredCharge(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)

	// The claim both recovery doors read: standing over the process a report found dead, with
	// that death's decision recorded and the relaunch it raised refused.
	dead := h.locator()
	h.m.deps.Store = &unansweredCheckLaunchStore{memStore: h.store, failing: true}
	gone := RuntimeObservation{Observation: runtime.Observation{Locator: dead, Kind: runtime.Gone, At: h.clock.Now()}}
	if err := h.handle(gone); err == nil {
		t.Fatal("the relaunch the death raised was taken, want the lifecycle recheck's refusal of it")
	}

	// A restart builds the claim from the store alone, so it is the stored charge that stands.
	h.restart()
	if restored := h.claim(); !restored.DeathCharged {
		t.Fatalf("the restored claim carries DeathCharged %v, want the charge the store holds", restored.DeathCharged)
	}

	// The sweep's next pass finds that same process running after all.
	h.observe(runtime.Alive)

	if stored := h.store.load(testToken); stored.DeathCharged {
		t.Fatal("the stored claim still carries the charge of a process that is running, want it cleared: the death that process dies next is a death of its own")
	}
}

// A death whose take-back write the store refused is charged at the report that does take the
// task back, and that report is the next one of the same dead process: the first report ends on
// the write, before the charge, and leaves the claim over the process it still records (died,
// interrupted). So the deaths limit still bounds a crash loop when every take-back write fails,
// which is what this walks — the claim dies, is relaunched and dies again, each death reported
// twice — and the claim comes out failed at the limit with its task kept.
//
// The negative control is the skip keyed on the report rather than on the charge: the second
// report then reads the death as one already charged, every death costs a launch failure alone,
// the deaths budget stays at zero, and the claim relaunches for ever.
func TestADeathWhoseTakeBackWriteFailedIsChargedAtTheReportThatTakesItBack(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	h.must(RequestDeliver{Claim: testToken, Task: "the task"})
	h.must(StreamTurnStart{Claim: testToken})
	limit := testLimits().LaunchFailures

	for death := 1; death <= limit; death++ {
		// The report that finds the process gone cannot write the take-back, so it charges
		// nothing and leaves the claim working over that process.
		h.store.fail("PutDelivery", errBoom)
		gone := RuntimeObservation{Observation: runtime.Observation{Locator: h.locator(), Kind: runtime.Gone, At: h.clock.Now()}}
		if err := h.handle(gone); err == nil {
			t.Fatalf("death %d reported success with the take-back write failing", death)
		}
		h.wantState(StateWorking)
		h.wantBudgets(Budgets{Deaths: death - 1})

		// The sweep reports the same process again, and that report takes the task back and
		// charges the death.
		h.store.fail("PutDelivery", nil)
		h.must(gone)

		if death == limit {
			break
		}
		h.wantState(StateLaunching)
		h.wantBudgets(Budgets{LaunchFailures: 1, Deaths: death})
		h.relaunched()
		h.must(StreamTurnStart{Claim: testToken})
	}

	h.wantState(StateFailed)
	h.wantBudgets(Budgets{Deaths: limit})
	if stored := h.store.load(testToken); stored.State != StateFailed || stored.Pending == nil {
		t.Fatalf("stored claim %s with pending %+v, want it failed at the deaths limit with its task kept",
			stored.State, stored.Pending)
	}
}

// The worker's own stall watch ends its process as the last step of its ladder, and only where
// the turn it was stuck in is still running, so the claim still owes its task: the daemon reads
// that exit as a death with work outstanding and charges it (chargeDeath, bounded by
// launch_failure_limit). A stall the relaunched worker walks straight back into would end the
// process again, which is why the plugin counts its own exits and stops at a cap one below that
// limit (`STALL_EXIT_CAP`, `packages/pi-shared/src/stall-watchdog.ts`, kept in the state
// directory by `packages/pi-legion/src/stall-exits.ts`). This is the daemon's side of that
// pairing: a worker that spends the whole of its cap is relaunched on its own session every
// time, with the task re-sent and still owed, and the claim is live for its owner to read; the
// death at the limit — the one the plugin's cap never reaches — fails the claim instead, with
// the task kept.
func TestAWorkerThatEndsItselfForAStallIsRelaunchedToItsCapAndFailedAtTheDeathLimit(t *testing.T) {
	// stallExitCap is the plugin's STALL_EXIT_CAP: how often the ladder's third step ends the
	// worker's process before it ends nothing further and tells its owner instead.
	const stallExitCap = 2
	limit := testLimits().LaunchFailures
	if stallExitCap >= limit {
		t.Fatalf("the plugin ends its own process %d times for a stall and the claim fails at %d deaths: "+
			"a stall that repeats would fail the very claim that cap exists to keep live", stallExitCap, limit)
	}

	h := newHarness(t)
	h.reach(StateReady)
	h.must(RequestDeliver{Claim: testToken, Task: "implement the plan", Generation: 5})
	h.must(StreamTurnStart{Claim: testToken})

	for exit := 1; exit <= stallExitCap; exit++ {
		h.observe(runtime.Gone) // the ladder's third step, in the turn of the stuck call
		h.relaunched()

		h.wantBudgets(Budgets{Deaths: exit})
		resent := h.wantPrompts(1 + exit)[exit]
		if want := interruptedTask(h.claim().EndedWork.Cause) + "implement the plan"; resent.Message != want {
			t.Fatalf("stall exit %d: the task was re-sent as %q, want %q", exit, resent.Message, want)
		}
		if p := h.pending(); p.ID != resent.DeliveryID || !p.ConfirmedAt.IsZero() {
			t.Fatalf("stall exit %d: pending %+v, want the re-sent task still owed", exit, p)
		}
		h.must(StreamTurnStart{Claim: testToken}) // the relaunched worker walks into the same stall
		h.wantState(StateWorking)
	}
	h.wantCalls("Spawn", 1) // every relaunch resumed the claim's own session

	for death := stallExitCap + 1; death < limit; death++ {
		h.observe(runtime.Gone)
		h.relaunched()
		h.must(StreamTurnStart{Claim: testToken})
	}
	h.observe(runtime.Gone)

	h.wantState(StateFailed)
	h.wantBudgets(Budgets{Deaths: limit})
	stored := h.store.load(testToken)
	if stored.State != StateFailed || stored.Pending == nil {
		t.Errorf("stored claim %s with pending %+v, want it failed at %d deaths with its task kept",
			stored.State, stored.Pending, limit)
	}
}

// A process that dies before its agent is ready is a launch failure, however much work the claim
// holds: Deaths counts only deaths after ready, so a boot death after earlier deaths with work is
// charged once, to LaunchFailures, and does not bring the claim nearer the deaths limit.
func TestADeathBeforeReadyIsALaunchFailureNotADeath(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	h.must(RequestDeliver{Claim: testToken, Task: "the task"})
	h.must(StreamTurnStart{Claim: testToken})
	h.observe(runtime.Gone)
	h.wantState(StateLaunching)

	h.observe(runtime.Gone)

	h.wantBudgets(Budgets{LaunchFailures: 2, Deaths: 1})
}

// A turn that ends is the end of the work the deaths were charged against, whatever started that
// turn: an agent that got through a turn after being killed is making progress, and only deaths
// that keep a turn from ending should ever fail a claim. A notice's turn colliding with the
// re-send is refused busy and leaves the interrupted task still waiting, and its end clears the
// deaths all the same (dispatch://INFRA-714 R6).
func TestATurnThatEndsClearsTheDeathsEvenWhenItNeverRanTheTask(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	h.must(RequestDeliver{Claim: testToken, Task: "the task"})
	h.must(StreamTurnStart{Claim: testToken})
	h.observe(runtime.Gone)
	h.relaunched()
	resent := h.wantPrompts(2)[1].DeliveryID
	h.wantBudgets(Budgets{Deaths: 1})

	h.must(StreamTurnStart{Claim: testToken})
	h.must(StreamLateRefusal{Claim: testToken, DeliveryID: resent, Error: busyWords, Outcome: runtime.OutcomeAgentBusy})
	h.must(StreamTurnEnd{Claim: testToken})

	if p := h.pending(); !p.ConfirmedAt.IsZero() {
		t.Fatalf("pending %+v, want the task still waiting", p)
	}
	h.wantBudgets(Budgets{})
}

// A task that ends some other way than its turn's end — the daemon's suspension a transition or a
// close sends, held for the turn and run when the process dies first — takes its deaths with it:
// the claim's next round starts its count afresh. (An operator's forced stop does not end the task:
// it goes back interrupted for the operator's resume.)
func TestATaskThatEndsTakesItsDeathsWithIt(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	h.must(RequestDeliver{Claim: testToken, Task: "round one", Phase: "implementing", Generation: 5})
	h.must(StreamTurnStart{Claim: testToken})
	for range testLimits().LaunchFailures - 1 {
		h.observe(runtime.Gone)
		h.relaunched()
		h.must(StreamTurnStart{Claim: testToken})
	}
	if err := h.handle(RequestSuspend{Claim: testToken, By: SuspendedByDaemon}); !errors.Is(err, ErrSuspendHeld) {
		t.Fatalf("suspend mid-turn returned %v, want ErrSuspendHeld", err)
	}
	h.observe(runtime.Gone)
	h.wantState(StateSuspended)
	if p := h.claim().Pending; p != nil {
		t.Fatalf("pending %+v after the daemon's suspension, want the finished phase's task retired", p)
	}

	h.must(RequestDeliver{Claim: testToken, Task: "round two", Phase: "implementing", Generation: 6})
	h.relaunched()
	h.must(StreamTurnStart{Claim: testToken})
	h.observe(runtime.Gone)

	h.wantState(StateLaunching)
	h.wantBudgets(Budgets{LaunchFailures: 1, Deaths: 1})
}

// Deaths are counted until the agent next completes a turn, so an agent that finishes each
// re-sent task after the death that interrupted it is relaunched every time: a pod lost now and
// then to its node is not a broken agent.
func TestACompletedTurnAfterEachDeathKeepsTheClaimRelaunching(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	for range 2 * testLimits().LaunchFailures {
		h.must(RequestDeliver{Claim: testToken, Task: "the task"})
		h.must(StreamTurnStart{Claim: testToken})
		h.observe(runtime.Gone)
		h.relaunched()
		h.must(StreamTurnStart{Claim: testToken})
		h.must(StreamTurnEnd{Claim: testToken})
		h.wantState(StateIdle)
	}
	h.wantBudgets(Budgets{})
}

// A parked agent — idle, with nothing pending — that the environment kills now and then (a node
// drained, a pod evicted) is relaunched each time: with no work outstanding its deaths strand
// nothing, so they are not counted against it.
func TestAParkedAgentWithNothingPendingIsRelaunchedHoweverOftenItDies(t *testing.T) {
	h := newHarness(t)
	h.reach(StateIdle)
	for range 2 * testLimits().LaunchFailures {
		h.observe(runtime.Gone)
		h.relaunched()
	}
	h.wantState(StateReady)
	h.wantBudgets(Budgets{})
}

// A claim that fails on a process it still records — found dead, the budget spent — has that
// process suspended, so nothing of it keeps holding a node until its tree closes.
func TestAFailedClaimSuspendsTheProcessItStillRecords(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	var dead runtime.Locator
	for range 3 {
		dead = h.locator()
		h.observe(runtime.Gone)
	}

	h.wantState(StateFailed)
	if suspends := h.wantCalls("Suspend", 1); suspends[0].Locator != dead {
		t.Errorf("suspended %+v, want the process the claim failed on %+v", suspends[0].Locator, dead)
	}
	h.wantCalls("Release", 0)
}

// A suspension that fails there is logged and the claim fails anyway: it is never left in the state
// it was in, relaunching nothing and waiting on a process nobody watches.
func TestAFailedClaimWhoseSuspendFailsStillFails(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	h.rt.FailSuspend(errBoom)
	for range 3 {
		h.observe(runtime.Gone)
	}

	h.wantState(StateFailed)
	if stored := h.store.load(testToken); stored.State != StateFailed || stored.Locator != nil {
		t.Errorf("stored %+v, want the failure persisted with no locator", stored)
	}
	if lines := h.logs.lines("suspend", errBoom.Error()); len(lines) != 1 {
		t.Errorf("logged %v, want the failed suspension named once", lines)
	}
}

func TestASpawnTheRuntimeRefusesIsALaunchFailure(t *testing.T) {
	h := newHarness(t)
	h.rt.ScriptSpawn(fake.SpawnResult{Err: errBoom})

	h.must(RequestSpawn{Claim: testToken})

	h.wantState(StateLaunching)
	h.wantBudgets(Budgets{LaunchFailures: 1})
	h.wantCalls("Spawn", 2)
	if h.generation() != 2 {
		t.Errorf("generation %d, want the retry's 2", h.generation())
	}
}

// A Spawn the runtime refuses while the launch's own context is alive is the runtime's failure
// (TestASpawnTheRuntimeRefusesIsALaunchFailure): a Sandbox try that runs out of its LaunchBound
// returns one such error. A Spawn that ends with the launch's context — the daemon's stop — is
// not: the machine reads its context's error, charges the claim nothing, tries again nothing, and
// leaves the claim launching at the same generation with no process recorded, for the next boot
// to launch again, saying so in the log.
func TestASpawnCutShortByItsContextIsChargedNothing(t *testing.T) {
	h := newBareHarness(t)
	gated := &gatedSpawn{Runtime: h.rt, entered: make(chan struct{}, 1), release: make(chan struct{})}
	h.deps.Runtime = gated
	if err := h.store.PutClaim(h.ctx, queuedClaim()); err != nil {
		t.Fatal(err)
	}
	h.start(queuedClaim())
	ctx, cancel := context.WithCancel(h.ctx)
	launched := make(chan error, 1)
	go func() { launched <- h.m.Handle(ctx, RequestSpawn{Claim: testToken}) }()
	select {
	case <-gated.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the launch never reached the runtime")
	}
	cancel()

	select {
	case err := <-launched:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("the cut-short launch returned %v, want its context's cancellation", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the launch did not end with its context")
	}
	h.m.Wait()
	h.wantState(StateLaunching)
	h.wantBudgets(Budgets{})
	// The gate answered the one try itself, so the fake behind it recorded no Spawn; a retry would
	// have entered the gate again before Handle returned.
	select {
	case <-gated.entered:
		t.Fatal("the machine tried the launch again after its context ended")
	default:
	}
	if h.generation() != 1 || h.claim().Locator != nil {
		t.Errorf("claim %+v, want generation 1 with no process recorded", h.claim())
	}
	if lines := h.logs.lines("launch cut short; its context ended"); len(lines) != 1 {
		t.Errorf("logged %v, want the launch cut short by its context once", lines)
	}
	if lines := h.logs.lines("launch failed"); len(lines) != 0 {
		t.Errorf("logged %v, want no launch failure", lines)
	}
}

func TestSpawnsTheRuntimeKeepsRefusingEndInFailed(t *testing.T) {
	h := newHarness(t)
	h.rt.ScriptSpawn(fake.SpawnResult{Err: errBoom}, fake.SpawnResult{Err: errBoom}, fake.SpawnResult{Err: errBoom})

	err := h.handle(RequestSpawn{Claim: testToken})

	if !errors.Is(err, errBoom) {
		t.Errorf("spawn returned %v, want the runtime's last refusal", err)
	}
	h.wantState(StateFailed)
	h.wantBudgets(Budgets{LaunchFailures: 3})
	h.wantCalls("Spawn", 3)
	h.wantCalls("Suspend", 0)
}

// testLaunchBackoff is the first wait before a launch tried again after a charged launch failure
// in every machine the harness builds (Timeouts.LaunchBackoff). The harness's clock records each
// wait rather than waiting it, so it costs the suite nothing.
const testLaunchBackoff = 2 * time.Second

// Each try that follows a charged launch failure waits first, doubling, so a fault that lasts a
// moment cannot spend a claim's whole launch budget in that moment: the second try waits between
// half the first step of the backoff and the whole of it, the third between the whole of it and
// twice it. That holds for a launch the runtime refuses, which the launch tries again itself, and
// for a process that dies before its agent is ready, which relaunches after its charge.
func TestChargedLaunchFailuresAreSpacedByTheBackoff(t *testing.T) {
	for name, fail := range map[string]func(*harness){
		"a launch the runtime refuses": func(h *harness) {
			h.rt.ScriptSpawn(fake.SpawnResult{Err: errBoom}, fake.SpawnResult{Err: errBoom}, fake.SpawnResult{Err: errBoom})
			if err := h.handle(RequestSpawn{Claim: testToken}); !errors.Is(err, errBoom) {
				t.Fatalf("spawn returned %v, want the runtime's last refusal", err)
			}
		},
		"a process that dies before its agent is ready": func(h *harness) {
			h.launch()
			h.observe(runtime.Gone)
			h.observe(runtime.Gone)
			h.observe(runtime.Gone)
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)

			fail(h)

			h.wantState(StateFailed)
			h.wantBudgets(Budgets{LaunchFailures: 3})
			h.clock.mu.Lock()
			slept := slices.Clone(h.clock.slept)
			h.clock.mu.Unlock()
			if len(slept) != 2 {
				t.Fatalf("the machine waited %v before its tries, want two waits, before the second try and the third", slept)
			}
			for i, step := range []time.Duration{testLaunchBackoff, 2 * testLaunchBackoff} {
				if slept[i] < step/2 || slept[i] > step {
					t.Errorf("wait %d before try %d was %s, want between %s and %s", i+1, i+2, slept[i], step/2, step)
				}
			}
		})
	}
}

// A charged launch failure is written before the backoff waits, so the daemon's stop during the
// wait forgives nothing: the claim is stored launching, with the charge, for the next boot to
// launch again.
func TestAChargeOutlivesADaemonStopDuringTheBackoff(t *testing.T) {
	h := newHarness(t)
	h.rt.ScriptSpawn(fake.SpawnResult{Err: errBoom})
	stopping, stop := context.WithCancel(h.ctx)
	defer stop()
	// The daemon stops once the charged try is written, so its backoff is cut short.
	h.store.onPut = func(c Claim) {
		if c.Budgets.LaunchFailures == 1 {
			stop()
		}
	}

	if err := h.m.Handle(stopping, RequestSpawn{Claim: testToken}); !errors.Is(err, context.Canceled) {
		t.Fatalf("spawn whose backoff the stop cut short = %v, want the stop's context error", err)
	}

	h.wantCalls("Spawn", 1)
	if stored := h.store.load(testToken); stored.State != StateLaunching || stored.Budgets.LaunchFailures != 1 || stored.Locator != nil {
		t.Fatalf("stored claim after a stop in the backoff = %s with budgets %+v and locator %v, want launching with the charge and no process",
			stored.State, stored.Budgets, stored.Locator)
	}
}

func TestALaunchWhoseSpecCannotBeBuiltIsALaunchFailure(t *testing.T) {
	h := newHarness(t)
	h.specs.err = errBoom

	err := h.handle(RequestSpawn{Claim: testToken})

	if !errors.Is(err, errBoom) {
		t.Errorf("spawn returned %v, want the spec's error", err)
	}
	h.wantState(StateFailed)
	h.wantCalls("Spawn", 0)
}

func TestAResumeTheRuntimeRefusesIsALaunchFailure(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	h.rt.ScriptResume(fake.SpawnResult{Err: errBoom})

	h.observe(runtime.Gone)

	h.wantState(StateLaunching)
	h.wantBudgets(Budgets{LaunchFailures: 2})
	h.wantCalls("Resume", 2)
}

// Three acknowledged prompts that start no turn — each retried at the next sweep — retire the
// pane and relaunch the same session; the second time the budget runs out, the retirement is
// terminal.
func TestPromptFailuresRetireAndRelaunchThenFail(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	retiring := h.locator()
	h.must(RequestDeliver{Claim: testToken, Task: "the task"})
	h.advance(testRPC)
	h.observe(runtime.Alive)
	h.advance(testRPC)
	h.observe(runtime.Alive)
	h.wantBudgets(Budgets{PromptFailures: 2})
	h.wantPrompts(3)

	h.advance(testRPC)

	if suspend := h.wantCalls("Suspend", 1)[0]; suspend.Locator != retiring {
		t.Errorf("suspended %+v, want the pane that took the prompts", suspend.Locator)
	}
	resume := h.wantCalls("Resume", 1)[0]
	if resume.Previous == nil || *resume.Previous != retiring || resume.Spec.ResumeSessionFile != sessionFile {
		t.Errorf("relaunched %+v after %+v, want the same session after the retired pane", resume.Spec, resume.Previous)
	}
	h.wantState(StateLaunching)
	h.wantBudgets(Budgets{PromptRetires: 1})
	if queued := h.pending(); queued.Task != "the task" || !queued.ConfirmedAt.IsZero() {
		t.Fatalf("pending %+v, want the task still queued", queued)
	}

	h.relaunched()
	sent := h.wantPrompts(4)[3]
	if sent.DeliveryID != h.pending().ID {
		t.Errorf("sent %+v after the relaunch, want the queued delivery", sent)
	}
	h.advance(testRPC)
	h.observe(runtime.Alive)
	h.advance(testRPC)
	h.observe(runtime.Alive)
	h.advance(testRPC)

	h.wantState(StateFailed)
	h.wantBudgets(Budgets{PromptFailures: 3, PromptRetires: 2})
	h.wantCalls("Suspend", 2)
	h.wantCalls("Resume", 1)
	if h.pending().Task != "the task" {
		t.Errorf("pending %+v, want the undelivered task kept on the failed claim", h.pending())
	}
}

// A retirement whose suspension fails charges nothing; the rotated delivery goes out again at the
// next sweep, and the next failure retries the retirement.
func TestASuspendThatFailsAtThePromptLimitChargesNothing(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	h.rt.FailSuspend(errBoom)
	h.must(RequestDeliver{Claim: testToken, Task: "the task"})
	h.advance(testRPC)
	h.observe(runtime.Alive)
	h.advance(testRPC)
	h.observe(runtime.Alive)

	h.advance(testRPC)

	h.wantCalls("Suspend", 1)
	h.wantBudgets(Budgets{PromptFailures: 2})
	h.wantState(StateReady)
	if lines := h.logs.lines("suspend"); len(lines) == 0 || !strings.Contains(strings.Join(lines, "\n"), errBoom.Error()) {
		t.Errorf("logged %v, want the failed suspension named", lines)
	}
	h.observe(runtime.Alive)
	h.wantPrompts(4)

	h.rt.FailSuspend(nil)
	h.advance(testRPC)
	h.wantCalls("Suspend", 2)
	h.wantBudgets(Budgets{PromptRetires: 1})
	h.wantState(StateLaunching)
}

func TestAStartedTurnResetsBothPromptBudgets(t *testing.T) {
	h := newHarness(t)
	h.reach(StateReady)
	h.must(RequestDeliver{Claim: testToken, Task: "the task"})
	for range 2 {
		h.advance(testRPC)
		h.observe(runtime.Alive)
	}
	h.advance(testRPC)
	h.relaunched()
	h.advance(testRPC)
	h.observe(runtime.Alive)
	h.wantBudgets(Budgets{PromptFailures: 1, PromptRetires: 1})

	h.must(StreamTurnStart{Claim: testToken})

	h.wantBudgets(Budgets{})
	if got := h.store.load(testToken).Budgets; got != (Budgets{}) {
		t.Errorf("stored budgets %+v, want the reset persisted", got)
	}
}

func TestEveryLimitAndTimeoutIsAConstructorParameter(t *testing.T) {
	h := newBareHarness(t)
	h.deps.Limits = Limits{LaunchFailures: 1, PromptFailures: 1, PromptRetires: 1}
	h.deps.Timeouts = Timeouts{Boot: 7 * testBoot, RegistrationIntervals: 1, RPC: 2 * testRPC, Probe: testProbe, Stop: testStop, LaunchBackoff: testLaunchBackoff}
	if err := h.store.PutClaim(h.ctx, queuedClaim()); err != nil {
		t.Fatal(err)
	}
	h.start(queuedClaim())
	h.reach(StateReady)
	h.must(RequestDeliver{Claim: testToken, Task: "the task"})

	h.advance(testRPC)
	h.wantBudgets(Budgets{})
	h.advance(testRPC)

	h.wantState(StateFailed)
	h.wantBudgets(Budgets{PromptFailures: 1, PromptRetires: 1})
	h.wantCalls("Suspend", 1)
}

func TestAMachineRefusesLimitsOrTimeoutsThatCannotWork(t *testing.T) {
	for name, mutate := range map[string]func(*Deps){
		"LaunchFailures":        func(d *Deps) { d.Limits.LaunchFailures = 0 },
		"PromptFailures":        func(d *Deps) { d.Limits.PromptFailures = 0 },
		"PromptRetires":         func(d *Deps) { d.Limits.PromptRetires = 0 },
		"Boot":                  func(d *Deps) { d.Timeouts.Boot = 0 },
		"RegistrationIntervals": func(d *Deps) { d.Timeouts.RegistrationIntervals = 0 },
		"RPC":                   func(d *Deps) { d.Timeouts.RPC = 0 },
		"Probe":                 func(d *Deps) { d.Timeouts.Probe = 0 },
		"Stop":                  func(d *Deps) { d.Timeouts.Stop = 0 },
		"LaunchBackoff":         func(d *Deps) { d.Timeouts.LaunchBackoff = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			h := newBareHarness(t)
			mutate(&h.deps)
			if _, err := NewMachine(h.ctx, h.deps, queuedClaim()); err == nil || !strings.Contains(err.Error(), name) {
				t.Errorf("new machine with %s zero returned %v, want a refusal naming it", name, err)
			}
		})
	}
}

// A failed claim stays failed until someone decides otherwise: the architect's retry of a held
// phase decides it for a worker, and the operator's retry for an architect, which a later start
// the daemon writes for it also relaunches (a child's next phase start, a re-admission of its
// tree), and for a phase worker whose own retries do not reach it. Each relaunches the same
// session with fresh budgets, or a new one once Machine.forgetSession has dropped it. The
// architect's retry reaches the claim as the workflow's start (RequestRetry), which leaves the
// hour of the claim's failed launches (Claim.LaunchFailureTimes), so it comes after that hour.
func TestRetryRelaunchesAFailedClaimOnItsSessionWithFreshBudgets(t *testing.T) {
	for _, tc := range []struct {
		name  string
		claim Claim
		retry Event
	}{
		{"the architect's retry of a worker", queuedClaim(), RequestRetry{Claim: testToken}},
		{"the operator's retry of an architect", rootClaim(), RequestAskedRetry{Claim: rootToken, By: SuspendedByOperator}},
		{"the operator's retry of a phase worker", queuedClaim(), RequestAskedRetry{Claim: testToken, By: SuspendedByOperator}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarnessOf(t, tc.claim)
			h.reach(StateReady)
			for range 3 {
				h.observe(runtime.Gone)
			}
			h.wantState(StateFailed)
			if _, workflow := tc.retry.(RequestRetry); workflow {
				h.advance(time.Hour)
			}
			resumes := len(h.calls("Resume"))

			h.must(tc.retry)

			h.wantState(StateLaunching)
			h.wantBudgets(Budgets{})
			calls := h.wantCalls("Resume", resumes+1)
			if got := calls[len(calls)-1].Spec.ResumeSessionFile; got != sessionFile {
				t.Errorf("retry resumed session file %q, want the claim's %q", got, sessionFile)
			}
			h.relaunched()
			h.wantState(StateReady)
		})
	}
}

// The operator's retry is no route to the daemon's controller, which its keeper retries, so the
// operator's retry of it is refused, naming that keeper, and changes nothing. The controller here
// failed an hour before the retry, so its launches did not fail launch_failure_limit times within
// the hour, which would admit the operator's retry (TestALaunchThatFailsPastTheLimitWaitsOutTheWindow).
func TestTheOperatorsRetryOfTheControllerIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name, names string
		claim       Claim
	}{
		{"the controller", "the daemon's controller keeper retries the controller", controllerClaim()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarnessOf(t, tc.claim)
			h.reach(StateReady)
			for range 3 {
				h.observe(runtime.Gone)
			}
			h.wantState(StateFailed)
			h.advance(time.Hour)
			before, calls, puts := h.claim(), len(h.rt.Calls()), len(h.store.history())

			err := h.handle(RequestAskedRetry{Claim: tc.claim.Token, By: SuspendedByOperator})

			var refused *RefusedError
			if !errors.As(err, &refused) || !errors.Is(err, ErrRetryNotTheController) || refused.State != StateFailed ||
				!strings.Contains(err.Error(), tc.names) {
				t.Fatalf("the operator's retry of %s returned %v, want the controller refusal naming %q", tc.name, err, tc.names)
			}
			if after := h.claim(); after.State != before.State || after.Budgets != before.Budgets || after.Generation != before.Generation {
				t.Errorf("the refused retry moved the claim: %+v -> %+v", before, after)
			}
			if got := h.rt.Calls()[calls:]; len(got) != 0 {
				t.Errorf("the refused retry asked the runtime %+v", got)
			}
			if got := len(h.store.history()); got != puts {
				t.Errorf("the refused retry wrote the claim %d times", got-puts)
			}
		})
	}
}

// A retry that keeps the recorded session relaunches it, so it hands the runtime the process the
// claim last ran to wait out — the one its own exit released, or the one it failed on — rather
// than open a second agent on the session while the first may still be going. The retry is the
// workflow's start (RequestRetry), which leaves the hour of the claim's failed launches
// (Claim.LaunchFailureTimes), so it comes after that hour.
func TestRetryWaitsOutTheProcessTheClaimLastRan(t *testing.T) {
	wantRetryWaitsOut := func(t *testing.T, h *harness, last runtime.Locator) {
		t.Helper()
		h.advance(time.Hour)
		resumes := len(h.calls("Resume"))
		h.must(RequestRetry{Claim: testToken})
		calls := h.wantCalls("Resume", resumes+1)
		if prev := calls[len(calls)-1].Previous; prev == nil || *prev != last {
			t.Errorf("retry resumed waiting out %+v, want the process the claim last ran %+v", prev, last)
		}
	}
	t.Run("retired by its exit", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateIdle)
		last := h.locator()
		h.must(RequestExit{Claim: testToken, Generation: h.generation(), Session: session, Reason: "phase complete"})
		h.wantState(StateRetired)
		wantRetryWaitsOut(t, h, last)
	})
	t.Run("failed with its suspension refused", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateIdle)
		h.rt.FailSuspend(errBoom)
		h.observe(runtime.Gone)
		h.observe(runtime.Gone)
		last := h.locator()
		h.observe(runtime.Gone)
		h.wantState(StateFailed)
		wantRetryWaitsOut(t, h, last)
	})
	t.Run("failed when prompt retirements ran out", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateReady)
		h.must(RequestDeliver{Claim: testToken, Task: "the task"})
		for range 2 {
			h.advance(testRPC)
			h.observe(runtime.Alive)
		}
		h.advance(testRPC)
		h.relaunched()
		last := h.locator()
		for range 2 {
			h.advance(testRPC)
			h.observe(runtime.Alive)
		}
		h.advance(testRPC)
		h.wantState(StateFailed)
		wantRetryWaitsOut(t, h, last)
	})
	t.Run("failed when a registration deadline spent the launches", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateReady)
		h.observe(runtime.Gone)
		h.advance(deadline)
		last := h.locator()
		h.advance(deadline)
		h.wantState(StateFailed)
		wantRetryWaitsOut(t, h, last)
	})
}
