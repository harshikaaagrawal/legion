package supervise

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
)

// compactInstructions stands for what the API sends with every compaction: the instructions
// keep the reviewer's entry in Oh My Pi's handoff document, and Machine.Compact refuses a
// compaction that carries none.
const testCompactInstructions = "Write the summary as text."

// ladderStuck is the claim the provider-errors notice names, idle between the ladder's sends:
// six turns of it in a row ended in a provider error, so the notice at providerErrorRunTold has
// gone once, the task it owes is unconfirmed on the claim, and the ladder's next step is ten
// minutes away. ladderSends is how many prompts the connection has seen by then. set, when it is
// given, changes the dependencies before the machine is built, as workingClaim's own does.
const ladderSends = providerErrorRunTold

func ladderStuck(t *testing.T, notices *int, set ...func(*Deps)) *harness {
	t.Helper()
	h := workingClaim(t, append([]func(*Deps){func(d *Deps) {
		d.ProviderErrorRunReached = func(Claim, string) { *notices++ }
	}}, set...)...)
	for turn := range providerErrorRunTold {
		h.errorTurn(StreamPromptResult{Error: "overloaded_error", HTTPStatus: 529})
		if turn+1 < providerErrorRunTold {
			h.climbs(turn+1, promptRetryDelay(turn+1))
		}
	}
	if got := h.claim().ProviderErrorRun; got != providerErrorRunTold {
		t.Fatalf("the run of provider errors is %d, want the %d at which it is handed on", got, providerErrorRunTold)
	}
	if *notices != 1 {
		t.Fatalf("the run was handed on %d times, want once", *notices)
	}
	if got := h.state(); got != StateIdle {
		t.Fatalf("the claim is %s, want it idle between the ladder's sends", got)
	}
	h.wantPrompts(ladderSends)
	return h
}

// A compaction that ran starts the claim's run of provider-error turns again, so the notice at
// providerErrorRunTold goes a second time after six more refused turns. Without the reset it
// would go once and not again until another of the run's ends (Claim.ProviderErrorRun), and a
// compaction the controller asked for would buy it no second look.
//
// The owed task goes again at once rather than at the end of the ladder step the compaction
// interrupted: the next step of that ladder is ten minutes away, and putting the task in front
// of the shortened session is the whole point of the operation.
func TestACompactionStartsTheRunOfProviderErrorsAgainSoItIsHandedOnASecondTime(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)
	sent := ladderSends

	if err := h.m.Compact(h.ctx, testCompactInstructions); err != nil {
		t.Fatalf("compact: %v", err)
	}
	h.m.Wait()

	if got := h.claim().ProviderErrorRun; got != 0 {
		t.Fatalf("the run of provider errors is %d after the compaction, want 0", got)
	}
	if got := h.store.load(h.token).ProviderErrorRun; got != 0 {
		t.Fatalf("the stored run of provider errors is %d after the compaction, want 0", got)
	}
	if got := h.claim().Session; got != session {
		t.Fatalf("the compacted claim records session %q, want the session it had, %q", got, session)
	}
	if got := h.state(); got != StateIdle {
		t.Fatalf("the compacted claim is %s, want idle again", got)
	}
	h.wantPrompts(sent + 1)
	h.must(StreamTurnStart{Claim: h.token})

	for turn := range providerErrorRunTold {
		h.errorTurn(StreamPromptResult{Error: "overloaded_error", HTTPStatus: 529})
		if turn+1 < providerErrorRunTold {
			h.climbs(sent+1+turn, promptRetryMax)
		}
	}

	if notices != 2 {
		t.Fatalf("the runs were handed on %d times, want 2: once for each of the two runs that reached %d", notices, providerErrorRunTold)
	}
}

// A handoff Oh My Pi refused resets nothing: the session is as it was, so the run of refused
// turns it carried still stands and the notice does not go again for it. The owed task goes
// again all the same.
func TestACompactionThatWasRefusedKeepsTheRunOfProviderErrors(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)
	sent := ladderSends
	h.conn.RefuseCompact("Nothing to hand off (already compacted)")

	err := h.m.Compact(h.ctx, testCompactInstructions)

	if reason := runtimeRefusalReason(err); reason != "Nothing to hand off (already compacted)" {
		t.Fatalf("compact answered %v, want Oh My Pi's own refusal", err)
	}
	h.m.Wait()
	if got := h.claim().ProviderErrorRun; got != providerErrorRunTold {
		t.Errorf("the run of provider errors is %d, want the %d it carried: nothing was compacted", got, providerErrorRunTold)
	}
	if got := h.state(); got != StateIdle {
		t.Errorf("the claim is %s, want idle again", got)
	}
	h.wantPrompts(sent + 1)
}

// runtimeRefusalReason is the words the far side refused with, as runtime.RefusalReason reads
// them; it is spelled here so this file needs no import for one call.
func runtimeRefusalReason(err error) string {
	var refusal interface{ RefusalReason() string }
	if errors.As(err, &refusal) {
		return refusal.RefusalReason()
	}
	return ""
}

// A claim being compacted is busy exactly as a claim in a turn is: it is working, a newer task
// waits rather than being sent into the compaction, a second compaction is refused, and the end
// of the compaction is what releases the task.
func TestAClaimBeingCompactedIsBusyUntilTheCompactionEnds(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)
	sent := ladderSends
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	h.must(RequestDeliver{Claim: h.token, Task: "A newer task.", ID: "newer"})
	second := h.m.Handle(h.ctx, RequestCompact{Claim: h.token})

	var refused *RefusedError
	if !errors.As(second, &refused) {
		t.Fatalf("a second compaction answered %v, want a refusal", second)
	}
	h.wantPrompts(sent)
	release()
	if err := <-compacted; err != nil {
		t.Fatalf("compact: %v", err)
	}
	h.m.Wait()
	if got := h.state(); got != StateIdle {
		t.Fatalf("the claim is %s after the compaction, want idle", got)
	}
	prompts := h.wantPrompts(sent + 1)
	if prompts[sent].DeliveryID != "newer" {
		t.Fatalf("the send after the compaction carried %q, want the newer task", prompts[sent].DeliveryID)
	}
}

// waitForCompacting waits until the machine reports the claim being compacted and the compaction
// has reached the connection held: the machine reports the claim compacting as it takes it,
// before it asks Oh My Pi (Machine.Compact), so a test that moves the claim at that report alone
// can move it before the ask and read the answer of a compaction that never began.
func waitForCompacting(t *testing.T, h *harness) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c := h.m.View().Claim; c.Compacting && c.State == StateWorking && h.conn.CompactsHeld() > 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the claim never reported itself being compacted with the compaction held at its connection")
}

// compactOverAnOwedTake runs a compaction whose take the rule owes: the take's write fails with a
// broken connection, the claim is taken all the same and Oh My Pi is asked, and the store takes
// writes again before the compaction ends, so the end's decision makes the owed write at its head
// (repair). before is called once the compaction is held at the connection, with the take still
// unwritten. It answers what Machine.Compact did.
func compactOverAnOwedTake(t *testing.T, h *harness, before func()) error {
	t.Helper()
	release := h.conn.HoldCompact()
	h.store.fail("PutClaim", brokenConnection())
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)
	h.m.mu.Lock()
	owed := h.m.owedWrite != nil
	h.m.mu.Unlock()
	if !owed {
		t.Fatal("the take whose write failed with a broken connection left no write owed")
	}
	if before != nil {
		before()
	}
	h.store.fail("PutClaim", nil)
	release()
	return <-compacted
}

// A turn that ends while the session is being compacted leaves the claim exactly where it is: a
// turn can start and end under the compaction, a background turn among them, and taking its end
// for the compaction's end would hand the claim its owed task while Oh My Pi is still writing the
// handoff document.
func TestATurnThatEndsDuringACompactionLeavesTheClaimWorking(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)
	sent := ladderSends
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	h.mustQuiet(StreamTurnEnd{Claim: h.token})

	if got := h.state(); got != StateWorking {
		t.Fatalf("the claim is %s after a turn ended under the compaction, want it still working", got)
	}
	h.wantPrompts(sent)
	release()
	if err := <-compacted; err != nil {
		t.Fatalf("compact: %v", err)
	}
	h.m.Wait()
	h.wantPrompts(sent + 1)
}

// A compaction asked for with no instructions is refused before anything is sent: the
// instructions are what keep the reviewer's entry in Oh My Pi's handoff document.
func TestACompactionWithNoInstructionsIsRefusedBeforeAnythingIsSent(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)

	err := h.m.Compact(h.ctx, "  ")

	if !errors.Is(err, ErrCompactInstructions) {
		t.Fatalf("compact with no instructions answered %v, want ErrCompactInstructions", err)
	}
	if got := len(h.conn.Compactions()); got != 0 {
		t.Fatalf("Oh My Pi was asked for %d compactions, want none", got)
	}
	if got := h.state(); got != StateIdle {
		t.Fatalf("the claim is %s, want it left idle", got)
	}
}

// A turn Oh My Pi starts as the compaction ends — a follow-up an Envoy delivery queued while the
// session was being compacted — leaves the claim working for that turn. Idling it there would
// send the owed task into a running agent, and that turn's own end would then arrive at an idle
// claim, where it means nothing.
func TestATurnThatStartsDuringACompactionKeepsTheClaimWorkingUntilItEnds(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)
	owed := h.pending().ID
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	h.must(StreamTurnStart{Claim: h.token})

	release()
	if err := <-compacted; err != nil {
		t.Fatalf("compact: %v", err)
	}
	h.m.Wait()
	if got := h.state(); got != StateWorking {
		t.Fatalf("the claim is %s while its agent runs a turn that started under the compaction, want it working", got)
	}
	h.wantPrompts(ladderSends)

	h.mustQuiet(StreamTurnEnd{Claim: h.token})

	if got := h.state(); got != StateIdle {
		t.Fatalf("the claim is %s after that turn ended, want idle", got)
	}
	prompts := h.wantPrompts(ladderSends + 1)
	if prompts[ladderSends].DeliveryID != owed {
		t.Fatalf("the send after the turn carried %q, want the owed task %q", prompts[ladderSends].DeliveryID, owed)
	}
}

// A claim that was ready is ready again when the compaction ends: no turn of it has begun or
// ended, so idling it would say one had. The rollback of a take the rule refuses restores the same
// state; a take whose write the rule owes is a compaction asked, which gives the claim back ready
// at its end.
func TestACompactionGivesBackAReadyClaimReady(t *testing.T) {
	t.Run("refused", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateReady)
		h.store.fail("PutClaim", checkRefusal())

		refused := h.m.Compact(h.ctx, testCompactInstructions)

		if refused == nil {
			t.Fatal("a compaction the store refused the take of answered no error")
		}
		if got := h.state(); got != StateReady {
			t.Fatalf("the claim is %s after the take was rolled back, want the ready it was", got)
		}
		if got := len(h.conn.Compactions()); got != 0 {
			t.Fatalf("Oh My Pi was asked for %d compactions, want none: the claim was never taken", got)
		}
		h.store.fail("PutClaim", nil)
		// The next compaction comes a probe interval on, past the window in which no claim write of
		// the refused claim reaches the store.
		h.advance(testProbe)

		if err := h.m.Compact(h.ctx, testCompactInstructions); err != nil {
			t.Fatalf("compact: %v", err)
		}

		h.m.Wait()
		if got := h.state(); got != StateReady {
			t.Fatalf("the compacted claim is %s, want the ready it was: no turn of it has ended", got)
		}
		if got := h.store.load(h.token).State; got != StateReady {
			t.Fatalf("the stored claim is %s, want ready", got)
		}
	})
	t.Run("owed", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateReady)

		if err := compactOverAnOwedTake(t, h, nil); err != nil {
			t.Fatalf("a compaction whose take was owed answered %v, want it run", err)
		}

		h.m.Wait()
		if got := len(h.conn.Compactions()); got != 1 {
			t.Fatalf("Oh My Pi was asked for %d compactions, want the one the owed take asked for", got)
		}
		if got := h.state(); got != StateReady {
			t.Fatalf("the compacted claim is %s, want the ready it was: no turn of it has ended", got)
		}
		if got := h.store.load(h.token).State; got != StateReady {
			t.Fatalf("the stored claim is %s, want ready", got)
		}
	})
}

// A compaction whose take the rule refuses asked Oh My Pi nothing and sent the claim nothing, so
// it is told apart from a compaction that ran and was refused: its caller answers a failure rather
// than report a compaction that did not run, which carries the claim's task with it (api's
// compact). A take whose write the rule owes is a compaction that ran, and its end sends the task.
func TestACompactionTheStoreWouldNotTakeSaysNothingWasAsked(t *testing.T) {
	t.Run("refused", func(t *testing.T) {
		notices := 0
		h := ladderStuck(t, &notices)
		h.store.fail("PutClaim", checkRefusal())

		err := h.m.Compact(h.ctx, testCompactInstructions)

		if !errors.Is(err, ErrCompactNotTaken) {
			t.Fatalf("a compaction the store refused answered %v, want ErrCompactNotTaken", err)
		}
		if got := len(h.conn.Compactions()); got != 0 {
			t.Fatalf("Oh My Pi was asked for %d compactions, want none", got)
		}
		h.wantPrompts(ladderSends)
	})
	t.Run("owed", func(t *testing.T) {
		notices := 0
		h := ladderStuck(t, &notices)

		if err := compactOverAnOwedTake(t, h, nil); err != nil {
			t.Fatalf("a compaction whose take was owed answered %v, want it run", err)
		}

		h.m.Wait()
		if got := len(h.conn.Compactions()); got != 1 {
			t.Fatalf("Oh My Pi was asked for %d compactions, want the one the owed take asked for", got)
		}
		h.wantPrompts(ladderSends + 1)
	})
}

// A compaction the store refuses puts back the end it dated as well as the state: its take closes
// a turn the claim's times still show open (compactStart), and a write the rule refuses leaves the
// claim exactly as it found it, in memory and in the store. A claim left with the end dated and no
// compaction running would read as in no turn, and the controller keeper would never end the turn
// that is still open (dispatch://INFRA-2045 R2). A take whose write the rule owes keeps the end it
// dated with the compaction it runs, in memory, while the store still holds the turn open.
func TestACompactionTheStoreWouldNotTakeLeavesTheCutOffTurnOpen(t *testing.T) {
	openTurn := func(t *testing.T) (*harness, Claim) {
		h := newHarness(t)
		h.reach(StateReady)
		h.must(StreamTurnStart{Claim: h.token})
		// A displacement cuts the turn off without dating its end, and the relaunched agent
		// stands ready with that turn still open.
		h.observeDisplaced(runtime.Gone)
		h.relaunched()
		before := h.claim()
		if !before.LastTurnStart.After(before.LastTurnEnd) {
			t.Fatalf("the relaunched claim's turn started %s and the last ended %s, want the cut-off turn still open", before.LastTurnStart, before.LastTurnEnd)
		}
		h.advance(time.Minute)
		return h, before
	}
	t.Run("refused", func(t *testing.T) {
		h, before := openTurn(t)
		h.store.fail("PutClaim", checkRefusal())

		if err := h.m.Compact(h.ctx, testCompactInstructions); !errors.Is(err, ErrCompactNotTaken) {
			t.Fatalf("a compaction the store refused answered %v, want ErrCompactNotTaken", err)
		}

		h.store.fail("PutClaim", nil)
		for where, got := range map[string]Claim{"the machine": h.claim(), "the store": h.store.load(h.token)} {
			if got.State != before.State || !got.LastTurnEnd.Equal(before.LastTurnEnd) {
				t.Errorf("%s reads the claim %s with its last turn ended %s, want %s and %s as the compaction found them",
					where, got.State, got.LastTurnEnd, before.State, before.LastTurnEnd)
			}
		}
	})
	t.Run("owed", func(t *testing.T) {
		h, before := openTurn(t)

		err := compactOverAnOwedTake(t, h, func() {
			if got := h.claim(); got.State != StateWorking || !got.LastTurnEnd.Equal(h.clock.Now()) {
				t.Errorf("the machine reads the claim %s with its last turn ended %s, want working with the end the take dated, %s",
					got.State, got.LastTurnEnd, h.clock.Now())
			}
			if got := h.store.load(h.token); got.State != before.State || !got.LastTurnEnd.Equal(before.LastTurnEnd) {
				t.Errorf("the store reads the claim %s with its last turn ended %s, want %s and %s: the take's write is owed",
					got.State, got.LastTurnEnd, before.State, before.LastTurnEnd)
			}
		})
		if err != nil {
			t.Fatalf("a compaction whose take was owed answered %v, want it run", err)
		}
		h.m.Wait()
		if got := h.store.load(h.token); got.LastTurnEnd.Before(before.LastTurnStart) {
			t.Errorf("the store reads the last turn ended %s, before the turn the take closed began at %s", got.LastTurnEnd, before.LastTurnStart)
		}
	})
}

// A compaction of a claim whose shim is not connected asks nothing and takes nothing: the daemon
// has no connection to ask through, which is no refusal of the claim's state — the state takes a
// compaction — so it answers the take that did not happen, and its caller reports the one
// failure it is rather than reading the claim's state for a cause that state does not hold
// (api's compact).
func TestACompactionWhoseShimIsNotConnectedSaysNothingWasAsked(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)
	h.conns.Remove(h.token)

	err := h.m.Compact(h.ctx, testCompactInstructions)

	if !errors.Is(err, ErrCompactNotTaken) {
		t.Fatalf("a compaction with no shim connected answered %v, want ErrCompactNotTaken", err)
	}
	var refused *RefusedError
	if errors.As(err, &refused) {
		t.Fatalf("the answer is the refusal %+v; the state takes a compaction, so no refusal of it says what went wrong", refused)
	}
	if got := len(h.conn.Compactions()); got != 0 {
		t.Fatalf("Oh My Pi was asked for %d compactions, want none", got)
	}
	if got := h.state(); got != StateIdle {
		t.Fatalf("the claim is %s, want the idle it was", got)
	}
	h.wantPrompts(ladderSends)
}

// A compaction whose end the store would not write is told apart from one that was refused: Oh
// My Pi compacted the session, the write that gives the claim back failed, and the task the
// claim owes is unsent. Answered as a compaction that did not run, it would tell its caller the
// claim was back and its task had gone again (api's compact).
func TestACompactionWhoseEndTheStoreWouldNotWriteSaysTheClaimWasNotGivenBack(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	h.store.fail("PutClaim", errors.New("the store is down"))
	release()

	err := <-compacted
	if !errors.Is(err, ErrCompactNotEnded) {
		t.Fatalf("a compaction whose end the store would not write answered %v, want ErrCompactNotEnded", err)
	}
	if got := len(h.conn.Compactions()); got != 1 {
		t.Fatalf("Oh My Pi was asked for %d compactions, want the one that ran", got)
	}
	h.m.Wait()
	h.wantPrompts(ladderSends)
	if got := h.store.load(h.token).State; got != StateWorking {
		t.Fatalf("the stored claim is %s, want the working the take wrote: the end was never written", got)
	}
}

// A claim that loses its process while its session is being compacted gets nothing from the end
// of that compaction: the end reaches a claim the relaunch has moved past, so it decides nothing
// and sends nothing. The task the claim owes goes at the relaunch, once its agent is ready
// again, and the answer says so rather than reporting a compaction that gave the claim back.
func TestACompactionWhoseClaimLosesItsProcessLeavesTheOwedTaskToTheRelaunch(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)
	owed := h.pending().ID
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	h.observe(runtime.Gone)
	release()

	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Fatalf("a compaction whose claim lost its process answered %v, want ErrCompactProcessGone", err)
	}
	h.m.Wait()
	h.wantPrompts(ladderSends)

	h.relaunched()

	h.m.Wait()
	prompts := h.wantPrompts(ladderSends + 1)
	if prompts[ladderSends].DeliveryID != owed {
		t.Fatalf("the relaunched claim was sent %q, want the task it owed, %q", prompts[ladderSends].DeliveryID, owed)
	}
}

// A death the wake pacing parks the relaunch of leaves the claim exactly as the park found it:
// working, over the dead process it still records, at the generation the compaction was taken
// at. The park writes nothing of the claim at all, so the compaction is dropped where the death
// is read (compactionLostProcess) and the end of the compaction finds none to give back
// (ownsCompaction). Taken for a compaction that ran, the end would give the claim back idle and
// prompt a process that is gone, and the answer would promise its caller both.
func TestACompactionWhoseRelaunchWaitsItsTurnLeavesTheOwedTaskToThatTurn(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices, pacedDeps(wakeRate))
	owed := h.pending().ID
	dead := h.locator()
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	// A claim of the wave takes the turn the limiter had saved, so the relaunch this death
	// charges waits for the next one rather than running where it is raised.
	queueAhead(h, 1)
	h.observe(runtime.Gone)
	waiting := h.wantWaitingWake(WakeLaunch)
	release()

	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Fatalf("a compaction whose claim's relaunch waits its turn answered %v, want ErrCompactProcessGone", err)
	}
	h.m.Wait()
	h.wantState(StateWorking)
	if got := h.claim().Locator; got == nil || *got != dead {
		t.Fatalf("the claim records %+v, want the dead process the park kept, %+v", got, dead)
	}
	h.wantWakeDueAt(waiting)
	h.wantPrompts(ladderSends)
	if got := h.pending(); got.ID != owed || !got.ConfirmedAt.IsZero() {
		t.Fatalf("the claim holds %+v, want the task %s still owed and unconfirmed", got, owed)
	}

	h.advance(waiting.At.Sub(h.clock.Now()))
	h.relaunched()

	h.m.Wait()
	prompts := h.wantPrompts(ladderSends + 1)
	if prompts[ladderSends].DeliveryID != owed {
		t.Fatalf("the claim the wake's turn relaunched was sent %q, want the task it owed, %q", prompts[ladderSends].DeliveryID, owed)
	}
}

// What that same claim records once the launch's turn has come and the turn's own lifecycle
// recheck refused it: the refusal keeps the process the claim records and the wake is spent,
// so nothing waits over the claim and nothing will end the turn it is not in (runWake,
// relaunchRefused). The next report of that process raises a relaunch again, and until one
// does the claim stands stored working over a process that is gone.
//
// What that claim records of its process is the verdict that raised the relaunch, kept where
// every verdict is judged (Claim.ProcessGone, reportedProcess): state, the compaction in
// flight, the suspension held and the wake waiting all read as a claim genuinely in a turn
// reads, so this record is the whole of what the machine's own side has to tell the two apart,
// and a suspension that reaches such a claim lands where it arrives on it (holdSuspension).
// It is memory, so it is no answer for a recovery door: a restart forgets it, and both doors
// read the process itself at the moment of the request instead (ReadProcess, api's
// refuseWorkingClaim). What ends this window is a launch, raised by the next report of that
// process or by the fresh session that stops the claim and starts it again.
//
// This case was TestAParkedRelaunchRefusedAtItsTurnRecordsNothingThatTellsItFromATurn, which
// held that nothing of the claim told the two apart: that is the gap this round closes, so the
// case is rewritten to read the fact that closes it rather than kept beside it.
func TestAParkedRelaunchRefusedAtItsTurnRecordsThatItsProcessIsGone(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices, pacedDeps(wakeRate))
	dead := h.locator()
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)
	queueAhead(h, 1)
	h.observe(runtime.Gone)
	waiting := h.wantWaitingWake(WakeLaunch)
	release()
	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Fatalf("a compaction whose claim's relaunch waits its turn answered %v, want ErrCompactProcessGone", err)
	}
	h.m.Wait()

	// The store cannot answer the lifecycle recheck when the launch's turn comes, which is the
	// refusal that keeps the process and clears by itself (unansweredCheckLaunchStore).
	h.m.deps.Store = &unansweredCheckLaunchStore{memStore: h.store, failing: true}
	h.advance(waiting.At.Sub(h.clock.Now()))

	h.wantState(StateWorking)
	view := h.m.View()
	if view.WakeWaiting != nil {
		t.Fatalf("the claim names wake %+v, want none: the turn ran and its launch was refused", view.WakeWaiting)
	}
	if view.Compacting || view.SuspensionHeld {
		t.Fatalf("the claim reports Compacting %v and a suspension held %v, want neither", view.Compacting, view.SuspensionHeld)
	}
	if !view.ProcessGone {
		t.Fatal("the claim reports nothing of its process, want the gone verdict that raised the refused relaunch")
	}
	if got := view.Locator; got == nil || *got != dead {
		t.Fatalf("the claim records %+v, want the dead process the refusal kept, %+v", got, dead)
	}
}

// A false death during a compaction leaves the end of that compaction owing the claim what it owes
// a claim no death touched: the claim back as the compaction found it, over the same process at
// the same generation, and the task it owes sent once. The gone verdict drops the compaction with
// the process it ran over and keeps it on the machine (judge, compactionLostProcess,
// Machine.lostCompaction), and the pacing parks the death's relaunch, so the claim stands working
// over its process with no turn running. A running verdict then ends the death, recorded in one
// place (reportedProcess) and given back in one place (returnDroppedCompaction) whichever way it
// comes: the runtime's report while the relaunch still waits, which drops that relaunch (judge,
// dropOutlivedRelaunch), or a door's read after the relaunch's turn was refused (ReadProcess). The
// process ran on, so the compaction ran over a live session. Where its end comes after the
// verdict, Machine.Compact answers nil, as it answers a compaction no death touched. Where it came
// before, the end was fenced as no longer the claim's own and answered ErrCompactProcessGone
// (ownsCompaction), so compactEnded never ran, and the claim is given back at the verdict instead.
//
// The negative control is the running verdict not giving the compaction back (no call of
// returnDroppedCompaction in judge or ReadProcess): every row fails, the end answering
// ErrCompactProcessGone in the rows where it comes after the verdict, and in each the claim stays
// working with the owed task unprompted, since nothing hands a working claim its task
// (sendPending). The clears of the dropped compaction at a turn's start and end change nothing
// here (turnStarted, turnStartedWhileBusy, turnEnded): no turn runs.
func TestACompactionAFalseDeathDroppedGivesTheClaimBackAtTheRunningVerdict(t *testing.T) {
	verdicts := []struct {
		name string
		// find is the running verdict over the claim the gone report left working over kept,
		// the process it records, with its relaunch waiting as waiting.
		find func(t *testing.T, h *harness, waiting WakeWaiting, kept runtime.Locator)
	}{
		{"the runtime's report while the relaunch waits", func(t *testing.T, h *harness, _ WakeWaiting, _ runtime.Locator) {
			h.observe(runtime.Alive)
			if got := h.m.View().WakeWaiting; got != nil {
				t.Fatalf("premise: the claim names wake %+v after the report found its process running, want none: the report drops the death's relaunch", got)
			}
		}},
		{"a door's read after a refused relaunch", func(t *testing.T, h *harness, waiting WakeWaiting, kept runtime.Locator) {
			refuseParkedRelaunch(t, h, waiting, kept)
			readRunning(t, h)
		}},
	}
	for _, end := range []struct {
		name  string
		after bool
	}{
		{"the end after the running verdict", true},
		{"the end before the running verdict", false},
	} {
		for _, verdict := range verdicts {
			t.Run(end.name+", "+verdict.name, func(t *testing.T) {
				notices := 0
				h := ladderStuck(t, &notices, pacedDeps(wakeRate))
				owed := h.pending().ID
				release, compacted := h.compactHeld()
				kept, generation, started := h.locator(), h.generation(), h.starts(h.token)

				// A claim of the wave takes the turn the limiter had saved, so the relaunch this
				// death charges waits for the next one rather than running where it is raised.
				queueAhead(h, 1)
				h.observe(runtime.Gone)
				waiting := h.wantWaitingWake(WakeLaunch)
				if got := h.claim(); got.State != StateWorking || got.Locator == nil || *got.Locator != kept {
					t.Fatalf("premise: after the gone report the claim is %s over %+v, want it working over the process the park kept, %+v",
						got.State, got.Locator, kept)
				}
				h.wantPrompts(ladderSends)

				if !end.after {
					release()
					if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
						t.Fatalf("premise: the compaction that ended before the running verdict answered %v, want ErrCompactProcessGone", err)
					}
					h.m.Wait()
				}
				verdict.find(t, h, waiting, kept)
				if end.after {
					release()
					if err := <-compacted; err != nil {
						t.Errorf("the compaction that ended after the running verdict answered %v, want nil: it ran over a live session", err)
					}
				}
				h.m.Wait()

				if got := h.state(); got != StateIdle {
					t.Errorf("the claim is %s, want it given back idle, as the compaction found it", got)
				}
				if got := h.claim().Locator; got == nil || *got != kept {
					t.Errorf("the claim records %+v, want the process the running verdict found, %+v", got, kept)
				}
				if got := h.generation(); got != generation {
					t.Errorf("the claim is at generation %d, want %d: nothing relaunched it", got, generation)
				}
				if got := h.starts(h.token); got != started {
					t.Errorf("the runtime was asked to start the claim %d times, want the %d before the gone report", got, started)
				}
				if prompts := h.prompts(); len(prompts) != ladderSends+1 {
					t.Errorf("prompts sent = %d, want %d: the task the claim owes sent once more", len(prompts), ladderSends+1)
				} else if got := prompts[ladderSends].DeliveryID; got != owed {
					t.Errorf("the claim given back was sent %q, want the task it owed, %q", got, owed)
				}
			})
		}
	}
}

// A kept end is given back at a verdict of alive alone: a process alive at a stale address is one
// repoint relaunches, and the task the compaction's end owes waits for that relaunch rather than
// going to the process it replaces (returnDroppedCompaction, judge, repoint). The false death
// drops the compaction and the pacing parks its relaunch, the compaction's end comes while the
// compaction is dropped and is kept on it, and the runtime's next report finds the process alive
// at a stale address: that report drops the death's relaunch and raises repoint's, which the
// pacing parks too, and the claim is sent nothing. The kept end stays until that relaunch lets the
// process go (letGo), and the relaunched agent's ready sends the owed task once.
//
// The negative control is the give-back made at every running verdict (returnDroppedCompaction
// without its runtime.Alive guard on a kept end): the stale address report gives the claim back
// and prompts the process the parked relaunch replaces, so the claim is sent the task before the
// relaunch.
func TestACompactionEndKeptOverAStaleAddressWaitsForTheRelaunchsReady(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices, pacedDeps(wakeRate))
	owed := h.pending().ID
	release, compacted := h.compactHeld()

	// A claim of the wave takes the turn the limiter had saved, so the relaunch this death
	// charges waits for the next one rather than running where it is raised.
	queueAhead(h, 1)
	h.observe(runtime.Gone)
	h.wantWaitingWake(WakeLaunch)
	release()
	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Fatalf("premise: the compaction that ended while its process was taken for dead answered %v, want ErrCompactProcessGone", err)
	}
	h.m.Wait()
	h.wantPrompts(ladderSends)

	h.observe(runtime.StaleAddress)
	waiting := h.wantWaitingWake(WakeLaunch)
	h.m.Wait()
	h.wantPrompts(ladderSends)
	if got := h.state(); got != StateWorking {
		t.Fatalf("the claim is %s after the stale address report, want it working until the relaunch lets its process go", got)
	}

	h.advance(waiting.At.Sub(h.clock.Now()))
	h.wantState(StateLaunching)
	h.connect()
	h.register()
	h.m.Wait()
	h.wantPrompts(ladderSends)
	h.ready()
	h.m.Wait()
	prompts := h.wantPrompts(ladderSends + 1)
	if got := prompts[ladderSends].DeliveryID; got != owed {
		t.Errorf("the relaunched claim was sent %q at its ready, want the task it owed, %q", got, owed)
	}
}

// A compaction a false death dropped whose end is still to come is put back in flight at the
// runtime's report of its process alive at a stale address, as at a report of it alive: the
// process runs on until the relaunch that replaces it lets it go, so the compaction runs over a
// live session and its end is the claim's own again (returnDroppedCompaction, ownsCompaction). The
// false death drops the compaction and the pacing parks its relaunch, and the report at the stale
// address then drops the death's relaunch, puts the compaction back and raises repoint's
// relaunch, which the pacing parks too (judge, repoint). The compaction's end then answers nil and
// gives the claim back idle, as the compaction found it (compactEnded), and the task that end owes
// waits for the relaunch rather than going to the process at the stale address (sendPending's
// launchWaits): the relaunched agent's ready sends it once.
//
// The negative control is returnDroppedCompaction putting a compaction whose end is still to come
// back at runtime.Alive alone: the stale address report leaves the compaction dropped, so the
// claim reports none, and its end answers ErrCompactProcessGone and leaves the claim working.
func TestAStaleAddressReportRestoresAnUnendedCompactionAFalseDeathDroppedAndHoldsItsTaskForTheRelaunch(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices, pacedDeps(wakeRate))
	owed := h.pending().ID
	release, compacted := h.compactHeld()

	// A claim of the wave takes the turn the limiter had saved, so the relaunch this death
	// charges waits for the next one rather than running where it is raised.
	queueAhead(h, 1)
	h.observe(runtime.Gone)
	h.wantWaitingWake(WakeLaunch)
	h.wantPrompts(ladderSends)

	h.observe(runtime.StaleAddress)
	waiting := h.wantWaitingWake(WakeLaunch)
	if !h.m.View().Compacting {
		t.Error("after the stale address report the claim reports no compaction, want the one the false death dropped back in flight")
	}
	h.wantPrompts(ladderSends)

	release()
	if err := <-compacted; err != nil {
		t.Errorf("the compaction that ended after the stale address report answered %v, want nil: it ran over a live session", err)
	}
	h.m.Wait()
	h.wantState(StateIdle)
	h.wantWakeDueAt(waiting)
	h.wantPrompts(ladderSends)

	h.advance(waiting.At.Sub(h.clock.Now()))
	h.wantState(StateLaunching)
	h.connect()
	h.register()
	h.m.Wait()
	h.wantPrompts(ladderSends)
	h.ready()
	h.m.Wait()
	prompts := h.wantPrompts(ladderSends + 1)
	if got := prompts[ladderSends].DeliveryID; got != owed {
		t.Errorf("the relaunched claim was sent %q at its ready, want the task it owed, %q", got, owed)
	}
}

// A door's read that finds the process alive at a stale address leaves a compaction a false death
// dropped where it is, though its end is still to come: the read makes no repoint, so no relaunch
// follows it, and a compaction put back there would give the claim back at its end and prompt the
// process at the stale address, whose addresses may never reach the daemon again (repoint). The
// false death drops the compaction and the pacing parks its relaunch, whose turn the lifecycle
// recheck refuses, so the claim stands working over its process with no wake left (runWake,
// relaunchRefused), and a door's read then finds the process at a stale address (ReadProcess). The
// compaction's end, which comes after that read, is no longer the claim's own: it answers
// ErrCompactProcessGone and is kept on the dropped compaction (Machine.fence, compacting.ended),
// and the claim stays working and is sent nothing. The sweep's report of the stale address raises
// repoint's relaunch, and the relaunched agent's ready sends the owed task once.
//
// The negative control is ReadProcess calling returnDroppedCompaction without its runtime.Alive
// guard: the read puts the compaction back at the stale address, so its end is the claim's own
// again, answers nil, gives the claim back idle and prompts the process at the stale address, and
// prompts sent is ladderSends+1 before any relaunch.
func TestADoorsReadAtAStaleAddressLeavesTheCompactionAFalseDeathDroppedToTheRelaunch(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices, pacedDeps(wakeRate))
	owed := h.pending().ID
	release, compacted := h.compactHeld()
	kept := h.locator()

	// A claim of the wave takes the turn the limiter had saved, so the relaunch this death
	// charges waits for the next one rather than running where it is raised.
	queueAhead(h, 1)
	h.observe(runtime.Gone)
	refuseParkedRelaunch(t, h, h.wantWaitingWake(WakeLaunch), kept)

	h.rt.ScriptProbe(fake.ProbeResult{Kind: runtime.StaleAddress})
	if got := h.m.ReadProcess(h.ctx); got != ProcessRuns {
		t.Fatalf("premise: the read of the process at a stale address answered %q, want %q", got, ProcessRuns)
	}
	release()
	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Errorf("the compaction that ended after a read at a stale address answered %v, want ErrCompactProcessGone: no relaunch followed the read", err)
	}
	h.m.Wait()
	if got := h.state(); got != StateWorking {
		t.Errorf("the claim is %s after the compaction's end, want it working until a relaunch lets its process go", got)
	}
	h.wantPrompts(ladderSends)

	h.observe(runtime.StaleAddress)
	waiting := h.wantWaitingWake(WakeLaunch)
	h.m.Wait()
	h.wantPrompts(ladderSends)

	h.advance(waiting.At.Sub(h.clock.Now()))
	h.wantState(StateLaunching)
	h.connect()
	h.register()
	h.m.Wait()
	h.wantPrompts(ladderSends)
	h.ready()
	h.m.Wait()
	prompts := h.wantPrompts(ladderSends + 1)
	if got := prompts[ladderSends].DeliveryID; got != owed {
		t.Errorf("the relaunched claim was sent %q at its ready, want the task it owed, %q", got, owed)
	}
}

// refuseParkedRelaunch runs the turn of the parked relaunch waiting with the store unable to
// answer its lifecycle recheck, so the relaunch is refused and the claim keeps kept, its process,
// stored working with no wake left (runWake, relaunchRefused).
func refuseParkedRelaunch(t *testing.T, h *harness, waiting WakeWaiting, kept runtime.Locator) {
	t.Helper()
	store := &unansweredCheckLaunchStore{memStore: h.store, failing: true}
	h.m.deps.Store = store
	h.advance(waiting.At.Sub(h.clock.Now()))
	store.failing = false
	if view := h.m.View(); view.State != StateWorking || view.Locator == nil || *view.Locator != kept || view.WakeWaiting != nil {
		t.Fatalf("premise: after the refused relaunch the claim is %s over %+v naming wake %+v, want it working over %+v naming none",
			view.State, view.Locator, view.WakeWaiting, kept)
	}
}

// A turn that ends between a false death and the running verdict takes the claim out of working,
// so it clears the compaction the false death dropped (turnEnded, Machine.lostCompaction): that
// compaction no longer explains any working, and the turn's end has given the claim back itself.
// A turn starts under the held compaction and is marked on it (turnStartedWhileBusy,
// compacting.inTurn), the gone report drops the compaction with that mark and the pacing parks the
// death's relaunch, and the turn's end idles the claim. The runtime's report that the process runs
// then drops the relaunch and finds no compaction to give back (judge, returnDroppedCompaction),
// so the idle claim reports no compaction, and the compaction's end is no longer the claim's own
// and answers ErrCompactProcessGone.
//
// The negative control is turnEnded without its clear of Machine.lostCompaction: the running
// verdict puts the compaction back in flight over the idle claim, and its end meets the idle
// claim's ignore of it (onCompactEnded) and answers nil, so the idle claim goes on reporting itself
// compacted after the compaction is over.
func TestATurnThatEndsAfterAFalseDeathDuringACompactionLeavesTheRunningVerdictNoCompaction(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices, pacedDeps(wakeRate))
	release, compacted := h.compactHeld()
	h.must(StreamTurnStart{Claim: h.token})

	// A claim of the wave takes the turn the limiter had saved, so the relaunch this death
	// charges waits for the next one rather than running where it is raised.
	queueAhead(h, 1)
	h.observe(runtime.Gone)
	h.wantWaitingWake(WakeLaunch)
	h.mustQuiet(StreamTurnEnd{Claim: h.token})
	h.wantState(StateIdle)

	h.observe(runtime.Alive)
	if view := h.m.View(); view.WakeWaiting != nil || view.Compacting {
		t.Errorf("after the running verdict the claim names wake %+v and reports Compacting %v, want no wake and no compaction: the turn's end cleared the dropped one",
			view.WakeWaiting, view.Compacting)
	}
	release()
	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Errorf("the compaction's end answered %v, want ErrCompactProcessGone: the claim holds no compaction", err)
	}
	h.m.Wait()
	if view := h.m.View(); view.State != StateIdle || view.Compacting {
		t.Errorf("after the compaction's end the claim is %s and reports Compacting %v, want it idle and not compacting", view.State, view.Compacting)
	}
}

// A running verdict gives the claim back from the compaction a false death dropped in the state
// the compaction took it from, ready or idle (compacting.back), whichever path brings that
// verdict: the runtime's report while the death's relaunch waits (onObservation, observe), the
// probe of a closed connection (onClosed, closed) and the retry of an uncertain probe
// (onProbeTimer, reprobe), the last two once the relaunch was refused at its turn, since a probe
// asks nothing while a launch waits (probe). Each row's decision ends the claim in a state its row
// names (Machine.handle), so the rows name ready and idle among their ends. The compaction's end
// came while the compaction was dropped and was kept on it (Machine.fence, compacting.ended), so
// the verdict gives the claim back with that end, and the task handed to the claim while it was
// compacting is sent (returnDroppedCompaction, compactionOver).
//
// The negative control is the rows without the ends this gives them (ready on onObservation's,
// ready and idle on onClosed's and onProbeTimer's): every row but the runtime's report over an
// idle claim fails with errOutsideRow, answered by the decision or logged by the timer's.
func TestARunningVerdictGivesTheClaimBackFromACompactionAFalseDeathDroppedThroughEveryRow(t *testing.T) {
	verdicts := []struct {
		name string
		// find brings the running verdict over the claim the gone report left working over kept,
		// with its relaunch waiting as waiting, and answers the fault the verdict's decision
		// answered or logged.
		find func(t *testing.T, h *harness, waiting WakeWaiting, kept runtime.Locator) error
	}{
		{"the runtime's report while the relaunch waits", func(t *testing.T, h *harness, _ WakeWaiting, kept runtime.Locator) error {
			return h.handle(RuntimeObservation{Observation: runtime.Observation{Locator: kept, Kind: runtime.Alive, At: h.clock.Now()}})
		}},
		{"a closed connection's probe", func(t *testing.T, h *harness, waiting WakeWaiting, kept runtime.Locator) error {
			refuseParkedRelaunch(t, h, waiting, kept)
			h.rt.ScriptProbe(fake.ProbeResult{Kind: runtime.Alive})
			return h.handle(StreamClosed{Claim: h.token})
		}},
		{"an uncertain probe's retry", func(t *testing.T, h *harness, waiting WakeWaiting, kept runtime.Locator) error {
			refuseParkedRelaunch(t, h, waiting, kept)
			h.rt.ScriptProbe(fake.ProbeResult{Kind: runtime.Uncertain}, fake.ProbeResult{Kind: runtime.Alive})
			if err := h.handle(StreamClosed{Claim: h.token}); err != nil {
				t.Fatalf("premise: the closed connection's uncertain probe answered %v", err)
			}
			if got := h.state(); got != StateWorking {
				t.Fatalf("premise: after the uncertain probe the claim is %s, want it still working", got)
			}
			h.advance(testProbe)
			// A timer's decision answers no caller: its fault is logged (fire).
			if lines := h.logs.lines(errOutsideRow.Error()); len(lines) != 0 {
				return fmt.Errorf("the probe timer's decision logged %v", lines)
			}
			return nil
		}},
	}
	for _, back := range []ClaimState{StateReady, StateIdle} {
		for _, verdict := range verdicts {
			t.Run(string(back)+", "+verdict.name, func(t *testing.T) {
				h := pacedHarness(t, wakeRate)
				h.reach(back)
				release, compacted := h.compactHeld()
				h.must(RequestDeliver{Claim: h.token, Task: "A task handed over while the session is compacted.", ID: "handed"})
				owed, kept, generation := h.pending().ID, h.locator(), h.generation()

				h.observe(runtime.Gone)
				waiting := h.wantWaitingWake(WakeLaunch)
				release()
				if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
					t.Fatalf("premise: the compaction that ended while its process was taken for dead answered %v, want ErrCompactProcessGone", err)
				}
				h.m.Wait()
				sent := len(h.prompts())

				if err := verdict.find(t, h, waiting, kept); err != nil {
					t.Fatalf("the running verdict answered %v, want nil: its row ends the claim %s", err, back)
				}
				h.m.Wait()

				if view := h.m.View(); view.State != back || view.Compacting || view.Locator == nil || *view.Locator != kept {
					t.Errorf("the claim is %s over %+v reporting Compacting %v, want it given back %s over %+v, as the compaction found it",
						view.State, view.Locator, view.Compacting, back, kept)
				}
				if got := h.generation(); got != generation {
					t.Errorf("the claim is at generation %d, want %d: nothing relaunched it", got, generation)
				}
				if prompts := h.prompts()[sent:]; len(prompts) != 1 || prompts[0].DeliveryID != owed {
					t.Errorf("the claim given back was sent %+v, want one prompt of the task it was handed, %q", prompts, owed)
				}
			})
		}
	}
}

// A displacement the pacing parks the relaunch of is the same loss: the process the compaction
// ran over is gone, however the daemon recovers the claim, so its end gives the claim back
// nothing and the owed task waits for the wake's turn. The drop is made where the runtime's
// verdict is read, before a death is told from a displacement (judge), so both judgements carry
// it; made in the death alone, a displaced claim would report itself compacted until that turn,
// and the compaction's end would prompt the process the replacement ended.
func TestACompactionWhoseDisplacedRelaunchWaitsItsTurnLeavesTheOwedTaskToThatTurn(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices, pacedDeps(wakeRate))
	owed := h.pending().ID
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	// A claim of the wave takes the turn the limiter had saved, so the relaunch this
	// displacement raises waits for the next one rather than running where it is raised.
	queueAhead(h, 1)
	h.observeDisplaced(runtime.Gone)
	waiting := h.wantWaitingWake(WakeLaunch)
	release()

	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Fatalf("a compaction whose displaced claim's relaunch waits its turn answered %v, want ErrCompactProcessGone", err)
	}
	h.m.Wait()
	if h.m.View().Claim.Compacting {
		t.Fatal("the claim still reports itself being compacted, want the compaction dropped with the process it ran over")
	}
	h.wantWakeDueAt(waiting)
	h.wantPrompts(ladderSends)
	if got := h.pending(); got.ID != owed || !got.ConfirmedAt.IsZero() {
		t.Fatalf("the claim holds %+v, want the task %s still owed and unconfirmed", got, owed)
	}

	h.advance(waiting.At.Sub(h.clock.Now()))
	h.relaunched()

	h.m.Wait()
	prompts := h.wantPrompts(ladderSends + 1)
	if prompts[ladderSends].DeliveryID != owed {
		t.Fatalf("the claim the wake's turn relaunched was sent %q, want the task it owed, %q", prompts[ladderSends].DeliveryID, owed)
	}
}

// A process found alive at a stale address is replaced rather than lost (repoint), and the wake
// pacing can park that replacement over a session being compacted. The compaction ran on a
// process that is still running, so it is the claim's own to the end: the claim is given back,
// its run of provider-error turns starts again, and the answer is the compaction's own. What
// waits is the owed task, which goes at the turn of the launch parked over the process a send
// would reach (sendPending), not into a process that turn is about to replace.
//
// Read as a lost process — which a parked launch alone says nothing about — the caller would be
// told its compaction failed for a compaction that ran, the claim would be left working with
// its run of provider errors still at providerErrorRunTold, and the notice, which goes only as the
// run reaches that count, could never go a second time.
func TestACompactionUnderAParkedRepointGivesTheClaimBackAndLeavesTheTaskToThatTurn(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices, pacedDeps(wakeRate))
	owed := h.pending().ID
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	// A claim of the wave takes the turn the limiter had saved, so the relaunch the stale
	// address raises waits for the next one rather than running where it is raised.
	queueAhead(h, 1)
	h.observe(runtime.StaleAddress)
	waiting := h.wantWaitingWake(WakeLaunch)
	release()

	if err := <-compacted; err != nil {
		t.Fatalf("a compaction under a parked repoint answered %v, want the claim given back", err)
	}
	h.m.Wait()
	h.wantState(StateIdle)
	if got := h.claim().ProviderErrorRun; got != 0 {
		t.Fatalf("the run of provider errors is %d after the compaction, want 0", got)
	}
	if got := h.store.load(h.token).ProviderErrorRun; got != 0 {
		t.Fatalf("the stored run of provider errors is %d after the compaction, want 0", got)
	}
	h.wantWakeDueAt(waiting)
	h.wantPrompts(ladderSends)
	if got := h.pending(); got.ID != owed || !got.ConfirmedAt.IsZero() {
		t.Fatalf("the claim holds %+v, want the task %s still owed and unconfirmed", got, owed)
	}

	h.advance(waiting.At.Sub(h.clock.Now()))
	h.relaunched()

	h.m.Wait()
	prompts := h.wantPrompts(ladderSends + 1)
	if prompts[ladderSends].DeliveryID != owed {
		t.Fatalf("the claim the wake's turn relaunched was sent %q, want the task it owed, %q", prompts[ladderSends].DeliveryID, owed)
	}
}

// A compaction asked for while a launch already waits its turn over the claim's process is a
// take that did not happen: that launch lets the process go at its turn, so nothing is asked of
// its session, nothing is written and nothing is sent. The claim is left exactly where the
// request found it — idle, holding the task it owes, its run of provider errors still at the
// notice — and its caller answers the one failure it is (api's compact, 409 COMPACTION_FAILED).
func TestACompactionAskedOverALaunchWaitingItsTurnIsNotTaken(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices, pacedDeps(wakeRate))
	owed := h.pending().ID
	stale := h.locator()
	queueAhead(h, 1)
	h.observe(runtime.StaleAddress)
	waiting := h.wantWaitingWake(WakeLaunch)

	err := h.m.Compact(h.ctx, testCompactInstructions)

	if !errors.Is(err, ErrCompactNotTaken) {
		t.Fatalf("a compaction asked over a launch waiting its turn answered %v, want ErrCompactNotTaken", err)
	}
	h.m.Wait()
	if asked := h.conn.Compactions(); len(asked) != 0 {
		t.Fatalf("Oh My Pi was asked %+v, want nothing: the claim was never taken", asked)
	}
	h.wantState(StateIdle)
	if got := h.store.load(h.token).State; got != StateIdle {
		t.Fatalf("the stored claim is %s, want the idle the request found", got)
	}
	if h.m.View().Claim.Compacting {
		t.Fatal("the claim reports itself being compacted, want no compaction: the take did not happen")
	}
	if got := h.claim().Locator; got == nil || *got != stale {
		t.Fatalf("the claim records %+v, want the process the parked launch replaces, %+v", got, stale)
	}
	h.wantWakeDueAt(waiting)
	h.wantPrompts(ladderSends)
	if got := h.pending(); got.ID != owed || !got.ConfirmedAt.IsZero() {
		t.Fatalf("the claim holds %+v, want the task %s still owed and unconfirmed", got, owed)
	}
	if got := h.claim().ProviderErrorRun; got != providerErrorRunTold {
		t.Fatalf("the run of provider errors is %d, want the %d it carried: nothing was compacted", got, providerErrorRunTold)
	}
}

// A death that spends the claim's last launch leaves it failed, and a failed claim relaunches of
// no accord of its own: an operator's retry is what starts it again. The end of the compaction
// finds a claim with no compaction recorded, which it must give nothing back — taken for a
// compaction that ran it would idle the failed claim and prompt the process the death ended.
func TestACompactionWhoseClaimItsDeathFailedGivesItBackNothing(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices, func(d *Deps) { d.Limits.LaunchFailures = 1 })
	owed := h.pending().ID
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	h.observe(runtime.Gone)
	h.wantState(StateFailed)
	release()

	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Fatalf("a compaction whose claim its death failed answered %v, want ErrCompactProcessGone", err)
	}
	h.m.Wait()
	h.wantState(StateFailed)
	if got := h.store.load(h.token).State; got != StateFailed {
		t.Fatalf("the stored claim is %s, want the failed its death left", got)
	}
	h.wantPrompts(ladderSends)
	if got := h.pending(); got.ID != owed || !got.ConfirmedAt.IsZero() {
		t.Fatalf("the claim holds %+v, want the task %s still owed and unconfirmed", got, owed)
	}
}

// An operator's suspension that arrives under the compaction is held for its end, and its stop
// timeout is what ends the wait when the compaction outlasts it: the process is stopped and the
// claim suspended, which only the operator's resume starts again. The end of the compaction
// finds a claim with no compaction recorded, which it must give nothing back — taken for a
// compaction that ran it would idle the suspended claim and prompt the process the stop ended.
func TestACompactionAHeldSuspensionStoppedGivesTheClaimBackNothing(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)
	owed := h.pending().ID
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	held := RequestSuspend{Claim: h.token, By: SuspendedByOperator, Reason: "the operator is draining the daemon"}
	if err := h.handle(held); !errors.Is(err, ErrSuspendHeld) {
		t.Fatalf("the suspension answered %v, want it held for the compaction's end", err)
	}
	h.advance(testStop)
	h.wantState(StateSuspended)
	release()

	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Fatalf("a compaction a held suspension's deadline stopped answered %v, want ErrCompactProcessGone", err)
	}
	h.m.Wait()
	h.wantState(StateSuspended)
	if got := h.claim().SuspendedBy; got != SuspendedByOperator {
		t.Fatalf("the claim is suspended by %q, want the operator whose stop ended it", got)
	}
	h.wantPrompts(ladderSends)
	if got := h.pending(); got.ID != owed || !got.ConfirmedAt.IsZero() {
		t.Fatalf("the claim holds %+v, want the task %s still owed and unconfirmed", got, owed)
	}
}

// An operator's suspension that arrives under the compaction and lands at its end leaves the
// claim suspended with its process stopped and the task it owes unsent, so the compaction
// answers what became of the claim rather than nil: nil is the claim back and its task gone
// again, which its caller reports as a recovery that worked (ErrCompactSuspended, api's
// CompactResponse). Only the operator's resume starts such a claim again, and the task goes
// then.
func TestACompactionAHeldSuspensionEndsSaysTheClaimWasNotGivenBack(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)
	owed := h.pending().ID
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	held := RequestSuspend{Claim: h.token, By: SuspendedByOperator, Reason: "the operator is draining the daemon"}
	if err := h.handle(held); !errors.Is(err, ErrSuspendHeld) {
		t.Fatalf("the suspension answered %v, want it held for the compaction's end", err)
	}
	release()

	if err := <-compacted; !errors.Is(err, ErrCompactSuspended) {
		t.Fatalf("a compaction whose end ran the held suspension answered %v, want ErrCompactSuspended", err)
	}
	h.m.Wait()
	h.wantState(StateSuspended)
	if got := h.claim().SuspendedBy; got != SuspendedByOperator {
		t.Fatalf("the claim is suspended by %q, want the operator whose hold ended the compaction", got)
	}
	h.wantPrompts(ladderSends)
	if got := h.pending(); got.ID != owed || !got.ConfirmedAt.IsZero() {
		t.Fatalf("the claim holds %+v, want the task %s still owed and unconfirmed", got, owed)
	}
}

// A turn Oh My Pi started under the compaction keeps the claim working at the compaction's end,
// and a suspension held meanwhile runs at that turn's end instead (turnEnded). The claim is
// back on neither its agent nor its task — the hold stops it when the turn is over — so the
// compaction says so as the end that runs the hold itself does: the two endings differ in when
// the stop lands and in nothing the answer may promise.
func TestACompactionThatEndsInATurnUnderAHeldSuspensionSaysTheClaimWasNotGivenBack(t *testing.T) {
	notices := 0
	h := ladderStuck(t, &notices)
	owed := h.pending().ID
	release := h.conn.HoldCompact()
	compacted := make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	h.must(StreamTurnStart{Claim: h.token})
	held := RequestSuspend{Claim: h.token, By: SuspendedByOperator, Reason: "the operator is draining the daemon"}
	if err := h.handle(held); !errors.Is(err, ErrSuspendHeld) {
		t.Fatalf("the suspension answered %v, want it held for the turn's end", err)
	}
	release()

	if err := <-compacted; !errors.Is(err, ErrCompactSuspended) {
		t.Fatalf("a compaction that ended in a turn under a held suspension answered %v, want ErrCompactSuspended", err)
	}
	h.m.Wait()
	h.wantState(StateWorking)
	if got := h.claim(); !got.SuspensionHeld || got.Compacting {
		t.Fatalf("the claim holds %v and reports Compacting %v, want the hold kept for the turn's end and the compaction over",
			got.SuspensionHeld, got.Compacting)
	}
	h.wantPrompts(ladderSends)
	if got := h.pending(); got.ID != owed || !got.ConfirmedAt.IsZero() {
		t.Fatalf("the claim holds %+v, want the task %s still owed and unconfirmed", got, owed)
	}

	// The turn's end is where that hold lands, and the claim is suspended with the task still
	// owed: what the compaction answered is what became of it.
	h.mustQuiet(StreamTurnEnd{Claim: h.token})

	h.wantState(StateSuspended)
	h.wantPrompts(ladderSends)
}

// A compaction asked for over a claim a suspension is already held over is taken for nothing:
// the hold's end stops the process more often than not, so the ten minutes of a model reading
// the transcript would be spent on a session that is about to go, and the compaction's own end
// would hand the claim to that hold rather than back to its agent. The claim is left exactly
// where the request found it, which here is ready with the operator's hold intact — a
// ready-time stop the runtime refused, waiting on its retry at the probe interval.
//
// It is refused in that state, as every other action refuses a held claim, so the api door
// answers the hold once for both recoveries rather than writing a second sentence of its own
// (RefusedError, api's refuseState and refuseHeldSuspension).
func TestACompactionOfAClaimASuspensionIsHeldOverIsNotTaken(t *testing.T) {
	h := newHarness(t)
	suspendedBy(h, SuspendedByDaemon)
	h.must(RequestRuleResume{Claim: testToken, Reason: "it owns its issue's phase"})
	if err := h.handle(RequestSuspend{Claim: testToken, Reason: "the operator suspended it", By: SuspendedByOperator}); !errors.Is(err, ErrSuspendHeld) {
		t.Fatalf("operator suspend during launch = %v, want ErrSuspendHeld", err)
	}
	h.connect()
	h.register()
	h.rt.FailSuspend(errors.New("the runtime refused the stop"))
	if err := h.handle(RequestReady{Claim: testToken, Generation: h.generation(), Session: session}); err == nil {
		t.Fatal("ready with a failed operator suspend succeeded, want the runtime failure")
	}
	if got := h.claim(); got.State != StateReady || !got.SuspensionHeld {
		t.Fatalf("after the failed ready-time stop %+v, want ready with the operator hold intact", got)
	}
	h.rt.FailSuspend(nil)

	err := h.m.Compact(h.ctx, testCompactInstructions)

	var refused *RefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("a compaction of a claim a suspension is held over answered %v, want a *RefusedError", err)
	}
	if refused.State != StateReady {
		t.Fatalf("the refusal names state %s, want %s: the state the hold found the claim in",
			refused.State, StateReady)
	}
	if errors.Is(err, ErrCompactNotTaken) {
		t.Fatalf("the refusal answers %v, want no ErrCompactNotTaken: a held claim is refused in its state", err)
	}
	h.m.Wait()
	if asked := h.conn.Compactions(); len(asked) != 0 {
		t.Fatalf("Oh My Pi was asked %+v, want nothing: the claim was never taken", asked)
	}
	h.wantState(StateReady)
	if got := h.claim(); !got.SuspensionHeld || got.SuspensionHeldBy != SuspendedByOperator || got.Compacting {
		t.Fatalf("the refused claim holds %v by %q and reports Compacting %v, want the operator's hold and no compaction",
			got.SuspensionHeld, got.SuspensionHeldBy, got.Compacting)
	}

	// The hold's own retry is what the claim was left waiting for, and it lands.
	h.advance(testProbe)

	h.wantState(StateSuspended)
}

// restartedMidCompaction is the daemon that stopped while one of its claims was being compacted,
// and the one its operator started again: the claim is taken, Oh My Pi is still writing the
// summary (the compaction is held and never let go), and a new machine is built over the store
// as a restart builds one.
//
// What the new machine has of the compaction is nothing. It is memory only (compacting), the
// claim records only the working the take wrote (compactStart), and the shim carries no event of
// a compaction either: Oh My Pi answers the `handoff` request, and that answer goes to the
// connection of the daemon that asked (shimwire.Handoff). So the restored claim is the shape
// every other restored working claim is, and its recovery is that shape's: the daemon asks the
// agent whether the turn an earlier daemon saw start is still running (askTurnOver).
//
// The machine the stop left is dropped where it stands, as a stopped daemon's machines are. Its
// Compact waits on the held connection until the harness's context ends with the test.
func restartedMidCompaction(t *testing.T) *harness {
	t.Helper()
	notices := 0
	h := ladderStuck(t, &notices)
	h.conn.HoldCompact()
	stopped := h.m
	go func() { _ = stopped.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(t, h)

	h.restart()

	if got := h.store.load(h.token).State; got != StateWorking {
		t.Fatalf("the restarted daemon reads the claim as %s, want the working the take wrote", got)
	}
	if h.m.View().Claim.Compacting {
		t.Fatal("the restored claim reports itself being compacted, want nothing of the compaction: it was the stopped daemon's memory")
	}
	return h
}

// A daemon that restarts while one of its sessions is being compacted asks that session's agent
// whether the turn an earlier daemon saw start is still running, and the agent answers that one
// is. Nothing is sent into it: the claim stays working and the task it owes waits, exactly as it
// waits for any turn this daemon did not see begin, and the end of that turn gives the claim
// back and sends it.
func TestARestartWhileASessionIsBeingCompactedSendsNothingWhileItsAgentIsInATurn(t *testing.T) {
	h := restartedMidCompaction(t)
	owed := h.pending().ID
	h.conn.SetStreaming(true)

	h.connect()

	h.wantState(StateWorking)
	h.wantPrompts(ladderSends)
	if got := h.pending(); got.ID != owed || !got.ConfirmedAt.IsZero() {
		t.Fatalf("the claim holds %+v, want the task %s still owed and unconfirmed", got, owed)
	}

	// Oh My Pi is done and the turn the agent reported ends.
	h.mustQuiet(StreamTurnEnd{Claim: h.token})

	h.wantState(StateIdle)
	wantOwedSentNext(t, h, owed)
}

// wantOwedSentNext is the check that the next send after the restart's ladder carries owed, the
// task the restored claim owes.
func wantOwedSentNext(t *testing.T, h *harness, owed string) {
	t.Helper()
	prompts := h.wantPrompts(ladderSends + 1)
	if prompts[ladderSends].DeliveryID != owed {
		t.Fatalf("the send after the restart carried %q, want the task the claim owed, %q", prompts[ladderSends].DeliveryID, owed)
	}
}

// The same restart, and the agent answers that no turn is running — the answer the question gets
// while Oh My Pi is still writing the handoff document, since a handoff is not a turn of the
// agent and the daemon has no second word to ask about one. The restarted daemon ends the turn it
// was asking about and the owed task goes, into a session that may still be handing off.
//
// That is the recovery compactStart states and the only one a restart can make: no store and no
// frame tells the new daemon a compaction is in flight (restartedMidCompaction), so the agent's
// own answer is the whole of what it has to go on, and a daemon that distrusted that answer
// would hold the claim working with nothing left to end it — the stuck worker this issue is
// about. What the recovery must not do is lose the task, and it does not: the task stays
// pending and unconfirmed under the id it was sent as, so the turn Oh My Pi starts for that
// prompt once the handoff is over confirms it, and a prompt that starts no turn is sent again by
// the sweep that follows (observe).
func TestARestartWhileASessionIsBeingCompactedSendsTheOwedTaskWhenItsAgentSaysNoTurnIsRunning(t *testing.T) {
	h := restartedMidCompaction(t)
	owed := h.pending().ID
	h.conn.SetStreaming(false)

	h.connect()

	h.wantState(StateIdle)
	wantOwedSentNext(t, h, owed)
	if got := h.pending(); got.ID != owed || !got.ConfirmedAt.IsZero() {
		t.Fatalf("the claim holds %+v, want the task %s kept unconfirmed until a turn of it starts", got, owed)
	}
}

// The same restart, and the agent does not answer the question: its get_state fails, so the
// restored claim stays working with the question armed. Then a turn starts that names no delivery
// — an Envoy follow-up, or the turn of the task's prompt that Oh My Pi parked, which start alike —
// and ends. The task stays pending and unconfirmed through the turn, and the turn's end sends it.
// The row guards `m.askFirst = false` in turnStartedWhileBusy: without it the start confirms the
// task, the end retires it as served, and no prompt after the restart carries it.
func TestARestartWhileASessionIsBeingCompactedKeepsTheOwedTaskThroughATurnThatNamesNoDelivery(t *testing.T) {
	h := restartedMidCompaction(t)
	owed := h.pending().ID
	h.conn.FailGetState(errors.New("the shim did not answer get_state in time"))

	h.connect()
	h.wantState(StateWorking)
	h.wantPrompts(ladderSends)

	h.must(StreamTurnStart{Claim: h.token})
	if got := h.claim().Pending; got == nil || got.ID != owed || !got.ConfirmedAt.IsZero() {
		t.Fatalf("after a start that names no delivery the claim holds %+v, want the task %s still owed and unconfirmed", got, owed)
	}
	h.mustQuiet(StreamTurnEnd{Claim: h.token})

	if got := h.claim().Pending; got == nil || got.ID != owed {
		t.Fatalf("after that turn's end the claim holds %+v, want the task %s still owed", got, owed)
	}
	wantOwedSentNext(t, h, owed)
}

// The same restart with the question unanswered, and the turn that starts names the owed task: the
// shim's replay of a start it saw for that delivery (shimwire's dedupe). That start confirms the
// task, as such a start does in a ready claim.
func TestARestartWhileASessionIsBeingCompactedConfirmsTheOwedTaskAtAStartThatNamesIt(t *testing.T) {
	h := restartedMidCompaction(t)
	owed := h.pending().ID
	h.conn.FailGetState(errors.New("the shim did not answer get_state in time"))

	h.connect()
	h.wantState(StateWorking)

	h.must(StreamTurnStart{Claim: h.token, DeliveryID: owed})
	if got := h.claim().Pending; got == nil || got.ID != owed || got.ConfirmedAt.IsZero() {
		t.Fatalf("after a start that names the owed task the claim holds %+v, want the task %s confirmed", got, owed)
	}
	h.wantPrompts(ladderSends)
}
