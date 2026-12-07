package supervise

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
)

// endedWorkLine is the one line a let-go that records what it ended writes (recordEnd).
const endedWorkLine = "supervise: the relaunch ended work the agent had running"

// The statements of the sentence a relaunched process is told of its let-go (relaunchSentence):
// whether it cut a turn off — no turn; a turn the agent was in; and the turn of the task it holds
// — and what of its background work ended: the kind the record names; that the daemon has no
// report of the turn, and so that its subagents and jobs are gone; that every other one is gone
// too, where the record names none; and that the turn's subagents and jobs are gone, where the
// record holds a report of it.
const (
	saysNoTurn             = "You were not in a turn then."
	saysTurnCut            = "The turn you were in was interrupted."
	saysTaskTurn           = "Your previous turn on this task was interrupted."
	saysSubagentStopped    = "Each subagent that you started stopped with that process."
	saysNoReport           = "The daemon has no report"
	saysTurnGoneUnreported = "So the subagents and background jobs of that turn are gone."
	saysEveryOtherGone     = "Every other subagent and background job that you started in that process is gone too."
	saysTurnGone           = "The subagents and background jobs of that turn are gone."
)

// reportActivity is the claim's process reporting what it is doing, through the store's own write
// onto the launch it runs now (memStore.reportActivity, store's PutClaimActivity): background work
// of the kinds named, or none running when it names none.
func (h *harness) reportActivity(kinds ...string) {
	h.t.Helper()
	report := ActivityReport{At: h.clock.Now(), Background: len(kinds) > 0, Kinds: kinds}
	if !h.store.reportActivity(h.token, h.generation(), report) {
		h.t.Fatalf("the store refused the report of launch %d", h.generation())
	}
}

// wantEnded is the record of what the claim's last let-go ended, as the machine holds it and as
// the store holds it: the let-go's own write carries it, so a restart reads what the machine did.
func (h *harness) wantEnded(want EndedWork) {
	h.t.Helper()
	for where, got := range map[string]EndedWork{"the machine": h.claim().EndedWork, "the store": h.store.load(h.token).EndedWork} {
		if !reflect.DeepEqual(got, want) {
			h.t.Errorf("%s records the let-go's end as %+v, want %+v", where, got, want)
		}
	}
}

// wantNoEnded is a claim no let-go of which recorded anything, and no line saying one did.
func (h *harness) wantNoEnded() {
	h.t.Helper()
	h.wantEnded(EndedWork{})
	if lines := h.records.of(endedWorkLine); len(lines) != 0 {
		h.t.Errorf("logged %d lines that the relaunch ended work, want none", len(lines))
	}
}

// wantEndedLine is the one Warn line the let-go wrote, naming its cause.
func (h *harness) wantEndedLine(cause string) {
	h.t.Helper()
	lines := h.records.of(endedWorkLine)
	if len(lines) != 1 {
		h.t.Fatalf("logged %d lines that the relaunch ended work, want one", len(lines))
	}
	if lines[0].level != slog.LevelWarn {
		h.t.Errorf("the line is %s, want WARN", lines[0].level)
	}
	if got, ok := lines[0].attr("cause"); !ok || got.String() != cause {
		h.t.Errorf("the line names the cause %q, want %q", got, cause)
	}
	for _, key := range []string{"turn", "kinds", "delivery"} {
		if _, ok := lines[0].attr(key); !ok {
			h.t.Errorf("the line names no %s", key)
		}
	}
}

// The prompt-failure retirement: three acknowledged prompts that started no turn retire the
// process and relaunch the same session. The process had run a turn and its own report named a
// subagent still running, which the retirement ends with it, so the retirement records it under
// its own cause before the relaunch's write clears that report.
func TestARelaunchRecordsAPromptRetirement(t *testing.T) {
	h := newHarness(t)
	h.reach(StateIdle)
	h.reportActivity("subagent")
	h.must(RequestDeliver{Claim: h.token, Task: "the task"})
	h.advance(testRPC)
	h.observe(runtime.Alive)
	h.advance(testRPC)
	h.observe(runtime.Alive)
	retired, at := h.generation(), h.clock.Now().Add(testRPC)

	h.advance(testRPC)

	h.wantCalls("Suspend", 1)
	h.wantCalls("Resume", 1)
	h.wantState(StateLaunching)
	h.wantEnded(EndedWork{At: at, Cause: endRetired, Generation: retired,
		Background: true, Kinds: []string{"subagent"}, Reported: true})
	h.wantEndedLine(endRetired)
	if _, held, _ := h.store.ClaimActivity(h.ctx, h.token, h.generation()); held {
		t.Error("the relaunched launch reads a report, want the launch's write to have cleared the retired process's")
	}
}

// The stale-plugin relaunch and the stale registration: both let a process that ran an older
// plugin go and start it again on the current one, and both record what it ended under that
// cause. The lane's own pass relaunches an idle claim; the registration path relaunches the
// process whose registration it refuses.
func TestARelaunchRecordsAStalePluginRelaunch(t *testing.T) {
	for _, tc := range []struct {
		name     string
		relaunch func(h *harness)
	}{
		{name: "the stale-plugin lane's relaunch", relaunch: func(h *harness) {
			h.must(StalePlugin{Claim: h.token, Trigger: "sweep"})
		}},
		{name: "the stale registration", relaunch: func(h *harness) {
			h.m.deps.PluginRelaunchable = true
			err := h.handle(RequestRegister{Claim: h.token, Generation: h.generation(), Session: session,
				SessionFile: sessionFile, CapabilityHash: []byte("capability"), PluginContract: 24})
			if err == nil {
				h.t.Fatal("the stale registration was accepted, want it refused for the relaunch")
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.reach(StateIdle)
			h.reportActivity("subagent", "async-job")
			h.m.deps.PluginContract = 25
			stale, at := h.generation(), h.clock.Now()

			tc.relaunch(h)

			h.wantState(StateLaunching)
			h.wantCalls("Resume", 1)
			h.wantEnded(EndedWork{At: at, Cause: endStalePlugin, Generation: stale,
				Background: true, Kinds: []string{"subagent", "async-job"}, Reported: true})
			h.wantEndedLine(endStalePlugin)
		})
	}
}

// A death: the process the claim records is found gone in the middle of its task's turn, with a
// subagent its report named. The death records the turn, the task, the subagent and the runtime's
// own account of the death, before it takes the task back.
func TestARelaunchRecordsADeath(t *testing.T) {
	h := newHarness(t)
	h.reach(StateWorking)
	h.reportActivity("subagent")
	died, at := h.generation(), h.clock.Now()
	observation := runtime.Observation{Locator: h.locator(), Kind: runtime.Gone, At: at,
		Detail: "pod legion-legion-209 (uid 8a1f) ended: OOMKilled"}

	h.must(RuntimeObservation{Observation: observation})

	h.wantState(StateLaunching)
	h.wantCalls("Resume", 1)
	cause := endDied(observation)
	h.wantEnded(EndedWork{At: at, Cause: cause, Died: true, Generation: died, Turn: true, TaskTurn: true,
		Background: true, Kinds: []string{"subagent"}, Reported: true})
	h.wantEndedLine(cause)
}

// A displacement: the daemon replaced the pod the process ran in, mid-turn. It records what the
// process ended as one whose pod was replaced, before the replacement takes the task back.
func TestARelaunchRecordsADisplacement(t *testing.T) {
	h := newHarness(t)
	h.reach(StateWorking)
	h.reportActivity("claude-background-task")
	displaced, at := h.generation(), h.clock.Now()

	h.must(RuntimeObservation{Observation: runtime.Observation{Locator: h.locator(), Kind: runtime.Gone, At: at,
		Displaced: true, Detail: "the daemon replaced the pod to launch another role"}})

	h.wantState(StateLaunching)
	h.wantCalls("Resume", 1)
	h.wantEnded(EndedWork{At: at, Cause: endDisplaced, Displaced: true, Generation: displaced, Turn: true, TaskTurn: true,
		Background: true, Kinds: []string{"claude-background-task"}, Reported: true})
	h.wantEndedLine(endDisplaced)
}

// A repoint: the process is alive at an address a process launched now is not handed, and it is
// replaced mid-turn. The replacement takes the task back before the launch lets the process go,
// and the record still names the task's turn it cut off (Machine.cutTurnOf).
func TestARelaunchRecordsARepoint(t *testing.T) {
	h := newHarness(t)
	h.reach(StateWorking)
	h.reportActivity("async-job")
	repointed, at := h.generation(), h.clock.Now()

	h.observe(runtime.StaleAddress)

	h.wantState(StateLaunching)
	h.wantCalls("Resume", 1)
	if p := h.pending(); !p.Interrupted || !p.ConfirmedAt.IsZero() {
		t.Fatalf("the task after the repoint is %+v, want it taken back from the turn", p)
	}
	h.wantEnded(EndedWork{At: at, Cause: endRepointed, Generation: repointed, Turn: true, TaskTurn: true,
		Background: true, Kinds: []string{"async-job"}, Reported: true})
	h.wantEndedLine(endRepointed)
}

// The stall backstop: a turn whose agent stopped stepping past its role's bound is ended and the
// process replaced. The record names the bound the turn passed.
func TestARelaunchRecordsTheStallBackstop(t *testing.T) {
	h := newHarness(t)
	last := stalledFor(h)
	h.reportActivity("subagent")
	stalled, at := h.generation(), h.clock.Now()

	h.must(h.backstop(last))

	h.wantState(StateLaunching)
	h.wantCalls("Resume", 1)
	cause := endStalled(backstopBound, true)
	h.wantEnded(EndedWork{At: at, Cause: cause, Generation: stalled, Turn: true, TaskTurn: true,
		Background: true, Kinds: []string{"subagent"}, Reported: true})
	h.wantEndedLine(cause)
}

// A parked wake's turn: a relaunch the wake pacing holds over a process that still runs lets that
// process go at its turn, and records what it ended then, as the process stands at the turn — the
// park itself writes nothing, and what the process did in the wait is what the turn ends.
func TestARelaunchRecordsAtAParkedWakesTurn(t *testing.T) {
	t.Run("the stale-plugin lane's refresh", func(t *testing.T) {
		h, waiting := refreshParkedIdle(t)
		if got := h.store.load(h.token).EndedWork; got.Cause != "" {
			t.Fatalf("the park recorded %+v, want nothing before the turn lets the process go", got)
		}
		h.reportActivity("subagent")
		parked := h.generation()

		h.advance(waiting.At.Sub(h.clock.Now()))

		h.wantState(StateLaunching)
		h.wantEnded(EndedWork{At: waiting.At, Cause: endStalePlugin, Generation: parked,
			Background: true, Kinds: []string{"subagent"}, Reported: true})
		h.wantEndedLine(endStalePlugin)
	})

	t.Run("a repoint whose process began its task's turn in the wait", func(t *testing.T) {
		h := pacedHarness(t, wakeRate)
		h.reach(StateReady)
		h.must(RequestDeliver{Claim: h.token, Task: "implement the plan"})
		sent := h.pending().ID
		h.observe(runtime.StaleAddress)
		waiting := h.wantWaitingWake(WakeLaunch)
		if got := h.store.load(h.token).EndedWork; got.Cause != "" {
			t.Fatalf("the park recorded %+v, want nothing before the turn lets the process go", got)
		}
		h.must(StreamTurnStart{Claim: h.token, DeliveryID: sent})
		h.reportActivity("async-job")
		parked := h.generation()

		h.advance(waiting.At.Sub(h.clock.Now()))

		h.wantState(StateLaunching)
		h.wantEnded(EndedWork{At: waiting.At, Cause: endRepointed, Generation: parked, Turn: true, TaskTurn: true,
			Background: true, Kinds: []string{"async-job"}, Reported: true})
		h.wantEndedLine(endRepointed)
	})
}

// The registration deadline: a process that registered and never said it was ready is retired
// and relaunched. It ran no turn, so the only work it can end is what its own report named. Its
// cause names what the agent never did and then the retirement, so the sentence the next process
// reads has the one "because" (endNeverReady, relaunchSentence).
func TestARelaunchRecordsTheRegistrationDeadline(t *testing.T) {
	h := newHarness(t)
	h.launch()
	h.connect()
	h.register()
	h.reportActivity("async-job")
	retired, at := h.generation(), h.clock.Now().Add(deadline)

	h.advance(deadline)

	h.wantCalls("Suspend", 1)
	h.wantState(StateLaunching)
	cause := "its agent registered and never said it was ready, so the daemon retired it"
	h.wantEnded(EndedWork{At: at, Cause: cause, Generation: retired,
		Background: true, Kinds: []string{"async-job"}, Reported: true})
	h.wantEndedLine(cause)
	because := "Your previous process ended because " + cause + ". " + saysNoTurn
	if got := RelaunchSentence(h.claim().EndedWork); !strings.HasPrefix(got, because) {
		t.Errorf("the relaunch is told %q, want it to begin %q", got, because)
	}
}

// A suspension records what its stop ended under the source that asked for it: the operator's
// suspension that stops a turn at its deadline — the turn and the task taken back from it — and
// the release of an idle pod, whose process's own report named a job still running.
func TestARelaunchRecordsASuspension(t *testing.T) {
	t.Run("the held suspension's deadline stops the turn", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateWorking)
		h.reportActivity("subagent")
		if err := h.handle(RequestSuspend{Claim: h.token, By: SuspendedByOperator}); !errors.Is(err, ErrSuspendHeld) {
			t.Fatalf("suspend mid-turn = %v, want ErrSuspendHeld", err)
		}
		stopped, at := h.generation(), h.clock.Now().Add(testStop)

		h.advance(testStop)

		h.wantState(StateSuspended)
		cause := endSuspended(SuspendedByOperator)
		h.wantEnded(EndedWork{At: at, Cause: cause, Generation: stopped, Turn: true, TaskTurn: true,
			Background: true, Kinds: []string{"subagent"}, Reported: true})
		h.wantEndedLine(cause)
	})

	t.Run("the idle pod's release", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateIdle)
		h.reportActivity("async-job")
		released, at := h.generation(), h.clock.Now()

		h.must(RequestSuspend{Claim: h.token, Reason: "the issue's pod is released", By: SuspendedByReleased})

		h.wantState(StateSuspended)
		cause := endSuspended(SuspendedByReleased)
		h.wantEnded(EndedWork{At: at, Cause: cause, Generation: released,
			Background: true, Kinds: []string{"async-job"}, Reported: true})
		h.wantEndedLine(cause)
	})
}

// A suspension that lands over a process the daemon found gone (suspendOverADeadProcess, the
// recovery a fresh session makes): either no death was judged for it, because the recovery's own
// read is the first to find it gone, or the death that was judged could not write the take-back of
// its task. Either way the suspension lets a dead process go, so the end is recorded as the death it
// is, under the runtime's account of it (endDied, deathCause), and not as the suspension: the
// record names the dead turn and its task, and the subagent the launch's report named. Where the
// death was judged, its own record stands and the suspension adds none, so one line is written
// either way.
func TestARelaunchRecordsADeathASuspensionLandsOver(t *testing.T) {
	for _, tc := range []struct {
		name string
		died bool
		gone func(h *harness) runtime.Observation
	}{
		{name: "the recovery's read is the first to find the process gone", gone: func(h *harness) runtime.Observation {
			h.rt.ScriptProbe(fake.ProbeResult{Kind: runtime.Gone})
			if got := h.m.ReadProcess(h.ctx); got != ProcessGone {
				h.t.Fatalf("the read of the claim's process answered %q, want %q", got, ProcessGone)
			}
			return runtime.Observation{Kind: runtime.Gone}
		}},
		{name: "the death the sweep judged could not take its task back", died: true, gone: func(h *harness) runtime.Observation {
			observation := runtime.Observation{Locator: h.locator(), Kind: runtime.Gone, At: h.clock.Now()}
			h.store.fail("PutDelivery", errBoom)
			if err := h.handle(RuntimeObservation{Observation: observation}); err == nil {
				h.t.Fatal("the death was judged whole, want the take-back the store would not write")
			}
			h.store.fail("PutDelivery", nil)
			return observation
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.reach(StateWorking)
			h.reportActivity("subagent")
			dead, at := h.generation(), h.clock.Now()
			observation := tc.gone(h)

			h.must(RequestSuspend{Claim: h.token, Reason: "a fresh session was asked for", By: SuspendedByOperator, NeverHold: true})

			h.wantState(StateSuspended)
			cause := endDied(observation)
			h.wantEnded(EndedWork{At: at, Cause: cause, Died: tc.died, Generation: dead, Turn: true, TaskTurn: true,
				Background: true, Kinds: []string{"subagent"}, Reported: true})
			h.wantEndedLine(cause)
		})
	}
}

// A failure: a provider error that cannot clear fails the claim, which stops its process. The
// record names the failure's own sentence, and the job the process's report named.
func TestARelaunchRecordsAFailure(t *testing.T) {
	h := workingClaim(t)
	h.reportActivity("async-job")
	failed, at := h.generation(), h.clock.Now()

	h.errorTurn(StreamPromptResult{Error: "invalid_request_error", HTTPStatus: 400})

	h.wantState(StateFailed)
	cause := endFailed(h.claim().Failure)
	h.wantEnded(EndedWork{At: at, Cause: cause, Generation: failed,
		Background: true, Kinds: []string{"async-job"}, Reported: true})
	h.wantEndedLine(cause)
}

// A relaunch does not wait for the background work it ends: the launch that replaces the process
// runs in the very decision that decided it, a subagent reported running or not — the runtime's
// Resume is called before that decision returns — and what it ended is a record and a line
// beside it. A store that cannot answer the read costs the record its report — the process is
// recorded as one the daemon has no report of — and never the relaunch.
func TestARelaunchRecordsAndDoesNotWait(t *testing.T) {
	t.Run("a subagent reported running", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateIdle)
		h.reportActivity("subagent")
		h.m.deps.PluginContract = 25
		stale, at := h.generation(), h.clock.Now()

		h.must(StalePlugin{Claim: h.token, Trigger: "sweep"})

		h.wantCalls("Resume", 1)
		h.wantState(StateLaunching)
		h.wantEnded(EndedWork{At: at, Cause: endStalePlugin, Generation: stale,
			Background: true, Kinds: []string{"subagent"}, Reported: true})
	})

	t.Run("a read the store does not answer", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateWorking)
		h.reportActivity("subagent")
		h.store.fail("ClaimActivity", errBoom)
		died, at := h.generation(), h.clock.Now()

		h.observe(runtime.Gone)

		h.wantCalls("Resume", 1)
		h.wantState(StateLaunching)
		h.wantEnded(EndedWork{At: at, Cause: endDied(runtime.Observation{Kind: runtime.Gone}), Died: true, Generation: died,
			Turn: true, TaskTurn: true})
	})
}

// A report of an earlier launch is no report of this one. The process of the first launch dies
// idle, reporting nothing running, so its death records nothing; a report of that dead process
// that reaches the store after the relaunch — naming a subagent — is refused, since a report is
// written onto its own launch alone. When the relaunched process then dies in its task's turn
// having reported nothing, its record says the daemon has no report of it, and names no subagent.
func TestARelaunchRecordsNoReportOfAnEarlierLaunch(t *testing.T) {
	h := newHarness(t)
	h.reach(StateIdle)
	h.reportActivity()
	first := h.generation()
	h.observe(runtime.Gone)
	h.wantNoEnded()

	h.advance(time.Minute)
	if h.store.reportActivity(h.token, first, ActivityReport{At: h.clock.Now(), Background: true, Kinds: []string{"subagent"}}) {
		t.Fatal("the dead process's late report was written over the relaunched launch")
	}
	h.relaunched()
	h.must(RequestDeliver{Claim: h.token, Task: "implement the plan"})
	h.must(StreamTurnStart{Claim: h.token})
	second, at := h.generation(), h.clock.Now()
	if second == first {
		t.Fatalf("the relaunch kept launch %d, want a new one", first)
	}

	h.observe(runtime.Gone)

	h.wantEnded(EndedWork{At: at, Cause: endDied(runtime.Observation{Kind: runtime.Gone}), Died: true, Generation: second, Turn: true, TaskTurn: true})
}

// Unknown is not silence: a process that ran a turn and left no report of its launch — a Claude
// Code worker reports only at its Stop hook, a stale plugin's report is refused — is recorded as
// one the daemon has no report of (EndedWork.Reported false), whose sentence says that any
// background work it started is gone (relaunchSentence), though no turn was running and no task
// was in one when it was let go.
func TestARelaunchRecordsAProcessWithNoReportAsUnknown(t *testing.T) {
	h := newHarness(t)
	h.reach(StateIdle)
	died, at := h.generation(), h.clock.Now()

	h.observe(runtime.Gone)

	cause := endDied(runtime.Observation{Kind: runtime.Gone})
	h.wantEnded(EndedWork{At: at, Cause: cause, Died: true, Generation: died})
	h.wantEndedLine(cause)
}

// A report read before the cut turn began is no report of that turn, as the idle rule holds
// (claim.ReadSessionWork): a Claude Code worker reports only at its Stop hook, and Oh My Pi at a
// turn's end and otherwise only when what runs has changed (pi-legion's legion.ts), so when a turn
// of its task is cut off, its newest report can be the turn before's, which says nothing of what
// the cut turn started. The process ran a turn and reported — nothing running, or a subagent — and
// a later turn of the task began after that report; the process then died in it. The record names
// the turn and the task and says the daemon has no report of that turn (EndedWork.Reported false),
// and it keeps the old report's background work, which ran in that process (recordEnd). So the
// task taken back is sent naming the subagent the old report named, saying that the daemon has no
// report of the turn and that its subagents and background jobs are gone, and — where the old
// report named nothing — that every other one is gone too (relaunchSentence). The controls are
// reports read after the turn began: each is the turn's own, counted as a report, and the task goes
// back saying that the turn's subagents and background jobs are gone, with no word that the daemon
// has no report, and naming the subagent one of them names.
func TestARelaunchRecordsAReportOlderThanTheCutTurnAsNoReport(t *testing.T) {
	for _, row := range []struct {
		name string
		// before is whether the report is read before the task's turn begins.
		before   bool
		kinds    []string
		reported bool
		// says and saysNot are what the task taken back is sent saying, and not saying.
		says, saysNot []string
	}{
		{name: "a report before the turn began said nothing runs", before: true,
			says: []string{saysNoReport, saysTurnGoneUnreported, saysEveryOtherGone}, saysNot: []string{"stopped with that process", saysTurnGone}},
		{name: "a report before the turn began named a subagent", before: true, kinds: []string{"subagent"},
			says: []string{saysSubagentStopped, saysNoReport, saysTurnGoneUnreported}, saysNot: []string{saysEveryOtherGone, saysTurnGone}},
		{name: "a report after the turn began said nothing runs", reported: true,
			says: []string{saysTurnGone}, saysNot: []string{saysNoReport, saysTurnGoneUnreported, saysEveryOtherGone, "stopped with that process"}},
		{name: "a report after the turn began named a subagent", kinds: []string{"subagent"}, reported: true,
			says: []string{saysSubagentStopped, saysTurnGone}, saysNot: []string{saysNoReport, saysTurnGoneUnreported, saysEveryOtherGone}},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t)
			h.reach(StateIdle)
			if row.before {
				h.reportActivity(row.kinds...)
				h.advance(time.Second)
			}
			h.must(RequestDeliver{Claim: h.token, Task: "the next task"})
			h.must(StreamTurnStart{Claim: h.token})
			if !row.before {
				h.advance(time.Second)
				h.reportActivity(row.kinds...)
			}
			died, at := h.generation(), h.clock.Now()

			h.observe(runtime.Gone)

			h.wantState(StateLaunching)
			h.wantEnded(EndedWork{At: at, Cause: endDied(runtime.Observation{Kind: runtime.Gone}), Died: true,
				Generation: died, Turn: true, TaskTurn: true, Background: len(row.kinds) > 0, Kinds: row.kinds,
				Reported: row.reported})
			p := h.pending()
			if !p.Interrupted {
				t.Fatalf("the task after the death is %+v, want it taken back from the turn", p)
			}
			message, _ := p.message(h.claim())
			wantSays(t, message, row.says...)
			wantSaysNot(t, message, row.saysNot...)
		})
	}
}

// A process that dies idle, after a turn no report covers, keeps what its older report saw: the
// process reported — a subagent, or nothing running — then ran a turn of a task to its end, and
// its turn-end report never landed; it then died in no turn. The record says no turn was cut off
// and that the daemon has no report of the process's last turn (EndedWork.Reported false), and
// keeps whatever the older report named (recordEnd). So the sentence its next process is told
// names the subagent where the report named one, rather than dropping it for an unknown, and
// either way says that the daemon has no report of the background work of the last turn and that
// every subagent and background job the agent started in that process is gone (relaunchSentence);
// where the report named nothing, it names no kind. The control is the same subagent reported
// after the turn began: the record holds a report of the last turn, and the sentence names the
// subagent and says nothing of a missing report.
func TestARelaunchRecordsTheWorkAnOlderReportSawOfAProcessThatDiesIdle(t *testing.T) {
	const (
		saysNoLastTurnReport = "The daemon has no report of the background work of your last turn."
		saysEveryOneGone     = "So every subagent and background job that you started in that process is gone."
	)
	for _, row := range []struct {
		name string
		// before is whether the report is read before the last turn begins.
		before   bool
		kinds    []string
		reported bool
		// says and saysNot are what the relaunch's sentence says, and does not say.
		says, saysNot []string
	}{
		{name: "a report before the last turn began named a subagent", before: true, kinds: []string{"subagent"},
			says:    []string{saysSubagentStopped, saysNoLastTurnReport, saysEveryOneGone},
			saysNot: []string{"Your tool calls in flight", saysTurnGoneUnreported}},
		{name: "a report before the last turn began said nothing runs", before: true,
			says:    []string{saysNoTurn, saysNoLastTurnReport, saysEveryOneGone},
			saysNot: []string{"stopped with that process", "Your tool calls in flight", saysTurnGoneUnreported}},
		{name: "a report after the last turn began named a subagent", kinds: []string{"subagent"}, reported: true,
			says:    []string{saysSubagentStopped, saysNoTurn},
			saysNot: []string{saysNoReport, saysEveryOneGone}},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t)
			h.reach(StateIdle)
			if row.before {
				h.reportActivity(row.kinds...)
				h.advance(time.Second)
			}
			h.must(RequestDeliver{Claim: h.token, Task: "the next task"})
			h.must(StreamTurnStart{Claim: h.token})
			if !row.before {
				h.advance(time.Second)
				h.reportActivity(row.kinds...)
			}
			h.advance(time.Second)
			h.must(StreamTurnEnd{Claim: h.token})
			h.wantState(StateIdle)
			died, at := h.generation(), h.clock.Now()

			h.observe(runtime.Gone)

			h.wantEnded(EndedWork{At: at, Cause: endDied(runtime.Observation{Kind: runtime.Gone}), Died: true,
				Generation: died, Background: len(row.kinds) > 0, Kinds: row.kinds, Reported: row.reported})
			ended := h.claim().EndedWork
			sentence := RelaunchSentence(ended)
			wantSays(t, sentence, row.says...)
			wantSaysNot(t, sentence, row.saysNot...)
		})
	}
}

// A turn a busy answer recorded (recordBusyTurn) starts, for the claim, at that answer: the daemon
// never read the turn's agent_start, so the busy answer is its first word that the turn exists
// (Claim.LastTurnStart), and a report read before it says nothing of that turn, as a report read
// before a start the daemon did read says nothing of its turn
// (TestARelaunchRecordsAReportOlderThanTheCutTurnAsNoReport). The process ran a turn and reported —
// nothing running, or a subagent — and was then sent a task, which Oh My Pi answered busy: the
// agent is in a turn of its own, an Envoy notice's, whose start the daemon never read. The process
// dies in that turn. The record names the turn, says the daemon has no report of it
// (EndedWork.Reported false) and keeps the old report's background work, so the task the busy
// answer left waiting is sent naming the subagent the old report named, saying that the daemon has
// no report of the turn and that its subagents and background jobs are gone, and — where the old
// report named nothing — that every other one is gone too. The control is a report read after the
// busy answer, saying nothing runs: it is the turn's own, counted as a report, and the task goes
// saying that the turn's subagents and background jobs are gone, with no word that the daemon has
// no report.
func TestARelaunchRecordsAReportOlderThanABusyAnswersTurnAsNoReport(t *testing.T) {
	for _, row := range []struct {
		name string
		// before is whether the report is read before the busy answer.
		before   bool
		kinds    []string
		reported bool
		// says and saysNot are what the task the busy answer left waiting is sent saying, and not
		// saying.
		says, saysNot []string
	}{
		{name: "a report before the busy answer said nothing runs", before: true,
			says: []string{saysNoReport, saysTurnGoneUnreported, saysEveryOtherGone}, saysNot: []string{"stopped with that process", saysTurnGone}},
		{name: "a report before the busy answer named a subagent", before: true, kinds: []string{"subagent"},
			says: []string{saysSubagentStopped, saysNoReport, saysTurnGoneUnreported}, saysNot: []string{saysEveryOtherGone, saysTurnGone}},
		{name: "a report after the busy answer said nothing runs", reported: true,
			says: []string{saysTurnGone}, saysNot: []string{saysNoReport, saysTurnGoneUnreported, saysEveryOtherGone, "stopped with that process"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newHarness(t)
			h.reach(StateIdle)
			if row.before {
				h.reportActivity(row.kinds...)
				h.advance(time.Second)
			}
			h.conn.FailPrompt(busyRefusal())
			h.must(RequestDeliver{Claim: h.token, Task: "the next task"})
			h.wantState(StateWorking)
			answered := h.clock.Now()
			for where, start := range map[string]time.Time{"the machine": h.claim().LastTurnStart, "the store": h.store.load(h.token).LastTurnStart} {
				if !start.Equal(answered) {
					t.Errorf("%s dates the turn the busy answer recorded from %v, want the answer's %v", where, start, answered)
				}
			}
			if !row.before {
				h.advance(time.Second)
				h.reportActivity(row.kinds...)
			}
			died, at := h.generation(), h.clock.Now()

			h.observe(runtime.Gone)

			h.wantState(StateLaunching)
			h.wantEnded(EndedWork{At: at, Cause: endDied(runtime.Observation{Kind: runtime.Gone}), Died: true,
				Generation: died, Turn: true, Background: len(row.kinds) > 0, Kinds: row.kinds, Reported: row.reported})
			p := h.pending()
			if p.Interrupted || !p.ConfirmedAt.IsZero() {
				t.Fatalf("the task after the death is %+v, want the one the busy answer left waiting, in no turn", p)
			}
			message, _ := p.message(h.claim())
			wantSays(t, message, row.says...)
			wantSaysNot(t, message, row.saysNot...)
		})
	}
}

// A turn a restored ready or idle claim is put in on the agent's word that it is streaming starts,
// for the claim, at that answer (Claim.LastTurnStart): the daemon never read the turn's
// agent_start, which an earlier daemon's prompt started, so the answer is its first word of the
// turn, and a report read before it says nothing of that turn, as a report read before a busy
// answer says nothing of the turn the answer recorded
// (TestARelaunchRecordsAReportOlderThanABusyAnswersTurnAsNoReport). The process ran a turn and
// reported nothing running at its end, and was then sent a task; the daemon restarts with the task
// pending and unconfirmed, so its first send asks the agent where it is (askFirst), and the agent
// says it is streaming. Either the task still holds, and the answer confirms it (sendPending's
// askFirst branch), or the issue has left its phase, and the drop puts the claim in working with
// no task (answerAskFirstAfterDrop). The process dies in that turn. The record names the turn,
// says the daemon has no report of it (EndedWork.Reported false), and the sentence says so. The
// control is a report read after the answer: it is the turn's own, counted as a report, and the
// sentence says that the turn's subagents and background jobs are gone, with no word that the
// daemon has no report.
func TestARelaunchRecordsAReportOlderThanATurnTheAgentSaysItIsInAsNoReport(t *testing.T) {
	for _, through := range []struct {
		name string
		// drops is whether the send drops the task, its phase gone, rather than confirm it.
		drops bool
	}{
		{name: "the answer confirms the task an earlier daemon sent"},
		{name: "the answer follows the drop of that task", drops: true},
	} {
		for _, row := range []struct {
			name string
			// before is whether the report is read before the agent's answer.
			before bool
			// says and saysNot are what the sentence of the cut turn says, and does not say.
			says, saysNot []string
		}{
			{name: "a report before the answer said nothing runs", before: true,
				says: []string{saysNoReport, saysTurnGoneUnreported, saysEveryOtherGone}, saysNot: []string{saysTurnGone}},
			{name: "a report after the answer said nothing runs",
				says: []string{saysTurnGone}, saysNot: []string{saysNoReport, saysTurnGoneUnreported, saysEveryOtherGone}},
		} {
			t.Run(through.name+": "+row.name, func(t *testing.T) {
				h := newBareHarness(t)
				holds := true
				h.deps.PhaseHolds = func(context.Context, Claim, Delivery) (bool, error) { return holds, nil }
				if err := h.store.PutClaim(h.ctx, queuedClaim()); err != nil {
					t.Fatal(err)
				}
				h.start(queuedClaim())
				h.reach(StateIdle)
				h.advance(time.Second)
				if row.before {
					h.reportActivity()
					h.advance(time.Second)
				}
				h.must(RequestDeliver{Claim: h.token, Task: "the next task", Phase: phase.Implementing})
				h.wantPrompts(2)

				h.restart()
				if _, askFirst := h.marks(); !askFirst {
					t.Fatal("the restored claim has nothing to ask its agent; this test needs the question a restart leaves open")
				}
				holds = !through.drops
				h.conn.SetStreaming(true)
				h.advance(time.Second)
				h.connect()

				h.wantState(StateWorking)
				h.wantPrompts(2)
				answered := h.clock.Now()
				for where, start := range map[string]time.Time{"the machine": h.claim().LastTurnStart, "the store": h.store.load(h.token).LastTurnStart} {
					if !start.Equal(answered) {
						t.Errorf("%s dates the turn the agent says it is in from %v, want the answer's %v", where, start, answered)
					}
				}
				if p := h.claim().Pending; through.drops != (p == nil) || (p != nil && p.ConfirmedAt.IsZero()) {
					t.Fatalf("after the answer the claim holds %+v, want the task dropped = %v, else confirmed", p, through.drops)
				}
				if !row.before {
					h.advance(time.Second)
					h.reportActivity()
				}
				died, at := h.generation(), h.clock.Now()

				h.observe(runtime.Gone)

				h.wantState(StateLaunching)
				h.wantEnded(EndedWork{At: at, Cause: endDied(runtime.Observation{Kind: runtime.Gone}), Died: true,
					Generation: died, Turn: true, TaskTurn: !through.drops, Reported: !row.before})
				sentence := RelaunchSentence(h.claim().EndedWork)
				if !through.drops {
					p := h.pending()
					if !p.Interrupted {
						t.Fatalf("the task after the death is %+v, want it taken back from the turn", p)
					}
					sentence, _ = p.message(h.claim())
				}
				wantSays(t, sentence, row.says...)
				wantSaysNot(t, sentence, row.saysNot...)
			})
		}
	}
}

// Only a process in no turn, with no task in one and no background work reported running, is
// recorded as having ended nothing, and then only where it left a report or never ran a turn
// (recordEnd): one that ran a turn and reported nothing running, released idle; and one that never
// ran a turn and reported nothing at all, found dead before its first.
func TestARelaunchRecordsNothingWhenNothingRan(t *testing.T) {
	t.Run("a turn ran and its report says nothing runs", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateIdle)
		h.reportActivity()

		h.must(RequestSuspend{Claim: h.token, Reason: "the issue's pod is released", By: SuspendedByReleased})

		h.wantState(StateSuspended)
		h.wantNoEnded()
	})

	t.Run("no turn ran and nothing was reported", func(t *testing.T) {
		h := newHarness(t)
		h.reach(StateReady)

		h.observe(runtime.Gone)

		h.wantState(StateLaunching)
		h.wantNoEnded()
	})
}

// A newer record replaces one nobody has been told yet as the union of the two: the death that
// cut a subagent and a task's turn off is still untold when the relaunched process — sent the
// task, its turn not yet begun, and running a job of its own — is relaunched onto the current
// plugin, so the newer record takes the newer cause and keeps the turn, the task and both kinds,
// though the process it now lets go was in no turn and confirmed no task.
func TestARelaunchRecordsTheUnionWithAnUntoldRecord(t *testing.T) {
	h := newHarness(t)
	h.reach(StateWorking)
	h.reportActivity("subagent")
	h.observe(runtime.Gone)
	if !h.claim().EndedWork.Tells() {
		t.Fatalf("the death recorded %+v, want a record still to tell", h.claim().EndedWork)
	}
	h.relaunched()
	if p := h.pending(); !p.ConfirmedAt.IsZero() {
		t.Fatalf("the task after the relaunch is %+v, want it sent and not yet in a turn", p)
	}
	h.reportActivity("async-job")
	h.m.deps.PluginContract = 25
	stale, at := h.generation(), h.clock.Now()

	h.must(StalePlugin{Claim: h.token, Trigger: "sweep"})

	h.wantEnded(EndedWork{At: at, Cause: endStalePlugin, Generation: stale, Turn: true, TaskTurn: true,
		Background: true, Kinds: []string{"subagent", "async-job"}, Reported: true})
}

// compactingIdle is an idle claim whose process's own report named a subagent running, taken for
// a compaction its connection holds (compactHeld).
func compactingIdle(t *testing.T) (h *harness, release func(), compacted chan error) {
	t.Helper()
	h = newHarness(t)
	h.reach(StateIdle)
	h.reportActivity("subagent")
	release, compacted = h.compactHeld()
	return h, release, compacted
}

// compactHeld takes the claim for a compaction of its session that its connection holds: the
// claim is stored working, and no turn runs (compactStart). compacted carries what
// Machine.Compact answers once release lets Oh My Pi answer.
func (h *harness) compactHeld() (release func(), compacted chan error) {
	h.t.Helper()
	release = h.conn.HoldCompact()
	compacted = make(chan error, 1)
	go func() { compacted <- h.m.Compact(h.ctx, testCompactInstructions) }()
	waitForCompacting(h.t, h)
	return release, compacted
}

// wantRelaunchTold is the relaunched claim, which holds no task, sent the daemon's own delivery of
// its record at its ready (queueRelaunch), whose sentence says says. It answers the message that
// delivery carried.
func (h *harness) wantRelaunchTold(says string) string {
	h.t.Helper()
	sent := len(h.prompts())
	h.relaunched()
	h.m.Wait()
	told := h.wantPrompts(sent + 1)[sent]
	if !relaunchTask(told.DeliveryID) || !strings.Contains(told.Message, says) {
		h.t.Errorf("the relaunched claim was sent %+v, want the daemon's own delivery of its record saying %q", told, says)
	}
	return told.Message
}

// A death or a displacement while the claim's session is being compacted, with no turn started
// under the compaction, cuts off no turn: compactStart put the claim in working in no turn, and the
// gone verdict drops the compaction before the death or the displacement records the end (judge,
// compactionLostProcess). The record reads the claim in the state the compaction took it from
// (endState, Machine.lostCompaction), so it names the subagent the process's report saw and no
// turn, and the relaunched process is told it was in none. Read as the working the compaction
// left, the record would tell it that the turn it was in was interrupted.
func TestARelaunchRecordsNoTurnForAProcessLostDuringACompaction(t *testing.T) {
	for _, tc := range []struct {
		name      string
		lose      func(h *harness)
		cause     string
		died      bool
		displaced bool
	}{
		{name: "a death", lose: func(h *harness) { h.observe(runtime.Gone) },
			cause: endDied(runtime.Observation{Kind: runtime.Gone}), died: true},
		{name: "a displacement", lose: func(h *harness) { h.observeDisplaced(runtime.Gone) }, cause: endDisplaced, displaced: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, release, compacted := compactingIdle(t)
			lost, at := h.generation(), h.clock.Now()

			tc.lose(h)

			h.wantState(StateLaunching)
			h.wantEnded(EndedWork{At: at, Cause: tc.cause, Died: tc.died, Displaced: tc.displaced, Generation: lost,
				Background: true, Kinds: []string{"subagent"}, Reported: true})
			h.wantEndedLine(tc.cause)
			release()
			if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
				t.Fatalf("the compaction whose process was lost answered %v, want ErrCompactProcessGone", err)
			}
			h.m.Wait()
			h.wantRelaunchTold(saysNoTurn)
		})
	}
}

// The control: a turn Oh My Pi started under the compaction (compacting.inTurn) is a turn as any
// other, and the death cuts it off, so the record and the relaunched process's sentence say so.
func TestARelaunchRecordsTheTurnStartedUnderACompaction(t *testing.T) {
	h, release, compacted := compactingIdle(t)
	h.must(StreamTurnStart{Claim: h.token})
	died, at := h.generation(), h.clock.Now()

	h.observe(runtime.Gone)

	h.wantState(StateLaunching)
	cause := endDied(runtime.Observation{Kind: runtime.Gone})
	h.wantEnded(EndedWork{At: at, Cause: cause, Died: true, Generation: died, Turn: true,
		Background: true, Kinds: []string{"subagent"}, Reported: true})
	h.wantEndedLine(cause)
	release()
	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Fatalf("the compaction whose process died answered %v, want ErrCompactProcessGone", err)
	}
	h.m.Wait()
	h.wantRelaunchTold(saysTurnCut)
}

// An operator's suspension that arrives under a compaction with no turn under it is held, and
// its stop cuts off no turn wherever it lands: at its deadline, while the compaction still runs,
// the let-go reads the compaction in flight (suspendAtTimeout, letGo, endState); at the
// compaction's end, which has dropped the compaction by then, it reads the state the end gives
// the claim back in (compactEnded, suspendHeldAtEnd). Either way the record names no turn.
func TestARelaunchRecordsNoTurnForASuspensionDuringACompaction(t *testing.T) {
	for _, tc := range []struct {
		name   string
		land   func(h *harness, release func())
		answer error
	}{
		{name: "at the hold's deadline", land: func(h *harness, release func()) {
			h.advance(testStop)
			release()
		}, answer: ErrCompactProcessGone},
		{name: "at the compaction's end", land: func(_ *harness, release func()) { release() }, answer: ErrCompactSuspended},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, release, compacted := compactingIdle(t)
			held := RequestSuspend{Claim: h.token, By: SuspendedByOperator, Reason: "the operator is draining the daemon"}
			if err := h.handle(held); !errors.Is(err, ErrSuspendHeld) {
				t.Fatalf("the suspension answered %v, want it held for the compaction's end", err)
			}
			stopped := h.generation()

			tc.land(h, release)

			if err := <-compacted; !errors.Is(err, tc.answer) {
				t.Fatalf("the compaction answered %v, want %v", err, tc.answer)
			}
			h.m.Wait()
			h.wantState(StateSuspended)
			cause := endSuspended(SuspendedByOperator)
			h.wantEnded(EndedWork{At: h.clock.Now(), Cause: cause, Generation: stopped,
				Background: true, Kinds: []string{"subagent"}, Reported: true})
			h.wantEndedLine(cause)
			if got := RelaunchSentence(h.claim().EndedWork); !strings.Contains(got, saysNoTurn) {
				t.Errorf("the record is told as %q, want it to say %q", got, saysNoTurn)
			}
		})
	}
}

// The stall backstop over a claim working for a compaction with no turn started under it: the
// daemon's sweep posts over any claim stored working whose last step is past its bound (the
// daemon's backstopStalledTurns), and compactStart put this idle claim in working in no turn, its
// last step the start of the turn before. The stop reads the claim as the idle the compaction took
// it from (endState), so the record names no turn, and its cause says that the claim showed no
// progress, not a turn (endStalled): the relaunched process is told it was in no turn, and never
// that a turn of its showed no progress.
func TestARelaunchRecordsTheStallBackstopDuringACompaction(t *testing.T) {
	h, release, compacted := compactingIdle(t)
	last := h.store.step(h.token).LastStep()
	if last.IsZero() {
		t.Fatal("the claim records no last step, want the start of the turn before the compaction")
	}
	h.advance(backstopBound + time.Minute)
	stalled, at := h.generation(), h.clock.Now()

	h.must(h.backstop(last))

	h.wantState(StateLaunching)
	h.wantCalls("Resume", 1)
	cause := endStalled(backstopBound, false)
	h.wantEnded(EndedWork{At: at, Cause: cause, Generation: stalled,
		Background: true, Kinds: []string{"subagent"}, Reported: true})
	h.wantEndedLine(cause)
	release()
	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Fatalf("the compaction whose process the backstop let go answered %v, want ErrCompactProcessGone", err)
	}
	h.m.Wait()
	told := h.wantRelaunchTold("Your previous process ended because " + cause + ". " + saysNoTurn)
	if strings.Contains(told, "its turn showed no progress") {
		t.Errorf("the relaunched claim was told %q, want no word of a turn that showed no progress", told)
	}
}

// A death whose relaunch the wake pacing parks, over a ready claim whose session was being
// compacted, records nothing: the process never ran a turn, reported nothing and was in none. The
// death finds nothing to record, so the let-go at the wake's turn decides the record again, with
// the claim still in the working the park left it in and the compaction long dropped
// (compactionLostProcess). What it reads that working as is the dropped compaction, kept for that
// let-go (Machine.lostCompaction): read as a turn, the wake's turn would record one the process was
// never in.
func TestARelaunchRecordsNoTurnAtAParkedWakesTurnAfterACompactionLostItsProcess(t *testing.T) {
	h := pacedHarness(t, wakeRate)
	h.reach(StateReady)
	release, compacted := h.compactHeld()

	h.observe(runtime.Gone)
	waiting := h.wantWaitingWake(WakeLaunch)
	release()
	if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
		t.Fatalf("the compaction whose process died answered %v, want ErrCompactProcessGone", err)
	}
	h.m.Wait()
	h.wantState(StateWorking)
	h.wantNoEnded()

	h.advance(waiting.At.Sub(h.clock.Now()))

	h.wantState(StateLaunching)
	h.wantNoEnded()
}

// A real death of a process that a false death during a compaction had been taken for records
// whether a turn ran when it died, and the relaunched process is told so: a death in a turn that
// started after the false death is recorded as a death that cut that turn off, and the relaunch
// says the turn was interrupted; a death before any turn is recorded as one that cut none, and the
// relaunch says it was in none. The claim is idle, its process's own report names a subagent, and
// its session is being compacted when the process is reported gone: the gone verdict drops the
// compaction with the process and keeps it on the machine (judge, compactionLostProcess,
// Machine.lostCompaction), so the false death records no turn. The pacing parks its relaunch,
// whose turn the lifecycle recheck refuses, so the claim stands working over the process, and a
// read then finds the process running, which ends the death and, where no turn has cleared the
// dropped compaction, puts it back in flight, since it is still held (ReadProcess,
// returnDroppedCompaction). In every row the compaction is held running until after the real death
// has relaunched the claim, so no end of it moves the claim first; its end then finds no
// compaction of the claim's and answers ErrCompactProcessGone (ownsCompaction).
//
// What the real death records of the working the claim stands in is endState's to read, and a
// compaction with no turn started under it, in flight or dropped, reads that working as the idle
// the compaction took the claim from. A turn that starts over the claim clears the dropped one
// (turnStartedWhileBusy, as turnStarted and turnEnded clear it at a turn's start over a ready or
// idle claim and at a turn's end), and a turn that starts under the one in flight is marked on it
// (turnStartedWhileBusy, compacting.inTurn), so the death in that turn is recorded as one that
// cut it off (endState). The first row's turn starts between the false death and the read, while
// the dropped compaction stands, so only that start's clear keeps the turn from being read as the
// idle, and the read finds no compaction to put back. The second row's starts after the read put
// the compaction back in flight, so the turn is marked on it, and the real death drops it again
// with that mark. With no turn started, the read puts the compaction back and the real death
// drops it again with no turn under it, so the third row's death is recorded as no turn.
//
// The negative controls: without the three clears and without the give-back, the first and second
// rows fail, the death recorded as one that cut no turn; with the clears of Machine.lostCompaction
// taken out of turnStarted, turnStartedWhileBusy and turnEnded, the first row fails; and with a
// plain clear of Machine.lostCompaction in reportedProcess's running branch in place of those
// three clears, the third row fails, the death recorded as one that cut a turn though no turn ran.
func TestARealDeathAfterAFalseDeathDuringACompactionRecordsWhetherATurnRan(t *testing.T) {
	for _, tc := range []struct {
		name string
		// turn starts a turn over the claim before the real death, and before starts it before
		// the running read rather than after it.
		turn, before bool
		says         string
	}{
		{name: "a turn started before the running read", turn: true, before: true, says: saysTurnCut},
		{name: "a turn started after the running read", turn: true, says: saysTurnCut},
		{name: "no turn", says: saysNoTurn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := pacedHarness(t, wakeRate)
			h.reach(StateIdle)
			h.reportActivity("subagent")
			release, compacted := h.compactHeld()
			kept := h.locator()
			store := &unansweredCheckLaunchStore{memStore: h.store}
			h.m.deps.Store = store

			h.observe(runtime.Gone)
			waiting := h.wantWaitingWake(WakeLaunch)
			if e := h.claim().EndedWork; !e.Died || e.Turn || e.Generation != h.generation() {
				t.Fatalf("premise: the false death recorded %+v, want a death of launch %d that cut off no turn", e, h.generation())
			}
			store.failing = true
			h.advance(waiting.At.Sub(h.clock.Now()))
			store.failing = false
			if view := h.m.View(); view.State != StateWorking || view.Locator == nil || *view.Locator != kept || view.WakeWaiting != nil {
				t.Fatalf("premise: after the refused relaunch the claim is %s over %+v naming wake %+v, want it working over %+v naming none",
					view.State, view.Locator, view.WakeWaiting, kept)
			}
			if tc.turn && tc.before {
				h.must(StreamTurnStart{Claim: h.token})
			}
			readRunning(t, h)
			if c := h.claim(); c.State != StateWorking || c.Locator == nil || *c.Locator != kept || c.ProcessGone {
				t.Fatalf("premise: after the read the claim is %s over %+v with ProcessGone %v, want it working over the process the read found running, %+v",
					c.State, c.Locator, c.ProcessGone, kept)
			}
			if tc.turn && !tc.before {
				h.must(StreamTurnStart{Claim: h.token})
			}

			died := h.generation()
			h.observe(runtime.Gone)
			h.advanceToTurn(h.m)

			h.wantState(StateLaunching)
			for whose, c := range map[string]Claim{"the claim": h.claim(), "the store": h.store.load(h.token)} {
				if e := c.EndedWork; !e.Died || e.Generation != died || e.Turn != tc.turn {
					t.Errorf("%s records the real death as %+v, want the death of launch %d with Turn %t", whose, e, died, tc.turn)
				}
			}
			h.wantRelaunchTold(tc.says)
			release()
			if err := <-compacted; !errors.Is(err, ErrCompactProcessGone) {
				t.Errorf("the compaction held through the real death answered %v, want ErrCompactProcessGone", err)
			}
		})
	}
}

// A suspension held for a turn runs at that turn's end (turnEnded), and its stop cuts off no turn:
// the turn is over, so the record reads the claim as the idle that end gives it
// (suspendHeldAtEnd, endState), and the task that turn confirmed is no task cut off in its turn.
// The resumed process is told it was in no turn. The control is the same hold landing at its
// deadline while the turn still runs, which cuts that turn and its task off (suspendAtTimeout),
// and the resumed process is told so in front of the task taken back from it.
func TestARelaunchRecordsNoTurnForAHoldThatLandsAtTheTurnsEnd(t *testing.T) {
	for _, tc := range []struct {
		name string
		land func(h *harness)
		turn bool
		says string
	}{
		{name: "at the turn's end", land: func(h *harness) { h.must(StreamTurnEnd{Claim: h.token}) }, says: saysNoTurn},
		{name: "at the hold's deadline, in the turn", land: func(h *harness) { h.advance(testStop) }, turn: true, says: saysTaskTurn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.reach(StateWorking)
			h.reportActivity("subagent")
			held := RequestSuspend{Claim: h.token, By: SuspendedByOperator, Reason: "the operator is draining the daemon"}
			if err := h.handle(held); !errors.Is(err, ErrSuspendHeld) {
				t.Fatalf("the suspension answered %v, want it held for the turn's end", err)
			}
			stopped := h.generation()

			tc.land(h)

			h.wantState(StateSuspended)
			cause := endSuspended(SuspendedByOperator)
			h.wantEnded(EndedWork{At: h.clock.Now(), Cause: cause, Generation: stopped, Turn: tc.turn, TaskTurn: tc.turn,
				Background: true, Kinds: []string{"subagent"}, Reported: true})
			h.wantEndedLine(cause)
			sent := len(h.prompts())
			h.must(RequestResume{Claim: h.token, By: SuspendedByOperator})
			h.reach(StateReady)
			told := h.wantPrompts(sent + 1)[sent]
			if !strings.Contains(told.Message, tc.says) {
				t.Errorf("the resumed claim was sent %+v, want it to say %q", told, tc.says)
			}
			if !tc.turn && strings.Contains(told.Message, saysTaskTurn) {
				t.Errorf("the resumed claim was sent %+v, want no word of a turn of its task cut off", told)
			}
		})
	}
}

// idleWithItsResultToCome is an idle claim holding its task confirmed: the agent's turn on the
// task it was handed ended before Oh My Pi said which turn that prompt's was, so settle retired
// nothing (turnEndsWithItsResultToCome). Its process's own report, read after that turn began,
// names background work of the kinds given, or none running when it names none. task is the text
// the task was queued with.
func idleWithItsResultToCome(t *testing.T, kinds ...string) (h *harness, task string) {
	t.Helper()
	h = newHarness(t)
	h.reach(StateIdle)
	h.turnEndsWithItsResultToCome(h.taskTheAgentTook())
	h.advance(time.Second)
	h.reportActivity(kinds...)
	return h, h.pending().Task
}

// A let-go whose own decision takes back the task the claim holds confirmed records that the
// task's turn was cut off, whatever the claim's state. The claim is idle with its task confirmed,
// that turn's prompt's result still to come, and its report of that turn names a subagent or says
// nothing runs (idleWithItsResultToCome). A death, a repoint, a stale-plugin relaunch and a
// displacement each take that task back (interrupted: died, and replaceNow for the other three),
// and each records its own cause, the task's turn and no running turn, with what the report named
// (EndedWork.TaskTurn without Turn: recordEnd, recordGoneEnd). Where the report says nothing
// runs, that take-back is the whole of what the record holds, and the record is written all the
// same. The relaunched process is then sent the task behind that record's sentence: its turn on
// the task was interrupted, why, and the subagent where the report named one. It is never told
// that the daemon has no report of that turn, nor that no cause was recorded, which is what a task
// taken back with no record of its own let-go is told (interruptedTask under an older record's
// cause, or none).
func TestARelaunchRecordsTheTaskTakenBackFromATurnWhoseResultWasStillToCome(t *testing.T) {
	for _, report := range []struct {
		name  string
		kinds []string
		// says and saysNot are what the relaunched process's prompt says of that background work,
		// and does not say.
		says, saysNot []string
	}{
		{name: "its report names a subagent", kinds: []string{"subagent"}, says: []string{saysSubagentStopped}},
		{name: "its report says nothing runs", saysNot: []string{"stopped with that process"}},
	} {
		for _, tc := range []struct {
			name      string
			end       func(h *harness)
			cause     string
			died      bool
			displaced bool
		}{
			{name: "a death", end: func(h *harness) { h.observe(runtime.Gone) },
				cause: endDied(runtime.Observation{Kind: runtime.Gone}), died: true},
			{name: "a repoint", end: func(h *harness) { h.observe(runtime.StaleAddress) }, cause: endRepointed},
			{name: "a stale-plugin relaunch", end: func(h *harness) {
				// The harness's register() walk records h.deps's contract, so the relaunched
				// process comes up on the contract this daemon now speaks.
				h.deps.PluginContract, h.m.deps.PluginContract = 25, 25
				h.must(StalePlugin{Claim: h.token, Trigger: "sweep"})
			}, cause: endStalePlugin},
			{name: "a displacement", end: func(h *harness) { h.observeDisplaced(runtime.Gone) }, cause: endDisplaced, displaced: true},
		} {
			t.Run(tc.name+": "+report.name, func(t *testing.T) {
				h, task := idleWithItsResultToCome(t, report.kinds...)
				cutOff, at := h.generation(), h.clock.Now()

				tc.end(h)

				h.wantState(StateLaunching)
				if p := h.pending(); !p.Interrupted || !p.ConfirmedAt.IsZero() {
					t.Fatalf("the task after the let-go is %+v, want it taken back", p)
				}
				h.wantEnded(EndedWork{At: at, Cause: tc.cause, Died: tc.died, Displaced: tc.displaced, Generation: cutOff, TaskTurn: true,
					Background: len(report.kinds) > 0, Kinds: report.kinds, Reported: true})
				sent := len(h.prompts())
				h.relaunched()
				h.m.Wait()
				told := h.wantPrompts(sent + 1)[sent]
				if told.DeliveryID != h.pending().ID || !strings.HasSuffix(told.Message, "\n\n"+task) {
					t.Fatalf("the relaunched claim was sent %+v, want the task taken back, %q, behind the sentence of its let-go", told, task)
				}
				wantSays(t, told.Message, append([]string{saysTaskTurn, "Your process ended because " + tc.cause + ".", saysTurnGone},
					report.says...)...)
				wantSaysNot(t, told.Message, append([]string{saysNoReport, "the daemon recorded no cause"}, report.saysNot...)...)
				h.wantEndedLine(tc.cause)
			})
		}
	}
}

// The control: an operator's suspension of the same idle claim, its report naming a subagent, is
// decided at once, with no turn to hold it for (suspend, suspendNow), and its let-go takes no task
// back. So the record names the suspension, the subagent and the report, and neither a turn nor
// the task's turn; the task the turn confirmed is retired once the let-go has ended the wait for
// its prompt's result (settle); and the record is told as that of a process that was in no turn.
func TestARelaunchRecordsNoTaskTurnForAnIdleClaimsSuspensionThatTakesNothingBack(t *testing.T) {
	h, _ := idleWithItsResultToCome(t, "subagent")
	stopped, at := h.generation(), h.clock.Now()

	h.must(RequestSuspend{Claim: h.token, By: SuspendedByOperator, Reason: "the operator is draining the daemon"})

	h.wantState(StateSuspended)
	if p := h.claim().Pending; p != nil {
		t.Fatalf("the suspended claim holds %+v, want the task its turn confirmed retired rather than taken back", p)
	}
	cause := endSuspended(SuspendedByOperator)
	h.wantEnded(EndedWork{At: at, Cause: cause, Generation: stopped,
		Background: true, Kinds: []string{"subagent"}, Reported: true})
	h.wantEndedLine(cause)
	sentence := RelaunchSentence(h.claim().EndedWork)
	wantSays(t, sentence, saysNoTurn, saysSubagentStopped)
	wantSaysNot(t, sentence, saysTaskTurn, saysTurnCut)
}
