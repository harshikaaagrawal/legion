package supervise

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
	"github.com/sjawhar/legion/daemon/internal/wait"
	"github.com/sjawhar/legion/daemon/internal/wakepace"
)

// The tree lifecycle (internal/treelifecycle) is the store's barrier between a tree's runnable
// work and its cleanup, under every runtime. A claim is bound to its tree's open epoch when it is
// admitted (Store.AdmitClaim) and every launch rechecks that binding (Store.CheckLaunch) before it
// persists StateLaunching or calls the runtime. A reserved cleanup answers either with
// treelifecycle.ErrCleanupReserved, a wait that charges no budget and changes nothing but a claim
// whose process a retirement already stopped (relaunchRefused); the start that met it retries once
// the cleanup confirmed and a fresh admission opened the next epoch.

// StartWork is the work a workflow start brings its claim back for: the phase and the run its
// outbox row was queued for (record.SuperviseRequest's Phase and Generation), which the spawn, the
// rule's resume and the retry it asks for carry (RequestSpawn, RequestRuleResume, RequestRetry).
// The start's runner judges it on its own read of the issue, which the workflow's move of the
// issue does not wait on: a move that commits after that read and before the claim is brought back
// would leave a process started for work the issue has left, which nothing then stops, since no
// move stops a worker. So the machine judges it again under its own lock, with the one answer a
// queued task is judged by (Deps.PhaseHolds): where the request brings the claim back (startHolds),
// and where each wait of the launch it raised ends (startLeftWhileParked), for which the claim
// keeps it, written with its launching write (Claim.Start). The zero StartWork — an operator's
// request, a start of no phase — is judged by nothing.
//
// Agent is the agent of the step the start is a run of (record.SuperviseRequest.Agent,
// plan.Agent.ID), "" for a start of no step's agent. The admission that brings the claim back
// leaves the claim's session behind first where it is another agent's, and records Agent as the
// agent of the session it begins or takes (Claim.SessionAgent, revive). The claim keeps the
// start's phase and run (Claim.Start) and not its agent, which that record holds: a launch's wait
// judges the work, and the session's agent is decided at the admission alone.
type StartWork struct {
	Phase      phase.Phase
	Generation uint64
	Agent      plan.AgentID
}

// kept is start as the claim keeps it (Claim.Start): its phase and run, with no agent.
func (start StartWork) kept() StartWork {
	start.Agent = ""
	return start
}

// ErrStartLeft is a start the machine judged no longer the work of its claim's issue
// (startHolds): the issue has left the phase or the run the start was queued for. The decision
// changes nothing of the claim and starts no process; the start's runner starts no process
// either, and finishes its row once the claim has taken any re-admission the row carries
// (Machine.TakeReadmission), which can end a hold of its failed launches (internal/daemon's
// outbox).
var ErrStartLeft = errors.New("the issue has left the phase or the run this start was queued for")

// startHolds is ErrStartLeft where start's work is not the work of the claim's issue now, nil where
// it is or names none, and the read's error where the record could not be read. It runs under the
// machine's lock, before anything of the claim changes.
func (m *Machine) startHolds(ctx context.Context, start StartWork) error {
	holds, err := m.phaseHolds(ctx, Delivery{Phase: start.Phase, Generation: start.Generation})
	if err != nil {
		return err
	}
	if !holds {
		return fmt.Errorf("start of %s for phase %s of run %d: %w", m.claim.Token, start.Phase, start.Generation, ErrStartLeft)
	}
	return nil
}

// revive binds an explicitly spawned, resumed or retried claim to the open tree epoch before
// launching. In-lifetime recovery only rechecks the bound epoch (checkLaunch), so an old launch
// cannot cross a cleanup confirmation into a later admission. request names the decision that
// brings the claim back, for a refusal and the line. exempt is whether the request that asked for
// it is one the wake pacing never makes wait (exemptWake); every caller reads it from its own
// event, so a request that carries no such field is paced. place is the place the request's
// caller already took for this launch in the pacing (RequestSpawn.Place), nil for every request
// that took none (launchAfter). start is the work a workflow start brings the claim back for,
// which its caller has judged already (startHolds), and the zero StartWork for an operator's
// request: the admission writes its phase and run as the claim's (Claim.Start), so each wait of
// the launch is judged where it ends (startLeftWhileParked), and an admission the lifecycle
// refuses leaves the claim's own as it was.
//
// admitted, where a caller gives one, runs once the admission has bound the claim and before
// anything else of the start: it is where a caller puts what it may change only for a claim
// that is being run again, since an admission the lifecycle refuses leaves the claim exactly as
// it was (retry, whose failure record, budgets and new session go there).
//
// A decision that brings the claim back leaves its session behind here, for both causes: a session
// that is another agent's than start's (SessionOfAnotherAgent), and a session a caller asks to
// leave for a new one (newSession, retry's fresh session), another agent's reason winning where
// both hold. The forget is written on the claim the admission writes (forgetStored), so a relaunch
// from the row before the launch's first write spawns start's agent in a session of its own and
// never resumes the one left behind. A start that names an agent for a claim holding no session
// leaves no session but has the admission record that agent the same way, so a never-launched
// claim's row names its first agent. A caller that asks to resume a session the claim does not hold
// refuses nothing the admission will leave (resumeRefusal). A session the claim does not hold is
// left only once nothing of its role still leads to the process under it (mayForget), which is
// judged before the admission; until then the
// decision is refused and the claim left as it was. A refused admission leaves the session and the
// record of its agent as they were, as it leaves the rest of the claim, so the agent that session
// is of still resumes it at its own next start. It runs only on a claim that runs nothing —
// queued, suspended, failed or retired — so the forget writes no record of a process that still
// runs.
//
// The claims it starts — spawned, resumed, retried, a suspended claim given a task — record no
// process, so its launch lets none go and records nothing of one (noEnd). Each was raised by a
// request, which the pod's start gate puts first among the starts waiting in the claim's pod
// (launchAfter's requested, podQueue.next).
//
// The admission writes the claim as memory holds it, normalized as every claim write is
// (stored), so one that lands is the repair of any claim write the machine owed
// (settleOwedWrite), unless a pause's stop is owed, which only its own transaction records
// (putStops). Its failure is put to the rule (writeFailed), but for the tree lifecycle's own
// answers, which keep their handling: a reserved cleanup, a lifecycle that is absent, its row
// missing among them, or one whose cleanup is confirmed is returned as it is, the claim left
// exactly as it was. A failure the rule owes owes nothing: nothing of this decision has reached
// memory before the admission lands — the forget, the record of
// start's agent and admitted all run after it — so memory is what the row holds.
//
// A revive in the window after a refused claim write's read makes no write and is made again at the
// window's end (reviveAfterWindow).
func (m *Machine) revive(ctx context.Context, request string, exempt bool, place *wakepace.Place, start StartWork, newSession string, admitted func()) error {
	another := m.claim.SessionOfAnotherAgent(start.Agent)
	leave := another || newSession != ""
	if leave {
		if err := m.mayForget(ctx, request); err != nil {
			return err
		}
	}
	if until, waits := m.writesWait(); waits {
		m.reviveAfterWindow(until, request, exempt, start, newSession, admitted)
		return nil
	}
	// The admission writes the claim row alone, so a take-back the claim must carry goes first
	// (carryPending, writeCarried).
	if err := m.writeCarried(ctx); err != nil {
		return err
	}
	c := m.stored()
	c.Start = start.kept()
	held := m.claim.SessionAgent
	var abandoned AbandonedSession
	if leave {
		why := newSession
		if another {
			why = fmt.Sprintf("the step it was started for is another agent's (%s) than the one whose session it held (%s)",
				start.Agent, held)
		}
		abandoned = m.abandonedSession(why)
	}
	if start.Agent != "" {
		c.SessionAgent = start.Agent
	}
	if leave {
		forgetStored(&c, abandoned)
	}
	// A refusal this decision met stands for the admission too, which reaches no store.
	bound, err := Claim{}, m.withheld()
	if err == nil {
		bound, err = m.deps.Store.AdmitClaim(ctx, c)
	}
	switch {
	case errors.Is(err, treelifecycle.ErrCleanupReserved), errors.Is(err, treelifecycle.ErrLifecycleAbsent),
		errors.Is(err, treelifecycle.ErrLifecycleClosed):
		return err
	case err != nil:
		m.recorded(ctx, err)
		return m.writeFailed("AdmitClaim", err)
	}
	m.rowState = bound.State
	if len(m.owedStops()) == 0 {
		m.settleOwedWrite(ctx, "AdmitClaim")
	}
	m.recorded(ctx, nil)
	m.claim.TreeEpoch, m.claim.Start = bound.TreeEpoch, start.kept()
	if another {
		m.log.Info("supervise: the step this start is for is another agent's than the one whose session the claim holds, so it starts in a new session",
			"request", request, "agent", start.Agent, "sessionAgent", held, "session", m.claim.Session)
		// The cause of a forget the machine keeps is the earlier agent's too, where its fresh session
		// never registered (Machine.lostCause): the new agent's launch is built with none, even where
		// no session was dropped.
		m.lostCause = ""
	}
	if leave {
		// The forget the admission wrote on the row now reaches memory (forget).
		m.forget(abandoned)
	}
	if start.Agent != "" {
		m.claim.SessionAgent = start.Agent
	}
	if admitted != nil {
		admitted()
	}
	return m.launchAfter(ctx, false, exempt, true, place, noEnd)
}

// SessionOfAnotherAgent is whether the claim's session is the session of another agent than agent,
// the agent of the step a start is a run of (StartWork.Agent): both are recorded and they differ.
// A start that names no agent, and a claim that records none, take the session the claim holds.
func (c Claim) SessionOfAnotherAgent(agent plan.AgentID) bool {
	return otherAgent(c.SessionAgent, agent)
}

// otherAgent is whether held, an agent a claim recorded, and agent are two agents: both are
// recorded, since "" names none (plan.AgentID), and they differ.
func otherAgent(held, agent plan.AgentID) bool {
	return agent != "" && held != "" && held != agent
}

// reviveAfterWindow is a revive that met the window after a refused claim write's read. Its
// admission reaches no store before until, the window's end, and a launch with no admission starts
// nothing, so the revive is made again then, as the request asked it (request, exempt, admitted),
// over the claim as the request found it: the state is put back first, so the admission writes what
// the request's own would have written, and one the tree lifecycle refuses leaves the claim exactly
// as it was (revive). Whether the session is another agent's is judged again then, over the claim
// the window's end finds, as the request's own revive judges it. Until then the claim waits
// launching with no process (relaunchLater), as a launch whose launching write the window held
// waits (writeTry): a second request finds a launch under way, as it would with no window, a stop
// ends the wait (letGo), a suspension is held and ends it at its turn (holdSuspendUntilReady,
// relaunchAgain), and a restart, which loses the wait with the rest of memory, takes the claim up
// from its row. The place in the pacing a request carried is given up as its decision ends
// (leaveUntaken), and the launch takes a place of its own at its turn.
//
// The window, the probe interval long, holds the revive itself, before the admission writes the
// request's start as the claim's (Claim.Start), so its end judges the start the request carried,
// kept with the retry, as the request's own decision judges it (startHolds), not as the end of the
// launch's other waits judges the claim's start (startLeftWhileParked): a start whose work the
// issue left meanwhile leaves the claim as the request found it, with no process started, whatever
// task the claim holds, and a read that fails is tried again at the probe interval.
//
// The request is answered with no error, since its launch is the machine's to make now. A wait
// would leave the launch to the requester, and a request the daemon posts to the machine has none
// who asks again: the supervisor logs a decision's error and drops the event (internal/daemon's
// decisionFailed), which is what the boot's spawn of a released launch met. A launching write the
// window holds back needs nothing of this: its launch is tried again at the probe interval from
// that try (writeTry, relaunchAtProbe), which is past the window's end already.
func (m *Machine) reviveAfterWindow(until time.Time, request string, exempt bool, start StartWork, newSession string, admitted func()) {
	found := m.claim.State
	m.log.Info("supervise: the launch waits out the window after a refused claim write; it is made at the window's end",
		"request", request, "state", found, "writesWaitUntil", until)
	m.relaunchLater(until.Sub(m.deps.Clock.Now()), WakeLaunch, func(ctx context.Context) error {
		m.claim.State = found
		switch err := m.startHolds(ctx, start); {
		case errors.Is(err, ErrStartLeft):
			m.log.Info("supervise: the start whose launch waited out the window is of work its issue has left; the claim stays as the request found it, with no process started",
				"state", found, "error", err)
			return nil
		case err != nil:
			m.log.Warn("supervise: the read of the work of the start whose launch waited out the window failed; it is read again at the probe interval",
				"state", found, "error", err)
			m.reviveAfterWindow(m.deps.Clock.Now().Add(m.deps.Timeouts.Probe), request, exempt, start, newSession, admitted)
			return nil
		}
		return m.revive(ctx, request, exempt, nil, start, newSession, admitted)
	})
}

// checkLaunch is the lifecycle recheck every launch makes first: a claim whose tree cleanup is
// reserved, or whose bound epoch is no longer the open one, starts nothing and changes nothing, so
// a relaunch refused here charges no budget.
func (m *Machine) checkLaunch(ctx context.Context) error {
	return m.deps.Store.CheckLaunch(ctx, m.claim)
}

// relaunchRefused is a relaunch checkLaunch refused, relaunch the call that made it
// (relaunchAfterFailure, launchAfter, runWake) and so the one to try again, and kind the wake kind
// the refused launch waits under, which the retry records with it (relaunchLater): the lane's own
// kind for a launch of the stale-plugin lane, WakeLaunch for every other. A claim that records
// its process, or runs none — a spawn, a resume, a retry — is left exactly as it was: the error
// goes back to whoever asked for it, and this writes nothing, arms nothing and starts nothing.
//
// A claim that records its process is left stored working over it where a death or a
// displacement raised the relaunch, and nothing of the claim is written to say so: this
// refusal is one of the windows Claim.ProcessGone is read for, and what that field is and
// what reads it is written there. It is no record this refusal makes, and none it clears —
// the report that raised the relaunch made it, and the next report of the same process, the
// one that raises the relaunch again, is what changes it.
//
// The credit of the refresh gate a machine may hold goes back at the end of the decision this
// refusal belongs to, which is where every credit of this lane goes back (endRefreshLane,
// dispatch://INFRA-2712 R1), unless a launch of the lane is still owed there (laneLaunchOwed).
// This is the refusal of every launch there is, wherever it came from — the launch path's own
// pre-check, the recheck the wake's turn makes and the relaunch a failure raises (launchAfter,
// runWake, relaunchAfterFailure) — and a refused launch raises no wake. So a refused launch of
// the stale-plugin lane keeps its credit only through the retry this arms, which records the
// lane's kind and owes the launch that credit was admitted on; a refusal that arms no retry, or
// that suspends the claim, owes the lane nothing, and the credit goes back as the decision ends.
//
// No refresh wake can be waiting on the machine when this runs, and the refusal parks none, so
// the retry is the one thing the credit of a refused launch of this lane can be held for: a
// credit is taken over a claim that holds no wake at all (refreshPlugin's own guard), the turn of
// a parked wake takes it off the machine before anything is rechecked (wakeNow,
// runParkedLaunchNow), and no decision of this package raises a launch over one still waiting
// (endRefreshLane lists them).
//
// Why the retry such a refusal may arm carries the intent, and what holding the credit through
// it costs the gate, is where retryHolding and the gate state it (retryHolding, RefreshGate): the
// launch that retry makes then waits under the lane that raised it rather than under the launch
// kind every other launch takes (reserveWake, dispatch://INFRA-2712 R4). A retry armed here with
// the bare relaunch would park under `launch`, where the reader this kind exists for counts no
// refresh of a claim the lane is still working through, and where the machine holds no credit for
// it, so a relaunch of the lane would wait in the pacing outside the gate's bound
// (api.State.ClaimsToRefresh, laneLaunchOwed).
//
// Two roads reach this line with an intent on the machine, and each is a retry of this lane
// refused a second time: the retry a failed write of StateLaunching or an unanswered hold of the
// session armed (launchTries, relaunchAtProbe), and the retry the refused turn of this lane's own
// parked wake armed (runWake). Both put the intent back as they run and raise the same launch
// anew from the top, whose own lifecycle check is refused here (launchAfter, retryHolding).
//
// The other two callers hold no intent where they refuse, so the wrapping is inert for them.
// The wake's turn took the intent off the wake it was parked with and puts it back only past
// both steps, which is past this refusal, so that caller wraps the intent its own wake carried
// (runWake, holdPluginRelaunch). A relaunch after a launch failure is no relaunch of this lane
// at all: the charged road a stale registration takes raises none, and nothing else of that
// path does either (relaunchAfterFailure, staleRegistration).
//
// What one refused relaunch leaves behind is put right by the caller that left it, never here.
// The one such thing is the watch a park took off the process the relaunch was to replace, and
// it belongs to the launch the wake pacing held: that turn is where it is armed again (runWake,
// watchAgain). This is the refusal of every launch there is — launchAfter's own pre-check, a
// relaunch after a failure, a refused retry or resume over a claim that runs no process — and
// those launches park nothing, so arming a timer for one would arm what the fence has just
// fired.
//
// No plugin mark is touched here, by this refusal or by any other. A stale-plugin relaunch
// writes PluginRelaunchFor where its launch starts the process that replaces the stale one
// (launchNow, commitPluginRelaunch), so a refused relaunch has written none, and the mark the
// claim carries names the relaunch that did run — which is what the charged second stale
// registration in a row rests on (staleRegistration).
//
// A live claim that records none has already let its process go: a retirement's relaunch whose
// stop already ended the process (the registration deadline and a prompt retirement check before
// they stop, so the check failed while the stop waited out its grace), or a launch whose write
// failed, waiting (relaunchLater). A claim left there would have nothing watching or relaunching
// it. A reserved cleanup suspends it for the daemon, its session kept, for the tree's close to
// retire. Any other failure is not the tree's — a store that did not answer — and ends nothing:
// the relaunch waits (retryLaunchAtProbe), as a stop that fails does.
func (m *Machine) relaunchRefused(ctx context.Context, kind WakeKind, relaunch func(context.Context) error, err error) error {
	if m.claim.Locator != nil || !slices.Contains(live, m.claim.State) {
		return err
	}
	if errors.Is(err, treelifecycle.ErrCleanupReserved) {
		m.log.Warn("supervise: the tree's cleanup is reserved and the retired process is stopped; suspending the claim for the tree's close", "error", err)
		return errors.Join(err, m.suspended(ctx, SuspendedByDaemon, nil, stopOwed))
	}
	m.log.Warn("supervise: the lifecycle check of the retired process's relaunch failed; trying it again at the probe interval", "error", err)
	return m.retryLaunchAtProbe(ctx, kind, relaunch, err)
}

// retryLaunchAtProbe is the end of a launch a check before its start could not make — the
// lifecycle recheck (relaunchRefused), a read of the start's work or of the task the claim holds
// (startReadFailed) — over a claim with no process whose launch is the machine's to make, once its
// caller has written its own line: the launch is tried again at the probe interval with relaunch,
// recorded under kind, holding the intent the launch carried (retryHolding), and the claim is
// written launching (relaunchLater). It answers the decision that raised the launch err, with
// whatever that write answered.
func (m *Machine) retryLaunchAtProbe(ctx context.Context, kind WakeKind, relaunch func(context.Context) error, err error) error {
	m.relaunchLater(m.deps.Timeouts.Probe, kind, m.retryHolding(m.pluginRelaunch, relaunch))
	return errors.Join(err, m.persist(ctx))
}

// watchAgain arms again what watches the process the claim records, where that is not armed: the
// timers the claim's state calls for, which are the ones a restart reading this claim back from
// the store would arm for it (NewMachine), and the bound an outstanding prompt waits for its turn
// on. Its callers are a parked launch's turn that launches nothing — the lifecycle refusal it
// meets and a plugin refresh whose fact is gone (runWake) — and a report that finds the process
// running while a death's relaunch waits (dropOutlivedRelaunch), each over a claim that keeps its
// process with the launch that was to replace it gone: the park disarmed the boot interval, the
// registration deadline, the probe interval and the turn bound of that process (waitOnMachine),
// the claim keeps it and the wake is spent, so a booting process whose agent never registers
// would meet no deadline and an outstanding prompt would wait for its turn on nothing. The next
// paragraph gives the rule for each of an outstanding prompt's two states.
//
// A claim still coming up is watched by its boot interval and its registration deadline, a
// registered one by the deadline alone, and a claim whose agent is ready by neither: a live
// session is watched by the runtime's sweep (observe) and by its own connection, and the probe
// interval is an uncertain answer's retry rather than a watch of the claim's — the sweep asks
// again at its own pass. The turn bound goes with them for a prompt of the task outstanding with
// no turn started on it (Machine.outstanding), in either of its states: one Oh My Pi acknowledged
// (acked), or one held, whose frame the daemon wrote and whose reply did not come
// (keepHeldPrompt). It is armed for the same RPC wait that prompt was given, so one the agent never
// turned on still ends rather than waiting for ever: an acknowledged one is charged, and a held one
// is sent again under its id, charged nothing (noTurn). A process the daemon already found gone
// cannot start a turn (Machine.processGone), so the bound is not armed again over it: doing so
// would charge a prompt failure for a process that no longer exists.
//
// A timer already armed keeps the moment it already holds: the park takes only the four timers
// above, so whatever the claim still holds is a watch nothing of this launch disturbed, and
// arming again over it would hand the process a fresh boot interval and a fresh deadline at
// every refusal.
func (m *Machine) watchAgain() {
	if m.claim.Locator == nil {
		return
	}
	armed := func(kind TimerKind) bool {
		_, ok := m.timers[kind]
		return ok
	}
	switch m.claim.State {
	case StateLaunching, StateShimConnected:
		if !armed(TimerBoot) {
			m.arm(TimerBoot, m.deps.Timeouts.Boot, "")
		}
		if !armed(TimerRegistration) {
			m.armRegistration()
		}
	case StateRegistered:
		if !armed(TimerRegistration) {
			m.armRegistration()
		}
	}
	if p := m.claim.Pending; p != nil && !m.processGone && m.outstandingPrompt(p.ID) && p.ConfirmedAt.IsZero() && !armed(TimerTurn) {
		m.arm(TimerTurn, m.deps.Timeouts.RPC, p.ID)
	}
}

// waitingRelaunch is the relaunch relaunchLater left waiting (Machine.relaunch): retry is the
// call TimerRelaunch makes again, and kind the wake kind relaunchLater's caller recorded for the
// launch it retries, which is the stale-plugin lane's own for a retry of that lane's launch and
// WakeLaunch for every other. The two are one value so that one assignment sets both and one
// clears both, and neither is left standing without the other. kind is the caller's argument, not
// read off the intent retry restores, so the two agree only because each caller of relaunchLater
// passes that intent's kind (relaunchLater).
type waitingRelaunch struct {
	retry func(context.Context) error
	kind  WakeKind
	// until is the moment a launch held for its claim's failed launches may run
	// (waitOutLaunchFailures), which a retry a person or the controller asks puts the hold back
	// at where it launched nothing (retryHeldLaunch); the zero time for every other retry.
	until time.Time
}

// relaunchLater leaves a claim whose process is already let go waiting launching with no process,
// its task kept, and tries relaunch again after wait (TimerRelaunch, relaunchAgain): a relaunch
// whose lifecycle check the store did not answer (relaunchRefused), or a launch whose write failed
// or whose hold of the session the store did not answer (relaunchAtProbe), each at the probe
// interval, a start the session store could not answer or that waits for its pod's update
// round, each at its own minute (startWaitsForStore, startWaitsForPodRound), a row the rebuild
// after a refused claim write found naming a launch no process carries, at the probe interval
// (rebuild), a request's revive the window after a refused claim write held back, at the
// window's end (reviveAfterWindow), and a launch held for its claim's failed launches, at the
// moment the oldest of them is an hour old (waitOutLaunchFailures). Nothing else would relaunch
// such a claim before a restart, which takes it up from what the store last holds.
//
// kind is the wake kind of the launch relaunch retries, recorded with it. A retry of a launch of
// the stale-plugin lane is that lane's launch still owed, so the machine keeps the credit of the
// refresh gate that launch was admitted on until the retry is dropped, or runs and leaves nothing
// of that launch owed (laneLaunchOwed, endRefreshLane). Nothing here reads kind off relaunch, and
// the intent relaunch restores is what decides the kind the launch it retries parks under
// (retryHolding, reserveWake), so each caller must pass the kind of that intent: the kind it
// waits under (pluginIntent.waitsUnder), which is WakeLaunch for a relaunch that restores none. A
// caller that passed another would park a wake of the lane with its credit given back, or hold a
// credit for a launch that is not the lane's. These are the callers, and what each passes:
//
//   - relaunchRefused records the kind its own callers hand it: launchAfter and
//     relaunchAfterFailure read it off the machine's intent, which the retry relaunchRefused arms
//     restores, and runWake passes its wake's kind, read where that wake was made off the intent
//     the wake's retry restores (reserveWake, heldTryWake, retryHolding).
//   - startReadFailed, a judge of a start's work whose read failed (startLeftWhileParked), records
//     the kind its caller hands it: launchAfter's, read off the machine's intent
//     (pluginIntent.waitsUnder); runWake's and podStartDue's, their wake's kind, read where that
//     wake was made as above (podStartDue's wake is always heldTryWake's, whose retry,
//     launchFromTop, restores the intent); and launchTries', the intent of the try's launch, which
//     its retry (launchFromTop) restores.
//   - reviveAfterWindow, whose read of the start's work at the window's end failed, arms itself
//     again under WakeLaunch, as below.
//   - relaunchAtProbe reads it off the intent of the try's launch, the one its retry restores
//     (launchFromTop).
//   - startWaitsForStore, startWaitsForPodRound and waitOutLaunchFailures pass WakeLaunch whatever
//     launch they retry, and their retries restore no intent: each waits on a fault outside the
//     daemon, on a pod's round or on the hour of a claim's failed launches, which can take hours or
//     takes one, and a credit held that long would stop the lane.
//   - rebuild and reviveAfterWindow pass WakeLaunch: the rebuild has given back the plugin intent
//     with everything else the refused decision held (giveBackHeld), and a request's revive
//     restores none.
func (m *Machine) relaunchLater(wait time.Duration, kind WakeKind, relaunch func(context.Context) error) {
	m.claim.State = StateLaunching
	m.relaunch = &waitingRelaunch{retry: relaunch, kind: kind}
	m.arm(TimerRelaunch, wait, "")
}

// relaunchAgain is the relaunch relaunchLater left waiting (TimerRelaunch). A suspension held
// meanwhile ends here, with no process left to stop, rather than in a relaunch — a stop that meets
// the relaunch it ends, which a project pause's stop owes the role (suspendedFor); otherwise the
// relaunch is tried again as it was first made, charged as that call charges it. Either way the
// retry is taken off the machine first, so the end of this decision holds the credit of a launch
// of the stale-plugin lane only for what this retry leaves owed: the wake its launch leaves on the
// machine, in the pacing or held by a gate, or a retry of its own (laneLaunchOwed).
func relaunchAgain(m *Machine, ctx context.Context, _ Event) error {
	relaunch := m.relaunch
	m.relaunch = nil
	if m.held != nil {
		return m.suspendedFor(ctx, *m.held, true, stopOwed)
	}
	return relaunch.retry(ctx)
}

// RunsNothing is whether the claim is in a state with no process of its own (RunsNothingStates):
// only such a claim may move to another tree.
func (c Claim) RunsNothing() bool { return slices.Contains(runsNothing, c.State) }

// Gone is whether the claim is suspended, failed or retired (GoneStates): its process has been
// let go, so a project's pause has nothing of it to stop.
func (c Claim) Gone() bool { return IsGone(c.State) }

// Retree re-points a claim to tree, the tree its issue belongs to now: a child of a closed tree
// re-admitted as a root of its own keeps its roles' claims, which still name the tree it left. The
// claim drops its old tree's epoch, so its next start binds the new tree's lifecycle and launches
// in the new tree's resources, and keeps its session: the session is the issue's, on the host under
// tmux, and under a sandbox in the runtime's session database (runtime.kubernetes.session_store
// postgres), which every tree's pods read, so it resumes in the new tree while the old tree
// lingers, whatever the old tree's cleanup takes. Only a claim that runs nothing is re-pointed; one
// whose process still runs in the old tree is a wait (wait.ErrWaiting): the new tree's start
// suspends it first, keeping its session, and waits for that suspension to land (the daemon's
// outbox, stopElsewhere).
func (m *Machine) Retree(ctx context.Context, tree string) error {
	m.mu.Lock()
	defer m.unlock()
	m.section = "Retree"
	if err := m.rereadWait(); err != nil {
		return err
	}
	if m.claim.Tree == tree {
		return nil
	}
	if !m.claim.RunsNothing() {
		return wait.Errorf("re-point claim %s from tree %s to %s: it is %s there", m.claim.Token, m.claim.Tree, tree, m.claim.State)
	}
	m.log.Info("supervise: the claim's issue moved to another tree", "from", m.claim.Tree, "to", tree)
	m.claim.Tree, m.claim.TreeEpoch = tree, 0
	return m.persist(ctx)
}
