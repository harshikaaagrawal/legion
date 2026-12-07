package supervise

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/sjawhar/legion/daemon/internal/runtime"
)

// A claim whose session a provider keeps refusing is compacted rather than started again: the
// session, its workspace and everything it knows stay, and what goes is the length of the
// transcript the provider is being asked to read (dispatch://INFRA-956 R3). `legion claims
// compact` and the controller's own compact both run it (api's compact), and this file is the
// machine's half: taking the claim, asking Oh My Pi for a handoff (runtime.Conn's Compact), and
// giving the claim back with its owed task sent again. Oh My Pi's `compact` is never asked for:
// Anthropic refuses its summary request for a long Claude session (dispatch://INFRA-5798).

// ErrCompactInstructions is a compaction asked for with nothing to write the handoff document
// to. The instructions are what keep the reviewer's entry in the document (api's
// compactInstructions), and a document that dropped it leaves the reviewer no entry to write, so
// a compaction with none is refused before anything is sent.
var ErrCompactInstructions = errors.New("a compaction carries custom instructions, which keep the reviewer's entry in the handoff document")

// ErrCompactNotTaken is a compaction nothing was asked for: the claim could not be written as
// working, it lost its process between the take and the ask, its shim is not connected, a
// launch the wake pacing holds waits its turn to replace the process its session runs on, or the
// claim's session is not held to it (holdRecorded), so the daemon had nothing to ask through,
// nothing worth asking or nothing it may ask (compactStart). The claim is where the request found
// it and no task was sent, where every other outcome gives the claim back and sends the task it
// owes (compactEnded). A claim a suspension is held over is not one of these: it is refused in
// its state, as every other action refuses such a claim (RefusedError, compactStart).
var ErrCompactNotTaken = errors.New("the claim was not taken for a compaction, so nothing was asked of its session")

// ErrCompactNotEnded is a compaction whose end did not finish: Oh My Pi answered and a step of
// the hand-back failed, so the task the claim owes is unsent. It is the daemon's own failure
// and not a compaction that did not run, whose answer promises the claim is back and its task
// has gone again (api's compact).
//
// Two shapes reach it, and the claim is in a different place in each. The write that gives the
// claim back failed, and the claim is left working, which is where the compaction took it. Or
// that write landed and what follows it failed — the stale-plugin relaunch held for this end, or
// the send of the owed task itself (afterTurn) — and the claim is back with its agent, as a claim
// whose turn ended is, with the task still to go. The error says the hand-back did not finish,
// which is true of both, rather than naming one of them.
//
// What a daemon that stops here leaves behind is a shape it already knows: a claim stored
// working, whose agent's own answer to "are you streaming" ends it (askTurnOver), or a ready
// or idle claim holding a task, which the next thing that reaches that claim sends — its
// agent's hello, its ready, the end of a turn it takes of its own (sendPending's callers).
var ErrCompactNotEnded = errors.New("the compaction ended and the claim could not be given back, so the task it owes was not sent")

// ErrCompactProcessGone is a compaction whose end found it was no longer the claim's own
// (ownsCompaction): the process it ran on was found gone while Oh My Pi wrote the summary
// (judge's gone verdict, compactionLostProcess), it was let go for a suspension or a failure
// (letGo), or a relaunch has moved the claim past the generation the compaction was taken at.
// So compactEnded never ran: the claim was not given back and the task it owes was not sent.
//
// What happens to the claim next is its own path's, and that path is not always a relaunch. A
// process found gone that a later verdict finds alive, before anything let it go and where no
// turn started or ended over the claim since the drop, did not die: that verdict gives the claim
// back with the end this answered, as compactEnded would have, and sends the task it owes
// (judge, ReadProcess, returnDroppedCompaction); one found at a stale address is relaunched
// instead, at the sweep's report of it, and the relaunch's ready sends the task (repoint). A turn
// that starts or ends over the claim clears the dropped compaction first (turnStarted,
// turnStartedWhileBusy, turnEnded), so no verdict gives that compaction back, and the end of such
// a turn gives the claim back itself. A claim whose death the daemon relaunches is sent the owed
// task when its agent is ready again (sendPending). An agent whose death failed its claim runs
// again only on a retry, the workflow's or one the operator or the controller asks (retry,
// askedRetry), and an agent a held suspension stopped runs again only on a resume that may lift
// it: the operator's lifts every one, and the controller's every one but the operator's own
// (Claim.HeldAgainst). The task waits for that.
var ErrCompactProcessGone = errors.New("the claim lost its process while its session was being compacted, so it was not given back and the task it owes was not sent")

// ErrCompactSuspended is a compaction whose end found a suspension held over the claim: one
// that arrived while Oh My Pi wrote the summary, which the machine holds as it holds a
// suspension that arrives in a turn (holdSuspension). The compaction ran and its end was the
// claim's own, so this is neither ErrCompactProcessGone nor a store that would not write
// (ErrCompactNotEnded); what it is is a claim the end did not give back. The hold runs there
// and the claim is suspended, or the claim is working for a turn Oh My Pi started under the
// compaction and the hold runs at that turn's end instead (compactEnded). Either way the task
// the claim owes was not sent.
//
// What becomes of that task is the hold's own, and settle is what decides it. A suspension by
// a source whose resume restarts this same agent in the same phase — one that holds, and a
// release — keeps the task through the suspension, and it goes when the agent runs
// again (SuspendSource.RetiresPhaseTask, settle). The daemon's own suspension ends the
// claim's phase, so settle retires the task queued for that phase with it and nothing sends
// it; the claim's next phase brings a task of its own. A hold of the daemon's that a start
// drops before it runs is neither: the claim runs on, and the turn this answer left it
// working for ends as any other turn does and sends the task (StartedBy, dropHeld,
// turnEnded).
//
// It is the end's answer rather than a failure of it, as ErrSuspendHeld is the answer of a
// suspension the machine holds: nothing of the claim is left half written, and the caller is
// told what the claim is rather than that the compaction worked (api's compact).
var ErrCompactSuspended = errors.New("a suspension held over the claim ended its compaction, so the claim was not given back and the task it owes was not sent")

// compacting is the compaction a claim is in: the connection it runs over and the generation it
// was taken at. Those two, and the claim recording a compaction at all, are what the end of a
// compaction is fenced on (ownsCompaction). It is memory only, as a held suspension is: a
// daemon that restarts mid-compaction leaves a claim stored working, which its agent's own
// answer to "are you streaming" then ends (askTurnOver), and the owed task goes on that end.
type compacting struct {
	conn       runtime.Conn
	generation uint64
	// back is the state the claim is given back in: the state the take found it in
	// (compactStart), so a claim that was ready is ready again rather than idle, which would
	// say a turn of it had ended. A turn that starts or ends under the compaction makes it
	// idle, since the claim has had a turn by then (turnStartedWhileBusy, turnEnded).
	back ClaimState
	// inTurn is whether a turn Oh My Pi started under the compaction is still running: an
	// Envoy follow-up it queued, or the turn of a prompt of the task that reached it while the
	// handoff ran, which it parks and admits only once the handoff ends; either starts as the
	// compaction ends. The claim is left working for
	// that turn and its end gives the claim back (compactEnded, turnEnded).
	inTurn bool
	// ended is the end that reached the compaction while a gone verdict had dropped it
	// (Machine.lostCompaction), nil for none: the fence answered that end ErrCompactProcessGone
	// and gave the claim nothing back (Machine.fence), and keeps it here for a verdict that finds
	// the process alive after all, which gives the claim back with it as compactEnded gives it
	// back with its own (returnDroppedCompaction).
	ended *CompactEnded
}

// Compact compacts the claim's Oh My Pi session and sends the task it owes again. It is no event
// of its own, as ReleaseUncertainLaunch and PodUpdateTold are none: the compaction is a model
// call over the whole transcript, up to runtime.CompactTimeout, and a decision that waited it out
// would hold the machine's lock for ten minutes — every other request on the claim, a
// fresh_session's read of its state among them, would wait rather than be answered. So it is
// three steps: the claim is taken under the lock (RequestCompact), Oh My Pi is asked with no lock
// held, and the claim is given back under the lock (CompactEnded).
//
// While it runs the claim is working, which is the daemon's one record of a busy agent: the
// ladder's re-send waits, a newer task waits, a second compaction and a fresh session are
// refused, and the idle release does not take the pod — each because the site that decides it
// already asks whether the claim is working, and none of them has learned a second word for busy
// (compactStart).
//
// Nil is a session shortened and the claim given back. A handoff Oh My Pi refused — one asked
// for in a turn, a session with nothing to hand off, a model call that failed — carries its
// words, and one it answered with no document the daemon's (runtime.RefusalReason); a wait that
// ran out, or a transport that failed, is an error of its own. The claim is given back in every
// one of those cases, and the task it owes goes with it —
// or waits for the turn of a launch the pacing parked over its process, where every send of
// such a claim waits (sendPending) — and only a compaction that ran puts the claim's run of
// provider-error turns back to zero (compactEnded). A take that did not happen at all is
// ErrCompactNotTaken or a *RefusedError, and leaves the claim where it was with its task unsent.
//
// A compaction that ran and did not end is none of those, and the end's own answer is what
// tells them apart: ErrCompactNotEnded is the end the store would not write,
// ErrCompactProcessGone the end the machine judged no longer the claim's own — the process it
// ran over found gone under it, or the claim moved past the generation it was taken at
// (ownsCompaction) — and ErrCompactSuspended the end that found a suspension held over the
// claim and gave it back to that hold rather than to its agent. That judgement is made under
// the machine's lock, where the claim cannot move under it, and it is the whole of what is
// read here: nothing of the claim is read from this side of the lock, where a relaunch the end
// itself raises would be taken for the process the compaction lost (afterTurn's
// refreshPlugin). Each leaves the owed task unsent, and each says so in the daemon's own
// words: what Oh My Pi answered such a compaction goes to the log rather than to the caller,
// which no model's words reach through (api's reasonBound).
func (m *Machine) Compact(ctx context.Context, customInstructions string) error {
	if strings.TrimSpace(customInstructions) == "" {
		return ErrCompactInstructions
	}
	token := m.View().Token
	var refused *RefusedError
	switch err := m.Handle(ctx, RequestCompact{Claim: token}); {
	case errors.As(err, &refused):
		// The claim is in no state to be compacted, and the refusal names that state: its
		// caller reads which refusal it is from there (api's refuseState).
		return err
	case err != nil:
		return errors.Join(ErrCompactNotTaken, err)
	}
	run, taken := m.compaction()
	if !taken {
		// The claim lost its process between the take and this read (letGo), which leaves it
		// suspended, failed or relaunching rather than working: its own path decides what
		// happens to it next, and there is no compaction to end.
		return fmt.Errorf("%w: %s lost its process before its session could be compacted", ErrCompactNotTaken, token)
	}
	err := run.conn.Compact(ctx, customInstructions, runtime.CompactTimeout)
	// The end runs whatever the compaction did and whatever became of ctx — a caller that hung up
	// still leaves a claim to give back — so it is posted on a context the caller cannot cancel.
	ended := CompactEnded{Claim: token, Generation: run.generation, Compacted: err == nil}
	endErr := m.Handle(context.WithoutCancel(ctx), ended)
	if endErr == nil {
		// compactEnded ran: the claim is back and the task it owes has gone again, so what this
		// answers is the compaction itself.
		return err
	}
	// The end gave the claim back to nothing, whichever end it was, so what the caller is told
	// is what became of the claim; what Oh My Pi made of the compaction itself goes to the log
	// (api's reasonBound).
	if err != nil {
		m.log.Warn("supervise: the compaction whose claim the end did not give back was itself refused or unanswered",
			"generation", run.generation, "error", err)
	}
	if errors.Is(endErr, ErrCompactSuspended) {
		// The end ran and a suspension held over the claim took it: the claim is suspended, or
		// working for a turn whose end suspends it, and nothing was sent (compactEnded).
		return ErrCompactSuspended
	}
	if errors.Is(endErr, ErrCompactProcessGone) {
		// The machine answered, under its lock, that the compaction is no longer the claim's own
		// (ownsCompaction): compactEnded did not run and sent nothing.
		return ErrCompactProcessGone
	}
	return fmt.Errorf("%w: %w", ErrCompactNotEnded, endErr)
}

// compaction is the compaction in flight, and false when none is.
func (m *Machine) compaction() (compacting, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.compacting == nil {
		return compacting{}, false
	}
	return *m.compacting, true
}

// ownsCompaction is whether the compaction taken at generation is still the claim's own, which
// is the one thing the end of a compaction turns on and the only place it can be read: the
// machine's lock is what makes the two facts one answer, and Machine.Compact holds no lock
// while Oh My Pi writes the summary. It is asked where the end is fenced (Machine.fence), so
// every caller of it reads the claim as the end will find it.
//
// A compaction is the claim's own when the claim still records one, since a process let go and
// a process found gone each drop it (letGo, compactionLostProcess), and when it is the one this
// end names, since launchTries' bump leaves an earlier generation's behind. A verdict that finds
// a process found gone running after all can put the compaction dropped with it back before its
// end comes, and that end is the claim's own again (returnDroppedCompaction); an end that came
// while the compaction was dropped was not, and is kept for that verdict (compacting.ended).
//
// A process still running that a parked launch is to replace is no such loss: the compaction
// ran over a live session, so the claim records it to the end, that end gives the claim back
// (compactEnded), and the task it owes waits for the launch's turn where every send of such a
// claim waits (sendPending's launchWaits).
func (m *Machine) ownsCompaction(generation uint64) bool {
	return m.compacting != nil && m.compacting.generation == generation
}

// compactionLostProcess drops the compaction in flight, where one is, because the process it
// runs over is gone: its end then finds no compaction recorded, gives the claim back nothing
// and sends nothing (ownsCompaction, ErrCompactProcessGone). It is called once, where the
// runtime's verdict that the process is gone is read (judge), so it covers both judgements that
// verdict splits into — a death and a displacement (died, displaced) — and neither of the two
// that replace a process still running (repoint, refreshPlugin), whose compaction keeps the
// session it is compacting. A death the machine acts on at once drops the compaction with the
// process anyway (letGo); this is the drop a death whose relaunch the pacing parks needs, since
// the park writes nothing of the claim at all (reserveWake).
//
// The compaction is dropped rather than marked as having lost its process, so nothing of it is
// left for the rest of the daemon to read: a claim the park leaves working over the dead process
// would otherwise report itself being compacted until the wake's turn, and a second compaction
// asked for in that window would be refused as one already running, after Machine.Compact had
// already answered the first caller that its compaction was over (api's refuseState).
//
// It is kept on the machine (Machine.lostCompaction) for three readers. The first is endState,
// which reads it, as it reads compacting, to tell the working the compaction left from a turn's
// for each of its own readers: the record of what the process's end cut off (recordEnd), the
// controller keeper's end of a turn open past its bound (endTurnPastBound) and the stall
// backstop's end of a stalled turn (backstopStalledTurn). The record runs after the drop: in the
// death or the displacement that follows it, and again at the let-go, which a parked relaunch
// makes at the wake's turn. The compaction put the claim in working with no turn running
// (compactStart), and with nothing left to say so that record would read the working as a turn
// cut off and tell the next process its turn was interrupted. The second is the fence, which
// keeps on it the compaction's end that comes while it is dropped (Machine.fence,
// compacting.ended). The third is a verdict over the same process that finds it running after
// all, which ends the death and gives the claim the compaction back (returnDroppedCompaction).
// So the dropped compaction stays on the machine until a turn starts over the claim
// (turnStarted, turnStartedWhileBusy), a turn's end takes the claim out of working (turnEnded),
// the let-go clears it (letGo) or a running verdict gives it back; a second gone verdict over
// the same dead process, which finds no compaction in flight, leaves it as it is.
//
// What the drop gives up is the compaction's one reader that is not its end, endState, the fence
// or the running verdict: a late agent_end from the dead connection is no longer recorded on the
// compaction (turnStartedWhileBusy, turnEnded) but read as the end of the claim's own turn, which
// writes the turn's end line and idles the claim. Nothing is sent on it, since every send of a
// claim whose launch waits its turn waits with it (sendPending's launchWaits), and the wake's turn
// relaunches an idle claim exactly as it relaunches a working one. The record then reads the idle
// claim as it stands.
func (m *Machine) compactionLostProcess() {
	if m.compacting != nil {
		m.lostCompaction, m.compacting = m.compacting, nil
	}
}

// returnDroppedCompaction gives the claim back the compaction a gone verdict dropped with its
// process (compactionLostProcess, Machine.lostCompaction), where a verdict of kind finds that
// process running after all. The death was false, so the compaction ran over a live session, and
// its end owes the claim what the end of a compaction no death touched owes it: the claim back in
// the state the compaction took it from, over the same process at the same generation, and the
// task it owes sent again (compactEnded). Its callers are the two places a running verdict is
// read, judge and ReadProcess, each after what that verdict cleared is written (reportedProcess,
// writeCleared): a clear whose write failed ends the verdict before this. Where the rule owes that
// write, a later running verdict makes the return — for a compaction whose end is still to come,
// the next report that finds the process running (judge) or the next read that finds it alive
// (ReadProcess), and for a kept end, the next verdict of runtime.Alive, judge's or ReadProcess's.
// Where the store refused it, the machine is built again from the store, which forgets the
// dropped compaction, as a refused write of the give-back does (below).
//
// It gives nothing back where the verdict says the process is not running, where no compaction was
// dropped or a turn has cleared it since — a turn that starts or ends over the claim says its
// working is a turn's (turnStarted, turnStartedWhileBusy, turnEnded) — and where the claim holds
// another compaction or has moved past the generation the dropped one was taken at.
//
// Where the compaction's end is still to come, the compaction is put back in flight at every
// running verdict this is called with, so its end is the claim's own (ownsCompaction) and runs
// compactEnded, and Machine.Compact answers as for a compaction that ran. That is memory only, as
// the drop is. judge calls this at every running verdict, so the runtime's report puts the
// compaction back at runtime.Alive and at a stale address alike: over a stale address judge
// leaves the process to a launch already waiting over it or repoints it, the compaction runs on
// with its process until that relaunch lets the process go, and the task its end owes waits for
// the relaunch's turn (sendPending's launchWaits). ReadProcess calls this at runtime.Alive alone
// (its doc says why).
//
// Where the end came while the compaction was dropped, the fence answered it
// ErrCompactProcessGone and kept it on the compaction (compacting.ended), and the claim is given
// back with that end here: compactEnded's give-back (compactionOver), which writes the claim and
// sends the task it owes. That is made only at a verdict of runtime.Alive: a process at a stale
// address is one a relaunch replaces (repoint, or a launch already waiting over it), and the task
// waits for the relaunch's turn rather than going to the process that relaunch replaces. So over
// a stale address the kept end stays on the machine until a turn starts or ends over the claim
// (turnStarted, turnStartedWhileBusy, turnEnded) or the let-go of that relaunch clears it
// (letGo), and the relaunch's ready sends the task (sendPending). The dropped compaction goes
// from the machine at the give-back, as compactEnded takes the one in flight off it. A write the
// store refused builds the machine again from the store (settleRefusal), which forgets the
// dropped compaction: the claim stored working is then the one a restart reads, whose agent's
// answer to the daemon's ask that it is in no turn ends that working and sends the task (build's
// askFirst, askTurnOver).
//
// judge makes the give-back inside the frame Handle puts around every decision. ReadProcess makes
// it outside Handle (outsideHandle), as StartedBy makes its start, so the give-back is framed here
// as Handle frames a decision: a project pause's hold whose pause has ended is dropped and the
// pending task settled before it (dropEndedPauseHold, settle), a settle that fails or leaves a
// refusal standing makes no give-back and leaves the dropped compaction as it is, and the task is
// settled again after it where no refusal stands.
//
// A held suspension that the give-back runs (ErrCompactSuspended) is no failure of the verdict:
// it is the end's own answer, as at compactEnded, and its caller (Machine.Compact) was answered
// already, ErrCompactProcessGone.
func (m *Machine) returnDroppedCompaction(ctx context.Context, kind runtime.ObservationKind, outsideHandle bool) error {
	lost := m.lostCompaction
	if processReadOf(kind) != ProcessRuns || lost == nil || m.compacting != nil || lost.generation != m.claim.Generation {
		return nil
	}
	if lost.ended == nil {
		m.compacting, m.lostCompaction = lost, nil
		return nil
	}
	if kind != runtime.Alive {
		return nil
	}
	if outsideHandle {
		m.dropEndedPauseHold()
		if err := m.settle(ctx); err != nil {
			return err
		}
		if m.refusal != nil {
			return m.refusal.err
		}
	}
	m.lostCompaction = nil
	err := m.compactionOver(ctx, *lost, *lost.ended)
	if errors.Is(err, ErrCompactSuspended) {
		err = nil
	}
	if outsideHandle && m.refusal == nil {
		err = errors.Join(err, m.settle(ctx))
	}
	return err
}

// compactStart takes the claim for a compaction: it is working until the compaction ends
// (compactEnded), and that is the whole of how the rest of the daemon knows not to disturb it.
// Working is the state every one of those readers already asks about — sendPending hands a claim
// that is not ready or idle nothing, so the ladder's re-send and any newer task wait; the idle
// rule holds the pod (workflow's idleStateReleasable); a fresh session is refused in a turn (api's
// freshSession); and this row is an ignore in working, so a second compaction is refused — and
// the claim is in no turn, so nothing is lost by saying the agent is busy in the one word the
// daemon already has for it. The one reader that must not take that word for a turn is the
// record of what a let-go of the process cut off, which reads the compaction instead (endState).
//
// It is written, because the idle rule and the daemon's sweeps read the claim from the store
// rather than from the machine. A claim left working by a daemon that stopped mid-compaction is
// the shape a restart already knows: it asks the agent whether the turn is still running and
// ends it when the agent says it is not (askTurnOver), and the owed task goes on that end.
//
// A prompt of the task that the agent has accepted, or one still on its way to it, is left as it
// is (dispatch://INFRA-5798 R1). The compaction is Oh My Pi's handoff (stream's Conn.Compact),
// which aborts no turn, where its `compact` aborted the turn the prompt started: the pinned Oh
// My Pi refuses a handoff while a turn runs, a turn counting as running from a prompt's
// admission, and it parks a prompt that reaches it while a handoff runs, admitting and
// acknowledging it only once the handoff ends (waitForMaintenanceCleanup in
// packages/coding-agent/src/session/session-maintenance.ts at the pinned tag). So the turn that
// prompt starts is the task's own, its start confirms the task and its result settles it
// (turnStarted, promptResulted), and the task is sent once. What keeps the end of the compaction
// from sending it a second time is the wait for that turn, which the end arms again where the
// turn can start (compactEnded); an acknowledgement that lands under the compaction, which records
// the prompt as every acknowledgement does (ackedInTurn); and the send held past its wait, whose
// prompt stays the task's (heldSend, keepHeldPrompt).
//
// A claim whose launch waits its turn in the wake pacing is taken for nothing either
// (launchWaits). What becomes of the process its session runs on is already decided — the turn
// lets it go and starts the next (wakeNow, launchNow) — and such a process is asked nothing
// anywhere else: no task is handed to it (sendPending), no observation of it is judged and no
// probe is made of it (judge, probe). A compaction is the longest ask of them all, up to ten
// minutes of a model reading the transcript, over a connection that turn is about to close. It
// is answered as the shim that is not connected above is, a take that did not happen
// (ErrCompactNotTaken): the claim is left exactly where the request found it, nothing is asked
// and nothing is sent, and its caller answers 409 COMPACTION_FAILED carrying the sentence this
// returns (api's compact).
//
// A claim a suspension is held over is taken for nothing either, whatever state the hold found
// it in. The take reaches a ready or idle claim, and either can carry a hold: a stop the
// runtime refused at the agent's ready leaves the claim ready with the hold intact, and one it
// refused at a turn's end leaves it idle with the hold intact, each retried at the probe
// interval (ready, turnEnded, suspendHeld). What such a claim waits for is the hold's end, and
// that end stops its process more often than not: the compaction would spend ten minutes of a
// model on a session the hold is about to take, and its own end would hand the claim to that
// hold rather than back to its agent (ErrCompactSuspended). Unlike the two above, this is a
// refusal of the claim in the state the hold found it, as every other action refuses a held
// claim (RefusedError, holdSuspension, stop): the one door that answers a hold then answers
// both recoveries, in one sentence, rather than this guard writing a second copy of it
// (api's refuseState, refuseHeldSuspension).
func compactStart(m *Machine, ctx context.Context, _ Event) error {
	conn, ok := m.deps.Conns.Conn(m.claim.Token)
	if !ok {
		// No refusal of the claim's state: the state takes a compaction, and what is missing is
		// the connection to ask through. Machine.Compact answers it as a take that did not
		// happen, so its caller reports the one failure it is rather than reading the claim's
		// state for a cause that state does not hold (api's compact).
		return errors.New("the claim's shim is not connected, so nothing can be asked of its session")
	}
	if m.launchWaits() {
		// No refusal of the claim's state either: a launch the pacing holds is about to let this
		// process go, so there is nothing of its session worth asking.
		return errors.New("a launch waits its turn to replace the claim's process, so nothing is asked of its session")
	}
	if m.held != nil {
		// The state takes a compaction, and what stops this one is the suspension waiting over
		// the claim, so the refusal carries that state for the door to answer the hold from.
		return &RefusedError{State: m.claim.State, Request: "compact",
			Reason: "a suspension is held over the claim, so nothing is asked of a session that hold may stop"}
	}
	// Nothing is asked of a session the claim does not hold (holdRecorded, plan E's t-e-54): a
	// compaction runs Oh My Pi's summarizer over the session and can start a turn, which would put
	// a process the boot could not suspend to work under another claim's session, or one no claim
	// holds, as a task would (sendPending; review round 13 of #4220). No refusal of the claim's
	// state either: the state takes a compaction, and what stops it is the session, so
	// Machine.Compact answers it as a take that did not happen, carrying the hold's own refusal,
	// or the store's error when the store did not answer.
	if err := m.holdRecorded(ctx, m.claim.Session, m.claim.SessionFile); err != nil {
		if errors.Is(err, errHoldUnanswered) {
			return fmt.Errorf("the store did not answer whether the claim holds its session, so nothing is asked of that session: %w", err)
		}
		return fmt.Errorf("the claim's session is not held to it, so nothing is asked of that session: %w", err)
	}
	if m.claim.Pending != nil && (m.send != nil || m.resultPending()) {
		m.log.Info("supervise: the compaction leaves the task's prompt to its turn; a handoff aborts no turn",
			"delivery", m.claim.Pending.ID)
	}
	was, ended, held := m.claim.State, m.claim.LastTurnEnd, m.heldSend
	if m.send != nil {
		// Oh My Pi parks this send's prompt until the handoff ends, so the send's wait may run out
		// before its acknowledgement can come (heldSend, refused).
		m.heldSend = m.send.id
	}
	m.compacting = &compacting{conn: conn, generation: m.claim.Generation, back: was}
	m.claim.State = StateWorking
	// A ready or idle claim runs no turn, but its times can still show one open: every path that
	// ends a turn without dating its end leaves them that way (Claim.LastTurnEnd's doc says which
	// date it). The compaction closes that turn in its own write, so a daemon restarted during the
	// compaction, which knows nothing of it, reads the claim stored working as in no turn rather
	// than in the turn that was cut off, and ends nothing for it (the controller keeper's
	// TurnPastBound, dispatch://INFRA-2045 R2).
	if _, open := m.claim.OpenTurn(); open {
		m.claim.LastTurnEnd = m.deps.Clock.Now()
	}
	m.log.Info("supervise: the claim's session is being compacted; it is busy until the compaction ends",
		"generation", m.claim.Generation, "session", m.claim.Session)
	// A write the rule owes leaves the compaction standing, owed, and the agent is asked, as a
	// decision acts on a record whose write is owed; only a write the rule refuses gives the claim
	// back as the row holds it.
	if err := m.persist(ctx); err != nil && SortClaimWriteFailure(err) == WriteRefused {
		m.compacting, m.heldSend = nil, held
		m.claim.State, m.claim.LastTurnEnd = was, ended
		return err
	}
	return nil
}

// compactEnded gives the claim back once Oh My Pi has answered, or once the wait for it ran out.
// It is turnEnded's shape, for the same reason: the claim was working, nothing of it is working
// now, and what was held for that is owed now — the suspension an operator asked for while the
// compaction ran, and the task the claim owes, which goes again whether the compaction ran or was
// refused (dispatch://INFRA-956 R3). A claim that owes none is sent nothing.
//
// A compaction that ran puts the claim's run of provider-error turns back to zero, so the notice
// at providerErrorRunTold can go a second time if the compacted session's turns go the same way;
// without it the notice would go once and not again until another of the run's ends
// (Claim.ProviderErrorRun) came. It is this action's own reset and this action's own write:
// forgetStored's reset belongs to a claim that is losing its session, and a compaction keeps it.
// A compaction that was refused or skipped resets nothing — the session is as it was, so the run
// of refused turns it carried still stands.
//
// The ladder's wait goes whatever the compaction did (TimerPromptRetry), so the owed task is
// sent from here rather than at the end of a wait that was counted against the transcript this
// operation just shortened: the whole point of compacting a claim the provider keeps refusing
// is to put the task in front of it again, and the next step of that ladder can be ten minutes
// away (promptRetryDelay). What the ladder counted stays on the delivery
// (Delivery.ProviderErrorRetries), so a turn that fails again waits the step it had reached.
//
// A turn Oh My Pi started under the compaction and has not ended — a follow-up an Envoy
// delivery queued while the session was being compacted, or the turn of a prompt of the task that
// reached it while the handoff ran, which it parks until the handoff ends — leaves the claim
// working for that turn, and that turn's
// end gives the claim back and sends the owed task, or its prompt's result settles the task
// (turnEnded, promptResulted). Idling the claim here would send the owed task into a running
// turn and leave the daemon reading the agent as free while it works.
//
// A prompt of the pending delivery that the agent accepted, or that a send held past its wait left
// outstanding (keepHeldPrompt), and whose turn has not started yet is the task sent, not a task
// owed (compactStart): Oh My Pi parks a prompt that reaches it while a handoff runs, and its turn
// starts once the handoff is over. The wait for that turn is armed again
// here, from the moment the turn can start, so the send below holds the task rather than
// prompting it a second time (sendPending), and a turn that never starts is answered as the wait
// always answers one (noTurn). The wait armed at the acknowledgement may have run out under the
// compaction, where a working claim ignores it. A prompt of an earlier id that the wait already
// took the task back from is no such prompt: the task under its new id is still owed, and the
// send below sends it, as it would have with no compaction.
//
// A suspension held over the claim is the one end that gives the claim back to nothing, and it
// says so to whoever asked for the compaction (ErrCompactSuspended). The hold runs here, as
// the turn's end runs it, and leaves the claim suspended with its process stopped; where a
// turn is running it is left to that turn's end, and the claim is working for it. Neither is a
// claim back on the task it owes, and that task is unsent either way, so an answer of nil —
// which its caller reads as the claim back and its task gone again (Machine.Compact, api's
// CompactResponse) — would be false of both. The hold that runs here stops a process in no
// turn, so what its let-go records reads the claim in the state the compaction gives it back
// in (compacting.back, suspendHeldAtEnd), and the next process is not told a turn was cut off.
//
// The give-back is compactionOver's, which this end shares with a verdict that finds running
// the process a gone verdict had dropped the compaction with, where the compaction's end came
// while it was dropped (returnDroppedCompaction): the claim is given back one way whichever of
// the two makes it.
func compactEnded(m *Machine, ctx context.Context, ev Event) error {
	// The fence let this end through, so the claim holds the compaction it names (ownsCompaction).
	run := *m.compacting
	m.compacting = nil
	return m.compactionOver(ctx, run, ev.(CompactEnded))
}

// compactionOver gives the claim back from run, the compaction that ended answers, which is off
// the machine already: what compactEnded's doc says of the give-back is this. Its callers are
// that end and a verdict that finds running the process of a compaction a gone verdict dropped,
// with the end the fence kept on that compaction (returnDroppedCompaction).
func (m *Machine) compactionOver(ctx context.Context, run compacting, ended CompactEnded) error {
	m.disarm(TimerPromptRetry)
	if ended.Compacted {
		m.claim.ProviderErrorRun = 0
	}
	m.log.Info("supervise: the compaction of the claim's session is over", "compacted", ended.Compacted,
		"providerErrorRun", m.claim.ProviderErrorRun, "inTurn", run.inTurn)
	if run.inTurn {
		// The claim stays working and keeps whatever is held for a turn's end, the suspension
		// among it: this is not that end.
		if err := m.persist(ctx); err != nil {
			return err
		}
		if m.held != nil {
			return ErrCompactSuspended
		}
		return nil
	}
	if m.held != nil {
		// A suspension that arrived while the compaction ran was held for it, as one that
		// arrives in a turn is (holdSuspension); it runs now, exactly as the turn's end runs it.
		if err := m.suspendHeldAtEnd(ctx, run.back); err != nil {
			if m.held == nil {
				return err
			}
			m.claim.State = run.back
			return errors.Join(err, m.persist(ctx))
		}
		return ErrCompactSuspended
	}
	// The wait for the prompt's turn is not armed over a process the runtime last reported gone,
	// which starts no turn (Machine.processGone, watchAgain): a compaction taken over such a
	// process, one whose relaunch was refused while its connection was still registered, ends
	// here.
	if p := m.claim.Pending; p != nil && p.ConfirmedAt.IsZero() && m.outstandingPrompt(p.ID) && !m.processGone {
		m.disarm(TimerTurn)
		m.arm(TimerTurn, m.deps.Timeouts.RPC, p.ID)
	}
	m.claim.State = run.back
	if err := m.persist(ctx); err != nil {
		return err
	}
	return m.afterTurn(ctx)
}
