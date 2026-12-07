package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// FreshSessionResponse confirms the claim left the session it recorded behind: the daemon
// started it again here, its start ended or under way, or the phase's restart it queued will,
// and where none of those ran the sentence in PhaseNotRestarted says so. The controller is told
// nothing else, since what it does next it reads in the state.
type FreshSessionResponse struct {
	// PhaseNotRestarted is what this request did to the claim that no reader of the claim can
	// tell, which is one of four things and never two (freshSession):
	//
	//   - the claim is back in a new session owing no task, and the workflow refused the
	//     restart that would have handed it one, or moved the issue to awaiting_children in its
	//     place, which the sentence names with the open children (restartWorkedPhase); or it is
	//     back holding the task of a production check look, and the read of whether that look
	//     still holds failed, so nothing restarted its phase, which the sentence names (owesTask);
	//   - the claim is back in a new session, and its phase's task waits for its issue's
	//     admission slot, which the issue does not hold (slotWait.runs);
	//   - the claim runs nothing, failed or retired with its session left behind, and its start
	//     waits for that slot (slotWait.stays), or, failed, retired or suspended with no session,
	//     its start was refused after the session was left behind (refusedAfterTheForget);
	//   - this request stopped the claim, and the machine refused a step that would have
	//     brought it back — the forget of the session it recorded, or the start of it in a
	//     new session — and the sentence names that refusal and the state the claim stands in
	//     after it (notStartedAgain).
	//
	// It is absent wherever the claim came back started, or with its start under way, and
	// holding whatever it owes, and wherever no phase restart was due — a claim that still owes
	// a task, and an architect, work no phase start. `read_state` shows how a start under way
	// ended. The answer carries the sentence because the state records none of it: a reader of
	// the claim sees the state it is in, and nothing of what this request asked for and did not
	// get. A caller below claimStartContract reads the second and third as the daemon answered
	// them before (answersAsBefore).
	PhaseNotRestarted string `json:"phaseNotRestarted,omitempty"`
}

// The refusals both recoveries write themselves, which all four doors give word for word
// (freshSession, compact).
const (
	// claimInATurn: cutting a running turn off would lose the turn that may be the one ending
	// the run of provider errors, so both recoveries refuse a claim stored working whose
	// process the read at the request finds running, and one whose session is being compacted,
	// which runs its agent all the while (refuseWorkingClaim, refuseInATurn). It is given for no
	// other claim the read decides: a read that could not be made says nothing of a turn, and
	// the code says one is running (claimUnsettled). A claim stored working that a suspension
	// is held over takes this code as well: it is stored working, as a claim in a turn is, and
	// what differs is the sentence (refuseHeldSuspension). So does one that read finds running
	// and that is no longer working after it, as when the read gave it back from a compaction a
	// false death dropped: the read found the process running, which is the case the contract
	// gives this code to, and what differs is the sentence (refuseNoLongerWorking).
	// The claim stored working that read finds no process behind takes it at neither door: the
	// fresh session starts such a claim again, and the compaction names that door in the code of
	// a claim with no session to compact (freshSession, claimNotRunning, refuseState).
	claimInATurn = "CLAIM_IN_A_TURN"
	// claimUnsettled: a claim between states has no settled agent for either recovery to act on
	// — one queued, one with a launch in flight, and one stored working under a launch the wake
	// pacing parks, which has a launch in flight as much as the other two (refuseParkedRelaunch).
	// The compaction gives it for a registered claim as well, which runs no session to ask yet
	// where the fresh session suspends it and starts it again (agentRunning, supervise's
	// onCompact rows).
	// A claim stored working that the read at the request could not settle takes it too: one
	// whose process the runtime would not answer for, one that records no process for a read to
	// be made of, and one that moved between the fresh session's suspension and the read made
	// again after it (refuseUnreadableProcess, refuseUnrecordedProcess, refuseMovedClaim). Each
	// has no state the daemon can act on, and none is read as a turn the daemon did not find.
	// A claim a suspension is held over that is not stored working takes it too: the hold is
	// held for a launch that has not reached ready and the claim has no settled agent either,
	// which is the code such a claim was refused with before the hold was read at all
	// (refuseHeldSuspension).
	claimUnsettled = "CLAIM_UNSETTLED"
)

// askAgainLater is how the refusals that send the caller back end: a claim in a turn, a claim
// stored working that the read at the request could not settle — its process unanswered for,
// no process recorded, or the claim moved under the request — a claim between states, and a
// claim a suspension is held over. The two COMPACTION_FAILED answers whose claim was not given
// back end this way too (compact). The ones that send the caller to another operation instead do
// not: a claim that runs nothing — one that is stopped, and one stored working that the
// compaction's read finds no process behind — and the project's own controller are named what
// starts them again (claimNotRunning, NOT_THE_CONTROLLER, startsAgainName), and a Claude Code
// claim is named the fresh session (claimNotOnOmp). A refusal says what the claim is doing
// when it is given and what the caller may do, and nothing of what the next report, turn, hold
// or relaunch will make of it: each of those ends is the machine's to decide when it comes, and
// a sentence that named one of them sent callers back for states that never arrived. So the
// caller is sent to the list the state is published on rather than to a moment, in both the
// forms its two callers have: the controller reads `read_state`, the one of the two it holds a
// grant for, and the operator runs `legion claims list` (freshSessionName spells its own
// operation both ways for the same reason).
const askAgainLater = "Ask again later; `read_state` (`legion claims list`) shows its state"

// freshSessionReason is what the suspension of a live claim records as its cause.
const freshSessionReason = "a fresh session was asked for"

// freshSessionOp is the fresh session in the words its own refusals name it by, which both of
// its doors give; the compaction's own is compact.go's (compactOp). The states reaches names are
// the three sets the operation acts on, in the words `legion claims list` prints them: the agent
// it suspends first (agentRunning), a registered one among them, the stopped claim it starts
// where it stands (startsAgain), which is retired where an operator stopped it, and the claim
// stored working that the read of its process at the request finds nothing behind
// (storedWorking, refuseWorkingClaim). That last one is named by what the read found and not
// by the state alone, because the state alone is true of a claim in a turn as well, which the
// operation does not reach. liveStates is the first of those three sets alone (agentRunning).
var freshSessionOp = agentAction{
	name:        "a fresh session",
	invalidRole: "its own agent takes no fresh session",
	cutsTheTurn: "a fresh session would cut that turn off",
	reaches:     "A fresh session reaches an agent that is registered, ready or idle, one that is suspended, failed or retired, and one whose claim is stored working and that no process stands behind",
	liveStates:  "registered, ready or idle",
}

// claimFreshSession is the agent door's fresh session (freshSession). The effect is the
// operator's own, and so are its refusals; only the authentication differs (agentDoor), and the
// suspension and the resume it runs are the controller's, so it is refused an agent the
// operator's own suspension holds (SUSPENDED_BY_OPERATOR). Its log line says which of the three
// successes the effect reported: the agent started again; stopped by this request and not
// started, whose sentence rides the answer (notStartedAgain); or running nothing before and after,
// its start waiting for its issue's admission slot or refused after the forget (freshLeft).
func (s *server) claimFreshSession(w http.ResponseWriter, r *http.Request) {
	target, ok := s.agentDoor(w, r, freshSessionOp)
	if !ok {
		return
	}
	_, notRestarted, effect, ok := s.freshSession(w, r, target.machine, target.token, target.by)
	if !ok {
		return
	}
	switch effect {
	case freshStarted:
		s.log.Info("api: "+callerName(target.by)+" started an agent in a fresh session",
			"claim", target.token, "issue", target.issue, "role", target.role, "phaseNotRestarted", notRestarted)
	case freshStopped:
		s.log.Info("api: "+callerName(target.by)+"'s fresh session stopped an agent and did not start it again",
			"claim", target.token, "issue", target.issue, "role", target.role, "phaseNotRestarted", notRestarted)
	default:
		s.log.Info("api: "+callerName(target.by)+"'s fresh session did not start an agent that runs nothing",
			"claim", target.token, "issue", target.issue, "role", target.role, "phaseNotRestarted", notRestarted)
	}
	s.writeAnswer(w, r, AnswerFreshSession, http.StatusOK, FreshSessionResponse{PhaseNotRestarted: notRestarted})
}

// freshOutcome is what a fresh session that succeeded did to the claim, which the agent door
// logs (claimFreshSession) and the answer alone cannot say: a phase that was not restarted is
// named in phaseNotRestarted for a claim that did start.
type freshOutcome int

const (
	// freshStarted: the claim started again in a new session, its start ended or under way.
	freshStarted freshOutcome = iota
	// freshStopped: this request stopped the claim, and the machine refused a step that would
	// have brought it back (notStartedAgain).
	freshStopped
	// freshLeft: the claim ran nothing before the request and runs nothing after it — failed,
	// retired, or suspended before the request — because its start waits for its issue's
	// admission slot (slotWait.stays) or was refused after the forget (refusedAfterTheForget).
	freshLeft
)

// outcomeOf is the outcome of a fresh session that stopped nothing, from whether its start ran.
func outcomeOf(started bool) freshOutcome {
	if started {
		return freshStarted
	}
	return freshLeft
}

// freshSession is the one fresh-session effect, which `legion claims retry --fresh-session`
// (retryClaim) and the controller's fresh_session (claimFreshSession) both run: the claim leaves
// the session it recorded behind and starts again in a new one. It answers every refusal itself
// and reports the status its caller's success answer takes, with the sentence that answer
// carries when the claim came back short of what this operation promises
// (FreshSessionResponse.PhaseNotRestarted), and what it did to the claim (freshOutcome): started
// again, stopped by this request and not brought back (notStartedAgain), or left running nothing,
// as it was, with its start waiting for its issue's admission slot or refused after the forget.
// A caller's log says what the request did from that rather than reading it off the sentence,
// which a phase that was not restarted carries for a claim that did start.
//
// It reaches a claim whose agent is registered, ready or idle (agentRunning), one that is
// suspended, failed or retired (startsAgain), and one stored working that the read of its
// process at the request finds nothing behind (storedWorking, refuseWorkingClaim) — one idle
// on the provider-error ladder, a suspended one, one an operator stopped, which retires it, a
// failed one, a dead architect whose project controller has no other recovery for it, and a
// root architect as much as a phase worker. The claim a run of provider errors names is live and
// idle between the ladder's sends, not stopped, so a recovery that reached only stopped and
// failed claims would miss the one the notice is sent for. Every other state is refused below:
// a claim stored working whose process that read finds running, cannot read at all or has no
// record of, one between states — queued, launch_uncertain, launching or shim_connected — one
// a suspension is held over, whatever state that is, and the project's own controller in every
// state of it.
//
// It is three operator commands in a row, and nothing else: `legion claims suspend` for a claim
// that runs an agent and for the one no process stands behind, then `legion claims
// forget-session`, then the start — `legion claims resume` for a suspended claim, and the retry
// for one that failed or retired, which a resume is refused for (supervise's table).
// A phase worker is started through its issue's phase whichever of those two started it, since
// that is what hands the relaunched role the phase's task (restartWorkedPhase). The new session
// also puts the claim's run of provider-error turns back to zero
// (supervise.forgetStored), so a second notice can come for the same claim.
//
// The forget goes before the start, and for a phase worker that means before intake.ApplyFact,
// because the start the fact queues is an outbox row a lane runs once the fact commits:
// ApplyFact runs its commit hooks on the committed fact, those hooks wake the outbox lane, and
// the lane starts the claim on a goroutine of its own (the daemon's outbox lanes). A forget
// sent after the fact races that lane. A lane that reaches the machine first relaunches the
// claim on the very session this request means to drop, and the forget then arrives at a
// launching claim, where the table ignores it (supervise's onForgetSession rows) and the
// machine answers a refusal: the caller reads an error and the phase runs on in the session the
// provider keeps refusing.
//
// What this order costs is the session id of a refused start, which the forget has dropped by
// then. The claim such a refusal leaves behind records no session, so its next accepted start
// spawns a fresh agent rather than resuming the one it had. Only the claim's record of the
// session goes: the session and its file stand, and this logs the id it dropped, so an operator
// who wanted that session can read it there. A forget that loses the race to the lane, by
// contrast, leaves no way at all to drop the session the request was for. Since the forget has
// changed the claim, a start refused after it — the workflow's refusal of the restart, the
// machine's of its retry, the machine's or a hold's of the resume of a claim suspended before the
// request — is answered 200 with the refusal and the state it leaves the claim in, failed, retired
// or suspended with no session (refusedAfterTheForget, dispatch://INFRA-5649 R2): an error would
// tell the caller nothing of the claim changed. A failure of the daemon's own after the forget
// stays an error, and says the session was left behind (failedAfterTheForget).
//
// The resume goes before the phase's restart, so the agent is back in its new session before
// anything the workflow may refuse is asked for. Only a suspension that holds, the operator's or
// the controller's, holds the start a restart queues (supervise's Claim.RuleHolds, which the
// outbox's start row and supervise.Machine.StartedBy both answer with a wait): a claim the daemon
// suspended, and one an idle release suspended, has no such hold. A
// restart run first on such a claim wakes the outbox lane on the committed fact, the lane's start
// row finds a claim the rule may resume and resumes it, and this route's own resume then meets a
// launching claim, which the table ignores and the machine answers a refusal for (supervise's
// onResume rows): the caller reads a 409 for a claim that is already relaunching. Run first, the
// resume has the agent launching before the fact commits, and the lane's rule resume finds a live
// claim with nothing left to do (supervise's onRuleResume rows).
//
// A restart the workflow refuses is therefore no refusal of the fresh session — not a fact the
// store would not apply, not the workflow's own refusal of it, not an issue the retry leaves
// held because its tree lingers. The claim is back in a new session whichever of them comes,
// and this answers success with the refusal named in it (FreshSessionResponse.PhaseNotRestarted,
// OperatorClaim.PhaseNotRestarted). A refusal here would be false twice over: it would tell the
// caller that nothing happened, for a worker this route had just relaunched, and for a
// registered, ready or idle worker, which this route suspends itself, as the caller whose door
// it came through (agentRunning, by), it would leave the worker stopped behind a suspension no
// rule of the daemon's lifts, which would stand until a resume lifted it.
//
// The suspension this route runs is its caller's: the operator's through `legion claims retry
// --fresh-session`, and the controller's through the agent door's fresh_session
// (supervise.SuspendedByController), whose resume below is that caller's too
// (supervise.RequestResume.By). The agent door refuses the controller, before anything is asked,
// an agent the operator's suspension holds, held or landed (agentDoor,
// supervise.Claim.HeldAgainst: SUSPENDED_BY_OPERATOR), since only the operator undoes it, and
// this route reads that hold again before anything is asked (refuseHold).
//
// Each step after those reads is a decision of its own, so the operator's suspension can still
// take the agent over under the controller's request (supervise's suspendedAgain). Between the
// read and the controller's suspension, the machine refuses that suspension
// (supervise.ErrOperatorHolds). Between that suspension, or the read for an agent this route does
// not suspend, and the forget, the forget reads the hold again in its own decision and is refused
// for an agent whose resume the caller may not run (supervise.RequestForgetSession.By), so the
// claim keeps the session it recorded and the caller is answered that hold's refusal, which says
// whether this request's own suspension ran (refuseHold, itsSuspensionTakenOver). The forget is
// never sent past such a hold: it would drop the session of an agent whose resume the machine
// then refuses, under a hold the caller cannot lift. A suspension held over the agent that does
// not outrank the caller is the held suspension's refusal, as at the operator's door
// (refuseHeldSuspension).
//
// A forget refused for any other reason, and a start the machine refuses, after this route has
// stopped the agent is answered the same way as each other and for the same reason: the
// suspension ran, and a failure would tell the caller that nothing happened about an agent this
// request stopped. So that refusal goes into the answer too, in the machine's own words, with the
// state the claim stands in after it (notStartedAgain, FreshSessionResponse.PhaseNotRestarted),
// and the caller reads what became of the claim rather than an error that names none. A refusal
// met before anything was stopped or forgotten stays the caller's answer: nothing of the claim
// changed, and a 200 would say something did.
//
// The start is answered once it is under way, never once it has ended: the resume of a suspended
// claim, and the machine's retry of a failed or retired one that no phase start reaches, answer
// once the machine has written the claim launching, while the start goes on under a context of
// its own (startUnderWay, dispatch://INFRA-5649 R4). So the claim the answer reads is the
// machine's published view (supervise.Machine.View), never Machine.Claim, which waits out the
// start. What that gives up is a start that runs out of its launch budget after the stop: it is
// no longer named in phaseNotRestarted (resumeAfterTheStop), the phase's restart is applied all
// the same, and the claim's state carries the failure.
//
// A start the restart of the phase queued can wait for the issue's admission slot, where the
// issue's phase keeps one and the issue holds none (restartWorkedPhase): such a start runs when
// the slot comes, so the sentence names the wait, and the issues the issue waits on, for a failed
// or retired claim, which runs nothing until then (slotWait.stays), and for a suspended one,
// which runs again at once while its phase's task waits (slotWait.runs). A caller below
// claimStartContract reads neither sentence (waitNamed).
//
// Two states, one hold and one claim are refused, and the first of those states more than one
// way. A claim stored working whose process the read at the request finds running is refused
// because suspending it would cut off the turn that process may be in, and that turn may be
// the one that ends the run (refuseInATurn). A claim that entered a turn between that read and
// the machine's lock has its suspension refused rather than held, and is read again under the
// lock, so its answer is what that second read finds and never the record alone
// (suspendForFreshSession). A claim stored working that the read could not settle — the
// runtime did not answer, or no process is recorded to ask about — is refused as a claim with
// no state the daemon can act on, and the refusal says which read did not happen
// (refuseUnreadableProcess, refuseUnrecordedProcess). A claim a suspension is held over has a
// refusal of its own, in whatever state the hold found it (refuseHeldSuspension): the hold is
// read before the state, because a start run against such a claim would be run against a
// claim that is being stopped.
// What this route would otherwise do to it is worse than a late answer: the suspension it runs
// as the operator lets the held request go with the process (supervise's letGo), so the
// operator's own suspend, answered 202 and still waiting, would be dropped unrun and the
// worker started again in a new session.
//
// A claim between states — queued, with a launch in flight, or stored working under a launch
// the wake pacing parks — is refused because it has no settled agent to stop: its suspension
// would be held for the launch it is still waiting for, and the request would answer long after
// the claim moved on. The refusal names that launch and stops there (refuseParkedRelaunch).
// The project's controller is refused whatever state it is in: its keeper starts it, as that
// keeper alone is told when it must (supervise's askedRetry refuses the controller's retry
// for the same reason), and the controller's own door cannot name it at all, since that door
// takes only the six workflow roles (claimFreshSession).
//
// A claim stored working is in a turn, under a launch the wake pacing parks, being compacted,
// or over no process at all, and one order tells them apart at both doors
// (refuseWorkingClaim). The last of them is the one this operation exists for: the read made
// at the request finds no process, so there is no turn to cut off and no agent to stop, and
// the claim goes to the suspension below exactly as a registered, ready or idle one does
// (storedWorking, suspendForFreshSession). The machine lands that suspension where
// it arrives rather than holding it for a turn that will never end (supervise's
// holdSuspension), and the forget and the start every other arm takes follow it. The read is
// what makes that claim reachable at all: the daemon's own report of the dead process is
// memory a restart forgets, and the record a restart leaves reads exactly as a claim in a turn
// does.
//
// While the project is paused, every other claim is refused PROJECT_PAUSED before anything is
// asked of it, at both doors, and nothing of it changes: the start this operation ends in is a
// launch the pause holds (refusedWhilePaused). The agent door reads the operator's suspension
// first (agentDoor), so an agent that suspension holds is refused in that hold's code whether or
// not the project is paused.
func (s *server) freshSession(w http.ResponseWriter, r *http.Request, m *supervise.Machine, token claim.Token,
	by supervise.SuspendSource) (status int, notRestarted string, effect freshOutcome, ok bool) {
	c := m.Claim()
	if c.Role == claim.RoleController {
		// The keeper's resume is the rule's, which an operator's suspension holds against (the
		// daemon's controllerKeeper, supervise.Claim.RuleHolds), so the sentence names the
		// suspension that keeper does lift: the daemon's own. It is the one place the keeper is
		// named in full, and the compaction's refusals of the controller name it in the same
		// words (controllerKeeperName, startsAgainName).
		s.writeFailure(w, r, http.StatusConflict, "NOT_THE_CONTROLLER", fmt.Sprintf(
			"%s is the project's controller: %s is what starts it — it launches a queued controller, resumes one the daemon suspended, and retries one that failed or retired — so the controller is left to that keeper, whatever state it is in, and no fresh session is run on it here",
			token, controllerKeeperName))
		return 0, "", freshStarted, false
	}
	if s.refusedWhilePaused(w, r, "fresh session", c) {
		return 0, "", freshStarted, false
	}
	view := m.View()
	// stopped is whether the suspension below ran, which decides how a forget or a start the
	// machine then refuses is answered: by then this request has stopped the agent, so that
	// refusal is a sentence of the answer rather than the answer itself (notStartedAgain,
	// FreshSessionResponse.PhaseNotRestarted), bar a forget a hold above the caller refused, which
	// is that hold's refusal saying the suspension ran (outcome).
	stopped := false
	// outcome is what a hold's refusal met from here on says this request did to the agent
	// (refuseHold), moved forward at each step that acts on the agent: nothing yet; its own
	// suspension of the agent, once it ran (itsSuspensionTakenOver); the agent's recorded session
	// left behind, once the forget dropped it (sessionLeftBehind). Only an agent this request found
	// suspended reads it after the forget, since a refusal of the resume of an agent it stopped is
	// a sentence of the answer.
	outcome := nothingChanged
	hold := c.HeldAgainst(by)
	switch {
	case view.SuspensionHeld:
		return 0, "", freshStarted, s.refuseHeldSuspension(w, r, token, c.State, c.Role, freshSessionOp, hold)
	case hold != nil:
		s.refuseHold(w, r, token, freshSessionOp, by, hold, nothingChanged)
		return 0, "", freshStarted, false
	case storedWorking(c.State):
		// Every claim stored working comes here, and the read is what tells them apart: the
		// one no process stands behind falls through to the suspension below, as an agent that
		// runs does, and every other one has been answered already (refuseWorkingClaim). The
		// suspension lands on what that read recorded, because the read records the process
		// gone in one section of the machine's lock and the suspension's row reads it in the
		// next, and nothing but a verdict that finds the process running or the process let go
		// clears it in between (supervise's reportedProcess, letGo, holdSuspension).
		if s.refuseWorkingClaim(w, r, m, token, view, freshSessionOp) {
			return 0, "", freshStarted, false
		}
		fallthrough
	case agentRunning(c.State):
		if !s.suspendForFreshSession(w, r, m, token, by) {
			return 0, "", freshStarted, false
		}
		stopped, outcome = true, itsSuspensionTakenOver
	case heldForItsFailedLaunches(c, view):
		// A launch held for its claim's failed launches waits launching with no process, and
		// nothing but a retry a person or the controller asks launches it before its hour ends
		// (supervise's waitOutLaunchFailures). Its fresh session is that
		// retry in a new session: there is no agent to stop, and the machine refuses a forget of
		// a launching claim, so the retry's own ask leaves the session behind, as the retry of a
		// failed claim in a new session does (RequestAskedRetry.FreshSession, supervise's revive),
		// and starts the hour of its failed launches over. Every other launching claim is
		// unsettled, as below.
	case startsAgain(c.State):
	default:
		s.writeFailure(w, r, http.StatusConflict, claimUnsettled, fmt.Sprintf(
			"%s is %s. %s. %s", token, c.State, freshSessionOp.reaches, askAgainLater))
		return 0, "", freshStarted, false
	}
	// The recorded session is dropped before the retry, never after it: the lane the restart's
	// fact wakes starts the claim, and a start that found the session still recorded would resume
	// the very session this call is leaving behind (operator_test's
	// TestTheOperatorsFreshSessionRetryForgetsTheSessionBeforeTheRestartIsApplied). The ask rides
	// the retry as well (RequestAskedRetry.FreshSession, intake.RestartPhase.FreshSession), so
	// the start the workflow raises spawns rather than resumes whatever the claim still records.
	forgot := ""
	if session := m.Claim().Session; session != "" && !heldForItsFailedLaunches(c, view) {
		switch err := s.forgetRecordedSession(r, m, token, session, by); {
		case holdRefusal(err):
			// A suspension above the caller took the agent over since the read at the request,
			// so the forget kept the session, and the hold is the answer: the caller's resume
			// would be refused it, and only its holder, or the operator, starts the agent now.
			s.log.Warn("api: a suspension above the caller took the agent over before the fresh session's forget, which kept its session",
				"claim", token, "session", session, "stopped", stopped, "error", err)
			s.refuseHold(w, r, token, freshSessionOp, by, err, outcome)
			return 0, "", freshStarted, false
		case err != nil && stopped:
			return s.refusedAfterTheStop(w, r, m, token, by, forgetAfterTheStop, err, "session", session)
		case err != nil:
			s.operationFailure(w, r, by, "forget-session", token, err)
			return 0, "", freshStarted, false
		}
		outcome, forgot = sessionLeftBehind, session
	}
	if s.beforeFreshSessionResume != nil {
		s.beforeFreshSessionResume()
	}
	if m.Claim().State != supervise.StateSuspended {
		status, notRestarted, started, ok := s.retryStart(w, r, m, token, true, forgot, by)
		return status, notRestarted, outcomeOf(started), ok
	}
	// The resume is answered once its start is under way (startUnderWay), and every read of the
	// claim from here on is its published view, which the launch publishes launching, never
	// Machine.Claim, which waits out the start (dispatch://INFRA-5649 R4).
	resume := supervise.RequestResume{Claim: token, By: by}
	underWay, stopping, err := s.startUnderWay(r, m, token, "resume", resume)
	switch {
	case stopping != "" && stopped:
		s.refuse(w, r, http.StatusServiceUnavailable, stopping)
		return 0, "", freshStarted, false
	case stopping != "":
		// A claim suspended before the request has only lost its session, and a refusal now is
		// what the request did to it (refusedAfterTheForget, dispatch://INFRA-5649 R2).
		status, notRestarted, _, ok := s.refusedAfterTheForget(w, r, m, token, forgot, stopping,
			func() { s.refuse(w, r, http.StatusServiceUnavailable, stopping) })
		return status, notRestarted, freshLeft, ok
	case err != nil && stopped:
		// The machine's own words for the refusal go in the answer, which is why the resume is
		// posted rather than run through claimEvent (startUnderWay, notStartedAgain).
		return s.refusedAfterTheStop(w, r, m, token, by, resumeAfterTheStop, err, "state", m.View().State)
	case holdRefusal(err):
		// Only an agent this request found suspended comes here (a refusal after this request's
		// own suspension is answered above), so the hold took over a suspension that was already
		// there. Where the forget has dropped the session, the claim changed, and the hold is
		// answered as every refusal after the forget is, 200 with it in the sentence, in the words
		// that name who lifts it (refusedAfterTheForget, dispatch://INFRA-5649 R2); with no forget,
		// or to a caller below claimStartContract, it is the hold's own refusal (refuseHold).
		_, heldBy, lifts, _ := holdSentences(token, err)
		status, notRestarted, _, ok := s.refusedAfterTheForget(w, r, m, token, forgot, "it is "+heldBy+". "+lifts,
			func() { s.refuseHold(w, r, token, freshSessionOp, by, err, outcome) })
		return status, notRestarted, freshLeft, ok
	case err != nil && !refusedByTheMachine(err):
		s.operationFailure(w, r, by, "resume", token, failedAfterTheForget(err, token, forgot))
		return 0, "", freshLeft, false
	case err != nil:
		status, notRestarted, _, ok := s.refusedAfterTheForget(w, r, m, token, forgot, err.Error(),
			func() { s.operationFailure(w, r, by, "resume", token, err) })
		return status, notRestarted, freshLeft, ok
	}
	// A phase worker that owes no task is handed one by its issue's phase, through the same
	// restart the start of a stopped claim runs (restartWorkedPhase): the resume above starts
	// the agent and nothing more, so without it a tester waiting on CI, or a worker an idle
	// release suspended, comes back in a new session with nothing to do. A claim that still
	// owes a task keeps it — the resume sends that one — and an architect is never started
	// through a phase at all. The daemon's own delivery of a relaunch's record is no task it
	// owes (supervise.HoldsTask), so a claim holding that alone is read as owing nothing, and
	// the phase's task takes its place (supervise's queue). Nor is a task of news of the approved
	// design alone (supervise.HoldsWork): the phase's task is restarted beside it, and waits behind
	// it until a turn has taken it. Nor is the task of a production check look whose look no longer
	// holds (owesTask): a tester or implementer whose issue runs again can come back holding only
	// that task, which its send drops, so its phase is restarted as for a claim holding nothing.
	// A phase's task that waits for the issue's admission slot is named, since the claim runs and
	// the work does not reach it until then (slotWait.runs).
	status = http.StatusOK
	if underWay {
		status = http.StatusAccepted
	}
	back := m.View().Claim
	switch owes, err := s.owesTask(r.Context(), back); {
	case err != nil:
		s.logRequestFailure(r, err, "api: read whether a fresh session's task is of a production check look that still holds", "claim", token)
		status, notRestarted = http.StatusOK, fmt.Sprintf("%s is back in a new session, and nothing restarted its phase: could not read the production check of %s: %v",
			token, back.Issue, err)
	case !owes:
		if phaseStatus, refusal, waits, restarted := s.restartWorkedPhase(r, token, back, false); restarted {
			status = phaseStatus
			switch {
			case refusal != "":
				status, notRestarted = http.StatusOK, fmt.Sprintf(
					"%s is back in a new session owing no task, and nothing restarted its phase: %s", token, refusal)
				s.log.Info("api: a fresh session started a claim whose phase was not restarted",
					"claim", token, "refusal", refusal)
			case waits != nil:
				notRestarted = s.waitNamed(r, token, waits.runs(token))
			}
		}
	}
	s.log.Info("api: a fresh session was started for a claim that was suspended", "claim", token, "underWay", underWay)
	return status, notRestarted, freshStarted, true
}

// heldForItsFailedLaunches is whether c, as view publishes it, is a launch its machine holds for
// its failed launches over no process (supervise.WakeLaunchHeld): the one
// launching claim a fresh session reaches (freshSession).
func heldForItsFailedLaunches(c supervise.Claim, view supervise.ClaimView) bool {
	return c.State == supervise.StateLaunching && c.Locator == nil &&
		view.WakeWaiting != nil && view.WakeWaiting.Kind == supervise.WakeLaunchHeld
}

// owesTask says whether c's pending task is one c owes, which the fresh session's resume sends and
// no restart of its phase replaces: a task that holds work (supervise.HoldsWork), less the task of
// a production check look whose look no longer holds (record.LookHolds: the check closed or was
// replaced, the look ended, or the issue runs again). The issue and its check are read in one
// read-only transaction (record.ReadLookHolds), and only for a look's task. A daemon that records
// no issues holds every look's task, as its supervisor's look fence does.
func (s *server) owesTask(ctx context.Context, c supervise.Claim) (bool, error) {
	pending := c.Pending
	if !supervise.HoldsWork(pending) {
		return false, nil
	}
	if pending.CheckLook.Look <= 0 || s.pool == nil {
		return true, nil
	}
	var holds bool
	err := store.TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		holds, err = record.ReadLookHolds(ctx, s.records, tx, c.Issue, pending.CheckLook, pending.LookID)
		return err
	})
	return holds, err
}

// refuseInATurn is the refusal of a claim stored working that runs an agent the operation
// would cut off, which both recoveries give (refuseWorkingClaim): one whose process the read
// at the request found running (supervise.ProcessRuns), and one whose session is being
// compacted, which is not read at all because its agent runs all the while
// (supervise.ClaimView.Compacting). It is given on nothing less: a claim whose read was not
// answered, or that records no process to read, is refused in words of its own
// (refuseUnreadableProcess, refuseUnrecordedProcess). The sentence says the claim is stored
// working and no more, because whether a turn of it is running is the agent's own and not the
// daemon's to state: a turn is running under the first of them; under the claim being
// compacted none is, and the compaction in flight owns what becomes of its agent either way.
//
// What the operation would do to a turn is a fact about the operation, true whether one is
// running or not, and the sentence gives it as the condition it is. The operation names
// itself there, so a controller told to compact first is not told to ask for a fresh session
// instead, and then the states it does reach (agentAction). It says nothing of the turn's
// end, which is the machine's to bring and not this answer's to promise (askAgainLater).
func (s *server) refuseInATurn(w http.ResponseWriter, r *http.Request, token claim.Token, op agentAction) {
	s.writeFailure(w, r, http.StatusConflict, claimInATurn, fmt.Sprintf(
		"%s is stored working: if a turn of it is running, %s. %s. %s", token, op.cutsTheTurn, op.reaches, askAgainLater))
}

// refuseWorkingClaim is the one read of a claim stored working, which both recoveries make in
// this order, and it reports whether it answered the caller. It has three callers: the
// compaction's door (refuseState), the fresh session's (freshSession), and the fresh session's
// second read of a claim whose suspension the machine refused as working (suspendForFreshSession).
//
// A launch the wake pacing parks is read first, because such a claim is nearest to that
// launch whatever its process is doing: the launch's turn lets that process go and starts the
// next, so what the process is doing now decides nothing (relaunchWaits, supervise's wakeNow).
//
// A claim whose session is being compacted is read next, and its process is not read at all:
// such a claim runs an agent, and the compaction in flight owns what becomes of it, so a read
// could answer nothing but "running" while a door that acted on any other answer would stop
// an agent mid-compaction. The compaction's own door answers such a claim before it ever
// reaches here, in its own words (refuseState), so this arm is the fresh session's.
//
// What is left is read at the runtime, now, and the answer is of the process itself rather
// than of the daemon's memory of a report a restart forgets (supervise.Machine.ReadProcess):
//
//   - a process that is gone is answered by no caller here: this reports that it answered
//     nothing, and each caller acts on it in its own words — the fresh session stops the claim
//     and starts it again (freshSession, storedWorking), the compaction, which has no agent to
//     ask, names that door (refuseState), and the fresh session's second read, which already
//     had its suspension refused, answers that the claim moved under the request
//     (suspendForFreshSession, refuseMovedClaim);
//   - a runtime that would not say is no statement about the process, so neither door acts
//     and nothing of the claim changes (refuseUnreadableProcess);
//   - a process that is running is a claim in a turn, in the words every claim stored working
//     took before this read existed (refuseInATurn). Where the claim, read after that read, is
//     no longer working — most often because the read gave it back from the compaction a false
//     death dropped (supervise.Machine.ReadProcess) — the answer says only that, and the state
//     the claim is in now (refuseNoLongerWorking);
//   - a claim whose process a launch the wake pacing parks now replaces was not read, and is
//     answered as the park is above (supervise.ProcessReplacedByLaunch, refuseParkedRelaunch).
//     Such a park can be raised between the view this was handed and the machine's lock — the
//     sweep's death of the process parks its relaunch there — and the machine says so under
//     that lock, where it is true of the claim; a view read again after the lock would be of a
//     later moment, in which the parked launch may already have run and the claim be launching;
//   - a claim recording no process at all was not read either, and nothing says whether a turn
//     of it is running: no door acts on it and nothing of the claim changes, as for a runtime
//     that would not say (supervise.ProcessNotRecorded, refuseUnrecordedProcess).
//
// The switch names every answer a read gives, and an answer it does not name is the daemon's own
// failure rather than another answer's words: it is logged and answered 500 with nothing of the
// claim changed, so a value added to supervise.ProcessRead is decided here by whoever adds it,
// never by a default that reads it as a turn, and no caller's connection is dropped for it.
func (s *server) refuseWorkingClaim(w http.ResponseWriter, r *http.Request, m *supervise.Machine,
	token claim.Token, view supervise.ClaimView, op agentAction) (answered bool) {
	switch {
	case relaunchWaits(view):
		s.refuseParkedRelaunch(w, r, token, op)
		return true
	case view.Compacting:
		s.refuseInATurn(w, r, token, op)
		return true
	}
	// The read is a decision of this claim, as every other request either recovery makes of the
	// machine is (server.decision): the context it runs under outlives the caller's connection
	// and ends at the daemon's drain, so a caller that hangs up mid-request does not cut the
	// probe short, nor the write of a death charge the read clears (supervise.Machine.ReadProcess).
	// The decision ends when this returns; the suspension that follows a gone read runs under a
	// decision of its own (postClaimEvent). Nesting one inside another decision is the
	// compaction's case, and the set counts them (RouteDecisions.begin).
	ctx, decided := s.decision(r, token)
	defer decided()
	switch read := m.ReadProcess(ctx); read {
	case supervise.ProcessGone:
		return false
	case supervise.ProcessUnanswered:
		s.refuseUnreadableProcess(w, r, token, op)
	case supervise.ProcessRuns:
		if state := m.View().State; state != supervise.StateWorking {
			s.refuseNoLongerWorking(w, r, token, op, state)
		} else {
			s.refuseInATurn(w, r, token, op)
		}
	case supervise.ProcessReplacedByLaunch:
		s.refuseParkedRelaunch(w, r, token, op)
	case supervise.ProcessNotRecorded:
		s.refuseUnrecordedProcess(w, r, token, op)
	default:
		s.logFailure("api: the read of a claim's process gave an answer no refusal decides", "claim", token, "read", string(read))
		s.refuse(w, r, http.StatusInternalServerError, fmt.Sprintf(
			"the read of %s's process answered %q, which this daemon has no answer for; nothing of the claim changed", token, read))
	}
	return true
}

// refuseParkedRelaunch is the refusal of a claim stored working while a launch the daemon's
// wake pacing holds waits over it (relaunchWaits), which both recoveries give: such a claim is
// a claim between states with a launch in flight, which is what claimUnsettled says, and the
// refusal names that launch and the states the action does reach (agentAction). What the
// launch's turn brings is not in it (askAgainLater).
//
// The refusal names no session and no agent, because the claim may still have both: the park
// can hold over a process that is alive and in a turn of its own (supervise's repoint), and
// what every such claim has in common is the launch, not what it is running under it.
func (s *server) refuseParkedRelaunch(w http.ResponseWriter, r *http.Request, token claim.Token, op agentAction) {
	s.writeFailure(w, r, http.StatusConflict, claimUnsettled, fmt.Sprintf(
		"%s has a relaunch in flight: the daemon is starting its process again, and that relaunch waits its turn in the wake pacing. %s. %s",
		token, op.reaches, askAgainLater))
}

// refuseUnreadableProcess is the refusal of a claim stored working whose process the runtime
// would not answer for (supervise.ProcessUnanswered), which both recoveries give: a verdict of
// uncertain, which is a verdict of its own precisely so that it is never read as gone, and a
// probe that failed, which is the runtime not being askable and no statement about the process
// (runtime's Probe, Uncertain).
//
// Neither door may act on a claim it could not read: a fresh session that took an unread
// process for a dead one would stop a process that is running and cut its turn off. Nor may
// the answer say a turn is running, which nobody read: the code is the one of a claim with no
// state the daemon can act on (claimUnsettled), and the sentence names the read that did not
// happen and says the claim is left exactly as the request found it — nothing suspended,
// nothing forgotten and nothing started. What the caller does is ask again, once the runtime
// answers again (askAgainLater); the sentence names no moment for that, as no refusal here
// does.
func (s *server) refuseUnreadableProcess(w http.ResponseWriter, r *http.Request, token claim.Token, op agentAction) {
	s.writeFailure(w, r, http.StatusConflict, claimUnsettled, fmt.Sprintf(
		"%s is stored working and the daemon could not read whether its process is running: the runtime did not answer, and nothing of the claim changed. %s. %s",
		token, op.reaches, askAgainLater))
}

// refuseUnrecordedProcess is the refusal of a claim stored working that records no process
// (supervise.ProcessNotRecorded), which both recoveries give: the runtime is asked nothing,
// because there is nothing to ask it about, so nothing says whether a turn of the claim is
// running. It is refused as the unanswered read is and for the same reason — no door acts on a
// claim it could not read, and no answer states a turn nobody found — in words that say which
// read was missing (claimUnsettled, refuseUnreadableProcess).
func (s *server) refuseUnrecordedProcess(w http.ResponseWriter, r *http.Request, token claim.Token, op agentAction) {
	s.writeFailure(w, r, http.StatusConflict, claimUnsettled, fmt.Sprintf(
		"%s is stored working and records no process for the daemon to read, so nothing says whether a turn of it is running, and nothing of the claim changed. %s. %s",
		token, op.reaches, askAgainLater))
}

// refuseMovedClaim is the refusal of a claim whose state moved under the request, which both
// recoveries give. The fresh session gives it where the machine refused the suspension of a
// claim it found working and either the view read after that refusal no longer shows it
// working or the read made again found the process gone, which is the claim that suspension
// lands on (suspendForFreshSession); the compaction gives it where the machine refused the
// compaction of a claim it found working and the view read after that refusal no longer shows
// it working (refuseState). This request does not chase the claim: the caller is told so, that
// nothing of the claim changed, and to read the state and ask again (askAgainLater).
func (s *server) refuseMovedClaim(w http.ResponseWriter, r *http.Request, token claim.Token, op agentAction) {
	s.writeFailure(w, r, http.StatusConflict, claimUnsettled, fmt.Sprintf(
		"%s moved while the request was made, and nothing of it changed. %s. %s",
		token, op.reaches, askAgainLater))
}

// refuseNoLongerWorking is the refusal of a claim stored working whose process the read at the
// request found running and which, read after that read, is no longer working
// (refuseWorkingClaim), which both recoveries give. Most often the read itself moved it: the
// claim was working for a compaction a gone verdict had dropped with its process, and the read
// is the running verdict that gives the claim back from it (supervise.Machine.ReadProcess). A
// held suspension that give-back runs, or another decision of the claim between the read and the
// view, can move it too, and the door cannot tell those apart, so the sentence names no cause:
// it says what the door knows — the read found the process running, and the claim is state now.
//
// It is not refuseMovedClaim, whose "nothing of it changed" this request's own read can make
// false. It keeps refuseInATurn's code, which the contract gives a claim stored working whose
// process the read at the request finds running (packages/contracts/src/legion-claim-recovery.ts):
// the read found the process running, and only the sentence differs because refuseInATurn's says
// the claim is stored working, which it is no longer — the give-back may have sent its task, held
// that send (supervise's sendPending), run a held suspension, or started a stale-plugin relaunch
// (supervise's afterTurn), or another decision may have moved it. This request does not chase the
// claim into its new state: the caller reads the state and asks again (askAgainLater).
func (s *server) refuseNoLongerWorking(w http.ResponseWriter, r *http.Request, token claim.Token, op agentAction, state supervise.ClaimState) {
	s.writeFailure(w, r, http.StatusConflict, claimInATurn, fmt.Sprintf(
		"%s is no longer stored working: this request's read found its process running, and the claim is %s now. %s. %s",
		token, state, op.reaches, askAgainLater))
}

// refuseHeldSuspension is the refusal of a claim a suspension is held over (supervise's
// holdSuspension), which both recoveries give in whatever state the hold found the claim. A
// claim stored working is the commonest: it is working for a turn, for a compaction, or over
// the process a launch the wake pacing parked will replace. A hold is as live before the agent
// is ready, where it is held for a launch that has not registered and stands through
// shim_connected and registered until the agent's ready runs it (supervise's
// holdSuspendUntilReady, ready), and it stands over a ready or idle claim whose stop the
// runtime refused, waiting on the retry at the probe interval (supervise's suspendHeld). Both
// switches read the hold before the state, because what such a claim waits for is the hold's
// end rather than a turn's, a compaction's or a launch's.
//
// What that end leaves is not one state, and the sentence names none of it: whether a hold
// runs as a suspension, is dropped unrun with the claim running on, or goes with the claim
// altogether is the machine's own, decided where each of those is written (supervise's
// suspendHeld, dropHeld, letGo). The sentence says what the claim is now, and then which door
// reaches each state a caller can read of it afterwards (askAgainLater). What starts a
// suspended, failed or retired claim is the claim's role's (startsAgain, startsAgainName): the
// fresh session for a workflow role, and the daemon's controller keeper for the project's own
// controller, which only this operation's compaction reaches, since the fresh session refuses
// the controller at its door. The live states are the asking operation's own, so the refusal
// names each door's set rather than the pair both share: the fresh session's names the
// registered agent it suspends, and the compaction's does not, since the machine takes a
// compaction in two states and the fresh session suspends three (agentAction.liveStates,
// agentRunning, supervise's onCompact rows).
//
// The second sentence is of the agents nothing is held over, and that scope is what keeps it
// from denying the first. A hold stands over a ready claim whose stop the runtime refused, and
// that claim is ready and held at once: "a compaction reaches it while it is ready", said of
// the claim in hand, would contradict the refusal it is written in. Both sentences are present
// fact — the hold is over this claim now, and each operation takes the states it takes now —
// and neither says the hold will end or what state would follow it, which is the machine's and
// no part of this answer (askAgainLater).
//
// hold is the refusal the caller's resume meets (supervise.Claim.HeldAgainst), nil where there is
// none. The operator's suspension can be the one held here — under the controller's compaction,
// which the agent door lets past it (compactOp.controllerPassesHold), or one that arrived after
// the door's read — and the controller's fresh session is refused that suspension at the door,
// so the second sentence would send the caller to a door that refuses it. Such an agent is named
// the holder's resume instead, in the words every refusal of a hold gives it (holdSentences), and
// nothing of the states either operation reaches: once that hold lands, only a resume the caller
// may not run starts the agent again.
//
// The code follows the claim rather than the hold, so no caller's answer changes for a state
// that was refused before this refusal read the hold at all: a claim stored working takes the
// turn's code, as a claim in a turn does, and one that is not takes the code of a claim
// between states, which is what the unsettled default gave a claim still coming up
// (claimInATurn, claimUnsettled). It always reports false, so a caller returns it as its own
// answer.
func (s *server) refuseHeldSuspension(w http.ResponseWriter, r *http.Request, token claim.Token, state supervise.ClaimState,
	role claim.Role, op agentAction, hold error) bool {
	code := claimUnsettled
	if state == supervise.StateWorking {
		code = claimInATurn
	}
	if _, heldBy, lifts, held := holdSentences(token, hold); held {
		s.writeFailure(w, r, http.StatusConflict, code, fmt.Sprintf(
			"%s has a suspension held over it, and %s reaches no agent a suspension waits over, whatever state it is in; it is %s. %s",
			token, op.name, heldBy, lifts))
		return false
	}
	s.writeFailure(w, r, http.StatusConflict, code, fmt.Sprintf(
		"%s has a suspension held over it, and %s reaches no agent a suspension waits over, whatever state it is in. Of the agents with no suspension held over them, %s reaches those that are suspended, failed or retired, and %s reaches those that are %s. %s",
		token, op.name, startsAgainName(role), op.name, op.liveStates, askAgainLater))
	return false
}

// relaunchWaits is whether a launch the daemon's wake pacing holds waits over this claim
// (supervise.ClaimView.WakeWaiting, supervise.StartsProcess). Read of a claim that is working,
// it is the window a death under a compaction leaves when the pacing parks the relaunch: the
// claim is stored working over the process it lost, with nothing in a turn and nothing that
// will end one, and the launch it waits for is the one the refusal names (supervise's
// TestACompactionWhoseRelaunchWaitsItsTurnLeavesTheOwedTaskToThatTurn). Both recoveries read
// it before anything else of a claim stored working, because the launch owns the process it
// waits over: its turn lets that process go and starts the next, so what a read of that
// process found would decide nothing (refuseWorkingClaim). The machine says the same from its
// own side — a read asked of such a claim is not made at all
// (supervise.Machine.ReadProcess, supervise.ProcessReplacedByLaunch).
//
// It asks the supervise package whether the waiting wake starts a process rather than naming a
// kind, because what the refusal says is that a launch is in flight, and every lane that parks
// one in a machine says so: the ordinary launch and the relaunch the stale-plugin refresh lane
// raises, which is told apart on the wire for a reader counting that lane's work and nowhere
// else (supervise.WakePluginRefresh, dispatch://INFRA-2712 R4). A wake of a kind that starts no
// process would leave the claim to the two windows below, which is where such a claim belongs.
//
// A turn that started under a launch parked over a process that is still alive reads the same
// here (supervise's repoint), and the refusal is as true of it, since it says only that the
// launch is in flight. Nothing the claim records tells the two apart — a park writes nothing
// of the claim, and the dead process is kept until the turn — so neither door says which of
// the two it found.
func relaunchWaits(view supervise.ClaimView) bool {
	return view.WakeWaiting != nil && supervise.StartsProcess(view.WakeWaiting.Kind)
}

// startsAgain is whether a claim's process is already gone, so the fresh session starts it rather
// than suspending it first: suspended, failed and retired, the states the forget acts on bar the
// queued one (supervise's onForgetSession rows). What starts the agent again differs by state —
// a resume for one whose claim is suspended, the retry for one whose claim is failed or retired,
// which a resume is refused for (supervise's onResume and onAskedRetry rows) — and freshSession
// picks between the two.
func startsAgain(state supervise.ClaimState) bool {
	return state == supervise.StateSuspended || supervise.FailedOrRetired(state)
}

// agentRunning is whether a claim runs an agent that is in no turn: one registered, ready or
// idle. It is the set the fresh session suspends at once (suspendForFreshSession), where a claim
// whose launch has not registered yet is refused rather than waited for, because its suspension
// is one the machine would hold for the agent it is still waiting for (supervise's
// holdSuspendUntilReady) and this operation has none held. A compaction takes a narrower set,
// the two the machine itself takes one in (supervise's onCompact rows).
func agentRunning(state supervise.ClaimState) bool {
	return state == supervise.StateRegistered || state == supervise.StateReady || state == supervise.StateIdle
}

// storedWorking is whether the claim's record says working, which is the whole of what it
// checks: every claim in a turn passes it, as the claim no process stands behind does. The
// fresh session reaches only the second of those, and it tells the two apart by the read of
// the claim's process made at the request, never by the record (refuseWorkingClaim,
// supervise.Machine.ReadProcess), so this names no more than the state that read is made of.
// It stands beside agentRunning and startsAgain because the sentence the operation gives of
// what it reaches is built from all three (freshSessionOp,
// TestEachDoorNamesTheStatesItsOwnPredicatesReach).
func storedWorking(state supervise.ClaimState) bool {
	return state == supervise.StateWorking
}

// suspendForFreshSession stops the claim freshSession is about to start again in a new
// session: the agent it read in no turn, and the claim stored working that the read of its
// process found nothing behind, which has no agent to stop at all (refuseWorkingClaim). It is
// the one request of either recovery the machine may not hold
// (supervise.RequestSuspend.NeverHold): a claim that entered a turn, or a launch, between that
// read and the machine's lock refuses it and is left exactly as the read found it. Held
// instead, it would stop the worker at the turn's end behind an answer that had told the
// caller nothing happened. The claim over the dead process is no such refusal: the machine
// lands its suspension where it arrives, since a hold protects a turn and a process and that
// claim has neither (supervise's holdSuspension, suspendOverADeadProcess).
//
// A refusal of a claim the machine found working is not answered from that refusal, which
// says the state and nothing of the process: the claim moved between the route's view of it
// and the machine's lock, and the record of a working claim is no statement that a turn of it
// runs. So the claim's process is read again, under the machine's lock, in the one order both
// doors read a claim stored working (refuseWorkingClaim, supervise.Machine.ReadProcess), and
// the claim is answered by what that read finds: a process running or a session
// being compacted is the turn's refusal (refuseInATurn), a launch the wake pacing now parks
// over it is the parked relaunch's (refuseParkedRelaunch) — the read found the process gone,
// and the sweep's report of the same death parked the relaunch before this suspension reached
// the lock, so the machine left the claim to that launch and refused the suspension as one it
// may not hold (supervise's holdSuspension, launchWaits) — and a read that is not answered,
// or of a claim recording no process, is refused as those reads are at the door
// (refuseUnreadableProcess, refuseUnrecordedProcess). A second read that finds the process
// gone once more is a claim whose state moved under the request: the machine refused a
// suspension over a process that is not running, which lands where it arrives, so the claim
// was not that claim when the suspension reached it. That is answered as it is, with nothing
// of the claim changed (refuseMovedClaim), and not read a third time: a request that chased
// the claim would have no end it could promise. An agent whose claim is no longer stored working
// when the view is taken again — its turn ended and left it idle, or another request suspended
// it — is answered the same way rather than read, since the shared read is for claims still
// stored working (its answers assume a working claim, or report that its own running read left it
// no longer working); a suspension held over the claim keeps the answer every held agent takes
// (refuseHeldSuspension). A suspension refused by a landed suspension that
// outranks the caller — the controller's, met by the operator's suspend that landed under the
// request — is that hold's refusal (refuseHold). Every other refusal is the machine's own answer,
// in the words operationFailure gives it. It reports false when it answered the caller. by is the
// caller's own source (freshSession).
func (s *server) suspendForFreshSession(w http.ResponseWriter, r *http.Request, m *supervise.Machine, token claim.Token,
	by supervise.SuspendSource) bool {
	posted, err := s.postClaimEvent(w, r, m, token, "suspend", supervise.RequestSuspend{
		Claim: token, Reason: freshSessionReason, By: by, NeverHold: true,
	})
	var refused *supervise.RefusedError
	switch {
	case !posted:
		return false
	case errors.As(err, &refused) && refused.State == supervise.StateWorking:
		s.refuseSuspensionRefusedAsWorking(w, r, m, token, m.View(), by)
		return false
	case holdRefusal(err):
		s.refuseHold(w, r, token, freshSessionOp, by, err, nothingChanged)
		return false
	case err != nil:
		s.operationFailure(w, r, by, "suspend", token, err)
		return false
	}
	return true
}

// refuseSuspensionRefusedAsWorking answers a fresh session whose suspension the machine refused
// because it found the claim working, from view, the claim as the machine published it after
// that refusal (suspendForFreshSession says why each answer is the one given). A suspension
// another request posted between the route's view and that lock is held over the claim now,
// and a held agent keeps the answer the door gives every held agent, which names the holder's
// resume where that suspension outranks the caller, by (refuseHeldSuspension,
// supervise.Claim.HeldAgainst); a claim no longer stored working moved under the request
// (refuseMovedClaim); and a claim still stored working is read again, a process found gone once
// more being the claim that moved (refuseWorkingClaim). It takes the view rather than reading
// it, so the moment between the machine's refusal and that view is one a caller can hand it.
func (s *server) refuseSuspensionRefusedAsWorking(w http.ResponseWriter, r *http.Request, m *supervise.Machine,
	token claim.Token, view supervise.ClaimView, by supervise.SuspendSource) {
	switch {
	case view.SuspensionHeld:
		s.refuseHeldSuspension(w, r, token, view.State, view.Role, freshSessionOp, view.HeldAgainst(by))
	case view.State != supervise.StateWorking:
		s.refuseMovedClaim(w, r, token, freshSessionOp)
	case !s.refuseWorkingClaim(w, r, m, token, view, freshSessionOp):
		s.refuseMovedClaim(w, r, token, freshSessionOp)
	}
}

// notStartedAgain is the sentence of a fresh session that stopped the claim and then met the
// machine's refusal of a step that would have brought it back — the forget of the session it
// recorded, or the start of it in a new session — which rides the 200 answer
// (FreshSessionResponse.PhaseNotRestarted). It names the claim, the step and the machine's own
// words for the refusal, and then the state the claim stands in after that step, read from the
// machine rather than assumed, because a refused step leaves more than one state behind.
//
// A forget the machine refuses, and a start the lifecycle recheck refuses, leave the claim
// suspended (supervise's forgetSession, relaunchRefused). Nothing starts a suspended claim by
// itself — the suspension this request ran is the operator's, which the rule does not resume —
// so a fresh session asked again is what starts it, and the sentence says so. A start whose
// launch the store would not write leaves the claim launching instead, with that launch tried
// again at the probe interval (supervise's launchNow, relaunchLater): that claim starts by
// itself, and a fresh session asked of it then is refused as a claim between states
// (claimUnsettled). So every state but suspended is named as it stands, with the list it is
// read in, and the sentence promises nothing of what comes next (askAgainLater).
func notStartedAgain(token claim.Token, state supervise.ClaimState, step string, refusal error) string {
	said := fmt.Sprintf("%s was stopped for a fresh session, and %s was refused: %v", token, step, refusal)
	if state == supervise.StateSuspended {
		return said + ". It is suspended, and nothing starts a suspended claim by itself, so a fresh session asked again is what starts it"
	}
	return fmt.Sprintf("%s. It is %s now; `read_state` (`legion claims list`) shows its state", said, state)
}

// refusedStep is one step that a fresh session takes after it stopped the agent, and that the
// machine can refuse: the request that operationFailure names it by, the words that
// notStartedAgain names it in, and the Warn line that the daemon writes when the machine refuses
// it.
type refusedStep struct {
	request, step, warning string
}

// forgetAfterTheStop and resumeAfterTheStop are the two steps that bring a stopped claim back:
// the forget of the session it recorded, and the start of it in a new session.
var (
	forgetAfterTheStop = refusedStep{
		request: "forget-session",
		step:    "the forget of the session it recorded",
		warning: "api: a fresh session stopped the claim and the forget of its session was refused",
	}
	resumeAfterTheStop = refusedStep{
		request: "resume",
		step:    "the start of it in a new session",
		warning: "api: a fresh session stopped the claim and the start that would have brought it back was refused",
	}
)

// refusedAfterTheStop answers a fresh session that stopped the claim and then met the machine's
// refusal of step. Both steps are answered here, so the forget and the start cannot answer a
// caller in two ways:
//
//  1. It writes the Warn line of step, with the claim, detail and the machine's error.
//  2. It reads where the caller is placed (readsTheStopAsAFailure).
//  3. A caller at processReadContract or above gets the 200 with the refusal in
//     phaseNotRestarted (notStartedAgain).
//  4. A caller below it gets the failure that contract 103 gave for the refused step
//     (operationFailure, under by, the caller whose door the fresh session came through), and
//     one Info line (servedTheStopAsAFailure) says that the daemon served that caller the
//     failure in place of the 200.
//
// The Info line names the caller's address, its pod (empty for a caller its header placed), the
// contract the decision followed, which is restore, and the contract this daemon declares, as a
// value strip's line of the state does (recordShaping). It also names the claim and the step.
// operationFailure writes its own line, "api: an agent action failed", for a failure that is
// no RefusedError, on every door, and that line names by and does not say that the caller was
// served down.
func (s *server) refusedAfterTheStop(w http.ResponseWriter, r *http.Request, m *supervise.Machine, token claim.Token,
	by supervise.SuspendSource, step refusedStep, err error, detail ...any) (status int, notRestarted string, effect freshOutcome, ok bool) {
	s.log.Warn(step.warning, append(append([]any{"claim", token}, detail...), "error", err)...)
	at, servedDown := s.readsTheStopAsAFailure(r)
	if !servedDown {
		return http.StatusOK, notStartedAgain(token, m.View().State, step.step, err), freshStopped, true
	}
	s.operationFailure(w, r, by, step.request, token, err)
	s.log.Info(servedTheStopAsAFailure, "caller", r.RemoteAddr, "pod", at.pod,
		"pluginContract", at.restore, "daemonApiVersion", DaemonAPIVersion(), "follows", followsRestore,
		"claim", token, "request", step.request, "served", servedTheRefusedStep)
	return 0, "", freshStopped, false
}

// servedTheStopAsAFailure is the message of the line that refusedAfterTheStop writes for a
// caller below processReadContract, and servedTheRefusedStep is what that line says the caller
// was served. The test that reads the daemon's log reads the same strings
// (TestAFreshSessionThatCouldNotStartTheClaimAgainAnswersACallerBelow104AsBefore).
const (
	servedTheStopAsAFailure = "api: answered a fresh session to the caller's plugin contract"
	servedTheRefusedStep    = "the failure of the refused step, which contract 103 answered, in place of the 200 with phaseNotRestarted that contract 104 answers"
)

// readsTheStopAsAFailure is where the caller of r is placed (contractsFor), and whether that
// placement is below processReadContract. Such a caller gets the answer that contract 103 gave
// to a fresh session that stopped the agent and could not start it again: the failure that
// operationFailure writes for the refused step, and no 200. The `legion` tool description of a
// plugin below processReadContract says that a 200 means the claim runs again. A 200 with
// phaseNotRestarted therefore makes that controller read a stopped claim as a live one, and
// nothing starts the claim.
//
// The decision reads restore (the contract the caller states, else the lowest its pod records;
// contractsFor) and not strip. What moved at processReadContract is what one answer means, and
// no key of it, so the decision follows restore as a value strip does (followsRestore).
//
// The caller is placed by the claims placingClaims reads, which says when it reads them and when
// it reads none. `legion` sends no contract header, so it is placed like any caller that states
// none: run from no pod, it is placed at this daemon's own contract and gets the 200, and run from
// a pod below processReadContract, as the worker image's `legion` can be, it gets the failure.
func (s *server) readsTheStopAsAFailure(r *http.Request) (placement, bool) {
	at := s.contractsFor(r, s.placingClaims(r))
	return at, at.restore < processReadContract
}

// answersAsBefore is where the caller of r is placed (contractsFor), and whether that placement
// is below claimStartContract. Such a caller is answered as the daemon answered before that
// contract (dispatch://INFRA-5649 R3): no phaseNotRestarted for a start that waits for its
// issue's admission slot (waitNamed), and the refusal itself, as the error it was, for a start
// refused after a fresh session left the claim's session behind (refusedAfterTheForget). The
// `legion` tool description of a plugin below claimStartContract says that an empty answer means
// the start ran and that phaseNotRestarted names a claim that runs, so a controller reading
// either new answer would read a start that has not happened. The decision follows restore, as
// readsTheStopAsAFailure's does and for its reason: what moved is what an answer means, and no
// key of it (followsRestore).
func (s *server) answersAsBefore(r *http.Request) (placement, bool) {
	at := s.contractsFor(r, s.placingClaims(r))
	return at, at.restore < entryNumber(claimStartContract)
}

// waitNamed is sentence, the start that waits for its issue's admission slot in words
// (slotWait), for a caller at claimStartContract or above, and "" for one below it, which reads
// no sentence there, as before (answersAsBefore); the line servedAsBefore writes says so.
func (s *server) waitNamed(r *http.Request, token claim.Token, sentence string) string {
	if at, below := s.answersAsBefore(r); below {
		s.servedAsBefore(r, at, token, servedNoWait)
		return ""
	}
	return sentence
}

// servedAsBefore writes the one Info line of a claim's start answered to a caller below
// claimStartContract as the daemon answered before it, naming what that caller was served in
// place of the newer answer, with the fields refusedAfterTheStop's line names.
func (s *server) servedAsBefore(r *http.Request, at placement, token claim.Token, served string) {
	s.log.Info(servedAClaimStartAsBefore, "caller", r.RemoteAddr, "pod", at.pod,
		"pluginContract", at.restore, "daemonApiVersion", DaemonAPIVersion(), "follows", followsRestore,
		"claim", token, "served", served)
}

// servedAClaimStartAsBefore is the message of servedAsBefore's line, and servedNoWait and
// servedTheRefusal what it says the caller was served.
const (
	servedAClaimStartAsBefore = "api: answered a claim's start to the caller's plugin contract"
	servedNoWait              = "no phaseNotRestarted for a start that waits for its issue's admission slot, as before claimStartContract"
	servedTheRefusal          = "the refusal of a start after the fresh session's forget, as before claimStartContract, in place of the 200 with phaseNotRestarted"
)
