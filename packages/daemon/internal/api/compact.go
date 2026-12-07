package api

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/reviewround"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// CompactResponse is what became of the compaction, and it is the same answer through both
// doors. Compacted is whether Oh My Pi's handoff shortened the session (stream's Conn.Compact);
// Reason is why it did not, which is Oh My Pi's own words for a handoff it refused ("Cannot hand
// off while a response is in progress", "Nothing to hand off (already compacted)"), the daemon's
// for a handoff Oh My Pi answered with no document, and the daemon's for a wait that ran out or a
// transport that failed, cut to reasonBound.
//
// A compaction that did not run is this answer and not a failure status, because the operation
// still did the whole of what it promises: it asked Oh My Pi, and it gave the claim back and
// sent it the task it owes again, or nothing when it owes none (supervise's compactEnded). So
// this answer always carries the claim back, whatever it says of the compaction, and the CLI
// prints both halves of it in one line (cmd/legion's printCompaction). What it promises of the
// owed task is that nothing of the daemon's is left holding it: either the send ran, or the
// claim came back into something whose own end sends it, and none of those ends leaves the
// worker stopped. There are two shapes of that. A turn Oh My Pi started under the compaction
// leaves the claim working for it and the end sends nothing at all: that turn's end gives the
// claim back and sends the task (supervise's compactEnded, turnEnded). Where the end does
// reach the send, the send itself can hold the task back — the paced turn of a launch parked
// over the process, an open update round the worker has answered — and each of those ends of
// the daemon's own accord with the task sent (supervise's sendPending).
//
// Every other outcome is a failure status and gives the claim back nothing here: a refusal made
// before anything was asked — a claim in no state to be compacted, a Claude Code claim, a role
// the request may not name — a take that did not happen at all
// (supervise.ErrCompactNotTaken), an end the store would not write
// (supervise.ErrCompactNotEnded), a claim that lost its process under the compaction, which
// was given back nothing and sent nothing (supervise.ErrCompactProcessGone), and an end that
// found a suspension held over the claim, which took the claim in place of its agent
// (supervise.ErrCompactSuspended).
type CompactResponse struct {
	Compacted bool   `json:"compacted"`
	Reason    string `json:"reason,omitempty"`
}

// reasonBound is how much of a compaction's reason the answer carries. The reason is words the
// daemon did not write: Oh My Pi's for a handoff it refused, and through that a model's own
// explanation of a refusal. It reaches the controller's tool result and so its next prompt, where
// no text the daemon did not write belongs (dispatch://INFRA-956 R2, supervise's
// classifyProviderError). The known refusals are one short sentence each ("Nothing to hand off
// (already compacted)" is 39 bytes), and a transport failure's is of the same order, so 200 bytes
// carries every reason the operation has and no model's essay.
const reasonBound = 200

// The refusals the compaction writes itself, which both doors give word for word (compact).
const (
	// claimNotRunning: no agent runs behind the claim, so there is no session to compact, and
	// what starts the agent again is what reaches it — fresh_session for a workflow role, the
	// daemon's controller keeper for the project's own controller (startsAgain, startsAgainName),
	// and the holder's resume for an agent a suspension outranking the caller holds
	// (holdSentences). Two claims take it: one that is suspended, failed or retired, and one
	// stored working that the read of its process at the request finds nothing behind, which
	// runs no agent either however the record reads (refuseState, refuseWorkingClaim). The
	// project's own controller in that second window is named the operator's suspend and
	// resume instead, since its keeper ends a controller turn only past
	// controller_turn_bound_minutes (refuseDeadController).
	claimNotRunning = "CLAIM_NOT_RUNNING"
	// claimNotOnOmp: the role runs on Claude Code, which has no Oh My Pi session at all.
	claimNotOnOmp = "CLAIM_NOT_ON_OMP"
	// compactionFailed: the daemon could not ask at all, or could not give the claim back.
	compactionFailed = "COMPACTION_FAILED"
)

// compactInstructions is what Oh My Pi writes the handoff document to: the focus its handoff
// prompt carries (shimwire.Handoff). The handoff writes text whatever the instructions say, so
// what they are for is what the document keeps.
//
// They keep word for word the reviewer's entry (reviewround.EntryLabel): the reviewer copies its
// number into the footer of its review, and a summary that dropped it leaves the reviewer no entry
// to write, so its review moves no commit (workflow's review). Only the last sentence of a task is
// the daemon's (reviewround.Sentences, supervise's Delivery.message): a task's own text can quote
// `Review entry: 2.` above it, and a task can end with `Review entry: none.`, which does not change
// the entry of the round. So the instruction first takes the last sentence of each task, and then
// keeps the newest of those that names a number.
//
// A model reads it, so it follows ASD-STE100: one instruction per sentence, active voice, and no
// word with a second reading.
const compactInstructions = "Write the summary as text. " +
	"Keep what the rest of this task needs: the task itself, the decisions you made, the files you changed, " +
	"the commands you ran and what they answered, and what is still open. " +
	"Keep every issue key, file path, branch name, commit id and pull request number you still need. " +
	"Find the last sentence of each task you were given. " +
	"Of these sentences, keep word for word the newest that starts \"" + reviewround.EntryLabel + ":\" and names a number. " +
	"Drop the full text of a file you read and the full output of a command that passed."

// compactOp is the compaction in the words its own refusals name it by, which both of its doors
// give: the role `controller` the controller's door may not name (claimCompact), the claim in a
// turn, in which Oh My Pi refuses the handoff a compaction asks for, and the states a compaction
// does reach (refuseState). Those states are the two the machine itself takes a compaction in,
// which is all a compaction reaches live, so reaches and liveStates name the same pair here where
// the fresh session's differ (supervise.TakesCompaction, agentAction). The type is every agent
// action's own (agentAction, freshsession.go).
//
// It is the one action the agent door lets the controller past a suspension that outranks
// it (controllerPassesHold): a compaction stops, takes over and lifts no suspension, so the
// operator's suspension is no refusal of it. An agent that suspension holds is answered by the
// compaction's own refusals of its claim as it stands: a landed one runs no session to compact,
// and a held one is the held suspension's refusal (refuseState, refuseHeldSuspension). Each of
// them names the operator's resume as what starts that agent again, since the controller's
// fresh session would be refused that suspension at the door (holdSentences).
var compactOp = agentAction{
	name:                 "a compaction",
	invalidRole:          "the controller does not compact its own session",
	controllerPassesHold: true,
	cutsTheTurn:          "Oh My Pi refuses a compaction's handoff in that turn",
	reaches:              "A compaction reaches an agent that is ready or idle",
	liveStates:           "ready or idle",
}

// claimCompact is the agent door's compaction (compact). The effect is the operator's own, and so
// are its refusals and its answer; only the authentication differs (agentDoor), which lets the
// controller past the operator's suspension (compactOp).
func (s *server) claimCompact(w http.ResponseWriter, r *http.Request) {
	target, ok := s.agentDoor(w, r, compactOp)
	if !ok {
		return
	}
	answer, ok := s.compact(w, r, target.machine, target.token, target.by)
	if !ok {
		return
	}
	s.log.Info("api: "+callerName(target.by)+" compacted an agent's session", "claim", target.token, "issue", target.issue,
		"role", target.role, "compacted", answer.Compacted, "reason", answer.Reason)
	s.writeAnswer(w, r, AnswerCompact, http.StatusOK, answer)
}

// compactClaim is the operator's door onto the compaction: `legion claims compact --claim
// <token>`, which names the claim by its token and is authenticated by the operator's bearer, as
// every other `legion claims` subcommand is. The effect and the answer are the controller's own.
//
// The body is written as an answer no plugin parses (writeUnparsedAnswer), as every other
// operator door writes its own: `legion` the command reads this one, and AnswerCompact's routes
// name the controller's door alone (answers.go). Written under that id, this body would be
// shaped to a contract this door never declared.
func (s *server) compactClaim(w http.ResponseWriter, r *http.Request) {
	token := claim.Token(r.PathValue("token"))
	m, ok := s.supervisor.Machine(token)
	if !ok {
		s.refuse(w, r, http.StatusNotFound, "no claim "+string(token))
		return
	}
	answer, ok := s.compact(w, r, m, token, supervise.SuspendedByOperator)
	if !ok {
		return
	}
	s.operatorDone(r, token)
	s.log.Info("api: the operator compacted a claim's session", "claim", token,
		"compacted", answer.Compacted, "reason", answer.Reason)
	s.writeUnparsedAnswer(w, r, http.StatusOK, answer)
}

// compact is the one compaction effect, which `legion claims compact` (compactClaim) and the
// controller's compact (claimCompact) both run: the claim's Oh My Pi session is compacted, and
// then the task the claim owes is sent to it again.
//
// It is what a claim whose provider keeps refusing its session reaches for first. The session,
// its workspace and everything the worker knows of its issue stay where they are, and what goes
// is the length of the transcript the provider is asked to read — where a fresh session keeps
// nothing at all. The controller's skill has it try this one first and ask for a fresh session
// only when the claim is still refused after it (skills/legion-controller).
//
// It reaches a claim whose agent is ready or idle and no suspension is held over, which is the
// pair of states the machine itself takes a compaction in (supervise's onCompact rows). The
// machine is the one judge of which states take a compaction: this route asks for it and
// reports the refusal the machine answered, written from the state that refusal names and,
// for a claim stored working, from a read of that claim's process made at the request
// (refuseState, refuseWorkingClaim). Six are refused:
//
//   - a claim that is suspended, failed or retired runs no agent at all, so there is no session
//     to ask (startsAgain). Such a claim is started again rather than compacted, and the refusal
//     names what does start it, which the claim's role decides: fresh_session for every
//     workflow role, and the daemon's controller keeper for the project's own controller, which
//     fresh_session refuses (startsAgainName);
//   - a claim stored working whose process that read finds running is refused because Oh My Pi
//     refuses a handoff in whatever turn that process is in, and that turn may be the one that
//     ends the run of provider errors; the refusal says the claim is stored working, which is
//     all either door knows of it, and names the compaction, so a controller told to compact
//     first is not told to ask for a fresh session instead (refuseWorkingClaim,
//     refuseInATurn). A claim already being compacted is in no turn and its process is not
//     read at all, so it is told so in its own words. A claim whose process the runtime would
//     not answer for, and one that records no process to read, is told which read did not
//     happen and that nothing of it changed, in the code of a claim with no state the daemon
//     can act on, since nothing found a turn running (claimUnsettled, refuseUnreadableProcess,
//     refuseUnrecordedProcess);
//   - a claim a suspension is held over waits for that hold's end rather than for anything the
//     compaction could do, and it is refused in whatever state the hold found it: working,
//     still coming up under a hold held for its launch, and ready or idle under a stop the
//     runtime refused, which is the one such claim the machine's own take reaches
//     (refuseHeldSuspension, supervise's holdSuspendUntilReady, suspendHeld). The machine
//     refuses that last one in its state as it refuses every other held claim, so one sentence
//     answers the hold at both doors (supervise's compactStart);
//   - a claim between states has no settled agent to ask: one queued, one with a launch in
//     flight, and one stored working under a launch the daemon's wake pacing parks, which is
//     told of that launch (claimUnsettled, refuseParkedRelaunch);
//   - a claim stored working that the read finds no process behind has no agent to ask
//     either: whatever its session was doing, nothing runs it now, and no launch is coming for
//     it, since the relaunch that was to replace that process did not run. Such a claim is not
//     sent back to a list, because nothing comes for it on its own; it is named what acts on
//     it, which is the fresh session for every workflow role and the operator's suspend and
//     resume for the project's own controller (refuseState, startsAgainName, freshSession,
//     refuseDeadController);
//   - a claim whose role runs on the Claude Code backend has no Oh My Pi session to compact at
//     all, and it is the one refusal this route makes itself, since no state of the claim says
//     which harness it runs. Which harness a role runs on is the daemon's configuration rather
//     than anything the claim records (`worker_backends`, runtime.Backends), so it is handed to
//     this server as Options.Backend, which the daemon fills from config.Config.BackendFor.
//
// The project's own controller claim is not refused here, where a fresh session of it is
// (freshSession's NOT_THE_CONTROLLER). The asymmetry is the two operations'
// own, not an oversight: a fresh session stops the controller's process and starts it again, which
// is the daemon's controller keeper's to do in every state the controller is in, and a compaction
// stops nothing — the session, its process and everything the controller holds stay, and only
// the transcript gets shorter. The controller's own door still cannot name it, since that door
// takes only the six workflow roles (claimCompact).
//
// So what the refusals of this door name as starting a controller claim again is never the fresh
// session: it is that keeper for a controller suspended, failed or retired, and the operator's own
// suspend and resume for one whose claim is stored working over a dead process, which the keeper
// ends only past its turn bound (startsAgainName, refuseState, refuseHeldSuspension,
// refuseDeadController). For the same reason an agent the operator's suspension holds is named the
// operator's resume as what starts it under the controller's compaction (by, whose resume that
// suspension refuses: supervise.Claim.HeldAgainst), rather than the fresh session the agent door
// would refuse the controller (holdSentences).
//
// A compaction that ran puts the claim's run of provider-error turns back to zero, and the
// ladder's wait goes with it, so the owed task goes now rather than at the end of a wait
// counted against the transcript the compaction shortened (supervise's compactEnded).
//
// A handoff Oh My Pi refused, or answered with no document, is no refusal of this route: the
// answer says so, the claim is back, and whatever task it owes has gone again (CompactResponse).
// A compaction that ran and did not end is a failure of its own: the store would not write the
// end (supervise.ErrCompactNotEnded), or the claim lost its process under the compaction
// (supervise.ErrCompactProcessGone). Neither gave the claim back, so neither is answered as a
// compaction that did not run.
//
// While the project is paused, a claim that is not the project's controller is refused
// PROJECT_PAUSED at both doors before anything is asked of it, and nothing of it changes
// (refusedWhilePaused). The controller's compaction passes the agent door's hold check
// (agentAction.controllerPassesHold) and meets the pause here.
func (s *server) compact(w http.ResponseWriter, r *http.Request, m *supervise.Machine, token claim.Token,
	by supervise.SuspendSource) (CompactResponse, bool) {
	if c := m.Claim(); s.backend != nil && runtime.Of(s.backend(c.Role)) == runtime.BackendClaude {
		s.writeFailure(w, r, http.StatusConflict, claimNotOnOmp, fmt.Sprintf(
			"%s runs on %s, which has no Oh My Pi session to compact; %s is what starts it again",
			token, runtime.Backends[runtime.BackendClaude].Name, freshSessionName))
		return CompactResponse{}, false
	}
	ctx, decided := s.decision(r, token)
	defer decided()
	if s.stopped(w, r, "compact") {
		return CompactResponse{}, false
	}
	// A compaction sends the claim's task again once it ends, which is a turn the pause holds
	// for every claim but the controller's.
	if s.refusedWhilePaused(w, r, "compact", m.View().Claim) {
		return CompactResponse{}, false
	}
	switch err := m.Compact(ctx, compactInstructions); {
	case err == nil:
		return CompactResponse{Compacted: true}, true
	case errors.Is(err, supervise.ErrCompactInstructions):
		// The instructions are this package's own constant, so an empty one is a bug here.
		s.logFailure("api: the compaction carried no instructions", "claim", token, "error", err)
		s.writeFailure(w, r, http.StatusInternalServerError, compactionFailed, err.Error())
		return CompactResponse{}, false
	case errors.Is(err, supervise.ErrCompactNotTaken):
		// Nothing was asked of Oh My Pi and nothing was sent, for one of the causes
		// supervise.ErrCompactNotTaken names. The caller is told the operation failed rather than
		// told a compaction that did not run, which carries the claim's task with it. The line is
		// a Warn, as the process-gone answer below is: most of those causes are a process or a
		// connection that went while the request was in flight, or the daemon's own wake pacing,
		// and a write the store refused carries its error on this line for a reader either way.
		s.log.Warn("api: the claim was not taken for a compaction", "claim", token, "error", err)
		s.writeFailure(w, r, http.StatusConflict, compactionFailed, err.Error())
		return CompactResponse{}, false
	case errors.Is(err, supervise.ErrCompactNotEnded):
		// Oh My Pi answered and a step of the hand-back failed, so the task the claim owes is
		// unsent: the write that gives the claim back, which leaves it working, or a step after
		// that write, which leaves it back with its agent and the task still to go
		// (supervise.ErrCompactNotEnded). The daemon's failure is what the caller is told
		// either way: a 200 would promise it the claim is back and whatever task it owed has
		// gone again.
		s.logFailure("api: the compaction ended and the claim could not be given back", "claim", token, "error", err)
		s.writeFailure(w, r, http.StatusInternalServerError, compactionFailed, err.Error())
		return CompactResponse{}, false
	case errors.Is(err, supervise.ErrCompactProcessGone):
		// The claim lost its process under the compaction, so the compaction's end gave it back
		// nothing and sent it nothing, and the answer says that and stops there. What starts
		// the claim again is its own path's, and what becomes of the owed task goes with it
		// (supervise.ErrCompactProcessGone, where both are written): neither is a thing this
		// answer promises. What Oh My Pi made of such a compaction is in the machine's log,
		// where no model's words reach the caller's next prompt (reasonBound).
		s.log.Warn("api: the claim lost its process while its session was being compacted", "claim", token)
		s.writeFailure(w, r, http.StatusConflict, compactionFailed, fmt.Sprintf(
			"%s lost its process while its session was being compacted: it was not given back, and the task it owes was not sent. %s", token, askAgainLater))
		return CompactResponse{}, false
	case errors.Is(err, supervise.ErrCompactSuspended):
		// The compaction ran, and the end of it found a suspension held over the claim: the
		// hold ran there and left the claim suspended, or the claim is working for a turn Oh
		// My Pi started under the compaction and the hold waits for that turn's end. The claim
		// was given back to neither its agent nor its task, so the caller is told that rather
		// than a recovery that landed. What becomes of the owed task is the hold's own, written
		// once on supervise.ErrCompactSuspended, and the answer carries none of it: what the
		// caller asked for did not happen, and the claim's own state says what it is now.
		s.log.Warn("api: a suspension held over the claim ended its compaction", "claim", token)
		s.writeFailure(w, r, http.StatusConflict, compactionFailed, fmt.Sprintf(
			"%s's session was compacted, and a suspension held over the claim ended that compaction rather than the claim coming back: it was not given back, and the task it owes was not sent. %s", token, askAgainLater))
		return CompactResponse{}, false
	default:
		var refused *supervise.RefusedError
		if errors.As(err, &refused) {
			// The machine takes no compaction in the state it names: a claim in a turn, one
			// already being compacted, one whose relaunch waits its paced turn, one a
			// suspension is held over whatever it is working under (refuseHeldSuspension),
			// one whose agent is not running, one between states. The answer is written from
			// that state, the published view, and for a claim stored working a read of its
			// process made now (refuseState).
			return CompactResponse{}, s.refuseState(w, r, m, token, refused.State, m.View(), by)
		}
		// Oh My Pi refused the handoff or made no document, the wait for it ran out, or the transport
		// failed. The claim is back and whatever task it owes has gone again, so the caller is
		// told why rather than told the request failed.
		reason := boundReason(runtime.RefusalReason(err))
		if reason == "" {
			reason = boundReason(err.Error())
		}
		s.log.Warn("api: the claim's session was not compacted; the claim is back and whatever task it owes was sent again",
			"claim", token, "reason", reason)
		return CompactResponse{Reason: reason}, true
	}
}

// boundReason is a compaction's reason cut to reasonBound bytes, on a rune boundary so the cut
// leaves no partial character behind, with an ellipsis where it cut so a reader sees that the
// sentence did not end there. The reason is Oh My Pi's or the transport's, so redact.Bytes reads it
// whole through the URL rule before the cut: a cut made first could end inside a URL's userinfo,
// before its "@", and leave the start of a user name where the rule no longer finds it.
func boundReason(text string) string {
	kept, cut := redact.Bytes(text, reasonBound)
	if cut {
		return kept + "…"
	}
	return kept
}

// refuseState is the refusal the machine answered a compaction with, in the words of the state
// that refusal names (supervise.RefusedError.State). view is the claim as its machine last
// published it, for the things the state alone does not say: whether a suspension is held over
// the claim (supervise.Claim.SuspensionHeld, refuseHeldSuspension), whether a working claim is
// working because its session is being compacted rather than because a turn is
// (supervise.Claim.Compacting), and the claim's role, which decides what a refusal may name as
// starting it again (startsAgainName). by is the caller: the operator's suspension refuses the
// controller's resume_agent (supervise.Claim.HeldAgainst), and an agent that suspension holds,
// held or landed, is named the operator's resume as what starts it (refuseHeldSuspension,
// refuseNotRunning). A claim stored working is read once more, at the runtime and now, because
// what stands behind it is the one thing neither the state nor the view says: that read is this
// door's as much as the fresh session's, and it is a decision of the claim, which is why this is
// a method (refuseWorkingClaim).
//
// The hold is read first and without the state, because a hold outlives the state it arrived
// in: it is held over a launch that has not registered and still stands when that launch
// reaches shim_connected and registered (supervise's holdSuspendUntilReady), and what such a
// claim waits for is the hold's end rather than the launch's. A compaction in flight is read
// before the shared read and answered here in its own words, which is the whole answer to a
// caller asking for a compaction of a claim being compacted already. Every other answer of the
// shared read is that read's own refusal, given word for word at both doors: the turn's for a
// process it finds running, and a claim with no state the daemon can act on for a process the
// runtime would not answer for, for a claim that records none, and for a launch parked over it
// (refuseWorkingClaim).
//
// A claim the machine refused as working that the view, read after that refusal, no longer
// shows working — its turn ended, or another request suspended it — is answered as one that
// moved under the request, with nothing of it changed (refuseMovedClaim), rather than read:
// the shared read is for claims still stored working (its answers assume a working claim, or
// report that its own running read left it no longer working).
//
// Where that shared read finds no process behind the claim, this door has no agent to ask and
// no session to compact, so it answers as it answers every claim that runs none: the code of a
// claim not running, naming what starts the claim again, which for every workflow role is the
// fresh session (claimNotRunning, startsAgainName). The project's own controller is named the
// operator's suspend and resume there rather than its keeper, which ends a controller stored
// working only past its turn bound (refuseDeadController). A caller told to ask again would wait for
// a claim nothing is bringing back. It always reports false, so a caller returns it as its own
// answer.
func (s *server) refuseState(w http.ResponseWriter, r *http.Request, m *supervise.Machine, token claim.Token,
	state supervise.ClaimState, view supervise.ClaimView, by supervise.SuspendSource) bool {
	hold := view.HeldAgainst(by)
	switch {
	case view.SuspensionHeld:
		return s.refuseHeldSuspension(w, r, token, state, view.Role, compactOp, hold)
	case state == supervise.StateWorking && view.State != supervise.StateWorking:
		s.refuseMovedClaim(w, r, token, compactOp)
	case state == supervise.StateWorking && view.Compacting:
		s.writeFailure(w, r, http.StatusConflict, claimInATurn, fmt.Sprintf(
			"%s is being compacted already. %s. %s", token, compactOp.reaches, askAgainLater))
	case state == supervise.StateWorking:
		if s.refuseWorkingClaim(w, r, m, token, view, compactOp) {
			return false
		}
		if view.Role == claim.RoleController {
			s.refuseDeadController(w, r, token)
			return false
		}
		s.refuseNotRunning(w, r, token, overADeadProcess, view.Claim, hold)
	case startsAgain(state):
		s.refuseNotRunning(w, r, token, string(state), view.Claim, hold)
	default:
		s.writeFailure(w, r, http.StatusConflict, claimUnsettled, fmt.Sprintf(
			"%s is %s. %s. %s", token, state, compactOp.reaches, askAgainLater))
	}
	return false
}

// overADeadProcess is what a claim stored working that the read of its process found nothing
// behind is, in the words the compaction's refusals of it read it as: `legion claims list`
// prints such a claim as plain working, so the sentence says what the read found as well
// (refuseNotRunning, refuseDeadController).
const overADeadProcess = "stored working over a process that is no longer running"

// refuseNotRunning is the compaction's refusal of a claim that runs no agent, which is one
// sentence for the two it gives it to: a claim that is suspended, failed or retired, and one
// stored working that the read of its process found nothing behind (refuseState). doing is
// what that claim is, in the words the sentence reads it as — the state for the first, and
// what the read found for the second (overADeadProcess). There is no session to compact either
// way, so both are named what starts the claim again, which the claim's role decides
// (claimNotRunning, startsAgainName). The one claim of the second window it is not given to is
// the project's own controller, which has a sentence of its own (refuseDeadController).
//
// hold is the refusal the caller's resume meets (supervise.Claim.HeldAgainst), nil where there is
// none. The operator's suspension refuses the controller's fresh session too, so an agent it holds
// is named the operator's resume instead under the controller's compaction, in the words every
// refusal of a hold gives it (holdSentences).
func (s *server) refuseNotRunning(w http.ResponseWriter, r *http.Request, token claim.Token, doing string, c supervise.Claim,
	hold error) {
	if _, heldBy, lifts, held := holdSentences(token, hold); held {
		s.writeFailure(w, r, http.StatusConflict, claimNotRunning, fmt.Sprintf(
			"%s is %s, so it runs no Oh My Pi session to compact; it is %s. %s", token, doing, heldBy, lifts))
		return
	}
	s.writeFailure(w, r, http.StatusConflict, claimNotRunning, fmt.Sprintf(
		"%s is %s, so it runs no Oh My Pi session to compact; %s starts it again instead",
		token, doing, startsAgainName(c.Role)))
}

// refuseDeadController is the compaction's refusal of the project's own controller stored
// working over a process the read at the request found gone (refuseState). The keeper that
// startsAgainName names for a stopped controller ends a controller stored working only once its
// turn has been open longer than `controller_turn_bound_minutes` (the daemon's controllerKeeper,
// dispatch://INFRA-2045 R2), and the fresh session refuses the controller in every state
// (freshSession's NOT_THE_CONTROLLER).
// What starts it is the operator, in two commands. `legion claims suspend` takes the claim out
// of working: the machine lands a suspension where it arrives on a claim whose process a read
// has found gone, and this refusal's own read has just found it so (supervise's holdSuspension,
// suspendOverADeadProcess). `legion claims resume` then starts it, because the keeper's resume
// is the rule's, which an operator's own suspension holds (supervise.Claim.RuleHolds). The
// sentence names both commands and says why each is the operator's, and nothing of what the
// suspension will meet when it comes, which is the machine's to decide then (askAgainLater).
func (s *server) refuseDeadController(w http.ResponseWriter, r *http.Request, token claim.Token) {
	s.writeFailure(w, r, http.StatusConflict, claimNotRunning, fmt.Sprintf(
		"%s is %s, so it runs no Oh My Pi session to compact. The daemon's controller keeper ends a controller stored working only once its turn has been open longer than controller_turn_bound_minutes, and does not resume one an operator suspended, so the operator starts it again now: `legion claims suspend --claim %s`, then `legion claims resume --claim %s`",
		token, overADeadProcess, token, token))
}

// freshSessionName is the operation a refusal of a compaction names as the one that reaches the
// claim instead, spelled as both doors' callers know it.
const freshSessionName = "fresh_session (`legion claims retry --fresh-session`)"

// controllerKeeperName is what starts the project's own controller again, in the words the
// fresh session's own refusal of the controller gives it (freshSession). It names the one state
// the keeper does not start, because the keeper's resume is the rule's: a controller an operator
// suspended stands until that operator resumes it, and a refusal that named the keeper alone
// would leave the operator waiting on a resume that never comes (the daemon's controllerKeeper,
// supervise.Claim.RuleHolds). The keeper launches a queued controller, resumes one the daemon
// suspended, and retries one that failed or retired.
const controllerKeeperName = "the daemon's controller keeper (whose resume an operator's own suspension holds)"

// startsAgainName is what a refusal names as starting the claim again once its process is gone —
// a claim that is suspended, failed or retired (startsAgain) — which the claim's role decides.
// Every workflow role's is the fresh session, which reaches all three of those states
// (freshSessionOp). The project's own controller's is the daemon's controller keeper: the fresh
// session refuses every controller, since stopping its process and starting it again is its
// keeper's alone (freshSession's NOT_THE_CONTROLLER), so a controller sent to the fresh session is
// sent to a door that refuses it. Only the compaction's refusals have a controller to answer,
// because the compaction is the one of the two recoveries that reaches it (compact).
func startsAgainName(role claim.Role) string {
	if role == claim.RoleController {
		return controllerKeeperName
	}
	return freshSessionName
}
