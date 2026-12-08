// Package supervise is process supervision: one state machine per role claim, and the only place
// the runtime's process facts, the worker stream's agent facts, the machine's own timers, and the
// API's requests meet.
//
// A machine is the claim's one serialised decision owner. Every event enters through Handle,
// which holds the machine's lock for the whole decision — including the runtime call a decision
// makes (a spawn, a stop, a probe). That is what makes the fences work: an event that arrives
// while a relaunch is in the runtime waits, and is then judged against the claim the relaunch
// left, not the one it replaced. The one thing a decision never waits on is a prompt: a send runs
// on its own goroutine and posts its outcome back as PromptAcked or PromptRefused, so a slow agent
// cannot hold the claim. (The only agent round trip a decision does wait on is the get_state a
// restored claim asks once, bounded by the RPC timeout.)
//
// The package reads no configuration and knows neither the worker stream nor any runtime's
// implementation: its limits and timeouts are constructor parameters, the connection directory is
// runtime.Conns, and the runtime is runtime.Runtime.
package supervise

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sjawhar/legion/daemon/internal/backoff"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/store/storetext"
	"github.com/sjawhar/legion/daemon/internal/wait"
	"github.com/sjawhar/legion/daemon/internal/wakepace"
)

// ClaimState is where a claim is in its life.
type ClaimState string

const (
	// StateQueued: the claim exists and nothing has been launched for it.
	StateQueued ClaimState = "queued"
	// StateLaunchUncertain: the previous daemon started a pane but crashed before recording its
	// locator, and this daemon cannot yet reconcile that pane. It survives a restart and refuses a
	// new spawn until reconciliation proves the old pane absent or reaped.
	StateLaunchUncertain ClaimState = "launch_uncertain"
	// StateLaunching: a process was started (or is being started) and its shim has not said hello.
	StateLaunching ClaimState = "launching"
	// StateShimConnected: the shim said hello with this launch's boot token. Under always-dial the
	// shim connects before it starts Oh My Pi, so this says nothing about the agent yet.
	StateShimConnected ClaimState = "shim_connected"
	// StateRegistered: the agent registered — the session is recorded and its secret issued.
	StateRegistered ClaimState = "registered"
	// StateReady: the agent finished booting and can be prompted.
	StateReady ClaimState = "ready"
	// StateWorking: a turn is in flight or a compaction is in progress (compact.go's compactStart).
	StateWorking ClaimState = "working"
	// StateIdle: the agent finished a turn and can be prompted.
	StateIdle ClaimState = "idle"
	// StateSuspended: the process was stopped and the session kept; the claim resumes on demand.
	StateSuspended ClaimState = "suspended"
	// StateFailed: a budget ran out, or a launch was refused in a way no try changes (a system
	// prompt past the start frame, promptRefused). Nothing relaunches the claim on its own.
	StateFailed ClaimState = "failed"
	// StateRetired: the claim is over — stopped by the operator, or ended by its agent.
	StateRetired ClaimState = "retired"
)

// allStates is every ClaimState, in the order the constants above declare them.
// TestStatesIsEveryDeclaredStateOnce holds it to the constants the compiler sees in this package,
// so a state added above and left out here fails that test.
var allStates = []ClaimState{
	StateQueued, StateLaunchUncertain, StateLaunching, StateShimConnected, StateRegistered, StateReady,
	StateWorking, StateIdle, StateSuspended, StateFailed, StateRetired,
}

// States is every state a claim can be in, in the order they are declared: the one list a test
// outside this package walks to cover each state. It is a copy, so no caller changes the
// package's own list.
func States() []ClaimState {
	return slices.Clone(allStates)
}

// SuspendSource is who suspended a claim. The daemon resumes a suspended claim by rule on the
// triggers main had — its phase's start, a workflow delivery, the controller keeper
// (RequestRuleResume) — unless an operator or the project's controller suspended its agent: that
// suspension holds until a resume lifts it (SuspendSource.Holds).
// The boot's resume by rule, which main did not have, acts only on a source ByRule names, so it
// never overrides a drain recorded before the source existed, and it leaves a released claim to
// the wake that brings its pod back.
type SuspendSource string

const (
	// SuspendedByUnknown is the source migration 0038 assigns every claim that was already
	// suspended before the source existed: most such rows are the daemon's own (a lingering tree, a
	// parked child, a re-entry's interrupted worker), and main's triggers resume them as before.
	SuspendedByUnknown SuspendSource = "unknown"
	// SuspendedByOperator: the operator's suspend route.
	SuspendedByOperator SuspendSource = "operator"
	// SuspendedByController: the project's controller's suspend, through its `legion` tool (api's
	// suspendAgent). It holds as the operator's does, and its resume lifts it as the operator's
	// does; it ranks below the operator's, so the controller can neither take over nor lift a
	// suspension the operator holds (suspensionRank, ErrOperatorHolds).
	SuspendedByController SuspendSource = "controller"
	// SuspendedByDaemon: the workflow's own suspend — the issue left the workflow, or its tree
	// lingers.
	SuspendedByDaemon SuspendSource = "daemon"
	// SuspendedByExit: the tree root's agent reported its own exit, which suspends a root.
	SuspendedByExit SuspendSource = "exit"
	// SuspendedByReleased: the daemon released the claim's idle issue pod, whose disk and Sandbox
	// went with it; a release takes no pod whose workspace holds a commit on a working copy or a
	// bookmark that origin does not hold, or a working-copy change. The
	// claim keeps its phase and its pending task, and the next wake for its role resumes the same
	// session; the boot's resume by rule resumes no such claim, since only that wake brings the pod
	// back (workflow's booted).
	// Two other steps can start such a claim: admission's pass sends the work of an entry to a
	// released claim behind the entry its phases row names (admit's owedEntryRoles), and, once per
	// project at a boot, the cutover repair owes a start to each merger the `awaiting_merge`
	// cutover left released with no wake to come (workflow's cutoverMergerRepair). It is no source
	// ByRule names: the rules that act on a released claim name it themselves — the wake that brings
	// its pod back, the stranded report once a wake has run out with no turn, and that cutover
	// repair.
	SuspendedByReleased SuspendSource = "released"
)

// allSuspendSources is every SuspendSource, in the order the constants above declare them.
// TestSuspendSourcesIsEveryDeclaredSourceOnce holds it to the constants the compiler sees in this
// package, so a source added above and left out here fails that test.
var allSuspendSources = []SuspendSource{
	SuspendedByUnknown, SuspendedByOperator, SuspendedByController,
	SuspendedByDaemon, SuspendedByExit, SuspendedByReleased,
}

// SuspendSources is every source a suspended claim can record, in the order they are declared:
// the one list a test outside this package walks to cover each source. They are the values the
// store's check constraint allows beside the empty source of a claim that is not suspended
// (internal/store/migrations/20261115060739_claim_suspended_by_controller.up.sql). It is a copy,
// so no caller changes the package's own list.
func SuspendSources() []SuspendSource {
	return slices.Clone(allSuspendSources)
}

// ByRule is whether the source is one the daemon itself recorded as a stop of its own — its own
// suspend, or a root's exit: the sources a daemon rule resumes with no operator, and the only
// suspended phase workers the stranded report leaves out. A release is not one of them. It is a
// stop the daemon recorded too, but no rule here acts on it: the boot's resume by rule leaves it to
// its role's wake (workflow's booted), and the stranded report holds it to R6's one fact
// (workflow's stranded).
func (s SuspendSource) ByRule() bool {
	return s == SuspendedByDaemon || s == SuspendedByExit
}

// Holds is whether a suspension by this source holds against the daemon's rules: an operator's or
// the project's controller's, each a decision a person or another agent made about the suspended
// agent, which no start, delivery or resume the daemon queues gets past (Claim.RuleHolds,
// Claim.RuleMayResume). Only a resume lifts it: the operator's lifts both, and the controller's
// its own (Claim.HeldAgainst).
func (s SuspendSource) Holds() bool {
	return s == SuspendedByOperator || s == SuspendedByController
}

// RetiresPhaseTask is whether a suspension by this source ends the claim's phase, so a task queued
// for that phase goes with it (settle): a suspension of the daemon's own does — the workflow's (a
// park, a linger, a close), a root's exit, and one recorded before sources existed (unknown, or
// none). Every other source does not — the two that hold (Holds), an operator's and the
// controller's, and a release. Each of those has this same agent resumed in the same phase — the
// first two by their holder's resume, a released agent at its role's next wake — so the pending
// task waits through the suspension and is sent on that resume.
func (s SuspendSource) RetiresPhaseTask() bool {
	return !s.Holds() && s != SuspendedByReleased
}

// SessionLoss is why a launch forgot the session its claim recorded and started a fresh agent
// (startFresh), and "" for a launch that lost nothing (Claim.SessionLost).
type SessionLoss string

const (
	// SessionLossGone: no session store holds the session any more. The runtime looked for it and
	// did not find it (runtime.ErrSessionFileMissing).
	SessionLossGone SessionLoss = "gone"
	// SessionLossNotResumedByID: the pod's launcher could not look the session up by its id, and
	// Oh My Pi did not resume it by that id: the start that had Oh My Pi resolve the id itself did
	// not register as the session (dispatch://INFRA-4108 R3). Nothing of the session was deleted.
	SessionLossNotResumedByID SessionLoss = "not-resumed-by-id"
	// SessionLossClaudeNoFile: a Claude Code claim records a session with no transcript file.
	SessionLossClaudeNoFile SessionLoss = "claude-no-file"
)

// Claim is one role claim as the supervisor holds and persists it.
type Claim struct {
	Token      claim.Token
	Project    string
	Tree       string
	Issue      string
	Role       claim.Role
	Generation uint64
	// TreeEpoch is the durable lifecycle epoch this claim bound to before its first persistence.
	// A cleanup reservation closes that epoch before a later claim/launch can write or run.
	TreeEpoch uint64
	// Session and SessionFile are the agent's reported session id and absolute transcript path.
	Session     string
	SessionFile string
	// SessionAgent is the agent whose session the claim holds, in the identity a workflow start
	// names it by (plan.Agent.ID, StartWork.Agent): the agent of a key, or of a step with no key.
	// One name can go to two agents of an issue in turn — a later version of a plan can give the
	// name a stopped task's agent ran under to a new agent — and this is the one record of which of
	// them the session is. The admission of the decision that brings the claim back for a step's
	// agent (revive), the decision that begins or takes the session for that agent, records it, and
	// a forget for any other cause keeps it: the claim then relaunches in a new session the same
	// agent's work it holds. "" is a claim no start for a step's agent has brought back yet — the
	// claim of an issue with no plan rows, of a role no step names, or one the release before last
	// ran and no plan row names — whose session the next such start takes. The store keeps it in
	// claims.session_agent.
	SessionAgent plan.AgentID
	// StepSuspended is whether the claim is suspended because the preparation of a step's start, or
	// of the retro Legion runs after a close, suspended it as the daemon (RequestSuspend.StepSuspend,
	// the daemon's prepareClaimForStep): its session is another agent's than the step's, and the
	// suspension keeps that session for the agent that holds it while the step's own agent waits for
	// a session of its own. A start that names no agent — a cancelled idle release's resume, or a
	// retro wake — does not resume such a claim (the daemon's outbox): it leaves it suspended for the
	// start of its step's agent, which forgets that session and begins a new one. The decision that
	// brings the claim back clears it (revive), and every other suspension — a linger, a park, a
	// hand-over, a close, a stopped task, an idle release — leaves it false. The store keeps it in
	// claims.step_suspended.
	StepSuspended bool
	// Abandoned is the session this claim stopped resuming when it last forgot one
	// (forgetStored), and why. The session itself stays in its store — nothing of it is deleted
	// — so this is the one record of where it went, for the operator who may want to read it and
	// for the agent that replaces it, which is told of it in the first task it is given
	// (abandonedTask). It is persisted, since that first task can be a launch and a daemon
	// restart away, and it is replaced rather than cleared by the next abandonment: the session
	// before this one is gone whatever happens next. A claim that has abandoned none records a
	// session of "".
	Abandoned AbandonedSession
	// SessionRun is what the record says of the recorded session since it last finished a turn:
	// how many of its launches ended in one of the three ways counted (SessionRun's doc), how the
	// last of them ended, and whether the session has finished a turn at all (dispatch://INFRA-2045
	// R1).
	// It is persisted, so a daemon restart reads the count the daemon before it kept, and it goes
	// with the session it is of (forgetStored).
	SessionRun SessionRun
	// EndedWork is what the last let-go of the claim's process ended of the work its agent had
	// running, for the next process to be told (EndedWork, recordEnd). It is persisted, since the
	// prompt that tells it can be a relaunch, a wake and a daemon restart away, and a newer
	// let-go replaces it — as the union of the two while it is still untold (joined). A claim
	// whose let-gos ended nothing worth telling records none, but in the cases EndedWork lists.
	EndedWork EndedWork
	// ServingGeneration is the issue generation of the last confirmed delivery this claim retired:
	// the run it goes on working until another delivery of a run replaces it. It is the second of
	// the three sources ServingRun reads (serving): the pending delivery whose turn is running,
	// then this, then — for a claim serving no run — a pending task the agent may have read. The
	// one reading of the run a claim serves that every reader of what it owes takes adds a fourth
	// (ServingAt): for a claim that has retired no run, the task it holds unconfirmed and
	// undelivered, but only when that task is of the issue's own current generation and phase. It
	// is what answers for a worker told to wait, whose turn's end retired its delivery and whose
	// next turn an Envoy notice starts with no delivery behind it. Zero is a claim that has
	// retired no confirmed task of a run.
	ServingGeneration uint64
	// GivenEntry is the phase entry of the last task this claim was queued: the daemon's own
	// record of what this role was given, beside ServedEntry, which is what its worker took. It
	// is what lets the difference between a role's work and the work its claim holds be read
	// off the record rather than off the outbox row that carried the task: a claim whose number
	// is below the entry its role's phases row names (record.PhaseRow.Entry) is owed that
	// entry's own task, and one level with it is already holding it. Zero is a claim that has
	// been queued no task carrying an entry, which every claim of a daemon upgraded in place is
	// until its role's next start. Three decisions write it: queue, in the transaction that
	// writes the delivery carrying the entry; retirePending, which puts it back to ServedEntry
	// when it retires that entry's task unconfirmed, so the entry is owed again; and EntryGiven,
	// for the start whose task the outbox holds back because the claim holds that entry's task
	// already.
	GivenEntry int64
	// ServedEntry is the phase entry of the last confirmed delivery this claim retired, the
	// entry side of ServingGeneration: what ServingEntry answers with once no delivery backs the
	// worker's turn. Zero is a claim that has retired no confirmed task of an entry, which every
	// claim of a daemon upgraded in place is until its role's next start.
	ServedEntry int64
	// Handshake is the handshake between the daemon and this claim's worker over the last phase
	// entry the claim was queued a task of: that entry, the issue generation the task was of, when
	// a task of that entry was first queued to the claim and when a turn of its worker first
	// confirmed one (EntryHandshake). It outlasts the task it was read from, which the end of the
	// confirming turn retires, so it is what the state reads an issue's two times from
	// (api.Issue.EntryQueuedAt and EntryConfirmedAt), and for a tree's own root it is its
	// architect's in every phase the root stands in. The zero value names no entry, which every
	// claim of a daemon upgraded in place is until its role's next start: the two times read as
	// absent there. Four decisions write it, each beside GivenEntry or the delivery it records:
	// queue and EntryGiven, where the claim is given an entry's work; confirmCarrying, where a
	// turn confirms a task of that entry; and the take-back of that confirmation where it was never
	// shown to be the worker's — a refusal or a busy answer (takeBackPending, refused), or a
	// let-go that cut off a turn that confirmed the task while its prompt's send was in flight or
	// a prompt of it still waited on its result (interrupted, confirmationInDoubt) — which clears
	// the handshake's own. A queue of another entry replaces it, and nothing else clears it: a
	// retirement, a turn's end, a hold and a let-go's take-back of a confirmation a turn of the
	// task did take, its prompt's result come or no send or prompt of it outstanding, each leave it.
	Handshake EntryHandshake
	// ServingCheckLook is the last confirmed look this claim retired. Phase tasks and
	// tasks without a look leave it alone; a later look replaces it. The request's
	// checkOpenedAt, not this value, decides whether a completion reports a look.
	ServingCheckLook CheckLook
	// ServingRetroRun is the run of the retro of no phase of the last confirmed delivery this
	// claim retired, the retro side of ServingCheckLook: what ServingRetro answers with once no
	// delivery backs the worker's turn. The zero value is a claim that has retired no confirmed
	// task of a retro of no phase, which is every claim whose last task was a phase's or a look's.
	ServingRetroRun RetroRun
	// LastStartRow is the outbox row id of the newest start run against this claim, and 0 for one
	// no start has run for. A stop from an older row is one the newer start superseded: it was
	// written to end a run that is over, and acting on it would stop the run that start began.
	LastStartRow int64
	// Start is the work of the workflow start the claim's launch was raised for (StartWork), read
	// back with its row (internal/store's claims.start_phase and claims.start_generation), so the
	// end of every wait of that launch judges it again (startLeftWhileParked), a daemon restart and
	// a rebuild after a refused claim write among them. The rule of its value is stated here alone:
	//   - Every revive sets it, written with the claim's admission: a workflow start's spawn, rule
	//     resume or retry to the work its row was queued for, the boot's relaunch of a launch the
	//     previous daemon left to the claim's own (RequestSpawn.Unfinished), and every operator's
	//     request to the zero StartWork.
	//   - Three decisions clear it: the try that starts the launch's process (launchTries), the end
	//     of a wait whose start the issue left (startLeft), and an operator's retry that runs a
	//     parked launch (runDroppedLaunchForRetry). A claim that records its process carries none
	//     (NormalizeClaim), so no launch of the claim after that process, a relaunch after its death
	//     among them, is judged by that start's work.
	//   - A launch that ends any other way — failed, or suspended by anything but startLeft, a
	//     refusal of the tree's lifecycle among them — keeps it until the next revive overwrites it.
	Start StartWork
	// DeliveredRows is every outbox start row whose task this claim queued (RequestDeliver.Row),
	// in the order the rows gave them, and empty for a claim no row has given a task. Each row is
	// written with its delivery, in the same transaction, so a row's task is known queued no later
	// than it is: a retry of that row is never queued again, whether its delivery is still pending
	// or the claim has since retired it. That is what the delivery of a start of no entry is
	// held to (record.SuperviseRequest.Entry, which lists those starts), where one carrying an
	// entry is held to GivenEntry instead (queue).
	// The rows of one issue do not run in row order (record's outboxInOrder), so the set is kept
	// rather than a high-water mark: an older row still to deliver after a newer one has is given
	// its task, and only a row that gave this claim a task is read as given. It is also what says
	// whether a start's task reached the claim, which is what settles the decisions that start
	// named (the outbox's settleKept).
	DeliveredRows []int64
	Locator       *runtime.Locator
	// WorkingRepository is the repository the process Locator names works: the one whose
	// workspace that process was started in, which the working copy line of every phase task sent
	// to it names (Deps.WorkingCopy). The launch that records the process records this in the same
	// write (launchTries, workingRepository): the repository the place the process runs in was
	// built from, where the runtime's processes share one (runtime.Runtime.PodRepository), since a
	// role launched into a live pod works that pod's clone whatever repository its spec names; and
	// otherwise the repository of the spec the process was started with. A correction of the
	// issue's repository moves the record and not this: the process goes on in the workspace it was
	// started in until its next launch, a tmux pane until it is launched again and a pod's roles
	// until their update round replaces the pod. It goes with the locator (letGo), so it always
	// describes the process the locator names. nil is a claim no launch of this release recorded
	// one for — a claim that records no process, or whose process an earlier release launched —
	// and the zero Repository is a launch that named no repository. The store keeps it in
	// claims.working_repository, read only for the incarnation it was recorded for.
	WorkingRepository *ghrepo.Repository
	// Enrollment is the secrets broker's record of the claim's running process, when the runtime
	// enrolls pods: the enrollment id, and the incarnation it was made for. It is
	// revoked and cleared wherever the process is let go (letGo), so a record for another
	// incarnation is never acted on.
	Enrollment *Enrollment
	State      ClaimState
	Budgets    Budgets
	// LaunchFailureTimes is when each launch failure the launch budget counted (chargeLaunch)
	// within the last launchFailureWindow was charged, oldest first, and at most
	// launch_failure_limit of them: the window a claim's launches are held to. A claim whose
	// window holds the limit is launched no more until
	// the oldest of them is an hour old (launchFailuresFull, waitOutLaunchFailures). It goes where
	// Budgets.LaunchFailures goes at the agent's ready (ready, dropOutlivedRelaunch), at a retry
	// a person or the controller asks (RequestAskedRetry, ForgetLaunchFailures) and at the first
	// start of a person's re-admission that reaches the claim (takeReadmission), and nowhere else:
	// the workflow's every other retry of a failed claim, which starts the budget over, leaves it.
	// It is persisted (claims.launch_failure_times), so a daemon restart reads the
	// window the daemon before it left.
	LaunchFailureTimes []time.Time
	// Readmissions is the newest person's re-admission of each issue whose reset of
	// LaunchFailureTimes the claim took (takeReadmission), nil where it took none: a start that
	// carries one of them again, or an older one of the same issue — the outbox's next attempt of
	// the same row, another start of the same re-admission, a start of the child's re-admission after
	// the root's came between — resets nothing, so failures counted after the reset stand. It is
	// written with the window it cleared and persisted
	// (claims.readmissions), so a restart's replay of the start resets nothing either.
	Readmissions Readmissions
	// Failure is the reason a terminally failed claim could not continue. It is cleared before a
	// retry and persisted so a daemon restart can report the same failure to the workflow.
	Failure string
	// PodEnd is the last pod end this claim's process was observed to have died of, as the
	// runtime read it off the pod itself (runtime.Observation.PodEnd): `Evicted: The node was low
	// on resource: ephemeral-storage. ...` and nothing of the role's own log. It is what lets the
	// failure the workflow is told name the cause a role never chose, where Failure alone says
	// only that the relaunch budget ran out.
	//
	// It is written where died records a death — a suspension over a dead process records one
	// without it (suspendOverADeadProcess) — and cleared with Failure at each launch (launchTries),
	// so a claim that comes back and later fails for something else carries nothing of the
	// earlier end. The retry that admits a failed claim again clears Failure and not this
	// (retry), so a retried claim whose launch has not run yet still carries the pod end of its
	// last death. Since a launch clears it, a failed claim that holds one failed with no launch
	// since the death that wrote it.
	//
	// It is durable for the reason Failure is: the failed claim is what a restarted daemon
	// reports the failure from. A failure whose fact no daemon applied — the live apply failed, or
	// the daemon's stop cut it off after the claim's state was written — is applied at the next
	// boot from the claim read back from the store (the daemon's replayTerminal), and that fact
	// names the pod end only where the store kept it.
	PodEnd string
	// FailureCause is the one word for what failed the claim, written beside that sentence by the
	// site that failed it (fail), and FailedAt is when it did. Both are cleared where Failure is,
	// by the retry that gives the claim another run and by the launch of that run (retry,
	// launchTries), so a claim carries them from its failure until it is run again — a claim an
	// operator retired after it failed still carries them — and they are persisted with it, so
	// an agent reading the claim after a daemon restart reads the cause the daemon that failed
	// it chose.
	FailureCause FailureCause
	FailedAt     time.Time
	// LeakCheckCause is the sentence a launch try's start was refused with because the shared
	// public leak check could not be put in place in the role's pod (runtime.LeakCheckCause), and
	// "" when the latest try started its process, failed for another reason, or was cut short by
	// its own context, which refuses nothing. launchTries writes it from the outcome of every try
	// and does not clear it at the start of one, so it reads the same across the backoff between
	// tries; the retry that revives a failed claim clears it with the failure record (retry). It
	// is kept beside Failure rather than in it: a claim that fails on it carries Failure `launch
	// failures ran out: <the error>` and the cause word launchTries chooses, and this field says
	// which check refused it.
	LeakCheckCause string
	// PendingCause is what failed the process whose relaunch is now under way
	// (relaunchAfterFailure), and "" for a claim relaunching after no failure. It is the cause a
	// launch the runtime then refuses fails under, so a claim that died and whose relaunch the
	// runtime refused reads died rather than launch_refused, which is what the architect must act
	// on (launchTries).
	//
	// It is durable for the reason Claim.DeathCharged is: the relaunch that carries it lives in
	// memory — a parked wake's turn, and the retry relaunchLater holds in m.relaunch — while a
	// restored claim is taken up from what the store holds, so a daemon replaced between the
	// charge and the budget running out would write launch_refused for a claim that died. It is
	// cleared where Budgets.LaunchFailures is put back to zero, by the agent's ready and by the
	// whole-budget reset of a retry, because the pending cause and the launch-failure count
	// measure one episode, and by the decision that charges a death (died), whose relaunch
	// charges that death its launch failure and records died here as it does: so died here, on a
	// claim whose death is charged, says this death's launch failure is in the count beside it,
	// which is what keeps a raise of that relaunch after a restart from charging it again
	// (deathLaunchFailureCharged). A report that finds that death's process running while the
	// relaunch waits drops the relaunch and clears this with it (dropOutlivedRelaunch): no
	// relaunch of a failure is in flight any more. Where the kept agent is already up, the drop
	// also sets the launch failures to 0, standing in for the ready of the relaunch it dropped, so
	// the two go together there as at a ready.
	PendingCause FailureCause
	Pending      *Delivery
	// LastTurnStart and LastTurnEnd are when the agent last began a turn and when it last ended
	// one, each zero until that event happens. This is the one list of who dates a turn's start,
	// which the other places point to. A turn's start is when the daemon first learned of it: its
	// agent_start (beginTurn); the busy answer that said the agent is in a turn whose start the
	// daemon never read (recordBusyTurn), which that turn's own agent_start, read later, moves to
	// its own moment (busyTurnBegun); the agent's answer that it is streaming, which puts a ready
	// or idle claim a restart restored in working (sendPending's askFirst branch,
	// answerAskFirstAfterDrop); or an agent_start in a claim already working, which is a turn Oh
	// My Pi began under a compaction, or one it began under a compaction a restart forgot
	// (turnStartedWhileBusy). Each is dated where its start line is written (startTurn,
	// busyTurnBegun), so no path that starts a turn leaves it timed from the turn before, and
	// each writes the claim with its date. A turn's end is dated where the agent ends it
	// (turnEnded), and where the daemon ends it: a charged death (chargeDeath), the controller
	// keeper's end of a turn past its bound (endTurnPastBound), and a compaction's start, which
	// closes a turn whose end was never dated (compactStart). The end is written with the claim at
	// each, except the end of a turn that ran under a compaction: that is written with the
	// compaction's end (compactEnded), or with the death's own write where the process was lost
	// under the compaction and no compaction end runs (compactionLostProcess). Every other path
	// that ends a turn — a suspension that stops a process mid-turn, a displacement, a stale
	// address, the stale-plugin relaunch, the stall backstop, a death charged nothing — dates no
	// end, and leaves the times showing the turn open until a compaction or the next turn moves
	// them. They are persisted, so a restart keeps what was written: they are what a reader has to
	// tell a worker still making progress from one wedged in a turn or idle since yesterday, and a
	// claim rebuilt without them would look as if it had never worked.
	LastTurnStart time.Time
	LastTurnEnd   time.Time
	// TurnOutcomes are the newest turns the claim's agent ended that its backend's producer
	// reported, in (generation, sequence) order and bounded by the launch failure limit
	// (recordTurnOutcome). They are the window RefusedRun derives the run of refused turns from,
	// and they are persisted, so a daemon restart reads the run the reports before it left rather
	// than starting the count again. They go with the session whose turns they are (forgetStored).
	TurnOutcomes []TurnOutcome
	// LastDeathCause is why the claim's process was last found gone — the runtime's own account of
	// the death (runtime.Observation.Detail: an OOM kill, a node that went away, a pod the cluster
	// evicted), behind the daemon's plain sentence of its cause where the runtime read one
	// (deathCause) — and LastStartFailure why its last start did not produce a running agent — a
	// launcher that refused the start, an init container that failed, a pod that never became
	// ready (launchAfter's error). They are two answers to two questions, kept apart because a
	// claim that cannot start and a claim that keeps dying are different faults, and neither
	// overwrites the other. The death's cause is kept until another death replaces it. The start
	// failure is kept until another failed start replaces it or the agent says it is ready, which
	// ends the episode of launch failures it names (table.go's ready). So a start failure this
	// release records is one from after LastReady. A claim an earlier release left in any state
	// but ready, working or idle can hold one from before its last ready until its agent is next
	// ready; migration 20261123212127 cleared the ones it left ready, working or idle, and the
	// boot clears such a row a daemon of that release writes later (DropStaleStartFailure). Both
	// are a far side's text, kept as such: LastStartFailure as any far side's error text is
	// (storetext.FarSideError), and LastDeathCause as a far side's text (storetext.FarSideText)
	// under the runtime's own bound (deathCause).
	//
	// LastDeathAt and LastStartFailureAt are when the daemon recorded the cause beside each, by
	// its own clock, and zero where that cause is empty (#5349). The rule: each is set and
	// cleared only together with its cause, so a cause recorded again with the same text is given
	// its new time, and whatever drops a cause drops its time. A reader tells an old cause from a
	// current one by it, which the text alone does not say: a claim keeps its death's cause
	// through every later ready. The store writes each time with a digest of the cause it dates
	// and reads it back only beside that cause (the claim store's scanClaim); a cause an earlier
	// release recorded has no time, except after a rollback (the migration's header).
	//
	// LastReady is when the agent last said it could be prompted. LastDeathAt dates the death: a
	// LastDeathAt before LastReady is a death the running agent survived. All five are persisted:
	// the operator reading a claim after a restart is the one who has to act on them, and the
	// death's cause is what the record of that death names (endDied, EndedWork), which the
	// restarted worker is told (RelaunchSentence, interruptedTask).
	LastDeathCause     string
	LastDeathAt        time.Time
	LastStartFailure   string
	LastStartFailureAt time.Time
	LastReady          time.Time
	// BootTokenHash is the hash of the current launch's boot token, which the shim's hello and the
	// agent's registration are resolved by. CapabilityHash is the hash of the secret the agent's
	// registration was issued.
	BootTokenHash   []byte
	CapabilityHash  []byte
	UncertainStreak int
	// SuspendedBy is who suspended the claim while it is suspended, and "" otherwise.
	SuspendedBy SuspendSource
	// SuspensionHeld is whether a suspension is held for the agent's turn (holdSuspension), and
	// SuspensionHeldBy who asked for it. SuspensionHeldStep is whether that held suspension is a step
	// preparation's (RequestSuspend.StepSuspend), which the claim reads StepSuspended false for while
	// its turn runs, since the mark lands with the suspension. All three are memory only:
	// Machine.Claim reports them, and the store never writes them.
	SuspensionHeld     bool
	SuspensionHeldBy   SuspendSource
	SuspensionHeldStep bool
	// SessionLost is the cause of the forget that the launch this claim is being built a spec for
	// follows (startFresh): the launch is one the machine keeps that cause for (Machine.lostCause,
	// which says until when), and it is "" for every other launch. It is an argument of that one
	// build and of nothing else: the machine sets it on the copy of the claim it hands the spec
	// builder (spawnSpec), never on the claim it keeps or persists, so the new session is told it
	// does not continue its predecessor's transcript and nothing afterwards reads it.
	SessionLost SessionLoss
	// Compacting is whether the claim is working because its session is being compacted rather
	// than because a turn is (Machine.Compact). It is memory only, as SuspensionHeld is:
	// Machine.Claim reports it, so a caller can tell a claim in a turn from one being compacted,
	// and the store never writes it.
	Compacting bool
	// ProcessGone is whether the runtime's last report of the process this claim still records
	// found it gone (judge, reportedProcess): false for a claim whose last report found that
	// process running, for one the runtime has reported nothing of yet, and for a claim that
	// records no process at all. It is memory only, as Compacting is: Machine.Claim reports it,
	// and the store never writes it.
	//
	// This is the one statement of what it is for, which every other reader of it points to. A
	// claim stored working is in a turn, or it is one the launch that was to replace the
	// process it records never started, and this is what the machine's own side tells the two
	// apart by: a suspension that reaches such a claim is decided where it arrives rather than
	// held for a turn that will never end (holdSuspension). It is memory, so it is no answer
	// for a caller outside the machine: a restart forgets it and leaves the same claim reading
	// plain working, which is why both recovery doors read the process itself at the moment of
	// the request instead, and that read records here as the sweep's own report does
	// (ReadProcess, reportedProcess, api's refuseWorkingClaim). Two windows leave such a claim,
	// each of them a verdict of gone and then a step that wrote nothing of the claim:
	//
	//   - the take-back of the turn the dead process was running, which the store would not
	//     write: after a death (died) and after a displacement (displaced, replaceProcess),
	//     each of which takes the task back before it relaunches anything;
	//   - the tree lifecycle's refusal of the relaunch that verdict raised, which keeps the
	//     claim exactly as it stands (relaunchRefused). One refusal serves every launch, so it
	//     is met before the wake pacing (relaunchAfterFailure, launchAfter) and at a parked
	//     relaunch's own turn, where the wake is spent with it (runWake).
	//
	// A launch that does run clears it with the process it lets go (launchNow, letGo), and
	// while one waits its paced turn both doors read that launch first, so a claim whose
	// process died under a park is answered by the launch rather than by any read of that
	// process (relaunchWaits, ProcessReplacedByLaunch).
	//
	// What the next report of that same process is charged, and what it can end in, is died's
	// (DeathCharged).
	ProcessGone bool
	// DeathCharged is whether the end of the process this claim records is decided, and it means
	// one of two things, which the claim's record of that end tells apart (EndedWork.FromOutside,
	// decidedFromOutside):
	//
	//   - a death died decided: charged, or found to have nothing to charge. It is the decision
	//     died makes for one dead process, and the record that keeps a second report of that
	//     same process from being charged a second death;
	//   - an end of that process's pod from outside it, which endedFromOutside decides, charges
	//     nothing for and writes this all the same: a later report of that same process, which
	//     the record of that end sends back there (judge, recordedFromOutside), finds the end
	//     decided and decides it no second time.
	//
	// A reader that asks whether a death was charged takes Claim.chargedDeath, which is true of
	// the first alone: the queue a paced relaunch waits in (WakeQueue), and judge, which sends a
	// later report of such a death to died however the runtime read it (judgedDeath). A reader
	// that asks whether the end is decided, whichever of the two it was, reads this field itself:
	// died's guard against a second charge, the launch failure a death's relaunch charges once
	// (deathLaunchFailureCharged), the boot's choice of the claims whose decision it replays
	// (internal/daemon's recordedDeaths and recordedDeath) and the replay's own guard
	// (relaunchRecordedDeath), the launch a stop owes (stopOwesLaunch), and the clear a running
	// verdict writes (reportedProcess). The rule it keeps is written where it is applied (died,
	// endedFromOutside); what leaves a claim to be reported twice is ProcessGone's two windows
	// above.
	//
	// It is durable, and it is the one of these marks that is: a restart restores the claim a
	// refused or parked relaunch left standing over its dead process, and the boot reads this
	// record to raise that relaunch again at once (RecordedDeath, relaunchRecordedDeath), rather
	// than wait for the sweep's next report of the process, which is the second report of a
	// death this record says was charged. The replay raises the relaunch the decision raised: a
	// death's after its launch failure, and an end from outside the pod's charged nothing, which
	// EndedWork.FromOutside tells apart (decidedFromOutside). Charged a second time, the one
	// death walks the claim to the deaths limit and fails the worker for one dead process, in the
	// very window the claim is waiting to be relaunched out of — the window both recovery doors
	// reach it in, the fresh session by stopping it and starting it again (api's
	// refuseWorkingClaim, freshSession). Every write of it is made where the decision it records
	// is made, because the windows that leave such a claim are the windows where nothing else
	// writes the claim at all: died writes the charge with the count it charged, an end from
	// outside the pod writes it with its typed record (endedFromOutside, EndedWork.FromOutside),
	// and the report that finds the process running again writes the clear (judge,
	// reportedProcess). The read a recovery makes of the process records what it finds as such a
	// report does, and writes that clear in the same write (ReadProcess).
	//
	// It is of the process the claim records, as ProcessGone is, and goes with it: letGo clears
	// it with the process it is about, and the claim written there records no process for a
	// later report to be about.
	DeathCharged bool
	// MessageMarkAt is the moment a wake for a waiting Envoy message marked the claim, and the
	// zero time for none. The store holds it (claims.message_mark_at) and no write of this
	// package's reaches it there: the daemon stores the mark in the transaction of the listener's
	// report, or before it runs a start row whose wake carried a message, and then tells this
	// machine the mark the store holds (MessageMarked), so the copy here is the store's. The mark
	// stands only while it is later than LastTurnStart (Claim.MessageMarked): the role's next
	// turn, which is the turn that reads the message, clears it. A paced wake of a claim whose
	// mark stands waits in the pacing's first queue (WakeQueue), because Envoy keeps a role's
	// message an hour and then drops it, and a wake that waited behind a restart's backlog woke
	// its role to nothing (dispatch://INFRA-5682 R1).
	MessageMarkAt time.Time
	// SignOffMarkRow and SignOffMarkAt are the sign-off mark: the outbox start row of the merger's
	// start that the move into merging owes after the owner's sign-off, and that row's own creation
	// time, and 0 and the zero time for none. A row with the zero time is a mark that has ended
	// (endSignOffMark), which no retry of that row marks again. The store holds both
	// (claims.sign_off_mark_row, claims.sign_off_mark_at): the daemon stores the mark before it runs
	// that row and then tells this machine the mark the store holds (SignOffMarked), and the only
	// write of this package's that reaches them is the end of a mark (the store's PutClaim). A paced
	// wake of a claim whose mark stands (Claim.SignOffMarked) waits in the pacing's first queue
	// (WakeQueue), because the owner's sign-off is meant to start the merger at once, and a merger
	// that waited behind a restart's backlog waited half an hour.
	SignOffMarkRow int64
	SignOffMarkAt  time.Time
	// SignOffMarkEntry is the merger's phase entry the marked start was of
	// (claims.sign_off_mark_entry), the fence a pause's start that carries the mark on is held to:
	// it marks the claim only while the issue stands in merging on that entry (internal/daemon's
	// outbox), so a pause's start never puts work the issue has left or entered again ahead.
	SignOffMarkEntry int64
	// AwaitsPod is the live pod this claim's launch waits on, and nil for none: the claim's last
	// launch try was refused because that pod waits for its update round
	// (runtime.AwaitingPodRound: a pod built before the exchange identity, or before the
	// deployment defined the claim's role, runtime.AwaitsPodUpdate), and the claim records no
	// process (Locator is nil) until a later try starts one. It is memory only, as ProcessGone is:
	// Machine.Claim and View report it, the daemon's pod-update sweep reads it off the machine of
	// each claim that records no process (Machine.AwaitsPod), and the store never writes or reads
	// it. A daemon restart forgets it.
	// The claim's next refusal records it again (startWaitsForPodRound), but only when the
	// restarted daemon starts that launch again: after the boot's orphan reconciliation, and at the
	// turn the wake pacing gives it (internal/daemon's relaunchUnfinished). In a restart of many
	// pods that can be more than a minute later, and a sweep before then does not see the pod.
	//
	// It is what the daemon's update round has of such a claim, which may be the issue's only
	// one: the round opens over this pod as over a pod a process runs in, waits on no answer and
	// no turn of the claim, and replaces the pod through this locator where no claim records a
	// process there. internal/daemon's podUpdateGroups sets it on each claim it groups that
	// records no process (Machine.AwaitsPod), and two functions there read it: podLocator (which
	// groupPod, groupDrift and podKnown read the claim's pod through) and awaitsRoundPod (which
	// podProcess reads). The doc of awaitsRoundPod says what the round does with such a claim.
	AwaitsPod *runtime.Locator
	// AwaitsPodSince is when the wait AwaitsPod names began, by the machine's clock: the refusal
	// that first named that pod, which each later refusal naming the same pod keeps. It is zero
	// where AwaitsPod is nil, and memory only, as AwaitsPod is, so a restart begins the wait again
	// at the restarted daemon's first refusal. internal/daemon's podUpdateGroups sets it beside
	// AwaitsPod.
	AwaitsPodSince time.Time
	// RegisteredPods is the set of pods, by uid, in which an agent of this claim registered a
	// session, as its machine knows it: each registration adds the pod of the process that
	// registered (register), and a process in no pod (a tmux pane, a locator with no pod) adds
	// nothing. Nothing takes a pod out of it, not a session lost or forgotten, a let-go, or a
	// relaunch into another pod, since an agent that registered in a pod had a worker there, and
	// what that worker did not push was on that pod's disk. The daemon's update round reads the
	// set to name a member that lost work (internal/daemon's workOnRoundPod).
	//
	// A machine built over a stored claim does not know where the claim registered before it was
	// built, so it reads the set off the stored claim (bootRegisteredPods). It is memory only, as
	// AwaitsPod is: Machine.Claim and View report it, the daemon's pod-update sweep reads it off
	// the machine of each claim it groups (Machine.RegisteredPods), and the store never writes or
	// reads it (StoredClaim).
	RegisteredPods RegisteredPods
	// PluginContract is the contract the current registration declared: 0 means no contract has
	// been recorded, which every claim has at the first boot on this release. It is set whenever a
	// registration records Session/SessionFile/CapabilityHash (register, reregister).
	PluginContract int
	// PluginRelaunchFor is the daemon contract the last stale-plugin relaunch was made for, 0 when
	// none. It is written where that relaunch starts the process the stale one is replaced with
	// (launchNow, commitPluginRelaunch), by that launch's own write, and cleared when a
	// registration records the daemon's own contract, so a registration that still differs while
	// it equals the daemon's contract is the one that is charged rather than relaunched again
	// uncharged. A relaunch that was decided but never launched — refused, abandoned at its turn,
	// or ended in a suspension — writes nothing here, so the mark always names a relaunch whose
	// launch was recorded (relaunchMarked, staleRegistration); that write comes before the runtime
	// starts the process (commitPluginRelaunch).
	PluginRelaunchFor int
	// AgentResumeGeneration is the generation of the launch that had Oh My Pi resume the claim's
	// session by its id itself (`--resume=<session id>`, runtime.SpawnSpec.ResumeByAgent), and 0
	// where no such launch is outstanding. start sets it, and only while it is 0, with the launch
	// it names; register clears it in the write that records the session and its file, and the
	// forget clears it with the session (forgetStored). No other code writes it. The store keeps it
	// in claims.agent_resume_generation.
	AgentResumeGeneration uint64
	// ReviewLaunchHead is the head a reviewer's launch gave it (runtime.SpawnSpec.ReviewHead, ""
	// for a launch given none), and ReviewLaunchGeneration that launch's generation: where the
	// clone the reviewer's process works in stands, since the launch makes or moves that clone and
	// nothing moves it while the process runs. spawnSpec sets both for a reviewer, and they reach
	// the store with the write that records the process the launch started (launchNow), so a
	// daemon that restarts and re-adopts a live reviewer knows where its clone stands
	// (reviewHeadHolds). A generation other than the claim's own — 0 on a row whose columns hold
	// null, as a release before this one leaves them, which the store reads as "" and 0 — says
	// nothing of the process the claim records, whose next task waits for a launch at the record's
	// head. Every other role leaves both empty. The store keeps them in the nullable
	// claims.review_launch_head and claims.review_launch_generation.
	ReviewLaunchHead       string
	ReviewLaunchGeneration uint64
	// UpdateRound is the update round this claim is in, and "" when none is open: the round's
	// identity and its kind in one string. PodRoundPrefix and the pod's uid is the drift round of
	// the pod the claim runs on, which every claim of that pod shares, and PluginRoundPrefix and
	// the daemon's contract the per-claim round of a claim whose plugin is behind this daemon. A
	// round ends when the process it waits for is replaced. The daemon asks each role of the
	// round and replaces the pod once every asked role has answered, no turn runs and no claim's
	// activity report holds it (internal/daemon's roundEnd.holding), or at the round's bound
	// (pod_update_grace_minutes) whatever the roles answered and whatever runs, a holding
	// suspension excepted. Work that a role did not push goes with the disk the replacement
	// deletes.
	UpdateRound string
	// UpdateReasons is what the round was opened for, as the daemon found the drift: the task's
	// text and the operator's reading of why this pod is being replaced.
	UpdateReasons string
	// UpdateRepository is the repository the round's pod was built from, as that pod named it at
	// the round's open (runtime.Runtime.PodRepository), whatever drift opened the round, and the
	// zero Repository on a round whose pod named none, as a runtime with no such pod answers,
	// and while no round is open. On a round that a correction of the issue's repository opened,
	// the reasons name it too, but as text for a reader. The daemon reads this field instead
	// where it acts on the repository, on every round, because a correction can land while any
	// round runs: where the issue's record has left this repository, a message on an issue whose
	// pod went before its round was over, or whose round's replacement may have taken work, names
	// this repository's issue branch, and its workspace where the pod's disk is a kept volume
	// that is still there (internal/daemon's roundMove). It is fixed at the round's open with the
	// reasons, and the round's end clears it (clearUpdate).
	UpdateRepository ghrepo.Repository
	// UpdateOpenedAt is the round's own clock — when the round was opened on this claim — and
	// UpdateTaskedAt is when the round's ask reached a session of this claim's role
	// (record.UpdateAsk, Machine.PublishUpdateAsk), nil until one has: the mark that makes the
	// sweep ask each claim of a round until one ask reaches it, and never after.
	// UpdateSignalledAt is when the worker answered ready_for_update, nil until it has.
	UpdateOpenedAt    *time.Time
	UpdateTaskedAt    *time.Time
	UpdateSignalledAt *time.Time
	// UpdateHead is the commit the worker reported, when it signalled, as the head of its issue
	// branch at origin, and "" when it reported none (a planner step that runs before the branch's
	// first push). It is the worker's word, which nothing verifies.
	UpdateHead string
	// UpdateToldAt is when this round was last told to the controller, so one round is not told
	// again at every sweep that finds it open.
	UpdateToldAt *time.Time
	// UpdateLeftRound is the pod round this claim left, and "" when it has left none: the daemon
	// started the claim's process again in another pod than the one that round was opened over
	// (launchAfter).
	//
	// It is the round's own record of the claim's part in it, and every reader of that part
	// reads it rather than the locator: the locator moves under a relaunch and goes with a
	// suspension (letGo), so a part derived from it thaws the moment a claim is suspended, and a
	// late answer from the process in the new pod counts for a round it took no part in.
	// UpdateRound is left as it was when a claim leaves, so the claim is still a member of the
	// round it left and the report of what that round's pod took with it still weighs the claim.
	// Whether that claim had answered when it left is UpdateSignalledAt, which nothing writes
	// once the claim has left (podUpdateSignalled refuses the answer). Only the round's end
	// clears it (clearUpdate).
	UpdateLeftRound string
	// ProviderErrorRun is how many turns of this claim ended in a provider error in a row, and 0
	// for a claim whose last turn ended with none. A refused turn a prompt ran is counted from that
	// prompt's result (promptResulted), and a refused turn that ran no prompt of the daemon's from
	// its report (unpromptedTurnEnded), in the one run; a clean prompt result and a clean report,
	// prompted or not, each end it (turnOutcome). At providerErrorRunTold the run is handed once
	// to Deps.ProviderErrorRunReached, and not again until the run is back at zero: a turn with no
	// error, a compaction that compacted the session (compactEnded) or a forgotten session
	// (forgetStored) puts it there. It bounds nothing: R2 of dispatch://INFRA-956 forbids an
	// attempt limit here, since a limit would fail every claim of a project at once in a provider
	// outage.
	ProviderErrorRun int
	// Step is what the daemon last saw this claim's agent do, as the tool frames of its stream
	// report it. It is written by the store's PutClaimStep alone and read back with the claim;
	// no write a machine makes carries it or erases it, a launch's included: the store's putClaim
	// names none of its eight columns. The activity report below is held the same way but for
	// that one write, which clears the report and leaves the step as it stood.
	Step StepRecord
	// ActivityAt, ActivityBackground, ActivityKinds and ActivityNextReminderAt are what the
	// process this claim runs now last reported it was doing (POST /legion/v1/claims/activity):
	// when it read what it was doing, the zero time for a session that has reported nothing;
	// whether that reading found background work of the session's own running, and the kinds it
	// named; and when the phase reminder armed in that session is due, the zero time for none.
	// They are written by the store's PutClaimActivity alone and read back with the claim, as
	// Step is: no write a machine makes carries them, and a launch's write clears them.
	//
	// The store's putClaim sets all four to their zero values on a write that moves Generation
	// (launchTries), because the report describes the process that made it and the launch replaces
	// that process; and a report is written only onto the launch whose secret the route
	// authenticated it with, so one a dead process sent around its relaunch is never written over
	// that clear, whatever the route answers it (store's PutClaimActivity). So a worker displaced
	// into a replacement pod while a background task of its own ran is read as a session that has
	// reported nothing, not as one still waiting on that task.
	//
	// The daemon's minute sweep reads them off the live claim, which is the only reading it has
	// of what a quiet worker says it is waiting on (internal/daemon's tellSilentPhaseWorkers,
	// config.Config.WorkerBackground). The rules over a run read the same report from the record
	// instead (record.RoleClaim).
	ActivityAt             time.Time
	ActivityBackground     bool
	ActivityKinds          []string
	ActivityNextReminderAt time.Time
}

// EntryHandshake is the handshake between the daemon and a claim's worker over one phase entry:
// the entry, the issue generation the entry's task was of (Delivery.Generation), when a task of
// that entry was first queued to the claim (the first such Delivery.QueuedAt) and when a turn of
// the claim's worker first confirmed a task of it (the first such Delivery.ConfirmedAt). The zero
// value names no entry, and a zero ConfirmedAt is an entry no turn has confirmed a task of.
type EntryHandshake struct {
	Entry       int64
	Generation  uint64
	QueuedAt    time.Time
	ConfirmedAt time.Time
}

// queued is h once a task of entry, of generation's run, was queued to the claim at the moment at.
// Where h already names that entry of that run it stands as it is: a second task of one entry is
// a sweep's re-send after an unconfirmed retirement put the entry back (retirePending), or a held
// phase's retry (RequestDeliver.ResendEntry), and the entry was still first queued, and perhaps
// confirmed, when h says. Any other entry replaces h with that entry, queued at and confirmed by
// no turn yet.
func (h EntryHandshake) queued(entry int64, generation uint64, at time.Time) EntryHandshake {
	if h.Entry == entry && h.Generation == generation {
		return h
	}
	return EntryHandshake{Entry: entry, Generation: generation, QueuedAt: at}
}

// confirmed is h once a turn confirmed the task d: the first confirmation of a task of h's entry
// and run is recorded at d.ConfirmedAt. Every other confirmation leaves h as it stands: a later
// one of the same entry, which a task a death took back and sent again makes, and one of a task of
// another entry or of no entry, a wake's or an operator's, which is no part of this handshake.
func (h EntryHandshake) confirmed(d Delivery) EntryHandshake {
	if d.Entry == 0 || d.Entry != h.Entry || d.Generation != h.Generation ||
		d.ConfirmedAt.IsZero() || !h.ConfirmedAt.IsZero() {
		return h
	}
	h.ConfirmedAt = d.ConfirmedAt
	return h
}

// unconfirmed is h once the daemon took back the confirmation of the task d, and whether that
// changed h: a refusal or a busy answer said the turn that confirmed it was not d's, so the worker
// never took it, or a let-go cut that turn off before anything said whose it was (interrupted,
// confirmationInDoubt), so nothing says the worker took it. Where that confirmation is the one h
// recorded — d is of h's entry and run, and its ConfirmedAt is h's — h is unconfirmed again, the
// task's next real confirmation is recorded in its place, and the answer is true. Any other
// take-back leaves h as it stands and answers false: one of a task of another entry or of no
// entry, and one of a later confirmation of h's entry, after the first one stood. The bool is
// what its callers read to know whether the claim's write must carry the handshake, rather than
// comparing two handshakes that hold times.
func (h EntryHandshake) unconfirmed(d Delivery) (EntryHandshake, bool) {
	if d.Entry == 0 || d.Entry != h.Entry || d.Generation != h.Generation ||
		d.ConfirmedAt.IsZero() || !d.ConfirmedAt.Equal(h.ConfirmedAt) {
		return h, false
	}
	h.ConfirmedAt = time.Time{}
	return h, true
}

// StepRecord is the claim's record of its agent's last step: the last call the agent made, when
// the daemon saw it, and when the turn that call belongs to began (INFRA-1274). The backstop that
// ends a turn whose agent has stopped stepping reads this and guesses nothing. The call it names
// is replaced by the next call and cleared by nothing, so after a recovery — the hung process
// ended, the claim relaunched, a turn begun on the replacement — it still names the call that
// was open when the agent stopped.
//
// It is no part of a machine's state. The frames it is built from arrive between a machine's
// writes, and a machine's in-memory claim does not carry them, so one write of the whole claim
// would erase every step seen since that machine read it. The store writes these columns through
// a narrow call of their own for that reason.
type StepRecord struct {
	// At is when the daemon received the agent's last step, and the zero time for a claim whose
	// agent has stepped none. On a write the zero time records the call without moving the
	// claim's last-step time: the fence on a frame of a connection that is no longer the claim's
	// (staleStep), which is a frame of a process already replaced, and says what that agent was
	// doing and nothing about what the claim is doing now.
	At time.Time
	// TurnStartedAt is when the agent's current turn began, which is what a claim whose agent has
	// sent no tool frame at all is judged from. On a write the zero time leaves the stored turn
	// start where it is, so an ordinary step does not erase the turn it belongs to.
	TurnStartedAt time.Time
	// Tool and CallID name the call the agent is in: the tool, and the call id the start and end
	// frames pair by, which is the only thing that tells two calls of one tool with
	// byte-identical arguments apart. On a write an empty CallID is a write that carries no call
	// at all — a turn's start — and leaves the call the record names where it is; a write that
	// carries one carries every field of it.
	Tool   string
	CallID string
	// ArgsBytes is the length of that call's arguments and ArgsHash a hash of them. Their text is
	// never kept: a shell command routinely holds a credential, and this record reaches every
	// surface an operator reads.
	ArgsBytes int
	ArgsHash  string
	// StartedAt and EndedAt are when that call's start and end were received. A call still open
	// has a start and no end, which is the shape a stalled turn leaves behind.
	StartedAt time.Time
	EndedAt   time.Time
}

// The two kinds of round Claim.UpdateRound spells, each with what identifies it: a pod's, which
// every role claim of one issue shares, and one claim's own plugin round. They are here, beside
// the field, because a round is matched in this package and written in internal/daemon's sweep
// (openPodUpdate), which recognises the rounds it must carry by them.
//
// The round's id is the one record of its kind: PodRound is how a pod's is written, the prefix
// above all that is left of how a plugin round was written, since nothing of this release writes
// one, InPodRound and InPluginRound how a claim's round is read, and IsPodRound and IsPluginRound
// how a round id is read on its own. Nothing else carries the kind beside the id, so nothing can
// disagree with it.
//
// No daemon on this release writes a plugin round: the stale-plugin lane relaunches a stale
// process and asks its worker nothing (plugin.go's refreshPlugin). The plugin half of this is
// how a claim a daemon of an earlier release left in such a round is found and taken out of it
// (endCurrentPluginRound, the end the sweep posts), and it stays until no daemon that can write
// one is left to restart from.
const (
	PodRoundPrefix    = "pod:"
	PluginRoundPrefix = "plugin:"
)

// PodRound is the round id of the drift round of the pod with this uid, which every claim of that
// pod shares.
func PodRound(pod string) string { return PodRoundPrefix + pod }

// InPodRound and InPluginRound say which kind of round this claim is in; both are false for a
// claim in no round at all. IsPodRound and IsPluginRound ask the same of a round id on its own,
// so the words and the claim's own reading can never part company. IsPodRound is the one with
// callers that have a round before any claim holds it (LeftPodRound, asked about a round the
// claim may not record and answering for a pod round alone, so the empty round nobody is in is
// no round it left; the workflow's idle rule, reading a round it was handed); IsPluginRound
// is reached through InPluginRound alone, since the deletion of the plugin round left no caller
// holding such an id on its own.
//
// The number a plugin round's id carries after `plugin:` is the daemon's contract number and not
// the worker's: the round was opened by a daemon over a claim whose plugin spoke something else,
// and the id records the contract that daemon spoke, which is what the claim's process had to
// reach rather than what it had. So `plugin:59` in a claims row or a log line names a daemon at
// 59 and says nothing of the worker's own contract, and a reader who takes it for the worker's
// reads it backwards. No case asserts this wording: a test that pins prose goes red at every
// rewording and proves nothing of behaviour (dispatch://INFRA-2694).
func (c Claim) InPodRound() bool { return IsPodRound(c.UpdateRound) }

func (c Claim) InPluginRound() bool { return IsPluginRound(c.UpdateRound) }

func IsPodRound(round string) bool { return strings.HasPrefix(round, PodRoundPrefix) }

func IsPluginRound(round string) bool { return strings.HasPrefix(round, PluginRoundPrefix) }

// LeftPodRound is whether this claim left the pod round named: that round's pod died and the
// claim was started again in another one while the round was still recorded on it. The work the
// round asks about went with the dead pod's disk, so the process now running takes no part in
// that round at all: it cannot answer for that work. The claim's part stands as the dead pod
// left it, answered or not, until the round ends.
//
// It takes the round rather than reading the claim's own, because the two are not always the
// same question and the difference decides whether a disk is deleted. A claim that left round X
// and that round Y's own open has not reached yet still records X, and it is no claim of Y that
// has left: Y has asked it nothing, and it holds Y's pod until Y does. Read of the claim's own
// round instead, such a claim would stop holding Y's pod, and Y could delete a disk the claim
// still had unpushed work on. UpdateLeftRound is written for a pod round alone
// (leftPodRoundAt), so the two equalities here are the whole question.
//
// It is read from the round's own record and from nothing else (UpdateLeftRound, written by
// leftPodRoundAt where the launch records the pod its process came up in). Derived from the
// locator, it would be a fact about where the claim's process is now rather than about the
// round: a suspension clears the locator (letGo), the claim would read as one that had never
// left, and the answer its new pod's process gives late would be taken for the round.
//
// It is exported because internal/daemon's sweep asks the same question of the same record when
// it decides whom a replacement still waits for, and one predicate is what keeps the two from
// drifting apart.
func (c Claim) LeftPodRound(round string) bool {
	return IsPodRound(round) && c.UpdateRound == round && c.UpdateLeftRound == round
}

// HoldsSession is whether session is the one the claim holds. The claim holds its session as the
// store keeps it: register records the session of a registration Handle gave through the store's
// rule, and a restart reads it back so. A session is compared as the store would keep it
// (storetext.Text), because internal/api and internal/daemon ask this with a session of their own
// — an API request's, a notice's recipient — which no Handle has given through the rule, and an
// agent whose session id holds a NUL is the claim's own agent before a restart and after one.
func (c Claim) HoldsSession(session string) bool { return c.Session == storetext.Text(session) }

// OpenTurn is the start of the turn the claim's times show open, and whether they show one: its
// last turn began after its last turn ended (Claim.LastTurnStart, Claim.LastTurnEnd). A start and
// an end at the same moment read as closed. This is the one reading of the two times; the
// machine's own turnOpen adds the working state to it.
func (c Claim) OpenTurn() (start time.Time, open bool) {
	return c.LastTurnStart, c.LastTurnStart.After(c.LastTurnEnd)
}

// MessageMarked is whether the claim's message mark stands (Claim.MessageMarkAt): a wake for a
// waiting Envoy message marked it, and the role has started no turn since, which would have read
// that message. It is the one statement of when a mark stands; the queue a paced wake waits in
// reads it (WakeQueue), and so does the line a message wake writes as it runs (wakeRan).
func (c Claim) MessageMarked() bool {
	return !c.MessageMarkAt.IsZero() && c.MessageMarkAt.After(c.LastTurnStart)
}

// SignOffMarked is whether the claim's sign-off mark stands (Claim.SignOffMarkRow): it has not
// ended, the row that wrote it is still the newest start row run against the claim (LastStartRow),
// and the merger's session has been neither ready nor in a turn since the row was made. The next
// start of the merger, a held merge's retry or an unsigned re-entry into merging, runs a row of its
// own, which must not read that mark. A relaunch of the same launch runs no row, the boot's or the
// release of a launch a pause held, so it keeps the mark; a launch that failed or whose work the
// issue left ends it (endSignOffMark).
func (c Claim) SignOffMarked() bool {
	return c.SignOffMarkRow != 0 && !c.SignOffMarkAt.IsZero() && c.SignOffMarkRow == c.LastStartRow &&
		c.SignOffMarkAt.After(c.LastReady) && c.SignOffMarkAt.After(c.LastTurnStart)
}

// endSignOffMark ends the claim's sign-off mark and keeps its row as the tombstone that holds a
// retry of that row from marking the claim again (markSignOff, the store's MarkClaimSignOff). The
// claim's next write ends it in the store too, and only where the store still holds that row.
func (c *Claim) endSignOffMark() {
	c.SignOffMarkAt = time.Time{}
}

// EndSignOffMark ends the sign-off mark of start row row (endSignOffMark) where the claim holds
// it, and writes the claim: the outbox's end of a start whose work the issue left before the
// claim was brought back, which reaches no decision that ends it (startLeft).
func (m *Machine) EndSignOffMark(ctx context.Context, row int64) error {
	m.mu.Lock()
	defer m.unlock()
	if err := m.rereadWait(); err != nil {
		return err
	}
	if row == 0 || m.claim.SignOffMarkRow != row || m.claim.SignOffMarkAt.IsZero() {
		return nil
	}
	m.claim.endSignOffMark()
	return m.persist(ctx)
}

// RuleMayResume says whether the rule may resume this suspended claim: every suspension but one
// that holds (SuspendSource.Holds), which holds until a resume lifts it — the operator's, or for
// the controller's suspension the controller's (HeldAgainst).
func (c Claim) RuleMayResume() bool {
	return c.State == StateSuspended && !c.SuspendedBy.Holds()
}

// PassedOverByRound is whether a pod update round passes over this claim by R1's rule, read of
// the claim alone. The round does not ask such a claim, does not wait for it, and does not wake or
// resume it (dispatch://INFRA-4109 R1). It is every suspension the rule may resume
// (RuleMayResume): a suspension by the daemon, by a root's exit, by an idle release, or by an
// unknown source. Such a claim runs no process and no turn in the pod, so an ask reaches no
// session. A wake or a resume for the ask would override the reason the daemon stopped the claim.
// For a released claim that reason is the approved decision of dispatch://INFRA-2981: an
// idle-released pod is not woken to be asked, because it holds no turn to interrupt.
//
// The round makes one exception that the claim does not carry: a claim a project's pause stopped
// is suspended released too, and the round asks it once its agent is ready and waits for it while
// the daemon's podHolds.owes in internal/daemon holds (internal/daemon's roundClock.passesOver,
// which reads this method and that rule). PublishUpdateAsk still refuses an ask to every claim this
// method names, a claim the pause stopped included: a publish to a role with no holder raises a
// role wake, and the sweep asks a claim only once its agent is ready, when the claim is no longer
// suspended.
//
// A suspension that holds (SuspendSource.Holds: the operator's or the controller's) is not passed
// over. A person's suspend route and the boot's session-conflict suspension record the operator's.
// A fresh session records its caller's: the operator's for the operator's `legion claims retry
// --fresh-session` (api's retryClaim), and the controller's for the fresh_session of its `legion`
// tool (api's claimFreshSession). The controller's suspend through that tool records its own.
// Each holds the round until a resume lifts it (dispatch://INFRA-2981 R5, RuleHolds).
// internal/daemon's roundAsks (through roundClock.passesOver) and PublishUpdateAsk both read this
// method, so the ask, the wait and the publish state R1's rule once.
func (c Claim) PassedOverByRound() bool {
	return c.RuleMayResume()
}

// Released is whether the claim is the one suspension a wake brings back: the daemon released its
// idle issue pod, so the claim keeps its session, its phase and its pending task, and the next
// wake for its role resumes it (SuspendedByReleased). Every rule that acts on a released claim —
// the wakes, the notice routing, a reader in a transaction and the role-holder publication (each
// through HoldsRole), the stranded report, a release the store cancelled — reads it here rather
// than spelling the pair out again.
func (c Claim) Released() bool {
	return c.State == StateSuspended && c.SuspendedBy == SuspendedByReleased
}

// RuleHolds is whether a suspension that holds blocks a daemon rule: the claim is suspended by the
// operator or the controller, or such a suspension is held for its agent's turn. Holder says which
// of the two.
func (c Claim) RuleHolds() bool {
	return c.Holder().Holds()
}

// StepSuspends is whether a step preparation's suspension stands over this claim now: the claim is
// suspended for its step's own agent with the mark (Claim.StepSuspended), or such a suspension is
// held for its agent's turn (SuspensionHeldStep), which the claim reads StepSuspended false for
// while the turn runs. A start that names no agent reads it from one snapshot to leave the claim for
// its step's own agent rather than resuming the session another agent holds (the daemon's outbox).
func (c Claim) StepSuspends() bool {
	return c.StepSuspended && c.State == StateSuspended || c.SuspensionHeldStep
}

// HeldAgainst is the refusal of a request the project's controller asks (by) that the operator's
// own suspension stands over, held for the agent's turn or landed: ErrOperatorHolds, since only
// the operator lifts that suspension. Such a request would lift the hold (a resume), take it over
// or change nothing (a suspend), or end or restart the agent under it (a stop, a retry, a fresh
// session), so it is refused with nothing of the claim changed. It is nil for every other asker:
// the operator, whom nothing outranks, and the daemon and a release, whose request suspendRequest
// hands a held suspension's own source.
func (c Claim) HeldAgainst(by SuspendSource) error {
	if by == SuspendedByController && c.Holder() == SuspendedByOperator {
		return ErrOperatorHolds
	}
	return nil
}

// Holder is who the suspension over this claim's agent is for: the held one's asker while one is
// held, the recorded source while the claim is suspended, and "" otherwise. It is exported for the readers
// that name a hold to whoever must lift it (the daemon's pod-update notice, a production check's
// look), so each names the holder this machine decides by.
func (c Claim) Holder() SuspendSource {
	if c.SuspensionHeld {
		return c.SuspensionHeldBy
	}
	if c.State == StateSuspended {
		return c.SuspendedBy
	}
	return ""
}

// RuleHoldError says why a start or outbox delivery waits: the suspension that holds, which only
// a resume ends — the operator's for the operator's suspension, and the controller's or the
// operator's for the controller's. A holder neither of those two is no wait this names: the error
// names that holder rather than the resume of some other one.
func (c Claim) RuleHoldError() error {
	switch holder := c.Holder(); holder {
	case SuspendedByController:
		return fmt.Errorf("the claim is suspended by %s; its agent waits for the controller's or the operator's resume: %w", SuspendedByController, ErrHeldByController)
	case SuspendedByOperator:
		return fmt.Errorf("the claim is suspended by %s; its agent waits for the operator's resume: %w", SuspendedByOperator, ErrHeldByOperator)
	default:
		return fmt.Errorf("the claim is held by %q, which is no source whose suspension holds, so no resume its agent waits for can be named", holder)
	}
}

// ClaimView is a claim as its machine last published it (Machine.View), with what only the decision
// in flight knows.
type ClaimView struct {
	Claim
	// Stopping is whether the decision in flight is stopping the claim's process for good. A
	// suspension of a live process and a stop or a close stop it before their record (suspendNow,
	// release), while the claim still shows the state it is leaving; a failure, an exit and a
	// suspension over a process found gone or replaced stop it once their record is written
	// (makeStop), so the claim shows the state it moved to while the runtime stops the process. A
	// process retired and relaunched in one decision (chargePrompt, the registration deadline) is
	// not stopping: its claim keeps its role.
	Stopping bool
	// SendInFlight is whether a prompt of the claim's pending task is on its way to the agent:
	// the send's own goroutine is running, between startSend and the outcome that ends it
	// (fenceOutcome), so its adoption of the working copy or its prompt frame may be running
	// right now. The claim still reads ready or idle meanwhile, because the turn that prompt asks
	// for has not started — but the agent is about to be in one, and the adoption the prompt goes
	// behind is already rewriting the working copy the issue's roles share. So a reader deciding
	// who may adopt that working copy counts a send in flight as a turn (the daemon's
	// claimInTurn, supervise's Deps.IssueInTurn): two roles of one issue that each read the other
	// as idle would otherwise adopt it at the same moment (dispatch://INFRA-314).
	SendInFlight bool
	// WakeWaiting is the wake the pacing holds over this claim until its turn (reserveWake), or
	// the launch held out of the pacing for the claim's failed launches (WakeLaunchHeld), nil while
	// neither waits. It travels on the published view rather than behind the machine's lock
	// because none of its readers may wait on the decision in flight, which is the whole reason
	// View exists: the state route, a reader of every claim, takes it through
	// Machine.WaitingWake, which copies no claim (the daemon's supervision, api.State.WakesWaiting
	// for a paced wake and the claim's view alone for a held launch); the operator API's
	// recoveries read it to refuse a claim whose launch waits (api's relaunchWaits); and the
	// daemon's delivery wake reads it to hold a row until the turn of a launch that waits over no
	// process (internal/daemon's wakeForDelivery).
	WakeWaiting *WakeWaiting
}

// treeRoot is whether the claim is its tree's root claim (claim.IsTreeArchitect), which ends only
// when its tree closes.
func (c Claim) treeRoot() bool { return claim.IsTreeArchitect(c.Role, c.Issue, c.Tree) }

// Event is everything that reaches a machine: RuntimeObservation, StreamHello, StreamTurnStart,
// StreamTurnEnd, IssueTurnEnded, StreamPromptResult, StreamClosed, StreamLateRefusal,
// PromptAcked, PromptRefused, Timer, StalePlugin, PodUpdateOpen, PodUpdateEnded,
// PodUpdateSignalled, ResumePause, and the requests. The transition table has a row or a named
// ignore for every one in every state.
type Event interface{ isEvent() }

// Store is the persistence a machine writes through. A claim and its pending delivery are
// written separately: the delivery changes on every send, the claim far less often.
type Store interface {
	// AdmitClaim binds a new or reactivated claim to an open durable tree lifecycle and writes it
	// in that same short transaction. A cleanup reservation refuses before runnable work exists.
	AdmitClaim(ctx context.Context, c Claim) (Claim, error)
	// CheckLaunch rechecks the bound lifecycle before a claim persists StateLaunching or calls the
	// runtime; it returns the named cleanup wait without charging a launch failure.
	CheckLaunch(ctx context.Context, c Claim) error
	PutClaim(ctx context.Context, c Claim) error
	PutDelivery(ctx context.Context, token claim.Token, d Delivery) error
	// PutClaimAndDelivery writes both in one transaction: a confirmation records the claim and
	// the delivery its turn started, and half of that is a task nothing sends again.
	PutClaimAndDelivery(ctx context.Context, c Claim, d Delivery) error
	// RetireDelivery ends the claim's delivery and writes the claim it is given in the same
	// transaction: the run a claim serves is set by the retiring of the task that ran. A delete
	// that removes no row is refused two ways, because the table is keyed on the claim and not
	// on the delivery: ErrNoSuchDelivery where the row holds no delivery at all, and
	// ErrOtherDelivery where it holds one under another id.
	RetireDelivery(ctx context.Context, c Claim, deliveryID string) error
	// MarkDeliveryRan records on the claim's row that the result of the prompt whose turn the
	// delivery's confirmation took said that turn ran with no provider error (Delivery.Ran), and
	// writes nothing else of the row: it is the write of a prompt's clean result (promptResulted).
	// On a confirmed delivery that holds a copy (Delivery.Carried) the same transaction makes that
	// credit final. It is fenced on the delivery's id, as RetireDelivery is, so it never writes back
	// a delivery the store has already retired or writes over one a rotation of the id left on the
	// row: it is refused ErrNoSuchDelivery where the row holds no delivery at all, and
	// ErrOtherDelivery where it holds one under another id.
	MarkDeliveryRan(ctx context.Context, token claim.Token, deliveryID string) error
	// PutClaimStep writes the claim's step columns alone: what the daemon last saw its agent do
	// (toolStepped). It is apart from PutClaim because the record is built from frames that
	// arrive between a machine's writes, and a machine's claim does not carry it, so a claim
	// write would erase every step recorded since that machine read its claim. It answers
	// whether the store holds the claim at all.
	PutClaimStep(ctx context.Context, token claim.Token, step StepRecord) (bool, error)
	// HoldSessions records every one of holds as token's claim's within project when no claim of
	// the project has recorded it, and answers, in holds' order, the claim that holds each: token
	// itself when it recorded the name before or none had, another claim when that one recorded it
	// first, and the empty token for a name held for no claim. It records all of holds or none: a
	// name another claim holds leaves every other name unrecorded. A hold ends only by an
	// operator's release (ReleaseHolds), whatever becomes of the claim holding it (holdRecorded).
	HoldSessions(ctx context.Context, project string, token claim.Token, holds []Hold) ([]claim.Token, error)
	// ClaimHolds is every name token's claim holds within project, in kind and then name order.
	ClaimHolds(ctx context.Context, project string, token claim.Token) ([]Hold, error)
	// ReleaseHolds deletes every one of holds the table holds for c's claim within c's project and
	// writes c, in one transaction, and answers the names it deleted, in kind and then name order:
	// the operator's release (Machine.ReleaseNames), the one way a hold ends. A refused claim write
	// frees nothing, so the claim's record of which abandoned session a release freed never
	// disagrees with the names the store still holds for it.
	ReleaseHolds(ctx context.Context, c Claim, holds []Hold) ([]Hold, error)
	// ReadClaim is the claim of token as the store holds it, with its pending delivery, as Claims
	// reads each claim at a daemon start, and false with no error where the store holds no row of
	// token. It is the read a refused claim write is followed by (settleRefusal): the machine
	// builds itself again over what it answers, as a daemon start builds a machine over the claim
	// it reads.
	ReadClaim(ctx context.Context, token claim.Token) (Claim, bool, error)
}

// Specs builds the part of a launch the claim does not carry — the pane's environment, its
// secrets, its prompt, its workspace. The machine fills in who the launch is for: the claim's
// identity, the generation, the boot token, and the session file a resume continues.
type Specs interface {
	SpawnSpec(ctx context.Context, c Claim) (runtime.SpawnSpec, error)
}

// Clock is time as a machine sees it.
type Clock interface {
	Now() time.Time
	// AfterFunc calls f once d has passed from the clock's time at the call.
	AfterFunc(d time.Duration, f func()) Cancel
	// At calls f once the clock reaches at, at once when it already has. A timer due at a moment
	// is armed here, never for the wait from an earlier read of Now: time that passes between that
	// read and the arm would put the timer past the moment, and a test's clock, which another
	// goroutine moves forward without waiting, can move by any amount there. The envoy package has
	// the same shape in dispatch/api's hubClock (delivery_live_hub.go).
	At(at time.Time, f func()) Cancel
	// Sleep waits d, or returns ctx's error once ctx ends first.
	Sleep(ctx context.Context, d time.Duration) error
}

// Cancel stops a scheduled callback.
type Cancel interface{ Stop() bool }

// RealClock is the wall clock.
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now() }

func (RealClock) AfterFunc(d time.Duration, f func()) Cancel { return time.AfterFunc(d, f) }

func (RealClock) At(at time.Time, f func()) Cancel { return time.AfterFunc(time.Until(at), f) }

func (RealClock) Sleep(ctx context.Context, d time.Duration) error { return backoff.Sleep(ctx, d) }

// Timeouts are every wait a machine times.
type Timeouts struct {
	// Boot is the boot observation interval (worker_boot_timeout_seconds): each interval an
	// unregistered process is probed, and a live one is left alone.
	Boot time.Duration
	// RegistrationIntervals is how many boot intervals a live process gets to register, and again
	// from its registration to say it is ready, before it is retired
	// (worker_boot_registration_deadline_intervals).
	RegistrationIntervals int
	// RPC bounds a prompt's acknowledgement and, after it, the wait for the turn it should start
	// (worker_rpc_timeout_seconds).
	RPC time.Duration
	// Probe is how soon an uncertain process is probed again (probe_interval_seconds).
	Probe time.Duration
	// Stop is how long a suspension that arrives while the agent is in a turn waits for that turn
	// to end before it stops the process anyway (worker_stop_timeout_seconds).
	Stop time.Duration
	// LaunchBackoff is the first wait before a launch is tried again after a charged launch
	// failure, doubled for each failure charged since the claim was last ready, and jittered
	// (backoff.Wait): a launch the runtime refused, and a process relaunched after its charge
	// (relaunchAfterFailure) — one that died, or was retired at its registration deadline. The
	// daemon sets it to its launchBackoffFirst.
	LaunchBackoff time.Duration
	// ClaimWrite bounds each claim and delivery write a decision makes while it holds the machine's
	// lock, so a database that has stopped answering cannot hold that lock for as long as the
	// connection's own patience: every other event for the claim queues behind the decision in
	// flight, and a machine whose lock is held through an outage decides nothing at all. Through
	// the daemon's store (Deps.BoundWrite) it counts from the moment the pool hands the write a
	// connection, and a dial the write waits for runs under it too (store.BoundAfterAcquire); the
	// wait in the pool's queue before that is defaultClaimAcquire's. No setting names it, because
	// it answers a question about the write rather than about a deployment, and only tests set it.
	// Zero takes defaultClaimWrite.
	ClaimWrite time.Duration
}

// Deps is what a machine is built from.
type Deps struct {
	Runtime  runtime.Runtime
	Conns    runtime.Conns
	Store    Store
	Specs    Specs
	Clock    Clock
	Log      *slog.Logger
	Limits   Limits
	Timeouts Timeouts
	// ControllerSessionMaxAge is `controller_session_max_age_hours`: the age, read from its id (a
	// UUIDv7), past which the project controller's recorded session is forgotten by a relaunch the
	// daemon makes, so that relaunch spawns a fresh agent (replaceAgedSession,
	// dispatch://INFRA-2045 R3). 0 is the rule off, which is also every harness's value.
	ControllerSessionMaxAge time.Duration
	// WakePace is how fast the daemon lets this machine's launches out (reserveWake); its zero
	// value is the pacing off.
	WakePace WakePace
	// RefreshGate bounds how much of that pacing the stale-plugin refresh lane may hold at once:
	// a credit per refresh the lane has waiting, K of them, K the same rate WakePace carries
	// (RefreshGate, NewRefreshGate, and the gate's own file for why the lane is bounded where no
	// other is). The daemon builds one for all its machines and holds the same reference for its
	// own refresh pass, which corrects it from the wakes those machines publish
	// (internal/daemon's run, openSupervision, refreshStalePlugins).
	//
	// Every Deps carries one, never nil: a daemon or a harness that paces nothing builds
	// NewRefreshGate(0), which grants every request, so "the pacing is off" is read at that one
	// construction rather than at each asker of this field (admitRefresh, releaseRefresh,
	// refreshPlugin).
	RefreshGate RefreshAdmitter
	// PodStarts is the daemon's one gate over the starts into its issue pods: a claim of an issue
	// starts its process only when no other role of that issue's pod is starting or loading its
	// session, the order among the starts waiting is the spec's, and a load whose agent has not
	// registered podLoadBound after its process started holds the next start no longer
	// (PodStarts, and the gate's own file for why, dispatch://INFRA-5297). A start the gate cannot
	// grant at once parks on the machine until its grant, so no decision waits on it (askPod). The
	// daemon builds one for all its machines under the Kubernetes runtime, where every role of an
	// issue runs in the issue's one pod (internal/daemon's openSupervision). nil is a daemon whose
	// roles run in no pod — tmux — or a harness that builds none, and nothing waits: every start
	// goes to the runtime as it is asked. The project controller's claim never waits on it
	// (Machine.gated).
	PodStarts *PodStarts
	// PhaseRole names the role working the current phase of issue, which the gate's order puts
	// first among the starts no request raised that wait behind another (podQueue.next): the first
	// start to reach a pod that holds nothing goes at once whatever its role (PodStarts.grant). It
	// is the workflow's own reading of the issue record (internal/workflow's OpenStepsOf, of which
	// the first step in task id order names its role), "" for an issue it does not record, for an
	// issue no step of which takes work, and for a phase the architect works
	// (admitted, accepting), which has no phase worker, so the order falls back to claim.Roles
	// there. It is read at each start into a gated pod that no request raised, before the gate
	// answers, since the order reads it of no other, bounded by Timeouts.RPC; an error is logged
	// and read as no phase worker, so the start waits in the order of claim.Roles. nil is a daemon
	// with no workflow, where no role is the phase worker.
	PhaseRole func(ctx context.Context, issue string) (claim.Role, error)
	// Secrets is the secrets broker's enrollment routes for the runtime's pods. nil
	// deploys with no broker: no identity is kept, and nothing is enrolled or revoked.
	Secrets Enroller
	// Registrar keeps each process's pod registered at the secrets broker to trade under the
	// claim's session (ensureRegistered). nil — every deployment that names no
	// `runtime.kubernetes.agent_secrets.exchange_audience` — registers nothing, and pins and logs
	// no hello's key (helloKey). It reads the pod token the shim's hello carried, so it does
	// nothing without Secrets.
	Registrar Registrar
	// Identity is the git identity a role's commits carry on issue: its App's bot, minted for the
	// owner of the repository the issue works. A phase task hands it to the agent's working copy
	// before the task (adopts). nil, for a daemon with no workflow or no GitHub Apps, adopts
	// nothing.
	Identity func(ctx context.Context, role claim.Role, issue string) (runtime.GitIdentity, error)
	// IssueInTurn names a claim of issue other than except whose agent is in a turn now, or is
	// about to be, and reports whether there is one. The roles of an issue work one jj workspace,
	// so the adoption a phase task makes of its working copy is not a private act: one run while
	// another role is in a turn moves that role's worker onto a commit of this role's
	// (dispatch://INFRA-714), and a task that would adopt waits instead (sendPending). The daemon
	// answers it from the state its machines publish — a claim is StateWorking from its turn's
	// start to its turn's end, and carries a send in flight from the moment its own prompt and
	// that prompt's adoption go out (ClaimView.SendInFlight) — which is read without waiting on
	// any decision in flight (Machine.View). nil holds no delivery back.
	IssueInTurn func(issue string, except claim.Token) (claim.Token, bool)
	// DeliveryWaits is the wait c's pending task waits on, unsent, for a reason of the daemon's
	// that nothing of the claim records, and nil where it waits on none: a reviewer works only in
	// an issue pod at or above the contract floor, so a task for a reviewer whose process runs in
	// a pod below the floor waits for the pod that replaces it (internal/daemon's reviewerPods,
	// whose wait names the pod and its update round). The task stays pending and charged nothing,
	// and the next decision asks again (sendPending). A message the daemon holds for a reviewer
	// waits on it too (internal/daemon's deliverHeld). nil holds no delivery back.
	DeliveryWaits func(c Claim) error
	// ReviewHead is the head of issue's pull request as the daemon's record holds it now, ""
	// where it records none (internal/daemon's workflowRuntime.reviewHead): the head a reviewer's
	// task is for. A reviewer works only in a clone of its own made at the head its launch's spec
	// gave it (runtime.SpawnSpec.ReviewHead), which nothing moves while its process runs, so a
	// reviewer's task, and a message the daemon holds for it (ReviewHeadHolds), goes only to a
	// process launched at the head this answers, and a process launched at another is replaced
	// first, on its session (reviewHeadHolds, ReviewHeadMoved). It is asked only of a reviewer.
	// nil asks nothing and holds nothing back.
	ReviewHead func(ctx context.Context, issue string) (string, error)
	// IssueBackgroundWork names a live claim holding adoption. nil holds no delivery. A hold that
	// awaits a turn's report names when it lapses (AdoptionBackgroundHold.RetryAt), read on the
	// machine's own Clock, and is not answered at or after that moment.
	IssueBackgroundWork func(ctx context.Context, issue string) (AdoptionBackgroundHold, error)
	// AdoptionBackgroundLimit is when to notify the architect, not when to allow adoption.
	AdoptionBackgroundLimit time.Duration
	// AdoptionBackgroundStalled reports whether it queued the notice. A failed write is
	// retried at the next adoption decision.
	AdoptionBackgroundStalled func(context.Context, Claim, AdoptionBackgroundStall) (bool, error)
	// PhaseHolds says whether d, a delivery queued for c, is still the work of c's issue: the
	// workflow enqueues a task for the phase, run and entry its issue was in, and the outbox refuses
	// to start a role for a phase or an entry the issue has left (daemon/outbox.go), so a delivery
	// queued before the phase, the run or the entry moved on is that same staleness one step later
	// and is dropped rather than sent. The same answer judges a start's work before the claim is
	// brought back for it (StartWork), as a delivery of that phase and run. It is asked only about a
	// delivery or a start that names a phase; a task an operator delivered by hand names none and is
	// never put to it, which the machine decides rather than this answer. d's generation is 0 for a
	// task of no run, and its entry 0 for a task of no entry. nil holds every delivery.
	PhaseHolds func(ctx context.Context, c Claim, d Delivery) (bool, error)
	// LookHolds says whether production check look of issue, carrying lookID, still holds: the
	// check is open, it is the check look names, look is its current look and is open, the issue
	// is out of the workflow, and lookID is non-empty and equal to the check's current look id
	// (record.LookHolds). It is asked only about a delivery that names a production check look
	// (Delivery.CheckLook.Look > 0); every other delivery is never put to it, which the machine
	// decides rather than this answer. A delivery carrying no look id never holds. nil holds every
	// delivery.
	LookHolds func(ctx context.Context, issue string, look CheckLook, lookID string) (bool, error)
	// RetroWakeHolds says whether the tree root issue still takes the wake of a retro's finding
	// whose task its architect's claim holds (Delivery.RetroWake): its tree has left the workflow
	// or lingers, and a retro after a close of it is open or the last one ended within the hour
	// Envoy keeps the finding's message. Such a task names no phase and no run, so nothing else
	// drops it, and its text says a retro ran in the tree within the last hour, which is false once
	// the tree runs again or that hour has passed with no retro open: false drops it rather than
	// sends it. It is asked only about the task of a retro's wake. nil holds every delivery.
	RetroWakeHolds func(ctx context.Context, issue string) (bool, error)
	// RetroAfterCloseHolds says whether the retro Legion runs as a task of no phase, after the
	// close of issue or beside its merge, on the run the claim's held task names
	// (Delivery.RetroRun), is still open (no report, no bound, no `todo`, no return out of merging
	// and no next change's start has ended it) and issue takes its task (record.RetroTaskHolds).
	// Such a task names no phase, so no phase drops it, and its text says whether the issue is
	// closed and that the retro moves it nowhere, which is false once a todo takes the issue into a
	// new run or a next change takes it into a new generation (workflow's EndOpenRetro, with its
	// cause) or the merger's return sends it back into its steps (workflow's endRetroAtReturn);
	// once the retro has ended any way, nothing of it is owed: false drops it
	// rather than sends it. It is asked only about the task of such a retro. nil holds every
	// delivery.
	RetroAfterCloseHolds func(ctx context.Context, issue string, run RetroRun) (bool, error)
	// RootHears says whether the root of c's tree has an architect to hear d now: it runs, it does
	// not linger and it does not wait in `todo` for an admission slot. A root architect's task of
	// a run names no phase, so no phase ever drops it, and it waits on the claim until that claim
	// next runs — which can be after a park, a hand back to `todo` or a linger, generations later.
	// Such a task names a person's decisions, which its own confirmation tells (daemon's
	// settleKept, the claim store's putDelivery), so it is held rather than dropped: false keeps it
	// pending, unsent and uncharged, and the start of the root's next run sends it (StartedBy,
	// queue) — unless that start's own task supersedes it (supersedes), which retires it unsent
	// and leaves the decisions it names for the catch-up that follows. It is
	// asked only about a root architect's task of a run — never a phase worker's, never a task of
	// no run such as an operator's or a production check's. nil sends every delivery.
	RootHears func(ctx context.Context, c Claim, d Delivery) (bool, error)
	// RootTask is what a root architect's held task of a run says now: its text, what it names of
	// the decisions a person made while nobody in the root's tree could hear them (Delivery.Kept),
	// and what it carries of news of the approved design (Delivery.News), re-read from the record at
	// the moment the task is about to be sent. An issue the task names can have left this claim's
	// tree while the task waited, and the tree it stands in now is the one owed that answer: the
	// answer drops it from the task, releases this delivery's hold on its row and writes that tree's
	// architect a catch-up naming it, all in one write of its own. A task that carries news is
	// narrowed in its own text, which the news follows (record.DeliveryNews.Task), and its text and
	// its news are rendered again by the one render every send of news goes through, so the news
	// the answer carries is exactly what its text names. An empty text is a task that names nothing
	// now, which is retired rather than sent. It is asked only about a root architect's task of a
	// run (asksRoot), once that root has an architect to hear it, and about a resume task
	// (Delivery.Resume) at every send of it, whose text it writes from the record with the news the
	// task carries rendered after that text. nil leaves every task as it was queued.
	RootTask func(ctx context.Context, c Claim, d Delivery) (task string, kept, news []byte, err error)
	// DesignNews is what a task that carries news of the approved design (Delivery.News) says now:
	// its text, and what it still carries of that news, re-read from the record at the moment the
	// task is about to be sent, by the one render every task of news goes through (the daemon's
	// renderNews), so the news it answers is exactly what the text it answers names. The gate it
	// names can have closed again, and an item it tells can have stopped standing while the task
	// waited — a later approval replaced it, a changes request cleared it, or another delivery's
	// credit told it — so the answer drops each such item from the text and from the news, re-keys
	// each item that stands to the version its audience holds now, and says the gate as it stands.
	// An empty text is a task that queued for its news alone and has nothing left to say, which is
	// retired rather than sent. It is asked only about a delivery that carries news, and nil leaves
	// every task as it was queued.
	DesignNews func(ctx context.Context, c Claim, d Delivery) (task string, news []byte, err error)
	// TaskText is what a worker's held task says of its task's text now: the task with the owner's
	// part it ends with holding the text of the block of its own task, the plan task its start
	// named (Delivery.PlanTask), as the plan of the task's run gives it, re-read from the record at
	// the moment the task is about to be sent, and the news it carries with the start's own text
	// (record.DeliveryNews.Task) rewritten the same way. The task is a phase worker's start, of the
	// run it names, or the task of a retro of no phase, after the close or beside the merge, of the
	// retro's run (Delivery.RetroRun). A later version of the plan
	// can change the text of a running task while its task waits, or after a turn of it was cut
	// off and taken back (interrupted), and the task sent again, a fresh session's first among
	// them, carries the text the plan holds then. A task that holds no owner's part, or the text
	// already, is answered as it is. It is asked about a delivery that names a phase and a run, and
	// about the task of a retro of no phase, and never about the daemon's own delivery of a
	// relaunch's record; nil leaves every task as it was queued.
	TaskText func(ctx context.Context, c Claim, d Delivery) (task string, news []byte, err error)
	// WorkingCopy is what a worker's held task (a delivery that names a phase, or the task of a
	// retro of no phase, Delivery.RetroRun) says now of the working copy its role works: its text
	// and the news it carries (Delivery.News), with the task's working copy line written again, at
	// the moment the task is about to be sent, from the repository the claim's process works
	// (c.WorkingRepository), in the text and in the start's own text the news follows. The task was
	// composed from the issue's record when its start was written and is held until a send, and
	// neither that record nor the process need stand where they stood then: the record follows a
	// correction of the issue's repository at once, while the process goes on in the workspace it
	// was started in until its next launch, and that launch moves the line. A claim that records no
	// working repository, and a task with no such line, are answered as they are. It is asked at
	// every send of such a task (startSend), the one place a prompt goes out, and nil leaves every
	// task as it was queued.
	WorkingCopy func(ctx context.Context, c Claim, d Delivery) (task string, news []byte, err error)
	// TreeClosable answers whether the operator may close this claim's tree: false refuses the
	// close, and an error is the read itself failing, which the caller sees as a failure rather
	// than a refusal. It is asked for the operator's own close — the workflow's linger close is its
	// own decision — and here rather than by the caller, so the answer and the stop it decides are
	// one decision rather than two round trips apart; and by a refused stop of the tree's root,
	// whose refusal then names that close. It is not a lock on what it reads: an issue recorded for
	// the tree commits in its own transaction and can still land between this answer and the
	// retire. nil closes every tree.
	TreeClosable func(ctx context.Context, c Claim) (bool, error)
	// ClaimActivity reads the activity report the store holds for launch generation of the claim
	// token (the store's PutClaimActivity columns), and whether it holds one: false for a launch
	// whose process has reported nothing, and for any launch but the one the row records. It is
	// what a let-go reads the background work the process it lets go reported from (recordEnd,
	// launchActivity), because the machine's claim holds only what it read at its own boot, and
	// it is read before the launch's first write, which clears the report as it moves the
	// generation. It is a read of the record, as RootTask is, bounded by the claim-write deadline
	// where it is read; nil reads no report, so every let-go of a process that ran a turn
	// records that the daemon has none.
	ClaimActivity func(ctx context.Context, token claim.Token, generation uint64) (ActivityReport, bool, error)
	// PluginContract is the daemon's own plugin contract number (api.DaemonAPIVersion; supervise
	// cannot import api), compared against each claim's recorded PluginContract to decide whether a
	// registration or a restored claim is stale.
	PluginContract int
	// PluginRelaunchable is whether this daemon can relaunch a stale process onto a plugin at all:
	// true under tmux always (the pane resumes on the host's own plugin, which the boot gate holds
	// to this daemon's contract), and under Kubernetes iff a plugin pair to install is known. False
	// means a stale claim is recorded and reported, never relaunched or refused — relaunching
	// nothing it cannot build, and refusing nothing a relaunch is not already under way to fix.
	PluginRelaunchable bool
	// NoPluginInstall is whether a launch of this claim installs no plugin at all: it runs in a
	// pod whose image carries its plugin, which no install reaches (a Claude Code role's
	// claude-envoy under Kubernetes). Only the daemon knows a role's backend and the runtime it
	// launches into — this package cannot read the configuration a role is launched from — so it
	// states the fact here, as it states its plugin contract and whether it can relaunch at all.
	// nil is a daemon whose every launch installs a plugin, which is what every caller that
	// states nothing means.
	//
	// A claim it answers true for, at any contract, is never relaunched by the stale-plugin lane
	// and never charged for its stale registration (staleRegistration): the relaunch would keep
	// the pod, bring the same plugin back and charge the claim toward failed, and a failed claim
	// cannot push its work. Such a claim is left running, and the update round over its pod is
	// what carries it: its role is asked the steps of UpdateTask like any other, on its own Envoy
	// topic (internal/daemon's openPodUpdate), and the replacement brings it up on a new image
	// (internal/daemon's refreshStalePlugins).
	NoPluginInstall func(c Claim) bool
	// TaskConfirmed is told of each claim whose pending delivery a turn has just confirmed: the
	// agent took the work the daemon gave it. The workflow decides what a root still owes its
	// architect from that (admission's ReconcileAwaiting), so without it a root whose wait was
	// held by an untaken task would wait for the next tick. Nil tells no one. It is called inside
	// the machine's decision, so it returns at once.
	TaskConfirmed func(c Claim)
	// StartAtRefused is told of each task whose start of the working copy at its issue's branch the
	// shim refused (Delivery.StartAt, runtime.ErrStartAtRefused), with the shim's words: the daemon
	// tells the owning architect (`next-change-workspace`), and a person or the architect resolves
	// the branch by the refusal's ways out. The task waits, charged nothing. It answers nil only once
	// its notice is durable, and the machine marks the task told on that answer alone (StartAt.Told,
	// tellStartRefused), so a telling that failed is made again at the task's next refusal. The
	// hook tells each task once (the daemon's startAtRefused), since the mark reaches the store only
	// with the delivery's next write: a machine built again over the stored row after the store
	// refused that write asks for the telling again. It is called inside the machine's decision
	// under the claim-write deadline (Machine.write), which PauseStopped reaches through writeClaim
	// and this hook, which writes no claim row, directly. Nil tells no one.
	StartAtRefused func(ctx context.Context, c Claim, d Delivery, reason string) error
	// BranchStarted reads whether the issue's mark that its start of the working copy at its branch
	// ran stands at d's generation (Delivery.StartAt, the daemon's issues.branch_started_generation),
	// and MarkBranchStarted raises that mark to d's generation, answering nil only once the mark is
	// durable. Every phase worker's task of a next change written before the mark stands names the
	// branch, so more than one task of a generation can carry a start, and every role of the issue
	// works the one working copy: the send that runs the generation's start moves it, and the turn
	// of that send's worker then works in it.
	//
	// So a send that still owes its start reads the mark before the start, and starts nothing
	// where the mark stands at its task's generation: another task of the generation started the
	// working copy, and a worker may have worked in it since, which a second start would move. A
	// send whose task's start ran, at this send or an earlier one, writes the mark after the start
	// and before the adoption and the prompt, so the mark stands before any worker of the
	// generation begins the turn of its task
	// (dispatch://INFRA-5580/comment/44680798-8ac2-48b6-bef3-bc1da6807a5d). Each such send writes
	// it, so the write only raises the mark: one made again of a mark that stands changes nothing.
	// A read or a write that fails is the send's failure (runtime.ErrBranchStartMarkUnavailable):
	// no prompt goes, a start the send ran is kept all the same (keepStarted), and the task's next
	// send reads or writes again before its prompt. Both run on the send's own goroutine, each under
	// the claim-write bound (Machine.bounded), and write no claim row. Nil reads no mark and writes
	// none: every start a task owes is made, as before the mark.
	BranchStarted     func(ctx context.Context, c Claim, d Delivery) (bool, error)
	MarkBranchStarted func(ctx context.Context, c Claim, d Delivery) error
	// SessionLost is told of each claim whose recorded session the launch forgot, once, by the
	// launch's next claim write, whatever the fresh agent's spawn answered (startFresh,
	// afterRecord.lost), so a spawn that fails leaves the issue and its architect told all the
	// same: each has to know that a worker is continuing work it cannot read, and nothing else
	// would say so. A write the store refused tells nothing: the claim is built again over a row
	// that still records the session. c is the claim at the forget's launch, whose generation names
	// it. cause is why the session was forgotten, and detail is why in words the cause chooses: the
	// runtime's own account of the resume for a session no store holds, and none of it for the
	// other two. Nil tells no one.
	SessionLost func(c Claim, cause SessionLoss, detail string)
	// SessionStoreFault is told when a start cannot reach the session store at all, at the first
	// such start and hourly while it lasts (startWaitsForStore): the claim is not failing and
	// nothing of it is lost, but no worker of it runs until a person fixes the store. Nil tells no
	// one. Both are called inside the machine's decision, as TaskConfirmed is, so both return at
	// once.
	SessionStoreFault func(c Claim, detail string)
	// SessionGone is told the Envoy session a claim recorded once no process stands behind it,
	// once per process end (sessionGone says where and when, and why then). It is the daemon's
	// clean stop of that session's registration, which makes the listener read it `gone` at once
	// rather than at the end of its live window (dispatch://INFRA-392), so a message to a role
	// released or suspended raises its wake rather than being stored for a session nothing reads.
	// The claim's own session id is what it carries, read before any path that clears it
	// (forgetStored). Nil tells no one — a daemon with no Envoy listener — and a claim that
	// recorded no session tells nothing. It is called inside the machine's decision, so it returns
	// at once and does the call elsewhere.
	SessionGone func(session string)
	// RoleHolder reads the session the Envoy listener names as role's holder, with that holder's
	// state (`live`, `unresponsive`, `gone`, or `lapsed` from an older listener), or no holder for
	// a role no claim names (notify.HTTPPublisher.RoleHolder). A forget of a session this claim
	// records but does not hold asks it once and refuses while the listener names that session as
	// the claim's role holder, in any state (mayForget): the claim's role topic opens once it
	// records no session, and the role's messages would then reach the other claim's process under
	// that session. An error is an answer the daemon does not have, and the forget refuses on it.
	// Nil is a daemon with no Envoy listener, where no role carries anything, and asks nothing. It
	// is called inside the machine's decision, bounded by Timeouts.RPC.
	RoleHolder func(ctx context.Context, role string) (holder, state string, err error)
	// StallBackstopped is told of each turn the daemon's stall backstop did something to
	// (backstopStalledTurn), with the record it acted on and the end it made: the owner's notice
	// says what happened to that worker, and only the machine knows it. The sweep that posted the
	// request cannot: its claims were read before the decision, the machine's own fence can leave
	// the turn alone, a suspension held for that turn ends the process rather than replacing it,
	// the wake pacing can park the relaunch the take-back has already begun, and a replacement
	// the store or the runtime refused on the way still ended the turn (ProcessEnd). Every end
	// but the one that changed nothing is told here, once per decision (ProcessEnd.TellsOwner), and
	// none of a decision whose claim write the store refused, which ends with the claim built again
	// over its row and leaves the stalled turn to the backstop's next pass. Nil
	// tells no one — a daemon with no workflow has no owner to tell. It is called inside the
	// machine's decision, so it returns at once and writes its row elsewhere.
	StallBackstopped func(c Claim, stop StallBackstopStop)
	// ProviderErrorRunReached is told of a claim whose turns have ended in a provider error
	// providerErrorRunTold times in a row, once per run, with the reason whoever it tells is
	// given: the model, and the HTTP status the provider answered where it answered one, in
	// words built from structured fields alone. The claim carries the issue and the role. nil
	// tells nobody, as it does for TaskConfirmed above. It is called inside the machine's
	// decision, once the claim write that records the run's count has landed or failed owed, and
	// never for a write the store refused (tellOfProviderErrors), so it returns at once.
	ProviderErrorRunReached func(c Claim, reason string)
	// ClaimWriteRefused is told of each claim write the rule refuses (SortClaimWriteFailure,
	// refusedWrite), once for each refusal, with the claim as memory held it and the fields of
	// RefusedWriteLine: the store, the server or the driver judged the row memory holds, which is
	// a defect of the daemon or of its schema that a person has to read. Nil tells no one. It is
	// called inside the machine's decision, so it returns at once and does its work elsewhere.
	ClaimWriteRefused func(WriteRefusal)
	// Paused is the daemon's project pause flag (decision 18 of dispatch://INFRA-3759's plan):
	// the id of the open pause and true while the project is paused, 0 and false while it runs.
	// The daemon hands the pause service's method value (internal/pause's Service.Paused), which
	// is one atomic load: it is read inside decisions, under the machine's lock, so it answers at
	// once and never waits on anything. Every machine of the project reads it for four things:
	// the gate that holds every launch of a claim that is not the controller's while the project
	// is paused (reserveWake, wakeNow, pauseGate), the send that hands such a claim no task then
	// (sendPending), a start that keeps the hold of the open pause (StartedBy), and a pause's
	// hold that is dropped at the start of a decision once its pause is no longer the open one
	// (dropEndedPauseHold). The controller's claim (claim.IsController) is never held by it. nil
	// is a project never paused, which is today's behaviour: nothing is gated, and a hold that
	// names a pause is one whose pause has ended.
	Paused func() (int64, bool)
	// PauseStopped is the stop transaction (decision 6): the claim write a suspension a project
	// pause asked for (RequestSuspend.Pause) ends in, in place of the plain write, together with
	// the pause's records, in one store transaction under the claim-write deadline
	// (Timeouts.ClaimWrite, defaultClaimWrite), which the machine applies to the context it hands.
	//
	// c is the claim as the plain write would write it, normalized (NormalizeClaim). Where
	// c.Pending is nil the plain write is the claim alone (Store.PutClaim); where it is not, the
	// plain write is the claim with that pending delivery in the same transaction
	// (Store.PutClaimAndDelivery(ctx, StoredClaim(c), *c.Pending)), and the implementation
	// writes both. stop names the pause (store.Pause.ID) and whether the role is owed a launch at
	// the resume (PauseStop.LaunchOwed, which the machine decides).
	//
	// internal/daemon's projectPause.stopped is the implementation, and it owns what the
	// transaction writes beside the claim and in what order.
	//
	// Its error is read by the rule a plain write's is (SortClaimWriteFailure), and the store's
	// own refusals of the stop's records carry the refusal type it reads (RowRefusedError,
	// RulePauseStop). A failure the rule owes leaves the stop owed on the machine
	// (owedClaimWrite.stops), and every later claim write comes back here with that same stop
	// until one lands: the repair at the head of each decision, and every write that settles an
	// owed write when it lands (putClaim, putClaimAndPending, the stop-first write of
	// retirePending, StartedBy's persist). So c can be a claim that is no longer suspended by
	// then — a later write of a claim whose stop is owed — and the transaction records the stop
	// all the same. It must therefore be safe to run again for one pause and claim: a commit whose
	// answer the deadline cut off is owed and made again, and must not open a second stop row, a
	// second held wake or a second pod hold. nil writes the claim through the plain write and
	// records nothing of a pause.
	PauseStopped func(ctx context.Context, c Claim, stop PauseStop) error
	// WakeLetOut is told the moment a launch of the claim token (of issue's role) stops waiting
	// for the wake pacing (decision 14). That is its let-out, told at the let-out and never at the
	// join: the pacer's let-out of the launch's place at its turn (wakeNow), a place the pacer
	// lets out at once at the wake gate (reserveWake) or at the let-out of a launch the pause's
	// gate held once its pause has ended (letOutHeldLaunch), and an operator's request that runs a
	// waiting launch now, whose let-out is the request's now (runParkedLaunchNow,
	// runDroppedLaunchForRetry). It is also the end of a wait the daemon was told of (WakeQueued)
	// that no let-out ended, told at that decision's now (tellWakeQueue). at is never after the
	// decision's now. The daemon sets the stuck clock of the role's open resume to it and starts
	// that clock (store.Store.SetResumeClock on pod_resumes.clock_at, which never moves a clock
	// back), so a launch that waits its turn in a long queue is not warned stuck for the wait. It
	// is called inside the machine's decision, so it returns at once and does its write on a
	// goroutine of its own, as the durable-state report's podResume does in internal/daemon. nil
	// stamps nothing.
	WakeLetOut func(token claim.Token, issue string, role claim.Role, at time.Time)
	// WakeQueued is told when a paced launch of the claim token (of issue's role) begins to wait in
	// the pacing's queue, at the end of the decision that left it waiting there (tellWakeQueue). It
	// is the hook the resume's stuck clock reads the wait by: that clock does not run while the
	// launch's place waits, and starts when the wait ends (WakeLetOut), which every wait told here
	// is followed by. It is called inside the machine's decision, so it returns at once. nil is
	// told nothing.
	WakeQueued func(token claim.Token, issue string, role claim.Role)
	// Worker is the context a goroutine the machine starts applies its decision on: a timer that
	// fires (arm) and a prompt's send (startSend) each call Handle from a goroutine of their own,
	// beside whatever goroutine feeds the machine its events, and the decision writes the claim
	// through the store. The daemon gives each such goroutine a hold mark of its own for its
	// connection pool (store.ForConcurrentWorker, which this package cannot import: the store
	// imports it). nil applies the decision on the machine's context unchanged.
	Worker func(context.Context) context.Context
	// BoundWrite is ctx for one claim or delivery write, or claim read, of a decision (bounded):
	// the wait for a connection of the store ends acquire after it begins, and the call itself
	// ends write after it holds one, so a write queued behind the pool's other callers is not cut
	// by a bound that is about the write (Timeouts.ClaimWrite). The daemon sets its store's
	// (store.BoundAfterAcquire). nil, for a store whose writes queue for no connection, bounds the
	// whole call by write alone.
	BoundWrite func(ctx context.Context, acquire, write time.Duration) (context.Context, context.CancelFunc)
}

func (d Deps) check() error {
	for _, bound := range []struct {
		name  string
		value int
	}{
		{"Limits.LaunchFailures", d.Limits.LaunchFailures},
		{"Limits.PromptFailures", d.Limits.PromptFailures},
		{"Limits.PromptRetires", d.Limits.PromptRetires},
		{"Timeouts.RegistrationIntervals", d.Timeouts.RegistrationIntervals},
		{"PluginContract", d.PluginContract},
	} {
		if bound.value < 1 {
			return fmt.Errorf("supervise: %s must be at least 1, got %d", bound.name, bound.value)
		}
	}
	for _, wait := range []struct {
		name  string
		value time.Duration
	}{
		{"Timeouts.Boot", d.Timeouts.Boot},
		{"Timeouts.RPC", d.Timeouts.RPC},
		{"Timeouts.Probe", d.Timeouts.Probe},
		{"Timeouts.Stop", d.Timeouts.Stop},
		{"Timeouts.LaunchBackoff", d.Timeouts.LaunchBackoff},
	} {
		if wait.value <= 0 {
			return fmt.Errorf("supervise: %s must be positive, got %s", wait.name, wait.value)
		}
	}
	return nil
}

// defaultClaimWrite is the claim-write bound a Deps that names none takes, which in production is
// every one of them. Five seconds is chosen for what such a write is: one claim row, and at most
// one delivery row beside it, written to a Postgres on this cluster, which a healthy database
// answers in single-digit milliseconds. Five seconds is therefore hundreds of times a healthy
// write — so no write that was going to land is ever cut short by it — and still a small fraction
// of any outage worth the name. A database that stops answering holds the machine's lock for up to
// about twice this per bounded call that holds a connection, and for at most defaultClaimAcquire,
// this and the commit's settle together (37 s) for one that queues first, the bounds
// store.BoundAfterAcquire states. A call this bound cuts after the database was handed it (its
// BEGIN answered) is made once more at once (write, claimWriteTries, cutByBound), and the second
// try may first wait in the pool's queue: pgxpool frees the slot of the first try's connection
// only once its destructor has closed it, which it gives up to 15 s on a server that answers
// nothing (pgxpool/pool.go:328-337 at v5.13.0; puddle/v2 pool.go:695-700). So such a write holds
// the lock for two tries' bounds before it is owed: about 10 s when the second try is handed a
// connection at once, 25.0 s measured on a pool of one connection whose server went silent after
// the BEGIN (5.0 s before this retry), and at most two tries of 37 s. A dial, a queue wait or a
// BEGIN the bound cut is owed at once.
// The write a second cut leaves is not lost: a bare context deadline is a write the server never
// answered, which the rule owes (SortClaimWriteFailure), so the claim write is marked and made
// again at the claim's next decision (claimWriteFailed, repair).
//
// It counts the write and not the wait in the pool's queue (Deps.BoundWrite). Counted from before
// that wait, it was the queue's bound too: a boot relaunches every unfinished claim at once, each
// on a goroutine of its own, through a pool of max(4, CPUs) connections, so the last of forty
// writes waited out thirty-odd writes before its own, and on a loaded node four of forty such
// writes passed five seconds with almost all of their time in that wait (internal/daemon's
// TestWithNoPacingTheBootWaveGoesOutInOneTick, and a measurement of its writes: acquire about 90%
// of each write's time). Each such launch was cut, owed, and tried again only at the next probe.
const defaultClaimWrite = 5 * time.Second

// defaultClaimAcquire bounds a bounded write's wait in the store's pool queue (Deps.BoundWrite),
// before defaultClaimWrite's count begins. It covers the queue alone: every connection the pool has
// handed out comes back within its holder's own bound, so the queue drains while the database
// answers nothing, and thirty seconds is a queue six writes deep per connection, against healthy
// writes of milliseconds, so no write that would land waits it out. It ends a wait for a pool
// whose every connection is held by work that has no such bound. A write it cuts is owed like any
// other and made again at the claim's next decision. It is no setting and no field: nothing needs
// another value of it.
const defaultClaimAcquire = 30 * time.Second

// claimWrite is Deps.Timeouts.ClaimWrite, or defaultClaimWrite when it names none. It is a
// fallback rather than a check, so a Deps built without it still writes under the deadline.
func (d Deps) claimWrite() time.Duration {
	if d.Timeouts.ClaimWrite <= 0 {
		return defaultClaimWrite
	}
	return d.Timeouts.ClaimWrite
}

// RefusedError is a request the claim does not allow — the answer an API route gives its caller
// instead of pretending the request happened. A refusal the transition table makes is the claim's
// state refusing the request, and says which state and why (Reason). One an action makes is about
// something else — a delivery already pending, the claim being its tree's root — and carries the
// sentinel a caller can act on (Err: ErrDeliveryPending, ErrRootStop), which is what it says.
type RefusedError struct {
	State   ClaimState
	Request string
	Reason  string
	Err     error
}

func (e *RefusedError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s refused: %v", e.Request, e.Err)
	}
	return fmt.Sprintf("%s refused: the claim is %s (%s)", e.Request, e.State, e.Reason)
}

func (e *RefusedError) Unwrap() error { return e.Err }

// ErrDeliveryPending is a delivery refused because the claim already holds one: a wait, not a
// fault — the claim takes the next task once its pending delivery's turn is over, so the caller
// asks again later.
var ErrDeliveryPending = wait.New("a delivery is already pending")

// ErrRootStop is a stop of the tree's root claim that is not its tree's close, refused in every
// state: the root ends only with its tree. The refusal adds what stops the root's process instead,
// where one runs.
var ErrRootStop = errors.New("the tree's root claim ends only when its tree closes")

// ErrForeignUpdateRound is a ready_for_update that names a round the claim is not in: the round
// it answers for was replaced while its worker worked, or the claim is in no round at all. The
// answer counts for the round whose task the worker read and for no other, so it is refused
// rather than recorded against a round nobody asked this worker about (podUpdateSignalled). The
// refusal adds both rounds and what the worker does next.
var ErrForeignUpdateRound = errors.New("the answer names an update round this claim is not in")

// ErrLeftPodRound is a ready_for_update from a claim the daemon started again in another pod
// than the one its round was opened over (Claim.LeftPodRound). The answer says the round's work
// is pushed, and the process that gives it never held that work: it came up in a pod the round
// asks nothing of. It is refused rather than counted for a pod nobody pushed for. The refusal
// adds the round the claim left and what the worker does next.
var ErrLeftPodRound = errors.New("the answer comes from a process in another pod than the update round's own")

// ErrRetryNotTheController is the operator's retry of the daemon's own controller, which the
// controller keeper retries instead (askedRetry). The refusal adds who retries that agent.
var ErrRetryNotTheController = errors.New("the operator's retry does not relaunch the daemon's controller")

// ErrHeldByOperator is the daemon's start or task meeting an operator's suspension, which no rule
// overrides (Claim.RuleHolds): a wait, ended only by the operator's resume. RuleHoldError wraps it
// for the outbox log.
var ErrHeldByOperator = wait.New("the suspension holds until the operator resumes the agent")

// ErrHeldByController is ErrHeldByOperator for the project's controller's suspension, which holds
// as the operator's does (SuspendSource.Holds): a wait, ended by the controller's resume or the
// operator's. RuleHoldError wraps it for the outbox log.
var ErrHeldByController = wait.New("the suspension holds until the controller or the operator resumes the agent")

// ErrOperatorHolds is a request of the project's controller's refused because the operator's own
// suspension is over the agent (Claim.HeldAgainst): the resume would lift it, the suspension would
// take it over, and the stop would end the agent under it, which a retry then relaunches. Each
// overrides a decision the operator made and only the operator undoes, so each is refused, and
// nothing of the claim changes. The refusal is no wait: nothing the daemon does ends it, and the
// controller asks the operator instead.
var ErrOperatorHolds = errors.New("the operator's suspension holds the agent, and only the operator's resume lifts it")

// ErrNoSuchDelivery is the store's refusal of a write fenced on a delivery's id — a retirement
// (Store.RetireDelivery) or the mark of a prompt's clean result (Store.MarkDeliveryRan) — where
// the claim's row holds no delivery at all. It is named here, rather than matched as a string
// where the refusal is read, because internal/store imports this package and so cannot be
// imported back: the store's refusals can only carry an identity this package owns. It is a
// sentinel so that a caller can tell a retirement the store has already made — a commit whose
// answer a broken connection lost, made again and finding nothing left to delete — apart from any
// other failure of that write, which is the difference between a claim that is settled and one
// whose write is still owed. The mark meets it where the store retired the delivery before the
// result came, and writes nothing then: the retirement that follows reads the refusal
// (markDeliveryRan, retirePending).
var ErrNoSuchDelivery = errors.New("the claim holds no such delivery")

// ErrOtherDelivery is the store's refusal of a write fenced on a delivery's id — a retirement, or
// the mark of a prompt's clean result (Store.MarkDeliveryRan) — whose claim row holds a delivery
// under another id than the one the write names. Because pending_task_deliveries is keyed on the
// claim, a delete that removes no row says one of two things, and they call for opposite answers:
// the row holds nothing, which is the retirement this daemon already made (ErrNoSuchDelivery), or
// it holds another delivery, which is a write that rotated the id — an interruption, a take-back —
// whose answer the claim-write bound cut off and which committed all the same, so the store
// holds B where memory holds A. The mark meets it in the same case, and writes nothing over B:
// the retirement of A that follows is what reads the refusal (markDeliveryRan, retirePending).
//
// The two are told apart because reading the second as a retirement already made would drop A
// from memory and leave B stored: a delivery no machine holds, unconfirmed and never retired,
// whose kept decisions nothing releases. So it is a failure of the write like any other, and it
// is a sentinel of its own that does not wrap ErrNoSuchDelivery, so that a caller asking
// errors.Is for the retirement already made never catches this instead. It is named in this
// package for the reason ErrNoSuchDelivery is: internal/store imports this package and so
// cannot be imported back.
var ErrOtherDelivery = errors.New("the claim's row holds another delivery")

// Machine is one claim's decision owner.
type Machine struct {
	mu             sync.Mutex
	ctx            context.Context
	deps           Deps
	log            *slog.Logger
	claim          Claim
	onDurableState func(Claim, ClaimState)

	timers map[TimerKind]armed
	seq    uint64
	// send is the prompt in flight, from the moment its goroutine starts to the moment its
	// outcome is handled; helloDuringSend is a shim hello that arrived meanwhile — the trigger for
	// a re-send, should that send fail.
	send            *sending
	helloDuringSend bool
	// heldSend is the delivery id of the send that was in flight when a compaction took the claim
	// (compactStart): the pinned Oh My Pi parks a prompt that reaches it while a handoff runs, and
	// admits and acknowledges it only once the handoff ends, so that send's wait can run out with
	// the prompt still on its way to its turn. Its outcome reads the mark (refused) and clears it,
	// and so do a new send and a let-go (startSend, forgetSend). It is memory only.
	heldSend string
	// unsaved is a pending delivery the store's row does not hold as memory holds it — a write of
	// it the store did not take (saved), a row a rotation the daemon never heard of left under
	// another id (retirePending), or the copy of an unconfirmed task's news that letGo dropped in
	// memory alone (letGo): settle writes it, with the claim, before the next decision.
	unsaved bool
	// owedWrite is the claim write a decision made and the store did not take, nil for none: the
	// mark that the stored row is behind what memory holds, and that the write is to be made
	// again at the head of the claim's next decision (claimWriteFailed, repair). It is a mark of
	// its own rather than unsaved, which says the same of the pending delivery, because unsaved is
	// cleared by writes that say nothing about the claim write owed: queue and retirePending both
	// set it false when their own write lands, so a claim write marked with it would be dropped
	// without a word. It is memory only, as unsaved is: a daemon that stops with a write owed
	// loses the mark, and the next boot builds the machine from the stored row — the row the
	// failed write left unchanged — which is the same claim a crash between a decision and its
	// write has always left behind.
	owedWrite *owedClaimWrite
	// rowState is the state the claim's row holds as far as this machine knows: the state of the
	// claim it was built from (NewMachine), and then of each claim write that landed — a write of
	// the claim's row, alone or with a delivery, a retirement, an admission, a release of names and
	// a pause's stop; a write of the delivery alone leaves it. It is what RefusedWriteLine and
	// the refusal hook name as the stored state beside memory's, since a refused write leaves the
	// row where the last landed one put it.
	rowState ClaimState
	// refusal is the claim write the rule refused in the decision now running, nil for none
	// (refusedWrite). While it stands, no other claim write of that decision reaches the store:
	// each answers this refusal (Machine.write, revive's admission, ReleaseNames' release), which
	// the rule neither logs nor tells again. The decision ends by reading the claim's row and
	// building the machine again over it (settleRefusal), which clears it.
	refusal *claimRefusal
	// rereadOwed is the store call of a refused claim write whose read of the claim's row then
	// failed or found no row (settleRefusal), "" for none and once a read lands: the line of each
	// read tried again names that call, as the first one's does. While it stands the machine
	// decides nothing: memory is what the refused decision left, given back of what it held
	// (giveBackHeld), and no reader reads it — Claim answers the view published before that
	// decision, and unlock publishes nothing. Its one timer (TimerReread) tries the read at each
	// probe interval; a request, and every other locked section, answers a wait until that try
	// (rereadWait), and every other event is dropped (awaitRead).
	rereadOwed string
	// rereadDropped is how many events of each kind a read owed dropped (awaitRead), named in the
	// line of the read that lands (RereadLine) and cleared with it; nil for none.
	rereadDropped map[eventKind]int
	// writesWaitUntil is the end of the window after a read that landed, the zero time for none:
	// until then no claim write reaches the store, and each answers errWritesWait, which the rule
	// owes (withheld). So a claim whose every write is refused tries one write in each probe
	// interval, the first decision after the window, which is the repair of what the window left
	// owed. Where a decision in the window left a write owed, the window's end is that decision
	// (TimerWindowEnd, armWindowEnd).
	writesWaitUntil time.Time
	// askDelivered is the update round whose ask a publish delivered and whose mark the store
	// refused (PublishUpdateAsk), "" for none: the row read again holds no mark, and the sweep asks
	// every claim of a round whose stored mark is unset, so the rebuild keeps it, and a later ask
	// of that round publishes nothing. It is memory only: a restart loses it, and the round is
	// asked once more.
	askDelivered string
	// awaitingRecord is what the decisions of this machine do outside it once the claim's next
	// record is written (afterRecord): the acts letGo leaves to the record, the stop of a process a
	// decision ended, the revocation of an enrollment stored detached, and the report of a forget a
	// launch made (startFresh). The next claim write that writes the claim as memory holds it acts
	// on them once it has landed or failed owed, holds them on the owed mark while the window after
	// a refusal holds that write back, and drops them where the store refuses it (recorded). It is
	// memory only, and a rebuild drops it.
	awaitingRecord afterRecord
	// sentThrough is the registration sequence of the newest connection a prompt was sent through
	// (takesBackConfirmed). A send always goes through the connection registered last, so it only
	// rises, and a relaunch leaves it: the new process's connections are registered later still.
	sentThrough uint64
	// openCalls is every tool call of this claim whose start was read and whose end was not,
	// keyed by the call id the two frames pair by (openCall, holdOpenCall). It is what an end
	// frame is written with, since the end repeats neither the arguments nor the intent. It is
	// memory only: a call open across a restart is recorded by its end alone, with no arguments
	// measured, which is what the daemon then knows of it.
	openCalls map[string]openCall
	// steppedAt is the last step this machine itself read of its claim — a tool frame that moved
	// the record's time, or a turn's own start — which the claim it holds does not carry: the
	// record is written through the store's narrow call and never read back into a machine's
	// claim (putStep). The stall backstop reads it beside the claim's own record, which is the
	// record as the store held it when this machine was built, and acts on the later of the two
	// (backstopStalledTurn). It is memory only, and it is what makes the fence exact: a frame
	// that arrived after the sweep read the claims is already in this machine's inbox, ahead of
	// the backstop's own event, so a turn whose agent moved in that window is left alone.
	steppedAt time.Time
	// answer is the model that answered last and the session it answered in (answered,
	// LastAnswer), nil before any. It is apart from mu, so a read never waits on a decision, and it
	// is memory only, as steppedAt is.
	answer atomic.Pointer[sessionAnswer]
	// sessionFrom is the first launch of the claim's current session: the launch that spawned it
	// (spawn), which every later resume continues. The fence takes an answer of any launch from it
	// to the claim's generation as the session's own and drops an answer of an earlier launch, which
	// answered a session the claim has left. A machine read back at boot starts it at the claim's
	// generation: no answer of an earlier launch is in this daemon's stream. It is memory only, as
	// answer is.
	sessionFrom uint64
	// lostCause is the cause of the forget the launch made last (startFresh), and "" where none is
	// kept; the rule of how long it is kept is written here alone. It is kept from that forget
	// until the claim's first ready after it (ready), until a later forget that drops a session
	// (forgetMemory): an operator's forget-session, or a retry in a new session, of the fresh
	// agent's own session, or until a start for another agent than the one whose session was
	// forgotten brings the claim back (revive): the agent that start spawns never had that
	// session. Any other forget that drops nothing keeps it. Every launch until then is built
	// with it (spawnSpec reads it into Claim.SessionLost): the retry of a fresh spawn that failed,
	// a relaunch of the fresh agent before its ready, such as the stale-plugin relaunch that
	// resumes its new file, and the spawn after a retry in a new session that dropped nothing, so
	// the agent that comes up is told in its own prompt that it does not continue the session the
	// claim forgot. The session is not forgotten again: the claim records none by then, or the
	// fresh agent's own. A forget drops nothing where the fresh spawn failed until the launch
	// budget ran out, or the fresh agent never registered: the claim records no session, and a
	// retry in a new session then (the controller's fresh_session, `legion claims retry
	// --fresh-session`) leaves the session the cause is about as the one the claim abandoned
	// (Claim.Abandoned), which the agent it starts still replaces. A forget that drops the fresh
	// agent's own session is followed by a launch that replaces that session, not the one the cause
	// is about, and the cause kept past it would tell the agent that comes up something false about
	// the session it replaces. It is memory only: a restart loses it and the prompt's sentence with
	// it, and the reason the claim stores with the abandoned session (Claim.Abandoned) still tells
	// the fresh agent at its first task.
	lostCause SessionLoss
	// reviewRaising is whether a relaunch this machine raised for a reviewer's head
	// (raiseReviewRelaunch, ReviewHeadMoved) is still to be decided, so a send that finds the
	// heads apart again meanwhile raises none of its own; the decision of the relaunch's event
	// clears it as it returns, whichever step it returns from (handle). reviewRaisedFor is
	// the record's head the last relaunch was raised for, at the generation it was raised over,
	// so a launch since that still gave another head raises none again (reviewHeadHolds), and
	// reviewRefused the head that refusal was last logged for. All three are memory only: a
	// machine a restart rebuilt raises again at most once. Where the reviewer's clone stands is
	// the claim's own record (Claim.ReviewLaunchHead), which a restart reads back.
	reviewRaising   bool
	reviewRaisedFor reviewAt
	reviewRefused   string
	// refusedEarlierRelease is the generation at which the fence refused the registration of a
	// process an earlier release started, for a claim that records a session and no file
	// (markRollEdge), and 0 where no such refusal is outstanding. Such a process is a fresh agent
	// that release spawned for the claim, registering as a session of its own on that release's
	// older plugin contract: this release starts no fresh agent for a claim that still records its
	// session, so the refusal stands, and the end of that process — its death, or its registration
	// deadline — names runtime.OutcomeEarlierReleaseProcessEnded (endOutcome), which the policy
	// charges nothing, so the launch failures the earlier release's loop charged do not fail the
	// claim at the deploy, and its next launch resumes the session by its id or forgets it once.
	// The next launch clears it (launchNow). It is memory only: it must hold across the one
	// refusal and the end after it, in one daemon run, and a restart in that window costs the
	// claim the one launch failure that end is then charged.
	refusedEarlierRelease uint64
	// outstanding is every prompt of the pending task whose result Oh My Pi has not yet reported
	// (shimwire.PromptResult), by delivery id: one it acknowledged, or one held, whose frame the
	// daemon wrote and whose reply did not come, which proves the frame was written and not that Oh
	// My Pi received it (awaitedPrompt). The pinned Oh My Pi answers each prompt with exactly one
	// prompt_result, owned by the first run after the prompt's admission (rpc-prompt-results.ts),
	// and refuses a prompt that arrives while another is admitted, with the busy answer whose code
	// the stream mints OutcomeAgentBusy for, rather than queue it; the Claude Code bridge takes one
	// prompt at a time too (internal/claudebridge's busyWords and promptRun). So the session's next
	// turn after an acknowledgement is that prompt's, however long its pre-turn work runs past the
	// wait for it (noTurn): a turn that starts while an id is recorded here is taken for the task's
	// (turnStarted), tentatively where only held entries are recorded (awaitedPrompt), and a
	// result naming one is the task's whichever id the task has moved on to since (fence,
	// promptResulted). While one is recorded, a turn that ends is not known to be the task's — with
	// background work on, a role's own background result wakes it and starts turns the daemon
	// never prompted — so the delivery's life ends at its result rather than at any agent_end
	// (turnEnded, resultPending).
	//
	// Each entry is in one of two states, and the two prove different things (awaitedPrompt):
	// acknowledged, which acked and ackedInTurn add (takeAck), and held, which keepHeldPrompt adds
	// for a send the compaction held whose prompt frame was written and whose answer did not come
	// (runtime.ErrPromptUnanswered). An entry is added with the news of the approved design its
	// prompt carried, which a confirmation of that prompt's turn credits (turnAnswers, turnNews). A
	// result or a refusal naming one removes it, and the result of a prompt that ran a turn ends the
	// wait for them all (promptResulted). noTurn decides which prompts stay after a timeout.
	// askTurnOver clears the entries when the agent is not in a prompt. Compaction does not
	// clear them, since Oh My Pi's handoff aborts no turn (compactStart). letGo, retirePending
	// — and with it queue, when a newer task takes the
	// pending one's place — and interrupted empty it too, since what it waits on goes with the
	// process or the task. Each of those empties it through forgetOutstanding.
	//
	// It is memory only: a daemon restarted inside a late turn's wait restores the claim with no
	// prompt outstanding and asks the agent where it is instead (askFirst), so that window keeps
	// the behaviour it had before the set: a turn that starts is taken for the task by askFirst,
	// and credits the delivery's own copy (Delivery.Carried). What a restart, or the read after a
	// refused claim write, reads instead of an entry here is the stored row: a confirmation it holds
	// with no result recorded (Delivery.Ran), and one that question makes on the agent's word,
	// waits for the task's own result with no entry here (Machine.restoredDoubt), and a turn's end
	// retires neither before that result or the bound.
	outstanding awaitedPrompts
	// answeredBusy is the id of the pending delivery whose acknowledged prompt the agent said,
	// while the wait for its turn was armed, it could not take because it is in a turn of its
	// own: a refusal the one rule of the refusal paths read as OutcomeAgentBusy
	// (agentRefusalOutcome), which left the wait running (refusedElsewhere — the shim's replay of
	// what Oh My Pi answered an earlier send of this same task). The wait's running out reads it
	// (noTurn): the agent said it was in a turn, so the wait ended on that turn rather than on an
	// agent that took the prompt and never turned. A delivery taken back clears it
	// (takeBackPending), and so does the wait's end that sends a held prompt again under its id
	// (noTurn), so it names no task after its wait. It is memory only, as the wait is.
	answeredBusy string
	// resulted is the delivery id of the last prompt whose result promptResulted took, a turn
	// that ran or one that ended in a provider error. A result of a prompt whose task still holds
	// that id prevents sendPending from sending it again under the same id after the take-back's
	// write failed: the shim would answer from its old record, without a second turn. The result
	// also marks that prompt's sending record answered, so fenceOutcome drops a later
	// acknowledgement before acked and takeAck see it. It is memory only.
	resulted string
	// ranTask is the pending delivery's id when promptResulted last took a result as a turn that
	// ran with no provider error — the task that result completed, under whichever id the task held
	// then. resulted names the prompt, which can be an earlier prompt of the task whose wait for its
	// turn moved the task to a new id while it stayed outstanding (takeBackPending); ranTask names
	// the task. It ends confirmationInDoubt where that task's successful result leaves a different
	// send unanswered, so the result did not already make sendUnanswered false, and where the doubt
	// is one no send or prompt of this machine's own can settle (restoredDoubtStands). It is memory
	// only: the stored row records the result too (Delivery.Ran), and a build from the store reads
	// that alone.
	ranTask string
	// restoredDoubt is the pending delivery whose confirmation is in doubt where this machine holds
	// no send or prompt of its own whose answer could settle it, and the event that left it so. Two
	// things leave such a confirmation. One is a build from the store over a row whose delivery is
	// confirmed with no successful result recorded (Delivery.Ran): a daemon start's (NewMachine,
	// event "daemon restart") and the read after a refused claim write's (reread, event "refused
	// claim write"), since the send, the prompts outstanding and ranTask, which said whether a
	// result came, were memory and are gone (build). The other is the question a restart leaves
	// (askFirst), which confirms on the agent's word alone (confirmByQuestion; event "restart
	// question"). Such a confirmation waits for the task's own result (confirmationInDoubt,
	// resultPending), and the task goes out again when none comes within the bound
	// (TimerRestoredResult, whose due it keeps once armed). Each reader also compares its delivery
	// with the pending id and reads ranTask, which ends it at the task's successful result
	// (restoredDoubtStands). Every change of the confirmation this machine makes clears it
	// (clearRestoredDoubt); a take-back that keeps the confirmation for a prompt still outstanding
	// moves it to the new id with the confirmation (takeBackPending). It is memory only, and each
	// build from the store reads it again off the row.
	restoredDoubt restoredDoubt
	// carryPending is whether the next claim write must carry the pending delivery in the same
	// transaction (carriesPending): set by carryTakeBack and cleared once a write of both lands
	// (wroteCarried).
	// It is memory only.
	carryPending bool
	// turnOutcomeFailed is whether the turn-outcome report this decision handles failed the
	// claim: turnOutcome clears it, unpromptedTurnEnded sets it when it fails the claim, and
	// HandleTurnOutcome reads it and clears it before the decision's lock is let go, so a report
	// the table ignores, which runs neither, answers that it failed nothing. It is memory only and
	// means nothing outside that one decision.
	turnOutcomeFailed bool
	// turnOutcomeDecided, when it is set, runs once HandleTurnOutcome's decision has let its lock
	// go and before it returns: the moment another event's decision can run between a report's
	// decision and a read of the claim made after it. Only a test sets it, to run such a decision
	// there (TestTheTurnOutcomeAnswerSaysWhetherThisReportFailedTheClaim); it is nil otherwise.
	turnOutcomeDecided func()
	// askFirst is a restored claim whose agent an earlier daemon was talking to: a pending
	// delivery it may already have sent, or a turn it saw start and may not have seen end. The
	// machine asks the agent (get_state) before it acts on either. On a working claim it is one of
	// the two marks that arm the sweep's question whether the turn is over (askTurnOver), busyTurn
	// being the other, and the one an answer of "streaming" disarms for good.
	askFirst bool
	// unansweredAsks counts the asks in a row the agent left unanswered while askFirst or busyTurn
	// stayed armed on a working claim (askTurnOver); from unansweredAsksWarn on, each one is
	// logged at Warn.
	unansweredAsks int
	// held is the suspension held for the agent's turn (holdSuspension), or for a launch's ready
	// (holdSuspendUntilReady), nil for none.
	held *RequestSuspend
	// heldLaunch is whether the held suspension waits over a launch — one holdSuspendUntilReady
	// keeps until the agent says ready — and false whenever held is nil: it is set with held and
	// cleared with it (dropHeld, letGo). A project pause's stop owes the role that launch at the
	// resume once the hold runs (PauseStop.LaunchOwed, suspendHeld, endHeld), and nothing else
	// says it by then: the claim reads ready, or its process is gone. It is a mark of its own
	// rather than a field of the request, because the request is the event the daemon posts and
	// carries nothing a caller may not set.
	heldLaunch bool
	// staleRelaunch is the stale-plugin relaunch held for the agent's turn to end, naming the pass
	// that found the claim ("boot", "sweep"); nil for none. Relaunching a stale claim where it
	// stands would end a turn whose worker the stale-plugin lane asked nothing of, so the relaunch
	// waits for the turn (refreshPlugin, turnEnded). It is memory only, as the held suspension's
	// deadline timer is: the daemon's boot pass and every orphan sweep post StalePlugin again for
	// a claim still stale (refreshStalePlugins in internal/daemon), so a restart that forgets this
	// mark finds the same claim again, and letGo drops it with the process it was made for.
	staleRelaunch *string
	// busyTurn is the claim recorded working after the agent says it is in a prompt, preparing
	// or running a turn, without an agent_start (recordAgentTurn). The report can come from a
	// busy response or the pre-adoption streaming check. It arms the sweep's question
	// whether the turn is over (askTurnOver), as askFirst does for a restored claim, and an answer
	// of "streaming" leaves it armed: the record is the daemon's own reading of a refusal, and the
	// turn it stands for may send no frame this daemon ever reads, so only the agent's word that
	// it is in no prompt, or the turn's own frames, end it. The turn's agent_start clears it and is
	// decided then as any start is (turnStartedWhileBusy); turnEnded clears it with the turn, and
	// letGo with the process. It is memory only: a daemon restarted inside such a turn restores
	// the claim working, which arms askFirst instead (NewMachine), and that asks the same question.
	busyTurn bool
	// turnsDelivery is the delivery the turn now running is the turn of, as that turn's own start
	// line named it, and "" for a turn that is no task's. It is set where the machine learns a
	// turn started (startTurn, on each of the four paths into working), read where that turn ends
	// (endTurn), and cleared with the turn, so the end line names what the start line named rather
	// than what the claim is left holding. The one start that sets it without a start line of its
	// own is the agent_start of a turn the agent already reported, whose start line was written at the
	// record and named no delivery: that start names the task it confirms in a line of its own,
	// and the end names it too (busyTurnBegun). It is memory only, as askFirst is: a daemon
	// restarted mid-turn holds none, and the end line of that turn then names no delivery rather
	// than guessing one, which is the safe answer — the empty value says "this turn names
	// no delivery" for both a turn that is no task's and a turn this daemon never saw begin, and
	// both are lines a reader can trust.
	turnsDelivery string
	// cutTurnOf is the id of the pending task the decision that lets the claim's process go takes
	// back from that process (interrupted), and "" while no decision has taken one back from it.
	// interrupted sets it to the id it gives the task. The two decisions that record the end of a
	// process they found gone before they take its task back (died, displaced) set it first to the
	// id the confirmed task still holds, since the take-back follows in either whatever the claim's
	// state (recordGoneEnd), and the take-back then moves it to the new id. The take-back clears
	// the task's confirmation, and it takes back a task whose turn ended while its prompt's result
	// was still to come as it takes back one whose turn runs, so this, rather than the confirmation
	// or the claim's state, is what tells the let-go that follows — in the same decision, or at the
	// turn of a wake the replacement parked — that the task's turn was cut off (recordEnd,
	// EndedWork.TaskTurn). letGo clears it with the process, and
	// a verdict that finds the process running clears it with the decision or the death judgement
	// it ends (reportedProcess): the process ran on, so the take-back that set it cut off no turn
	// a later end of that process could record. It is memory only: a daemon restarted inside such
	// a park records the end without it, from what the claim still holds.
	cutTurnOf string
	// carried is which of the claim's two untold records a prompt this machine sent to the claim's
	// current process carried the sentence of (sentences, Delivery.message): the session the claim
	// abandoned, and what its last let-go ended, each marked only where the prompt's text carries
	// that record's own sentence. It is what confirmCarrying reads to mark each record told, so a
	// turn whose prompt went out before a record existed — the takeover of a process another
	// runtime still runs, whose relaunch the pacing parks — tells nothing of it. It is set where
	// the send goes out (startSend), and goes with the process (letGo) and, for the record of the
	// let-go, with that record (recordEnd), since a newer record is words no earlier prompt
	// carried. It is memory only: a daemon restarted inside the turn of such a prompt reads none
	// (confirmCarrying).
	carried sentences
	// compacting is the compaction the claim is in (Machine.Compact), nil for none: the claim is
	// working for as long as one runs, and this is what tells that working apart from a turn's —
	// a turn that ends under a compaction leaves the claim where it is (turnEnded), and only
	// CompactEnded gives it back. It is memory only, as the held suspension is: a daemon that
	// restarts mid-compaction leaves a claim stored working, whose agent's own get_state answer
	// then ends it (askTurnOver).
	compacting *compacting
	// lostCompaction is the compaction a gone verdict dropped with the process it ran over
	// (compactionLostProcess), nil for none, with the end that reached it while it was dropped
	// where one did (compacting.ended). letGo and build clear it, and so does a turn starting over
	// the claim (turnStarted, turnStartedWhileBusy) or ending and taking it out of working
	// (turnEnded); a verdict that finds the process alive after all gives it back to the claim
	// and clears it, and the sweep's report of it at a stale address, whose process a relaunch
	// replaces, puts back only a compaction whose end is still to come (judge, ReadProcess,
	// returnDroppedCompaction). The verdict drops the compaction before the death or the
	// displacement records what the process ended, and a relaunch the wake pacing parks lets the
	// process go a wake's turn later with the claim still in the working the compaction took it
	// to, so endState reads this, as it reads compacting, to tell that working from a turn's, for
	// each of its readers: the record of what a let-go cut off (recordEnd), the controller
	// keeper's end of a turn open past its bound (endTurnPastBound) and the stall backstop's end
	// of a stalled turn (backstopStalledTurn). Beside endState, only the fence that keeps the
	// compaction's end on it (Machine.fence) and the running verdict that gives it back
	// (returnDroppedCompaction) read it: for the rest of the daemon the compaction is gone. It is
	// memory only, as compacting is.
	lostCompaction *compacting
	// heldStopBack is the state the claim's held suspension finds it in when it runs at the end of
	// the turn, or of the compaction, the claim is still stored working for (suspendHeldAtEnd):
	// the state that end gives the claim back in. That is idle after a turn, and after a
	// compaction the state it gives back (compacting.back): the state it took the claim from
	// where no turn ran under it, and idle where a turn ran and ended under it (endState). It is
	// "" at every other moment. Nothing runs any more at that end, so the let-go the stop makes
	// reads the claim in this state rather than as a turn cut off (endState, recordEnd). The
	// claim's own state stays working through the stop, as it always has: the stop publishes the
	// claim while the runtime stops it (stoppingProcess), and the end gives the claim its state
	// back only once the hold's outcome is known (turnEnded, compactEnded).
	heldStopBack ClaimState
	// processGone is what the runtime's last report of the process the claim records found
	// (reportedProcess, Claim.ProcessGone), and false until a report has found that process
	// gone. Every report the machine judges writes it — a gone verdict sets it and a verdict
	// that found the process running clears it — and letGo clears it with the process it is
	// about, so it is never read of a process the claim no longer records. A report that is no
	// answer leaves what the last answer said (judge's uncertain verdict).
	//
	// It is memory only, as compacting is: a restart has had no report of any claim's process
	// and reads one stored working as a claim whose agent it asks where it is (askFirst,
	// askTurnOver), which ends such a turn without it. What was charged for that process's
	// death is the claim's own and durable, because a restart must not charge it again
	// (Claim.DeathCharged).
	processGone bool
	// goneDeath is the runtime's observation of the death the report that set processGone found,
	// and the zero value wherever processGone is false: written and cleared with it
	// (reportedProcess, letGo). It is kept for the one path that takes the dead turn's task back
	// after the report rather than at it — a suspension that reaches the claim over that process
	// (suspendOverADeadProcess) — so the task goes back with the note the death would have given
	// it where its pod ran out of memory (runtime.Observation.OutOfMemory: interrupted,
	// outOfMemoryTask), and the suspension records the dead process's end as the death it is
	// under that observation's account (recordEnd, endDied) once the dead turn's task is taken
	// back, unless a death died judged already recorded it, so the task is sent again saying why
	// its process died rather than that a suspension ended it: the sentence in front of it reads
	// that record, its own while the record is untold (relaunchSentence) and the record's cause
	// once it is told (interruptedTask, EndedWork.Cause). Before the take-back the suspension also
	// puts the death's cause on the claim as died would have (deathCause, Claim.LastDeathCause),
	// which the operator's listing and a failed claim's notices read, and it puts back the cause
	// the claim held when the take-back's write fails. It is memory only, as processGone is, and
	// for the same reason.
	goneDeath runtime.Observation
	// previous is the incarnation the claim last ran and no longer records — stopped by a
	// suspension, retired, failed on, or found dead — which every launch of the same session hands
	// the runtime to wait out until one starts. letGo is the one way a process gets here. It is
	// memory only: after a restart the boot orphan sweep has reaped every process no claim records.
	previous *runtime.Locator
	// stopUnconfirmed is whether the runtime left the process this replacement let go possibly
	// running: it refused the stop and the machine went on anyway (stopRecorded, stopPrevious, the
	// rebuild's stop of a process the row does not record), the window after a refused claim write
	// held a launch's stop back with its write (writeTry), or the daemon's own stop cut the launch
	// short before the stop was made (launchTries). It is the one thing a caller cannot read off
	// the claim the replacement leaves — the claim records no process either way — and a stalled
	// worker's owner is told of it, since a process the runtime would not stop goes on holding what
	// it runs on (StallBackstopStop.StopUnconfirmed, the daemon's stallBackstopRecord).
	// replaceProcess clears it before the replacement it reports on, so it names that replacement
	// and no earlier one; a later stop of that same process that the runtime does make clears it
	// too, since the question is whether this one process was seen to stop and the latest answer
	// about it is the answer (stopPrevious); and a start that succeeds clears it as well: the
	// launch that started was handed the process it replaces (start).
	stopUnconfirmed bool
	// relaunch is the relaunch relaunchLater left waiting, tried again when TimerRelaunch fires,
	// with the kind of the launch it retries, and nil for none (waitingRelaunch). It lives as long
	// as that timer: relaunchAgain takes it as the timer fires, and letGo disarms the timer and
	// clears it. A retry of a launch of the stale-plugin lane holds that launch's refresh credit
	// while it waits (laneLaunchOwed). It is memory only, as the timer is: a restart launches that
	// claim again as an unfinished launch.
	relaunch *waitingRelaunch
	// cancelStart cancels the start in flight, and is nil between starts; startStopped is whether
	// a suspension cancelled one, read once by that suspension's own row (stoppedAStart). startMu
	// is their own lock, held only to set, clear or call them, so a suspension can reach them
	// while the decision that started the launch holds mu for minutes (stopStart, startable).
	// storeFaultTold is when the issue and the controller were last told the session store could
	// not answer, so a start that retries every minute reports once an hour (startWaitsForStore).
	startMu        sync.Mutex
	cancelStart    context.CancelFunc
	startStopped   bool
	storeFaultTold time.Time
	// podRoundWaiting is whether the retry relaunchLater has armed is one of a start the runtime
	// refused for want of its pod's update round (startWaitsForPodRound): the wait is logged once,
	// at the refusal that begins it, and not at each minute's retry of it. letGo clears it, so
	// every other way out of that wait — a start that succeeds or fails otherwise, a suspension, a
	// retirement — makes the next such refusal a new wait that logs again. Memory only, as
	// relaunch is: a restarted daemon's first refusal logs.
	podRoundWaiting bool
	// awaitsPod is the wait that podRoundWaiting logs, as the runtime's refusal named it: the live
	// pod it is for (runtime.AwaitingPodRound) and when it began, and nil for no wait or for a
	// refusal that named no pod. current unpacks it into Claim.AwaitsPod and Claim.AwaitsPodSince,
	// which the daemon's update round reads. It is set where the wait begins and at each refusal of
	// its retries (startWaitsForPodRound). letGo clears it with podRoundWaiting, except that every
	// launch keeps it through its own try, whatever raised the launch, so a sweep that reads the
	// claim while that try runs still finds the pod; that try's outcome then settles it
	// (launchTries). Memory only, as podRoundWaiting is.
	awaitsPod *podRoundWait
	// registeredPods is the set of pods an agent of the claim registered a session in: what
	// Claim.RegisteredPods reports (current). NewMachine reads it off the claim it is built over
	// (bootRegisteredPods), and register adds to it; nothing else writes it, so neither letGo nor a
	// launch takes a pod out of it. Memory only, as awaitsPod is.
	registeredPods RegisteredPods
	// podLoad is the gate's hold of the session load of the claim's process in its issue pod, from
	// that process's start until its load ends, at its settle after the registration or at an end
	// of the process before it (podStarted, endPodLoad), nil for none and for every claim the pod
	// start gate does not hold (Deps.PodStarts). Its loadStart and line are this machine's to read
	// (podHold). It is memory only, as the gate is: a restart gives the pod the load of a claim it
	// restores booting (adoptPodLoad).
	podLoad *podHold
	// podPark is the gate's hold of the start of the launch parked at the claim's issue pod's gate
	// (askPod), from the park until the grant runs that start (podStartDue) or the start leaves
	// the gate (endPodPark), nil for none. The parked wake carries the same hold (wake.park); this
	// is the machine's own record of what it asked the gate, kept apart from the wake so that a
	// decision that drops or replaces the wake, by whatever path, takes the start out of the gate
	// as it ends (Machine.unlock). It is memory only, as the gate is.
	podPark *podHold
	// wake is the launch the wake pacing holds until the pacer lets its place out (reserveWake),
	// run when TimerWake fires (wakeNow); nil for none. It lives as long as that timer, which letGo
	// disarms with it, giving its place up, and it is memory only, as relaunch and staleRelaunch
	// are: a restart loses no wake. A process-less one parked the claim launching with no process,
	// which the boot repairs to launch_uncertain and relaunches; one over a process whose death the
	// claim's record decides is raised again by the boot's replay of that end (RecordedDeath).
	// The boot places both in their queues in one pass, deaths first and then in the order their
	// claims' work was owed (RequestSpawn.Place, RecordedDeath.Place), so the queue it rebuilds
	// keeps the order this one drained. One over a process still running is posted again by the
	// boot's own stale-plugin pass, and one over a death no record decides is raised again by the
	// runtime's next observation of the dead process. Each is paced again from an empty bucket, and
	// no wake runs twice. A launch waiting for its issue pod's start is held here too, until the
	// gate's grant fires TimerPodStart (askPod, wake.park, podStartDue), and a restart finds it as
	// it finds a process-less wake.
	wake *wake
	// queueTold is whether the daemon was last told that this claim's launch waits in the
	// pacing's queue (Deps.WakeQueued) and has not been told since that the wait ended
	// (Deps.WakeLetOut). It is what lets the end of every decision tell the daemon of a wait that
	// began or ended in it, once (tellWakeQueue). Memory only: a restart loses every wait, and the
	// daemon starts the stuck clocks the previous one left stopped before it places a launch
	// (internal/daemon's run).
	queueTold bool
	// parkedWake is the record of the last join of this claim's launch that wrote its line: the
	// wake it was logged for, with the kind, the queue, the due time and the moment of that join
	// (wakeQueued). It stands until that wake runs (wakeRan) or its drop line is written, once:
	// by the turn whose lifecycle recheck refuses it (runWake), by a later join that replaces it
	// (wakeQueued), or at the end of the decision that took it off the machine (endLoggedWake),
	// which is every other drop in one place rather than a line at each path that drops a wake.
	// Memory only, as the wake is.
	parkedWake parkedWake
	// pluginRelaunch is the intent of the stale-plugin relaunch this machine is raising: the
	// contract that relaunch is made for and the wake kind its launch waits under
	// (pluginIntent, markPluginRelaunch), and nil whenever the launch being raised is not one.
	// It is memory only, and it belongs to one launch at a time: the gate reads the kind off it
	// and takes it onto the wake it parks, the turn hands it back (reserveWake,
	// wake.pluginMark, holdPluginRelaunch), and the launch consumes it as it starts (launchNow,
	// commitPluginRelaunch). It never outlives the decision that raised it, which the end of
	// every decision holds it to (endRefreshLane): a retry that still owes one carries it in its
	// own closure (retryHolding). The mark itself is the claim's and durable, written by the
	// launch that commits this intent.
	pluginRelaunch *pluginIntent
	// refreshCredit is the credit of the stale-plugin refresh gate this machine holds, nil for
	// none: one of the K the lane may have in the wake pacing at once, taken before the relaunch
	// it pays for was decided — by the daemon's pass, which hands it over on the post it makes
	// (StalePlugin.Credit), or inside the decision itself (refreshPlugin, admitRefresh) — and made
	// this machine's own in one place (holdCredit). It goes back at the end of the decision that
	// holds it unless a launch of the lane is still owed on this machine: its wake of the lane's
	// kind, in the pacing, held by the pause's gate or parked at its issue pod's start gate, or its
	// retry on TimerRelaunch (laneLaunchOwed, endRefreshLane). A sweep's correction takes it back
	// from a machine that holds it with no such launch owed (reclaimCredit). One is all a machine
	// holds: a post that arrives carrying a credit over one held gives its own straight back
	// (refreshPlugin). It is memory only, as the wake and the retry it is held for are: a restart
	// leaves the gate empty.
	refreshCredit *RefreshCredit
	// identity is the latest hello2 identity for the claim's current incarnation,
	// kept until its enrollment lands; enrollmentSent is whether that enrollment has been handed
	// to the shim over the claim's current connection.
	identity       *heldIdentity
	enrollmentSent bool
	// heldNames is every name of the session the claim records that the store answered as this
	// claim's (holdRecorded): such a name is not asked again while the claim records that session.
	// An operator's release keeps the names of the recorded file and id, may free one of an earlier
	// file of the session whose name contains no id, and takes each name it frees out of the cache
	// (ReleaseNames). forgetMemory empties it. Memory only: a restarted machine asks once more.
	heldNames map[Hold]bool
	// unheldDelivery is the pending delivery sendPending last held back because the claim records a
	// session it does not hold, so its Error line is written once per delivery rather than at every
	// sweep that asks again. Memory only.
	unheldDelivery string
	// adoptionBackgroundHold prevents duplicate logs, notices and grace timers
	// (armAdoptionRetry). It does not decide whether a task may adopt the working copy.
	adoptionBackgroundHold adoptionBackgroundHold
	// refusalLogged is the Warn line holdRecorded last wrote for a refused hold, so a refusal asked
	// again at every sweep (sendPending, for a claim that does not hold its session) is written
	// once rather than every probe interval; a hold admitted clears it (warnRefusal). Memory only.
	refusalLogged string
	// unagedSession is the last session whose id the controller's age rule could read no age off,
	// so its line is written once for that session (replaceAgedSession). Memory only.
	unagedSession string
	// admitted is the session and file the store last admitted for this claim, which holdRecorded
	// and HoldsItsSession write, and HoldsItsSession and Admits (the daemon's step record) read
	// without the lock; forgetMemory clears it with heldNames. Memory only.
	admitted atomic.Pointer[admittedSession]
	// registration is the pod-session registration this machine keeps written for the claim's
	// current process (ensureRegistered), nil while it keeps none. A let-go stops it once the
	// record of the let-go is written (afterRecord.forgetProcess), so a let-go whose write the
	// store refuses leaves it running for the process the row still records. Memory only: a
	// restored claim writes it again at its shim's first hello to the new daemon.
	registration *podRegistration
	// registrationRefused is the incarnation and session ensureRegistered last wrote a hold's
	// refusal at Error for, so a refusal asked again at every observation is written once; a
	// registration the hold admits clears it. Memory only.
	registrationRefused registrationKey
	// helloKey is the thumbprint the first hello of the claim's current incarnation named, which
	// every registration of that incarnation is bound to (ensureRegistered); a later hello of the
	// same incarnation naming another key is logged and changes nothing. A machine with no
	// Registrar pins none and logs none, since it keeps no registration for a key to be bound to.
	// Memory only, like registration: a restored claim pins the key its shim's first hello to the
	// new daemon names.
	helloKey helloKey
	// stale is every stale event already logged, so a repeated one is dropped in silence.
	stale map[string]bool
	// goroutines counts sends whose outcome has not been handled yet; idle wakes Wait.
	goroutines int
	idle       *sync.Cond
	// view is the claim View reports: published under mu as every locked section that can change
	// the claim ends (unlock) and at every write of the claim (persist), and read without mu, so a
	// reader never waits on a decision in flight. It carries the place of the wake the pacing holds
	// over the claim beside the claim (publishedView.place), so a reader takes that wake's moment
	// from the pacer when it reads rather than as the publish found it. stopping is whether that
	// decision is stopping the claim's process for good (ClaimView.Stopping); the send in flight
	// is read from send itself, which only a locked section changes (ClaimView.SendInFlight).
	view     atomic.Pointer[publishedView]
	stopping bool
	// deciding is the event the decision in flight handles, nil between decisions (Deciding). It
	// has a lock of its own, held only to set, clear or read it, so a reader never waits on mu.
	decidingMu sync.Mutex
	deciding   Event
	// section is the name of the locked section outside Handle that holds mu now, "" in a decision
	// of Handle's and between sections: each such section names itself as it takes mu, and unlock
	// clears it. A drop line written in such a section names it as its cause, since it decides no
	// event (decisionCause).
	section string
	// turnsEnded counts the turns whose end this machine has recorded (turnEnded), whichever event
	// ended them, for the daemon to read across a decision (TurnsEnded). It is atomic so that read
	// never waits on mu.
	turnsEnded atomic.Uint64
	// launchWritten is the channel of the decision HandleStart runs, which the first try of a
	// launch that decision writes closes once the store took the claim launching (writeTry), and
	// nil for every other decision. It is set and read under mu, by that one decision alone, so no
	// other decision's launch can close it.
	launchWritten chan struct{}
}

// sending is the send in flight (startSend): its delivery id and generation, and whether an answer
// has made its outcome moot (resulted). What its prompt carries of news of the approved design is
// the pending delivery's own while the id is the pending one's (startSend says why), so the send
// keeps no copy of it.
//
// The send's outcome reaches the machine from the send's own goroutine, and the turn its prompt
// starts, that turn's end and the prompt's result reach it from the stream's queue. Oh My Pi
// writes the acknowledgement first, but the two goroutines hand the machine their events in
// whatever order they are scheduled, so all three can be decided before the outcome. An answer
// decided first is this prompt's result or its refusal after the acknowledgement (promptResulted,
// lateRefused), or a result that reports a turn of an earlier prompt of the same task
// (promptResulted). In each case the send's outcome ends the send and decides nothing about the
// task it was sent for (fenceOutcome).
type sending struct {
	id         string
	generation uint64
	resulted   bool
}

// awaitedPrompt is one prompt of the pending task whose frame the daemon wrote and whose result Oh
// My Pi has not yet reported (Machine.outstanding): its delivery id, the news of the approved
// design it carried as the entry's first writer recorded it (awaitResult, keepHeldPrompt), and
// which of the two states it is in.
//
// An acknowledged entry (held false) is a prompt Oh My Pi admitted. It runs one admitted prompt at
// a time, so the session's next turn is that prompt's: a turn that starts is the task's
// (turnAnswers), its confirmation stands until the prompt's result, and a let-go leaves it
// confirmed (sendUnproven).
//
// A held entry (held true) is a prompt whose frame the daemon wrote while a compaction held the
// send, and whose reply did not come within the send's deadline (keepHeldPrompt,
// runtime.ErrPromptUnanswered). It proves the frame was written, not that Oh My Pi received it.
// Where Oh My Pi did receive it, the pinned build parks a prompt that reaches it while a handoff
// runs, and admits and acknowledges it only once the handoff ends. A turn that starts confirms the
// task as it would for an acknowledged entry, but only tentatively, since it is no proof that Oh
// My Pi admitted the prompt: a confirmation that rests on held entries alone is unproven, because
// nothing yet says the turn was not another input's, so a let-go takes it back (sendUnproven), and
// noTurn decides whether the held prompt stays when its turn does not arrive.
type awaitedPrompt struct {
	id   string
	news []byte
	held bool
}

// awaitedPrompts is every prompt the pending task waits on a result for, oldest first
// (Machine.outstanding).
type awaitedPrompts []awaitedPrompt

// ids is the delivery id of each prompt, oldest first.
func (p awaitedPrompts) ids() []string {
	ids := make([]string, len(p))
	for i, prompt := range p {
		ids[i] = prompt.id
	}
	return ids
}

// LogValue logs the prompts by their ids: what each carried of news is the delivery's to show.
func (p awaitedPrompts) LogValue() slog.Value { return slog.AnyValue(p.ids()) }

// restoredDoubt is a confirmation in doubt that no send or prompt of the machine's own can settle
// (Machine.restoredDoubt): the delivery it confirms, "" for none; the event that left it in doubt,
// which the lines of the doubt name (AwaitsResultLine, ResentInDoubtLine); and the moment its
// bound is due once a decision has armed it (armRestoredResult), zero before that and again once a
// turn starts (startTurn).
type restoredDoubt struct {
	delivery string
	event    string
	due      time.Time
}

// The events that leave a confirmation in doubt with nothing of the machine's own to settle it
// (restoredDoubt.event): a build from the store, the read after a refused claim write's (reread)
// or a daemon start's (NewMachine), and the confirmation the question a restart leaves makes on the
// agent's word (confirmByQuestion).
const (
	doubtEventRefusedWrite = "refused claim write"
	doubtEventRestart      = "daemon restart"
	doubtEventQuestion     = "restart question"
)

// armed is one scheduled timer: its arming's sequence and delivery, how to cancel it, and when it
// fires (due), so a later arming can tell whether it would fire sooner. TimerPodStart's is no
// timer of the clock's: it fires at the pod's gate's grant, so it has no due and nothing to
// cancel, and the start it waits for leaves the gate at the end of the decision that drops its
// wake, for what that decision left of the claim (askPod, endPodPark).
type armed struct {
	seq        uint64
	deliveryID string
	cancel     Cancel
	due        time.Time
}

// NewMachine builds the machine for one claim: a new one the spawn route just stored, or one the
// daemon read back at boot (build, which names a confirmation it finds in doubt there by the event
// "daemon restart"). A new claim holds no confirmed delivery, so its build finds none. ctx bounds
// the machine's own work — its timers and its sends.
func NewMachine(ctx context.Context, deps Deps, c Claim) (*Machine, error) {
	if err := deps.check(); err != nil {
		return nil, err
	}
	if deps.Log == nil {
		deps.Log = slog.Default()
	}
	m := &Machine{ctx: ctx, deps: deps, log: deps.Log.With("claim", string(c.Token))}
	m.idle = sync.NewCond(&m.mu)
	m.build(c, doubtEventRestart)
	return m, nil
}

// build makes the machine hold c, a claim as the store holds it, as a daemon start holds it, and
// publishes it. NewMachine builds every machine through it, and a machine whose claim write the
// store refused builds itself again through it over the row it read (rebuild), so the two differ
// only in what the rebuild keeps. Every field it sets is one a daemon start reads off the row or
// leaves at its zero, and it zeroes each such field memory may hold; the rest are the rebuild's to
// keep (rebuild names each, with its reason), and a field added to Machine is one or the other
// (TestARefusedWriteLeavesTheMachineAsADaemonStartBuildsIt).
//
// A claim that was booting, or registered and not yet ready, is watched again from now, and a
// delivery that may already have been sent is sent again only after asking the agent — except the
// one the claim's open update round holds, which no daemon has sent. The pods an agent of the claim
// registered in are the row's joined with those memory holds, none for a new machine; a load of
// the claim's pod is adopted only where the machine holds none (adoptPodLoad).
//
// A delivery the row holds confirmed with no successful result recorded (Delivery.Ran), in a claim
// ready, idle or working, is in doubt (Machine.restoredDoubt): the send, the prompts outstanding
// and the result taken (ranTask) that said whether the confirmation rests on the task's prompt were
// memory, and the build zeroes them. So the confirmation waits for the task's own result, and the
// task goes out again if none comes within the bound (TimerRestoredResult); the build logs that
// once at Info (AwaitsResultLine), naming the delivery and event, the build's caller: "daemon
// restart" for NewMachine, "refused claim write" for the read after a refused write (rebuild). A
// delivery that holds Ran is backed by its result, and the turn's end retires it. In any other
// state the build records no doubt and logs no line: a let-go leaves a confirmation standing only
// where an acknowledged prompt backs it (otherwise sendUnproven takes it back, and a dead turn's
// take-back clears the confirmation before the relaunch in interrupted), so any confirmed delivery
// a row holds there is not in doubt (its turn is that prompt's, and the let-go's recordEnd already
// gave back what it told), and outside ready, idle and working nothing waits for a result
// (resultPending is false), so settle retires it.
func (m *Machine) build(c Claim, event string) {
	m.claim, m.rowState, m.sessionFrom = copyClaim(c), c.State, c.Generation
	m.registeredPods = m.registeredPods.join(bootRegisteredPods(c))
	m.timers, m.stale = map[TimerKind]armed{}, map[string]bool{}
	m.send, m.helloDuringSend, m.heldSend, m.unsaved, m.owedWrite = nil, false, "", false, nil
	m.lostCause, m.refusedEarlierRelease, m.awaitingRecord = "", 0, afterRecord{}
	m.outstanding, m.answeredBusy, m.resulted, m.ranTask, m.carryPending = nil, "", "", "", false
	m.askFirst, m.unansweredAsks = false, 0
	m.held, m.heldLaunch, m.staleRelaunch, m.busyTurn = nil, false, nil, false
	m.turnsDelivery, m.cutTurnOf, m.carried = "", "", sentences{}
	m.compacting, m.lostCompaction, m.heldStopBack = nil, nil, ""
	m.processGone, m.goneDeath = false, runtime.Observation{}
	m.relaunch, m.podRoundWaiting, m.awaitsPod = nil, false, nil
	m.wake, m.pluginRelaunch = nil, nil
	m.heldNames, m.unheldDelivery, m.refusalLogged, m.unagedSession = nil, "", "", ""
	m.admitted.Store(nil)
	m.restoredDoubt = restoredDoubt{}
	if p := c.Pending; p != nil && !p.ConfirmedAt.IsZero() && !p.Ran {
		switch c.State {
		case StateReady, StateIdle, StateWorking:
			m.doubtConfirmation(p.ID, event)
		}
	}
	switch c.State {
	case StateLaunching, StateShimConnected:
		m.armBoot()
		if m.podLoad == nil {
			m.adoptPodLoad()
		}
	case StateRegistered:
		m.armRegistration()
	case StateReady, StateIdle:
		// A task the claim's open update round holds gets no such mark (openRoundHoldsTask).
		// askFirst is the statement that the agent may already hold the task, and of this one it
		// is false rather than merely needless: sendPending held it back from the moment the
		// worker answered the round, and holds it while the round is open, so no daemon ever sent
		// it. Marked, the first turn of any kind — an Envoy notice reaching the worker, a
		// person's steer — would be taken as this task's turn (turnStarted reads askFirst as a
		// delivery in flight), its run marked served, and the turn's end would retire it: a task
		// destroyed without ever reaching the worker. It stays pending and unconfirmed instead,
		// and goes when the hold lifts, as it would have had this daemon never restarted.
		m.askFirst = c.Pending != nil && c.Pending.ConfirmedAt.IsZero() && !c.openRoundHoldsTask()
	case StateWorking:
		m.askFirst = true
	}
	m.publish()
}

// Handle is one event: fenced, then looked up in the transition table, then acted on. A request
// the claim's state does not allow is refused with a RefusedError; a fenced request is refused
// with the claim refusal it violates (claim.StaleGeneration, claim.SameAgentRefusal). Any other
// event that is stale is logged once and dropped. A suspension of a claim whose agent is in a turn
// answers ErrSuspendHeld (holdSuspension). A request the wake pacing never makes wait, reaching a
// claim a paced wake parked with no process, drops that wake before the lookup and is then
// decided against the state the gate found (dropWakeFor); an operator's retry no row of that state
// decides — queued, suspended, or launching for a try the pause held after its write or a start
// whose pod grant the pause met — runs the dropped launch itself (runDroppedLaunchForRetry); an
// operator's task the claim can take, over a launch parked above a process the claim still records,
// runs that launch first, so the row that queues the task is the row of the claim that launch
// leaves (runParkedLaunchNow).
//
// Handle returns when the decision is made, which includes the runtime call it makes: a stop
// waits out its grace, a resume waits out the previous incarnation. A caller feeding many claims
// from one source hands each machine its events on its own goroutine, so one claim's stop does
// not hold another's hello. Meanwhile Deciding names ev, whoever the caller.
//
// A suspension is the one event that acts before it takes the lock: it cancels the start in
// flight, if one is running (stopStart), and then waits for the decision that start belongs to as
// every event does. Without that, suspending a worker whose pod is coming up waited out the whole
// launch — minutes under Kubernetes, and 120 seconds was not enough for an operator's
// `legion claims suspend` to be answered at all (dispatch://INFRA-714 R10). The cancelled start
// has charged nothing, and the row this suspension then runs finds a claim launching with no
// process to stop (holdSuspendUntilReady). A project pause's stop whose pause has ended cancels
// nothing, since it stops nothing (pauseStopEnded, ErrPauseEnded): the start it would cut short
// may be the very launch the resume let out.
//
// The controller's suspension that its row refuses — the operator's suspension holds the agent
// (suspendRequest, Claim.HeldAgainst) — cancels nothing, and a refusal changes nothing of the
// claim, the start in flight included. The hold is read off the published view (View), since the
// lock is the very thing a start in flight holds. A view a decision then moves past is harmless
// either way: a resume published after it leaves an agent this suspension is held over until it
// is ready, rather than one whose start it cut short, and a suspension published after it stops
// that start itself, at its own arrival.
//
// No decision waits for another role's session load in the claim's issue pod: a launch the pod's
// start gate cannot grant at once parks on the machine as a wake that carries its podHold and its
// decision ends (askPod, wake.park), so a suspension, a retirement and every read of the claim
// find the lock free, and the row each of them runs drops that wake, and the end of its decision
// takes the start out of the gate and names that row's end: a suspension's or a retirement's
// (endPodPark, dispatch://INFRA-5297).
//
// Handle gives ev through the store's rule first; the comment that opens handle's body says why.
func (m *Machine) Handle(ctx context.Context, ev Event) error {
	return m.handle(ctx, ev, nil, nil)
}

// TurnOutcomeAnswer is what one turn-outcome report's decision left, read under that decision's
// own lock (HandleTurnOutcome): the claim's run of refused turns (Claim.RefusedRun), and whether
// this report failed the claim, which only the report of a turn that ran no prompt of the
// daemon's does, refused with a status that cannot clear (unpromptedTurnEnded,
// classifyProviderError). One with the class of OpenAI's cyber-policy refusal
// (RequestTurnOutcome.Code) fails nothing, whatever its status.
type TurnOutcomeAnswer struct {
	RefusedRun int
	Failed     bool
}

// HandleTurnOutcome is Handle for one turn-outcome report, answering what that decision left. The
// answer is read before the lock is let go, so a decision of another event that runs next — a
// prompt result's 400, or a death that spends the launch budget — cannot make a clean or prompted
// report answer that it failed the claim, as a read of the claim after Handle returned could.
func (m *Machine) HandleTurnOutcome(ctx context.Context, r RequestTurnOutcome) (TurnOutcomeAnswer, error) {
	var answer TurnOutcomeAnswer
	err := m.handle(ctx, r, func() {
		// While a read of the claim's row is owed, memory holds what a refused decision left, so
		// the run is read off the claim published before it, as Claim reads it (Machine.rereadOwed).
		c := &m.claim
		if m.rereadOwed != "" {
			published := m.Published()
			c = &published
		}
		answer = TurnOutcomeAnswer{RefusedRun: c.RefusedRun(), Failed: m.turnOutcomeFailed}
		m.turnOutcomeFailed = false
	}, nil)
	if m.turnOutcomeDecided != nil {
		m.turnOutcomeDecided()
	}
	return answer, err
}

// HandleStart is Handle on a goroutine of its own for a request that starts the claim — a resume,
// an operator's retry, an operator's task that revives a suspended claim — so its caller can
// answer once the start is under way rather than when it ends: a start under Kubernetes waits
// minutes on a pod, and a caller that waited all of it timed out (dispatch://INFRA-5649 R4).
// launched is closed once this decision writes the claim launching and the store has taken that
// write (writeTry), which is the moment the published view shows the launch (View); it is never
// closed for a decision that writes no launch — one refused, one whose launch the wake pacing
// parks, one that fails its write. done receives what Handle answers once the decision ends, the
// start included, and is buffered, so a caller that answered at launched and never reads it holds
// nothing up.
//
// The decision runs on ctx, the caller's: a context that outlives the caller's request, ends at
// the daemon's drain and carries a store mark of its own, since the goroutine runs beside the
// caller (api's startUnderWay). A suspension cancels the start the decision runs, as it cancels
// every start (stopStart).
func (m *Machine) HandleStart(ctx context.Context, ev Event) (launched <-chan struct{}, done <-chan error) {
	written, answer := make(chan struct{}), make(chan error, 1)
	go func() { answer <- m.handle(ctx, ev, nil, written) }()
	return written, answer
}

// handle is Handle, and calls read, when it is given, at the end of the decision with the lock
// still held, whatever the decision returned. launched is the channel a HandleStart caller waits
// on for the launch written, nil for every other caller.
//
// A decision in which the store refused a claim write (Machine.refusal) ends by reading the claim's
// row and building the machine again over it (settleRefusal), before anything else of its end
// reads the claim: the place and the credit an event carried, HandleTurnOutcome's answer, and
// unlock, which publishes. It makes nothing more of the decision once the refusal stands — no
// settle, and no wake parked again, whose place it gives up instead — and it returns the refusal,
// joined to whatever else the decision returned. While that read is owed, having failed, no event
// is decided at all (awaitRead).
func (m *Machine) handle(ctx context.Context, ev Event, read func(), launched chan struct{}) (err error) {
	// An event is a far side's or an agent's words — a session id, a task, an update round's id
	// and reasons, a worker's head — and the claim keeps each text as the store keeps it, so the
	// claim in memory, the store and a restart agree. So the event is given through the store's
	// rule once, here, before anything reads it, as intake.ApplyFact gives every fact. Strings
	// returns ev itself when nothing in it changes, and leaves its bytes as they are.
	ev = storetext.Strings(ev)
	if request, suspending := ev.(RequestSuspend); suspending && !m.pauseStopEnded(request) && m.View().HeldAgainst(request.By) == nil {
		// A suspension cancels the start in flight before it takes the lock, so a request made on
		// a reading of the record judges it first (Standing): a start is never cancelled for a
		// suspension the record no longer asks for. The cancel is the request's first act, so it
		// passes the request (startCancelled): a request refused for its standing cut no start.
		if err := judgeStanding(ctx, claimOf(ev), false); err != nil {
			return err
		}
		if m.stopStart("a suspension of the claim is waiting for its start") {
			startCancelled(ctx)
		}
	}
	m.mu.Lock()
	defer m.unlock()
	if read != nil {
		defer read()
	}
	m.launchWritten = launched
	defer func() { m.launchWritten = nil }()
	// A refresh post carries a credit of the gate, and this decision is the last place that credit
	// can come back if the machine does not take it: a state whose row ignores the post, a settle
	// or fence that returns first, or a post for another claim (RefreshGate, the rule of return).
	if stale, ok := ev.(StalePlugin); ok && stale.Credit != nil {
		defer m.settleUntakenCredit(stale.Credit)
	}
	// A launch the boot placed carries its place in the wake pacing, and this decision is the
	// last place that place can be given up if the machine does not take it: a fence or a row
	// that refuses or ignores the event, a launch the tree lifecycle refuses or the pause's gate
	// holds, a replay that moves no wake (carriedPlace, leaveUntaken). A place left waiting with
	// nothing bound to it would take a turn of the pacing for nothing once it reached the head.
	if carried := carriedPlace(ev); carried != nil {
		defer m.leaveUntaken(carried)
	}
	// A relaunch the machine raised for a reviewer's head (raiseReviewRelaunch) is decided by this
	// decision, whatever the table makes of it and whichever step returns first: a repair the store
	// refuses or a settle that fails returns before the fence. So it is cleared as the decision
	// returns, still under the lock, and the next send that finds the heads apart raises one again.
	if _, moved := ev.(ReviewHeadMoved); moved {
		defer func() { m.reviewRaising = false }()
	}
	// Registered after every other defer of the decision, so it runs first of them.
	defer func() {
		if m.refusal != nil && !errors.Is(err, m.refusal.err) {
			err = errors.Join(err, m.refusal.err)
		}
		m.settleRefusal(ctx)
	}()
	m.decide(ev)
	if token := claimOf(ev); token != m.claim.Token {
		return fmt.Errorf("supervise: %T for claim %s reached the machine of %s", ev, token, m.claim.Token)
	}
	// While the read of the claim's row after a refused claim write is owed, nothing is decided over
	// the memory that decision left: not the repair, not the settle, no row. A request is answered
	// a wait there with nothing of it done, so its standing is judged only once the read has landed,
	// below, where an act of it can pass.
	if m.rereadOwed != "" {
		return m.awaitRead(ctx, ev)
	}
	if err := judgeStanding(ctx, m.claim.Token, true); err != nil {
		return err
	}
	// The write a decision owes is made before anything reads or writes the claim again: settle
	// can retire a delivery, and the repair must write what the failed decision left.
	m.repair(ctx)
	// A repair the store refused ends the decision: the event would be decided over a claim the
	// rebuild is about to replace, and no write of it would reach the store.
	if m.refusal != nil {
		return m.refusal.err
	}
	// The end of the window after a refused claim write is decided by the repair above alone, which
	// made the write a decision in the window left owed, and acted on what that decision held for
	// its record (TimerWindowEnd, armWindowEnd). Nothing else of a decision is made for it.
	if timer, ok := ev.(Timer); ok && timer.Kind == TimerWindowEnd {
		m.windowEnded(timer)
		return nil
	}
	// A project pause's hold whose pause has ended goes before anything of the decision reads the
	// hold, so the fence, the row, the send and every place a hold fires read only one that stands.
	m.dropEndedPauseHold()
	// Settle first, so the fence judges the task the row will find: a settle after the fence could
	// retire the very task it let the event through for.
	if err := m.settle(ctx); err != nil {
		return err
	}
	if pass, err := m.fence(ctx, ev); !pass {
		return err
	}
	if hello, ok := ev.(StreamHello); ok && hello.AgentSecrets != nil && m.claim.Locator != nil && m.deps.Secrets != nil {
		identity := *hello.AgentSecrets
		if e := m.claim.Enrollment; e != nil && e.Incarnation == m.claim.Locator.Incarnation {
			identity.PodToken = "" // already enrolled for this incarnation; the token is not needed again
		}
		m.identity = &heldIdentity{incarnation: m.claim.Locator.Incarnation, AgentSecretsIdentity: identity}
		m.enrollmentSent = false
		if m.deps.Registrar != nil {
			m.pinHelloKey(m.claim.Locator.Incarnation, identity.Thumbprint)
		}
	}
	dropped := m.dropWakeFor(ev)
	if err := m.runParkedLaunchNow(ctx, ev); err != nil {
		return err
	}
	// A retry a person or the controller asks of a claim that waits out the hour of its failed
	// launches is that hour's reset, which the launching row would refuse (retryHeldLaunch). No
	// wake was dropped above for it: such a claim holds none.
	if decided, err := m.retryHeldLaunch(ctx, ev); decided {
		if m.refusal == nil {
			err = errors.Join(err, m.settle(ctx))
		}
		return err
	}
	k := key{m.claim.State, kindOf(ev)}
	r, ok := table[k]
	if !ok {
		return fmt.Errorf("supervise: no row for %s in %s", k.kind, k.state)
	}
	if r.act == nil {
		if ran, err := m.runDroppedLaunchForRetry(ctx, ev, dropped); ran {
			return err
		}
		// The refusal names the state that decided it, which is the state the gate found for a
		// claim whose wake was just dropped: the re-park moves the claim back to launching after.
		var refusal error
		if name, ok := requestName(ev); ok {
			refusal = &RefusedError{State: m.claim.State, Request: name, Reason: r.ignore}
		}
		m.reparkWake(ctx, dropped)
		return refusal
	}
	// A row ends only in a state it names, except that a held suspension may end in suspended from
	// whichever row the end comes through (holdSuspension); a claim that holds none may not.
	from, held := m.claim.State, m.held != nil
	err = r.act(m, ctx, ev)
	if m.refusal == nil {
		err = errors.Join(err, m.settle(ctx))
	}
	if m.refusal != nil {
		// The rebuild drops whatever the refused decision left, the wake included, so the wake
		// this event dropped is not taken up again: its place goes to the wake behind it, as
		// reparkWake gives up the place of a wake it does not take back.
		if dropped != nil {
			dropped.leave()
		}
		return err
	}
	if to := m.claim.State; to != from && !slices.Contains(r.to, to) && (!held || to != StateSuspended) {
		err = errors.Join(err, fmt.Errorf("supervise: row %q moved %s from %s to %s, %w %v",
			r.name, m.claim.Token, from, to, errOutsideRow, r.to))
	}
	m.reparkWake(ctx, dropped)
	return err
}

// errOutsideRow is the fault of a decision that moved its claim to a state its row does not name
// among its ends (Machine.handle). The row's error wraps it, so a reader tells that fault apart
// from the decision's own answer with errors.Is, whatever the error's other words, and a test that
// reads the logs finds it by this text alone.
var errOutsideRow = errors.New("outside the states its row names")

// ReleaseUncertainLaunch is the only path out of the persisted uncertain-launch state. The daemon
// calls it only after reconciliation proves the unrecorded predecessor absent or reaped; concurrent
// old-pane hellos move the state first, so the caller does not open a second pane. The release is
// written, queued at the generation the claim had, so the store and memory agree whatever the
// relaunch then meets: a refused admission leaves both queued. A stop between the release and the
// launch's own write leaves the claim stored queued at that generation, which ReleasedLaunch tells
// apart.
//
// A release whose write the rule owes (SortClaimWriteFailure) stands, as every decision whose
// write is owed stands: the claim stays queued in memory, the write is owed, and the call answers
// true with no error, so its caller launches. The launch's own write makes the owed one good, or is
// owed with it, and the repair at the head of the launch's decision makes it first. A release the
// rule refuses is undone, the claim left launch_uncertain in memory as in the store, and the call
// answers false with the refusal, so nothing launches on a release no restart would find.
//
// A release in the window after a refused claim write's read is not made: it answers a wait until
// the window's end (writesHeldUntil) and leaves the claim launch_uncertain, in memory as in the
// store. The boot keeps a claim whose release answered an error, with the place it took for it in
// the pacing, and tries the release again at each orphan sweep (internal/daemon's
// launchUnfinished), so a sweep after the window releases it and launches it at that place; the
// sweep's minute is longer than the shipped probe interval's 30 seconds, so that is the next one.
// Answered released over an owed write, as an owed write is otherwise answered, the release would
// send the boot's spawn into the window too: its launch would wait for the window's end
// (reviveAfterWindow), giving up the place the boot took for it, and the owed release would reach
// the store as the repair at the head of that launch's decision, written launching before any
// admission had bound the claim.
func (m *Machine) ReleaseUncertainLaunch(ctx context.Context) (bool, error) {
	m.mu.Lock()
	defer m.unlock()
	m.section = "ReleaseUncertainLaunch"
	if err := m.rereadWait(); err != nil {
		return false, err
	}
	if m.claim.State != StateLaunchUncertain || m.claim.Locator != nil {
		return false, nil
	}
	if until, waits := m.writesWait(); waits {
		return false, writesHeldUntil(until)
	}
	m.claim.State = StateQueued
	if err := m.persist(ctx); err != nil && SortClaimWriteFailure(err) == WriteRefused {
		m.claim.State = StateLaunchUncertain
		return false, err
	}
	return true, nil
}

// PodUpdateTold marks this claim's open update round as told to the controller, so the daemon's
// sweep (internal/daemon's reconcilePodUpdates) tells one round once however many ticks find it
// still open. It is no event: the sweep is what decides a round is stalled, and the mark is
// bookkeeping of that decision, as StartedBy is of the row running against the claim.
//
// It stamps nothing and reports false when the claim is no longer in round — the round ended, or
// another opened — or when this round was already told: both are decisions already taken, not
// faults, since the sweep posts over the same claims at every tick. A stamp whose write the rule
// owes stands and is owed, and is reported true with no error, so the sweep tells the round once:
// a restart before the repair loses the stamp with the mark and tells it once more, as a restart
// before any owed write loses it. A write the rule refuses takes the stamp back and is returned
// with false, and the sweep tells the round again at the next tick rather than lose the notice.
func (m *Machine) PodUpdateTold(ctx context.Context, round string) (bool, error) {
	return m.markRound(ctx, round, &m.claim.UpdateToldAt)
}

// ErrMachineBusy is PublishUpdateAsk finding the machine's lock held — a decision in flight, or
// another locked section — or the claim's writes held back after a claim write the store refused,
// so it published nothing and marked nothing. The caller asks again later, at the moment the answer
// names where it names one (wait.UntilAt); nothing of the ask happened.
var ErrMachineBusy = errors.New("the claim's machine is busy")

// UpdateAskOutcome is what PublishUpdateAsk did with one ask of an update round.
type UpdateAskOutcome int

const (
	// UpdateAskDelivered is a publish that reached a session: the claim is marked asked.
	UpdateAskDelivered UpdateAskOutcome = iota + 1
	// UpdateAskUndelivered is a publish no live session took, the role's topic having no holder
	// (notify.ErrNoHolder): nothing is marked, so the sweep asks the claim again.
	UpdateAskUndelivered
	// UpdateAskAlreadyDelivered is an ask of a round an earlier ask of which reached a session:
	// nothing is published.
	UpdateAskAlreadyDelivered
	// UpdateAskOutOfRound is an ask of a round the claim is not in: nothing is published.
	UpdateAskOutOfRound
	// UpdateAskSuspended is an ask of a claim R1 passes over, one the daemon suspended
	// (Claim.PassedOverByRound): nothing is published and nothing is marked. The sweep asks no
	// suspended claim (internal/daemon's askRound asks a claim only once its agent is ready), so
	// the row was enqueued before the suspension.
	UpdateAskSuspended
	// UpdateAskAnswered is an ask of a round the claim has already answered (UpdateSignalledAt):
	// nothing is published and nothing is marked. The sweep reads the claims before the ask is
	// published, so a role that answers in between was read as unanswered; under the claim's own
	// lock its answer is read as it stands, and the agent is not asked what it has done.
	UpdateAskAnswered
)

// PublishUpdateAsk publishes one ask of the claim's update round through publish, and marks the
// claim asked (UpdateTaskedAt) when, and only when, that publish reached a session. publish
// answers true for a publish a session of the role took, false for a topic no live session holds
// (notify.ErrNoHolder), and an error for every other failure; it must not call into this machine,
// whose lock it runs under. The outbox's update-ask row is the one caller (internal/daemon's
// updateAsk). The sweep only enqueues the row and marks nothing (internal/daemon's askRound): an
// ask counts once it reached a session, and an ask that reached none is lost, not given, so the
// claim stays unasked and a later sweep asks it again (dispatch://INFRA-4109 R4,
// dispatch://INFRA-4131 R4).
//
// The order is what keeps an ask from being lost or given twice, and every step of it is inside
// one locked section of this machine:
//
//  1. The lock is taken without waiting. A decision in flight holds it — a Sandbox relaunch for
//     minutes while the runtime waits out the pod — and the caller runs on the outbox's
//     role-message lane of this claim's issue, one row at a time (record.LaneKey), so a caller
//     that waited would hold every role message of that issue behind that decision. Held, the
//     call answers ErrMachineBusy having published nothing, and the row's next attempt is still
//     the first publish. So it answers, with a wait until the claim's writes reach the store
//     again, while they are held after a claim write the store refused: a read of the claim's
//     row owed (rereadWait), the window after a read that landed (writesWait), and a repair the
//     store refuses at the head of this section, before anything is read. A publish then would be
//     marked by no write the store takes.
//  2. The claim is read under the lock: a claim no longer in round is published nothing, and so
//     is one an earlier ask of round already reached. Two rows of one round — a row left by an
//     older daemon beside the sweep's own — therefore deliver one ask between them, whichever
//     order they run in and whichever of them finds a holder. A claim that holds an answer of
//     round (UpdateSignalledAt) is published nothing, and the call answers UpdateAskAnswered: the
//     sweep reads the claims before the row runs, so a role can answer in between, and its agent
//     is not asked what it has done. That check comes before the next one, so a claim that
//     answered and was then suspended answers UpdateAskAnswered too. A claim the daemon suspended
//     (PassedOverByRound) is published nothing either, and the call answers UpdateAskSuspended:
//     the round does not ask such a claim (dispatch://INFRA-4109 R1). The sweep can enqueue a
//     row before the suspension and the row can run after it, an idle release's included. Its
//     publish would then go to a role with no holder, and the Envoy listener raises a role wake
//     for every publish to a role with no holder (packages/envoy/cmd/listener/confirmed.go,
//     roleSend.noHolder). That wake would bring back the pod the release took.
//  3. The publish runs under the lock, so nothing else of this claim reads or writes the mark
//     between the publish and the mark. The section holds the lock for at most the owed write's
//     repair, the publish and the mark's write: each write up to two tries of the claim-write
//     deadline (write), notify's request timeout once, about 30 seconds, and longer when a
//     write's second try waits in the pool's queue (defaultClaimWrite); the claim's other
//     decisions wait that long.
//  4. The mark is set in memory and written before the section ends, and before the row can end.
//     The write runs under context.WithoutCancel, still bounded by the claim-write deadline
//     (write), so a daemon stop that cancels the lane during or just after a delivered publish
//     does not leave the mark unwritten; the outbox's own settle takes a fresh context for the
//     same reason (outboxSettleTimeout). A write the store does not take, for a reason that judged
//     no statement, is owed (persist) and the mark stays in memory, and the call answers
//     UpdateAskDelivered with the store's error: the row stays queued, its next attempt makes the
//     owed write at its head (repair), finds the mark and publishes nothing, and it answers an
//     error for as long as the write stays owed. A write the rule refuses is not owed
//     (SortClaimWriteFailure): the section ends by building the machine again over the claim's
//     row read again (settleRefusal), which holds no mark, so the call answers UpdateAskDelivered
//     with no error, the publish having happened, and the row ends. The machine keeps that the
//     ask of round reached the role (Machine.askDelivered) across that rebuild, and a later ask of
//     round answers UpdateAskAlreadyDelivered and publishes nothing: the sweep queues a row at
//     each tick for a round whose stored mark is unset, so without it the role would read the ask
//     once a minute. A restart loses it, and the sweep asks the role once more under a new row's
//     dedupe key, as a restart before an owed write is made does.
//
// What is left is a daemon that dies between a delivered publish and the write of its mark, a
// crash rather than a stop, which the write outlives. It boots with the row still queued and the
// claim unmarked, so the row publishes once more, under the row's own dedupe key
// (record.OutboxKey), which the listener answers as a repeat, forwarding nothing, to a holder it
// already forwarded that key to within its dedupe window (ten minutes, in the listener's memory).
// Past that window, or across a listener restart, the role reads the ask twice: one message more,
// never an ask lost (dispatch://INFRA-4109 R4 accepts it).
//
// It is no event, as PodUpdateTold is none: the outbox's publish is what reaches the role, and the
// mark is bookkeeping of it.
func (m *Machine) PublishUpdateAsk(ctx context.Context, round string, publish func(context.Context) (bool, error)) (UpdateAskOutcome, error) {
	if !m.mu.TryLock() {
		return 0, ErrMachineBusy
	}
	defer m.unlock()
	m.section = "PublishUpdateAsk"
	if err := m.askHeld(); err != nil {
		return 0, err
	}
	m.repair(ctx)
	if m.refusal != nil {
		return 0, fmt.Errorf("%w: %w", ErrMachineBusy, writesHeldUntil(m.deps.Clock.Now().Add(m.deps.Timeouts.Probe)))
	}
	switch {
	case m.claim.UpdateRound != round:
		return UpdateAskOutOfRound, nil
	case m.askDelivered == round:
		return UpdateAskAlreadyDelivered, nil
	case m.claim.UpdateTaskedAt != nil && m.owedWrite != nil:
		return UpdateAskAlreadyDelivered, fmt.Errorf("the mark of the ask of round %s that reached the role waits on a claim write the store has not taken", round)
	case m.claim.UpdateTaskedAt != nil:
		return UpdateAskAlreadyDelivered, nil
	case m.claim.UpdateSignalledAt != nil:
		return UpdateAskAnswered, nil
	case m.claim.PassedOverByRound():
		return UpdateAskSuspended, nil
	}
	delivered, err := publish(ctx)
	if err != nil {
		return 0, err
	}
	if !delivered {
		return UpdateAskUndelivered, nil
	}
	at := m.deps.Clock.Now()
	m.claim.UpdateTaskedAt = &at
	err = m.persist(context.WithoutCancel(ctx))
	if m.refusal != nil {
		m.askDelivered = round
		return UpdateAskDelivered, nil
	}
	return UpdateAskDelivered, err
}

// askHeld is PublishUpdateAsk's answer while the claim's writes are held after a claim write the
// store refused, nil while they are not: ErrMachineBusy, as for a lock held, and a wait until they
// reach the store again — the read's next try while a read of the claim's row is owed (rereadWait),
// the end of the window after a read that landed (writesWait).
func (m *Machine) askHeld() error {
	if err := m.rereadWait(); err != nil {
		return fmt.Errorf("%w: %w", ErrMachineBusy, err)
	}
	if until, waits := m.writesWait(); waits {
		return fmt.Errorf("%w: %w", ErrMachineBusy, writesHeldUntil(until))
	}
	return nil
}

// writesHeldUntil is the wait of an ask, or of the release of an uncertain launch, whose claim's
// writes are held back until at after a claim write the store refused (askHeld, PublishUpdateAsk,
// ReleaseUncertainLaunch).
func writesHeldUntil(at time.Time) error {
	return wait.Until(at, fmt.Sprintf("its claim writes are held after a claim write the store refused, until %s",
		at.UTC().Format(time.RFC3339)))
}

// markRound stamps mark, one of this claim's own update-round marks, at the clock, for round
// (PodUpdateTold). It stamps nothing and reports false when the claim is not in round or the mark
// is already set. A write the rule owes keeps the stamp, owes it and reports true; a write the
// rule refuses takes the stamp back and is returned with false.
func (m *Machine) markRound(ctx context.Context, round string, mark **time.Time) (bool, error) {
	m.mu.Lock()
	defer m.unlock()
	m.section = "PodUpdateTold"
	if err := m.rereadWait(); err != nil {
		return false, err
	}
	if m.claim.UpdateRound != round || *mark != nil {
		return false, nil
	}
	at := m.deps.Clock.Now()
	*mark = &at
	if err := m.persist(ctx); err != nil && SortClaimWriteFailure(err) == WriteRefused {
		*mark = nil
		return false, err
	}
	return true, nil
}

// ReleasedLaunch is whether a stored claim is an uncertain launch ReleaseUncertainLaunch released
// and no launch then recorded: queued after a launch (Launched), with no process. A claim is
// created queued at generation zero, and only a release makes one queued again after a launch, so
// the daemon's next boot counts such a claim as a launch to finish.
func (c Claim) ReleasedLaunch() bool {
	return c.State == StateQueued && c.Launched() && c.Locator == nil
}

// Launched is whether a launch of the claim was ever written: each launch raises the claim's
// generation (launchNow), and a claim is created at generation zero. A claim that never launched
// has run no process and holds no session, so no agent's work is in it.
func (c Claim) Launched() bool { return c.Generation > 0 }

// Unstarted is whether no start has run against the claim since it was stored: queued, never
// launched (Launched), and no start recorded against it (LastStartRow, StartedBy). A claim is
// stored so and the start records itself against it before it brings the claim back, so a claim
// still unstarted once the try that stored it has ended is one that try failed to bring back.
func (c Claim) Unstarted() bool {
	return c.State == StateQueued && !c.Launched() && c.LastStartRow == 0
}

// UnfinishedLaunch is whether a stored claim names a launch no process carries: live with no
// process recorded, or a released launch (ReleasedLaunch). It is the one reading of that shape:
// the daemon's boot restores such a claim as launch_uncertain (internal/daemon's
// supervisor.restore), and the rebuild after a refused claim write launches it again (rebuild).
func (c Claim) UnfinishedLaunch() bool {
	return (c.Locator == nil && slices.Contains(live, c.State)) || c.ReleasedLaunch()
}

// StartedBy records the outbox row of the start being run against this claim, so a stop written
// before it can be told apart from one written after. A stop is retried until the runtime takes
// it, and a retry that lands after this start would suspend the run this start began. That
// includes a held suspension (holdSuspension), which the start drops — unless it is one that
// holds: the claim of an agent the operator's or the controller's suspension holds records no
// start and answers that holder's wait (RuleHoldError), so the start waits for a resume to lift
// it. A project pause's hold whose pause is the open pause (Deps.Paused) is kept too, and the
// start is recorded beside it: a start leased before the pause began must not let the role it
// starts run past the pause's stop, which the outbox's pause rule would otherwise have held back
// (record's outboxPauseFree). Its task waits as every task does while the project is paused
// (sendPending). A pause's hold whose pause has ended is gone before the start reads the hold, as
// it is at the start of every decision (dropEndedPauseHold): this is one of the two decisions
// that do not go through Handle, beside the give-back a read of the claim's process makes
// (ReadProcess).
//
// It is also what releases a task held because its root had no architect to hear it (sendPending,
// Deps.RootHears): this start is the root running again, so the held task goes now, before the
// start's own work — including when that start carries no task of its own to deliver, where
// nothing else would ask.
//
// The one held task it does not send is one the start's own task supersedes (task, the request
// the start delivers once the claim is brought back, nil for a start that carries none;
// supersedes): a tree's root architect's task of an earlier run, or of a lower entry of the same
// run, that carries an entry of its own and that nothing of is in the agent's hands. Sent here,
// it would be the re-admitted architect's first prompt — a task saying what was true of a run
// that is over (dispatch://INFRA-2614 R3) — and the start's own task, the one the transition that
// raised the newer entry wrote (R4), would wait behind its turn. The start's delivery retires it
// unsent instead (queue), which releases the decisions it names for the catch-up that follows to
// tell. A start of no entry supersedes nothing, and a held task of no entry, a wake's
// (workflow's wakeRow) among them, is superseded by nothing, so either way a held task is sent
// at the start as before.
func (m *Machine) StartedBy(ctx context.Context, row int64, task *RequestDeliver) error {
	m.mu.Lock()
	defer m.unlock()
	m.section = "StartedBy"
	if err := m.rereadWait(); err != nil {
		return err
	}
	m.dropEndedPauseHold()
	if m.current().RuleHolds() {
		return fmt.Errorf("start row %d of %s: %w", row, m.claim.Token, m.current().RuleHoldError())
	}
	if row <= m.claim.LastStartRow {
		return m.releaseHeld(ctx, row, task)
	}
	m.claim.LastStartRow = row
	switch {
	case m.held == nil:
	case m.held.Pause != 0:
		m.log.Info("supervise: a start keeps the held suspension of the open pause", "row", row,
			"pause", m.held.Pause, "reason", m.held.Reason)
	default:
		m.log.Info("supervise: a start drops the held suspension", "row", row, "reason", m.held.Reason)
		m.dropHeld()
	}
	if err := m.persist(ctx); err != nil {
		return err
	}
	return m.releaseHeld(ctx, row, task)
}

// releaseHeld is StartedBy's send of the pending task, which it skips for a task the start's own
// task supersedes (supersedes, the one rule queue applies when that task arrives).
func (m *Machine) releaseHeld(ctx context.Context, row int64, task *RequestDeliver) error {
	if p := m.claim.Pending; p != nil && task != nil && m.supersedes(*p, *task) {
		m.log.Info("supervise: the start's own task supersedes the held task, so the held task is not sent; the start's delivery retires it",
			"row", row, "held", p.ID, "heldGeneration", p.Generation, "heldEntry", p.Entry,
			"generation", task.Generation, "entry", task.Entry)
		return nil
	}
	return m.sendPending(ctx)
}

// EntryGiven records that this claim was given the work of phase entry entry (Claim.GivenEntry)
// where no delivery of that entry records it. Its one caller is the outbox, on the branch that
// holds a start's task back because the claim already holds its phase's task (internal/daemon's
// outbox): the task the claim holds is that entry's work, so the entry was given, and the
// difference the admission pass reads between the entry a role's phases row names
// (record.PhaseRow.Entry) and the entry its claim was given has to close here rather than
// through a second task of the same entry.
//
// The handshake is written with the number (Claim.Handshake), from the task the claim holds where
// that task carries entry: its queued time is when that entry's work was first queued, and its
// confirmed time, where a turn has confirmed it, when the worker took it. A claim holding no task
// of entry has no handshake of it to record and keeps the one it holds.
//
// A claim already at or above entry is left alone and written nothing: the number only rises, so
// a row run again after the claim was given a later entry's work cannot take it back.
//
// The raised number stands in memory while its write is owed, as the row StartedBy records does:
// the claim holds that entry's task either way, and a write the rule owes is made again at the
// claim's next decision (persist, claimWriteFailed). A write the rule refuses does not stand: the
// section ends by reading the claim's row and building the machine again over it (unlock,
// settleRefusal), so memory holds the number the store holds, and the call answers the refusal,
// which fails the outbox's row for its next attempt.
func (m *Machine) EntryGiven(ctx context.Context, entry int64) error {
	m.mu.Lock()
	defer m.unlock()
	m.section = "EntryGiven"
	if err := m.rereadWait(); err != nil {
		return err
	}
	if entry <= m.claim.GivenEntry {
		return nil
	}
	m.claim.GivenEntry = entry
	if p := m.claim.Pending; p != nil && p.Entry == entry {
		m.claim.Handshake = m.claim.Handshake.queued(entry, p.Generation, p.QueuedAt).confirmed(*p)
	}
	return m.persist(ctx)
}

// ServingRun is the issue generation of the run whose task this claim's worker took, and 0 for a
// claim that has taken none. It is the first answer to which run a completion belongs to, and the
// only one outside ServingAt's own fallback to a held task, which every reader that knows the
// issue reads: a completion names no run, the pane cannot say it (LEGION_GENERATION is the
// claim's launch counter, and a live worker is handed the next run's task without being
// relaunched), and the three sources serving reads are read for it.
//
// An operator's task belongs to no run and answers for none of them: it carries generation 0.
// The older work an unread task's run could be mistaken for is a run this claim was left
// serving, and nothing else (serving's rule 3).
func (c Claim) ServingRun() uint64 {
	return serving(c.Pending, deliveredRun, c.ServingGeneration, c.ServingGeneration != 0, c.openRoundHoldsTask())
}

// ServingEntry is the phase entry of the task this claim's worker took, and 0 for a claim that
// has taken none that carried one. It is the finer of the two: every phase entry of one run
// carries that run, where each entry that hands this role a task carries a number of its own.
// A task of no entry answers for none of them: an operator's own, every start of no entry
// (record.SuperviseRequest.Entry, which lists them), and every task a daemon older than the
// entry delivered — so a worker resumed by one of those is never refused an in-flight
// completion for an entry it was never given. The older work an unread task's entry could be
// mistaken for is an entry this claim was left serving, and nothing else: a worker whose last
// task carried none — one of those starts, a pre-entry daemon's delivery — is on its first
// entry still, and the fallback is what lets it complete.
func (c Claim) ServingEntry() int64 {
	return serving(c.Pending, deliveredEntry, c.ServedEntry, c.ServedEntry != 0, c.openRoundHoldsTask())
}

// ServingAt is the run and the phase entry this claim serves while its issue stands at run
// generation in phase at. It is the one reading of them that every reader of what a claim owes
// its phase takes (dispatch://INFRA-2746 R1): the owed answer and the completion route (api's
// claimServes), the idle release's reminder hold, through the idle view
// (pods.IdleClaim.ReadServing, workflow's IdleRelease), and the three writers of a released or
// pause-stopped worker's backstop (internal/daemon's getsBackstop). Each of them knows the issue,
// and none of them reads ServingRun or ServingGeneration as the run a claim serves.
//
// It answers ServingRun and ServingEntry, with one fallback. A claim that has retired no run
// (ServingGeneration 0) and holds a task its agent neither confirmed nor was marked as reading is
// working that held task, or waiting for it: that is exactly the state a busy refusal, a late
// refusal, a lost prompt, a failed adoption or a send that failed before any turn leaves behind,
// while the agent goes on and does the phase's work in a turn of its own or waits for its first
// task. So the run and the entry are taken from the task the claim holds, which names the
// generation and the phase itself, where that task is of the issue's run and phase (HoldsTaskOf):
// a task of run generation and of phase at. A task of news alone (Delivery.NewsOnly) counts too:
// it names that run and phase and carries no entry, so a fresh claim that holds one unconfirmed
// serves the run at entry 0, which compares with no entry, as the completion route read such a
// claim before this fallback was every reader's. A task of another run, of another phase, or of
// no phase at all — an operator's own, which carries generation 0, or a wake's, which names no
// phase — is none of the work the claim could owe, and such a claim serves run 0 and entry 0, as
// one that holds no task does, whether serving's third rule read that task for it or not.
//
// The fallback reads the held task where serving's third rule may not: that rule passes over a
// task whose prompt came to nothing (Delivery.Prompted) or that an open update round holds back
// (openRoundHoldsTask), since it knows no issue to hold the task to. So a fresh claim whose first
// task's send failed before any turn serves that task's run and entry here, and owes its phase,
// while ServingRun answers 0 for it. A claim that has retired a run is read by ServingRun and
// ServingEntry alone: one kept across a new generation of its issue whose first task of the new
// run no turn has confirmed still serves the run and the entry it was left serving, and one whose
// turn confirmed that task serves the task's run and entry (serving's first rule).
func (c Claim) ServingAt(generation uint64, at phase.Phase) (run uint64, entry int64) {
	if p := c.Pending; c.ServingGeneration == 0 && (p == nil || (p.ConfirmedAt.IsZero() && p.DeliveredAt.IsZero())) {
		if !HoldsTaskOf(p, generation, at) {
			return 0, 0
		}
		return p.Generation, p.Entry
	}
	return c.ServingRun(), c.ServingEntry()
}

// HoldsTaskOf is whether pending, the delivery a claim holds, is a task (HoldsTask) of the issue
// run generation and of phase at, while the issue stands at that run in that phase. It is the one
// statement of that test. A task of news alone (Delivery.NewsOnly) counts, though it hands the
// worker no work of the phase (HoldsWork, StillWorked pass over it): it names the issue's run and
// phase, so a fresh claim whose news task no turn has confirmed serves that run at entry 0
// (ServingAt), as the completion route's fallback to a held task read it before ServingAt took
// that fallback over. ServingAt's fallback applies it, api's heldTaskNotCurrent, which says why a
// held task is not that run's and phase's, answers "" where it holds, and internal/daemon's
// holdsUndeliveredNewsTask reads it for the task of news alone it keeps a backstop for.
func HoldsTaskOf(pending *Delivery, generation uint64, at phase.Phase) bool {
	return HoldsTask(pending) && pending.Generation == generation && pending.Phase == at
}

// ServingCheck is the production check look this worker took, or zero if it took none. It serves
// the owed route (api/owed.go), which owes a claim the look the record holds open for it, and what
// the claim is left serving when its task retires (retirePending). A phase task leaves a served
// look in place, and so does the task of a retro of no phase (ServingRetro); a later look
// replaces it. No report reads it: a report's look id names its look (api/handoff.go's
// checkReport), and the look fence (lookHolds, Deps.LookHolds) holds a look's task to its look, so
// the task of a look that ended is retired and never sent.
//
// An unread look task is taken only on a claim that has served nothing at all (servedAnything).
// Otherwise the owed route could owe the worker a look it has not begun. An acknowledged prompt
// whose own turn starts confirms the task (Machine.outstanding, turnStarted); a turn of the agent's
// own confirms nothing. The look's two-hour bound is the backstop (workflow.CheckLookBound).
func (c Claim) ServingCheck() CheckLook {
	return serving(c.Pending, deliveredCheckLook, c.ServingCheckLook, c.servedAnything(), c.openRoundHoldsTask())
}

// ServingRetro is the run of the retro of no phase, after an issue's close or beside its merge,
// that the task this claim's worker took is of, and 0 for a claim that has taken none that carried
// one. It is what says a turn's completion that names no check is that retro's report
// (api/handoff.go), but for one that carries no rating once the record holds that retro's own
// report, which is no report of that retro: no field of the completion names the retro, so this
// accessor, unlike ServingCheck, decides which call it is. It reads the same three sources in the
// same order (serving), with the same older work: anything the claim has served at all
// (servedAnything), since the agent of a retro of no phase is the issue's own worker, which served
// the run's phases before it.
//
// Two tasks take the retro back once a turn has confirmed them: a task of a phase (a worker handed
// phase work again is back in the workflow), and the task of a look (so a report from that look's
// turn that names no check is no retro's report either). A phase task or a look's task that no turn
// has confirmed yet takes nothing back: it is queued behind the running retro turn (Machine.queue
// retired that turn's delivery onto the claim), and until its own turn starts, what the worker
// reports is still that turn's (so a late retro report during that turn is refused RETRO_NOT_OPEN
// rather than read as a phase completion). A retro's task takes no look back (ServingCheck), since
// only a completion's checkOpenedAt makes it a report on a look. A task that carries neither, an
// operator's own or a resume, leaves the retro the claim is serving alone.
func (c Claim) ServingRetro() RetroRun {
	retired := c.ServingRetroRun
	if c.Pending != nil && (c.Pending.takenAsPhase() || c.Pending.takenAsLook()) {
		retired = 0
	}
	return serving(c.Pending, deliveredRetroRun, retired, c.servedAnything(), c.openRoundHoldsTask())
}

// takenAsPhase is whether a turn has confirmed this delivery as the task of a phase: the one point
// at which a phase's task takes the retro's marker off the claim (ServingRetro).
func (d Delivery) takenAsPhase() bool { return d.Phase != "" && !d.ConfirmedAt.IsZero() }

// takenAsLook is whether a turn has confirmed this delivery as the task of a look: the one point
// at which a look's task takes the retro's marker off the claim (ServingRetro).
func (d Delivery) takenAsLook() bool { return d.CheckLook != (CheckLook{}) && !d.ConfirmedAt.IsZero() }

// servedAnything keeps ServingCheck from taking an unread look task, and ServingRetro an unread
// task of a retro of no phase, while this claim serves earlier work: a run, an entry, a look or a
// retro. A confirmed delivery is taken by serving's first rule before this guard.
func (c Claim) servedAnything() bool {
	return c.ServingGeneration != 0 || c.ServedEntry != 0 || c.ServingCheckLook != (CheckLook{}) || c.ServingRetroRun != 0
}

// deliveredRun, deliveredEntry, deliveredCheckLook and deliveredRetroRun are what a delivery
// carries of each: the values serving picks between, named so the accessors read as one order of
// sources with a guard of their own rather than four rules.
func deliveredRun(d Delivery) uint64          { return d.Generation }
func deliveredEntry(d Delivery) int64         { return d.Entry }
func deliveredCheckLook(d Delivery) CheckLook { return d.CheckLook }
func deliveredRetroRun(d Delivery) RetroRun   { return d.RetroRun }

// serving picks what a claim's worker is on — the run for ServingRun, the phase entry for
// ServingEntry, the production check look for ServingCheck, the retro of no phase for
// ServingRetro — from the three sources all four read, in this order. carried is what the pending
// delivery holds of it, and retired what the claim was left serving (ServingGeneration,
// ServedEntry, ServingCheckLook, ServingRetroRun); the zero value of any of them is a task, or a
// claim, that answers for none of them. The order of the three sources lives here once, and each
// caller supplies what counts as older work for the field it is asking about (servedOlder, below).
//
//  1. The task whose turn is running. A completion is a tool call inside a turn, and one process
//     runs one turn at a time.
//
//  2. Otherwise what this claim is left serving: the turn's end retires its delivery, and the
//     worker goes on working that run, that entry and that look — a tester waiting on CI, a
//     merger waiting on a person, a checking agent between a look's start and its report — until
//     another delivery carrying one replaces it. A notice's turn has no delivery behind it.
//
//  3. Otherwise, for a claim that has served no older work this value could be mistaken for, the
//     task it holds, unless a prompt of that task has already come to nothing (Delivery.Prompted)
//     or an open update round is holding it back from the worker (held, Claim.openRoundHoldsTask).
//     Oh My Pi's own agent_start names no prompt, so a turn that starts with no prompt of the task
//     in flight or outstanding (Machine.outstanding) is indistinguishable from a turn of the
//     agent's own and confirms nothing; and a turn an Envoy message starts can run the whole
//     phase before the phase's task is sent at all, which is what INFRA-264's tester did — it
//     registered on a fresh claim, a message to its role topic started its first turn six
//     seconds later, and its completion was refused as belonging to no run. A worker on its
//     first task would otherwise have its completion refused. A task the daemon has not sent, or
//     one the agent acknowledged, is the only work such a claim can be on, and cannot be mistaken
//     for older work, because there is none this claim served. A task the agent refused is not
//     one it read, and carries no such mark, so the claim answers for nothing until one is. The
//     completion retires the task it is credited to, through the phase it leaves behind
//     (sendPending), so that task is never sent after the work it names is done.
//
//     held is sendPending's own hold, read through the one predicate that spells it
//     (openRoundHoldsTask): a worker that has answered its update round is given no task until the
//     round ends, so a task waiting behind that hold is work the worker has not been handed and
//     answers for nothing it does in the meantime. The hold reaches this rule alone. A task the
//     daemon had already sent when the round opened stays what the claim is on, since a round that
//     opens over a worker mid-turn takes nothing back from it.
//
// What counts as older work is servedOlder, which each caller answers for what it is guarding
// against, because the fields are not zero on the same claims: for the run and the entry it is
// that field's own retired value, since a claim left serving neither has taken no task that
// carried one; for the look and the retro it is anything the claim has served at all
// (Claim.servedAnything), since a claim in the middle of a phase run records neither, and a look or
// a retro held to its own retired value alone would be handed to that worker while its run and its
// entry answer the phase task.
func serving[T comparable](pending *Delivery, carried func(Delivery) T, retired T, servedOlder, held bool) T {
	var none T
	if pending == nil {
		return retired
	}
	value := carried(*pending)
	if value == none {
		return retired
	}
	if !pending.ConfirmedAt.IsZero() {
		return value
	}
	if !servedOlder && (!pending.DeliveredAt.IsZero() || (!pending.Prompted && !held)) {
		return value
	}
	return retired
}

// Claim is a copy of the claim as the machine holds it now. It waits for the decision in flight,
// so what it reports is what that decision left: a check a decision must not race reads it here.
// While a read of the claim's row is owed after a refused claim write, memory holds what that
// decision left, which no reader may read, and Claim answers the claim published before it
// (Machine.rereadOwed).
func (m *Machine) Claim() Claim {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rereadOwed != "" {
		return copyClaim(m.Published())
	}
	return m.current()
}

// View is a copy of the claim as the machine last published it: as its latest decision left it, or
// as the decision in flight last tried to write it to the store. It never waits, where Claim waits
// out a decision that holds the machine through its runtime call — a Sandbox relaunch waits minutes
// for its pods — so a reader of every claim, like the operator's listing, reads View. The waiting
// wake's moment is the pacer's estimate for its place as of this read (publishedView.due).
func (m *Machine) View() ClaimView {
	p := m.view.Load()
	v := p.ClaimView
	v.Claim = copyClaim(v.Claim)
	if p.WakeWaiting != nil {
		v.WakeWaiting = &WakeWaiting{Kind: p.WakeWaiting.Kind, At: p.due()}
	}
	return v
}

// Published is the claim as the machine last published it, as View reads it, shared rather than
// copied: publish stores a view built fresh and nothing writes a stored one again, so a reader
// that only reads the claim may share its slices and maps, as WaitingWake does. A reader that keeps
// the claim past its own read, or writes it, takes View. It never waits on the decision in flight.
// The daemon's refresh pass reads it for each claim it would post (internal/daemon's
// refreshStalePlugins), at a sweep of every claim, where a copy of each would be garbage.
func (m *Machine) Published() Claim {
	return m.view.Load().Claim
}

// WaitingWake is the wake the pacing holds over this claim, or the launch held out of it for the
// claim's failed launches (WakeLaunchHeld), nil while neither waits: what the published view names
// (ClaimView.WakeWaiting) with the claim's token, issue and role beside it, for the reader of every
// claim the state route is (the daemon's waitingWakes, api.WakesWaitingOf), which lists a held
// launch on its claim's view alone (api.PacedWakes). It never waits on the decision in flight, as
// View does not, and it copies no claim: publish stores a view built fresh and mutates no stored
// one, so every field read here is one nothing writes again. A machine holding no wake allocates
// nothing, which is every machine outside a wave and a hold.
func (m *Machine) WaitingWake() *WaitingWake {
	p := m.view.Load()
	if p.WakeWaiting == nil {
		return nil
	}
	return &WaitingWake{Claim: p.Token, Issue: p.Issue, Role: p.Role, Kind: p.WakeWaiting.Kind, At: p.due()}
}

// AwaitsPod is the live pod the claim's launch waits on as the machine last published it
// (Claim.AwaitsPod), nil for none, and when that wait began (Claim.AwaitsPodSince), zero for none.
// Both are read from one load of the view, so a publish between two reads cannot pair a pod with
// the date of no wait. It never waits on the decision in flight, as View does not, and it copies
// the locator alone rather than the whole claim, since the daemon's pod-update sweep reads it of
// every claim it groups that records no process (internal/daemon's podUpdateGroups): publish
// stores a view built fresh and mutates no stored one.
func (m *Machine) AwaitsPod() (*runtime.Locator, time.Time) {
	view := m.view.Load()
	return cloneLocator(view.AwaitsPod), view.AwaitsPodSince
}

// RegisteredPods is the set of pods an agent of the claim registered a session in
// (Claim.RegisteredPods), as the machine last published it. The daemon's pod-update sweep reads it
// of every claim it groups (internal/daemon's reconcilePodUpdates), as it reads AwaitsPod, and for
// the same reasons it never waits on the decision in flight and copies the set alone.
func (m *Machine) RegisteredPods() RegisteredPods {
	return m.view.Load().RegisteredPods.clone()
}

// Deciding is the event the decision in flight handles (Handle), or nil when the machine decides
// nothing. It never waits on the decision.
func (m *Machine) Deciding() Event {
	m.decidingMu.Lock()
	defer m.decidingMu.Unlock()
	return m.deciding
}

// TurnsEnded is how many turns this machine has recorded the end of (turnEnded), whichever event
// ended them: the agent's own agent_end, or its answer to the sweep's question that it is no
// longer streaming (askTurnOver). The daemon reads it on both sides of a decision to tell whether
// that decision ended a turn, and posts the end to the issue's other claims (its wakeIssue,
// IssueTurnEnded): a phase task one of them holds for this turn may go now. It never waits on the
// decision in flight, and a count read after Handle returns is one the claim that decision
// published already carries, since the count moves inside the decision and the publish is that
// decision's last act (unlock).
func (m *Machine) TurnsEnded() uint64 { return m.turnsEnded.Load() }

// decide publishes ev as the event the decision now beginning handles (Deciding), and unlock
// clears it. The caller holds mu.
func (m *Machine) decide(ev Event) {
	m.decidingMu.Lock()
	defer m.decidingMu.Unlock()
	m.deciding = ev
}

// current is a copy of the claim as the machine holds it now, with what only memory holds. The
// caller holds mu. Each field it sets here is one StoredClaim clears, below.
func (m *Machine) current() Claim {
	c := copyClaim(m.claim)
	if m.held != nil {
		c.SuspensionHeld, c.SuspensionHeldBy, c.SuspensionHeldStep = true, m.held.By, m.held.StepSuspend
	}
	c.Compacting = m.compacting != nil
	c.ProcessGone = m.processGone
	c.AwaitsPod, c.AwaitsPodSince = nil, time.Time{}
	if awaited := m.awaitsPod; awaited != nil {
		c.AwaitsPod, c.AwaitsPodSince = cloneLocator(&awaited.pod), awaited.since
	}
	c.RegisteredPods = m.registeredPods.clone()
	return c
}

// StoredClaim is c in the form a claim write hands the store. A pending delivery has a table of
// its own, and the store holds none of the fields current overlays on the claim the machine
// reports: a suspension held for its turn (SuspensionHeld, SuspensionHeldBy, SuspensionHeldStep), a compaction in
// flight (Compacting), a process the runtime reported gone (ProcessGone), the pod a launch waits
// on and since when (AwaitsPod, AwaitsPodSince) and the pods an agent of the claim registered in
// (RegisteredPods). Only the
// machine holds them, in memory, and internal/store writes none of them, so the one statement
// below clears every one, and no stored claim, nor a claim compared with one, carries any of
// them. A field that current comes to overlay belongs in that statement too.
//
// No caller needs one of them on the claim it hands the store: the machine's own writes hand it
// the claim the machine holds, which carries none of them (stored); the boot's repair hands it a
// claim the store read back (internal/daemon's supervisor.restore); and a project pause's stop
// hands it the claim one of those writes built (internal/daemon's projectPause.stopTx). Call
// NormalizeClaim before this when c will also construct a machine.
func StoredClaim(c Claim) Claim {
	c.Pending, c.SuspensionHeld, c.SuspensionHeldBy, c.SuspensionHeldStep, c.Compacting, c.ProcessGone, c.AwaitsPod, c.AwaitsPodSince, c.RegisteredPods =
		nil, false, "", false, false, false, nil, time.Time{}, RegisteredPods{}
	return c
}

// publish makes the claim as the machine holds it now the one View reports, with the wake the
// pacing holds over it, if any: a fresh value each time, since the view is read without mu. The
// wake is published with its kind and its place (publishedView.place), and no moment: its moment
// is read from the pacer when the view is read (publishedView.due), since a let-out, a join, a
// mark or a leave elsewhere in the queues moves it, and each turn's jitter moves every place
// behind that turn, so a moment read at the publish would name a turn that has since moved. A
// launch the project pause's gate holds is no such wake: it has no moment to run and waits in no
// pacing (wake.pause), so it is published as none. Nor is a launch waiting for its issue pod's
// start (wake.park): it has no moment either, and the daemon's state does not show that wait
// (the start and load-end lines are its record). A launch held
// for its claim's failed launches (waitOutLaunchFailures) is published as a wake of its own kind,
// WakeLaunchHeld, with the moment the hold ends (publishedView.until), which nothing moves: it is
// the moment TimerRelaunch raises the launch again, and no estimate of the pacing's. The caller
// holds mu.
func (m *Machine) publish() {
	view := &publishedView{ClaimView: ClaimView{Claim: m.current(), Stopping: m.stopping, SendInFlight: m.send != nil}}
	if w := m.pacedWake(); w != nil {
		view.place, view.WakeWaiting = w.place, &WakeWaiting{Kind: w.kind}
	} else if m.waitsOutLaunchFailures() {
		view.until, view.WakeWaiting = m.relaunch.until, &WakeWaiting{Kind: WakeLaunchHeld}
	}
	m.view.Store(view)
}

// pacedWake is the wake this machine holds while it waits for the wake pacing, and nil for none.
// A launch the project pause's gate holds waits in no pacing (wake.pause), and one waiting for
// its issue pod's start has had its turn (wake.park). The caller holds mu.
func (m *Machine) pacedWake() *wake {
	if w := m.wake; w != nil && w.pause == 0 && w.park == nil {
		return w
	}
	return nil
}

// publishedView is the view publish stores: the claim's view, and for a wake the pacing holds, its
// kind (ClaimView.WakeWaiting, which holds no moment here) and its place, nil for a wake that
// holds none (wake.place); for a launch held for its claim's failed launches, the moment that hold
// ends (until), the zero time for every other view.
type publishedView struct {
	ClaimView
	place *wakepace.Place
	until time.Time
}

// due is the moment of the waiting wake this view names, read from the pacer now, and the zero
// time for a wake that holds no place. A place the pacer has let out since the publish is a wake
// about to run, not one that waits, so it is named at the moment it was let out until the
// decision that runs it publishes again. A launch held for its claim's failed launches holds no
// place and is named at the moment its hold ends.
func (p *publishedView) due() time.Time {
	if p.place == nil {
		return p.until
	}
	return p.place.Estimate()
}

// stoppingProcess marks the claim's process as being stopped for good, for View, until the runtime
// call that stops it returns; the end of the decision publishes what it left. A decision in which
// the store has refused a claim write publishes nothing of what it left (Machine.refusal), this
// mark included. The caller holds mu.
func (m *Machine) stoppingProcess() func() {
	m.stopping = true
	if m.refusal == nil {
		m.publish()
	}
	return func() { m.stopping = false }
}

// unlock ends a locked section that may have changed the claim: it builds the machine again over
// the claim's row where the store refused a claim write of the section (settleRefusal), first, so
// what follows reads the rebuilt claim; arms the end of the window after a refused claim write where
// a write of the section in that window left a write owed, after every let-go of the section
// (armWindowEnd); arms the bound of a confirmation in doubt that no send or prompt of the
// machine's own can settle, where the section left the claim ready or idle with a shim connected,
// reading the claim the rebuild built where there was one (armRestoredResult); holds the
// stale-plugin lane to its invariants — the credit this machine holds goes back unless a launch of
// the lane is still owed on it
// (laneLaunchOwed), and nothing of a relaunch's intent outlives the decision that raised it
// (endRefreshLane) — takes the start of a launch parked at its issue pod's gate out of the gate
// where the decision took that launch's wake off the machine (endPodPark), settles the session
// load of a process the decision left registered, or ends the load of one it left no longer
// booting, which gives its issue pod's start to the next role (endPodLoad), writes the drop line
// of a launch whose join was logged and which the decision took off the machine without running it
// (endLoggedWake), tells the daemon of a wait for the wake pacing that began or ended in the
// decision (tellWakeQueue), publishes the claim, says the machine decides nothing and that no
// section holds mu, then releases mu. While a read of the claim's row is owed after a refused
// claim write (Machine.rereadOwed), it publishes nothing: memory holds what that decision left, and
// the view stays the one published before it.
//
// Every decision of a machine ends here, which is what makes it the place those are kept: every
// locked section that can change the wake, the credit, the intent or the claim's process, or write
// the claim, ends in unlock, and a section that takes mu without it reads the claim or counts
// goroutines and changes none of them. The sections that defer it are Handle, which every event
// and every timer of this package comes through, ReleaseUncertainLaunch, markRound
// (PodUpdateTold), PublishUpdateAsk, StartedBy, EntryGiven, RetireStoppedTask, RetireLookTask,
// ReleaseNames, ReadProcess, ReviewHeadHolds, Retree, ForgetLaunchFailures, TakeReadmission and
// the refresh gate's reclaimCredit; each but Handle names itself as it takes mu (Machine.section),
// so a wake it drops names it as the cause (decisionCause). The sections that take mu without it
// are Claim, OnDurableState, Wait, compaction and the two goroutine tails in delivery.go and
// secrets.go. It is that rule a section added later has to keep, rather than this list of the
// sections there are now.
func (m *Machine) unlock() {
	if m.refusal != nil {
		m.settleRefusal(m.worker())
	}
	m.armWindowEnd()
	m.armRestoredResult()
	m.endRefreshLane()
	m.endPodPark()
	m.endPodLoad()
	m.endLoggedWake()
	m.tellWakeQueue()
	if m.rereadOwed == "" {
		m.publish()
	}
	m.decide(nil)
	m.section = ""
	m.mu.Unlock()
}

// OnDurableState installs the daemon callback for the durable transitions it acts on: ready,
// working and failed. Two of them are terminal for the workflow and one, working, is not: the
// daemon reads a turn starting to stamp a woken pod's first turn. The callback runs after the
// transition's claim write has succeeded, and a machine keeps one, so a daemon that observes
// more than one of them observes them in that one callback.
func (m *Machine) OnDurableState(callback func(Claim, ClaimState)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onDurableState = callback
}

// report hands the daemon one durable transition, with the claim copy that transition is of: the
// copy of the claim as the decision reporting now holds it (durableWrite), or the copy an owed
// report kept from the decision that owed it (makeOwedReports). Both go through here so that
// what a report is — a state and the claim it is true of — is spelled in one place, and so is
// the daemon that may have installed no callback at all.
func (m *Machine) report(c Claim, state ClaimState) {
	if m.onDurableState != nil {
		m.onDurableState(c, state)
	}
}

// durableWrite makes a decision's own write and reports the durable transition it wrote, in that
// one order: the report follows the write, and a write the store did not take reports nothing
// and owes the report instead, for whatever claim write lands next to make (oweDurableState,
// settleOwedWrite). Every decision that reports a durable transition goes through here — the
// turn that starts, the claim that is ready, the claim that failed — because the order is the
// point and the owing works only on the error of the write it belongs to: a fourth caller that
// wrote the three steps out itself and left the owing off would lose its report in silence,
// which is the fault the mark exists to end.
//
// write is the decision's own claim write: persist for most of them, and confirmCarrying for a
// turn start that confirms the delivery whose turn it is.
func (m *Machine) durableWrite(ctx context.Context, state ClaimState, write func(context.Context) error) error {
	if err := write(ctx); err != nil {
		m.oweDurableState(state)
		return err
	}
	m.report(copyClaim(m.claim), state)
	return nil
}

// turnStartedLine is the message a turn's start is logged under, at Info, on each of the four
// paths that put a claim in working. It is pinned as a constant because an operator and a
// production check read it whole: with turnEndedLine it is how what the daemon did between a
// turn's start and its end is read out of the log at all, and a message reworded or extended at
// a call site would answer that search with a part of the answer. What differs between the call
// sites belongs in the attributes (logTurn), never in the message.
const turnStartedLine = "supervise: a turn started"

// turnEndedLine is the close of that pair, at Info: the turn whose start the line above recorded
// is over. It is pinned for the same reason, and is not to be reworded or extended at its call
// site either — an operator counts the two against each other.
const turnEndedLine = "supervise: a turn ended"

// logTurn writes a turn line at Info — one of the two pinned above, or the start of a turn a busy
// answer recorded (busyTurnBegun) — with the claim's generation and, where the turn is a task's,
// that delivery. The claim is already an attribute of the machine's own logger, so no line
// repeats it, and a turn that is no task's carries no delivery key at all rather than an empty
// one.
func (m *Machine) logTurn(line, delivery string) {
	if delivery == "" {
		m.log.Info(line, "generation", m.claim.Generation)
		return
	}
	m.log.Info(line, "generation", m.claim.Generation, "delivery", delivery)
}

// startTurn records what this turn is the turn of and writes its start line, which is how the
// turn's end comes to name what its start named (Machine.turnsDelivery, endTurn), and dates the
// turn (Claim.LastTurnStart, whose doc names every path that starts one). Each of those paths
// goes through here, the three that name no delivery included, so a turn that is no task's
// overwrites the identity of the turn before it rather than leaving it standing for its end to
// read. The agent_start of a turn a busy answer recorded goes through busyTurnBegun instead:
// recordBusyTurn already wrote that turn's start line, and the start names the task it confirms
// in a line of its own, so one start line and one end line still bracket the turn.
//
// The identity is carried from the start because no reading of the claim can answer it at the
// end: a pending delivery that is confirmed is the running turn's in one case and a finished
// turn's leftover in the other. The second is the window turnEnded's own resultPending branch
// leaves — a turn of the task's ends before Oh My Pi says which turn the prompt's was, so settle
// retires nothing and the task stays confirmed in the worker's hands — and a turn of the agent's
// own starting in that window is no task's, so its start line names no delivery while a claim
// read at its end would name that task and a reader would count the task's turn twice.
//
// A turn under a compaction writes its end line at its end (turnEnded).
//
// Since every path into a turn comes through here, so does the restart of the bound of a
// confirmation in doubt that no send or prompt of the machine's own can settle (restoredDoubt.due,
// TimerRestoredResult): the turn may be the task's prompt's — a late acknowledgement's, or one the
// agent is found in at the bound (restoredResultDue) — whose result follows that turn's own end, so
// the bound is disarmed and its due forgotten, and the first decision that leaves the claim ready
// or idle again arms it afresh (armRestoredResult). A compaction is no turn, and leaves it as it is.
func (m *Machine) startTurn(delivery string) {
	m.claim.LastTurnStart = m.deps.Clock.Now()
	m.turnsDelivery = delivery
	m.logTurn(turnStartedLine, delivery)
	m.restoredDoubt.due = time.Time{}
	m.disarm(TimerRestoredResult)
}

// endTurn writes the turn's end line, naming what its own start line named, and forgets the turn
// with it, so nothing of a turn that is over is left for the next turn's end to read. A turn this
// daemon never saw begin — a restart mid-turn, or a turn a busy answer recorded whose own start
// was never read — holds no identity here, and its end line names no delivery rather than the
// claim's pending task, which is the safe answer for a turn nobody can say the task of.
func (m *Machine) endTurn() {
	m.logTurn(turnEndedLine, m.turnsDelivery)
	m.turnsDelivery = ""
}

// Wait blocks until every send the machine started has had its outcome handled — what a daemon
// waits for before closing the store the outcome is written to.
func (m *Machine) Wait() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for m.goroutines > 0 {
		m.idle.Wait()
	}
}

// fence applies the checks an event carries the fields for: the incarnation an observation is
// about, the generation of a hello or an answer or a prompt outcome or a request, the session a
// request comes from, the delivery a turn or a refusal or a timer names, and the arming a timer
// came from. It reports whether the event goes on to the table.
//
// A hello and a registration are the two events that move a launch on (helloed, register), and a
// live claim past launching records its process. So neither reaches the table while the claim is
// a launch that records none (launchRecordsNoProcess): a hello is dropped, and a registration is
// refused. The process that sent it is not the claim's: its launch was cut short by the daemon's
// stop, which the next boot launches again once its orphan reconciliation has reaped every process
// no claim records, or it is the process a relaunch waiting at the probe interval let go
// (relaunchLater) or a wake waiting its turn in the pacing let go (reserveWake), which that
// relaunch and that wake each wait out.
func (m *Machine) fence(ctx context.Context, ev Event) (bool, error) {
	pending := m.claim.Pending
	switch ev := ev.(type) {
	case RuntimeObservation:
		held := ""
		if m.claim.Locator != nil {
			held = m.claim.Locator.Incarnation
		}
		if got := ev.Observation.Locator.Incarnation; held == "" || got != held {
			m.dropStale("RuntimeObservation", "incarnation", got, held)
			return false, nil
		}
	case StreamHello:
		if ev.Generation != m.claim.Generation {
			m.dropStale("StreamHello", "generation", fmt.Sprint(ev.Generation), fmt.Sprint(m.claim.Generation))
			return false, nil
		}
		if m.launchRecordsNoProcess() {
			m.dropStale("StreamHello", "process", fmt.Sprint(ev.Generation), "none")
			return false, nil
		}
	case StreamAnswered:
		// A registration reaches the machine on its HTTP request, and the operator's suspend and
		// resume on theirs, not behind the stream's queue. So an answer of a launch whose session
		// the claim has left can arrive after a fresh session registered, and would name a model
		// that never served that session; and an answer of an earlier launch of the claim's own
		// session can arrive after a resume moved the generation on, and is that session's answer
		// all the same (sessionFrom).
		if ev.Generation < m.sessionFrom || ev.Generation > m.claim.Generation {
			m.dropStale("StreamAnswered", "generation", fmt.Sprint(ev.Generation),
				fmt.Sprintf("%d..%d", m.sessionFrom, m.claim.Generation))
			return false, nil
		}
	case StreamTurnStart:
		if ev.DeliveryID != "" && (pending == nil || pending.ID != ev.DeliveryID) {
			m.dropStale("StreamTurnStart", "delivery", ev.DeliveryID, pendingID(pending))
			return false, nil
		}
	case StreamPromptResult:
		// The result of a prompt for a delivery the claim no longer holds — retired, or taken back
		// under a new id — answers a question nothing is still asking. A prompt of the pending task
		// still outstanding is the one exception: the wait for its turn took the task back under a
		// new id, or a later send's busy answer did, and the turn the prompt ran is the task's all
		// the same, since a session's next turn after an admission is that prompt's
		// (Machine.outstanding). A death's take-back replaces the prompt the agent was running and
		// ends the wait for its result (interrupted), so that prompt's result is stale even where a
		// read later finds the process running over the death: the task goes again to that process
		// behind the sentence of a task sent again, with no provider-error note or retry for the
		// replaced prompt, and behind an earlier launch's end that still tells, one whose telling
		// by the replaced prompt's confirmation the take-back undid among them (Delivery.message,
		// EndedWork.SentAgain, interrupted).
		if pending == nil || (pending.ID != ev.DeliveryID && !m.outstandingPrompt(ev.DeliveryID)) {
			m.dropStale("StreamPromptResult", "delivery", ev.DeliveryID, pendingID(pending))
			return false, nil
		}
	case StreamLateRefusal:
		// A refusal naming the prompt that set the mark always reaches the table. One naming the
		// pending id, or a prompt of the pending task still outstanding, does when its connection
		// sent that prompt, or when it takes back a task a turn not its own confirmed
		// (takesBackConfirmed): a replayed refusal answers an earlier send, and the pending id may be
		// the one its connection re-sent.
		named := pending != nil && pending.MarkedBy == ev.DeliveryID
		pendingNamed := pending != nil && (pending.ID == ev.DeliveryID || m.outstandingPrompt(ev.DeliveryID)) && !ev.Replayed
		if pending == nil || !(named || pendingNamed || m.takesBackConfirmed(ev)) {
			m.dropStale("StreamLateRefusal", "delivery", ev.DeliveryID, pendingID(pending))
			return false, nil
		}
	case PromptAcked:
		return m.fenceOutcome(ctx, "PromptAcked", ev.Generation, ev.DeliveryID, ev.Started)
	case PromptRefused:
		return m.fenceOutcome(ctx, "PromptRefused", ev.Generation, ev.DeliveryID, ev.Started)
	case Timer:
		a, ok := m.timers[ev.Kind]
		if !ok || a.seq != ev.Seq || ev.Generation != m.claim.Generation || a.deliveryID != ev.DeliveryID ||
			(timesADelivery(ev.Kind) && pendingID(pending) != ev.DeliveryID) {
			m.dropStale("Timer", "timer", fmt.Sprintf("%s#%d", ev.Kind, ev.Seq), fmt.Sprintf("%s#%d", ev.Kind, a.seq))
			return false, nil
		}
		delete(m.timers, ev.Kind)
	case RequestRegister:
		// A registration as another session than the claim records is refused (fenceRequest),
		// and stays refused: its process is not the claim's agent. Where that process is one an
		// earlier release started for a claim that records a session and no file, the refusal
		// also marks the claim so the process's end is charged nothing (markRollEdge).
		if pass, err := m.fenceRequest("register", ev.Generation, ev.Session); !pass {
			if errors.Is(err, claim.SameAgentRefusal) {
				m.markRollEdge(ev)
			}
			return false, err
		}
		if m.launchRecordsNoProcess() {
			m.log.Warn("supervise: refused a registration: the launch at its generation records no process",
				"generation", ev.Generation, "session", ev.Session)
			return false, &RefusedError{State: m.claim.State, Request: "register", Reason: "the launch records no process"}
		}
		return true, nil
	case RequestReady:
		return m.fenceRequest("ready", ev.Generation, ev.Session)
	case RequestExit:
		return m.fenceRequest("exit", ev.Generation, ev.Session)
	case PodUpdateSignalled:
		// The worker's answer ends a round, and a round ending deletes a disk: a process of a
		// superseded generation, or of another session, must never be what says the work is
		// pushed.
		return m.fenceRequest("ready_for_update", ev.Generation, ev.Session)
	case CompactEnded:
		// The end of a compaction the claim no longer owns decides nothing, and it is answered
		// rather than dropped: Machine.Compact reads what became of the compaction from this one
		// answer, which is the only one made under the lock the claim moves behind.
		if !m.ownsCompaction(ev.Generation) {
			// The end of the compaction a gone verdict dropped is kept on it, for a verdict that
			// finds the process running after all to give the claim back with
			// (compacting.ended, returnDroppedCompaction).
			if lost := m.lostCompaction; lost != nil && lost.generation == ev.Generation {
				ended := ev
				lost.ended = &ended
			}
			m.log.Warn("supervise: the compaction's end reached a claim that no longer holds it; the claim was not given back and sent nothing",
				"generation", ev.Generation, "claimGeneration", m.claim.Generation, "state", m.claim.State)
			return false, ErrCompactProcessGone
		}
	}
	return true, nil
}

// timesADelivery is whether a timer of kind waits on one delivery rather than on the claim or
// its process: the wait for an outstanding prompt's turn, the ladder's wait a provider error arms
// (providererror.go), the grace deadline of a hold on a phase task's adoption
// (armAdoptionRetry), and the bound of a confirmation in doubt (armRestoredResult). Each is fenced
// on the claim's pending delivery as well as on the id the arming recorded, so one that fires
// after the task it was armed for was replaced, or taken back under a new id, decides nothing
// about the task that replaced it.
func timesADelivery(kind TimerKind) bool {
	switch kind {
	case TimerTurn, TimerPromptRetry, TimerAdoptionRetry, TimerRestoredResult:
		return true
	default:
		return false
	}
}

// fenceOutcome is the fence on a prompt's outcome. The send it belongs to is over either way; an
// outcome for a delivery or a generation the claim has moved past records nothing — and when it
// was the machine's own send that finished late, the delivery that replaced it may go now, if the
// claim is one sendPending sends to. The acknowledgement of a send whose busy answer arrived first
// is one of those: that answer took the task back under a new id (takeBackPending), so the
// acknowledgement adds no prompt to the ones the task waits on a result for (Machine.outstanding),
// and the same answer recorded the claim working (recordBusyTurn), so nothing goes from here into
// the turn it named: the task waits for that turn's end. So is the outcome of a send that an
// answer read first has made moot (sending.resulted): its own prompt's result, a result reporting
// a turn of an earlier prompt of the task, or its own prompt's refusal after the acknowledgement
// (lateRefused). A result that ran a turn settled the task where its turn was over
// (promptResulted), so an acknowledgement after it would wait on a result that has come already,
// and with the task held, nothing would retire it; an answer that ran none took the task back
// under a new id, which may go from here.
//
// The outcome of a send this machine no longer holds is moot the same way where it names the
// pending delivery and that delivery holds its result (Delivery.Ran): a send that a rebuild from
// the store forgot (giveBackHeld) after its task's clean result was stored, or that a let-go
// forgot (letGo) after that result came. Its acknowledgement would add a wait for a result that
// came already (takeAck), so the turn's end would retire nothing, and its refusal would take back
// a confirmation the result backs (refused), so the task would go out a second time; so it is
// dropped as stale (dropStale), and the turn's end retires the task as the result left it. For the
// machine's own send the mark adds nothing: the result that stored it marked that send answered
// (sending.resulted). The mark counts only on a confirmed delivery, the only one promptResulted
// marks, so a mark that a release older than the column left standing on a later delivery of the
// claim (docs/kubernetes.md) never drops the acknowledgement whose copy clears it (copyTurnNews,
// Delivery.credit).
//
// An outcome that passes keeps what its send's start of the working copy answered (keepStarted),
// whatever outcome: the working copy moved whether or not the prompt went.
func (m *Machine) fenceOutcome(ctx context.Context, event string, generation uint64, deliveryID string, started *runtime.StartedAt) (bool, error) {
	own := m.send != nil && m.send.id == deliveryID && m.send.generation == generation
	resulted := own && m.send.resulted
	if own {
		m.send = nil
	}
	p := m.claim.Pending
	ran := p != nil && p.ID == deliveryID && !p.ConfirmedAt.IsZero() && p.Ran
	if !resulted && !ran && generation == m.claim.Generation && pendingID(p) == deliveryID {
		m.keepStarted(started)
		return true, nil
	}
	if own {
		m.helloDuringSend = false
		return false, m.sendPending(ctx)
	}
	switch {
	case generation != m.claim.Generation:
		m.dropStale(event, "generation", fmt.Sprint(generation), fmt.Sprint(m.claim.Generation))
	case ran:
		m.dropStale(event, "result", deliveryID, "ran")
	default:
		m.dropStale(event, "delivery", deliveryID, pendingID(p))
	}
	return false, nil
}

// keepStarted keeps on the pending delivery what the runtime answered when the send whose outcome
// passed the fence started the working copy at the issue's branch (Delivery.StartAt), so a later
// send of the task moves nothing again and still says what moved (Delivery.message). It reaches the
// store with the outcome's own write of the delivery, or with settle's (unsaved). An answer is kept
// once: a start already answered keeps its first answer, which is the one that moved.
func (m *Machine) keepStarted(started *runtime.StartedAt) {
	p := m.claim.Pending
	if started == nil || p == nil || !p.StartAt.owed() {
		return
	}
	answer := *started
	p.StartAt.Started = &answer
	m.unsaved = true
}

// fenceRequest is the fence on an agent's own request: it must come from the claim's current
// generation, and — once the claim has recorded a session — from that session (HoldsSession,
// claim.SameAgentRefusal, which the API answers 409). That holds for a claim that records a
// session and no file as well: every launch of it resumes the session by its id, or forgets the
// session before it spawns a fresh agent (start), so a process that registers as another session
// is never that session's agent. A refused registration's plugin exits on the 409, and the end of
// its process is charged as the end of any process that never registered is (died,
// registrationDeadline), except the two ends that name an outcome the policy charges nothing
// (endOutcome).
func (m *Machine) fenceRequest(request string, generation uint64, session string) (bool, error) {
	if generation != m.claim.Generation {
		return false, fmt.Errorf("%s for %s at generation %d, the claim is at %d: %w",
			request, m.claim.Token, generation, m.claim.Generation, claim.StaleGeneration)
	}
	if m.claim.Session != "" && !m.claim.HoldsSession(session) {
		return false, fmt.Errorf("%s for %s as session %q, the claim resumes %q: %w",
			request, m.claim.Token, session, m.claim.Session, claim.SameAgentRefusal)
	}
	return true, nil
}

// markRollEdge is the roll edge of dispatch://INFRA-4108 R1, for a registration the fence refused
// as another session than the claim records (claim.SameAgentRefusal). Where the claim records a
// session and no file, and the registration's plugin speaks an older contract than the daemon's,
// the registering process is one an earlier release started: this release raised the contract,
// and starts no fresh agent for a claim that still records its session. At the deploy such a
// claim can run a fresh agent the earlier release spawned and carry the launch failures its loop
// charged, so the refusal marks the claim's generation (refusedEarlierRelease) and the end of
// that process names an outcome the policy charges nothing (endOutcome); the 409 stands. A
// refusal at the generation of a start that had Oh My Pi resume the session by its id
// (Claim.AgentResumeGeneration) is no roll edge: that process is this release's own start, and
// its end is the uncharged end of that start. Every other refusal is marked nothing and keeps its
// charge: a process of this release adopted at a restart registers at the daemon's own contract,
// and so does this release's resume by the id through the pod's launcher; a daemon that knows no
// contract of its own (Deps.PluginContract 0) marks nothing. The mark writes the one line a
// production check reads for the roll edge, once for the generation: that check reads it because
// no launched line of this daemon run comes before such a refusal.
func (m *Machine) markRollEdge(ev RequestRegister) {
	if m.claim.SessionFile != "" || m.deps.PluginContract <= 0 || ev.PluginContract >= m.deps.PluginContract ||
		m.claim.Generation == m.claim.AgentResumeGeneration || m.refusedEarlierRelease == m.claim.Generation {
		return
	}
	m.refusedEarlierRelease = m.claim.Generation
	m.log.Warn("supervise: refused the registration of a process an earlier release started for a claim with a session and no file; its end is charged nothing",
		"session", m.claim.Session, "registeringSession", ev.Session, "pluginContract", ev.PluginContract,
		"daemonContract", m.deps.PluginContract, "generation", m.claim.Generation)
}

// launchRecordsNoProcess is whether the claim is launching with no process recorded: a launch
// written launching before it starts (launchAfter) and cut short, a relaunch waiting at the probe
// interval (relaunchLater), or a wake the pacing parked there until its turn (reserveWake). Every
// other live state records its process.
func (m *Machine) launchRecordsNoProcess() bool {
	return m.claim.State == StateLaunching && m.claim.Locator == nil
}

// dropStale logs a stale event the first time it is seen. The sweep observes every thirty seconds
// and a shim replays its backlog on every reconnect, so the same stale fact arrives again and
// again; the operator needs it once.
func (m *Machine) dropStale(event, fence, got, held string) {
	seen := event + "/" + fence + "/" + got
	if m.stale[seen] {
		return
	}
	m.stale[seen] = true
	m.log.Warn("supervise: dropped a stale event", "event", event, "fence", fence, "got", got, "held", held)
}

// launch starts a process for the claim at a new generation with a new boot token: the same
// agent resumed from its session file when the claim has one, or, for an Oh My Pi claim, from its
// session id when the claim records a session and no file (start, resumeByID) — after the process
// the claim last ran is gone — and a fresh spawn when it records no session. A Claude Code claim
// that records a session and no file forgets the session and spawns a fresh agent in the same try
// (start, startFresh). A process the claim still records is let go first, so it is the one waited
// out. The boot token's hash is persisted before the process starts, so the shim's first hello
// resolves. A launch the runtime or the spec refuses is a launch
// failure and is tried again after the backoff (backOff), waiting out the same process, until the
// budget runs out; only a start that succeeds forgets it. A system prompt past the start frame
// (runtime.PromptTooLarge, promptRefused) is no launch failure: the claim fails at once, charged
// nothing, and a start the session store could not answer is charged nothing and tried again
// (startWaitsForStore), as is one the runtime refused for want of its pod's update round
// (startWaitsForPodRound). A launch that fails stops the process it
// let go (stopPrevious), whichever step failed. A launch the tree lifecycle refuses (checkLaunch)
// starts nothing and is charged nothing (relaunchRefused), and so is one whose context ended under
// it — the daemon's stop. A runtime waits out a cluster that answers a launch's requests overloaded
// inside the launch's own deadline, so what reaches here failed the launch. This launch waits its
// turn in the wake pacing first (reserveWake), the project controller's claim excepted: it is the
// recovery path, which no request raises, so there is no request here to let one through. A
// launch a request raised that the pacing lets through goes by launchAfter (revive).
//
// cause is why the process the claim still records is let go, which the let-go records with
// what that process ended (letGo, recordEnd); noEnd for a launch that lets none go.
func (m *Machine) launch(ctx context.Context, cause string) error {
	return m.launchAfter(ctx, false, false, false, nil, cause)
}

// launchAfter is launch, whose first try waits the backoff when charged: the launch follows a
// launch failure charged just before it (relaunchAfterFailure). exempt is whether the request
// that raised it is one the wake pacing never makes wait (exemptWake), and so also whether the
// launch keeps the project controller's session older than its age (replaceAgedSession,
// dispatch://INFRA-2045 R3); every other path into a launch is paced, and the gate sits here,
// between the lifecycle check and letGo, because a launch the tree lifecycle refuses charges no
// budget and so takes no token either, while a launch that waits its turn keeps the process it
// still runs until that turn comes.
//
// Which lane the wake it reserves waits under is no part of what this path says: it is every
// launch's, raised by a death, a resume, a retry, a repoint or the stale-plugin lane alike, so
// the gate reads the lane off the intent that lane leaves on the machine rather than being told
// one here (reserveWake, pluginIntent, markPluginRelaunch).
//
// Which retries pass this gate again, and which do not. The gate is taken once for the launch
// that gets as far as the runtime: the loop's own retry of a start the runtime refused re-enters
// launchTries, the grant of a start its issue pod's gate held runs the launch on there
// (podStartDue), and the turn the wake waited for re-enters launchNow, and none of them takes a
// second place. Two retries do re-enter here, and so take a place again: a launch whose write of
// StateLaunching failed or whose hold of the session the store did not answer (relaunchAtProbe,
// from launchTries), and a launch the lifecycle check could not answer, from here or from the
// wake's own turn (relaunchRefused, wake.again). Both are kept paced because both are rare — the
// store answers every other launch, and one that does not has just failed a write this daemon
// makes before every process it starts, so a daemon meeting them often is a daemon whose store is
// down, where a turn spent waiting is the least of it — and because each is a fresh launch from
// the top: it rechecks the tree lifecycle, as every launch of this package does, and a retry that
// skipped the gate would launch outside the pace the operator set while the queue behind it still
// waited. A retry of a launch of the stale-plugin lane takes its place under the lane's kind with
// the refresh credit that launch was admitted on, which the machine kept through the retry's
// wait, and asks the refresh gate for no second one (relaunchLater, laneLaunchOwed).
//
// Every try runs on a context of the machine's own (startable), which a suspension cancels: a
// start under Kubernetes waits minutes on a pod, and an operator suspending the claim meanwhile
// waited all of that before its request was even looked at. A cancelled start is charged nothing,
// as a start the daemon's stop cut short is, and the cause of every start that did fail is kept on
// the claim (Claim.LastStartFailure) for whoever asks why it is not running.
//
// cause is launch's: why the process the claim still records is let go. It travels with the
// launch to wherever it runs — here, or at the turn of the wake the gate parks it on, which is
// when a process the park left running is let go and what it ended is read (launchNow, letGo).
//
// requested is whether a request raised this launch — a task, a message, an operator's spawn,
// resume or retry, every launch revive makes — which the pod's start gate puts first among the
// starts waiting in the pod (podQueue.next). It travels with the launch as cause does, captured
// in the work the wake gate may run at its turn, never on the machine, where another launch
// could read it. A retry raised anew from the top — the lifecycle check's (again) and every one
// relaunchLater arms — is a request's no longer, and passes false.
//
// place is the place the caller already took for this launch in the wake pacing, nil for every
// launch that took none, which the gate decides by the rule RequestSpawn.Place states. Only the
// gate reads it, and no field of the machine holds it; a retry raised anew from the top takes a
// place afresh, passing nil.
//
// The launch is of the claim's start (Claim.Start). A request judges its own start under this
// lock before revive (startHolds), and the judge here reads the claim's start only over a claim a
// launch left waiting with no process (startLeftWhileParked), so a request's launch is judged here
// only where its claim is a launch the boot released (Claim.ReleasedLaunch): the boot's relaunch,
// which its request does not judge (RequestSpawn.Unfinished), and a workflow start's spawn of such
// a claim, whose start is then read twice under this one lock. A launch that waited is judged
// again where its wait ends: at the end of a park — the pacing's turn, the pod gate's grant, the
// pause's let-out (runWake, podStartDue) — after a try that failed, before the next
// (launchTries), and here, where a retry relaunchLater armed comes back over a claim left
// launching with no process (the probe interval's, the session store's, the pod round's, the
// lifecycle check's, a failed read's, a rebuild's, the hour of its failed launches').
//
// A claim whose launches failed launch_failure_limit times within the hour is held here, past the
// two checks above and before the wake gate, so the launch takes no turn of the pacing and is
// raised again once the oldest of those failures is an hour old (launchFailuresFull,
// waitOutLaunchFailures). Every launch reaches it — a death's relaunch,
// a retry the workflow made of a failed claim, a rule's resume, the boot's spawn — so no road
// around the budget's own failure launches such a claim inside that hour.
func (m *Machine) launchAfter(ctx context.Context, charged, exempt, requested bool, place *wakepace.Place, cause string) error {
	again := func(ctx context.Context) error { return m.launchAfter(ctx, charged, exempt, false, nil, cause) }
	if err := m.checkLaunch(ctx); err != nil {
		return m.relaunchRefused(ctx, m.pluginRelaunch.waitsUnder(), again, err)
	}
	if left, err := m.startLeftWhileParked(ctx, m.pluginRelaunch.waitsUnder(), again); left {
		return err
	}
	if until, full := m.launchFailuresFull(); full {
		return m.waitOutLaunchFailures(ctx, until, cause, charged, exempt)
	}
	return m.reserveWake(ctx, exempt, place, func(ctx context.Context) error {
		return m.launchNow(ctx, charged, exempt, requested, cause)
	}, again)
}

// startLeftWhileParked is the one rule a start that waited keeps where its wait ends: a claim
// with no process that a launch left waiting — written launching, the state every park and every
// armed retry leaves it in (waitOnMachine, askPod, pauseGate, relaunchLater), or a launch the
// previous daemon left, which the boot released to queued (Claim.ReleasedLaunch) — whose start's
// work its issue has left since (Claim.Start) starts no process (startLeft), unless the claim
// holds a task of work its issue still holds (pendingWorkHolds). The outbox delivers a newer
// start's task to a claim it finds launching (deliverLater), so a move that sends the role back to
// work while its launch waits — a tester's return to implementing over the promotion's start that
// brought the implementer back — leaves that task on the claim, and the launch goes on for it: its
// process is sent the task at its ready (sendPending), where suspending the claim would retire it
// unsent (settle). The claim keeps its start unchanged, so the end of a later wait of the same
// launch judges the two again in the same order.
//
// It answers whether the launch ends here, and what ending it answered: the start left (startLeft),
// or a read failed — the start's or the held task's — which is logged as that read's and which
// startReadFailed tries again with again, armed under kind, the kind the launch waits under
// (pluginIntent.waitsUnder), as the lifecycle recheck beside it arms its retry. A claim that still
// records its process, or that no launch left waiting, was judged by the decision that raised its
// launch and is judged by nothing here, and so is a claim whose Start is the zero StartWork.
func (m *Machine) startLeftWhileParked(ctx context.Context, kind WakeKind, again func(context.Context) error) (bool, error) {
	if m.claim.Locator != nil || (m.claim.State != StateLaunching && !m.claim.ReleasedLaunch()) {
		return false, nil
	}
	start := m.claim.Start
	switch err := m.startHolds(ctx, start); {
	case err == nil:
		return false, nil
	case errors.Is(err, ErrStartLeft):
		holds, read := m.pendingWorkHolds(ctx)
		if read != nil {
			return true, m.startReadFailed(ctx, kind, again, "supervise: the read of whether the task the claim holds is still its work failed, where the launch it waited for is of work its issue has left; trying the launch again at the probe interval", start, read)
		}
		if holds {
			p := m.claim.Pending
			m.log.Info("supervise: the launch this start waited for is of work its issue has left, but the claim holds a task of work its issue still holds; the launch goes on for that task",
				"error", err, "delivery", p.ID, "phase", string(p.Phase), "generation", p.Generation)
			return false, nil
		}
		return true, m.startLeft(ctx, err)
	default:
		return true, m.startReadFailed(ctx, kind, again, "supervise: the read of the phase of the start this launch waited for failed; trying the launch again at the probe interval", start, err)
	}
}

// startReadFailed ends a launch whose judge could not read the issue's record (startLeftWhileParked)
// as relaunchRefused ends one the lifecycle recheck could not make, with the read's own line, which
// names the start's work, so an operator reads the read's failure rather than a lifecycle check's,
// and tries the launch again at the probe interval, under kind (retryLaunchAtProbe).
func (m *Machine) startReadFailed(ctx context.Context, kind WakeKind, again func(context.Context) error, line string, start StartWork, err error) error {
	m.log.Warn(line, "phase", string(start.Phase), "generation", start.Generation, "error", err)
	return m.retryLaunchAtProbe(ctx, kind, again, err)
}

// pendingWorkHolds is whether the claim holds a task its launch may go on for although the start
// the launch waited for is of work its issue has left (startLeftWhileParked): a task that hands
// the claim work (HoldsWork; a task of news alone hands none), that no turn has taken, and that
// its send would deliver rather than drop (pendingDrop, the drops sendPending makes). A launch that
// went on for a task its send then drops would start a process for work that is gone. An
// operator's own task, which no drop names, holds. A claim that holds no such task answers false.
// The error is a drop's read.
func (m *Machine) pendingWorkHolds(ctx context.Context) (bool, error) {
	p := m.claim.Pending
	if !HoldsWork(p) || !p.ConfirmedAt.IsZero() {
		return false, nil
	}
	drop, err := m.pendingDrop(ctx, *p)
	return err == nil && drop == keepsTask, err
}

// startLeft ends a start's launch that waited and whose work the issue left during the wait, over
// a claim that holds no task of work its issue still holds (startLeftWhileParked): the claim
// records no process, so none is stopped, and it is suspended for the daemon, its session kept,
// the end a launch the tree's lifecycle refuses over a claim with no process takes too
// (relaunchRefused), and its start's work, now done with, is cleared. Whatever task of a phase the
// claim holds then — the one the start handed it, or one queued during the wait that hands no
// work its issue still holds — is retired unsent with the suspension (settle), and the start of
// the role's next work resumes the claim by rule.
//
// It answers err, the judge's ErrStartLeft, with whatever the suspension's write answered. The
// decision that raised the launch may be the start's own request, a spawn whose first try failed
// and whose next is judged (launchTries), or the boot's relaunch: each answers its caller the
// start left, as a request judged left before anything changed does, so the start's runner starts
// no process and finishes its row once the claim has taken any re-admission the row carries
// (Machine.TakeReadmission), which can end a hold, rather than delivering a task that would resume
// the claim (the outbox, internal/daemon's launchUnfinished). A timer's decision logs it as no
// fault (fire).
func (m *Machine) startLeft(ctx context.Context, err error) error {
	m.log.Info("supervise: the launch this start waited for is of work its issue has left; suspending the claim with no process started", "error", err)
	m.claim.Start = StartWork{}
	m.claim.endSignOffMark()
	return errors.Join(err, m.suspended(ctx, SuspendedByDaemon, nil, stopOwed))
}

// launchNow is launchAfter past its lifecycle check and its wake gate: the launch itself, and the
// one entry the wake's own turn re-enters by (wakeNow), which is what keeps that turn from taking
// a second place in the pacing. Each try (launchTries) is written launching, at its generation
// and with every charge so far, before its backoff waits. A try whose write fails has started
// nothing and is tried again at the probe interval (relaunchLater), the process it let go stopped
// where the failure is owed: by then the claim records no process, so nothing else would launch it
// before a restart. One the daemon's stop cut short is left to the next boot, as a start it cut
// short is. A try whose write the store refuses stops nothing and arms nothing: the claim is built
// again over its row (settleRefusal), which records the process this launch would have replaced.
//
// This is where a stale-plugin relaunch marks its claim (commitPluginRelaunch): the process the
// relaunch replaces is let go here and the mark is written with the launch itself, so
// PluginRelaunchFor names a relaunch whose launch was recorded and reaches the store with the
// write that records it, before the runtime starts the process. A relaunch abandoned anywhere
// before this line — refused by the lifecycle recheck, cut off by a take-back the store refused,
// ended in a suspension, or dropped with the wake a second launch replaced — never reaches it
// and marks nothing (relaunchMarked, runWake). A try whose own write fails keeps the mark it
// has already written in memory, which the retry's write then stores (relaunchLater), and the
// intent that mark came from goes back on the machine where that retry runs, so the relaunch it
// raises waits under the lane's own kind rather than under the launch kind every other launch
// takes — the restoration a refused turn's retry takes, from the same wrapper (retryHolding,
// runWake, reserveWake, dispatch://INFRA-2712 R4). The retry is recorded under that same kind,
// so the machine keeps the refresh credit the launch was admitted on while the retry waits
// (relaunchAtProbe, laneLaunchOwed).
//
// It is also where the process a relaunch replaces is let go, for cause, and what that process
// ended is recorded before the first try's write moves the generation and clears the process's
// activity report (letGo, recordEnd, the store's putClaim). What the let-go does outside the
// machine — the revocation of the process's enrollment and the stop of its session's registration
// — waits for that write: it is made once the write lands or fails owed, and not at all where the
// store refuses it (awaitRecord, recorded). The retries this launch arms — a failed write's here,
// a session store's that could not answer (startWaitsForStore), a pod round's
// (startWaitsForPodRound) — launch a claim that records no process any more, so they pass noEnd.
//
// Each try of a claim of an issue pod asks the pod's start gate right before it asks the runtime
// for its process, so no role's process starts while another role of the pod starts or loads its
// session (askPod, PodStarts, dispatch://INFRA-5297). requested is launchAfter's, and is what the
// gate's order reads of the try. A try the gate cannot grant at once stops the process this launch
// let go, parks on the machine, and this decision ends; the grant runs the rest of the launch from
// that try's start (askPod, podStartDue, launchTries). A parked try of a launch of the
// stale-plugin lane keeps the refresh credit that launch was admitted on through the park
// (heldTryWake, laneLaunchOwed).
func (m *Machine) launchNow(ctx context.Context, charged, exempt, requested bool, cause string) error {
	// The intent is read before it is committed rather than taken, because committing takes it
	// off the machine (commitPluginRelaunch, takePluginRelaunch) and the retry a failed write
	// arms must put that same one back where it runs. Reading it without taking it is what the
	// wake gate does for the kind it reads off it (reserveWake).
	intent := m.pluginRelaunch
	m.commitPluginRelaunch()
	// Read before letGo clears it: this launch may be the retry of a wait for a pod's round, whose
	// next refusal is the same wait and logs nothing more (startWaitsForPodRound). The pod that
	// wait is for stays the one the claim waits on through this launch's try, which is what the
	// update round reads of a claim that records no process (Claim.AwaitsPod): a sweep that reads
	// the claim while the try runs finds the pod, and the try's outcome settles it below.
	waiting, awaits := m.podRoundWaiting, m.awaitsPod
	m.awaitRecord(m.letGo(ctx, cause))
	m.awaitsPod = awaits
	// The roll edge's mark names the process an earlier release started, which this launch has
	// let go; the process the launch starts is this release's own (refusedEarlierRelease).
	m.refusedEarlierRelease = 0
	// The launch that follows the controller session's second end in a row starts a fresh
	// session, and so does a daemon-driven relaunch of a session older than its age, once the
	// process it replaces is let go and what that process ended recorded (replaceEndedSession,
	// replaceAgedSession, dispatch://INFRA-2045 R1 and R3). R3 is not asked where R1 applied,
	// forgotten or refused, so one launch asks mayForget once: a refused R1 resumes the session.
	if !m.replaceEndedSession(ctx) {
		m.replaceAgedSession(ctx, exempt)
	}
	return m.launchTries(ctx, launchTry{intent: intent, charged: charged, exempt: exempt, requested: requested, waiting: waiting}, nil)
}

// launchTry is what every try of one launch reads, and what a try parked at its issue pod's gate
// carries to its grant (askPod): the intent of the stale-plugin relaunch the launch is, for the
// retries it may arm (relaunchAtProbe); whether its next try waits the backoff (charged); whether
// the request that raised it is one the wake pacing lets through, which also keeps the controller's
// aged session (exempt, replaceAgedSession); whether a request raised it at all, which the pod's
// gate reads (requested); and whether the launch retries a wait for its pod's update round that is
// logged already, which a charged failure ends (startWaitsForPodRound, waiting).
type launchTry struct {
	intent                              *pluginIntent
	charged, exempt, requested, waiting bool
}

// podGrant is a try the pod's gate granted after it parked (podStartDue): the boot token its
// claim was written with, and the hold of the pod it was granted.
type podGrant struct {
	token string
	hold  *podHold
}

// launchTries is the tries of one launch, from its first (launchNow), or from the start in the
// runtime of a try the pod's gate parked and then granted (granted): that try was written and
// waited its backoff before it parked, so it goes on where it stopped, at the generation and with
// the boot token it was written with. Every other try is written (writeTry), checks the project's
// pause, and then asks its issue pod's gate (askPod), which lets it start or parks it. A try whose
// start fails and that is tried again is written, checks the pause and asks the gate again, and may
// park again. A try the gate parks ends the launch's decision with no error, whatever the stop of
// the process the launch let go answered there; askPod says why.
//
// The pause is checked after the write because the wake gate's check came before it (reserveWake),
// and a pause can begin between the two: its catch-up reads the claim's published view
// (internal/daemon's Paused), which shows the claim as it stood before this launch until the write
// publishes it launching. A try that finds the project paused here starts nothing; the pause's
// gate holds it (pauseHeldTry). A pause that begins after this check finds the claim published
// launching, and its catch-up asks the claim's stop.
//
// Every try runs on a context of the machine's own (startable), which a suspension cancels; the
// decision a grant starts makes its own, so a suspension cuts short the start a grant began as it
// cuts short any other.
func (m *Machine) launchTries(ctx context.Context, l launchTry, granted *podGrant) error {
	starting, started := m.startable(ctx)
	defer started()
	for {
		var token string
		var hold *podHold
		if granted != nil {
			token, hold, granted = granted.token, granted.hold, nil
		} else {
			var err error
			if token, err = m.writeTry(starting, l); err != nil {
				return err
			}
			// A try after a charged failure follows that failed try, which under a Sandbox can take
			// minutes, and the backoff it waited (writeTry), and the issue can leave the start's work
			// meanwhile, so it is judged as the end of every wait is, the claim written launching
			// with no process (startLeftWhileParked).
			if l.charged {
				if left, err := m.startLeftWhileParked(ctx, l.intent.waitsUnder(), m.launchFromTop(l)); left {
					return err
				}
			}
			if pause, holds := m.pauseHolds(); holds {
				return m.pauseHeldTry(starting, l, pause)
			}
			var parked bool
			if hold, parked = m.askPod(starting, l, token); parked {
				return nil
			}
		}
		loc, way, specRepository, err := m.start(starting, token)
		// The try settles the wait for a pod's round that this launch may retry: a refusal for
		// that round names the pod again (startWaitsForPodRound), and any other outcome ends the
		// wait, whether it started a process or failed otherwise.
		if !errors.Is(err, runtime.ErrAwaitingPodRound) {
			m.awaitsPod = nil
		}
		// A start cut short by its own context was refused by nothing, so it records no cause. The
		// cause is a launcher's sentence, which can come from the pod, so the claim keeps it as the
		// daemon keeps a far side's text (storetext.FarSideText, the rule leakguard.Cause applies):
		// the claim the operator's answers read holds the cause the store holds.
		m.claim.LeakCheckCause = ""
		if starting.Err() == nil {
			m.claim.LeakCheckCause = storetext.FarSideText(runtime.LeakCheckCause(err))
		}
		if err == nil {
			m.previous = nil
			// The process this launch let go is the one the start was handed and waits out
			// (start, Resume), so a stop an earlier try of this same launch could not make is no
			// longer what anyone must be told of.
			m.stopUnconfirmed = false
			// The mark of a start that had Oh My Pi resume the session by its id, which start set
			// (Claim.AgentResumeGeneration), and the repository the process works reach the store in
			// this one write with the process they name, so a claim that records that process always
			// records them with it. The start's work is done with once its process runs: no later
			// launch of the claim is that start's (Claim.Start).
			m.claim.Locator, m.claim.Start = &loc, StartWork{}
			m.claim.WorkingRepository = m.workingRepository(starting, loc, specRepository)
			m.leftPodRoundAt(loc)
			m.armBoot()
			m.log.Info("supervise: launched", "generation", m.claim.Generation, "incarnation", loc.Incarnation,
				"resumed", way != wayNone, "resumedBy", string(way))
			m.podStarted(hold, loc)
			return m.persist(starting)
		}
		m.podStartFailed(hold)
		if starting.Err() != nil {
			// The runtime refused nothing: the launch ended with its context — the daemon's stop,
			// or a suspension that cancelled the start. The claim stays launching with no process
			// recorded, which that suspension's own row then suspends (holdSuspendUntilReady), and
			// which the next boot launches again once its orphan reconciliation has reaped every
			// process no claim records, the one let go included. Until that boot the process this
			// launch let go was never stopped, which is what the owner of a stalled worker is told
			// (stopUnconfirmed).
			m.stopUnconfirmed = true
			m.log.Info("supervise: launch cut short; its context ended", "generation", m.claim.Generation, "error", err)
			return err
		}
		if errors.Is(err, errHoldUnanswered) {
			// The store did not answer the session's hold, which says nothing about the claim or
			// its session: nothing started, so nothing is charged, and the same launch is tried
			// again at the probe interval, as a launch whose write the store did not take is.
			err = errors.Join(err, m.stopPrevious(starting))
			m.log.Warn("supervise: the store did not answer the session's hold; trying the launch again at the probe interval, charging nothing",
				"generation", m.claim.Generation, "error", err)
			m.relaunchAtProbe(l)
			return errors.Join(err, m.persist(starting))
		}
		m.claim.LastStartFailure, m.claim.LastStartFailureAt = storetext.FarSideError(err.Error()), m.deps.Clock.Now()
		if errors.Is(err, runtime.ErrSessionStore) {
			return m.startWaitsForStore(starting, err, l.charged, l.exempt)
		}
		if errors.Is(err, runtime.ErrAwaitingPodRound) {
			return m.startWaitsForPodRound(starting, err, l.charged, l.exempt, l.waiting)
		}
		var tooLarge *runtime.PromptTooLarge
		if errors.As(err, &tooLarge) {
			return m.promptRefused(ctx, starting, err)
		}
		err = errors.Join(err, m.stopPrevious(starting))
		spent := m.chargeLaunch(runtime.OutcomeLaunchFailed)
		m.logFarSideError(ctx, slog.LevelWarn, "supervise: launch failed", err,
			"generation", m.claim.Generation, "launchFailures", m.claim.Budgets.LaunchFailures, "limit", m.deps.Limits.LaunchFailures)
		if spent {
			return m.failLaunch(ctx, err, fmt.Sprintf("launch failures ran out: %v", err))
		}
		// The launch tries itself again in this loop rather than at a turn of the pacing, so the
		// hour of the claim's failed launches is read here as launchAfter reads it for every other
		// launch: a try that fills it is the last, and the launch waits out the hour
		// (waitOutLaunchFailures). The process this launch let go is stopped already, above.
		if until, full := m.launchFailuresFull(); full {
			return errors.Join(err, m.waitOutLaunchFailures(starting, until, noEnd, true, l.exempt))
		}
		l.charged = true
		// A charged failure ends whatever wait this launch retried: a refusal on the next try is
		// a new one.
		l.waiting = false
	}
}

// heldTryWake is the wake that holds a try of launch l the wake gate let past, so it has had its
// turn from the pacing and written its line (wake.paid, wake.ran), in the claim's state as the try
// left it, launching: a try parked at its issue pod's gate (askPod), which sets park, and a try the
// project's pause met after its write (pauseHeldTry). Its run is the launch from the park's grant
// on while the wake carries the hold, the grant starting with token, the boot token the try was
// written with; and a fresh try of the same launch, asked of the gate anew, once it carries none,
// as a let-out after a pause runs it (letOutHeldLaunch, runWake). Its again is the launch raised
// anew from the top, for that let-out's lifecycle recheck (launchFromTop, relaunchRefused).
//
// Its kind is the one l's launch waits under (pluginIntent.waitsUnder): a held try of a launch of
// the stale-plugin lane is that lane's launch still owed, so the machine keeps the refresh credit
// the launch was admitted on while the try is held (laneLaunchOwed), and a let-out whose
// lifecycle recheck is refused arms its retry under the same kind (runWake, relaunchRefused). The
// wake is never published (pacedWake hides a wake with pause or park set), and ran is true, so
// the kind writes no wake line. It does reach runWake's refreshOverturned branch at a let-out,
// which cannot fire there: that branch reads the claim's PluginContract against this daemon's or
// its state against working, PluginContract is written only by a registration and a
// re-registration and letGo does not clear it, so the stale contract the launch was raised over
// stands through the hold, and a held try's claim is launching.
func (m *Machine) heldTryWake(l launchTry, token string) *wake {
	held := &wake{kind: l.intent.waitsUnder(), state: m.claim.State, paid: true, ran: true, again: m.launchFromTop(l)}
	held.run = func(ctx context.Context) error {
		if held.park == nil {
			return m.launchTries(ctx, l, nil)
		}
		return m.launchTries(ctx, l, &podGrant{token: token, hold: held.park})
	}
	return held
}

// stopLetGo is the stop a try that is held rather than started makes of the process its launch let
// go (stopPrevious): a try parked at its issue pod's gate (askPod) and a try the project's pause
// met (pauseHeldTry). A stop the runtime refuses, or that the try's own context cuts short, leaves
// the try held all the same: the refusal is recorded (stopUnconfirmed) and logged at Warn, naming
// what the launch waits for, and no error is answered, for the reason askPod gives.
func (m *Machine) stopLetGo(ctx context.Context, waitsFor string) {
	if stopped := m.stopPrevious(ctx); stopped != nil {
		m.log.Warn("supervise: the runtime did not confirm the stop of the process this launch let go; the launch waits for "+waitsFor+" all the same",
			"generation", m.claim.Generation, "error", stopped)
	}
}

// writeTry is a fresh try of the launch (launchTries): the claim at the next generation with a
// new boot token, written launching with no failure, then the backoff of a charged try. It
// answers the boot token, or the error the launch ends with at this try, which launchTries
// returns: a write the store did not take, which is tried again at the probe interval unless the
// try's own context ended (relaunchAtProbe), or a backoff cut short. A write the store took is
// the moment a HandleStart caller answers at, so it tells that caller, once (launchWritten).
//
// A write that failed owed stops the process the launch let go (stopPrevious), since no start is
// coming to wait it out, and the window after a refused claim write holds that stop on the owed
// mark with the write itself (holdAfterRecord), the process possibly running meanwhile
// (stopUnconfirmed). A write the store refused stops nothing and leaves no retry: the claim is
// built again over its row (settleRefusal), which still records that process where the launch
// replaced one, and relaunches a row that names a launch no process carries (rebuild).
func (m *Machine) writeTry(starting context.Context, l launchTry) (token string, err error) {
	m.claim.Generation++
	token = rand.Text()
	m.claim.BootTokenHash = HashBootToken(token)

	m.claim.State = StateLaunching
	// The pod end goes with the failure: a claim being launched again carries nothing of the end
	// that stopped the process before it (Claim.PodEnd).
	m.claim.Failure, m.claim.FailureCause, m.claim.FailedAt, m.claim.PodEnd = "", "", time.Time{}, ""
	if err = m.persist(starting); err != nil {
		switch {
		case SortClaimWriteFailure(err) == WriteRefused:
			return "", err
		case errors.Is(err, errWritesWait):
			if m.previous != nil {
				m.stopUnconfirmed = true
				m.holdAfterRecord(afterRecord{stopPrevious: true})
			}
		default:
			err = errors.Join(err, m.stopPrevious(starting))
		}
		if starting.Err() == nil {
			m.log.Warn("supervise: the launch could not be written; trying it again at the probe interval",
				"generation", m.claim.Generation, "error", err)
			m.relaunchAtProbe(l)
		}
		return "", err
	}
	if m.launchWritten != nil {
		close(m.launchWritten)
		m.launchWritten = nil
	}
	if l.charged {
		if err = m.backOff(starting); err != nil {
			return "", err
		}
	}
	return token, nil
}

// relaunchAtProbe leaves the launch launchTries was making to be tried again at the probe
// interval (relaunchLater), raised anew from the top (launchFromTop) and recorded under the kind
// that launch waits under (pluginIntent.waitsUnder), so a retry of a launch of the stale-plugin
// lane keeps the refresh credit that launch was admitted on. It is the retry of the two tries
// that started nothing and were refused by nothing about the claim: a write the store did not
// take, and a hold of the session the store did not answer (launchTries).
func (m *Machine) relaunchAtProbe(l launchTry) {
	m.relaunchLater(m.deps.Timeouts.Probe, l.intent.waitsUnder(), m.launchFromTop(l))
}

// launchFromTop is the launch l's tries belong to raised anew from the top: as no request's,
// letting no process go (noEnd), and as the lane whose intent it carried (retryHolding). The
// retries of a try that started nothing take it (relaunchAtProbe), and so does every try the
// wake gate let past that a gate then holds, for the lifecycle recheck of its let-out after a
// pause (heldTryWake, wake.again).
func (m *Machine) launchFromTop(l launchTry) func(context.Context) error {
	return m.retryHolding(l.intent, func(ctx context.Context) error {
		return m.launchAfter(ctx, l.charged, l.exempt, false, nil, noEnd)
	})
}

// promptRefused is a start the runtime refused because the role's composed system prompt is larger
// than the one bound that still applies to it (runtime.PromptTooLarge): the start frame a pod's
// launcher reads, which the sandbox runtime measures before anything starts. Nothing was
// started, and every later try would compose the same text from the same files and be refused
// the same way until the deployment changes them, which takes a restart of the daemon. So it is
// charged no launch failure and not tried again: the claim fails at once, under the cause the
// charged path at its limit would name (launchTries), with the refusal's sentence — the role, the
// prompt's size and the limit — as its failure and as LastStartFailure, which read_state serves as
// the claim view's `failure.detail` and `lastStartFailure`. The process the launch let go is
// stopped first, as every refused start's is.
func (m *Machine) promptRefused(ctx, starting context.Context, refusal error) error {
	err := errors.Join(refusal, m.stopPrevious(starting))
	m.log.Error("supervise: the role's system prompt is too large to launch; failing the claim, charging no launch failure",
		"generation", m.claim.Generation, "error", err, "launchFailures", m.claim.Budgets.LaunchFailures)
	return m.failLaunch(ctx, err, fmt.Sprintf("launch refused, charged no launch failure: %v", refusal))
}

// failLaunch fails the claim over a launch the runtime refused, with err, the refusal and what
// stopping the process it let go answered, and detail, the claim's failure sentence. The refusal
// is this claim's own cause only where nothing else is already being relaunched after: a claim
// that died and whose relaunch the runtime then refused reads died (Claim.PendingCause). Its own
// cause is the one a refused launch's outcome derives (failureCause of runtime.OutcomeLaunchFailed).
func (m *Machine) failLaunch(ctx context.Context, err error, detail string) error {
	cause := m.claim.PendingCause
	if cause == "" {
		cause = failureCause(runtime.OutcomeLaunchFailed)
	}
	return errors.Join(err, m.fail(ctx, cause, detail))
}

// startable is the context the tries of one launch run on: the caller's, which a suspension can
// cancel through the machine (stopStart). The returned function clears it and cancels what it
// left, so nothing outlives the launch; a new launch also forgets that an older one was stopped,
// which only the suspension that stopped it reads (startStopped).
func (m *Machine) startable(ctx context.Context) (context.Context, func()) {
	starting, cancel := context.WithCancel(ctx)
	m.startMu.Lock()
	m.cancelStart, m.startStopped = cancel, false
	m.startMu.Unlock()
	return starting, func() {
		m.startMu.Lock()
		m.cancelStart = nil
		m.startMu.Unlock()
		cancel()
	}
}

// stopStart ends the start in flight, if one is running, and reports whether it cancelled one. It
// takes startMu alone, never mu, because the decision that is launching holds mu throughout: that
// is the whole point — a suspension that waited for mu would wait out the very launch it is
// cancelling (Handle). That it stopped one is remembered for the suspension's own row, which runs
// once the cancelled launch has let the lock go (stoppedAStart).
func (m *Machine) stopStart(why string) bool {
	m.startMu.Lock()
	defer m.startMu.Unlock()
	if m.cancelStart == nil {
		return false
	}
	m.log.Info("supervise: cancelling the start in flight", "why", why)
	m.cancelStart()
	m.startStopped = true
	return true
}

// stoppedAStart reports, once, whether the event now being handled stopped a start of this claim:
// a claim left launching with nothing running because its own suspension cut the launch short,
// which that suspension completes rather than holds (holdSuspendUntilReady).
func (m *Machine) stoppedAStart() bool {
	m.startMu.Lock()
	defer m.startMu.Unlock()
	stopped := m.startStopped
	m.startStopped = false
	return stopped
}

// sessionStoreRetry is how long a start whose session store could not answer waits before trying
// again, and sessionStoreReport how often the issue and the controller are told while that lasts:
// a store outage is a deployment fault a person fixes, so the claim keeps its session and waits
// for it rather than spending a launch budget on it, and the people who can fix it hear of it at
// once and then once an hour rather than every minute (dispatch://INFRA-714 R8).
const (
	sessionStoreRetry  = time.Minute
	sessionStoreReport = time.Hour
)

// startWaitsForStore is a start the session store could not answer: the table is missing, or the
// store did not reply. That says nothing about the claim's session, so it is neither a lost
// session nor a launch failure — charging it would fail a claim whose agent is fine for a fault
// outside it — and the same session is started again every minute (relaunchLater) until the store
// answers. The issue and the controller are told at once and then hourly, since nothing else says
// why the worker is not running. The process the launch let go is let go already, so the retry
// lets none go (noEnd). The retry is an ordinary launch's, WakeLaunch, and carries no stale-plugin
// intent, so a launch of that lane that meets this owes the lane nothing more and its refresh
// credit goes back as the decision ends (laneLaunchOwed). The store's error is a far side's text:
// the line, the claim and the notices carry it as the claim keeps one (storetext.FarSideError,
// logFarSideError).
func (m *Machine) startWaitsForStore(ctx context.Context, cause error, charged, exempt bool) error {
	err := errors.Join(cause, m.stopPrevious(ctx))
	m.logFarSideError(ctx, slog.LevelError, "supervise: the session store could not answer this start; trying it again every minute, charging nothing",
		err, "generation", m.claim.Generation, "retry", sessionStoreRetry)
	m.tellStoreFault(cause)
	m.relaunchLater(sessionStoreRetry, WakeLaunch, func(ctx context.Context) error {
		return m.launchAfter(ctx, charged, exempt, false, nil, noEnd)
	})
	return errors.Join(err, m.persist(ctx))
}

// podRoundRetry is how long a start refused for want of its pod's update round waits before
// trying again (startWaitsForPodRound): the round replaces the pod once every role in it has
// answered, or at its bound (pod_update_grace_minutes), and the first try after that finds the
// pod the round brought.
const podRoundRetry = time.Minute

// podRoundWaitLine is the one line a claim's wait for its pod's update round logs, at the refusal
// that begins the wait (startWaitsForPodRound).
const podRoundWaitLine = "supervise: this start waits for its pod's update round; trying it again every minute, charging nothing"

// startWaitsForPodRound handles a start that must wait for a replacement pod
// (runtime.ErrAwaitingPodRound). That is the pod's state, not the claim's failing:
// charging it would fail a claim whose agent is fine for a pod that only its
// round replaces, so the same launch is started again every minute (relaunchLater) until the pod
// it finds can run it. A round can take hours, so the wait logs one line, with the runtime's
// refusal, which names the pod, at the refusal that begins it; waiting is whether this refusal is
// a retry of a wait already logged (podRoundWaiting). The process the launch let go is let go
// already, so the retry lets none go (noEnd). The retry is an ordinary launch's, WakeLaunch, as a
// session store's is (startWaitsForStore), so a launch of the stale-plugin lane that meets this
// gives its refresh credit back as the decision ends.
//
// The claim records no process while it waits, and it may be its issue's only claim, so it keeps
// the pod the refusal names and when the wait for that pod began (awaitsPod, which Claim.AwaitsPod
// and Claim.AwaitsPodSince report): that is what the daemon's update round opens over and
// replaces the pod through, where no claim records a process in it. Without it no round would
// come, and this wait would never end. The write below publishes it, before the retry is due.
func (m *Machine) startWaitsForPodRound(ctx context.Context, cause error, charged, exempt, waiting bool) error {
	err := errors.Join(cause, m.stopPrevious(ctx))
	if !waiting {
		m.log.Warn(podRoundWaitLine, "generation", m.claim.Generation, "retry", podRoundRetry, "error", err)
	}
	m.relaunchLater(podRoundRetry, WakeLaunch, func(ctx context.Context) error {
		return m.launchAfter(ctx, charged, exempt, false, nil, noEnd)
	})
	m.podRoundWaiting = true
	prior := m.awaitsPod
	m.awaitsPod = nil
	var refusal *runtime.AwaitingPodRound
	if errors.As(cause, &refusal) {
		// The wait began at the refusal that first named this pod: a retry refused for the same
		// pod keeps that moment, and a refusal naming another pod begins a new wait.
		since := m.deps.Clock.Now()
		if prior != nil && locatorPod(&prior.pod) == locatorPod(&refusal.Pod) {
			since = prior.since
		}
		m.awaitsPod = &podRoundWait{pod: refusal.Pod, since: since}
	}
	return errors.Join(err, m.persist(ctx))
}

// podRoundWait is a claim's wait for a pod's update round (startWaitsForPodRound): pod is the
// live pod the runtime's refusal named (runtime.AwaitingPodRound), and since is when the wait for
// that pod began, by the machine's clock.
type podRoundWait struct {
	pod   runtime.Locator
	since time.Time
}

// RegisteredPods is the set of pods in which an agent of a claim registered a session, as its
// machine knows it (Claim.RegisteredPods).
type RegisteredPods struct {
	// Pods is the uid of each pod an agent of the claim registered a session in, each once, in the
	// order each registered.
	Pods []string
	// Unknown is whether an agent of the claim may have registered in a pod that Pods does not
	// name: a machine built over a stored claim that shows a session it held cannot say where
	// each earlier agent of it registered (bootRegisteredPods).
	Unknown bool
}

// add puts pod in the set, unless it is "" (a process in no pod) or in the set already.
func (s *RegisteredPods) add(pod string) {
	if pod != "" && !slices.Contains(s.Pods, pod) {
		s.Pods = append(s.Pods, pod)
	}
}

// join is s with every pod of o added after its own, and unknown where either is: the set of a
// machine built over a row (build), whose pods memory may already hold and the row never does.
func (s RegisteredPods) join(o RegisteredPods) RegisteredPods {
	joined := s.clone()
	for _, pod := range o.Pods {
		joined.add(pod)
	}
	joined.Unknown = joined.Unknown || o.Unknown
	return joined
}

// clone is s with Pods of its own, so a claim handed out of the machine shares no slice with the
// set the machine adds to (current, copyClaim).
func (s RegisteredPods) clone() RegisteredPods {
	s.Pods = slices.Clone(s.Pods)
	return s
}

// bootRegisteredPods is the set of a machine built over c (NewMachine). A claim the store read
// back may have registered agents in pods before this machine was built, which no memory of it
// records, so the set is read off the stored claim, and it holds no pod:
//
//   - A claim that shows a session it held, now (Session) or abandoned (Claim.Abandoned), may have
//     registered an agent in any pod, which nothing stored names, so the set is Unknown.
//     forgetStored writes the abandoned record whenever it drops a session, in the write that
//     drops it, and nothing clears it: the next abandonment replaces it. The daemon's update round
//     names every member that had not answered whose set is unknown, for any pod
//     (internal/daemon's workOnRoundPod): the rule errs towards naming a role that lost work.
//   - A claim that shows neither has registered no agent anywhere: the set is known and empty.
//
// The pod of the process that a stored claim whose state holds a registered agent
// (HoldsCapability) records is not put in the set, because it would decide nothing. Only register
// brings a claim to such a state, and it records the session in the same write; the forget clears
// that session and records it as abandoned (forgetStored). So such a stored claim always shows a
// session it held, its set is Unknown, and the update round names it for every pod.
func bootRegisteredPods(c Claim) RegisteredPods {
	return RegisteredPods{Unknown: c.Session != "" || c.Abandoned.Session != ""}
}

// locatorPod is the uid of the pod loc names, and "" for none and for a process in no pod (a tmux
// pane).
func locatorPod(loc *runtime.Locator) string {
	if loc == nil || loc.Sandbox == nil {
		return ""
	}
	return loc.Sandbox.PodUID
}

// tellStoreFault reports the session store fault to the issue and the controller, at the first
// start that met it and at most once an hour after that (Deps.SessionStoreFault). The hour is
// counted from the last report rather than from the first fault, so an outage that ends and
// returns is reported again.
func (m *Machine) tellStoreFault(cause error) {
	if m.deps.SessionStoreFault == nil {
		return
	}
	now := m.deps.Clock.Now()
	if !m.storeFaultTold.IsZero() && now.Sub(m.storeFaultTold) < sessionStoreReport {
		return
	}
	m.storeFaultTold = now
	m.deps.SessionStoreFault(m.current(), storetext.FarSideError(cause.Error()))
}

// launchWaits is whether a wake that starts a process waits over this claim: the one wake whose
// turn lets the claim's process go and starts the next, whichever lane parked it
// (StartsProcess, launchNow). It is what tells a claim that only waits its turn from one that
// is to be replaced, and two decisions read it: the delivery that would be handed to a process
// this launch is about to end (sendPending), and every observation of that same process,
// whichever path reports it (judge).
//
// It asks the predicate rather than naming a kind because what every reader of it means is "a
// process is about to be replaced here", which the launch and the stale-plugin refresh's
// relaunch answer alike (WakeLaunch, WakePluginRefresh): a lane added later that starts no
// process is one no reader of this holds back for.
func (m *Machine) launchWaits() bool {
	return m.wake != nil && StartsProcess(m.wake.kind)
}

// leftPodRoundAt records that the claim has left its pod round, in the one decision that records
// which pod the claim's process runs in (launchAfter). The round was opened over a pod this
// process did not come up in, so the work it asks about is on a disk that is gone: the claim's
// part in the round is frozen here, as the dead pod left it, and the round the claim left is the
// whole of what any reader of that part needs beside the answer it already records
// (Claim.LeftPodRound, the sweep's report of what the pod took with it).
//
// It is written once. A claim is asked nothing of a round it has left (internal/daemon's
// openPodUpdate publishes no ask to it), so it can answer nothing between one launch and the
// next, and the first launch out of the round's own pod is the one that says what was lost. Only
// the round's end clears it (clearUpdate), so a later relaunch, a suspension and a restart each
// leave it exactly as it is.
//
// A process in no pod leaves no pod round: a tmux pane runs outside one, and a claim in a plugin
// round or in no round at all has no pod round to leave.
func (m *Machine) leftPodRoundAt(loc runtime.Locator) {
	if !m.claim.InPodRound() || m.claim.LeftPodRound(m.claim.UpdateRound) {
		return
	}
	if loc.Sandbox == nil || PodRound(loc.Sandbox.PodUID) == m.claim.UpdateRound {
		return
	}
	m.claim.UpdateLeftRound = m.claim.UpdateRound
	m.log.Warn("supervise: this claim's process came up in another pod than its update round's; its part in that round stands as the round's own pod left it",
		"round", m.claim.UpdateRound, "pod", loc.Sandbox.PodUID, "answered", m.claim.UpdateSignalledAt != nil)
}

// backOff waits before a try that follows a charged launch failure: backoff.Wait from
// Timeouts.LaunchBackoff for the failures charged since the claim was last ready, so the tries a
// budget allows are spread over seconds rather than spent in the moment one fault lasts — a launch
// the runtime refuses would otherwise be tried again at once, and a process that dies as it starts
// be relaunched as soon as its death is seen. The wait holds the machine's decision, as a launch's
// runtime call does. The try it waits for is already written launching with its charge, so a wait
// the daemon's stop ends forgives nothing: the next boot launches that claim again, as it does a
// launch its context cut short.
func (m *Machine) backOff(ctx context.Context) error {
	wait := backoff.Wait(m.deps.Timeouts.LaunchBackoff, m.claim.Budgets.LaunchFailures)
	m.log.Info("supervise: waiting before the next launch", "after", wait, "launchFailures", m.claim.Budgets.LaunchFailures)
	if err := m.deps.Clock.Sleep(ctx, wait); err != nil {
		m.log.Info("supervise: the wait before the next launch was cut short; its context ended", "error", err)
		return err
	}
	return nil
}

// resumeWay is how a start began the claim's process (start), which the launched line names in
// its resumedBy field (launchTries) and a production check of dispatch://INFRA-4108 reads.
type resumeWay string

const (
	// wayFile is a Resume of the session file the claim records.
	wayFile resumeWay = "file"
	// wayID is a Resume of the session the claim records, by its id alone, which the pod's
	// launcher found in its session table or the tmux runtime in the pane's sessions directory.
	wayID resumeWay = "id"
	// wayAgentLookup is a Resume of that session through a pod launcher that cannot look a
	// session up by its id, whose agent's own command resolves the id (runtime.SpawnSpec's
	// ResumeByAgent): Oh My Pi's own lookup.
	wayAgentLookup resumeWay = "agent-lookup"
	// wayNone is a Spawn, which resumes nothing.
	wayNone resumeWay = "none"
)

// start launches the claim's process for this try, and answers how it began it (resumeWay) and
// the repository of the spec it started that process with, which the launch records as the one
// the process works where the place it runs in names none (workingRepository):
//
//   - A claim that records a session file resumes that file.
//   - A claim that records a session and no file resumes the session by its id alone
//     (resumeByID), and spawns no fresh agent while it records the session: the fence would
//     refuse that agent's registration as another session (claim.SameAgentRefusal), and the
//     claim would be launched the same way again until its launch budget ran out
//     (dispatch://INFRA-4108 R1). A Claude Code claim resumes only a transcript file and asks for
//     no lookup by the id, so it forgets the session at once instead (startFresh,
//     SessionLossClaudeNoFile).
//   - A claim that records no session spawns a fresh agent.
//
// A Resume the runtime answers with runtime.ErrSessionFileMissing found the recorded session
// nowhere it could be resumed: no store holds it any more. Both runtimes answer that way for that
// one fact, of a file and of an id — the tmux runtime when no folder it searched holds the
// session, the Kubernetes launcher when the session table does not hold the row
// (internal/shimwire's LauncherStartResult) — and neither has started anything when it does.
// Resuming would fail the same way on every try and wedge the claim until its launch budget ran
// out, so the claim forgets the session and the same try spawns a fresh agent, which registers a
// session of its own (startFresh, SessionLossGone). It is charged nothing: a store that lost a
// session is not the claim failing.
//
// A store that could not answer at all is not that fact and never gets here: it wraps
// runtime.ErrSessionStore and the caller waits for the store (startWaitsForStore). Any other
// refusal of a Resume is a launch failure the caller charges, and the claim keeps its session: a
// fresh agent on a claim that had one is what the same-agent refusal exists to catch.
//
// A resume runs under every name its record gives the session, so each is held to the claim
// before anything starts (holdRecorded, plan E's t-e-54): an Oh My Pi launch continues the
// recorded file (`--resume=<file>`), or, in a pod that trades an exchange identity, the session
// by its id (`--resume <id>`: the claim's recorded session, which the resume's spec carries as
// ResumeSessionID, else the id the file's name gives), the tmux runtime one of the file's name or
// id where that path is missing (sessionFileOf), and a Claude Code launch the session the
// transcript's name gives (claudelaunch.ResumeSession), any of which a claim recorded before the
// hold could name for another claim's session. A resume by the id runs under the id and under the
// id the file it finds is named for (holdByID). One another claim holds is refused here, as a
// launch failure the caller charges, and nothing starts under it.
func (m *Machine) start(ctx context.Context, token string) (runtime.Locator, resumeWay, ghrepo.Repository, error) {
	spec, err := m.spawnSpec(ctx, token, false)
	if err != nil {
		return runtime.Locator{}, wayNone, ghrepo.Repository{}, err
	}
	switch {
	case m.claim.SessionFile == "" && m.claim.Session == "":
		loc, err := m.spawn(ctx, spec)
		return loc, wayNone, spec.Repository, err
	case m.claim.SessionFile == "" && runtime.Of(spec.Backend) == runtime.BackendClaude:
		return m.startFresh(ctx, token, SessionLossClaudeNoFile, nil)
	case m.claim.SessionFile == "":
		return m.resumeByID(ctx, token, spec)
	}
	if err := m.holdRecorded(ctx, m.claim.Session, m.claim.SessionFile); err != nil {
		return runtime.Locator{}, wayFile, ghrepo.Repository{}, err
	}
	spec.ResumeSessionFile, spec.ResumeSessionID = m.claim.SessionFile, m.claim.Session
	loc, err := m.deps.Runtime.Resume(ctx, m.previous, spec)
	if !errors.Is(err, runtime.ErrSessionFileMissing) {
		return loc, wayFile, spec.Repository, err
	}
	return m.startFresh(ctx, token, SessionLossGone, err)
}

// resumeByID is start's resume of the session a claim records with no file, by its id alone,
// once the names it runs under are held to the claim (holdByID). A Resume the runtime answers
// with runtime.ErrSessionFileMissing forgets the session, as a missing file does (start).
//
// One it answers with runtime.ErrSessionLookupUnavailable was never sent: the pod's launcher is
// older than the lookup and has not said in its hello that it can make it (dispatch://INFRA-4108
// R3). The same try then goes on by the claim's mark of a start that had Oh My Pi resume the
// session by its id itself (Claim.AgentResumeGeneration):
//
//   - With no mark, the spec is built again, on a copy of the claim marked with this generation
//     (spawnSpec's byAgent), which is how the spec builder knows to add to the agent's prompt
//     that the workspace may have been recreated since the session last ran: that launcher reads
//     no row of the session table, so its word that the workspace was not recreated was not
//     checked. The prompt is part of the spec, so this build follows the first Resume's answer.
//     The spec is resumed with ResumeByAgent, waiting out the same previous process: the agent's
//     own command carries `--resume=<session id>`, which Oh My Pi resolves, and the launcher is
//     named no session and no file. A start that succeeds marks the claim with its generation,
//     which launchTries writes in the write that records the process, so a restart reads the mark
//     back; one the runtime refuses marks nothing and is a launch failure the caller charges, as
//     any refused start is.
//   - With a mark, an earlier start of that kind did not register as the session, since that
//     registration clears the mark (register). Oh My Pi is not asked again: this try forgets the
//     session, charged nothing (startFresh, SessionLossNotResumedByID).
//
// The mark is set only while it is 0, so it names one generation. A try through a pod since
// replaced by one whose launcher can make the lookup resumes by the id through that launcher and
// leaves the mark as it is, for that start's registration or a forget to clear.
func (m *Machine) resumeByID(ctx context.Context, token string, spec runtime.SpawnSpec) (runtime.Locator, resumeWay, ghrepo.Repository, error) {
	if err := m.holdByID(ctx, m.claim.Session); err != nil {
		return runtime.Locator{}, wayID, ghrepo.Repository{}, err
	}
	spec.ResumeSession = m.claim.Session
	loc, err := m.deps.Runtime.Resume(ctx, m.previous, spec)
	switch {
	case errors.Is(err, runtime.ErrSessionFileMissing):
		return m.startFresh(ctx, token, SessionLossGone, err)
	case !errors.Is(err, runtime.ErrSessionLookupUnavailable):
		return loc, wayID, spec.Repository, err
	case m.claim.AgentResumeGeneration != 0:
		return m.startFresh(ctx, token, SessionLossNotResumedByID, err)
	}
	spec, err = m.spawnSpec(ctx, token, true)
	if err != nil {
		return runtime.Locator{}, wayAgentLookup, ghrepo.Repository{}, err
	}
	spec.ResumeSession, spec.ResumeByAgent = m.claim.Session, true
	loc, err = m.deps.Runtime.Resume(ctx, m.previous, spec)
	if err != nil {
		return loc, wayAgentLookup, spec.Repository, err
	}
	m.claim.AgentResumeGeneration = m.claim.Generation
	return loc, wayAgentLookup, spec.Repository, nil
}

// spawnSpec is the launch's spec: what the daemon builds for this claim, with what only the
// machine knows — who the claim is, the generation and the boot token this try mints. A resume
// adds its session file and the session id recorded beside it, or its session id alone; a spawn
// carries neither.
//
// Two things about this launch are not the claim's own state, and each is set on the copy handed
// to the builder and never on the claim the machine keeps, which is the claim it persists.
// spawnSpec reads SessionLost from the machine (Machine.lostCause): the cause of the forget this
// launch follows (startFresh), which the spec builder turns into a sentence in the agent's own
// prompt, and "" for a launch that follows none. byAgent marks the copy with the claim's
// generation (Claim.AgentResumeGeneration): the launch has Oh My Pi resume the session by its id
// itself (resumeByID), and the builder adds the sentence that the workspace may have been
// recreated. The claim the machine keeps is marked only once that start has succeeded, after its
// build, and each later try moves the generation before it builds, so no other build finds the
// mark equal to the generation.
func (m *Machine) spawnSpec(ctx context.Context, token string, byAgent bool) (runtime.SpawnSpec, error) {
	building := m.claim
	building.SessionLost = m.lostCause
	if byAgent {
		building.AgentResumeGeneration = m.claim.Generation
	}
	spec, err := m.deps.Specs.SpawnSpec(ctx, building)
	if err != nil {
		return runtime.SpawnSpec{}, fmt.Errorf("build the launch of %s: %w", m.claim.Token, err)
	}
	spec.Claim, spec.Project, spec.Tree, spec.Issue, spec.Role = m.claim.Token, m.claim.Project, m.claim.Tree, m.claim.Issue, m.claim.Role
	spec.Generation, spec.BootToken = m.claim.Generation, token
	spec.ResumeSessionFile, spec.ResumeSessionID = "", ""
	spec.ResumeSession, spec.ResumeByAgent = "", false
	// The head this launch's process will work at, which a build at a later generation replaces.
	// It reaches the store with the write that records the process the launch started (launchNow);
	// a try that never starts leaves the head of a generation no process runs at, which no send
	// reads, since a send reads it only of the process the claim records (reviewHeadHolds).
	if m.claim.Role == claim.RoleReviewer {
		m.claim.ReviewLaunchHead, m.claim.ReviewLaunchGeneration = spec.ReviewHead, m.claim.Generation
		// A launch that gave the reviewer a head other than the one a relaunch was raised for read
		// a record that had moved on from that head, and says nothing of it: the refusal of a second
		// relaunch for that head (reviewHeadHolds) is for a launch that still gave the reviewer no
		// head of it, which a launch given none ("", a repository the spec builder cannot read) is.
		if m.reviewRaisedFor.known && spec.ReviewHead != "" && spec.ReviewHead != m.reviewRaisedFor.head {
			m.reviewRaisedFor = reviewAt{}
		}
	}
	return spec, nil
}

// startFresh forgets the session the claim records, for cause, and spawns a fresh agent in its
// place in the same try, charged nothing (start, resumeByID). cause chooses the words of the
// forget's warning line and of its two texts (forgetWords): the reason the claim keeps with the
// session it abandons (Claim.Abandoned), which the fresh agent is told at its first task, and the
// detail the workflow tells the issue and its architect (Deps.SessionLost).
// answer is the runtime's answer that led to the forget, nil for a Claude Code claim's, which
// asked the runtime nothing. It is a far side's error text, so the line carries it as the claim
// keeps one (logFarSideError). Only the texts of a session no store holds (SessionLossGone) carry
// that kept text; the texts of the other two causes carry no answer (forgetWords).
//
// The workflow is told once, by the launch's next claim write, whatever its spawn answered: the
// report joins the acts that wait for the claim's record (awaitRecord, afterRecord.lost), and the
// write that records the forget makes it once it has landed or failed owed — the write of the
// started process, of the launch's failure, or of its next try, since a fresh spawn that fails is
// a launch failure the caller charges, and its retry finds no session to forget, so a report made
// only after a spawn that succeeded would never be made at all. It is not told at the forget
// itself, because the forget reaches the store only with a claim write, and a claim write the store
// refused ends with the claim built again over a row that still records the session, which drops
// the report with every other act that waited for it. The cause is kept on the machine for the
// launches that follow the forget, which Machine.lostCause names and says until when, so each of
// them is built for a claim that knows its session was forgotten, and the agent that comes up is
// told in its own prompt rather than left to infer it from an empty transcript.
func (m *Machine) startFresh(ctx context.Context, token string, cause SessionLoss, answer error) (runtime.Locator, resumeWay, ghrepo.Repository, error) {
	line, kept := forgetLine(cause), ""
	if answer != nil {
		kept = m.logFarSideError(ctx, slog.LevelWarn, line, answer, "session", m.claim.Session, "sessionFile", m.claim.SessionFile)
	} else {
		m.log.Warn(line, "session", m.claim.Session, "sessionFile", m.claim.SessionFile)
	}
	why, detail := forgetWords(cause, m.claim.Session, kept)
	m.forgetSession(why)
	m.lostCause = cause
	if m.deps.SessionLost != nil {
		m.awaitRecord(afterRecord{lost: &lostSession{claim: m.current(), cause: cause, detail: detail}})
	}
	spec, err := m.spawnSpec(ctx, token, false)
	if err != nil {
		return runtime.Locator{}, wayNone, ghrepo.Repository{}, err
	}
	loc, err := m.spawn(ctx, spec)
	return loc, wayNone, spec.Repository, err
}

// workingRepository is the repository the process a launch started at loc works, which the
// launch records with that process (Claim.WorkingRepository): the repository the place loc names
// was built from, where the runtime's processes share one (runtime.Runtime.PodRepository), and
// otherwise launched, the repository of the spec the process was started with (start). The place
// comes first because a role launched into a live pod works that pod's clone whatever repository
// its spec names, as a launch between a correction of the issue's repository and the update round
// that replaces the pod does, and a pod's fetch never changes, so its answer stands for as long as
// loc names that pod. A runtime whose processes share no place, tmux, answers "", and so does a pod
// the runtime's store does not hold; the process then works the workspace its spec named. An
// answer the runtime could not give, or one that is no repository, says nothing of the place, so
// the launch records the spec's repository and says so at Warn, naming both.
func (m *Machine) workingRepository(ctx context.Context, loc runtime.Locator, launched ghrepo.Repository) *ghrepo.Repository {
	named, err := m.deps.Runtime.PodRepository(ctx, runtime.Known{Claim: m.claim.Token, Locator: &loc})
	if err == nil && named == "" {
		return &launched
	}
	var place ghrepo.Repository
	if err == nil {
		place, err = ghrepo.Parse("the repository the launched process's place names", named)
	}
	if err != nil {
		m.log.Warn("supervise: the runtime did not say which repository the place of the launched process was built from; the claim records the repository its launch named",
			"incarnation", loc.Incarnation, "podRepository", named, "specRepository", launched.StringOrEmpty(), "error", err)
		return &launched
	}
	return &place
}

// forgetLine is the warning line of a forget for cause (startFresh). For a session no store holds
// it keeps the words it had before there was a cause, with the prefix a production check reads
// ("supervise: the recorded session is found nowhere"). startFresh writes the runtime's answer
// beside it, which for a session the pod's launcher could not look up names the pod, and writes
// none for a Claude Code claim's session with no file (SessionLossClaudeNoFile): the runtime was
// asked nothing.
func forgetLine(cause SessionLoss) string {
	switch cause {
	case SessionLossNotResumedByID:
		return "supervise: the pod's launcher cannot look the recorded session up by its id, and Oh My Pi did not resume it by that id, so the claim forgets it and starts a fresh agent, charged nothing"
	case SessionLossClaudeNoFile:
		return "supervise: a Claude Code claim records a session and no transcript file, so the claim forgets it and starts a fresh agent, charged nothing"
	}
	return "supervise: the recorded session is found nowhere the runtime can resume it, so the claim starts a fresh agent, charged nothing"
}

// forgetWords is what a forget of session for cause says beside its line (startFresh, forgetLine):
// the reason the claim keeps with the abandoned session (AbandonedSession.Why), and the detail the
// workflow is told (Deps.SessionLost). answer is the runtime's answer as the claim keeps a far
// side's text (logFarSideError). For a session no store holds, both keep the words they had
// before there was a cause, with that answer in both. For a session the pod's launcher could not
// look up, neither says that the session was lost or that no store holds it, and neither carries
// the answer, which could: nothing of the session was deleted, and a store may still hold it. For
// a Claude Code claim's session with no file (SessionLossClaudeNoFile), both say that the claim
// recorded the session with no transcript file.
func forgetWords(cause SessionLoss, session, answer string) (why, detail string) {
	switch cause {
	case SessionLossNotResumedByID:
		return fmt.Sprintf("the pod's launcher, which is older than this release, could not look the session %s up by its id, and Oh My Pi did not resume it by that id", session),
			fmt.Sprintf("the pod's launcher, which is older than this release, could not look the session %s this claim recorded up by its id, and Oh My Pi did not resume it by that id, so it runs a fresh agent that has read none of its own earlier work", session)
	case SessionLossClaudeNoFile:
		return fmt.Sprintf("a Claude Code claim recorded the session %s with no transcript file, so the launch cannot resume it", session),
			fmt.Sprintf("this Claude Code claim recorded the session %s with no transcript file, so the launch cannot resume it, and it runs a fresh agent that has read none of its own earlier work", session)
	}
	return "no session store the runtime could resume it from holds it any more: " + answer,
		fmt.Sprintf("the session %s this claim recorded is in no session store the runtime could resume it from, so it runs a fresh agent that has read none of its own earlier work: %s", session, answer)
}

// spawn starts a fresh agent for this launch, and so a session of its own: from here an answer of
// an earlier launch answered a session the claim no longer has (sessionFrom), where a resume keeps
// the session, and the answers of its earlier launches with it.
func (m *Machine) spawn(ctx context.Context, spec runtime.SpawnSpec) (runtime.Locator, error) {
	m.sessionFrom = m.claim.Generation
	return m.deps.Runtime.Spawn(ctx, spec)
}

// stopPrevious stops the process letGo moved into previous when a launch fails, or when a try of it
// is held rather than started — parked at its issue pod's gate, or held by the project's pause
// (stopLetGo): the claim no longer records it, so nothing else ends it.
// Machine owns it whichever step failed (persisting the launch, building its spec, Spawn, Resume);
// a runtime stops only a process it started itself (runtime.Runtime's Spawn and Resume). Suspend
// stops that one process alone, and does nothing for one already gone or replaced; previous is
// kept, for the next launch to wait out.
//
// A refusal is recorded as well as returned, and a stop the runtime makes clears that record
// (stopUnconfirmed): every caller goes on — to the retry, to the next try, to the hold, or to the
// failed claim — joining a refusal to an error of its own or returning it, but for the hold, which
// logs it at Warn and answers no error, for the reason askPod gives (stopLetGo). So the process is
// left possibly running, and the owner of a stalled worker is told that rather than that it was
// stopped. The tries of one launch stop one process, the one letGo moved into previous (launchTries
// holds it until a start succeeds), so what the record answers is whether that process was seen
// to stop, and the latest answer about it is the answer: a stop refused and then made is a process
// somebody saw stop, and an owner told otherwise is sent after a pod that is not there.
func (m *Machine) stopPrevious(ctx context.Context) error {
	if m.previous == nil {
		return nil
	}
	if err := m.deps.Runtime.Suspend(ctx, *m.previous); err != nil {
		m.stopUnconfirmed = true
		return fmt.Errorf("stop the process %s let go before its relaunch: %w", m.previous.Incarnation, err)
	}
	m.stopUnconfirmed = false
	return nil
}

// died is the claim's process found gone — or found to be some other process — while it was
// live: one launch failure, and the same session relaunched after it, or failed when the budget
// is spent. The runtime's account of the death is kept on the claim (Claim.LastDeathCause) before
// anything else, behind the daemon's plain sentence of its cause where the runtime read one
// (deathCause), so whoever asks afterwards — the operator's listing, the notices a failed claim
// sends, the relaunched agent's own first prompt — is told why this claim's process ended rather
// than left to read the daemon's log. A task whose turn the process was running goes back to
// waiting (interrupted), for the relaunch to send, and a death with work outstanding is counted
// as one (chargeDeath), failing the claim at the limit. A process that dies while a suspension is
// held leaves the claim suspended instead (endHeld). A process that ended with a pod the daemon
// itself replaced is not a death at all (displaced).
//
// Two deaths of a claim that records a session and no file name an outcome of their own
// (endOutcome), which the policy charges nothing (Charges): that of a process an earlier release
// started, whose registration the fence refused, and that of a start that had Oh My Pi resume the
// session by its id and did not register as it. Each is recorded, taken back from, stopped and
// written as any death is, and relaunched through relaunchAfterFailure under that outcome, which
// counts no launch failure, records no pending cause and waits no backoff. Neither counts a
// death: each is of a claim whose agent has not registered as its session, which chargeDeath
// counts none of.
//
// One dead process is one death, however often the runtime reports that process gone. The report
// that reaches the charge below makes the charge decision and writes it (Claim.DeathCharged), and a
// later report of that same process is charged nothing: it raises the relaunch the charged
// report's was refused at, or fails the claim where its launch budget runs out. What leaves a
// claim to be reported twice is a step that wrote nothing of it — the take-back above that the
// store would not write, or the lifecycle's refusal of the relaunch, which keeps the claim over
// its dead process (relaunchRefused) — and the report that reaches it is the daemon's own orphan
// sweep, since the runtimes stop watching a process once they have reported it gone (the
// daemon's reconcileOrphans). What a second charge would cost such a claim is
// Claim.DeathCharged's. The claim is relaunched for as long as one process's death leaves
// budget for it, which is what the count bounds; a death of the process that relaunch starts
// is a death of its own, since the launch clears the record with the process it lets go
// (letGo).
//
// The record is of the charge and not of the report, because a report can end before the charge:
// one whose take-back the store would not write returns above, and a death under a held
// suspension leaves the claim suspended instead (endHeld). Were the skip keyed on the report,
// such a death would be charged nothing at all — the report that does take the task back would
// read it as a death already had — and a claim whose take-back write fails every time would
// relaunch for ever, with the deaths limit that bounds a crash loop never reached.
//
// The record outlives the daemon that made it, which is why it is the claim's and written here,
// with the deaths it charged in the same statement: a claim restored from the store is charged
// exactly what the daemon before it charged (Claim.DeathCharged).
//
// What the death ended is recorded first, before the take-back changes the task it finds
// (recordGoneEnd, recordEnd): the process is gone whatever this decision goes on to do, every fact
// the record reads is still as the death left it, and the relaunch that lets the process go can be
// a wake's turn away. The take-back follows whatever the claim's state, an idle claim's task whose
// prompt's result is still to come included, so a confirmed task is marked as taken by this
// decision before the record is read (Machine.cutTurnOf), and the record says its turn was cut
// off. The let-go that follows — the launch, the held suspension's or the failure's — finds this
// launch's record standing, or the end decided, and adds none (recordEnd). The record says it is
// of a death died judged (EndedWork.Died), so a later report of the process read as from outside
// the pod, which can come before the decision where the take-back's write is owed, comes back
// here (judge, judgedDeath; a refused one loses the record, as judgedDeath says). A record of
// this launch that no judgement types (unjudgedRecord) — died's record of an earlier death of the
// same process that a verdict finding it running ended (reportedProcess), or one an earlier
// daemon stored without the types — is typed as this death's and takes its cause and its kind,
// keeping its told state (retype), so a record that still tells tells what killed the process in
// this death's words, its plain sentence where the runtime read one (dispatch://INFRA-1117 R9),
// rather than the words of a death that was over. The record a running verdict ended stays told:
// recordEnd records afresh over it a death that ended work worth telling, so this one ended none
// (EndedWork lists the case).
//
// Over an end already decided (Claim.DeathCharged on entry) nothing of the end is recorded
// again: recordEnd records nothing over a decided end, so the decision's record, or its finding
// that the end ended nothing worth recording, stands. Such a report — the sweep's over a
// relaunch the lifecycle refused, or one after a restart, read as from outside the pod or not —
// raises the relaunch the decision raised and adds no record of its own, and nor does that
// relaunch's let-go, whether it runs in this decision or at a wake's turn. Recorded again, the
// record would read the launch's activity anew, and a read the store refused where the
// decision's did not would make a record of a death that cut off no work: one that tells, and
// wakes a role that held nothing to tell it its process died (queueRelaunch).
//
// This is the judgement that the agent behind the claim's Envoy session has ended, so it is where
// the session's clean stop is sent (sessionGone): a connection closing is not — a daemon restart
// closes every stream while the agents run on — and the probe that reaches here is what tells the
// two apart. It is sent before the take-back, so a death whose take-back the store would not write
// still stops its session. A held suspension the death ends is told the stop went (endHeld,
// stopSent), so the one death is one stop. The other places a stop is sent are listed on
// sessionGone.
func (m *Machine) died(ctx context.Context, observation runtime.Observation) error {
	m.log.Warn("supervise: process died", "incarnation", m.claim.Locator.Incarnation, "observed", string(observation.Kind),
		"detail", observation.Detail, "podEnd", observation.PodEnd, "chargedBefore", m.claim.DeathCharged)
	m.claim.LastDeathCause, m.claim.LastDeathAt = deathCause(observation), m.deps.Clock.Now()
	// The pod's own reason for this end is kept on the claim, so the failure the workflow is told
	// of when this death fails it — here, or where the relaunch it raises finds the launch budget
	// spent (relaunchAfterFailure) — names the cause the role never chose, and so does the boot's
	// replay of that failure after a daemon restart (Claim.PodEnd). Each report writes its own, an
	// empty one included, so where died wrote them the pod end and the account above are one
	// report's; a suspension over a dead process writes the account alone
	// (suspendOverADeadProcess). It is written before any branch below returns: each of them
	// persists the claim or leaves it to the next decision's write, and every path out of here has
	// had the end recorded. The end is the kubelet's text, so the claim keeps it as the store keeps
	// a far side's text (storetext.FarSideText): the failure's fact, written from the claim in
	// memory, names the pod end the store holds and a restart's replay reads back. The rule never
	// adds a rune, so the runtime's bound (runtime.PodEndRunes) still holds.
	m.claim.PodEnd = storetext.FarSideText(observation.PodEnd)
	ended := endDied(observation)
	m.recordGoneEnd(ctx, ended, observation.Cause.Kind, false, false, true)
	if held := m.unjudgedRecord(); held != nil && !m.claim.DeathCharged {
		held.retype(m.deps.Clock.Now(), ended, observation.Cause.Kind)
		held.Died = true
		m.carried.ended = false
	}
	m.sessionGone(ctx)
	if err := m.interrupted(ctx, "the process died in the task's turn", observation.OutOfMemory); err != nil {
		return err
	}
	if m.held != nil {
		return m.endHeld(ctx, false, stopSent)
	}
	o := m.endOutcome(runtime.OutcomeProcessDied, "died")
	if m.claim.DeathCharged {
		return m.relaunchDeath(func() error { return m.relaunchAfterFailure(ctx, o, ended, nil) })
	}
	m.claim.DeathCharged = true
	// The death the machine charges is an end of the session's launch (SessionRun), counted in
	// the decision that charges it, once for the one process; an end the policy charges nothing
	// (Charges) — the roll edge's, a resume by Oh My Pi's own lookup that never registered
	// (endOutcome) — is not.
	if Charges(o) {
		m.sessionEnded(diedEnding(slices.Contains(unready, m.claim.State), m.claim.LastDeathCause))
	}
	if m.chargeDeath(o) {
		return m.fail(ctx, failureCause(o), "deaths with work outstanding ran out")
	}
	// This death's launch failure is charged by the first raise of its relaunch that passes the
	// lifecycle check, and that charge records died as the cause pending (relaunchAfterFailure,
	// deathLaunchFailureCharged). Cleared here, with the decision, the cause says no raise has
	// charged this death yet, so a later raise — the next report of the death, or the boot's
	// replay of it after a restart — charges it only where none did. An end the policy charges
	// nothing (Charges) has a relaunch that records no cause, so the one pending is left as it was.
	if Charges(o) {
		m.claim.PendingCause = ""
	}
	// The decision and the count it charged are written here, before the relaunch, because
	// every window that leaves this claim to be reported again writes nothing of it: the
	// lifecycle's refusal of the relaunch below keeps the claim exactly as it stands
	// (relaunchRefused), and a relaunch the wake pacing parks writes nothing until its turn
	// comes (launchNow). A write the store would not take is owed and logged where it fails,
	// and the claim's next decision makes it good (claimWriteFailed); the relaunch goes on
	// under it, since a death that left the claim standing for want of a write would be a worse
	// answer to an outage than a charge written late — and a launch that does run clears the
	// charge with the process it replaces anyway (letGo).
	return errors.Join(m.persist(ctx), m.relaunchDeath(func() error { return m.relaunchAfterFailure(ctx, o, ended, nil) }))
}

// relaunchDeath raises the relaunch a death of the claim's process raises (raise). died raises it
// at every report of the death, and relaunchRecordedDeath at the boot that finds the death
// recorded, so the two raise one relaunch the same way: relaunchAfterFailure under the outcome
// died names for that end (endOutcome), which charges the death's one launch failure where the
// policy charges the outcome (Charges) and is otherwise a launch that charges none and waits no
// backoff. The end from outside the pod the boot replays is no death, and its launch is raised
// without this (relaunchRecordedDeath, launchAfter), so no wake of it is marked.
//
// A wake the raise leaves waiting, in the pacing or behind the pause's gate, is marked as this
// death's relaunch (wake.deathRelaunch), so that a report finding the process running drops it
// and no other launch waiting over the same process (judge). The mark goes on the wake the raise
// parked, read as a wake this call put on the machine, so a raise that the lifecycle recheck
// refused marks none, and nor does one whose launch ran at once and started its process. A launch
// that ran at once and then waits after its try's write is marked too, since that wait is a wake
// this call put on the machine, and it is the death's relaunch waiting: a try parked at its issue
// pod's gate (askPod) waits for its pod's start, and a try the project's pause met after its write
// (pauseHeldTry) waits behind the pause's gate for the pause to end. No report drops either: that
// launch let the dead process go, and the death's charge with it (letGo), so the fence drops every
// later report of that process.
func (m *Machine) relaunchDeath(raise func() error) error {
	before := m.wake
	err := raise()
	if w := m.wake; w != nil && w != before {
		w.deathRelaunch = true
	}
	return err
}

// relaunchRecordedDeath is the RecordedDeath row: a boot finds the claim's record saying the end
// of the process it records is decided (Claim.DeathCharged), and raises again the relaunch that
// end raised, which the restart lost with the memory it lived in (dispatch://INFRA-5472). It is
// the relaunch the sweep's next report of the death would raise (died's charged branch), raised
// without waiting for that report, under the outcome died names for the same end (endOutcome), so
// the two raise one relaunch the same way (relaunchDeath, relaunchAfterFailure). What the death
// ended was recorded, its task taken back and its session stopped by the daemon that judged it,
// and its charge is written: so this charges no death, takes nothing back and stops nothing, and
// the report that comes later decides nothing while the relaunch waits (judge, launchWaits), or is
// fenced off once it has run (fence). Its let-go records nothing either: the replay runs only
// over the decided end, which nothing clears before that let-go but a verdict finding the process
// running, which drops the waiting relaunch with it (judge, dropOutlivedRelaunch), so recordEnd
// returns over the charge, and the let-go's cause is noEnd.
//
// An end from outside the pod decides its process the same way and charges nothing
// (endedFromOutside), and the claim's record of what that end ended says so: it is of the launch
// the claim records and typed as an end from outside the pod (EndedWork.FromOutside,
// decidedFromOutside), where a death's record is not, is of an earlier launch, or is none. Such
// an end is relaunched as that end relaunched it, through launch itself (launchAfter), which
// charges no launch failure and waits no backoff, passing endFromOutside as the let-go's cause;
// no death raised it, so its wake is not marked as a death's relaunch (relaunchDeath,
// wake.deathRelaunch).
// The let-go records nothing over the decided end (recordEnd), so what the next process is told
// is the record the decision left of this launch, which an end from outside the pod always
// leaves (markFromOutside): this end's own, a displacement's that markFromOutside typed, or an
// earlier launch's still untold, which leaveRecord typed as this end's, each keeping its cause.
// Relaunched as a death, it would be charged a launch failure and its backoff for an end that
// charges nothing. A report of the process that reaches the claim before this
// replay is that end again (judge), and raises the relaunch this then finds raised (launchMet).
//
// It raises nothing over a claim whose record moved since the boot read it: a launch started the
// next generation, or a report found the process running, which clears the charge
// (reportedProcess). Nor over one that already holds a launch (launchMet), which is a report of
// the death decided first, nor over a suspension held for the claim, which the report of the
// death ends where it lands (died, endHeld): run here, a launch the burst lets straight out would
// let the process go with the hold (letGo), and the claim would run where it should be suspended.
// The place such a replay carries is given up as the decision ends (Machine.handle), the turn it
// would have taken going to the wake behind it — but for a relaunch a report parked at a later
// place than that one, which moves to it (takeEarlierPlace): a report that came after the boot's
// pass placed the relaunch parks its own place behind every place the pass took in its queue, and
// the relaunch would otherwise lose its owed place. Moving a wake that already waits launches
// nothing a hold would forbid that the wake would not launch at its own let-out, so the move asks
// nothing of a hold.
//
// It writes one line for each claim whose relaunch it raises or moves, which is what the boot's
// count of recorded deaths is read against; endedFromOutside on that line says whether the end
// it relaunches is one from outside the pod. The line of such an end carries no lastDeathCause:
// the claim's last death cause is none, or an older death's, and names nothing of this end.
func relaunchRecordedDeath(m *Machine, ctx context.Context, ev Event) error {
	recorded := ev.(RecordedDeath)
	outside := m.claim.decidedFromOutside()
	relaunching := func() {
		attrs := []any{"incarnation", m.claim.Locator.Incarnation, "generation", m.claim.Generation}
		if !outside {
			attrs = append(attrs, "lastDeathCause", m.claim.LastDeathCause)
		}
		m.log.Warn("supervise: relaunching a process the previous daemon found dead; its relaunch did not survive the restart",
			append(attrs, "endedFromOutside", outside)...)
	}
	switch {
	case m.claim.Generation != recorded.Generation || !m.claim.DeathCharged || m.claim.Locator == nil:
		m.log.Info("supervise: the claim's record moved on from the death the boot read; nothing is relaunched for it",
			"generation", m.claim.Generation, "read", recorded.Generation, "deathCharged", m.claim.DeathCharged)
		return nil
	case m.takeEarlierPlace(recorded.Place):
		relaunching()
		return nil
	case m.launchMet() || m.held != nil:
		m.log.Info("supervise: the recorded death already has its relaunch, or a held suspension that its report ends; the boot raises nothing",
			"launchWaiting", m.launchMet(), "heldSuspension", m.held != nil)
		return nil
	}
	relaunching()
	if outside {
		return m.launchAfter(ctx, false, false, false, recorded.Place, endFromOutside)
	}
	return m.relaunchDeath(func() error {
		return m.relaunchAfterFailure(ctx, m.endOutcome(runtime.OutcomeProcessDied, "died"), noEnd, recorded.Place)
	})
}

// endOutcome is the outcome of the end of the claim's process, where named is the outcome the
// site names for that end of any process — OutcomeProcessDied (died) or OutcomeNeverRegistered
// (registrationDeadline) — and ended is how the process ended, which the line it logs names. It
// is the one place that names the outcomes of two ends, each of a claim that records a session
// and no file, at the generation of a process that never registered as that session
// (dispatch://INFRA-4108), and it logs a line for each:
//
//   - The roll edge (R1), runtime.OutcomeEarlierReleaseProcessEnded: at this generation the fence
//     refused the registration of a process an earlier release started (refusedEarlierRelease,
//     markRollEdge).
//   - A start that had Oh My Pi resume the session by its id itself (R3),
//     runtime.OutcomeResumeByAgentUnregistered: the claim's mark names this generation
//     (Claim.AgentResumeGeneration), and the start ended before it registered as the session, or
//     its registration deadline passed, a registration as another session that the fence refused
//     included. Through a launcher that cannot look the session up, nothing else can resume it,
//     so the next try forgets it, charged nothing either (resumeByID).
//
// A claim whose agent registered as the session records its file (register), so the end of an
// agent that registered and never said it was ready is named as every such end is. Each mark
// names one generation, and the relaunch moves the claim past it.
//
// This names which process ended and decides nothing: whether its end charges is the policy's
// (Charges), which the site's relaunch asks (relaunchAfterFailure). The lines say the end is
// charged nothing because a production check reads them by those words.
func (m *Machine) endOutcome(named runtime.Outcome, ended string) runtime.Outcome {
	o := m.processOutcome(named)
	switch o {
	case runtime.OutcomeEarlierReleaseProcessEnded:
		m.log.Info("supervise: the process an earlier release started, whose registration was refused, ended; its end is charged nothing",
			"session", m.claim.Session, "generation", m.claim.Generation, "ended", ended)
	case runtime.OutcomeResumeByAgentUnregistered:
		m.log.Warn("supervise: a start that had Oh My Pi resume the recorded session by its id did not register; its end is charged nothing, and the next try forgets the session",
			"session", m.claim.Session, "generation", m.claim.Generation, "ended", ended)
	}
	return o
}

// processOutcome is endOutcome's rule, read with no line: the outcome of the end of the process
// the claim records now, where named is the outcome the site names for that end of any process.
// The drop of a death's waiting relaunch reads it to clear only a cause that death's relaunch left
// pending (dropOutlivedRelaunch).
func (m *Machine) processOutcome(named runtime.Outcome) runtime.Outcome {
	g := m.claim.Generation
	switch {
	case g == 0 || m.claim.SessionFile != "":
		return named
	case g == m.refusedEarlierRelease:
		return runtime.OutcomeEarlierReleaseProcessEnded
	case g == m.claim.AgentResumeGeneration:
		return runtime.OutcomeResumeByAgentUnregistered
	}
	return named
}

// deathCause is what the claim records of a death (Claim.LastDeathCause): the daemon's plain
// sentence of its cause where the runtime read one (plainCause), and then the runtime's own account
// of it (deathAccount), so the operator's listing and the notices of a claim its deaths fail open
// with what ended the process and the number it passed (dispatch://INFRA-1117 R9). A death of any
// other cause is the runtime's account alone, as it always was.
func deathCause(observation runtime.Observation) string {
	account := deathAccount(observation)
	if plain := plainCause(observation.Cause); plain != "" {
		return plain + ". " + runtimeDetail + account
	}
	return account
}

// deathAccount is the runtime's own account of a death, behind the verdict it reached, so a cause
// reads as a sentence wherever it is repeated. A runtime that gave no detail leaves the verdict
// alone. The account is a pod's events and the last lines of its log, so it is kept as a far side's
// text (storetext.FarSideText) before the claim, the state, the store and ended work repeat it. It
// keeps the runtime's own bound rather than taking FarSideError's: that bound keeps the last lines,
// which are what name the death.
func deathAccount(observation runtime.Observation) string {
	if observation.Detail == "" {
		return string(observation.Kind)
	}
	return storetext.FarSideText(fmt.Sprintf("%s: %s", observation.Kind, observation.Detail))
}

// AbandonedSession is a session a claim stopped resuming: the id and transcript path it recorded
// for it, why it was left behind, and when. Why is the sentence whoever abandoned it wrote — the
// failure of a retried claim whose provider refused the session's last turns, the reason an
// operator's retry gave, the runtime's account of a session no store holds — and it is what the
// agent that replaces the session is told, so it reads the daemon's own record of what happened
// rather than a sentence invented for the prompt.
type AbandonedSession struct {
	Session     string    `json:"session"`
	SessionFile string    `json:"sessionFile,omitempty"`
	Why         string    `json:"why"`
	At          time.Time `json:"at"`
	// Agent is the agent whose session it was (Claim.SessionAgent when the claim left it), "" for
	// a claim that recorded none. The agent the session is told to is the agent the claim records
	// when it is told, which a start for another agent changes even where it leaves no session of
	// its own behind: the session before is the earlier agent's then, lost before that start. So
	// whether it was the told agent's own is read at the telling (OfAnotherAgent, abandonedTask),
	// not decided where it was left.
	Agent plan.AgentID `json:"agent,omitempty"`
	// Told is whether the agent that replaced the session has been told of it, so it is told in
	// the first task it actually takes and in no later one, and ToldBy is the delivery whose
	// confirmation told it, as confirmCarrying states. A sentence told twice is the harmless way
	// round, where losing it strands a worker reading an empty transcript as a fresh start
	// (dispatch://INFRA-714).
	Told   bool   `json:"told,omitempty"`
	ToldBy string `json:"toldBy,omitempty"`
	// Released is when an operator's release freed the names of this session (Machine.ReleaseNames),
	// zero while the table holds them: the boot holds no name of a released session again (store's
	// recordedNames), and the record of where the session went stays.
	Released time.Time `json:"released,omitzero"`
	// ReadyNamed is whether the line that names the project controller's fresh session beside
	// this one has been written, at that session's first ready (the table's ready,
	// dispatch://INFRA-2045 R4), so the line is written once for each replacement.
	ReadyNamed bool `json:"readyNamed,omitempty"`
}

// Tells is whether a prompt to this claim's agent must still name the session the claim
// abandoned: one was abandoned and it has not been told yet.
func (a AbandonedSession) Tells() bool { return a.Session != "" && !a.Told }

// OfAnotherAgent is whether the session was another agent's than agent, the agent the claim
// records as its session's now (Claim.SessionAgent): both are recorded and they differ. That
// agent is new on its step and is told so (abandonedTask), not that a session of its own was
// lost. A claim that recorded no agent then, or records none now, tells the session as its
// agent's own.
func (a AbandonedSession) OfAnotherAgent(agent plan.AgentID) bool {
	return otherAgent(a.Agent, agent)
}

// sessionGone tells the daemon to stop the Envoy session this claim recorded, now that no process
// stands behind it. Three decisions tell it, each only once the process has ended: a death a probe
// judged (died), before the take-back; a suspension over a process a report found gone
// (suspendOverADeadProcess), once its take-back has landed and its suspension's record has landed
// or failed owed, ahead of the runtime's stop of that process; and a suspension whose stop ended a
// live process (suspendNow, letProcessGoFor and a root's exit, through suspended), once the
// runtime's stop has returned, since both runtimes answer only when the process has ended, and
// once the suspension's record has landed or failed owed: suspendNow stops the process before its
// record and tells it after that record, and letProcessGoFor and a root's exit stop the process
// after the record and tell it after that stop (stopRecorded, makeStop). A decision that sends it
// itself tells letProcessGoFor so (stopSent), so the death or the found-gone process it ends is one
// stop. Nothing else tells it: a failure (fail), a worker's exit (retire) and the registration
// deadline's retirement end a process and send no stop. A death whose relaunch the wake pacing
// parked keeps the dead process's locator until the wake's turn (waitOnMachine), so a suspension
// that arrives meanwhile stops that process again and sends a second stop. The first runs on a
// goroutine nothing in the decision waits for (Deps.SessionGone), so it may still be in flight or
// may have failed, and the second can find the dead process's registration still there. The second
// is told, as every stop is, once the process has ended, and before any relaunch has registered,
// since the relaunch was still parked when the suspension came. The delete's two conditions then
// guard a relaunch's registration as they do for any stop: cleanSessionStop
// (internal/daemon/daemon.go) says what they keep.
//
// The daemon dates the stop when it is told, and the listener keeps a registration written after
// that moment. Told after the process has ended, the stop comes after the process's last
// heartbeat, so the listener deletes the registration rather than reading the session live for
// the rest of its window, and a message to a released role finds the session gone and raises the
// wake that brings it back. A death's stop is sent whether or not the take-back and the write that
// follow it land, because the process has ended either way, and a found-gone process's is sent
// whatever the runtime's stop of that process answers, for the same reason. A found-gone process's
// and suspendNow's wait for the suspension's record: a record the store refuses builds the claim
// again over a row that still records the process, whose end the next observation finds and tells
// (died). A stop the runtime refused, of a process no report found gone, sends nothing: that
// process may still run, and deleting its registration would leave a live agent unreachable until
// its next heartbeat wrote it again.
//
// It reads the session id from the claim before anything clears it (forgetStored), and a claim
// that recorded none — never registered, or already forgotten — has nothing to stop. A relaunch
// of the claim registers the same session again — in the same decision after a death, or at a
// later wake after a suspension — which is the state the listener should then read, so the stop
// says what is true when it is sent.
//
// A claim that records a session it does not hold sends no stop (holdRecorded, plan E's t-e-54).
// The stop deletes the registration the listener holds for the session id, whichever process
// wrote it last (cleanSessionStop reads its client instance id first), and where another claim
// holds the id its live process can be that writer, as after a rollback: the stop of this claim's
// ended process would delete the registration of a process it never ran, and that claim's role
// would read gone until the next heartbeat. The boot suspends such a claim (the merge of
// cybermonklabs/legion#4088 into #4220 made that suspension send a stop), so the stop is held as
// a publish to the claim's role is (outbox.publish). A store that does not answer sends nothing
// either, since whose registration the id names is then unknown; the registration lapses when its
// record expires, the wait the session had before the stop existed. A claim holding its session
// is stopped as before (R9): with names this machine has admitted already (Machine.heldNames) it
// asks nothing of the store, and with names it has not, as after a restart, which NewMachine
// starts with none of, it asks the store once, and a store that does not answer then sends no
// stop for it either. That ask runs on a context the decision's end does not cancel, bounded by
// the store write's own timeout (Machine.write): the daemon's stop must not cut a clean stop
// short (sessionStop.send says why), and a hold cancelled mid-ask would send none.
func (m *Machine) sessionGone(ctx context.Context) {
	m.sessionGoneOf(ctx, m.claim.Session, m.claim.SessionFile)
}

// sessionGoneOf is sessionGone for the session and its file a decision read off the claim before
// its let-go (processStop): the claim may have moved on from them by the time the record that
// let-go waits for is written.
func (m *Machine) sessionGoneOf(ctx context.Context, session, file string) {
	if m.deps.SessionGone == nil || session == "" {
		return
	}
	if err := m.holdRecorded(context.WithoutCancel(ctx), session, file); err != nil {
		if errors.Is(err, errHoldUnanswered) {
			m.log.Warn("supervise: no clean stop of the Envoy session: the store did not answer whether the claim holds it",
				"session", session, "error", err)
			return
		}
		m.log.Info("supervise: no clean stop of the Envoy session of a claim that does not hold it",
			"session", session, "error", err)
		return
	}
	m.deps.SessionGone(session)
}

// forgetSession drops the session the claim records now, leaving the claim as one no agent has
// registered for: the next launch is a fresh spawn that provisions its workspace anew. It records
// the session it drops as abandoned and applies the forget to the machine's memory and the claim's
// stored fields (forget).
//
// It runs after the old process's record is written, and on a claim that runs nothing — queued,
// suspended, failed or retired — whose process was already let go, or that never had one, so no
// let-go writes a record of that process later. A let-go records nothing for a claim that records
// no process (recordEnd), so the next record written is of the fresh session's own process.
//
// why is the sentence the abandoned session is recorded under, which can carry a runtime's or a
// provider's text, so it is kept as a far side's error text is (storetext.FarSideError).
func (m *Machine) forgetSession(why string) {
	m.forget(m.abandonedSession(why))
}

// forget applies a forget to the machine in the order its two halves require:
// forgetMemory reads the session and the ended-work record the claim holds and logs what the old
// session's process ended, then forgetStored clears them and marks the record told, so the memory
// half runs first.
func (m *Machine) forget(abandoned AbandonedSession) {
	m.forgetMemory(abandoned)
	forgetStored(&m.claim, abandoned)
}

// abandonedSession is the record of the session the claim holds now, left behind for why, or the
// zero value where the claim holds none (so an earlier abandoned session the claim keeps is not
// overwritten). why is the sentence the abandoned session is recorded under, which can carry a
// runtime's or a provider's text, so it is kept as a far side's error text is
// (storetext.FarSideError).
func (m *Machine) abandonedSession(why string) AbandonedSession {
	if m.claim.Session == "" {
		return AbandonedSession{}
	}
	return AbandonedSession{
		Session: m.claim.Session, SessionFile: m.claim.SessionFile, Why: storetext.FarSideError(why), At: m.deps.Clock.Now(),
		Agent: m.claim.SessionAgent,
	}
}

// forgetMemory applies the forget's memory-only state to the machine; forget runs the stored-field
// changes beside it (forgetStored). Where a session is dropped (abandoned names one) the cause of an earlier
// forget the machine kept for the fresh agent's launches goes with it (Machine.lostCause; one that
// drops nothing keeps it), and the record of what the old session's process ended, if it still
// tells, is logged as not told to the fresh agent — the stored change that marks it told is
// forgetStored's. The cache of names the machine holds is dropped and the admitted session with it:
// the names are of the session just let go, which an operator's release may free for another claim
// (ReleaseNames), so keeping them would let this claim register that session again without asking
// the store.
func (m *Machine) forgetMemory(abandoned AbandonedSession) {
	if abandoned.Session != "" {
		m.lostCause = ""
		if e := m.claim.EndedWork; e.Tells() {
			m.log.Info("supervise: the claim abandons its session, so the record of what the old session's process ended is not told to the fresh agent; the abandoned session's sentence says that work is gone",
				"session", m.claim.Session, "cause", e.Cause, "ended", e.Generation)
		}
	}
	m.heldNames = nil
	m.admitted.Store(nil)
}

// forgetStored makes on c every stored-field change of forgetting the session the claim records:
// the session and its file are cleared, and where c holds one to leave — abandoned names it — the
// session is recorded as abandoned, with why it was (AbandonedSession), since nothing else keeps
// where it went and the fresh agent is told of it in its first task (abandonedTask). The turns
// reported for that session go with it (Claim.TurnOutcomes): the next agent is one the provider has
// refused nothing of, so the claim's run of refused turns starts again. The mark of a start Oh My
// Pi resumed by the session's id goes with it too (Claim.AgentResumeGeneration).
//
// It changes c alone. forget runs the memory-only state beside it (forgetMemory).
//
// A fresh session is not told the old session's record of what the last let-go of its process
// ended (EndedWork): a record that still tells is marked told, by no delivery (ToldBy empty), so no
// take-back of a confirmation ever untells it (moveTelling). The abandoned session's sentence
// already says that the turns, tool calls, subagents and background jobs of the old session are
// gone, and the fresh agent started none of them, so the record's sentence would tell it that work
// it never had has stopped. A record that tells beside an abandoned session that tells is therefore
// always one of the fresh session's own processes, and each reader tells both: the prompt's
// composer (Delivery.message), the delivery of the record alone (queueRelaunch), and the ready's
// sentence for an architect's catch-up (the daemon's applyTerminal). A delivery of the record alone
// that the claim still holds has nothing left to say, and its next send retires it (sendPending).
//
// It puts the claim's run of provider-error turns back to zero as well (Claim.ProviderErrorRun).
// The run counts the turns one session had refused in a row, and the new session has had none, so
// the project's controller can be told again if the new one goes the same way — which is what makes
// a fresh session a recovery the controller can repeat (api's freshSession). Without it a claim
// that was told once would never be told again until a turn of it ended with no error at all. The
// session's run of ended launches goes with it too (Claim.SessionRun): the new session has ended no
// launch and finished no turn.
func forgetStored(c *Claim, abandoned AbandonedSession) {
	if abandoned.Session != "" {
		c.Abandoned = abandoned
		if e := &c.EndedWork; e.Tells() {
			e.Told, e.ToldBy = true, ""
		}
	}
	c.Session, c.SessionFile = "", ""
	c.AgentResumeGeneration = 0
	c.TurnOutcomes = nil
	c.ProviderErrorRun = 0
	c.SessionRun = SessionRun{}
}

// fail puts the claim where nothing relaunches it: its timers stop, its locator goes, and the
// pending delivery stays for whoever decides what happens next — the round it is in stays too,
// so an ask the worker never read is still the round's to end. A process the claim still
// records — found dead, or never stopped — is suspended, so nothing of it keeps holding what it
// ran on until the tree closes.
//
// The failure is written first, and the process is stopped, its capability revoked and its
// session's registration stopped only once that write has landed or failed owed (afterRecord): a
// failure the store refuses stops nothing, and the claim is built again over its row, which records
// the process still running. A stop the runtime refuses once the failure is written is logged and
// recorded as a process the runtime may have left running (stopUnconfirmed), and the claim fails
// all the same (stopRecorded).
//
// cause is the word for what failed it, from the site that decided: it is written with the
// sentence and the moment, and the pending cause this call has just consumed is cleared, since
// the episode it named has ended here (Claim.PendingCause). The process it lets go is recorded
// as ended by the failure, under that sentence (endFailed, recordEnd), unless the decision that
// failed it already recorded that process's end — a death's (died), a last prompt retirement's
// (chargePrompt) or a registration deadline's (registrationDeadline).
//
// why is the failure's sentence, which can carry a launcher's or a provider's error text ("launch
// failures ran out: …"), so the claim, the store, the state and the record of what the process
// ended all hold it as a far side's error text is kept (storetext.FarSideError). The line that
// met that error logs it whole (launchTries' "launch failed", logFarSideError).
func (m *Machine) fail(ctx context.Context, cause FailureCause, why string) error {
	why = storetext.FarSideError(why)
	loc := cloneLocator(m.claim.Locator)
	after := m.letGo(ctx, endFailed(why))
	if loc != nil {
		after.stops = []processStop{{loc: loc}}
	}
	m.claim.State, m.claim.Failure = StateFailed, why
	m.claim.FailureCause, m.claim.FailedAt = cause, m.deps.Clock.Now()
	m.claim.PendingCause = ""
	// Nothing relaunches a failed claim: a retry, even of the same start row, is a new decision.
	m.claim.endSignOffMark()
	m.log.Error("supervise: claim failed", "cause", string(cause), "why", why,
		"launchFailures", m.claim.Budgets.LaunchFailures,
		"deaths", m.claim.Budgets.Deaths, "promptFailures", m.claim.Budgets.PromptFailures,
		"promptRetires", m.claim.Budgets.PromptRetires)
	m.awaitRecord(after)
	return m.durableWrite(ctx, StateFailed, m.persist)
}

// farSideErrorInFull is the message of the lines that carry a far side's whole error, in parts,
// where the line that met the error keeps only its start (logFarSideError, storetext.LogWhole).
// Each part names that line's own message as "of".
const farSideErrorInFull = "supervise: a far side's error in full; the line it is of keeps its start"

// logFarSideError writes msg at level with args and then "error": err's text as the claim keeps a
// far side's error text (storetext.FarSideError), so the line holds no more of a relayed command's
// output than the store does and stays within what one log entry takes. It returns that text, so a
// caller that keeps the error keeps the text its line carries. The whole text follows as
// storetext.LogWhole writes it, under farSideErrorInFull rather than msg, each part with "of": msg
// and then args: a reader that counts msg counts one line for each error, however long, and a
// reader of the whole text joins the parts to their line by "of" and args. Nothing of the far
// side's answer is lost, only moved.
func (m *Machine) logFarSideError(ctx context.Context, level slog.Level, msg string, err error, args ...any) string {
	text := err.Error()
	kept := storetext.FarSideError(text)
	args = slices.Clip(args)
	m.log.Log(ctx, level, msg, append(args, "error", kept)...)
	storetext.LogWhole(m.log, farSideErrorInFull, text, append([]any{"of", msg}, args...)...)
	return kept
}

// release asks the runtime to let go of everything it holds for the claim — the process, when one
// runs — before the claim's record of its end, while View says the process is being stopped and
// the claim still shows the state it is leaving (ClaimView.Stopping). It is the release of the
// operator's stop, the tree's, the issue's and the operator's close (end), whose refusal is the
// decision's: it changes nothing, so the stop or the close can be asked again. A worker's exit
// releases its claim once the retirement is written (retire).
func (m *Machine) release(ctx context.Context) error {
	defer m.stoppingProcess()()
	if err := m.deps.Runtime.Release(ctx, runtime.Known{Claim: m.claim.Token, Locator: m.claim.Locator}); err != nil {
		return fmt.Errorf("release %s: %w", m.claim.Token, err)
	}
	return nil
}

// suspendProcess asks the runtime to stop the claim's process and keep its session, and lets the
// stopped process go, for the next launch of the same session to wait out, recording what it
// ended under cause (letGo). It is the stop of a decision that replaces the process in the same
// decision — the registration deadline's and a prompt retirement's whose budget is not spent —
// whose record is the relaunch's own claim write. The runtime's stop comes first, as it always
// has: a suspension that fails is the decision's refusal, so the claim keeps its process and
// nothing is let go or written. What the let-go ends outside the machine — the revocation of the
// process's enrollment and the stop of its session's registration — waits for that record, as a
// launch's own let-go does (awaitRecord, launchNow): it is made once the write lands or fails
// owed, and not at all where the store refuses it, so a refused record leaves the capability and
// the registration standing for the process the row the machine is built again over still records
// (recorded, settleRefusal). Every way the relaunch goes writes the claim: the try's launching
// write (writeTry), a park in the wake pacing or at the project pause's gate, which writes the
// claim launching with no process (waitOnMachine), and a lifecycle check that refuses the relaunch,
// which writes the claim launching for its retry or suspended for its tree's close
// (relaunchRefused).
//
// A decision that ends the process acts outside the machine only once its record is written: one
// whose stop is best effort writes before it stops (suspended, fail, retire), and a suspension of
// a live process and a stop or a close stop first, a refusal of that stop being the decision's,
// and write after (suspendNow, end).
func (m *Machine) suspendProcess(ctx context.Context, cause string) error {
	if err := m.deps.Runtime.Suspend(ctx, *m.claim.Locator); err != nil {
		return err
	}
	m.awaitRecord(m.letGo(ctx, cause))
	return nil
}

// retire ends the claim: nothing of it runs any more and nothing relaunches it. The round it was
// in goes with it (clearUpdate): a retired claim runs nothing on the pod a round is opened over,
// so a round left recorded on it would be read against whatever pod the replacement makes — the
// daemon's sweep would find a round nothing can answer, and tell the issue its work was lost at
// every tick for the rest of the tree's life. The ask that round left owed goes with the round
// (dropsUpdateTask): nothing of this claim will ever answer it, and no send of this daemon
// carries it (sendPending drops it), so an ask left pending would only stand in the stored row
// of a retired claim until the retry's ready dropped it. An ask a turn confirmed is left where
// it is, as it is at every other end of a round: that turn is the worker's, and settle retires
// the delivery once the claim is no longer working.
//
// The stop is one write. The drop is decided before the round's fields go, so the write that
// follows carries the claim exactly as it is ending — retired, in no round — together with the
// delete of the ask it is ending with (retirePending's RetireDelivery, one transaction).
// Dropping first and clearing afterwards stores the retired claim twice, and the first of the
// two is the claim the paragraph above forbids: retired, and still recording its round. A
// crash or a failed write between them would leave exactly that behind.
//
// What the retirement ends outside the machine follows that write, once it has landed or failed
// owed (afterRecord): the process's capability is revoked and its session's registration stopped.
// released says where the runtime's release of the claim comes. The operator's stop, the tree's,
// the issue's and the operator's close released it before the retirement (releaseMade, end), and a
// release the runtime refused ended those decisions with nothing changed. A worker's exit releases
// it after the retirement (releaseOwed), best effort: the runtime is asked to let go of everything
// it holds for the claim — the process the claim recorded, saved before letGo cleared it, when one
// ran — and a release it refuses then is logged and the claim stays retired (stopRecorded). A
// retirement the store refuses acts on none of it, and the claim is built again over its row.
//
// A retirement records what the process it lets go ended under cause (letGo), and its one write
// above carries the record (persist, or retirePending's transaction), as every let-go's own write
// does (recordEnd). A stop passes its own cause (endStopped), whose comment names every retry
// that relaunches a stopped claim on the session it records, so the turn the stop cut off and the
// background work it ended are told to that session's next turn (relaunchSentence). The tree's
// or the issue's close and the agent's own exit pass noEnd: each ends the claim's work on
// purpose, so a record left on it would tell a later start of the claim that work it ended on
// purpose was lost.
//
// A launch the claim's issue pod's gate holds leaves it as this retirement's at the end of the
// decision, so the start the gate grants next names a retirement as what ended its wait
// (endPodPark, podRetirement).
func (m *Machine) retire(ctx context.Context, cause string, released bool) error {
	loc := cloneLocator(m.claim.Locator)
	after := m.letGo(ctx, cause)
	if !released {
		after.stops = []processStop{{loc: loc, release: true}}
	}
	m.awaitRecord(after)
	m.claim.State = StateRetired
	// A retired claim leaves its step suspension: it is no longer suspended for a step's own agent,
	// so a start that names no agent acts on it (Claim.StepSuspended).
	m.claim.StepSuspended = false
	drops := m.dropsUpdateTask()
	if drops {
		m.log.Info("supervise: the claim retires holding its round's ask, which nothing of it will answer; the ask goes with the round",
			"round", m.claim.UpdateRound, "delivery", m.claim.Pending.ID)
	}
	m.clearUpdate()
	// The move into retired ends the message mark and the sign-off mark (the store's PutClaim
	// clears them with this write): nothing waits for the claim now, and its token's next run is
	// another run's, which the start that brings it back marks afresh with a newer row.
	m.claim.MessageMarkAt = time.Time{}
	m.claim.endSignOffMark()
	if drops {
		if err := m.retirePending(ctx); err != nil {
			return err
		}
	} else if err := m.persist(ctx); err != nil {
		return err
	}
	// Every drop of a delivery answers the question a restart armed for it; a retired claim is
	// answered nothing there (answerAskFirstAfterDrop).
	return m.answerAskFirstAfterDrop(ctx)
}

// releaseMade and releaseOwed are retire's released: the decision released the claim through the
// runtime before its record (end), or the release follows the record (a worker's exit).
const (
	releaseMade = true
	releaseOwed = false
)

// letGo ends what the machine had with the claim's process: no timer watches it — the ladder's
// wait after a provider error among them (providererror.go) — no relaunch waits on one
// (relaunchLater), no wait for a pod's update round stands, nor the pod it was for
// (podRoundWaiting, awaitsPod: a suspension, a retirement or a failure of the waiting claim ends
// that wait, and every launch, whatever raised it, keeps the pod through its own try, launchNow),
// no wake of the pacing waits its turn (reserveWake), no launch waits at its issue pod's gate,
// whose start leaves the gate at the end of the decision for what the decision left of the claim
// (endPodPark) — the launch it was to make is the one this end replaces, and the credit of the
// refresh gate a refresh of the stale-plugin lane held for that wake goes back at the end of this
// decision, which is where a credit whose wake is gone goes back wherever that wake went
// (endRefreshLane, dispatch://INFRA-2712 R1) — no send talks to it, no prompt of the pending task
// waits on a
// result from it (Machine.outstanding: the process that would answer is gone, and the next one
// is sent the task anew), no suspension is held for its turn,
// no stale-plugin relaunch waits for that turn either (refreshPlugin) — the process it was to
// replace is gone — no compaction runs against it (Machine.Compact, whose end then finds the
// claim records none and answers ErrCompactProcessGone, giving it back nothing and sending
// nothing: ownsCompaction), and none that a gone verdict dropped with it is kept for this
// record any more (lostCompaction) — and the process the claim records, when it records one,
// moves into previous — the claim no longer runs it (it was stopped, found dead, or left
// behind), and the next launch of the same session waits it out. The identity of the turn that
// process was running goes with it (turnsDelivery): a turn whose process is gone ends by a line
// of its own rather than by turnEnded, so nothing is left to read it, and a later turn must never end
// naming the delivery of a turn that died with its process. So does the record a busy answer
// made of that turn (busyTurn): the question it arms has no process left to answer it, and the
// next process is sent the task anew. What the runtime last reported of that process goes with it
// too, and what was charged for its death with that (processGone, Claim.DeathCharged): the claim
// records no process for a report to be about, and the one the next launch starts has been
// reported nothing and charged nothing. So does the repository that process works
// (Claim.WorkingRepository), which describes no process once the claim records none. The clear
// of the charge and of that repository reaches the store with the write every caller of this
// makes of the claim it leaves — the launch that records the new process, the suspension, the
// retirement, the failure — so neither outlives in the store the process it was made for.
//
// Before any of that, what the process ended is recorded for cause, the caller's reading of why
// it lets the process go (recordEnd): the turn it was in, whether that turn was the pending
// task's, and the background work its own activity report named. It is read here, first,
// because everything it reads goes with the process below, and the launch that follows clears
// the report. noEnd records nothing. The mark of a task taken back from that process's turn goes
// with the process too (cutTurnOf), and so does the mark of a task sent again to it after a read
// found it running (EndedWork.SentAgain): the next process is sent the task anew, and its prompt
// says nothing of a process read wrongly as ended. So do the marks of the sentences a prompt to
// it carried (carried): the next process has been sent nothing yet. So does the copy of the news
// of the approved design that a prompt to it carried, on a task no turn confirmed
// (Delivery.Carried, copyTurnNews, which writes none once no prompt is outstanding): no turn of
// that prompt can start any more, so a turn of the next process's own, after a restart, is never
// taken for it (unsentNews). The copy goes in memory here and, where it changed, reaches the
// store at the next write of the delivery, which settle makes before the next decision (unsaved).
//
// A confirmation that rests on a send whose answer has not come (sendUnproven) — the task's own
// send still in flight, or held prompts alone — is taken back here, before the send and the
// prompts outstanding are forgotten. Only that answer could say whether the turn was the task's
// (turnAnswers, settle): the turn may have been an Envoy notice's while the send was still adopting
// the working copy, or while Oh My Pi still held the prompt. Once the send is forgotten its outcome
// is fenced out (fenceOutcome), so a
// confirmation left standing would be retired as served by the settle after the let-go, and a
// suspension that keeps the task — an operator's, a release's — would resume with nothing to send.
// So is a confirmation in doubt that a build from the store or a restart's question left
// (Machine.restoredDoubt) with no acknowledged prompt of the task outstanding: only the task's own
// result could settle it, and the process that would send that result is going. The doubt goes with
// the let-go either way, since what it waits on goes with the process: a confirmation an
// acknowledged prompt backs stands, as it does with no doubt.
// Taken back, the task is owed and goes again to the next process: told twice where the turn was
// its own, never not at all, as recordEnd has already untold it (untellInFlight). A path that takes
// the task back from a turn first (interrupted) leaves no confirmation for this to find. The
// take-back is memory's until the caller's claim write, which carries the delivery with the claim
// in one transaction (carriesPending): written apart, a stop between the two writes would restore
// a stopped claim whose unsent task reads as served.
//
// What it ends outside the machine it does not do itself: it answers it, as the afterRecord its
// caller acts on. That is the revocation at the broker of the enrollment it takes off the claim,
// and the stop of the pod-session registration the machine keeps for the process, with the marks of
// that process's hello, its identity and its enrollment's send (Machine.registration, identity,
// enrollmentSent, helloKey), which stay set until then. A decision that ends the process — a
// suspension, a retirement, a failure — acts on it once its own record is written (awaitRecord), so
// a record the store refuses leaves the capability and the registration standing for the process
// the row the machine is built again over still records; a launch's let-go acts on it once the
// launching write is made (launchNow), and so does the stop of a replacement, whose record is the
// relaunch's write (suspendProcess).
func (m *Machine) letGo(ctx context.Context, cause string) afterRecord {
	m.recordEnd(ctx, cause, "", false, false, false)
	m.disarmAll()
	m.relaunch, m.podRoundWaiting, m.awaitsPod = nil, false, nil
	m.wake = nil
	if m.sendUnproven() {
		cleared, _ := m.takeBackConfirmation(m.claim.Pending)
		m.unsaved = true
		m.carryTakeBack(cleared)
	}
	m.forgetSend()
	m.forgetOutstanding()
	m.clearRestoredDoubt()
	if p := m.claim.Pending; p != nil && m.copyTurnNews(p) {
		m.unsaved = true
	}
	m.held, m.heldLaunch = nil, false
	m.staleRelaunch = nil
	m.busyTurn = false
	m.turnsDelivery, m.cutTurnOf, m.carried, m.claim.EndedWork.SentAgain = "", "", sentences{}, ""
	m.compacting, m.lostCompaction = nil, nil
	m.processGone, m.goneDeath, m.claim.DeathCharged = false, runtime.Observation{}, false
	after := afterRecord{forgetProcess: true}
	if enrollment := ClearEnrollment(&m.claim); enrollment != nil {
		after.revoke = []Enrollment{*enrollment}
	}
	if m.claim.Locator != nil {
		m.previous, m.claim.Locator = m.claim.Locator, nil
	}
	m.claim.WorkingRepository = nil
	return after
}

// judge acts on what a probe or the sweep says about the claim's process. alive is what a live
// process means to the caller; an uncertain one, or a runtime that could not answer, is asked
// again after the given wait on the given timer — and is never read as alive or gone.
//
// Nothing is judged at all while a launch the pacing holds waits over the process the observation
// is about (launchWaits), but for the one verdict the next paragraph drops the launch for: its
// turn replaces the process (wakeNow). A second report of the one death is charged no second
// death wherever it is judged (died), but acted on here it would charge a second launch failure
// and replace the wake with a fresh token at the back of the queue, so a claim with work
// outstanding would fail before launch_failure_limit real failures and wait out another paced
// turn to do it. The same holds for every other verdict over any other launch: a process found
// stale, displaced, uncertain or alive says nothing the relaunch this wake holds does not
// already answer.
//
// One verdict undoes what such a wait was raised for: a report that finds the process running
// while the relaunch of a death died decided of it (chargedDeath) waits for its turn, in the
// pacing or behind the pause's gate (wake.pause). The death is over, as a read ends it
// (reportedProcess), so its relaunch goes with it whatever holds it (dropOutlivedRelaunch,
// dispatch://INFRA-1117/comment/80daf46d-7ffd-4020-b51f-63fedd02182e): the wake is dropped, its
// place in the pacing or the gate's own stop of the claim given up, and the process watched
// again, and the report is then judged as one over no waiting launch. Left waiting, the relaunch
// would replace a live process at its turn, or at the pause's end, and let it go for the death's
// cause, which that let-go records afresh over the record the report ended (EndedWork.Outlived),
// so the relaunched role would be told a death that never came. The relaunch is read before the
// clear, which ends the charge it is read by, and dropped in memory with the clear, before the
// clear's write: a write the store refuses leaves the next report no relaunch to let run. A
// relaunch that has started is no waiting one, its parked start at the issue pod's gate
// (wake.park) among them: it let the process go, and the fence drops every later report of that
// process. The relaunch is told by the mark its raise put on its wake (wake.deathRelaunch,
// relaunchDeath), never by its kind or its words: a wake no death raised — a stale-plugin refresh
// (refreshPlugin), a stale registration's relaunch (staleRegistration), parked over the death
// whose own relaunch the lifecycle refused — is left to its turn, since the live process still
// owes it what it was raised for, and the report is judged as one over a waiting launch.
//
// The report this guard answers is the runtime's sweep (observe), which observes the process
// whatever the claim is doing. The four other paths that report one — a closed connection
// (closed), the boot interval (bootInterval), the probe timer (reprobe) and the registration
// deadline (registrationDeadline) — ask the runtime through probe, whose own guard stops each of
// them inside the wait: no call is made, and nothing arms the probe interval there. So the pair
// covers every path, one report here and four in probe. The guard stays in the judgement rather
// than in the fence because it answers every verdict the sweep can carry — gone, stale,
// displaced, uncertain, alive — where each of them is acted on.
//
// Every report is recorded as what the runtime last reported of the process the claim records
// (reportedProcess), the ones this guard drops included: the guard decides what is acted on,
// not what the daemon last heard of the process. A park a stale address raised is the window
// that turns on it — that verdict found the process alive, so it cleared the record, and the
// process can die under the park — and a claim the refusal at the park's own turn leaves
// stored working over that dead process is told from one in a turn by this record alone
// (Claim.ProcessGone). Recording it changes nothing while the launch waits, since both doors
// read that launch first and a launch that runs clears the record with the process it lets go
// (api's relaunchWaits, launchNow, letGo).
//
// What that record is read for is written where it is applied (Claim.ProcessGone). The separate
// record of the charge that keeps one dead process to one death is durable, and so is the
// record's judgement of that death (EndedWork.Died), so a report that clears either is written
// here, before the guard below: the claim's process is running, the charge and the judgement
// standing in the store are of a death that is over, and the window this guard drops is one
// where nothing else writes the claim (Claim.DeathCharged, died). A write the store would not
// take ends the report, and what the report would have done goes with it: judge returns above
// the guard and the verdict below it, so the sweep's own work on this observation is not run at
// all — no waiting delivery sent to the live claim it found, no ask whether an unanswered turn
// is over (observe, table's onObservation row), and no death, displacement or repoint charged
// from any other verdict. The next report of the same process repeats nothing of the write: the
// clear is already made in memory, so reportedProcess reports none to write. The write is owed
// where it failed, and the claim's next decision makes it good (claimWriteFailed, repair), as
// died's is; the sweep observes the process again at its next pass, and that report is judged
// whole.
//
// A running verdict over a process a gone verdict took for dead during a compaction gives the
// claim that compaction back (returnDroppedCompaction, which says at which verdicts and what each
// gives back). The return is made after the death's relaunch is dropped and the clear written, so
// the task a give-back owes reaches the process kept rather than waiting on a launch that no
// longer comes, and before the guard, since a launch that waits for any other cause holds the
// task back itself (sendPending's launchWaits). A clear whose write failed ends the report before
// the return (returnDroppedCompaction says when a later verdict makes it, and what a refused write
// leaves). A give-back that lets the process go — a held suspension it runs, or a stale plugin's
// relaunch held for the compaction's end (afterTurn) — leaves this an observation of a process the
// claim no longer records, so judge returns nil there: such an observation decides nothing more,
// as the fence decides one (Machine.fence).
func (m *Machine) judge(ctx context.Context, observation runtime.Observation, alive func(context.Context) error, again TimerKind, after time.Duration) error {
	waitingRelaunch := m.launchWaits() && m.wake.deathRelaunch && m.claim.chargedDeath()
	if cleared, delivery := m.reportedProcess(observation); cleared {
		if waitingRelaunch {
			m.dropOutlivedRelaunch()
		}
		if err := m.writeCleared(ctx, delivery); err != nil {
			return err
		}
	}
	incarnation := m.claim.Locator.Incarnation
	if err := m.returnDroppedCompaction(ctx, observation.Kind, false); err != nil {
		return err
	}
	if loc := m.claim.Locator; loc == nil || loc.Incarnation != incarnation {
		return nil
	}
	if m.launchWaits() {
		m.log.Info("supervise: an observation of the process a waiting launch replaces decides nothing; its turn replaces that process",
			"incarnation", observation.Locator.Incarnation, "observed", string(observation.Kind),
			"detail", observation.Detail, "due", m.wake.due())
		return nil
	}
	switch observation.Kind {
	case runtime.Alive:
		if m.claim.UncertainStreak > 0 {
			m.log.Info("supervise: process alive again", "after", m.claim.UncertainStreak)
			m.claim.UncertainStreak = 0
			if err := m.persist(ctx); err != nil {
				return err
			}
		}
		return alive(ctx)
	case runtime.Gone, runtime.NotRecordedProcess:
		// The process is gone either way the verdict splits, so a compaction running over it
		// loses it here, before anything else is decided (compactionLostProcess): the relaunch
		// below can be one the wake pacing parks, which writes nothing of the claim and so
		// leaves its end nothing else to read. The record of what that process's end cut off
		// still reads the compaction, until a turn starts or ends over the claim, the let-go
		// clears it or a verdict that finds the process running after all gives it back
		// (Machine.lostCompaction, recordEnd, returnDroppedCompaction).
		m.compactionLostProcess()
		// A gone process cannot start a turn, so any wait for an outstanding prompt's turn ends
		// here too (TimerTurn), before the verdict splits: a relaunch the lifecycle recheck
		// refuses keeps the claim over its dead process (relaunchRefused), and leaving that
		// timer armed would charge a prompt failure for a process that no longer exists — for
		// an end from outside the pod, a displacement and a death alike (a death is already its
		// own charge).
		m.disarm(TimerTurn)
		// The daemon's own replacement of a pod is no fault of the process (Displaced). An end
		// something outside the pod made is read in one place, here, and goes to the one site
		// that decides it (endedFromOutside), which continues the claim in its own session
		// charged nothing, however often such ends come. So does every report of a process whose
		// end the claim records as one from outside the pod, however the runtime read it
		// (recordedFromOutside): it is that end again, never a death. endedFromOutside makes that
		// record before its take-back, whose write the store can fail, and before its decision,
		// so where that write is owed the record stands where no decision does, and the report
		// goes there to decide it (a refused write loses the record, as judgedDeath says).
		// After a daemon restart such a report usually comes before the boot's replay, read
		// neither way since the reading went with the old daemon's memory, and died would charge
		// it as a death. The first judgement of a process stands, so a report read as outside over
		// a death of this launch that died judged first goes to died, which handles it as a later
		// report of that death (judgedDeath). A displacement is a judgement too: a report read
		// neither way of a process whose end the claim records as displaced's
		// (recordedDisplaced), over no death died judged first, as a restart that lost the
		// runtime's record of its own act reads it, is that displacement again, charged
		// nothing, and goes to displaced. An end the daemon itself made, and one the runtime read
		// neither way of a process that no record from outside the pod or of a displacement
		// covers, are charged exactly as they were before the reading existed.
		if observation.Displaced {
			return m.displaced(ctx, observation)
		}
		if (observation.EndReading == runtime.PodEndNotOurs || m.claim.recordedFromOutside()) && !m.claim.judgedDeath() {
			return m.endedFromOutside(ctx, observation)
		}
		if m.claim.recordedDisplaced() && !m.claim.judgedDeath() {
			return m.displaced(ctx, observation)
		}
		return m.died(ctx, observation)
	case runtime.StaleAddress:
		return m.repoint(ctx, observation)
	case runtime.Uncertain:
		m.claim.UncertainStreak++
		m.log.Warn("supervise: process uncertain", "streak", m.claim.UncertainStreak, "detail", observation.Detail)
		m.arm(again, after, "")
		return m.persist(ctx)
	}
	return fmt.Errorf("supervise: an observation of kind %q", observation.Kind)
}

// reportedProcess records what this report found of the process the claim records, which is
// the one fact that tells a claim stored working over a process no launch is replacing from a
// claim in a turn (processGone, Claim.ProcessGone, which states what that is for). It runs for
// every report the machine judges, so one report is never read against a process an older one
// was about: the fence drops an observation of any other process (Machine.fence), and letGo
// clears this with the process the claim lets go. The verdict is read as the one read of a
// claim's process reads it (processReadOf), so the machine and its callers group the kinds
// one way.
//
// A verdict that found the process gone records, beside that, the runtime's observation of the
// death (goneDeath), whether its pod ran out of memory included, for the suspension that takes the
// dead turn's task back later (suspendOverADeadProcess). A verdict that found the process running
// clears both, the stale address among them: that process is alive, holding an address a process
// launched now is not handed (repoint), and the relaunch it raises can be
// refused at its turn exactly as a death's can — read as gone, such a claim would be refused "its
// process is gone" while its live process ran a turn of its own. A runtime that could not answer
// says nothing either way, so an uncertain verdict leaves what the last answer found standing
// until one comes (judge's uncertain verdict, probe).
//
// Such a verdict clears what was charged for that process's death with it (Claim.DeathCharged),
// the judgement of that death the record of the launch carries (EndedWork.Died), the turn that
// record said the death cut off (EndedWork.Turn, TaskTurn) and the background work and report it
// read (EndedWork.Background, Kinds, Reported), the mark of the task that death took back
// (Machine.cutTurnOf), and the marks the take-back left on that task, which is still the claim's
// pending task (Delivery.Interrupted, OutOfMemory). It reports that it cleared the charge or the
// judgement, for judge to write, and whether it cleared the task's marks, so that write carries
// the delivery too (writeCleared). The process is running, so the death judged of it never came
// and cut nothing off, and nothing may tell it: the verdict marks the record of that death told,
// by no delivery (EndedWork.Outlived), so no prompt to the process, no relaunch task and no
// architect's catch-up (internal/daemon reads Tells) says the process ended. A false death
// erases nothing: where its record joined or replaced an earlier launch's (EndedWork.Earlier),
// the verdict puts that record back as it stood, in place of the death's. One that no turn had
// yet confirmed a prompt carrying (Tells) goes back untold, so the next prompt tells the earlier
// end in its own words and nothing of the death, and so does a told one the death's take-back
// stored untold, where it cleared the confirmation that told it with no clean result of that
// prompt taken since the daemon started (interrupted). One told otherwise goes back told, by the
// confirmation that told it: where the take-back was refused, that prompt's result that takes the
// task back, a provider error or one that ran no turn, takes the telling back too
// (takeBackPending, moveTelling), so the retry tells that end again in its own sentence, with its
// background work, and with the out-of-memory note its death kind gives where the task carries
// that end's out-of-memory mark, as with no false death. Where the take-back landed, the task goes
// to the process again behind the earlier end where it still tells, in that end's own words, with
// the memory guidance of the marks the read puts back on it, and then the one sentence that says
// the daemon read the process wrongly as ended (EndedWork.SentAgain, Delivery.message). A record
// that keeps an earlier one tells that the take-back landed by the id it gave the task
// (EndedWork.TookBack), and a record that keeps none by the task's turn, the task's mark and the
// task unconfirmed: a take-back that lands clears the task's confirmation (interrupted), and one
// the store refused leaves it. Where the false death overwrote the earlier task's marks, the read
// restores the marks the take-back saved (EndedWork.TookBackEarlierTask and
// TookBackEarlierOutOfMemory). The take-back saves them only where the daemon has taken no clean
// result of the prompt it replaced since it started: a turn that ran that prompt to its result was
// not interrupted, and Machine.ranTask is memory only, so after a restart between that result and
// the death the marks are saved and the task sent again tells the earlier end again with its
// interruption, as where the result comes after the take-back and is dropped. Where the take-back
// did not land, the task keeps its id, its confirmation and the marks it held, an earlier end's
// take-back's among them, and a task an earlier false death took back keeps the mark of a task
// sent again, which the death's record carried (recordEnd), so it still goes behind that
// sentence. The read writes the marks with the claim: otherwise the next send could describe the
// false death as an interruption, and a restart could read the stale marks.
//
// A later report judges the end afresh under its own cause and type: a death where it is read
// neither way, an end from outside the pod where it is read so, and a displacement where the
// runtime says so. The record the cleared death left holds no fact of that death, so a later end
// tells exactly what the same end tells with no false death before it. Where that end cuts off
// work, recordEnd records it afresh over that record, and the role is told that end under its own
// cause; so it does a death the runtime read a plain cause of (EndedWork.Death: the memory limit
// or an eviction) of a role holding its task, which recordEnd keeps whatever it cut off (kept),
// and the role is told that death. Where any other end cuts off nothing, its judgement types that
// record under its own cause and leaves it told (retype: died, markFromOutside, markDisplaced),
// or, over an earlier launch's record put back told, leaves the record it leaves with no false
// death, so a role holding a task is sent its task alone and a role holding none is sent nothing
// and not woken. The list in the EndedWork doc names each case. The exception is the earlier
// launch's record the verdict put back, still untold: an end that ends nothing worth telling
// over it leaves that record the earlier end's words (leaveRecord), as the walk's invariant 8
// holds, and the role is told the earlier end. Left standing, the judgement would send an end
// from outside the pod to died to be charged as a second death (judgedDeath), and the mark would
// make a later let-go that cuts off no turn record the task's turn as cut off. That holds for a
// death died charged, and for one it judged over a take-back whose write is owed, which left the
// task confirmed and with the marks it held before. It leaves the record of an end from outside
// the pod (EndedWork.FromOutside) as it stands, because no running verdict follows such an end
// for the launch the claim records (recordedFromOutside says why). This clears processGone and
// the charge, and the death's judgement, turn, facts and marks where a charge or a judgement
// stands, and marks its record told or puts back the earlier record it kept; letGo clears
// processGone, the charge and the mark with the process it lets go; and NormalizeClaim clears the
// charge of a claim read back recording no process.
//
// What the death charged stays counted, as for any death: the Death the decision counted
// (chargeDeath) until the work it was counted against ends, and the launch failure its relaunch
// charged (Budgets.LaunchFailures) until the next ready clears it. Where a report drops that
// relaunch while it waits over an agent already up (dropOutlivedRelaunch), the drop stands in for
// the relaunch's ready and sets the launch failures to 0 as that ready would. The cause that
// relaunch left pending goes with the drop too, since no relaunch of a failure is then in flight.
func (m *Machine) reportedProcess(observation runtime.Observation) (cleared, delivery bool) {
	switch processReadOf(observation.Kind) {
	case ProcessGone:
		m.processGone, m.goneDeath = true, observation
	case ProcessRuns:
		ended := &m.claim.EndedWork
		judged := ended.Died && ended.Generation == m.claim.Generation
		cleared = m.claim.DeathCharged || judged
		m.processGone, m.goneDeath, m.claim.DeathCharged = false, runtime.Observation{}, false
		// A task an earlier false death took back keeps its mark where this death took nothing
		// back: the death's record carried it (recordEnd).
		sentAgain := ended.SentAgain
		if p := m.claim.Pending; judged && p != nil {
			// The death's take-back marked the task it took (interrupted) and cleared its
			// confirmation, so a record of that death alone says the take-back landed on this
			// launch's pending task where it says the task's turn was cut off (TaskTurn), the task
			// carries the mark and no turn has confirmed it, here and after a restart alike, where
			// the mark of the take-back is gone with memory. The record says the task's turn was
			// cut off before the take-back is tried (recordGoneEnd), and the mark of an earlier
			// end's take-back stays on the task while it lives, so a take-back the store refused
			// leaves both standing over a task still confirmed. A record that keeps an earlier
			// launch's (Earlier) can say the task's turn was cut off where either end cut it
			// (joined), and the task can carry the earlier end's marks whether that end is told
			// or not, so there the id the death's take-back gave the task says it
			// (EndedWork.TookBack).
			taken := ended.TaskTurn && p.Interrupted && p.ConfirmedAt.IsZero()
			if ended.Earlier != nil {
				taken = p.ID == ended.TookBack
			}
			if taken {
				p.Interrupted, p.OutOfMemory, delivery = false, false, true
				if ended.TookBackEarlierTask {
					p.Interrupted, p.OutOfMemory = true, ended.TookBackEarlierOutOfMemory
				}
				sentAgain = p.ID
			}
		}
		if judged {
			if earlier := ended.Earlier; earlier != nil {
				// The death's record joined or replaced an earlier launch's (recordEnd): that end
				// is real, so it is put back as it stood, untold or told, and the death goes with
				// everything it added, its turn and its cause among them.
				*ended = *earlier
			} else {
				// The process ran on, so the end this record is of never came: nothing tells it,
				// a later end of the process records what it cuts off as its own
				// (EndedWork.Outlived, recordEnd), and nothing cut off the turn the death named.
				// Nothing of what the death read stays either, its background work and its report
				// among them, so a later end tells what it would with no false death before it.
				ended.Died, ended.Outlived, ended.Turn, ended.TaskTurn = false, true, false, false
				ended.Background, ended.Kinds, ended.Reported = false, nil, false
				ended.Told, ended.ToldBy = true, ""
			}
			ended.SentAgain = sentAgain
		}
		if cleared {
			m.cutTurnOf = ""
		}
	}
	return cleared, delivery
}

// writeCleared writes what a verdict that found the process running cleared (reportedProcess):
// the claim and, if it removed or restored the pending delivery's interruption marks, the
// delivery in the same transaction. A failure the rule owes is owed, as every claim write's is
// (claimWriteFailed, repair), and one it refuses ends the decision with the machine built again
// over the claim's row (settleRefusal), as persist's does.
func (m *Machine) writeCleared(ctx context.Context, delivery bool) error {
	if delivery {
		return m.saved(m.claimWriteFailed(m.pendingWriteMethod(), m.putClaimAndPending(ctx)))
	}
	return m.persist(ctx)
}

// probe asks the runtime about the claim's process now and judges the answer. A claim can reach
// here with no Locator at all: onClosed (table.go) fires on a connection closing, which says
// nothing about whether its claim is still the one that opened it. There is nothing to probe and
// nothing to arm in that case — the claim's own relaunch path, not this probe, decides what
// happens to it next.
//
// A claim whose launch waits its turn over the process this would probe is asked nothing either.
// The turn lets that process go and starts the next (wakeNow, launchNow), unless the runtime's
// sweep finds the process running over a death whose relaunch the wake is, which drops it
// (judge, dropOutlivedRelaunch): that report is the sweep's to make, and a probe inside the wait
// would add nothing to it. The one answer that reaches no judgement at all, a runtime that cannot
// answer, would arm the probe interval the park disarmed (waitOnMachine) and ask again at every
// interval of a wait that is tens of minutes long in a wave. The callers' own timers are not
// armed again here for the same reason: the launch's turn arms the new process's (armBoot), and
// a drop arms the kept process's again (watchAgain).
func (m *Machine) probe(ctx context.Context, alive func(context.Context) error, again TimerKind, after time.Duration) error {
	if m.claim.Locator == nil {
		m.log.Info("supervise: probed with no process to probe; nothing to do")
		return nil
	}
	if m.launchWaits() {
		m.log.Info("supervise: the process a waiting launch replaces is not probed; its turn replaces that process",
			"incarnation", m.claim.Locator.Incarnation, "due", m.wake.due())
		return nil
	}
	observation, err := m.deps.Runtime.Probe(ctx, *m.claim.Locator)
	if err != nil {
		m.log.Warn("supervise: the runtime could not probe the process; probing again", "error", err)
		m.arm(again, after, "")
		return nil
	}
	return m.judge(ctx, observation, alive, again, after)
}

func nothing(context.Context) error { return nil }

func (m *Machine) armBoot() {
	m.arm(TimerBoot, m.deps.Timeouts.Boot, "")
	m.armRegistration()
}

// armRegistration arms the registration deadline at its base Boot×RegistrationIntervals bound,
// plus the runtime's own ProvisionBound while the claim is still StateLaunching: a pod that has
// not said hello yet may still be provisioning. A claim already StateShimConnected — reached by
// a fresh hello (helloed) or restored there (NewMachine) — gets the base bound alone, the same
// one a tmux launch (ProvisionBound always zero) gets throughout, and so does a claim registered
// (register, or restored there), whose agent has that long to say it is ready.
func (m *Machine) armRegistration() {
	grace := time.Duration(0)
	if m.claim.State == StateLaunching {
		grace = m.deps.Runtime.ProvisionBound()
	}
	m.arm(TimerRegistration, runtime.RegistrationDeadline(m.deps.Timeouts.Boot, m.deps.Timeouts.RegistrationIntervals, grace), "")
}

// arm schedules one timer of a kind for a wait, replacing any of that kind already armed. Its
// event carries the arming's sequence number and generation, so a timer that fires after it was
// replaced, or after a relaunch, is fenced out even if stopping it came too late.
func (m *Machine) arm(kind TimerKind, after time.Duration, deliveryID string) {
	ev := m.nextTimer(kind, deliveryID)
	cancel := m.deps.Clock.AfterFunc(after, func() { m.fire(ev) })
	m.timers[kind] = armed{seq: ev.Seq, deliveryID: deliveryID, cancel: cancel, due: m.deps.Clock.Now().Add(after)}
}

// armAt is arm for a timer due at a moment (Clock.At).
func (m *Machine) armAt(kind TimerKind, at time.Time, deliveryID string) {
	ev := m.nextTimer(kind, deliveryID)
	cancel := m.deps.Clock.At(at, func() { m.fire(ev) })
	m.timers[kind] = armed{seq: ev.Seq, deliveryID: deliveryID, cancel: cancel, due: at}
}

// nextTimer disarms any timer of kind and answers the event the next one fires, under the next
// sequence number (arm, armAt).
func (m *Machine) nextTimer(kind TimerKind, deliveryID string) Timer {
	m.disarm(kind)
	m.seq++
	return Timer{Claim: m.claim.Token, Kind: kind, Generation: m.claim.Generation, Seq: m.seq, DeliveryID: deliveryID}
}

// fire hands the machine ev, a timer of its own firing, on the goroutine it fires on: the
// clock's, for a timer the clock holds (arm), and the one the pod gate posts the grant of a launch
// parked at its gate on (askPod, PodStarts.post). That goroutine holds no lock, so its decision
// runs on a fresh context. A decision that answers only that the launch it ran ended for a start
// its issue left (startLeft, StartLeftAlone) logs no fault, since startLeft wrote its own line: its
// answer is written whole at Debug, so a reader of a timer's decisions still finds what it said.
func (m *Machine) fire(ev Timer) {
	switch err := m.Handle(m.worker(), ev); {
	case err == nil:
	case StartLeftAlone(err):
		m.log.Debug("supervise: a timer's decision ended its launch for a start its issue left", "timer", string(ev.Kind), "error", err)
	default:
		m.log.Error("supervise: timer", "timer", string(ev.Kind), "error", err)
	}
}

// StartLeftAlone says whether err says only that a start was of work its issue has left
// (ErrStartLeft): it is that error, or every error it joins is. An error that joins another fault
// to it — a write that failed beside a suspension, a row that moved the claim outside its end
// states — says more, and is read as that fault.
func StartLeftAlone(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range joined.Unwrap() {
			if !StartLeftAlone(e) {
				return false
			}
		}
		return len(joined.Unwrap()) > 0
	}
	return errors.Is(err, ErrStartLeft)
}

// worker is the context a goroutine the machine starts runs its decision on: the machine's own,
// through Deps.Worker when the daemon set one, called once per goroutine.
func (m *Machine) worker() context.Context {
	if m.deps.Worker == nil {
		return m.ctx
	}
	return m.deps.Worker(m.ctx)
}

func (m *Machine) disarm(kind TimerKind) {
	if a, ok := m.timers[kind]; ok {
		if a.cancel != nil {
			a.cancel.Stop()
		}
		delete(m.timers, kind)
	}
}

func (m *Machine) disarmAll() {
	for kind := range m.timers {
		m.disarm(kind)
	}
}

// forgetSend drops everything the machine knew about talking to the agent it had: a new process,
// or none, has no memory of the old one's prompts.
func (m *Machine) forgetSend() {
	m.send, m.helloDuringSend, m.askFirst, m.heldSend = nil, false, false, ""
}

// write runs one store write of a decision under the claim-write deadline (bounded), derived from
// the decision's own context so the daemon's stop still ends the write at once. Every claim and
// delivery write a decision makes while it holds the machine's lock goes through it but one, and
// those are the only calls that do: ReleaseNames makes ReleaseHolds once under bounded instead,
// since a second try of a release answers the names it freed as none (the last paragraph).
// Store.AdmitClaim and Store.CheckLaunch keep today's behaviour and take no deadline: what they
// wait on is an advisory lock another transaction holds, so a deadline there would fail a launch
// that was only queued behind its predecessor. So do the reads of the record — PhaseHolds,
// RetroWakeHolds, RetroAfterCloseHolds, RootHears, RootTask, DesignNews, TreeClosable — which
// decide what the next write will say rather than hold the row, and whose failure costs the
// decision and nothing after it. The deadline is what keeps a database that has stopped answering
// from holding the machine's lock for the length of the outage.
//
// A call the deadline cut short after the database was handed it, while the decision's own context
// still runs, is made once more, at once, under a fresh deadline (claimWriteTries, cutByBound): one
// write a loaded database answered past defaultClaimWrite then costs its decision nothing. Before,
// such a write was owed and made again only at the claim's next decision, and the decisions that
// wait on their write came back far later than the database did: a launch whose write as launching
// was cut was tried again at the probe interval (writeTry, relaunchAtProbe), and the boot's release
// of an uncertain launch at the daemon's next orphan sweep (ReleaseUncertainLaunch;
// dispatch://INFRA-3904). A call made again may have been applied the first time, whatever its
// answer said, so each call that comes here must be safe to make twice, each for a reason of its
// own: PutClaim, PutClaimAndDelivery and PauseStopped are the writes the repair itself makes again
// (repair); PutDelivery is an upsert of one row; RetireDelivery reads ErrNoSuchDelivery after a
// landed first try as the retirement made; MarkDeliveryRan sets a mark the first try may have
// set, and folds a copy whose second fold changes nothing; HoldSessions inserts on conflict do
// nothing; StartAtRefused tells each task once (Deps.StartAtRefused). A new caller of write must
// have such a reason too. The one bounded write that has none is the exception to the retry and
// does not come here: ReleaseHolds answers the names it freed, so ReleaseNames makes it once under
// bounded. A second cut is owed as every write the database did not take is (claimWriteFailed,
// repair). Any other failure is answered at once and is not made
// again here. What a failure is, owed or refused, is read by the caller of each write, where what
// the decision does with it is known (SortClaimWriteFailure, sortWriteFailure): write itself reads
// no rule.
//
// A decision in which the store has refused a claim write makes no other write: while the refusal
// stands (Machine.refusal) each call answers it and reaches no store, and the decision ends by
// building the machine again over the claim's row (settleRefusal). A claim write comes here through
// writeClaim, which also holds it back in the window after that row's read (withheld);
// HoldSessions and StartAtRefused, which write no claim row, come here directly.
func (m *Machine) write(ctx context.Context, call func(context.Context) error) error {
	if err := m.refused(); err != nil {
		return err
	}
	for try := 1; ; try++ {
		writing, cancel := m.bounded(ctx)
		err := call(writing)
		cancel()
		if err == nil || try == claimWriteTries || !cutByBound(ctx, err) {
			return err
		}
		m.log.Warn(claimWriteAgainLine, "try", try, "bound", m.deps.claimWrite(), "error", err)
	}
}

// claimWriteTries is how many times write makes one store call the claim-write bound cuts short:
// the call, and once more. One more is what a single slow answer needs; a database that answers
// no write within the bound twice in a row is one the repair waits out, without the machine
// holding its lock through a third bound.
const claimWriteTries = 2

// BegunWriteError is the one contract between the store and write's retry about which errors a
// write may be made again for: an error of a transaction whose BEGIN the database answered, so the
// database was handed the write. The store's error type asserts at compile time that it implements
// this interface (store's begunError), and cutByBound reads nothing else, so the two cannot drift
// apart without the store failing to build.
type BegunWriteError interface {
	error
	WriteBegun() bool
}

// cutByBound is the one place that decides whether write makes a call again: err is a deadline,
// while the decision's own context still runs, on a BegunWriteError. So a dial the bound cut, a
// wait in the pool's queue that ran out its bound (defaultClaimAcquire), and a BEGIN that never
// came back are owed at once: the database was never handed the write, and a second try would
// hold the machine's lock another bound for a database that answers nothing. A connection that
// broke or was refused, a statement refused and a refusal of the store's own carry no deadline and
// are owed or answered at once too. A call the daemon's stop ended carries the stop's
// cancellation, or a deadline once ctx has ended, and is not made again: the daemon is going.
func cutByBound(ctx context.Context, err error) bool {
	var begun BegunWriteError
	return ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) && errors.As(err, &begun) && begun.WriteBegun()
}

// bounded is ctx for one bounded store call of a decision: the wait in the store's pool queue
// bounded by defaultClaimAcquire, and the call itself, from the moment it is handed a connection,
// by the claim-write bound (Deps.BoundWrite, Timeouts.ClaimWrite). With no BoundWrite the whole call
// is bounded by the claim-write bound, which is right for a store that queues for no connection.
func (m *Machine) bounded(ctx context.Context) (context.Context, context.CancelFunc) {
	if m.deps.BoundWrite == nil {
		return context.WithTimeout(ctx, m.deps.claimWrite())
	}
	return m.deps.BoundWrite(ctx, defaultClaimAcquire, m.deps.claimWrite())
}

// putClaim writes the claim alone, under the claim-write deadline, and marks nothing owed and
// puts nothing to the rule: its caller does, since what an owed failure leaves is the caller's
// own — persist owes the write, and the repair keeps the mark it makes the write for (repairWrite).
// Every write first normalizes state that is valid only while the claim records a running
// process: a capability belongs to a registered agent, a suspension source belongs to a
// suspended claim, and an enrollment belongs to the process it names. A confirmation and a retire
// write the claim together with the delivery they change, each in one transaction.
//
// A write that lands settles a write the machine owed (settleOwedWrite): it wrote the claim as
// the machine holds it, which is exactly what the repair would have written, so this write is
// the repair, whichever decision made it. While a project pause's stop is owed, the write is that
// stop's transaction instead (putStops, Deps.PauseStopped), so no write of the claim lands
// without the pause's records. What a decision does outside the machine once its record is
// written waits for this write's answer (recorded).
//
// While a take-back must be carried (carryTakeBack), the claim is never written alone
// (carriesPending): the delivery goes in the same transaction (putClaimAndPending), whichever
// caller writes the claim — persist, which a decision and an update round's mark (markRound)
// write through, and a pause's stop (persistStop). Written apart, a claim write can land alone
// beside a delivery the store still holds confirmed, if the daemon stops between the writes after
// a let-go or the store does not take the delivery write. A restart reads those rows as a turn
// that served the task (carryTakeBack). Every other claim write leaves the delivery to its own
// write, so an outage on the delivery's table does not hold the claim's writes too.
func (m *Machine) putClaim(ctx context.Context) error {
	if m.carriesPending() {
		return m.putClaimAndPending(ctx)
	}
	c := m.stored()
	if len(m.owedStops()) > 0 {
		err := m.putStops(ctx, c)
		m.publishAnswered(err)
		m.recorded(ctx, err)
		return err
	}
	err := m.writeClaim(ctx, func(ctx context.Context) error { return m.deps.Store.PutClaim(ctx, c) })
	m.publishAnswered(err)
	if err == nil {
		m.rowState = c.State
		m.settleOwedWrite(ctx, "PutClaim")
	}
	m.recorded(ctx, err)
	return err
}

// publishAnswered publishes the claim once its write has answered err, as well as when the
// decision ends: a launch writes the claim before it waits in the runtime, and View then shows the
// launch rather than what it replaced. It is never published before its write has answered, and a
// write the rule refuses publishes nothing: the claim it tried to record is one no reader may
// read, since the decision ends by building the machine again over the claim's row
// (settleRefusal). A write that landed or is owed publishes what memory holds.
func (m *Machine) publishAnswered(err error) {
	if err == nil || SortClaimWriteFailure(err) != WriteRefused {
		m.publish()
	}
}

// carriesPending is the one decision of whether a write of the claim carries the pending
// delivery in the same transaction (carryTakeBack, wroteCarried). putClaim, writeCarried and
// persistStop each read it here.
func (m *Machine) carriesPending() bool {
	return m.carryPending && m.claim.Pending != nil
}

// wroteCarried records that the store took the claim and the pending delivery memory holds in one
// transaction: the delivery is saved, and no later claim write has to carry it.
func (m *Machine) wroteCarried() {
	m.unsaved, m.carryPending = false, false
}

// writeCarried writes the claim and its pending delivery in one transaction where a take-back
// obliges the next claim write to carry the delivery (carriesPending), and writes nothing
// otherwise. The store calls that write the claim row by themselves — an admission (revive), a
// release of session names — call it first, so no such write lands the claim beside a delivery
// the store still holds confirmed. putClaim carries the delivery itself. Its failure is put to the
// rule (writeFailed), and an owed one keeps the obligation, so the next claim write carries the
// delivery still.
func (m *Machine) writeCarried(ctx context.Context) error {
	if !m.carriesPending() {
		return nil
	}
	return m.writeFailed(m.pendingWriteMethod(), m.putClaimAndPending(ctx))
}

// putDelivery writes one delivery of this claim under the claim-write deadline, as putClaim
// writes the claim row under it. Every write of a whole delivery alone that a decision makes goes
// through it, and it marks nothing and puts nothing to the rule: a delivery write that fails has a
// mark of its own (saved, settle), and its caller puts the failure to the rule (writeFailed). The
// mark of a prompt's clean result is written apart (markDeliveryRan).
func (m *Machine) putDelivery(ctx context.Context, d Delivery) error {
	return m.writeClaim(ctx, func(ctx context.Context) error { return m.deps.Store.PutDelivery(ctx, m.claim.Token, d) })
}

// markDeliveryRan writes the pending delivery's mark that its turn ran (Delivery.Ran), which
// memory has set, to the claim's row alone (Store.MarkDeliveryRan): the write of a prompt's clean
// result (promptResulted). It is fenced on the delivery's id, where a write of the whole delivery
// (putPending) is an upsert on the claim, so the mark never writes back a delivery the store has
// already retired, nor writes over one that a rotation of the id left on the row.
//
// Neither of the fence's refusals is a failure of the mark, and neither marks the delivery
// unsaved: the row is what the retirement of the delivery memory holds reads, and that retirement
// — in the settle that ends this decision, or at the turn's end where the result came first —
// meets the same refusal and reads it as designed (retirePending): the retirement the store has
// already made, and the row that lacks exactly memory's delivery, which it writes over the
// rotation's row and retires. Marked unsaved here, the delivery would be written back by the next
// settle first: a retired task put back on the row, or the rotation's row written over before any
// retirement read it. So each answers nil, and memory keeps its mark.
//
// A delivery memory already holds unsaved is not marked alone: the row is behind memory, so the
// mark could land on a row whose confirmation is not memory's, and the settle that ends this
// decision writes the whole delivery, the mark with it (putClaimAndPending). A mark that lands
// leaves the delivery saved. A failure the rule owes leaves the delivery unsaved (saved), for
// that settle's write of the whole of it, and one the rule refuses ends the decision
// (settleRefusal).
func (m *Machine) markDeliveryRan(ctx context.Context) error {
	if m.unsaved {
		return nil
	}
	token, id := m.claim.Token, m.claim.Pending.ID
	err := m.writeClaim(ctx, func(ctx context.Context) error { return m.deps.Store.MarkDeliveryRan(ctx, token, id) })
	if err == nil || errors.Is(err, ErrNoSuchDelivery) || errors.Is(err, ErrOtherDelivery) {
		return nil
	}
	return m.saved(m.writeFailed("MarkDeliveryRan", err))
}

// putClaimAndDelivery writes the claim c and the delivery d in the store's one transaction, under
// the same deadline, and settles nothing at all: it writes what it is given, which is not always
// what memory holds. Its callers are queue, whose claim is memory's with the request's outbox
// row appended and whose delivery is not the claim's pending one until the store has taken both
// — what it writes is ahead of memory rather than equal to it, so neither the delivery's mark nor
// the claim write the machine may owe can be read off this write, and queue writes memory itself
// once the store has answered — takeBackPending, whose delivery is the pending one under the id
// it takes only once the store has taken it, beside a claim whose telling that take-back moved
// (moveTelling), so its saved mark is takeBackPending's own; interrupted, whose delivery is the
// task taken back under the id it takes only once the store has taken it, beside a claim whose
// telling a let-go took back (untellInFlight); providerErrorClears, whose claim and delivery are
// memory's own, each changed first; and putClaimAndPending, which passes memory's own claim with
// memory's own pending delivery and is the call that settles both. Each caller puts the failure
// to the rule itself (claimWriteFailed, writeFailed). A write that lands moves the row to c's
// state (Machine.rowState), whatever else of c is ahead of memory.
func (m *Machine) putClaimAndDelivery(ctx context.Context, c Claim, d Delivery) error {
	if err := m.writeClaim(ctx, func(ctx context.Context) error { return m.deps.Store.PutClaimAndDelivery(ctx, c, d) }); err != nil {
		return err
	}
	m.rowState = c.State
	return nil
}

// putClaimAndPending writes the claim as the machine holds it together with the delivery it holds
// pending, in that same one transaction and under the same deadline, and settles what a write of
// exactly those two rows settles. The delivery is left nothing unsaved, because the row the store
// took is the one memory holds (saved, settle), and a claim write the machine owed is made good,
// because the claim the store took is the claim the repair would have written (settleOwedWrite)
// — which is the whole of repair's success path, since the repair it makes is the one this call
// settles. It marks nothing owed: the callers that owe their claim write say so themselves
// (confirmCarrying, repair, writeCleared).
//
// Its callers are the decisions that write both of memory's own rows: confirmCarrying, refused where
// the confirmation it takes back takes its telling back with it (moveTelling), settle's write of a
// delivery an earlier write left unsaved, repair's branch for a claim that holds a pending delivery,
// retirePending's write of a project pause's stop it owes before the retirement, writeCleared's
// write of what a verdict that found the process running cleared where it changed the pending
// delivery's marks (reportedProcess), putClaim and writeCarried while a take-back obliges a claim
// write to carry the delivery (carriesPending), and acked, ackedInTurn and promptResulted where one
// takes the session's agent (recordSessionAgent). Each has a pending delivery by the time it calls,
// which is what this reads. While a pause's stop is owed, the two rows go through that stop's
// transaction instead (putStops, Deps.PauseStopped), the delivery carried on the claim it is handed.
//
// It publishes the claim once the write has answered (publishAnswered), what the write took:
// stored normalizes the machine's live claim, so the publish follows that call and no reader sees
// a claim holding what only a running process may hold (Published, stored, NormalizeClaim). A
// turn's start writes the claim working here and then goes on to write its step record, and a
// reader of the published claim must not read it ready meanwhile (internal/daemon's
// refreshStalePlugins).
func (m *Machine) putClaimAndPending(ctx context.Context) error {
	c, pending := m.stored(), *m.claim.Pending
	if len(m.owedStops()) > 0 {
		c.Pending = &pending
		err := m.putStops(ctx, c)
		m.publishAnswered(err)
		if err == nil {
			m.wroteCarried()
		}
		m.recorded(ctx, err)
		return err
	}
	err := m.putClaimAndDelivery(ctx, c, pending)
	m.publishAnswered(err)
	if err == nil {
		m.wroteCarried()
		m.settleOwedWrite(ctx, "PutClaimAndDelivery")
	}
	m.recorded(ctx, err)
	return err
}

// persist is putClaim with the mark, and is what every caller that leaves its decision standing
// in memory uses: the claim the machine holds came from the worker's own frame, so a write the
// store did not take is the only thing still missing. A failure the rule owes keeps memory as it
// stands, is owed, and is made again at the claim's next decision rather than lost with the event
// that failed (claimWriteFailed). A failure the rule refuses is not owed: the store would refuse
// the same write again, so the decision ends by reading the claim's row and building the machine
// again over it (settleRefusal), and memory holds what the store holds.
func (m *Machine) persist(ctx context.Context) error {
	method := m.claimWriteMethod()
	return m.claimWriteFailed(method, m.putClaim(ctx))
}

// claimWriteMethod is the store call a write of the claim through putClaim makes now, for the
// lines of its failure: the pause's stop transaction while one is owed (putStops), the claim with
// its pending delivery while a take-back obliges the write to carry it (carriesPending), and the
// claim alone otherwise. It is read before the write, which can settle what it reads.
func (m *Machine) claimWriteMethod() string {
	switch {
	case len(m.owedStops()) > 0:
		return "PauseStopped"
	case m.carriesPending():
		return "PutClaimAndDelivery"
	default:
		return "PutClaim"
	}
}

// pendingWriteMethod is the store call putClaimAndPending makes now, for the lines of its
// failure: the pause's stop transaction while one is owed (putStops), and the claim with its
// pending delivery otherwise. It is read before the write, as claimWriteMethod is.
func (m *Machine) pendingWriteMethod() string {
	if len(m.owedStops()) > 0 {
		return "PauseStopped"
	}
	return "PutClaimAndDelivery"
}

// putStep writes the claim's step columns and nothing else (Store.PutClaimStep): what the
// daemon last saw this claim's agent do. It is apart from persist because the record is no part
// of the machine's state — a claim write carries whatever the machine's in-memory claim holds,
// and that claim never carries the steps read since it was loaded.
//
// The one thing it keeps in memory is when this machine last read a step that moved the record's
// time (Machine.steppedAt), which the stall backstop's fence reads: a frame that fence cannot
// see is a frame whose turn the backstop would end for standing still.
//
// A store that no longer holds the claim is said once rather than returned: the frame is a fact
// about an agent, and the claim being gone is no failure of the write.
func (m *Machine) putStep(ctx context.Context, step StepRecord) error {
	if stepped := step.LastStep(); stepped.After(m.steppedAt) {
		m.steppedAt = stepped
	}
	known, err := m.deps.Store.PutClaimStep(ctx, m.claim.Token, step)
	if err != nil {
		return err
	}
	if !known {
		m.log.Warn("supervise: the store holds no claim for a step its agent reported", "tool", step.Tool, "call", step.CallID)
	}
	return nil
}

// openCall is what a tool call's start left for its end to be written with: the end frame
// repeats the tool and the call id and nothing else, so the length and the hash of the
// arguments, and the moment the start was received, live here until that end arrives. The
// arguments' own text is never held — nowhere in the daemon is it.
type openCall struct {
	argsBytes int
	argsHash  string
	startedAt time.Time
}

// openCallsHeld is how many calls of one claim may be open at once before the oldest is let go.
// A turn makes a handful of calls in parallel and ends each of them; what accumulates is a call
// whose end never came — the shim drops the oldest frames when no daemon is attached
// (internal/shim's backlogLimit), and a process killed mid-call ends nothing — so the map is
// bounded rather than left to grow for the life of a claim. Dropping the oldest keeps every
// recent call pairable, which is the only pairing anyone reads.
const openCallsHeld = 64

// holdOpenCall records a call's start until its end arrives, and drops the oldest start held
// when a new call would take this claim past openCallsHeld.
func (m *Machine) holdOpenCall(callID string, open openCall) {
	if m.openCalls == nil {
		m.openCalls = map[string]openCall{}
	}
	if _, held := m.openCalls[callID]; !held && len(m.openCalls) >= openCallsHeld {
		oldest, at := "", time.Time{}
		for id, call := range m.openCalls {
			if oldest == "" || call.startedAt.Before(at) {
				oldest, at = id, call.startedAt
			}
		}
		delete(m.openCalls, oldest)
		m.log.Warn("supervise: more tool calls are open than this claim holds starts for; the oldest is dropped",
			"dropped", oldest, "held", openCallsHeld)
	}
	m.openCalls[callID] = open
}

// takeOpenCall is the start held for callID, and whether one was held. The call is over, so
// nothing holds it after this.
func (m *Machine) takeOpenCall(callID string) (openCall, bool) {
	open, held := m.openCalls[callID]
	delete(m.openCalls, callID)
	return open, held
}

// NormalizeClaim clears state a claim can hold only while it records a compatible running process,
// and the start's work, which it holds only while it records none (Claim.Start). It returns an
// enrollment that lost that process so callers can revoke it at the broker, and whether it changed
// anything of c, so a caller that read c from the store writes it back (internal/daemon's restore).
func NormalizeClaim(c *Claim) (enrollment *Enrollment, changed bool) {
	if !HoldsCapability(c.State) {
		if len(c.CapabilityHash) != 0 {
			changed = true
		}
		c.CapabilityHash = nil
	}
	if c.State != StateSuspended && c.SuspendedBy != "" {
		c.SuspendedBy, changed = "", true
	}
	// The step-suspension mark holds only while the claim is suspended by the step preparation, so a
	// claim the store shows left suspended clears it, beside the suspender (Claim.StepSuspended).
	if c.State != StateSuspended && c.StepSuspended {
		c.StepSuspended, changed = false, true
	}
	if c.Locator != nil && c.Start != (StartWork{}) {
		// A rollback that did not run the way back of migration 20261130114611 (its header) keeps
		// the start's columns, and a daemon of the release before never names them, so a row it
		// writes over a process it started keeps the start this release wrote, and the next try of
		// a relaunch after that process's death would be judged by it (launchTries). Cleared at the
		// boot's read of the row (internal/daemon's restore) and at the machine's claim writes
		// (stored), that start judges no launch after the process a row records. A row that
		// release left launching with no process, in the middle of such a relaunch, records none,
		// so it keeps the old start, and the boot's relaunch of it is judged by that start.
		c.Start, changed = StartWork{}, true
	}
	if c.Locator == nil {
		// The charge is of the process the claim records, so a claim that records none carries
		// none: whatever the next launch starts has been charged nothing (DeathCharged, letGo).
		if c.DeathCharged {
			c.DeathCharged, changed = false, true
		}
		if enrollment = ClearEnrollment(c); enrollment != nil {
			changed = true
		}
	}
	return enrollment, changed
}

// DropStaleStartFailure clears the start failure of a claim stored ready, working or idle, with
// its time, and answers whether it cleared one. That claim's agent said it was ready
// after the start failed, which ended the failure (table.go's ready), so the sentence is a refusal
// its running agent came after. A daemon of an earlier release keeps it past that ready, and
// several projects' daemons share one database, so a daemon still on that release, or a rollback
// and a roll-forward, writes such a row after migration 20261123212127 cleared the rest. The boot
// asks this of every claim it reads, before it repairs any state (internal/daemon's restore).
func DropStaleStartFailure(c *Claim) bool {
	if !SaidReady(c.State) || c.LastStartFailure == "" {
		return false
	}
	c.LastStartFailure, c.LastStartFailureAt = "", time.Time{}
	return true
}

// ClearEnrollment removes c's enrollment and returns the broker record that must be revoked.
func ClearEnrollment(c *Claim) *Enrollment {
	if c.Enrollment == nil {
		return nil
	}
	enrollment := *c.Enrollment
	c.Enrollment = nil
	return &enrollment
}

// stored normalizes the machine's live claim, then returns the form a claim write hands the store.
// A pending delivery has a table of its own. An enrollment the normalizing detached is revoked by
// the write's answer rather than here: it joins the acts that wait for the claim's record
// (awaitRecord), so the write that records the claim without it revokes it once it has landed or
// failed owed, and a refusal of that write drops it, since the claim is then built again over a
// row that still holds it (recorded).
func (m *Machine) stored() Claim {
	if enrollment, _ := NormalizeClaim(&m.claim); enrollment != nil {
		m.awaitRecord(afterRecord{revoke: []Enrollment{*enrollment}})
	}
	return StoredClaim(m.claim)
}

// HoldsCapability says whether a claim in state has a registered agent with a running process.
func HoldsCapability(state ClaimState) bool {
	switch state {
	case StateRegistered, StateReady, StateWorking, StateIdle:
		return true
	default:
		return false
	}
}

// HoldsRole is whether a claim the store records in state, suspended by by, holds its role: this
// daemon supervises it (state is not ""), it has not failed or retired, and it is not suspended,
// unless the suspension is the idle release's (Claim's Released), which a project pause's stop
// makes too. A claim the outbox has not created yet has no state and holds none: a new child's
// architect is such a claim until the outbox runs the start its child's first phase start queued,
// and holds its role from that run on, queued or launching. A released claim keeps its session,
// its phase and its task, and the next wake for its role resumes the same session, so what it
// owns is still its own; any other suspension stops the agent until a rule or a resume starts it
// again, and one the operator or the controller holds (SuspendSource.Holds) until that holder's
// resume, or one that outranks it, lifts it. A claim launched again over the session it kept, a
// released one's resume among them, holds its role through the launch, so the resume of a release
// moves no holder.
//
// It is the one rule for whether a claim holds its role, which HoldsCapability (a running process)
// is not: the owner walk reads it (record.ArchitectRuns, and the daemon's holdsRole over the
// machine's live view), and so does the role-holder publication, both the claim write that queues
// it (internal/store's roleHolder) and the set it sends (record.Postgres.RoleHolders). Were a
// released architect to lose its role here, a notice for it would walk up to the architect above
// it, which owns neither the issue nor the answer, and Dispatch would name no architect of its
// issue until the next wake.
func HoldsRole(state ClaimState, by SuspendSource) bool {
	switch state {
	case "", StateFailed, StateRetired:
		return false
	case StateSuspended:
		return Claim{State: state, SuspendedBy: by}.Released()
	}
	return true
}

// SaidReady is whether a claim in state has an agent that said it can be prompted: ready, working
// or idle. A registered claim has not: the daemon records the registration before the agent's
// plugin reports ready, so a publish then still reaches the session that held the role before.
//
// Since INFRA-1573 the ready comes before the Envoy role as well — the plugin claims the role at
// its session's first turn, or at a bound if no turn comes — so a claim this answers true for may
// not answer to its name yet. The listener refuses a keep: false publish to a role no live session
// holds with 404 (notify.ErrNoHolder), and what that costs is the sending row's own, not one rule:
// noticeAnswered, mergeQueue and the merge forward's message each decide it for the rows they
// finish, and each kept role message publishes with keep, which a listener answers by keeping the
// message for the role's next live holder or, where it keeps nothing for a publish that names no
// source session, by leaving the row to wait for that holder (internal/daemon's publishKeptToRole).
//
// The window is bounded at both ends: the name is taken inside the session's first turn — the
// daemon's own task starts one, on either harness — and at the first-turn bound (30 s by
// default) for a session that is given no task at all.
func SaidReady(state ClaimState) bool {
	return state == StateReady || state == StateWorking || state == StateIdle
}

func claimOf(ev Event) claim.Token {
	switch ev := ev.(type) {
	case RuntimeObservation:
		return ev.Observation.Locator.Claim
	case StreamHello:
		return ev.Claim
	case StreamTurnStart:
		return ev.Claim
	case StreamTurnEnd:
		return ev.Claim
	case IssueTurnEnded:
		return ev.Claim
	case StreamToolStep:
		return ev.Claim
	case StreamAnswered:
		return ev.Claim
	case StreamPromptResult:
		return ev.Claim
	case StreamClosed:
		return ev.Claim
	case StreamLateRefusal:
		return ev.Claim
	case PromptAcked:
		return ev.Claim
	case PromptRefused:
		return ev.Claim
	case Timer:
		return ev.Claim
	case StalePlugin:
		return ev.Claim
	case RecordedDeath:
		return ev.Claim
	case StallBackstop:
		return ev.Claim
	case ReviewHeadMoved:
		return ev.Claim
	case TurnPastBound:
		return ev.Claim
	case PodUpdateOpen:
		return ev.Claim
	case PodUpdateEnded:
		return ev.Claim
	case PodUpdateSignalled:
		return ev.Claim
	case RequestSpawn:
		return ev.Claim
	case RequestRegister:
		return ev.Claim
	case RequestReady:
		return ev.Claim
	case RequestSuspend:
		return ev.Claim
	case RequestResume:
		return ev.Claim
	case RequestRuleResume:
		return ev.Claim
	case RequestStop:
		return ev.Claim
	case RequestTreeClose:
		return ev.Claim
	case RequestSpawnRetire:
		return ev.Claim
	case RequestIssueClose:
		return ev.Claim
	case RequestOperatorClose:
		return ev.Claim
	case RequestRetry:
		return ev.Claim
	case RequestAskedRetry:
		return ev.Claim
	case RequestForgetSession:
		return ev.Claim
	case RequestDeliver:
		return ev.Claim
	case RequestExit:
		return ev.Claim
	case RequestTurnOutcome:
		return ev.Claim
	case RequestCompact:
		return ev.Claim
	case CompactEnded:
		return ev.Claim
	case ResumePause:
		return ev.Claim
	case MessageMarked:
		return ev.Claim
	case SignOffMarked:
		return ev.Claim
	}
	return ""
}

func copyClaim(c Claim) Claim {
	c.Locator = cloneLocator(c.Locator)
	c.AwaitsPod = cloneLocator(c.AwaitsPod)
	c.RegisteredPods = c.RegisteredPods.clone()
	if c.WorkingRepository != nil {
		repo := *c.WorkingRepository
		c.WorkingRepository = &repo
	}
	if c.Enrollment != nil {
		e := *c.Enrollment
		c.Enrollment = &e
	}
	if c.Pending != nil {
		d := *c.Pending
		c.Pending = &d
	}
	c.BootTokenHash = bytes.Clone(c.BootTokenHash)
	c.CapabilityHash = bytes.Clone(c.CapabilityHash)
	c.LaunchFailureTimes = slices.Clone(c.LaunchFailureTimes)
	c.Readmissions = maps.Clone(c.Readmissions)
	c.TurnOutcomes = slices.Clone(c.TurnOutcomes)
	c.EndedWork = c.EndedWork.clone()
	c.SessionRun.Endings = slices.Clone(c.SessionRun.Endings)
	return c
}

// cloneLocator is a new pointer to a copy of the locator loc points to, and nil for nil, so a
// claim handed out of the machine shares no Locator value with the one the machine holds.
func cloneLocator(loc *runtime.Locator) *runtime.Locator {
	if loc == nil {
		return nil
	}
	copied := *loc
	return &copied
}
