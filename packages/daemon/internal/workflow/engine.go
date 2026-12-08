// Package workflow applies the daemon-owned phase transition table inside intake's transaction.
package workflow

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/experiment"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/issuelock"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// Hook is one hook of the deployment as the engine runs it: its words are the text, never a
// path. The configuration holds the same hook with the path a deployment may have written
// instead (config.Hook), and boot reads that file, so nothing here opens one.
type Hook struct {
	Name   string
	On     string   // the event it stands on
	Moves  []string // empty selects every backward move
	Every  int
	Roles  []claim.Role
	Prompt string // the words, read at boot
}

// HookEventWorkBack is the one event a hook of this engine stands on: an issue's work went back
// a phase, which the daemon counts by the move's own `<from>-<to>` pair (phase.MovePairs).
// It is the word the configuration spells as well (config.HookEventWorkBack), written out again
// here because this package imports no configuration: a hook reaches the engine with its event
// as the operator wrote it, and recordPass fires the hooks that name this one.
const HookEventWorkBack = "work_back"

// Config supplies the project-scoped workflow limits and the clock used only to stamp durable
// outbox deadlines. Zero limits take their shipped defaults.
type Config struct {
	// Project is the project key, which is what the record's own tables hold: an issue's
	// `project`, a production check's, the Dispatch mirror's.
	Project string
	// Pods is the daemon's record of the project's released pods, which the wakes read and write
	// (Pods, wake.go). It holds the project as the claim-keyed tables spell it, derived from
	// Project once where it is built (store.Store.PodRecordsOf), so this configuration carries
	// one spelling of the project and a wake can file no row under another. Nil, as in every
	// engine built without the pod tables, wakes nothing and records no listener report.
	Pods Pods
	// IssueLocks is the daemon's one coordination of the writers of an issue's Dispatch status
	// (issuelock.Locks), which the API's sign_off and close_root hold from their read of Dispatch
	// until their fact commits. The status repair asks it, and never waits on it, since it runs
	// under the fact lock those acts' facts wait for (correctStatuses). Nil, as in every engine a
	// test builds without one, has no acceptance under way.
	IssueLocks *issuelock.Locks
	// Steps are the design-gate steps the deployment gates (config.Gates.Steps), in the order a
	// root's architect takes them. Every hold the gate puts on a tree's work reads the whole list
	// (classify.DesignGatesOpen), and the empty list gates no step, which is `gates.design: off`.
	Steps          []record.DesignStep
	ReviewRoundCap int
	Linger         time.Duration
	// WorkerSilence is the deployment's `worker_silence_minutes` (config.Config.WorkerSilence):
	// the bound the fire of an owner's backstop judges the owner silent against, as the periodic
	// pass judges it with the bound its fact carries (ownerBackstopFired, ownerSilent). Zero, as
	// in an engine built without it, judges every owner whose report explains no wait silent at
	// the fire.
	WorkerSilence time.Duration
	// ProductionCheckBound is how long a production check runs from its opening before its last
	// look (config.Config.ProductionCheckBound, `production_check_hours`): the check's bound_at is
	// its open plus this. Zero takes the shipped 14 days.
	ProductionCheckBound time.Duration
	// ProductionCheckRole is the project's `production_check` (config.Project.ProductionCheck):
	// the role that works the production check a merged issue's close waits for, and empty for the
	// project that opens none. It decides the checks opened under this configuration, never one
	// already open, whose role its own row holds.
	ProductionCheckRole claim.Role
	// DefaultSteps are the project's default steps (config.Project.RunsByDefault): the steps of
	// the one task default of an issue whose owner gives no plan or whose experiment's group takes
	// none, and of a task whose block names neither steps nor a sub-owner. Nil takes the steps of
	// a project that names none.
	DefaultSteps []plan.Step
	// Deployment is the roles a step may name, each with its type, as the deployment this engine
	// is given defines them: a stored step takes the type of its role here (planSteps), and a task
	// with a step of a role it does not define stops (Walk.lostAt). A Config that sets no roles
	// takes Legion's own (plan.BuiltinRoles). The daemon gives its engine none yet, so that engine
	// holds Legion's own roles alone until a later step of dispatch://INFRA-4333 gives it the
	// settings' deployment (config.Config.Deployment), with each role of `roles`.
	Deployment plan.Deployment
	Clock      func() time.Time
	// ReviewAppLogin is the review App's bot login (<slug>[bot]) from its boot token lease. A review
	// it submits is the reviewer's own only when its Legion footer also names the session the
	// reviewer's claim records (byReviewer), and only then does it decide a round whatever GitHub
	// gives its bot account (DecidesRound) or answer a round the reviewer left undecided
	// (reviewersAnswer); while that claim records no session, it waits (RefusedWhileNoSession). A
	// push by it is recorded as the review App's (record.ClassifiedPush.ByReviewApp). Empty matches
	// no one. A workflow boot never leaves it empty: it refuses a review App that names no login
	// (daemon.appLoginsAtBoot).
	ReviewAppLogin string
	// Repositories is the daemon's in-memory view of the project's repositories, which the workflow
	// records an issue's repository and default branch from when it first records the issue.
	Repositories Repositories
	// RepositoryRenames is the deployment's repository equivalence (`repository_renames`,
	// config.Config.RepositoryRenames): wherever the engine compares a repository's name — an
	// issue's recorded one against a GitHub fact's, a check's against the build's — the two names
	// of a configured rename are one repository, since GitHub's events name the repository a
	// transfer moved to while the records keep the name they were written under. The zero value,
	// which answers exactly as a comparison without case does, while none is configured.
	RepositoryRenames ghrepo.Renames
	// NoteUnread is told, inside the fact's transaction, of each issue the workflow did not record
	// because its repository resolved Unread (left out for now, GitHub not answering its
	// installation read, or its read of the repository's name and default branch): the daemon
	// takes it into that repository's recovery whatever it resolves to by then. It keeps no state
	// of the issue's own. Nil notes none.
	NoteUnread func(key, resolved string)
	// HearRepository is told, inside the transaction that writes a new issue record or corrects
	// a record onto another repository (ApplyRepositoryChange), of the repository GitHub spells
	// that record's: the daemon has GitHub intake hear it and the runtime keep a repository
	// cache of it from that moment, on the transaction's commit, so the first issue on a
	// repository gets the same event and cache service as every later one (daemon's
	// hearRecorded). It is told every recording and every correction, including one on a
	// repository already heard, which costs the daemon one comparison. Nil tells none.
	HearRepository func(ctx context.Context, repo string)
	// FollowIssue is asked, on the commit of a fact whose correction ApplyRepositoryChange did not
	// write, for a follow of that issue where nothing else asked one: the record's repository
	// moved after the fact was prepared (intake.DispatchIssue.PreparedAgainst), or the fact was
	// prepared while the issue had no record, or while its record held no repository, and so
	// carries no read of GitHub for the repository Dispatch moves it onto. The daemon reads
	// Dispatch's resolution of it and GitHub again (workflowRuntime.requestFollowOf), so the
	// record still ends on what Dispatch resolves.
	// Asked from that transaction's commit hook, it is asked exactly when the skip is committed,
	// and a transaction rolled back asks nothing. A process that stops between that commit and
	// the hook loses only the ask: its next boot's listing has every recorded issue Dispatch
	// resolves to another repository than its record names followed (the daemon's
	// prepareRecorded, requestFollow). Nil asks for none, which is a test that drives its follows
	// itself.
	FollowIssue func(key string)
	// ReadMergeState is asked, on the commit of a fact of one pull request that owes a read of
	// GitHub's merge state (askMergeState, by mergeStateOwed), to read it for the pull
	// request's head: a fact that leaves a review round waiting on GitHub's answer, which is what
	// moves an approved issue on to its task's next step; a technical review recorded on a
	// confirmed conflicting head; a CI settlement of the head that settlementRedecidesConflict owes
	// a read for; or a head move of an issue still in the workflow. The daemon answers it
	// with a ladder of reads (workflowRuntime.queueMergeState); nil asks for none, which is the
	// API-only daemon and a test that drives the reads itself.
	ReadMergeState func(issue string)
	// ReadBaseMergeStates is asked, on the commit of a push to base of repo (basePush), to read
	// GitHub's merge state for the open pull requests of active issues on that base, by issue.
	// The issues are named all at once, so that one push makes one batch of reads of its base
	// rather than one read of each pull request (workflowRuntime.queueBaseMergeStates, GraphQL
	// queries of a few pull requests each, asked for by number). The reads are never empty and
	// follow the order of the push's walk. Each entry says whether its issue is owed one read
	// rather than a ladder of reads (BaseRead.Once). Nil asks for none, as ReadMergeState's nil does.
	ReadBaseMergeStates func(repo, base string, reads []BaseRead)
	// HoldCatchUp is told the outbox row of a catch-up the engine wrote held, once the fact that
	// wrote it has committed (claimReady, for an intake.ClaimReady the outbox's start row marked
	// paced): the daemon joins that row to its wake pacing's queue, where it waits its turn with
	// the role processes supervision launches, and makes it due when the pacer lets it out (the
	// daemon's catchUpPacing). nil is the pacing off, which is this package's convention for a
	// collaborator a deployment does not have, as NoteUnread is: the catch-up is then due at
	// once, exactly as every other catch-up is. The engine reads no configuration of the pacing
	// and knows no pacer; what the rate and the burst were is the outbox's to log, where the wake
	// runs (the daemon's wakeRan).
	HoldCatchUp func(id int64, issue string)
	// MessageMarked is told the claim a listener's report marked for a waiting Envoy message, with
	// the mark the store holds, once the report's fact has committed (listenerWake): the daemon
	// posts it to the claim's machine, whose waiting wake moves to the pacing's message queue
	// (supervise.MessageMarked). nil tells nobody, and the mark still stands in the store for the
	// next launch and the next boot to read.
	MessageMarked func(token claim.Token, mark time.Time)
	// PublishRoleHolders queues the role-holder publication of issue, due at nextAt, and wakes the
	// issue's board lane once the fact's transaction commits: the one queue-and-wake path, which the
	// daemon wires to workflowRuntime.enqueueRoleHolders (store.EnqueueRoleHolders, then the board
	// lane's wake on commit). enter calls it when a phase worker's entry moves the step's worker to a
	// different claim, so Dispatch's fold reaches the claim that works the step now rather than wait
	// for the next outbox sweep. Nil queues and wakes nothing: an engine built without a workflow's
	// outbox, and every test that drives no publication.
	PublishRoleHolders func(ctx context.Context, tx pgx.Tx, issue string, nextAt time.Time) error
	// Hooks are the deployment's hooks (`hooks`, config.Config.Hooks), each put in front of the
	// roles it names every Every moves back of what it selects. The empty list fires nothing:
	// the one hook a deployment that writes no key runs is the configuration's default
	// (config.DefaultHooks), never this engine's, so a deployment that configures none gets
	// none. Every hook's words arrive resolved, so the engine never reads a file and never sees
	// a path.
	Hooks []Hook
	// Experiments are the project's declared experiments (config.Project.ExperimentsDeclared),
	// of which every issue-unit one is drawn for each issue this engine records for the first
	// time, against that issue's own key (recordChild). Every project the loader reads declares
	// the memory experiment, whose unit is the tree and which is therefore drawn where a tree is
	// opened and never here, so a project that declares no experiment of its own has this engine
	// draw nothing. ExperimentSource is the random source a `random` mode is drawn with: nil is
	// experiment.CryptoSource, the daemon's own, and a test hands in one of its own. It is the one
	// source of the daemon's draws: admission draws the trees and issues it records with it too
	// (Engine.ExperimentSource).
	Experiments      []config.Experiment
	ExperimentSource func(uint64) (uint64, error)
	// StepAgent is the daemon's read of the agent of a step at the moment the engine writes the
	// step's end (endRun): the session its claim records and the model that answered it last in
	// that session (supervise.Machine.LastAnswer), read from the claim's machine without waiting
	// on a decision in flight. tx is the fact's own transaction, which holds the fact lock: a read
	// the agent's record needs is made in it, never on another connection and never a write. Nil
	// reads nothing, so a record names no session and no model, which is the API-only daemon and
	// every test that reads no agent.
	StepAgent func(ctx context.Context, tx pgx.Tx, agent claim.Token) StepAgent
	// SlotRule is the slot rule this engine's transitions read (record.SlotRule): the slot mark
	// each start of a phase worker carries (StartOrOwe). The zero value is the daemon's own rule
	// (record.SlotRule.OrMain), which every engine a caller builds without one runs.
	SlotRule record.SlotRule
	// ReadTotals reads the totals of each live launch of agents, before a fact's transaction
	// (ReadFact), each read bounded by 5 s. It answers each read that gave totals. A step's start
	// and end use these reads (keepStartTotals, writeCounts). Nil reads nothing, and an end then
	// writes neither a set model nor answers.
	ReadTotals func(ctx context.Context, agents []claim.Token) FactReads
	// WorkspaceDir is the directory the runtime starts a role's process of the issue key in, when
	// it works repo, that role's working copy: the reviewer's own clone of the issue for the
	// reviewer, which no other role writes, and the issue's workspace for every other role. The
	// working copy line each start and resume of a phase's worker opens its task with
	// (WorkingCopy, task, resumeText) names it for the repository the issue's record holds at the
	// composing and the phase's worker, and names the branch alone for a record that holds no
	// repository, every launch of which the daemon refuses; every send of such a task names it
	// again for the repository the process it goes to works and that process's role
	// (Engine.WorkingCopyAtSend), the zero Repository for a launch that named none, so a task kept
	// across a correction of the issue's repository names the workspace that process is in. Asked
	// for the name of the working copy of a task on a branch of its own, <KEY>.<part> in place of
	// key (workingCopyName), it is the directory beside the issue's workspace for every role, the
	// reviewer included, which each start of that task names (taskWorkingCopy) and each send names
	// again. The daemon reads it from the runtime it runs (engineWorkspaceDir in internal/daemon), the one
	// place each runtime puts that directory. Nil, or "" for a key, a repository and a role, names
	// no directory, and the task names the branch alone: an API-only daemon and every test that
	// runs no runtime.
	WorkspaceDir WorkspaceDir
}

// Engine interprets the table of each issue's walk (Walk: Table, or the table of its plan's line)
// and writes only records and outbox rows through the supplied Store.
type Engine struct {
	store record.Store
	cfg   Config
	log   *slog.Logger
	// droppedSettlements is the identities of the checks settlements whose drop checks has logged,
	// the last intake.DroppedSettlementsKept of them (logDroppedSettlement). It is marked once a
	// fact's transaction commits, and facts commit on each consumer's goroutine and the API's, so
	// the set takes its own lock (intake.RecentKeys).
	droppedSettlements *intake.RecentKeys[intake.SettlementIdentity]
	// unprovedStarts counts the merger's starts since this engine was built that carry no sign-off
	// mark because the backfill could not prove their sign-off (logUnprovedStart), each counted
	// once its move has committed. The daemon builds one engine at each boot.
	unprovedStarts atomic.Int64
}

var _ intake.Handler = (*Engine)(nil)

// New constructs a workflow engine, taking the shipped review round cap, production check bound,
// default steps, deployment and clock for every one of them a caller omits, and the daemon's own
// slot rule (record.MainRule) where it names none. A deployment it takes is a fresh map of
// Legion's own roles for each engine, so a role one engine adds reaches no other.
func New(store record.Store, cfg Config, log *slog.Logger) *Engine {
	if cfg.ReviewRoundCap <= 0 {
		cfg.ReviewRoundCap = 3
	}
	if cfg.ProductionCheckBound <= 0 {
		cfg.ProductionCheckBound = 336 * time.Hour
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.ExperimentSource == nil {
		cfg.ExperimentSource = experiment.CryptoSource
	}
	if cfg.DefaultSteps == nil {
		cfg.DefaultSteps = config.Project{}.RunsByDefault()
	}
	if cfg.Deployment.Roles == nil {
		cfg.Deployment = plan.Deployment{Roles: plan.BuiltinRoles()}
	}
	if log == nil {
		log = slog.Default()
	}
	cfg.SlotRule = cfg.SlotRule.OrMain()
	return &Engine{store: store, cfg: cfg, log: log, droppedSettlements: intake.NewRecentKeys[intake.SettlementIdentity](intake.DroppedSettlementsKept)}
}

func (e *Engine) now() time.Time { return e.cfg.Clock().UTC() }

// SlotRule is the slot rule this engine runs (Config.SlotRule, the daemon's own where its caller
// named none): the rule the admission pass that shares the engine judges by too, so the slot mark
// of each start and the pass's judgement read one rule.
func (e *Engine) SlotRule() record.SlotRule { return e.cfg.SlotRule }

// phaseHeldLine is the line the engine writes once its fact commits at a failed claim's move into
// held (claimFailed) and at each escalation of a hold (retryOrEscalate), naming the issue, its
// tree, the phase it was held from, the role and the reason. The other three moves into held write
// lines of their own: the stop of a task `workflow: a task is stopped` (stopTask), a parent's hold
// before its retro `workflow: a parent is held before its retro` (holdBeforeRetro), and the move of
// a task that leaves the issue held for another task's hold `workflow: phase changed` (arrive),
// which names the phase the issue stands in beside the task's (issuePhase).
const phaseHeldLine = "workflow: a phase is held"

// ExperimentSource is the random source every `random` experiment is drawn with
// (Config.ExperimentSource): this engine's draw of each child it records, and admission's of each
// tree and issue it records, which reads it here rather than holding a second one.
func (e *Engine) ExperimentSource() func(uint64) (uint64, error) { return e.cfg.ExperimentSource }

// Deployment is the roles a step may name as this engine holds them (Config.Deployment, Legion's
// own where its Config set none): the deployment the engine judges a lost role by (lostRole). The
// daemon's outbox takes it from the running engine to judge each queued merge-forward message
// (MergeForwardAt), whichever daemon wrote the row.
func (e *Engine) Deployment() plan.Deployment { return e.cfg.Deployment }

// byReviewApp says whether login is the review App's bot (Config.ReviewAppLogin). With no login
// configured, it is no one's.
func (e *Engine) byReviewApp(login string) bool {
	return e.cfg.ReviewAppLogin != "" && login == e.cfg.ReviewAppLogin
}

// sameRepository is whether a and b name one repository: the same name, compared without case as
// GitHub compares names, or the two names of a configured rename (Config.RepositoryRenames).
func (e *Engine) sameRepository(a, b string) bool { return e.cfg.RepositoryRenames.Same(a, b) }

// Apply changes workflow-owned phase state for one durable intake fact. It never performs I/O;
// every externally visible consequence is an outbox row committed with the record change.
//
// After applying a fact, askMergeState schedules a read if the round needs one. A refused
// fact asks for no read. The central switch keeps an early return from a handler from
// silently stopping the ladder.
func (e *Engine) Apply(ctx context.Context, tx pgx.Tx, fact intake.Fact) (intake.Result, error) {
	result, err := e.apply(ctx, tx, fact)
	if err != nil || result.Refusal != nil {
		return result, err
	}
	return result, e.askMergeState(ctx, tx, fact)
}

func (e *Engine) apply(ctx context.Context, tx pgx.Tx, fact intake.Fact) (intake.Result, error) {
	// An architect's request is judged again on the record as the fact reads it before its
	// handler runs (requestRefusal); its refusal writes nothing and is left unspent.
	if refusal, err := e.requestRefusal(ctx, tx, fact); err != nil || refusal != nil {
		return intake.Result{Refusal: refusal, Unspent: refusal != nil}, err
	}
	switch fact := fact.(type) {
	case intake.DispatchIssue:
		return e.dispatchIssue(ctx, tx, fact)
	case intake.GateRegistered:
		return e.gateRegistered(ctx, tx, fact)
	case intake.DispatchArtifact:
		return e.dispatchArtifact(ctx, tx, fact)
	case intake.GateAboveDispatch:
		return e.gateAboveDispatch(ctx, tx, fact)
	case intake.PendingBasisRead:
		return e.pendingBasisRead(ctx, tx, fact)
	case intake.BasisChangesRead:
		return e.basisChangesRead(ctx, tx, fact)
	case intake.ReparentRead:
		return e.reparentRead(ctx, tx, fact)
	case intake.GateRequestFound:
		return e.gateRequestFound(ctx, tx, fact)
	case intake.CatchUpApplied:
		return e.catchUpApplied(ctx, tx, fact)
	case intake.DispatchAskOpened:
		return e.dispatchAskOpened(ctx, tx, fact)
	case intake.DispatchAskClosed:
		return e.dispatchAskClosed(ctx, tx, fact)
	case intake.DispatchAskReply:
		return e.dispatchAskReply(ctx, tx, fact)
	case intake.DispatchApprovalMoved:
		return e.dispatchApprovalMoved(ctx, tx, fact)
	case intake.DispatchAskRestored:
		return e.dispatchAskRestored(ctx, tx, fact)
	case intake.HandoffComplete:
		return e.handoff(ctx, tx, fact)
	case intake.DefectReport:
		return e.defectReport(ctx, tx, fact)
	case intake.DefectWithdrawal:
		return e.defectWithdrawal(ctx, tx, fact)
	case intake.PullRequestOpened:
		return e.pullRequestOpened(ctx, tx, fact)
	case intake.PullRequestSynchronized:
		return e.pullRequestSynchronized(ctx, tx, fact)
	case intake.Push:
		return e.push(ctx, tx, fact)
	case intake.BasePush:
		return e.basePush(ctx, tx, fact)
	case intake.PullRequestChecks:
		// A settlement on the head of a released pod's pull request wakes that pod before the
		// settlement is applied, so the woken role's task names the settlement this very
		// transaction records (wakeOnSettlement).
		// The claims it woke are told no role message of that settlement: their wake tasks already
		// name it (tellChecks).
		woken, err := e.wakeOnSettlement(ctx, tx, fact)
		if err != nil {
			return intake.Result{}, err
		}
		return e.checks(ctx, tx, fact, woken)
	case intake.PullRequestMergeability:
		return e.mergeability(ctx, tx, fact)
	case intake.PullRequestReview:
		return e.review(ctx, tx, fact)
	case intake.PullRequestMerged:
		return e.merged(ctx, tx, fact)
	case intake.PullRequestClosed:
		return e.closed(ctx, tx, fact)
	case intake.PullRequestDequeued:
		return e.dequeued(ctx, tx, fact)
	case intake.PullRequestReviewRequests:
		// It records nothing: the read it asks for (askMergeState) counts the requests.
		return intake.Result{}, nil
	case intake.PullRequestMergeStateUnread:
		return e.mergeStateUnread(ctx, tx, fact)
	case intake.MergeQueueReadDone:
		return e.mergeQueueReadDone(ctx, tx, fact)
	case intake.CloseChecksRead:
		return e.closeChecksRead(ctx, tx, fact)
	case intake.MergeSnapshotRead:
		return e.mergeSnapshotRead(ctx, tx, fact)
	case intake.DispatchResultChanged:
		return e.resultChanged(ctx, tx, fact)
	case intake.ConflictConfirmDone:
		return e.conflictConfirmDone(ctx, tx, fact)
	case intake.PullRequestMissing:
		return e.pullRequestMissing(ctx, tx, fact)
	case intake.ClaimReady:
		return e.claimReady(ctx, tx, fact)
	case intake.ClaimFailed:
		return e.claimFailed(ctx, tx, fact)
	case intake.SessionLost:
		return e.sessionLost(ctx, tx, fact)
	case intake.SessionStoreFault:
		return e.sessionStoreFault(ctx, tx, fact)
	case intake.ClaimWriteRefused:
		return e.claimWriteRefused(ctx, tx, fact)
	case intake.MemoryGuardKill:
		return e.memoryGuardKill(ctx, tx, fact)
	case intake.ControllerMemoryGuardKill:
		return e.controllerMemoryGuardKill(ctx, tx, fact)
	case intake.RetryOrEscalate:
		return e.retryOrEscalate(ctx, tx, fact)
	case intake.RestartPhase:
		return e.restartPhase(ctx, tx, fact)
	case intake.BackwardMove:
		return e.backward(ctx, tx, fact)
	case intake.SignOff:
		return e.signOff(ctx, tx, fact)
	case intake.CloseRoot:
		return e.closeRoot(ctx, tx, fact)
	case intake.TaskStopped:
		return e.taskStopped(ctx, tx, fact)
	case intake.PlanGiven:
		return e.planGiven(ctx, tx, fact)
	case intake.LingerExpired:
		return e.lingerExpired(ctx, tx, fact)
	case intake.DaemonBooted:
		return e.booted(ctx, tx, fact)
	case intake.CutoverMergerRepair:
		return e.cutoverMergerRepair(ctx, tx, fact)
	case intake.OwnersAcceptanceRepair:
		return intake.Result{}, e.ownersAcceptanceRepair(ctx, tx)
	case intake.CheckReport:
		return e.checkReported(ctx, tx, fact)
	case intake.CheckLookEnded:
		return e.checkLookEnded(ctx, tx, fact)
	case intake.CheckWakeDue:
		return e.checkWakeDue(ctx, tx, fact)
	case intake.CheckBound:
		return e.checkBound(ctx, tx, fact)
	case intake.RetroReport:
		return e.retroReported(ctx, tx, fact)
	case intake.RetroBoundEnded:
		return e.retroBoundEnded(ctx, tx, fact)
	case intake.ListenerWake:
		return e.listenerWake(ctx, tx, fact)
	case intake.PodBackstopDue:
		return e.podBackstopDue(ctx, tx, fact)
	case intake.VolumeNearFull:
		return e.volumeNearFull(ctx, tx, fact)
	case intake.WorkerSilent:
		return e.workerSilent(ctx, tx, fact)
	case intake.WorkerBackgroundStalled:
		return e.workerBackgroundStalled(ctx, tx, fact)
	case intake.ControllerTick:
		return e.statusRepairTick(ctx, tx)
	case intake.EntrySweep:
		return intake.Result{}, e.expireDeferredReviews(ctx, tx)
	default:
		return intake.Result{}, nil
	}
}

func (e *Engine) dispatchIssue(ctx context.Context, tx pgx.Tx, fact intake.DispatchIssue) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Key)
	if err != nil {
		return intake.Result{}, err
	}
	// The issue may be an ancestor that steps of other roots wait on, closed, whatever tree it is
	// in or none (dispatch://INFRA-3320, R1), so this, which queues the pending-basis seed of each
	// step its event is a cue for, runs before the record's own fences and before an unrecorded
	// issue's return. The event of a sign_off's own retro write is no cue (signOffWriteAhead).
	if !signOffWriteAhead(issue, fact) {
		if err := e.readBasisOnCue(ctx, tx, fact); err != nil {
			return intake.Result{}, err
		}
	}
	if fact, err = SettleRetainedRepository(fact, issue); err != nil {
		return intake.Result{}, err
	}
	if issue == nil {
		return e.recordChildUnderLiveTree(ctx, tx, fact)
	}
	// The record's repository is Dispatch's fact, so an event resolving the issue to another moves
	// the record onto it, written from what the event's preparation read from GitHub for that
	// repository (ApplyRepositoryChange). This runs before any fence below: an edit of the
	// repository alone changes no status. So does the telling of a root a person has made a child
	// of a live tree (tellReparented), which is a parent change and often no status change at all.
	if !issue.Outdates(record.EventSeq, fact.Seq) {
		if err := e.ApplyRepositoryChange(ctx, tx, *issue, fact); err != nil {
			return intake.Result{}, err
		}
		if err := e.tellReparented(ctx, tx, issue, fact); err != nil {
			return intake.Result{}, err
		}
	}
	// The event of a next change's own todo write, which the outbox marked with the write's UUID,
	// moves nothing, however far the record has moved on since the change started
	// (ownNextChangeWrite). It is taken before the hand-over's fence and the sequence fence. Of the
	// events the record has already applied, only a redelivery of the matched event and one whose
	// identity the sweep retired are consumed there, so they delete no fence and queue no
	// re-assert; where the identity is not matched yet and the record has already passed the
	// write's own event, that event takes row 5: not matched, it takes dispatchIssue's path, as a
	// fact with no write id does.
	if consumed, err := e.ownNextChangeWrite(ctx, tx, *issue, fact); err != nil || consumed {
		return intake.Result{}, err
	}
	if consumed, err := e.rejectStaleHandover(ctx, tx, *issue, fact); err != nil || consumed {
		return intake.Result{}, err
	}
	// Admission, which runs after this handler, records every newer observation of a recorded
	// issue (its title, rank, parent, and status) and owns a todo's re-admission. The engine reacts
	// only to a newer status, and records the observation itself when it keeps its own status over it.
	//
	// This is the sequence fence, which the engine and admission both keep: an event the record
	// has already applied — a redelivery, or one older than the newest the record took — teaches
	// the record nothing (record.Issue.Outdates), so nothing below here runs for it. The engine's
	// own reaction waits behind a second fence, the status one, and that fence stands below the
	// mark: an event the record has not applied is news of the issue whether or not it moves its
	// status.
	if issue.Outdates(record.EventSeq, fact.Seq) {
		return intake.Result{}, nil
	}
	// The daemon has seen the issue move (record.Issue.MovedAt). This is the first of the eleven
	// points that write that mark, and the rule every one of them follows is written here.
	//
	// The mark is written where the record changes, never from a list of fact kinds. A list would
	// silently miss a kind a later change adds — the mark would stop being written for it, with
	// nothing failing to say so — and three of the six movements are no fact of their own anyway:
	// a phase change, a start and a recorded handoff are consequences several different facts
	// reach. So each site sits at the write it is about. Nine are in this package: this one, the
	// Dispatch event of the issue; the pull request's row (Engine.putPullRequest); the phase
	// write (Engine.transition and Engine.retryPhase); the hold a failed claim writes
	// (Engine.claimFailed); the handoff's phase row and the completion that records it
	// (Engine.handoff); the wait on a person a root enters (enterAwaiting); the resume of a root
	// a person answered, which starts its architect again (ResumeAwaitedRoot, for the promotion
	// that answers the wait and for the root told in place alike); and the start (StartOrOwe).
	//
	// The other two are the admission pass's own writes of a phase and of a start, which no
	// fact of the issue carries and which this package therefore never sees: the re-admission
	// that opens a new generation of a tree (admit's readmit), and the promotion of a root the
	// line has been holding, which opens its tree and queues its architect's start (admit's
	// promoteHolds). Unmarked, a root the pass had just started would carry the stamp of the
	// moment a person labelled it, and the next pass would read a tree the daemon opened a
	// second ago as a tree that had stopped (admit's tellStalledTrees).
	//
	// Here the mark goes past the sequence fence above and before the status fence below, because
	// a movement is every Dispatch event of the issue that is new to the record, and not only one
	// that moves its status (dispatch://INFRA-2560, R3: a Dispatch event of the issue). An event
	// the record has already applied stopped at that sequence fence and moves nothing; every event
	// past it changes the record, whatever this handler then does with it. Where its status is new
	// to the record the handler's own write is that change: an observation kept over the daemon's
	// own status (keepStatus), a status the daemon sets back after a session wrote it
	// (sessionStatusWrite), a leave, a child's re-entry. Where it is not — the steady state of a
	// running issue, the record and the event carrying one status between them — the change is the
	// observation admission writes below this handler (admit's recordObservation, or a
	// re-admission): a rename, a re-rank, a re-parent or a label change, each of them news of the
	// issue, and the event's own sequence with it. Marking below the status fence instead would
	// leave every edit of a running issue unmarked, which is the whole steady state of a tree at
	// work, and the tree would read as quieter than it is.
	//
	// What it leaves out, by fact.DaemonActor, is the daemon talking to itself: the status the
	// daemon writes to Dispatch comes back as an event its own session authored
	// (intake.OwnStatusWrite, and the decode's daemonActor), both for the write a route makes and
	// for the re-assertion sessionStatusWrite queues when somebody else wrote a status. Counting
	// those would make a stopped tree move for ever: nothing outside the daemon happened, and the
	// daemon's own re-assertion would keep refreshing the mark of an issue nobody is working.
	//
	// Four other paths are deliberately left unmarked. The boot's read of the Dispatch listing
	// records an observation of its own (admit.Admission.Reconcile and applySummary), which is
	// the daemon catching up with what it already knew rather than news of the issue; it is the
	// observation that is left unmarked, so a re-admission the same listing brings is marked
	// all the same, at the write site in admit's readmit, since the generation it opens is news
	// of the issue whatever read brought it. The status repair (statusRepairTick) queues the
	// status of the phase the issue already stands in, so it writes no movement of its own. A
	// claim's activity report or state change writes the claims table and never the issue: a
	// session that is up is no proof that the issue it holds has moved, which is the whole of
	// what this mark is for. And the daemon's own sends of work the record already owes a phase
	// worker are starts that mark nothing (startOrOwe's reassertion): every send of an owed
	// entry — admission's sweep on every pass and each minute, its slot repair, readyWorkerTask,
	// the boot's resume by rule, the cutover's one-time repair (cutoverMergerRepair) and the
	// silence repair (sendOwedEntry) — and the phase's resume task the boot's resume, the
	// cutover's repair and the silence repair send a claim level with its entry. The
	// movement is the fact that raised the entry, which the transition's phase write and its
	// start mark below (Engine.transition, StartOrOwe), and not each delivery of it.
	// An event that changed nothing of the issue but the priority Dispatch resolves it to — an
	// ancestor's priority or parent moved (intake.DispatchIssue.ResolvedOnly) — is no work of the
	// issue's own, so it marks no movement either, while the record still takes its priority.
	if !fact.DaemonActor && !fact.ResolvedOnly {
		if err := e.store.MarkIssueMoved(ctx, tx, issue.Key, e.now()); err != nil {
			return intake.Result{}, err
		}
	}
	if err := e.askAncestorsReadOnShownChange(ctx, tx, *issue, fact); err != nil {
		return intake.Result{}, err
	}
	// The engine reacts to a newer status alone: an event carrying the status the record holds is
	// an edit, which it leaves to the observation admission records (admit's recordObservation).
	if fact.Status == issue.Status {
		return intake.Result{}, nil
	}
	// An event carries the whole issue, so it writes a status only when its status differs from the
	// one Dispatch showed at the event before it. One that does not is an edit — a rank, title or
	// label change — made while a status the daemon queued has not reached Dispatch, whoever made it.
	// A route's own write (intake.DispatchIssue.StatusMove) is a status Dispatch confirmed the daemon
	// wrote, applied ahead of events the consumer has not delivered, so it is a move whatever the
	// record last saw Dispatch show.
	if fact.Status == issue.DispatchStatus && !fact.StatusMove {
		return intake.Result{}, e.keepStatus(ctx, tx, *issue, fact)
	}
	// The event of a close_root's own done write, which reaches Dispatch before the close's fact,
	// leaves nothing while the record holds the issue in the workflow (closeRootWriteAhead): the
	// observation is recorded with the status kept (keepStatus), which stops admission at its
	// sequence fence, and the fact decides the close, taken or with the route writing the status
	// back.
	if closeRootWriteAhead(issue, fact) {
		return intake.Result{}, e.keepStatus(ctx, tx, *issue, fact)
	}
	if reasserted, err := e.sessionStatusWrite(ctx, tx, *issue, fact); err != nil || reasserted {
		return intake.Result{}, err
	}
	if record.OutOfWorkflow(fact.Status) {
		// The move is the issue's status now, so no status write the daemon queued before it lands
		// over it: a set-back queued over an outside backlog would otherwise find a person's later
		// backlog on Dispatch and write over that.
		if err := e.store.DropStatusWrites(ctx, tx, issue.Key); err != nil {
			return intake.Result{}, err
		}
		if issue.Phase == phase.Verifying && fact.Status == record.DoneStatus {
			if err := e.personClosedPast(ctx, tx, issue); err != nil {
				return intake.Result{}, err
			}
		}
		return intake.Result{}, e.leave(ctx, tx, *issue, fact.Status)
	}
	// A todo written on a held root whose tree does not linger releases the hold
	// (releaseHeldRoot). Its test is the complement of admission's own, by construction and not
	// by a reader's care: both ask record.Issue.Readmittable, so the two can never both fire. A
	// root that lingers or stands done is re-admitted there at a new generation, and a root held
	// from a phase stands at neither, which keeps the park and un-park of a lingering root on
	// its new generation. A held child is untouched, and comes back through ReenterChild below.
	if fact.Status == "todo" && claim.IsTreeRoot(issue.Key, issue.Tree) && issue.Phase == phase.Held && issue.Hold != nil && !issue.Readmittable() {
		return intake.Result{}, e.releaseHeldRoot(ctx, tx, *issue, fact)
	}
	if fact.Status == "todo" && !claim.IsTreeRoot(issue.Key, issue.Tree) {
		return intake.Result{}, e.ReenterChild(ctx, tx, *issue, fact)
	}
	return intake.Result{}, nil
}

// releaseHeldRoot takes a todo written on a held root whose tree does not linger: the one status
// a person's move in the Dispatch dashboard, the controller's set_status and an operator's
// `legion issue status` all reach the record as (R7). The hold is cleared, the issue returns to the
// phase the hold came from and that phase's role is started with its task, which is the effect
// of the architect's retry_or_escalate with retry. Nothing else moves: no new generation, no
// reset of the rounds, no new pod, and no change of place in the admission line.
//
// The todo is a person's re-admission of the root all the same, a retry of its own however often
// the root was held and moved back to todo in its generation: every start of the root it produces
// names it, by the todo's sequence in the root's Dispatch event log (withReadmission,
// record.Readmission), so each claim those starts reach starts the hour of its failed launches over
// once for it and launches without waiting that hour out. That is each
// start this writes, and each start it leaves to a later fact, whose wait keeps the re-admission:
// the return out of awaiting_children of a root whose open children hold the retried phase
// (record.ChildrenWait.Readmission), a step that waits for its agent (record.WaitedStart), and the
// first step of a stopped task left waiting at no act, which admission or a need's completion
// starts (waitAtNoAct, startReady).
//
// The observation is taken into the value the retry writes (observedIssue), so the one row this
// transaction writes for the issue carries both: the recorded status kept, which stops
// admission — running after this handler — at its sequence fence so it never writes
// `status: todo` over the release, and the phase the hold came from.
//
// The Dispatch status of the phase the issue ends in is queued whatever path it ended on
// (retryPhase answers that phase), as a phase transition queues it, so the board shows the phase
// the issue works and a later todo on the same issue is a status change again. It is enqueued
// here rather than through Engine.status, which writes nothing when the record's own status
// already holds the status asked for: a hold changes no status, so the record still reads the
// status of the phase it was held from — in_progress, testing, needs_review — while Dispatch
// reads todo, and the write the board needs is the one Engine.status would drop.
// correctStatuses bypasses Engine.status for this same trap.
//
// Where the release's own path moved the issue — a standing red that sends it back to
// implementing, a review round that settles — that move queued a row of its own through
// Engine.status, and that row is harmless beside this one: it is keyed on the status the record
// held rather than on the todo Dispatch shows (record.StatusWrite.ObservedStatus), so the
// executor finishes it without a write (the daemon's outbox status), and where the status it
// would have written is the one the record already held it was dropped at the queue and there is
// no row at all. The row this line queues names the todo, so it is the one that writes.
//
// A hold of the root's plan (planHold) is not a failure a retry answers. A todo on a root held for
// its stopped task ends the stop: a task whose work ran starts again at its first step
// (startAtFirstStep), and a task stopped before its first step went out waits for that step again
// (waitForFirstStep). Where a step of that task names a role the deployment no longer defines,
// the stop stands instead and the owner is told again (keepLostStop). A todo on a root held before
// its retro (record.HoldForChildren) leaves the hold, since the retro starts by itself once nothing
// holds the root, keeps the observation, and logs why. It queues the status the record keeps, the
// last step's, over the todo, with the reason the hold still stands posted beside it
// (heldParentWait's reason), so the person who set the todo reads why the board went back, as the
// release of any other hold queues the status of the phase it ends in: every later status write of
// the issue is keyed on the record's status (Engine.status), the retro's that ends the hold among
// them (StartHeldRetro), and finds the board at it only once this row has put it back.
//
// A root whose plan holds several tasks is held where no task runs and one is held or stopped
// (issuePhaseOfTasks), so its hold is that of its held and stopped tasks together. The todo names no
// task, so each of them is released, in task id order, on the copy of the root read for it, by the
// rule above, as the one task of a plan of one is released: each copy read as observed, and each
// after the first read again from the record the release before it wrote, the observation with it
// (scopeAgain), since every path above writes the issue (putScope). Where no task of its plan stands
// held, the hold is the root's own, read on the task that stands where it stands (standingScopeOn),
// on the one read of the plan its tasks' scopes were read on (scopesOn).
// The status queued for the tasks retried is that of the phase the root then stands in: the one the
// retry answers where it retried one task, and the record's (phaseNow) where it retried several.
func (e *Engine) releaseHeldRoot(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.DispatchIssue) error {
	ctx = withReadmission(ctx, record.Readmission{Issue: issue.Key, Seq: fact.Seq})
	released, err := e.observedIssue(ctx, tx, issue, fact)
	if err != nil {
		return err
	}
	stored, err := e.store.Plan(ctx, tx, released.Key, released.Generation)
	if err != nil {
		return err
	}
	var holds []TaskScope
	for _, s := range scopesOn(released, stored) {
		if standsHeld(s.issue) {
			holds = append(holds, s)
		}
	}
	if len(holds) == 0 {
		s := noPlanScope(released)
		if stored != nil {
			if s, err = standingScopeOn(released, stored); err != nil {
				return err
			}
		}
		holds = []TaskScope{s}
	}
	var ended phase.Phase
	retried := 0
	for i, s := range holds {
		if i > 0 {
			if s, err = e.scopeAgain(ctx, tx, s); err != nil {
				return err
			}
			if !standsHeld(s.issue) {
				continue
			}
		}
		held, w := s.issue, s.walk
		switch {
		case !planHold(held, w.Stored):
			if ended, err = e.retryPhase(ctx, tx, s, releaseReason, false); err != nil {
				return err
			}
			retried++
		case record.HeldForChildren(held):
			wait, err := e.heldParentWaitOf(ctx, tx, held)
			if err != nil {
				return err
			}
			e.logOnCommit(ctx, "workflow: a todo leaves the hold of a root that waits before its retro; its retro starts once nothing holds it",
				"issue", issue.Key, "hold", wait.held.code, "holding", wait.held.names)
			if _, err := e.putScope(ctx, tx, &s); err != nil {
				return err
			}
			if err := e.enqueue(ctx, tx, issue.Key, record.OrdinaryStatusWrite(issue.Status, fact.Status, wait.reason())); err != nil {
				return err
			}
		default:
			lost, isLost := w.lostFrom(1, e.cfg.Deployment)
			switch {
			case isLost:
				err = e.keepLostStop(ctx, tx, s, lost, fact)
			case !w.Place.Started():
				err = e.waitForFirstStep(ctx, tx, s, restartReason)
			default:
				err = e.startAtFirstStep(ctx, tx, s, restartReason)
			}
			if err != nil {
				return err
			}
		}
	}
	switch {
	case retried == 0:
		return nil
	case retried > 1:
		if ended, err = e.phaseNow(ctx, tx, released); err != nil {
			return err
		}
	}
	return e.enqueue(ctx, tx, issue.Key, record.OrdinaryStatusWrite(PhaseStatus(ended), fact.Status, ""))
}

// releaseReason is the daemon's own reason for that release, which the restarted role's task and
// the log line of the release both carry: it names the status write that made it, since no caller
// of the status route names a reason of its own (R7).
const releaseReason = "the issue was set to todo while its phase was held"

// operatorRetryReason is the reason of the operator's retry of a phase (restartPhase), which the
// restarted role's task and the log line of the retry carry.
const operatorRetryReason = "the operator retried this phase's worker"

// restartReason is the daemon's own reason for a todo's end of a stopped task's stop, which the task
// of its first step's worker and the log line of the restart carry, for the same reason, and the log
// line of a task stopped before its first step that waits for that step again.
const restartReason = "the issue was set to todo while its task was stopped"

// sessionStatusWrite takes a lifecycle status change written by a session whose write the workflow
// does not act on. A session holding a claim in the issue's tree is an agent, never a human move,
// since a phase ends only by its completion (the `legion` tool's `handoff_complete`) and a tree
// only by the architect's sign-off. Any other session on the root of a running tree — one holding
// its admission slot, or one waiting on a person, whose tree stays live and which keeps its slot
// — another tree's agent, or one outside Legion that took the issue for its own, has no part
// in the tree it would end or park, so the tree's architect is told who wrote what. Either way the
// workflow does not react: the observation is recorded with the status kept (keepStatus), and the
// daemon re-asserts its own status through the outbox. A person's move and the daemon's own write
// carry no session (intake.DispatchIssue.ActorSession): they are the workflow's to act on.
//
// One write of a session of the tree is not set back: the owning architect's done, backlog,
// icebox or triage on a child of its tree (owningArchitectsMove). The architect decides that the
// work of a child is done, folded into another issue or no longer needed, and the child's status
// in Dispatch is the one field that records that decision (dispatch://INFRA-3178). For that write
// the function answers that it did not handle it, so dispatchIssue takes the move as it takes a
// person's: it drops the status writes it queued for the child, and the child leaves the workflow
// (leave). Every other write of a session of the tree is set back. That is a status that moves
// the workflow or todo, any status of a phase worker, a child's own architect's status on its own
// issue, an architect's status on an issue it does not own, and any status on the tree root.
func (e *Engine) sessionStatusWrite(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.DispatchIssue) (bool, error) {
	if fact.ActorSession == "" {
		return false, nil
	}
	agent, err := e.store.SessionClaimsTree(ctx, tx, issue.Tree, fact.ActorSession)
	if err != nil {
		return false, err
	}
	if agent {
		if stands, err := e.owningArchitectsMove(ctx, tx, issue, fact); err != nil || stands {
			return false, err
		}
	} else {
		// Whether the write lands on the root of a tree that is running now, by the one rule every
		// reader of that question asks (record.TreeRunning, record.TreeRuns): its lifecycle stands
		// open under the workflow's own authority, it does not linger, and it is not itself waiting
		// in the line for its tree to be opened. It is the lifecycle rather than a slot because a
		// slot counts one issue at work now, and a running tree holds none of its own while every
		// issue in it waits in the line.
		//
		// It is deliberately not record.TreeLive, which also calls a root waiting in the line for
		// its tree to be opened live, so that a todo child of such a root records into the tree
		// that will adopt it. The question here is whether a session's lifecycle status write lands
		// on a tree already running, and a root waiting for its slot runs nothing — a root reopened
		// inside its own linger among them, whose readmit cleared the linger while the ended run's
		// lifecycle still stands open: where no tree runs, an outside session's write is a person's
		// move, which is the whole of the question.
		waiting := claim.IsTreeRoot(issue.Key, issue.Tree) && issue.AwaitingPerson() && !issue.Lingers()
		if admitted, err := record.TreeRunning(ctx, e.store, tx, issue, e.cfg.Steps); err != nil || !admitted && !waiting {
			return false, err
		}
	}
	e.logOnCommit(ctx, "workflow: a session wrote a lifecycle status; the daemon re-asserts its own", "issue", issue.Key,
		"session", fact.ActorSession, "claims_tree", agent, "wrote", fact.Status, "status", issue.Status)
	if err := e.keepStatus(ctx, tx, issue, fact); err != nil {
		return false, err
	}
	if err := e.enqueue(ctx, tx, issue.Key, record.ReassertStatusWrite(issue.Status, fact.Status, fact.Seq)); err != nil {
		return false, err
	}
	if agent {
		// The owning architect's done on a child whose work merged is set back like any other
		// session's write, and the child's close is judged, since its checks decide it (D16, door 7).
		if fact.Status == record.DoneStatus {
			byChecks, err := e.closesByChecks(ctx, tx, issue)
			if err != nil {
				return false, err
			}
			if byChecks {
				return true, e.architectsDoneSetBack(ctx, tx, issue.Key, fact.ActorSession)
			}
		}
		return true, nil
	}
	return true, e.notice(ctx, tx, issue.Key, record.Notice{Kind: "status-reasserted", Role: claim.RoleArchitect,
		Reason: fmt.Sprintf("session %s set %s to %s, and the daemon set it back to %s", fact.ActorSession, issue.Key, fact.Status, issue.Status)})
}

// owningArchitectsMove says whether fact, the write of a session that holds a claim in issue's
// tree, is the owning architect's move of issue out of the workflow, which sessionStatusWrite does
// not set back. Five conditions make it one:
//   - The status is done, backlog, icebox or triage (record.OutOfWorkflow).
//   - The issue is not the tree root, which leaves the workflow only by the architect's sign-off
//     or close_root.
//   - A done is of a child whose current generation's work has not merged: a merged child closes
//     by its checks or a person (closesByChecks), so its architect's done is set back, and it is
//     told why.
//   - The session holds the architect claim of an issue of the tree, in any state
//     (record.Store.ArchitectIssueOfSession).
//   - That architect owns the issue by the rule of the API's operations on a child
//     (record.OwnsUnder). The tree root's architect owns every issue of its tree, so its move is
//     judged with no read of the tree. A sub-architect's move is judged over the tree's records.
//
// A move that stands writes its own log line, which names the architect's issue.
func (e *Engine) owningArchitectsMove(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.DispatchIssue) (bool, error) {
	if !record.OutOfWorkflow(fact.Status) || claim.IsTreeRoot(issue.Key, issue.Tree) {
		return false, nil
	}
	if fact.Status == record.DoneStatus {
		byChecks, err := e.closesByChecks(ctx, tx, issue)
		if err != nil || byChecks {
			return false, err
		}
	}
	architect, held, err := e.store.ArchitectIssueOfSession(ctx, tx, issue.Tree, fact.ActorSession)
	if err != nil || !held {
		return false, err
	}
	if !claim.IsTreeRoot(architect, issue.Tree) {
		members, err := e.treeMembers(ctx, tx, issue)
		if err != nil {
			return false, err
		}
		if !record.OwnsUnder(members, issue.Tree, architect, issue) {
			return false, nil
		}
	}
	e.logOnCommit(ctx, "workflow: the owning architect's status on its child stands", "issue", issue.Key,
		"session", fact.ActorSession, "architect", architect, "status", fact.Status)
	return true, nil
}

// observedIssue is issue with everything an observation of fact records on it: its title, rank,
// priority, parent, label, sequence, the status Dispatch showed and the Dispatch chain its
// preparation read (Ancestry), with the recorded status kept. It writes nothing, so a caller that
// gives the issue a phase of its own puts the two in one row (releaseHeldRoot).
func (e *Engine) observedIssue(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.DispatchIssue) (record.Issue, error) {
	ancestry, err := e.Ancestry(ctx, tx, issue, fact.Ancestry)
	if err != nil {
		return issue, err
	}
	issue.Title, issue.Rank, issue.Priority, issue.Resolved, issue.Parent, issue.LastDispatchSeq = fact.Title, fact.Rank, fact.Priority, fact.Resolved, record.ParentOf(fact.Parent), fact.Seq
	issue.HandedOver, issue.DispatchStatus, issue.Ancestry = fact.HandedOver, fact.Status, ancestry
	return issue, nil
}

// keepStatus writes that observation (observedIssue). Admission, running after this handler,
// then records none of that status: a live event stops at its sequence fence, and a boot listing
// the engine applied this way keeps the recorded status (admit's applySummary), so neither frees
// the slot nor re-admits on it.
func (e *Engine) keepStatus(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.DispatchIssue) error {
	observed, err := e.observedIssue(ctx, tx, issue, fact)
	if err != nil {
		return err
	}
	return e.WriteIssue(ctx, tx, observed)
}

// askAncestorsReadOnShownChange asks each issue above issue in verifying to read its checks
// (askAncestorsRead) where fact changes what Dispatch shows of issue, its status or its parent. A
// change of what Dispatch shows of an issue changes what the close of each issue above it in
// verifying waits for, whoever wrote it: the echo of the daemon's own status write among them,
// since a read made before that write reached Dispatch saw the old status. The read reads the
// children from Dispatch after the change.
func (e *Engine) askAncestorsReadOnShownChange(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.DispatchIssue) error {
	recordedParent := ""
	if issue.Parent != nil {
		recordedParent = *issue.Parent
	}
	if fact.Status != issue.DispatchStatus || fact.Parent != recordedParent {
		return e.askAncestorsRead(ctx, tx, issue)
	}
	return nil
}

// rejectStaleHandover consumes a daemon-authored todo that was written for a closed tree but
// arrived after its root came back. The durable hand-over fence is checked in intake's serialized
// transaction, not before the outbox PATCH: otherwise the reopen and this event could both act on
// the child. Keep the child in its live tree, reassert its workflow status, and fence admission
// from seeing this todo by recording the event sequence.
//
// It runs before dispatchIssue's sequence fence, so the todo can reach it after a newer event of
// the child was applied: delivered late, or replayed from a message the intake gave up on, however
// late. Such a todo is still consumed, its fence row deleted and the status reasserted, but it
// records nothing on the child: the newer event's title, sequence and Dispatch status stand, and
// the sequence they hold already fences admission from it.
func (e *Engine) rejectStaleHandover(ctx context.Context, tx pgx.Tx, issue record.Issue, fact intake.DispatchIssue) (bool, error) {
	if !fact.DaemonActor || !fact.HandedOver || fact.Status != "todo" {
		return false, nil
	}
	handover, err := e.store.Handover(ctx, tx, issue.Key)
	if err != nil || handover == nil {
		return false, err
	}
	root, err := e.store.Issue(ctx, tx, handover.Tree)
	if err != nil {
		return false, err
	}
	if !handover.Cancelled && issue.Tree == handover.Tree && root != nil && root.LingersAt(handover.Generation) {
		return false, nil
	}
	if err := e.store.DeleteHandover(ctx, tx, issue.Key); err != nil {
		return false, err
	}
	if !issue.Outdates(record.EventSeq, fact.Seq) {
		if err := e.keepStatus(ctx, tx, issue, fact); err != nil {
			return false, err
		}
	}
	if issue.Status != fact.Status {
		if err := e.enqueue(ctx, tx, issue.Key, record.ReassertStatusWrite(issue.Status, fact.Status, fact.Seq)); err != nil {
			return false, err
		}
	}
	e.logOnCommit(ctx, "workflow: rejected stale hand-over event", "issue", issue.Key, "tree", handover.Tree, "linger", handover.Generation)
	return true, nil
}

// recordChildUnderLiveTree owns the otherwise unrecorded-child edge from decision 13. Admission
// records only roots and orphans because this runs first in intake.ApplyFact.
func (e *Engine) recordChildUnderLiveTree(ctx context.Context, tx pgx.Tx, fact intake.DispatchIssue) (intake.Result, error) {
	if fact.Status != "todo" || fact.Parent == "" {
		return intake.Result{}, nil
	}
	parent, err := e.store.Issue(ctx, tx, fact.Parent)
	if err != nil || parent == nil {
		return intake.Result{}, err
	}
	root, err := e.store.Issue(ctx, tx, parent.Tree)
	if err != nil || root == nil {
		return intake.Result{}, err
	}
	live, err := record.TreeLive(ctx, e.store, tx, *root, e.cfg.Steps)
	if err != nil || !live {
		return intake.Result{}, err
	}
	return intake.Result{}, e.recordChild(ctx, tx, *root, fact)
}

// recordChild records an unrecorded todo child under root's live tree on the repository its event
// resolves to, or, when that is none or one GitHub does not answer for as a repository a role App
// reaches, records nothing and says why on the child and to the architect that owns its parent
// (refuseChild). A child recorded on a repository nothing named before has that repository heard
// and cached from here (Config.HearRepository).
//
// The daemon holds no record of this child, so this entry is the one moment the issue-unit
// experiments the project declares are drawn for it (drawExperiments), in the transaction that
// records it: a draw covers a unit from the moment the daemon records that unit, so a re-entry, a
// rerun and an adoption, each of a record the daemon already holds, draw nothing, and an
// experiment declared after a child was recorded never reaches it.
func (e *Engine) recordChild(ctx context.Context, tx pgx.Tx, root record.Issue, fact intake.DispatchIssue) error {
	resolution, err := e.ResolveIssueRepository(fact)
	if err != nil {
		return err
	}
	if resolution.Refusal != "" {
		return e.refuseChild(ctx, tx, root, fact.Key, fact.Parent, fact.ResolvedRepo, resolution)
	}
	if err := e.enterChild(ctx, tx, root, fact, root.TreeRun(), false, resolution); err != nil {
		return err
	}
	e.HearRepository(ctx, resolution.GitHubRepo)
	return e.drawExperiments(ctx, tx, fact.Key)
}

// HearRepository QUEUES the repository an issue has just been recorded on, or its record corrected
// onto, inside the transaction that writes the record (Config.HearRepository). It makes no stream
// call under the lock and cannot fail the transaction: hearRecorded publishes once the transaction
// has returned, and only then does GitHub intake hear the repository and the runtime keep a
// repository cache of it. Admission calls it for the roots and orphans it records, and the engine
// for the children it records and the records it corrects; a deployment that configures none is
// told nothing.
func (e *Engine) HearRepository(ctx context.Context, repo string) {
	if hear := e.cfg.HearRepository; hear != nil {
		hear(ctx, repo)
	}
}

// RecordedFact is the todo fact an issue's own record already says, for a run no live event
// brought: admission's promotion of a stranded child (ReenterChild) and Adopt's entry of a queued
// root's todo members. It is a fact the daemon builds from its own record, so it keeps the stored
// priority by copying it: a fact built from what Dispatch sent carries Dispatch's, null included,
// and replaces it.
func RecordedFact(issue record.Issue) intake.DispatchIssue {
	fact := intake.DispatchIssue{
		Key: issue.Key, Seq: issue.LastDispatchSeq, Status: issue.Status, Title: issue.Title,
		Rank: issue.Rank, Priority: issue.Priority, Resolved: issue.Resolved, HandedOver: issue.HandedOver, ResolvedRepo: issue.Repo,
	}
	if issue.Parent != nil {
		fact.Parent = *issue.Parent
	}
	return fact
}

// recordedResolution is the repository an issue was first recorded on, which a re-entered or
// adopted record keeps.
func recordedResolution(issue record.Issue) Resolution {
	return Resolution{Repo: issue.Repo, DefaultBranch: issue.DefaultBranch, GitHubRepo: issue.GitHubRepo}
}

// ReenterChild takes a recorded child set back to todo into a new run under its live tree, the way
// recordChildUnderLiveTree enters an unrecorded one: the run is the child's next generation, so no
// row its previous run queued acts on it; the previous run's facts are cleared, and the architect
// above the child is told. A child whose tree is not live is an orphan, which admission, running
// after this handler, admits as a root of its own. fact carries the values the new generation
// takes — a live todo event's for a reopened child, or the child's own already-recorded ones for
// admission's promotion of a stranded child no live event ever reopened, so the run is exported
// for that caller too: one re-entry, not two.
//
// A done child's open production check stays open, at its look, through the new run, as a
// re-admitted root's does: no look starts while the run holds the child (endLookPending,
// checkWakeDue), and the check closes by its own report, at its bound (checkBound), when the run's
// merge stands the child in verifying, as replaced by that merge (closeEarlierCheck), or when the
// run leaves the workflow with no merge (leave). Only the task of its look ends here (RetireOpenLook), so the new run's worker on
// the checking role's claim is never sent it. Its open retro after the close ends as stopped by the
// todo, with no rating (EndOpenRetro), and the ended retro refuses the retro's report. The run's
// generation fences a completion left by an interrupted phase, and the look id keeps a completion
// of the old run from counting as a report on the check, as the close at the re-entry did before:
// only a report that gives the id of the check's current look, which that look's own task alone
// gave, is one (dispatch://INFRA-3518). So every claim stays live, and a report of the look its
// role read still counts while the child runs.
func (e *Engine) ReenterChild(ctx context.Context, tx pgx.Tx, child record.Issue, fact intake.DispatchIssue) error {
	root, err := e.store.Issue(ctx, tx, child.Tree)
	if err != nil || root == nil {
		return err
	}
	live, err := record.TreeLive(ctx, e.store, tx, *root, e.cfg.Steps)
	if err != nil || !live {
		return err
	}
	next := child.Generation + 1
	// The worker of the phase the child was taken out of may still finish its old turn, but its
	// completion serves the generation it took and the API refuses it once this generation begins.
	// Roles that finished earlier phases of the run stay in whatever state they stood in: this
	// re-entry starts and stops none of them, so for a child that had left the workflow each is as
	// workflow's leave and what came after it left it. The new run's starts hand each its task;
	// whether a start brings a stopped claim back is supervise's table to decide, and a start
	// resumes the recorded session, or a new one once supervise's Machine.forgetSession has dropped
	// it. These starts ask for no new session themselves, and decide nothing.
	if err := e.RetireOpenLook(ctx, tx, child.Key); err != nil {
		return err
	}
	if err := e.EndOpenRetro(ctx, tx, child, record.RetroEndTodo); err != nil {
		return err
	}
	if err := e.ClearGeneration(ctx, tx, child, e.now()); err != nil {
		return err
	}
	// The new run is the child's re-admission where a person or the controller moved it back to
	// todo, or admission promotes a child such a move stranded: its first phase's starts name it, so
	// each claim of the child starts the hour of its failed launches over once
	// (record.Issue.Readmitted). An architect's rerun_child is no such
	// move (intake.DispatchIssue.Requester): the count resets for a retry by a person or the
	// controller alone, as the architect's retry of a held phase resets nothing.
	readmitted := fact.Requester != claim.RoleArchitect
	if err := e.enterChild(ctx, tx, *root, fact, next, readmitted, recordedResolution(child)); err != nil {
		return err
	}
	return e.notice(ctx, tx, child.Key, ChildReenteredNotice(child.Key, root.Key))
}

// enterChild records a todo child under root's live tree, admitted at generation on the
// repository at names, at its default branch and with GitHub's spelling of it. A re-entered child
// keeps the repository it was first recorded with, but not the mark of a run it had before
// (record.Issue.TakenBack): the run this opens is a new one, which has stood in no phase yet, and
// a blocker it now waits on holds it like any other child's. readmitted says the run is a person's
// re-admission of the child (ReenterChild), which the record keeps as the generation it opened and
// the sequence of fact, the move (record.Issue.ReadmittedGeneration, ReadmittedSeq); a child
// entered for the first time or adopted is none.
//
// It is the one door every child enters its tree through — the architect's release_children, a
// person's move of a child to todo, and a rerun or reopen through ReenterChild — and it starts
// nothing. A child is an issue the admission cap counts now, so what starts its first phase is
// its slot: it waits at phase.Admitted in the waiting line (record.Waiting), behind its tree's
// design gate and behind whatever unfinished Dispatch issue it names, and admission's promotion
// starts it (gateOpened) when the line reaches it. The gate and the blockers are therefore read
// where the line is read, once for the whole project, rather than here once per child.
//
// A child entering beneath an ancestor the daemon has already accepted waits while that ancestor
// stands in retro or merging before anything starts it (record.AcceptedAncestor, which the
// waiting line reads),
// and the architect above the child is told so here. The two doors an agent uses refuse such a
// child outright (api's CHILD_UNDER_ACCEPTED_PARENT), so what reaches this is a person's own move
// to todo, which the daemon records rather than undoes: the record is the honest one, and the
// notice says what the daemon will and will not do with it.
//
// It draws nothing: the one entry the daemon holds no record of the child before is
// recordChild's, which draws that child's issue-unit experiments in this same transaction once
// this has recorded it.
func (e *Engine) enterChild(ctx context.Context, tx pgx.Tx, root record.Issue, fact intake.DispatchIssue, generation uint64,
	readmitted bool, at Resolution) error {
	parentKey := fact.Parent
	child := record.Issue{Key: fact.Key, Tree: root.Tree, Project: root.Project, Title: fact.Title, Parent: &parentKey, Phase: phase.Admitted,
		Generation: generation, Status: fact.Status, Rank: fact.Rank, Priority: fact.Priority, Resolved: fact.Resolved, HandedOver: fact.HandedOver, LastDispatchSeq: fact.Seq, DispatchStatus: fact.Status,
		Repo: at.Repo, DefaultBranch: at.DefaultBranch, GitHubRepo: at.GitHubRepo}
	if readmitted {
		child.ReadmittedGeneration, child.ReadmittedSeq = generation, fact.Seq
	}
	if err := e.WriteIssue(ctx, tx, child); err != nil {
		return err
	}
	ancestor, err := record.AcceptedAncestorOf(ctx, e.store, tx, root.Tree, child.Key, parentKey)
	if err != nil || ancestor == "" {
		return err
	}
	return e.notice(ctx, tx, child.Key, ChildUnderAcceptedParentNotice(child.Key, ancestor))
}

// drawExperiments draws every issue-unit experiment the project declares (Config.Experiments)
// for issue and records the answers against its own key, in the caller's transaction
// (experiment.DrawAndRecord): one answer per experiment, under the mode the project declares it
// at and at this engine's clock. The tree-unit experiments of the tree the issue stands in are
// no part of this: they are drawn once for the whole tree, when the tree is opened (admit's
// promoteHolds).
func (e *Engine) drawExperiments(ctx context.Context, tx pgx.Tx, issue string) error {
	return experiment.DrawAndRecord(ctx, tx, e.store, issue, e.cfg.Experiments, config.ExperimentIssue, e.cfg.ExperimentSource, e.now())
}

// leftItsPhase says whether role's completion of a phase its issue has already left is recorded
// rather than refused. ranUnreported decides whether this run still owes its report.
// The daemon may have moved the issue on without this completion, such as on a review event.
// Its handoff gives the next phase findings a refusal would lose. Five completions remain refused:
// one from a role whose handoff already stands, which reports a phase it finished a second time;
// one from a role the daemon never started on this issue, which has held no phase to report;
// any while no role works the issue's phase - on the backlog, closed, held or waiting on its
// children - which is past recording work at all; any while it stands at admitted; and one of a
// phase whose entry was raised before the issue last moved into awaiting_children
// (record.Issue.ChildrenWaitedAt), which outlives the wait: the wait stopped that phase, and the
// return starts the work again on an entry of its own (dispatch://INFRA-3320 R10; ranUnreported
// reads it). Admitted is the architect's own phase (phase.RoleFor), which completes nothing
// (handoff), and it comes before every phase a worker works, so no worker's phase there is one the
// issue moved on from: the guard keeps the refusal a completion at admitted had while no role was
// named for that phase. The two holds of an owner's plan are read where their
// issue stands (record.StandsAt), so each report of a run an event ended before the hold is taken
// as it is without the hold. A parent held for its children stands at its retro: the pass of its
// last step moved it there in place of the retro, as an approval moves an issue into accepting, so
// the report of the run that pass ended is taken as it is there. A task its owner stopped stands at
// the step the stop ended: the report of a run that left that phase earlier - a review the review
// event moved back to implementing before the stop - is taken as it is there, and the report of the
// role that works the phase it stands at is none of a phase that role has left, so it is answered
// as the run the stop ended (pastReportOf). A task with plan rows takes it the same way, whatever
// step it stands at now; the test of the run itself is ranUnreported, on row, role's row where the
// task stands as the caller read it in this transaction.
//
// Verifying is a phase no role works, so a completion there is refused like any other, but for one:
// the merger's completion of the generation that merged, while the record still owes it
// (Issue.MergerCompletionOwed). The merger completes in the turn that merged, and the merge can
// land first, so its completion is of the merge it left (phase.LeftBy answers merging), recorded on
// its own row and on the generation it worked, and refused neither HANDOFF_NOT_CURRENT_PHASE nor
// HANDOFF_STALE_GENERATION (D7). A next change waits for it (changeDue).
func (e *Engine) leftItsPhase(ctx context.Context, tx pgx.Tx, issue record.Issue, row record.PhaseRow, role claim.Role, token claim.Token) (bool, error) {
	at := issue.Phase
	if record.HeldForChildren(issue) || record.HeldFor(issue, record.HoldTaskStopped) {
		at = record.StandsAt(issue)
	}
	if role == claim.RoleMerger && at == phase.Verifying && issue.MergerCompletionOwed {
		return e.ranUnreported(issue, row, token), nil
	}
	if at == phase.Admitted || phase.LeftBy(role, at) == "" {
		return false, nil
	}
	// No role works a phase no step runs at, and a role that works one there, the step its stopped
	// task stood at among them (record.WorkingRoles), has left no phase.
	works, err := record.WorkingRoles(ctx, e.store, tx, issue, at)
	if err != nil || len(works) == 0 || slices.Contains(works, role) {
		return false, err
	}
	return e.ranUnreported(issue, row, token), nil
}

// ranUnreported says whether the role of row, its row where issue's task stands, started its step
// in this run and has not reported it.
// EntryTask is the durable start: enter writes it with the entry, generation clears remove it,
// and a carried run keeps it. Entry alone survives a clear, and a claim can exist only for a
// production check's look. Neither proves a started step. A completion without a token reports
// no run. The first late report is recorded by leftItsPhase, or refused and spent by lateReport
// when the task's stop ended that started step.
func (e *Engine) ranUnreported(issue record.Issue, row record.PhaseRow, token claim.Token) bool {
	if token == "" || row.Completed() {
		return false
	}
	if issue.ChildrenWaitedAt != nil && row.EntryRaisedAt.Before(*issue.ChildrenWaitedAt) {
		return false
	}
	return row.EntryTask != ""
}

// pastCompletion answers role's completion of reported, a phase issue no longer stands in, in one
// of three ways: now, the refusal handoff answers at once, where the completion is of no run it
// records or refuses as late (NotCurrentPhase); late, the refusal handoff answers after the
// lingering tree's, for a task with plan rows whose stop ended the step's run (lateReport); or
// neither, where handoff records the completion of a run the daemon moved the issue on from
// without it (leftPhaseReported), on its own row, moving nothing, with or without plan rows. row is
// the role's row where s's task stands, as the caller read it in this transaction, which nothing
// has written since.
func (e *Engine) pastCompletion(ctx context.Context, tx pgx.Tx, s TaskScope, row record.PhaseRow, fact intake.HandoffComplete, reported phase.Phase) (now, late *intake.Refusal, err error) {
	issue := s.issue
	past, err := e.pastReportOf(ctx, tx, s, row, fact, reported)
	if err != nil {
		return nil, nil, err
	}
	late = e.lateReport(s, row, fact, reported, past)
	if past != leftPhaseReported && late == nil {
		return intake.NotCurrentPhase(fact.Role, issue.Phase, issue.Key), nil, nil
	}
	return nil, late, nil
}

// returnToOf is the place of the earlier step a failed step's report names as the one its task
// returns to (fact.ReturnTo), the zero place where it names none, or the refusal of the step it
// names (returnStep), judged on s's walk, the task whose step reports: the place of that step on
// the walk's line, by its position. It is judged against the place of the step that reports: where
// the task stands for a current completion, and the place of the role's own step for a role that
// has left it (Walk.placeOfRole), so of two steps that run as step, the reporting role's own; a
// role with no step of the task names no place, which returnStep refuses. It is judged before
// anything is written, so a refusal moves nothing and leaves the handoff record the report names
// unused (record.PhaseRow.LastHandoff), and the agent reports again naming it. The workflow keeps
// the refusal under the report's key (intake.ApplyFact): the same report again is answered
// HANDOFF_ALREADY_RECORDED, and a report naming another step or none is a new key.
func (e *Engine) returnToOf(s TaskScope, fact intake.HandoffComplete, reported phase.Phase, current bool) (record.TaskPlace, *intake.Refusal) {
	if fact.ReturnTo <= 0 {
		return record.TaskPlace{}, nil
	}
	issue, w := s.issue, s.walk
	site := standingIn(reported)
	if !current {
		place, _ := w.placeOfRole(fact.Role)
		site = placeNamed(place, reported)
	}
	target, why := returnStep(issue, w, site, fact.ReturnTo)
	if why == "" {
		return target, nil
	}
	return record.TaskPlace{}, refused("RETURN_REFUSED", why).Refusal
}

func (e *Engine) handoff(ctx context.Context, tx pgx.Tx, fact intake.HandoffComplete) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	// Every completion names a run: the route reads it from the claim, or, for a claim serving
	// none, from the task the claim is holding when that task is of the issue's own current
	// generation and phase, and it refuses a completion it can attribute to no run, so a fact
	// reaching here always carries one.
	if fact.Generation != issue.Generation {
		return refused("HANDOFF_STALE_GENERATION", fmt.Sprintf("%s is on generation %d and this completion is generation %d's; the run it reports is over",
			issue.Key, issue.Generation, fact.Generation)), nil
	}
	// phase.RoleFor(accepting) is the architect, which accepts with sign_off: no completion of its own
	// moves an issue, so an architect's is refused before the phase gate would pass it.
	if fact.Role == claim.RoleArchitect {
		return refused("ACCEPTANCE_IS_SIGN_OFF", fmt.Sprintf("the architect accepts %s with sign_off, not handoff_complete; this completion changed nothing", issue.Key)), nil
	}
	// A completion is of one task's step (completionScope), whatever the plan's count of tasks:
	// the rest of this handler reads the copy of the issue read for that task, which stands in its
	// own phase, and moves that task alone. A completion of the role's own claim that reaches no
	// step of the plan is read on the plan's task that merges, whose step the refusals below judge;
	// a keyed agent's claim that reaches none is of no step, and is refused NoStepOfPlan here.
	s, ok, err := e.completionScope(ctx, tx, *issue, fact)
	if err != nil {
		return intake.Result{}, err
	}
	if !ok {
		return intake.Result{Refusal: intake.NoStepOfPlan(fact.Role, issue.Key)}, nil
	}
	view := s.issue
	issue = &view
	// The route judged the entry this completion is of on its own read of the role's row, before
	// this lock (api's answerCompletion). An entry raised between that read and this transaction —
	// a move back and the phase entered again, or a re-admission's promotion — would otherwise take
	// the old turn's report as the new entry's: the transition below acts on the row as it stands
	// now, a retro and a merge end with no record that says which entry's work a completion is
	// (HANDOFF_NOT_NEW holds only the phases with one), a completion of a phase the role has left
	// since would be recorded on the row over the run it stands on (leftItsPhase), and one of a task
	// stopped since would be refused as late with its record written as the row's last one
	// (spendLateHandoff). So the route's one rule (intake.EntryFence) is judged again here, after
	// the generation's and the architect's refusals, before any answer that writes, on the row and
	// the pull request this transaction reads. A completion level with its row is none of the
	// rule's (record.EntriesDiffer), and goes on as before.
	//
	// Its refusal is left unspent, as the route's writes nothing under the completion's key, so a
	// later call under that key is judged by the fence again. The row read here, on the walk of the
	// completion's scope (completionScope), is the one pastCompletion reads below, and that scope is
	// the one pastCompletion and returnToOf read, since nothing is written before them.
	row, rowPlace, rowFound, err := e.stepRowOn(ctx, tx, *issue, s.walk, fact.Role)
	if err != nil {
		return intake.Result{}, err
	}
	pr, err := e.scopePullRequestRow(ctx, tx, s)
	if err != nil {
		return intake.Result{}, err
	}
	// Two claims of one issue can hold one role (record.WorkerClaim), and the step's worker is one
	// of them (stepWorkerOf, record.StepWorkerAt). A completion from the other is no report of
	// the step: taken, it would move the issue and write its own claim on the row, and every later
	// start and message of the step would reach it. It is refused before this transaction writes
	// anything (intake.StepWorkerFence says what the route can have recorded by then), and left
	// unspent, so the same report applies should a later entry of the step give it to that
	// claim. A row that runs no step of the plan names no worker, and a completion that names no
	// claim, from a route before the claim was carried, is judged by its role as before.
	if row.StepTask != "" {
		worker, err := stepWorkerOf(*issue, s.walk, fact.Role, row, rowPlace, rowFound)
		if err != nil {
			return intake.Result{}, err
		}
		if refusal := intake.StepWorkerFence(issue.Key, fact.Role, fact.Claim, worker); refusal != nil {
			return intake.Result{Refusal: refusal, Unspent: true}, nil
		}
	}
	if refusal := intake.EntryFence(*issue, fact.Role, fact.Entry, row.Entry, row.EntryMovedBack, fact.Commit, pr, nil); refusal != nil {
		return intake.Result{Refusal: refusal, Unspent: true}, nil
	}
	// A role can still be mid-turn in a phase the issue has left: the review event moves reviewing
	// on, so a reviewer's own request for changes starts the implementer before the reviewer's
	// handoff lands. Its completion is recorded on its own row and moves nothing (leftItsPhase),
	// and the handoff it names is the report of the run of its step the move ended
	// (reportEndedStep).
	//
	// reported is the phase this completion is of (phase.Of): the issue's own, or, for a role the
	// issue has moved on without, the phase that role has left, which pastCompletion answers. At
	// step, a completion is current only from the role of the running step (Issue.StepIsOf).
	reported := phase.Of(fact.Role, issue.Phase)
	current := reported == issue.Phase && issue.StepIsOf(fact.Role)
	var late *intake.Refusal
	if !current {
		var now *intake.Refusal
		if now, late, err = e.pastCompletion(ctx, tx, s, row, fact, reported); err != nil || now != nil {
			return intake.Result{Refusal: now}, err
		}
	}
	// A worker still in its turn when its tree's root closed can yet complete; linger holds the
	// member where it stood (record.TreeLingers), so the completion moves nothing.
	lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree)
	if err != nil {
		return intake.Result{}, err
	}
	if lingers {
		return refusedLingering(*issue, fmt.Sprintf("the %s's completion of phase %s", fact.Role, reported)), nil
	}
	if late != nil {
		if err := e.spendLateHandoff(ctx, tx, fact, row); err != nil {
			return intake.Result{}, err
		}
		return intake.Result{Refusal: late}, nil
	}
	returnTo, refusal := e.returnToOf(s, fact, reported, current)
	if refusal != nil {
		return intake.Result{Refusal: refusal}, nil
	}
	// A completion of the phase the issue stands in that is at the head a merge forward replaced
	// reports code the pull request no longer stands on, and one that names no head once such a
	// merge landed says nothing about which head it judged: each is refused and moves nothing
	// (mergedForwardRefusalOf, which tells an agent the merge is its own to make where it works the
	// asked role's step too). A completion of a phase the issue has left is not
	// fenced: it moves nothing, and its handoff is the report of the work the role did before the
	// move, which the next phase reads (leftItsPhase) and no later completion can make again,
	// since a landed merge forward asks the reviewer for no new review.
	if current {
		refusal, fenced, err := e.mergedForwardRefusalOf(ctx, tx, *issue, fact.Role, reported, fact.Commit, pr)
		if err != nil {
			return intake.Result{}, err
		}
		if fenced {
			return refusal.Result(), nil
		}
	}
	if word, _, ok := phase.Handoff(reported); ok {
		// A phase with a handoff ends with a Dispatch handoff record, which the route read back
		// and held to this issue, the phase's word, the reported version and the claim's session:
		// the record the role named for its previous phase means this phase wrote none.
		if fact.HandoffRecord == "" {
			return refused("HANDOFF_RECORD_REQUIRED", fmt.Sprintf("the %s's completion of phase %s of %s names no handoff record: write it with `dispatch handoff-write --issue %s --phase %s --body-file <file>`, then complete again; this completion changed nothing",
				fact.Role, reported, issue.Key, issue.Key, word)), nil
		}
		if fact.HandoffRecord == row.LastHandoff {
			return refused("HANDOFF_NOT_NEW", fmt.Sprintf("the %s named handoff record %s for its previous phase of %s; write this phase's handoff with `dispatch handoff-write --issue %s --phase %s --body-file <file>` before completing",
				fact.Role, fact.HandoffRecord, issue.Key, issue.Key, word)), nil
		}
		row.LastHandoff = fact.HandoffRecord
	}
	// The rating of the plan is judged here (planRatingRefusal), past every refusal above, so a
	// held issue's, a stale run's or a lingering tree's completion is told that first, and before
	// anything is written. It reads the issue this transaction read under the fact's lock, which is
	// the read the retro ends on below (TriggerRetroCompleted): the route's read came before that
	// lock, and the issue can move between the two, as a retried hold does. Its refusal writes
	// nothing and leaves the fact unspent, so the same completion, corrected, applies under its key.
	if refusal := planRatingRefusal(fact, current && issue.Phase == phase.Retro, reported); refusal != nil {
		return intake.Result{Refusal: refusal, Unspent: true}, nil
	}
	// The round as the completion found it is what a notice is deduped against (settleRound): a
	// round already stuck at this head before the completion was told then, and the completion
	// adds nothing to it; a round the completion itself leaves stuck - one it completed with no
	// decision, or with an approval of other code - was not stuck before it, and is told.
	found := e.reviewRound(*issue, row, pr)
	row.Claim, row.HandoffCommit, row.Verdict, row.Summary, row.CompletedAt = fact.Claim, fact.Commit, fact.Verdict, fact.Summary, e.now()
	row.HandoffRecord, row.HandoffVersion = fact.HandoffRecord, fact.HandoffVersion
	if current && e.technicalReviewReadOwed(*issue, row, pr) {
		decision := reviewDecisionCopy(row.Decision)
		decision.DeferredStuck = &record.DeferredReviewStuck{Repo: pr.Repo, Number: pr.Number, Head: pr.HeadSHA,
			HandoffRecord: row.HandoffRecord, HandoffVersion: row.HandoffVersion}
		row.Decision = &decision
	}
	if err := e.store.PutPhase(ctx, tx, row); err != nil {
		return intake.Result{}, err
	}
	// Two of the six movements are this one write (the rule in dispatchIssue): the handoff the
	// role recorded, and the completion that reports it. Every refusal above returned before it,
	// so a completion that changed nothing marks nothing, and the completions that move the issue
	// no further than this row — a tester reporting neither verdict, an implementer whose pull
	// request has not been recorded yet, a role reporting a phase the issue has already left —
	// are movements all the same, which is why the mark is here and not only in the transitions
	// below.
	if err := e.store.MarkIssueMoved(ctx, tx, issue.Key, e.now()); err != nil {
		return intake.Result{}, err
	}
	if !current {
		if err := e.reportEndedStep(ctx, tx, s, reported, fact.Role, fact.HandoffRecord); err != nil {
			return intake.Result{}, err
		}
		// The merger's completion of the merged generation, taken in verifying (leftItsPhase),
		// is the moment a next change waits for (mergerCompleted). It is read on the copy of the
		// task the completion is of, the task that merges, whose copy stands in verifying while its
		// issue does (scopeStanding).
		if fact.Role == claim.RoleMerger && issue.Phase == phase.Verifying && issue.MergerCompletionOwed {
			return intake.Result{}, e.mergerCompleted(ctx, tx, issue.Key)
		}
		return intake.Result{}, nil
	}
	switch issue.Phase {
	case phase.Planning:
		return intake.Result{}, e.transition(ctx, tx, s, TriggerPlannerCompleted, record.TaskPlace{}, row, pr, "")
	case phase.Implementing:
		// A completion the route applied with GitHub unread has only the record to say where its
		// pull request stands, so a record holding that pull request open at another head than
		// the completion's commit holds the completion, as no pull request does, until a pull
		// request event brings the head to that commit (heldImplementationReady), and the
		// architect is told why it waits (tellPullRequestAtAnotherHead). A completion the route
		// read GitHub for found its pull request open at its commit, which the record's head can
		// lag, and moves on the record as it stands.
		if pr == nil {
			return intake.Result{}, nil
		}
		if fact.GitHubUnread && pr.State == record.PullRequestOpen && pr.HeadSHA != row.HandoffCommit {
			return intake.Result{}, e.tellPullRequestAtAnotherHead(ctx, tx, *issue, row, *pr)
		}
		return intake.Result{}, e.implementationReady(ctx, tx, s, row, pr)
	case phase.Testing:
		if fact.Verdict == "fail" {
			return intake.Result{}, e.transition(ctx, tx, s, TriggerTesterFailed, returnTo, row, pr, "")
		}
		if fact.Verdict == "pass" {
			return intake.Result{}, e.transition(ctx, tx, s, TriggerTesterPassed, record.TaskPlace{}, row, pr, "")
		}
	case phase.Reviewing:
		_, err := e.settleRound(ctx, tx, s, row, pr, found, byCompletion)
		return intake.Result{}, err
	case phase.Step:
		// A role the deployment defines reports pass or fail and writes no handoff record; its fail
		// goes back to the step its returnTo names, or to the one its plan reads (returnOf).
		switch fact.Verdict {
		case "fail":
			return intake.Result{}, e.transition(ctx, tx, s, TriggerStepFailed, returnTo, row, pr, "")
		case "pass":
			return intake.Result{}, e.transition(ctx, tx, s, TriggerStepPassed, record.TaskPlace{}, row, pr, "")
		}
	case phase.Retro:
		// The completion that ends the retro carries the rating its agent gave the plan, which
		// planRatingRefusal above took on no other completion, and a plugin before the rating
		// sends none, so its retro writes no rating.
		if err := e.transition(ctx, tx, s, TriggerRetroCompleted, record.TaskPlace{}, row, pr, ""); err != nil || fact.PlanRating == nil {
			return intake.Result{}, err
		}
		return intake.Result{}, e.rateRetro(ctx, tx, s, *fact.PlanRating)
	}
	return intake.Result{}, nil
}

// claimFailed holds the task of the step whose phase worker's claim failed — a budget ran out — and
// tells the architect of the hold and of the worker-died that comes with it. The controller is told
// neither: the hold is the architect's to retry or escalate, and only the escalation reaches the
// controller (retryOrEscalate). The hold is of the task whose step the role runs
// (scopeOfRole, holdTask), and the issue stands where its tasks put it (putScope): an issue whose
// plan holds several tasks is held only where no other task runs, and the held notice names the
// task and its step (heldSummary); an issue of one task is held with its task, and its notice names
// none. The tree's architect failing holds nothing, since a phase is its
// worker's; it is told as a worker-died of the architect, lingering or not, and while the root is
// not done the controller hears it from a row of its own, because every notice of the tree that no
// child's own architect takes reaches that architect and nobody inside the tree is left to act on
// its own. A root that is done is parked, lingers or is closed, and the controller does nothing for
// it, so that copy is not written (#4065). That is why the architect's branch comes before the
// lingering tree's guard. The row sent to the architect's own role finishes undelivered once its
// claim has failed (the daemon's notice executor).
//
// The hold and the worker-died beside it name the failure the fact carries: the one word for
// what failed the claim, the sentence written beside it and the four counts the failure left,
// each against the limit it ran out at (noticeFailure). The worker-died of a role that does not
// work the issue's phase names it too, since that role's architect decides whether to start it
// again on the same evidence. The tree architect's own worker-died names it as well, in the
// controller's copy, which is sent while its root is not done: nobody inside the tree is left to
// read it, and the controller deciding what to do about that architect is told what killed it,
// the plain sentence of its last death's cause included (supervise's deathCause,
// dispatch://INFRA-1117 R9), as the operator who relaunches it reads the claim's own record
// (api.ClaimFailureView). That copy carries the failure record, whose `detail` is the
// supervisor's sentence and whose `death` is the runtime's account, opening with the plain
// sentence where the daemon has one, so its reason is the pod end alone, when the claim holds
// one. The row to the architect's own role carries no failure record, so its reason carries the
// supervisor's sentence instead, with the pod end when the claim holds one, or else, for a claim
// that failed because its process died, the first line of the runtime's account of that death
// (deathReason). Where the daemon starts a failed root owner again, both rows' reasons end with
// the sentence that says so (rootRestartSentence). Neither row says the sentence or the account
// twice.
//
// A child's own architect works no phase but its child's acceptance (accepting), where no worker
// runs: the daemon starts it with the child's first phase (StartFirstPhase). Its claim failing
// holds nothing, even at accepting, since its branch below comes before any read of the phase, and
// is told as a worker-died of the architect on the child, which reaches the architect above it,
// since the owner walk starts at the child's parent for an architect's own worker-died
// (record.OwningArchitect). That architect takes the child's notices from then on, because the
// failed claim no longer holds its role, until the child's architect runs again: the daemon starts
// it again at the child's next phase start (start), and so do a re-admission of the tree while the
// child stands in a phase (admit's startMidPhaseMembers), an operator's retry and the retry of an
// architect above it through the agent door (api's retryAgent). At the child's acceptance, which
// is that architect's own step and which no phase start follows while the child waits, the daemon
// starts it again at once, in this transaction, each time it fails (restartFailedOwner). The
// worker-died names the failure, as a finished role's does, so the architect above it reads why the
// child's architect stopped, and its reason says what the daemon does next; no controller copy goes
// with it, since an architect inside the tree is left to act on it. A child that left the workflow
// or a member of a lingering tree tells nobody, as below.
//
// A phase role that finished its phase stays live until its issue closes, so its claim can fail
// while another role works the issue's phase, or while the issue waits on a person: the architect
// is told in a worker-died of that role, its reason saying the role does not work the issue's phase,
// and nothing is held, since the phase is not that role's. A later start of the role relaunches its
// session (the outbox executor's retry of a failed claim). An issue that left the workflow
// suspended its claims (a parked child) or closed them (a child closed as done), and a lingering
// tree holds its members where they stood, so neither tells anyone.
//
// The checking role of a closed issue failing inside a look of its production check ends that look
// as a report of pending would (endFailedLook): a done issue has no phase to hold, and the look's
// next wake starts the claim again, a backoff out that doubles with each failed look in a row. A
// failure of that role between looks counts the same (failedBetweenLooks), and either is told.
func (e *Engine) claimFailed(ctx context.Context, tx pgx.Tx, fact intake.ClaimFailed) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	// An owner that failed at its acceptance is told the acceptance again at the ready of the
	// launch that follows, whatever session that launch resumes (forgetOwnerTold).
	if fact.Role == claim.RoleArchitect {
		if err := e.forgetOwnerTold(ctx, tx, *issue); err != nil {
			return intake.Result{}, err
		}
	}
	if claim.IsTreeArchitect(fact.Role, issue.Key, issue.Tree) {
		// The two rows differ, so this writes them itself rather than through noticeWithController:
		// the failure record goes to the controller alone, and each row's reason leaves out what
		// its failure record already says (deathReason's failureCarried). A done root's architect
		// is told alone: no controller acts on it.
		died := record.Notice{Kind: "worker-died", Role: fact.Role, Phase: issue.Phase, Reason: deathReason(fact, false)}
		if issue.Phase == phase.Done {
			return intake.Result{}, e.notice(ctx, tx, issue.Key, died)
		}
		// A root's own architect is the owner of the root's acceptance as a child's is of the
		// child's, so its failure there starts it again at once, each time, and the controller is
		// told each time, with the failure's cause and how it stops the owner; both rows say so.
		restart, err := e.restartFailedOwner(ctx, tx, *issue)
		if err != nil {
			return intake.Result{}, err
		}
		restarted := rootRestartSentence(*issue, restart)
		died.Reason += restarted
		if err := e.notice(ctx, tx, issue.Key, died); err != nil {
			return intake.Result{}, err
		}
		failure := noticeFailure(fact)
		died.Failure, died.Reason = failure, strings.TrimPrefix(deathReason(fact, failure != nil)+restarted, " ")
		return intake.Result{}, e.enqueue(ctx, tx, issue.Key, record.ControllerNotice(died))
	}
	if fact.Role == claim.RoleArchitect {
		if !record.InWorkflow(*issue) {
			return intake.Result{}, nil
		}
		if lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree); err != nil || lingers {
			return intake.Result{}, err
		}
		failed := record.Notice{Kind: "worker-died", Role: fact.Role, Phase: issue.Phase, Failure: noticeFailure(fact)}
		restart, err := e.restartFailedOwner(ctx, tx, *issue)
		switch {
		case err != nil:
			return intake.Result{}, err
		case restart == ownerStopped:
			// The architect above stopped the child's task at its acceptance (stop_task), which is
			// how it stops an owner that fails at each start: a later failure starts nothing and
			// tells nothing.
			e.logOnCommit(ctx, "workflow: the owner of a stopped acceptance failed; nothing starts it", "issue", issue.Key, "tree", issue.Tree)
			return intake.Result{}, nil
		}
		failed.Reason = childRestartReason(*issue, restart)
		return intake.Result{}, e.notice(ctx, tx, issue.Key, failed)
	}
	// The failure of the role an open check records ends the look of its merged issue's production
	// check, as its bound would, and counts it a failed look, so the next look is named a backoff
	// out that doubles with each failed look in a row (endFailedLook). Which role that is the check's
	// own row says (record.ProductionCheck.Role, the role it opened under), never the setting as it
	// stands now, so a check opened before the project changed its `production_check` still ends its
	// look on its own role's failure. A failure after the look ended, with none open, counts the same
	// and names the next look the same backoff out, from the failure, where no later wake stands
	// (failedBetweenLooks). Unlike an ordinary pending report, nobody remains to report the look or
	// wait for the next wake, so the architect is told now, in either case, with the cause, how the
	// last process ended, and when the next look retries the claim and how
	// (checkRoleFailedReason). An issue in the workflow (one reopened inside its
	// linger with a look still open at the reopen) takes the live-phase path below instead, where
	// the failure holds the phase and is told; its stale look ends at the look's own bound
	// (check_look), which endLookPending keeps for the run.
	if !record.RunsAgain(*issue) {
		check, err := e.checkNamedOrNewest(ctx, tx, issue.Key, fact.OpenedAt)
		if err != nil {
			return intake.Result{}, err
		}
		checking := check != nil && check.Open() && fact.Role == check.Role
		if checking {
			// Only the failure of the claim of the worker on the check role's step ends its look.
			if checking, err = e.claimWorks(ctx, tx, *issue, fact.Role, fact.Claim); err != nil {
				return intake.Result{}, err
			}
		}
		if checking {
			lost := fmt.Sprintf("production check look %d lost its %s", check.Looks, check.Role)
			if check.LookOpen {
				err = e.endFailedLook(ctx, tx, check)
			} else {
				lost = fmt.Sprintf("production check of %s lost its %s after look %d ended", issue.Key, check.Role, check.Looks)
				err = e.failedBetweenLooks(ctx, tx, check)
			}
			if err != nil {
				return intake.Result{}, err
			}
			return intake.Result{}, e.notice(ctx, tx, issue.Key, record.Notice{
				Kind: "worker-died", Role: fact.Role, Reason: lost + ": " + checkRoleFailedReason(fact, *check),
			})
		}
	}
	if lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree); err != nil || lingers || issue.Phase == phase.Done {
		return intake.Result{}, err
	}
	// The failure is of the step of the claim that failed (scopeOfRole), whatever the plan's count
	// of tasks: the copy of the issue read for that step's task, which stands in that task's own
	// phase and hold. A role that runs no step of the plan and stands at no held or stopped one is
	// read on the task that stands where the issue stands (scopeOfRole's standingScopeOn), whose
	// phase the role works or not.
	s, err := e.scopeOfRole(ctx, tx, *issue, fact.Role, fact.Claim)
	if err != nil {
		return intake.Result{}, err
	}
	view := s.issue
	working := record.StandsAt(view)
	failure := noticeFailure(fact)
	works, err := record.WorksAt(ctx, e.store, tx, view, working, fact.Role)
	if err != nil {
		return intake.Result{}, err
	}
	if !works {
		// A merge owed to the role whose claim failed is asked again at the ready of that role's
		// next launch (askAgainAtLaunch), and the notice its failure sends says so (owedAskClause),
		// after the role's own clauses.
		owed, err := e.owedAskClause(ctx, tx, s, fact.Role)
		if err != nil {
			return intake.Result{}, err
		}
		reason := fmt.Sprintf("the %s does not work %s's phase %s; nothing is held", fact.Role, issue.Key, working)
		return intake.Result{}, e.notice(ctx, tx, issue.Key, record.Notice{Kind: "worker-died", Role: fact.Role, Phase: view.Phase, Failure: failure,
			Reason: reason + owed})
	}
	// Two claims of one issue can hold one role (record.WorkerClaim): only the failure of the claim
	// of the worker on the role's step of the failure's task (claimWorksOn, ScopeWorker) holds that
	// task (intake.ClaimFailed.Claim, the role's own claim where it names none).
	if works, err := e.claimWorksOn(ctx, tx, s, fact.Role, fact.Claim); err != nil || !works {
		if err != nil {
			return intake.Result{}, err
		}
		failed, err := claimOf(*issue, fact.Role, fact.Claim)
		if err != nil {
			return intake.Result{}, err
		}
		reason := fmt.Sprintf("%s, a claim of the %s, does not work %s's phase %s, and nothing is held", failed, fact.Role, issue.Key, working)
		return intake.Result{}, e.notice(ctx, tx, issue.Key, record.Notice{Kind: "worker-died", Role: fact.Role, Phase: view.Phase, Failure: failure,
			Reason: reason})
	}
	if view.Phase == phase.Held {
		return intake.Result{}, nil
	}
	from := view.Phase
	// The hold keeps the task's place (moveTask): the task does not move, and held overlays the
	// phase its place derives, which Hold.From names. The task is held with it, for the failed
	// claim (holdTask), whatever the plan's count of tasks, and the issue is written where its
	// tasks put it (putScope): held, for a plan of one task, and for a plan of several only where
	// no other task runs.
	left := issue.Phase
	s.issue.Phase, s.issue.Hold = phase.Held, &record.Hold{From: from}
	if err := e.holdTask(ctx, tx, &s, ""); err != nil {
		return intake.Result{}, err
	}
	written, err := e.putScope(ctx, tx, &s)
	if err != nil {
		return intake.Result{}, err
	}
	// A claim that failed takes its issue into held, which is a phase change and so a movement
	// (the rule in dispatchIssue). The early return above is what keeps it honest: an issue
	// already held writes nothing here, so a second report of the same dead claim moves the
	// tree nowhere. It matters for the measure rather than for the record: a tree stops at the
	// moment its worker dies, and marking the movement here is what makes the quiet time run
	// from that moment instead of from whatever last touched the issue before it. The hold of
	// one task of several is a movement of the same kind: that task held where it stood.
	if err := e.store.MarkIssueMoved(ctx, tx, issue.Key, e.now()); err != nil {
		return intake.Result{}, err
	}
	// A hold that puts the issue in held records the moment it began (record.Hold.Since), as at
	// each of the four moves into held (holdBegan): this failed claim's hold, the stop of a task, a
	// parent's hold before its retro and the move of a task that leaves the issue held for another
	// task's hold, unless the issue stood held already (left). A hold left on one task while
	// another runs holds no issue and dates none.
	if standsHeld(written) {
		if err := e.holdBegan(ctx, tx, issue.Key, left); err != nil {
			return intake.Result{}, err
		}
	}
	// The hold's beginning is a line of its own once the fact commits, so the daemon's log says
	// when the phase stopped and why: the cause the failed claim names, or
	// unrecorded for a fact that names none (noticeFailure), which a phase changed line does not
	// carry.
	e.logOnCommit(ctx, phaseHeldLine, "issue", issue.Key, "tree", issue.Tree, "from", from,
		"role", fact.Role, "reason", cmp.Or(string(fact.Cause), string(supervise.CauseUnrecorded)))
	if err := e.notice(ctx, tx, issue.Key, record.Notice{Kind: "held", Role: fact.Role, Phase: from,
		Failure: failure, Summary: heldSummary(s)}); err != nil {
		return intake.Result{}, err
	}
	return intake.Result{}, e.notice(ctx, tx, issue.Key, record.Notice{Kind: "worker-died", Role: fact.Role, Phase: from,
		Failure: failure, Reason: deathReason(fact, failure != nil)})
}

// deathReason is what a worker-died notice says of how a claim ended: the whole reason on the two
// paths that build none of their own — the tree architect's and the held phase's — and the start
// of the checking role's (checkRoleFailedReason), which adds what the check does next. It names
// the supervisor's own sentence (supervise.Claim.Failure, intake.ClaimFailed.Reason), then what
// ended the process: the pod end it was last observed to have died of (supervise.Claim.PodEnd),
// which is the cause no role chose — an eviction for ephemeral storage above all — or, where the
// claim holds no pod end and failed because its process died, the first line of the runtime's
// account of that death
// (supervise.Claim.LastDeathCause, intake.ClaimFailed.Death). They are joined with "; ", and any
// of them the fact does not hold is left out. The sentence is made one line (deathSentence) and
// the death's first line is taken without its log tail (deathFirstLine), and each is written
// quoted and cut to a bound (quoteBounded), so neither a provider's message nor a role's log
// writes a line of its own into the reason, nor a tab, an escape or a clause that reads as this
// function's own — `; the pod ended: Evicted: …` at the end of a provider's message stays inside
// the sentence's quotes — and the reason's size is one this package chose; the pod end is the
// kubelet's reason and message, bounded where it is built (runtime.PodEnd). All three are
// persisted on the claim, so the boot's replay of a failure no daemon applied says the same thing
// (the daemon's replayTerminal).
//
// The death is named only where there is no pod end, because on a pod the cluster ended it is
// the runtime's whole detail (sandbox's Runtime.ended): the pod's reason and the kubelet's
// message, which are the pod end, and after them a tail of the role's log and the container's.
// Its first line holds that reason and message too, so beside the pod end it would name the
// kubelet's message twice. The death begins with the verdict the runtime reached (supervise's
// deathCause), `gone` above all, so it is written after "the process was last found "
// (deathFirstLine); where the runtime read a cause the daemon tells in plain words, the death
// opens instead with that plain sentence, and "The runtime's detail: " then introduces the
// verdict (dispatch://INFRA-1117 R9), so the quoted first line carries both.
//
// It is named only where the fact's cause is supervise.CauseDied, too: the death is written at
// every death of the claim and cleared by nothing (supervise's died), so a claim that died, was
// launched again and then failed for something else — its provider's refusals, its prompt
// retirements, an agent that never registered — still holds the account of the earlier death,
// and beside that failure the reason would name an end that did not cause it: an old eviction
// beside a provider error, which reads as the cluster's fault. A fact whose cause is "" or
// `unrecorded` does not say the process's death failed it either, so it names no death. The pod
// end needs no such test: each launch clears it (supervise's launchNow), so a fact that carries
// one failed with no launch since the death that wrote it.
//
// failureCarried says the notice carries a failure record beside this reason, as the held
// phase's does whenever the fact names a cause, and as the controller's copy of the tree
// architect's does (claimFailed). That record's `detail` already carries the sentence and its
// `death` the runtime's account (noticeFailure), so such a reason is the pod end alone, and empty
// when there is none, since repeating either would say one thing twice. The row to the tree
// architect's own role carries no failure record, and neither does a held phase's whose fact
// names no cause, so their reason carries the sentence and the pod end, and the tree
// architect's, where there is no pod end and its claim failed because it died, the death: without
// them the notice would say nothing of why the claim failed. A held phase's fact that names no
// cause does not name `died` either, so its reason names no death.
//
// A role that does not work the issue's phase keeps a reason of its own, the daemon's words alone,
// since what its failure means for that issue is more than this says. A checking role of a closed
// issue writes this after the look and the role it names (claimFailed), with failureCarried false
// since that notice carries no failure record, and where this says nothing, a sentence of the
// daemon's own; then the cause and the look that retries the claim.
func deathReason(fact intake.ClaimFailed, failureCarried bool) string {
	said := make([]string, 0, 2)
	if !failureCarried && fact.Reason != "" {
		said = append(said, deathSentence(fact.Reason))
	}
	switch {
	case fact.PodEnd != "":
		said = append(said, "the pod ended: "+fact.PodEnd)
	case !failureCarried && fact.Cause == supervise.CauseDied && fact.Death != "":
		said = append(said, "the process was last found "+quoteBounded(deathFirstLine(fact.Death), false))
	}
	return strings.Join(said, "; ")
}

// deathReasonCut follows the closing quote of a part of a worker-died's reason that quoteBounded
// cut, so a reader sees both where the quoted text ends and that it was cut.
const deathReasonCut = "… (cut)"

// deathSentence is the supervisor's sentence as a worker-died's reason carries it: each run of
// line breaks between two pieces of its text written as " / " and any at either end dropped, then
// quoted and cut as quoteBounded writes it. A failure an earlier daemon wrote for a run of refused
// turns holds the provider's message as the role's own plugin posted it (the turn-outcome route),
// which can run to a mebibyte over many lines; the claim and a failure record's `detail` keep it
// whole (noticeFailure). The sentence is cut at runtime.PodEndRunes runes before its line breaks
// are written, so no more of a mebibyte is read than the bound keeps.
func deathSentence(sentence string) string {
	cut := false
	if at := runeOffset(sentence, runtime.PodEndRunes); at < len(sentence) {
		sentence, cut = sentence[:at], true
	}
	return quoteBounded(strings.Join(strings.FieldsFunc(sentence, isLineBreak), " / "), cut)
}

// quoteBounded is one part of a worker-died's reason that the daemon did not write itself — the
// supervisor's sentence, the first line of the runtime's account of a death — as the reason
// carries it: quoted with %q, so a line break, a tab, an escape or a quote in it is written
// escaped and nothing in it reads as the reason's own words, and cut to runtime.PodEndRunes
// runes, the bound the pod end beside it is cut to, where it was longer or cut says it was cut
// already: the text is then cut to that bound less deathReasonCut's runes, quoted, and followed
// by deathReasonCut after its closing quote.
func quoteBounded(text string, cut bool) string {
	if !cut && runeOffset(text, runtime.PodEndRunes) == len(text) {
		return strconv.Quote(text)
	}
	keep := runtime.PodEndRunes - utf8.RuneCountInString(deathReasonCut)
	return strconv.Quote(text[:runeOffset(text, keep)]) + deathReasonCut
}

// isLineBreak is whether r ends a line where the reason is read: a line feed, a carriage return,
// a vertical tab, a form feed, a next line, or Unicode's line and paragraph separators.
func isLineBreak(r rune) bool {
	switch r {
	case '\n', '\r', '\v', '\f', '\u0085', '\u2028', '\u2029':
		return true
	}
	return false
}

// runeOffset is the byte offset of the rune n runes into s, and len(s) where s holds n runes or
// fewer.
func runeOffset(s string, n int) int {
	at := 0
	for ; n > 0 && at < len(s); n-- {
		_, size := utf8.DecodeRuneInString(s[at:])
		at += size
	}
	return at
}

// deathFirstLine is the part of a death the worker-died's reason carries: its first line — the
// verdict and the start of the runtime's account — without the header of a log tail that ends
// it. The sandbox runtime ends that line with "; last lines of <role>:" and writes the tail of
// the role's log and of the container's on the lines after it, among them lines a role wrote:
// carried whole, each of those became a line of the architect's notice. The whole account stays
// on the claim (supervise.Claim.LastDeathCause), where an operator reads it, and in the `death`
// of the failure record a notice carries when the fact names a cause (noticeFailure). The line
// itself can run long — for a pod left unscheduled past the boot timeout it holds the
// scheduler's message and the pod's events joined (sandbox's Runtime.verdict) — so it is quoted
// and cut where it is written (deathReason, quoteBounded), and whatever else is in it stays
// inside the reason's one line.
func deathFirstLine(death string) string {
	first, _, cut := strings.Cut(death, "\n")
	if at := strings.LastIndex(first, "; last lines of "); cut && at >= 0 && strings.HasSuffix(first, ":") {
		first = first[:at]
	}
	return first
}

// The bounds on what an issue's architect is told about its pod's volume filling, and the two
// log lines that say which way a report went.
//
// A filling pod can report every sweep, and the notice is a wake of the architect's session.
// VolumeNoticeCap is the most an architect hears for one trimmer and one episode: three is
// enough to show a trend — it is filling, the trimmer is not keeping up, here is what is in it —
// and a fourth says nothing the third did not. Two kinds of report pass a bound
// (volumeNoticeHeldBy): one whose episode a rise raised skips the hour below and not the cap, so
// each rise episode costs up to three notices however recent the pod's last one was, and the
// report that the trimmer switched itself off skips both. Every other report of one pod waits
// VolumeNoticePodInterval from the pod's newest notice, whatever trimmer or episode wrote it, so
// an episode that ends and another that opens a minute later is still one notice an hour.
//
// Both lines begin with VolumeNoticeLinePrefix and each names the issue, the pod, the trimmer,
// the episode and the count, because the issue's production check reads them from the daemon's
// log to prove the bounds hold. They are constants so the check and this package name one
// string.
const (
	VolumeNoticeCap         = 3
	VolumeNoticePodInterval = time.Hour

	VolumeNoticeLinePrefix = "volume near full: "
	VolumeNoticeWritten    = VolumeNoticeLinePrefix + "the issue's architect was told its pod's volume is filling"
	VolumeNoticeSuppressed = VolumeNoticeLinePrefix + "a bound held the notice of a sweep that left the pod's volume above its low mark"
)

// volumeNearFull applies one sweep of an issue pod's volume as that pod's launcher reported it
// (intake.VolumeNearFull). The launcher reports only a sweep that ended with the volume still
// above its low mark, and the one report no sweep makes — the trimmer having switched itself off
// after three faults — so every fact that arrives here is one the architect may need; what this
// decides is which of them it is told, and it records the telling in the same transaction as the
// notice.
//
// An issue the daemon does not record, and one whose tree lingers after leaving the workflow,
// write nothing: there is nobody in such a tree to act, as there is nobody for a worker-died of
// a lingering member. An engine built without the pod tables records nothing either, exactly as
// it wakes nothing (Config.Pods).
//
// The bounds are read and written through the store, never kept here, because a daemon that
// restarts in the middle of a filling pod's episode would otherwise start the count over and
// tell that architect three more times — on exactly the pod that keeps reporting.
func (e *Engine) volumeNearFull(ctx context.Context, tx pgx.Tx, fact intake.VolumeNearFull) (intake.Result, error) {
	if e.cfg.Pods == nil {
		return intake.Result{}, nil
	}
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	if lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree); err != nil || lingers {
		return intake.Result{}, err
	}
	report := fact.Report
	// The pod is the session's, never the report's: a launcher is authenticated for one pod and
	// cannot name another's volume (sandbox's volumeReported).
	report.PodUID = fact.PodUID
	counts, err := e.cfg.Pods.VolumeNoticeCounts(ctx, tx, issue.Key, fact.PodUID, report.Trimmer, report.Episode)
	if err != nil {
		return intake.Result{}, err
	}
	now := e.now()
	if held := volumeNoticeHeldBy(report, counts, now); held != "" {
		e.logOnCommit(ctx, VolumeNoticeSuppressed, "issue", issue.Key, "pod", fact.PodUID, "trimmer", report.Trimmer,
			"episode", report.Episode, "notices", counts.Notices, "bound", held,
			"raisedBy", report.RaisedBy, "usedBytes", report.UsedBytes, "freeBytes", report.FreeBytes)
		return intake.Result{}, nil
	}
	// The count and the notice are one write: a notice the listener cannot hand to an architect
	// that is not there is still a notice spent, and a transaction that rolls back has spent
	// none.
	notices, err := e.cfg.Pods.RecordVolumeNotice(ctx, tx, issue.Key, fact.PodUID, report.Trimmer, report.Episode, now)
	if err != nil {
		return intake.Result{}, err
	}
	if err := e.notice(ctx, tx, issue.Key, record.Notice{Kind: record.VolumeNearFullNotice, Role: claim.RoleArchitect,
		Reason: volumeNoticeReason(issue.Key, report), Volume: &report}); err != nil {
		return intake.Result{}, err
	}
	e.logOnCommit(ctx, VolumeNoticeWritten, "issue", issue.Key, "pod", fact.PodUID, "trimmer", report.Trimmer,
		"episode", report.Episode, "notices", notices,
		"raisedBy", report.RaisedBy, "usedBytes", report.UsedBytes, "freeBytes", report.FreeBytes,
		"switchedOff", report.SwitchedOff)
	return intake.Result{}, nil
}

// volumeNoticeHeldBy is the bound that holds report back, and "" for a report that is sent. The
// order is the order the rules override each other in:
//
//   - A trimmer that has switched itself off is sent whatever the counts stand at. The
//     protection this notice exists for has stopped, on exactly the pod that has been reporting,
//     and the bounds would otherwise swallow the one report that says so.
//   - Three notices for one trimmer and episode is all an architect hears of that episode,
//     however long it runs and whatever raises a reading inside it. A new trimmer identifier is
//     a new line and starts the count over, which the key gives: a restarted roles container
//     mints one.
//   - A report whose episode a rise raised (shimwire.VolumeEpisodeRise) is sent however recent
//     the pod's last notice was, where one whose episode a recovery raised waits for the hour.
//     The launcher raises an episode that way at the start of a reported sweep, where the lower
//     of that start and the one before it stands five points or more above the episode's
//     anchor, and at no smaller climb (internal/launcher's riseAt). The anchor is the lowest
//     start of the episode's reported sweeps where no rise raised it, and the floor that raised
//     it where one did, which never moves, so until a recovery a chain whose anchor is A at its
//     first rise holds at most (100 − A) / 5 rises, rounded down: (100 − high mark) / 5 for one
//     anchored at the high mark. An anchor above 95% can never be passed, since a reading is at
//     most 100%, so no rise follows one; the bound above holds every episode to three notices
//     however it was raised. This function reads the word alone.
//   - Everything else waits an hour from the pod's newest notice, whatever trimmer or episode
//     wrote it — a recovery-raised episode included, which is a volume doing what it did before.
func volumeNoticeHeldBy(report record.VolumeNearFull, counts store.VolumeNoticeCounts, now time.Time) string {
	if report.SwitchedOff {
		return ""
	}
	if counts.Notices >= VolumeNoticeCap {
		return fmt.Sprintf("%d notices already written for this trimmer and episode", counts.Notices)
	}
	if report.RaisedBy == shimwire.VolumeEpisodeRise {
		return ""
	}
	if !counts.LastAt.IsZero() && now.Sub(counts.LastAt) < VolumeNoticePodInterval {
		return fmt.Sprintf("the pod's last notice was %s ago, inside the %s this bound gives one pod",
			now.Sub(counts.LastAt).Round(time.Second), VolumeNoticePodInterval)
	}
	return ""
}

// volumeNoticeReason is the sentence the architect reads: which pod of which issue, how full the
// volume is, what the sweep freed, why it stopped, each /proc read the kernel refused, and what
// is on the volume with the two age splits that tell a working set from cold bytes. The notice's
// own Volume member carries the same facts in a shape a reader can compute with; this is what a
// person or an agent reads in the message.
//
// It is written in the past tense, because the frame carries no time for the sweep it reports and
// a report the launcher held through an outage reaches the daemon after it (launcher's deliver):
// the volume was above its low mark when the sweep ended, which says nothing of it now. The freed
// bytes are the sweep's first reading's used bytes less its last's (launcher's sweep), so they are
// negative when the volume's used bytes grew; such a sweep is told as the volume growing by that
// many bytes while it ran, and never as a negative number freed.
//
// Everything that comes from the pod rather than from this package is rendered with %q: a
// name two levels under /legion, a directory's or a file's, is one a role of that pod chose —
// /legion/scratch is writable by the role uid — and the sentence is read by the architect's own
// agent session, so a newline in such a name must be text inside the sentence and not a line of
// its own, with nothing to mark it as data. The trimmer's identifier and what raised its episode
// are rendered the same way, although the launcher mints the one and takes the other from one of
// three constants: the frame's own rule checks only that the identifier is present and reads
// neither one's contents (shimwire.LauncherVolumeReport.Validate), so the sentence's safety rests
// on this daemon rather than on the sender being Legion's own launcher. The structured Volume
// member keeps the raw name, which is data a reader computes
// with rather than prose.
//
// How many entries each list carries is the launcher's bound (internal/launcher's bound), and
// where that bound left entries out the sentence says so: a reader must not take a cut list for
// the whole of what the trimmer measured.
//
// A size is what the launcher's walk measured (internal/launcher's measureTree): the apparent
// size of every regular file at or under its path, counted once for each name the walk met it
// under. So a sparse file counts at its length rather than at the blocks it holds, a file linked
// under two names — bun links its install cache into a workspace's node_modules — counts under
// both, and the sizes can sum past the used bytes this same sentence gives. The sentence says
// so in one clause after the last size, once however many sizes it carries, and not at all where
// the report carries none.
//
// The report of a switched-off trimmer is made by no sweep (launcher's switchOff), so its
// sentence names no bytes freed and no episode: its freed bytes are zero because nothing swept,
// and its episode and what raised it are filled in for the frame's own rule where the trimmer
// never raised one, so the sentence cannot tell an episode the trimmer raised from one the frame
// was given. The structured Volume member still carries all three. Its used and free bytes are
// the trimmer's last reading of the volume, whenever that was, and both zero where it made none,
// which is how the sentence tells the two apart: the frame carries no mark of its own for a
// trimmer that made no reading, and a reading of a mounted volume does not have both at zero.
//
// The opening clause of a switched-off trimmer counts nothing, and what the report carries does
// the counting: what stops the trimmer is three recovered panics in a row of one kind of its
// work, its readings of the volume, a row that also counts its wait for settings and its interval
// clock with the line that starts it, or its sweeps and their reports (volumeFaultLimit and
// faultRow, launcher's volumetrim.go), which the stop reason the launcher sends says and the
// sentence quotes, while Faults holds the newest three faults of both rows, those recovered since
// the trimmer's last report and those of a report it still held, which goes into this one
// (launcher's switchOff), so an earlier one it left out makes four.
func volumeNoticeReason(issue string, report record.VolumeNearFull) string {
	var out strings.Builder
	switch {
	case report.SwitchedOff:
		fmt.Fprintf(&out, "the cache trimmer on %s's pod %s has switched itself off and frees nothing more until the pod's roles container restarts (trimmer %q)",
			issue, report.PodUID, report.Trimmer)
		if report.UsedBytes == 0 && report.FreeBytes == 0 {
			out.WriteString(": it made no reading of the volume")
		} else {
			fmt.Fprintf(&out, ": its last reading of the volume was %d bytes used, %d free", report.UsedBytes, report.FreeBytes)
		}
	default:
		fmt.Fprintf(&out, "the volume %s's roles share on pod %s was still above its low mark when the sweep ended (trimmer %q, episode %d raised by %q): %d bytes used, %d free, ",
			issue, report.PodUID, report.Trimmer, report.Episode, report.RaisedBy, report.UsedBytes, report.FreeBytes)
		if report.FreedBytes < 0 {
			// The magnitude as uint64, which holds it for every int64, the least one included.
			fmt.Fprintf(&out, "and the volume grew by %d bytes while the sweep ran", uint64(-report.FreedBytes))
		} else {
			fmt.Fprintf(&out, "%d freed by the sweep", report.FreedBytes)
		}
	}
	if report.StopReason != "" {
		fmt.Fprintf(&out, "; it stopped because %q", report.StopReason)
	}
	if len(report.RefusedReads) > 0 {
		fmt.Fprintf(&out, "; the kernel refused the /proc of %s", quotedList(report.RefusedReads))
		if report.RefusedReadsOmitted > 0 {
			fmt.Fprintf(&out, " and %d more this report leaves out", report.RefusedReadsOmitted)
		}
	}
	for _, size := range report.Sizes {
		if size.Refused == "" {
			fmt.Fprintf(&out, "; %q holds %d bytes (%d older than an hour, %d older than a day)",
				size.Path, size.Bytes, size.BytesOverHour, size.BytesOverDay)
			continue
		}
		// A size the walk could read only in part — the kernel refused a read under it, or it
		// holds a directory deeper than the walk descends — is what the walk could read and no
		// more, so it is told as a lower bound with the first read the walk did not make, which
		// is where a reader looks for the rest (record.VolumeSize).
		fmt.Fprintf(&out, "; %q holds at least %d bytes (%d older than an hour, %d older than a day, of what the walk could read): the walk could not make %d of its reads under it, the first at %q",
			size.Path, size.Bytes, size.BytesOverHour, size.BytesOverDay, size.Refusals, size.Refused)
	}
	if len(report.Sizes) > 0 {
		out.WriteString("; each size is the apparent size of the files at or under its path, with a file linked under more than one name counted under each name, so the sizes can sum past the bytes the volume uses")
	}
	if report.SizesOmitted > 0 {
		fmt.Fprintf(&out, "; %d more sizes are left out of this report", report.SizesOmitted)
	}
	// Two facts and not one: a walk that was cut ended early, and a target the walk measured
	// none of, or the volume root or an immediate child of it that it did not list in full, may
	// be one whose read the kernel refused, which cuts no walk — a directory it could not open or
	// list, a file whose lstat was refused — and is told with the read the kernel refused
	// (record.VolumeNearFull, record.VolumeMissing).
	if report.SizesPartial {
		out.WriteString("; the size walk was cut before it reached every target")
	}
	if len(report.SizesMissing) > 0 {
		fmt.Fprintf(&out, "; the size walk measured none of %s", missingList(report.SizesMissing))
		if report.SizesMissingOmitted > 0 {
			fmt.Fprintf(&out, " and %d more it leaves out", report.SizesMissingOmitted)
		}
	}
	if !report.SizesAt.IsZero() {
		fmt.Fprintf(&out, "; measured at %s", report.SizesAt.UTC().Format(time.RFC3339))
	}
	// The count and each fault's first line alone. A fault is a recovered panic with its whole
	// stack behind it (the trimmer's recover, launcher's volumetrim.go), kilobytes of it, and
	// Volume.Faults carries them whole already: this sentence is stored in an outbox row and
	// published to a role topic, so the stack is left out of it. The first line's length is the
	// sender's: this package cuts at the first newline and applies no rune limit.
	if len(report.Faults) > 0 {
		fmt.Fprintf(&out, "; faults the trimmer recovered from: %d", len(report.Faults)+report.FaultsOmitted)
		for _, fault := range report.Faults {
			first, _, _ := strings.Cut(fault, "\n")
			fmt.Fprintf(&out, "; %q", first)
		}
		if report.FaultsOmitted > 0 {
			fmt.Fprintf(&out, "; %d older faults are left out of this report", report.FaultsOmitted)
		}
	}
	return out.String()
}

// quotedList is each element of list quoted and joined, which is how every list the pod chose
// the contents of reaches the sentence above: a name with a newline or a quotation mark in it is
// text inside the sentence rather than a line of its own.
func quotedList(list []string) string {
	quoted := make([]string, len(list))
	for at, one := range list {
		quoted[at] = strconv.Quote(one)
	}
	return strings.Join(quoted, ", ")
}

// missingList is the targets a size walk measured none of, and the volume root or an immediate
// child of it where the walk did not list one in full, as quotedList writes a list, each followed
// by the reason the kernel gave where it has one, quoted the same way: the reason comes from the
// pod as the path does.
func missingList(list []record.VolumeMissing) string {
	quoted := make([]string, len(list))
	for at, one := range list {
		quoted[at] = strconv.Quote(one.Path)
		if one.Reason != "" {
			quoted[at] += " (because " + strconv.Quote(one.Reason) + ")"
		}
	}
	return strings.Join(quoted, ", ")
}

// sessionLost tells the issue and its architect that a worker forgot its recorded session, so the
// agent working the issue now has read none of its own earlier work: it runs from a fresh session,
// and only what it pushed and committed survives. Nothing of the issue moves — the worker is
// running — and nothing is held: the report is the whole point, since a worker that lost its
// memory is otherwise indistinguishable from one that is merely slow. The controller gets no copy:
// the architect is the one who acts on it, and a person reads the issue (#4065). An issue the
// record does not hold tells nobody.
//
// The fact's cause chooses the words, the notice kind and the warning line. A session no store
// holds (gone, and a fact with no cause) and a Claude Code claim's session with no transcript file
// are told as lost, in a notice of the kind session-lost. A session that the pod's launcher, older
// than this release, could not look up by its id, and that Oh My Pi did not resume by that id, is
// told as forgotten, in a notice of the kind session-forgotten, and nothing says it was lost:
// nothing of it was deleted, and a store may hold it still (dispatch://INFRA-4108 R3). The kind is
// part of what the architect hears, since the outbox publishes each notice as `<kind> on <issue>`
// (the daemon's noticeSummary), so that forget has a kind of its own.
//
// The detail of a lost session can be the runtime's own account of the failed resume, which
// carries a session file name and a transport error from outside the daemon, and this sentence is
// read into an agent's prompt, so it is quoted as a Go string (strconv.Quote): the quotes bound it,
// and a quote or a newline inside it is escaped rather than closing the one around it.
// sessionStoreFault quotes its own detail for the same reason. The words of a forgotten session
// carry no detail; they name the session the claim forgot (intake.SessionLost.Session), which the
// agent's registration chose, quoted the same way.
func (e *Engine) sessionLost(ctx context.Context, tx pgx.Tx, fact intake.SessionLost) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	kind := record.NoticeKind("session-lost")
	told := fmt.Sprintf("The %s of %s lost the session it recorded: %s. It is running a fresh agent, which has read none of its own earlier turns; only what it pushed and committed survives.",
		fact.Role, issue.Key, strconv.Quote(fact.Detail))
	line := "workflow: a worker's recorded session was in no session store"
	fields := []any{"issue", issue.Key, "role", fact.Role, "detail", fact.Detail}
	if fact.Cause == supervise.SessionLossNotResumedByID {
		kind = "session-forgotten"
		told = fmt.Sprintf("The %s of %s forgot the session it recorded, %s: its pod's launcher is older than this release and could not look the session up by its id, and Oh My Pi did not resume it by that id. "+
			"The daemon deleted nothing of that session. The %s is running a fresh agent, which has read none of its own earlier turns; only what it pushed and committed survives.",
			fact.Role, issue.Key, strconv.Quote(fact.Session), fact.Role)
		line = "workflow: a worker forgot its recorded session, which its pod's launcher could not look up and Oh My Pi did not resume by its id"
		fields = []any{"issue", issue.Key, "role", fact.Role, "session", fact.Session, "cause", fact.Cause, "detail", fact.Detail}
	}
	if err := e.enqueue(ctx, tx, issue.Key, record.MessagePost{Body: told}); err != nil {
		return intake.Result{}, err
	}
	e.warnOnCommit(ctx, line, fields...)
	return intake.Result{}, e.notice(ctx, tx, issue.Key, record.Notice{
		Kind: kind, Role: fact.Role, Phase: issue.Phase, Reason: told})
}

// sessionStoreFault tells the issue and the controller that no worker of the issue can start
// because the session store cannot be asked. It is not the claim's failure and holds no phase: the
// daemon keeps the session and starts again every minute, and this is how the people who can fix
// the store learn that they must. The supervisor decides how often it is told — at the first such
// start, then hourly — so every fact that reaches here is reported.
func (e *Engine) sessionStoreFault(ctx context.Context, tx pgx.Tx, fact intake.SessionStoreFault) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	told := fmt.Sprintf("The %s of %s cannot be started: the session store could not be asked for its session: %s. Nothing is lost and nothing is charged; the daemon tries again every minute, and no worker of this issue runs until the store answers.",
		fact.Role, issue.Key, strconv.Quote(fact.Detail))
	if err := e.enqueue(ctx, tx, issue.Key, record.MessagePost{Body: told}); err != nil {
		return intake.Result{}, err
	}
	e.warnOnCommit(ctx, "workflow: the session store could not be asked for a start", "issue", issue.Key, "role", fact.Role, "detail", fact.Detail)
	return intake.Result{}, e.enqueue(ctx, tx, issue.Key, record.ControllerNotice(record.Notice{
		Kind: "session-store-fault", Role: fact.Role, Phase: issue.Phase, Reason: told}))
}

// claimWriteRefused tells who must know that the store refused a claim write for good
// (intake.ClaimWriteRefused): the architect the notice's walk reaches, unless the claim is the
// tree root's own architect, and the controller, in a row of its own (noticeWithController, or
// that row alone where no architect is told). The roles told are those a run of provider errors
// tells (the daemon's providerErrorRunReached):
//
//   - a phase worker's claim tells the architect that owns the issue and the controller;
//   - the tree root's architect's own claim tells the controller alone, since its notice would
//     reach the claim it is about;
//   - a child's own architect's claim tells the architect above that child, where the walk of
//     the notice's kind starts (record.NoticeStartsAtParent), and the controller.
//
// The fact's event id keeps the telling to once for each claim, generation, SQLSTATE and
// constraint (the daemon's workflowRuntime.claimWriteRefused), so nothing here counts. An issue
// the record does not hold tells nobody.
func (e *Engine) claimWriteRefused(ctx context.Context, tx pgx.Tx, fact intake.ClaimWriteRefused) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	tellsArchitect := !claim.IsTreeArchitect(fact.Role, issue.Key, fact.Tree)
	notice := record.Notice{Kind: record.ClaimWriteRefusedNotice, Role: fact.Role,
		Reason: claimWriteRefusedReason(issue.Key, fact, tellsArchitect)}
	if tellsArchitect {
		return intake.Result{}, e.noticeWithController(ctx, tx, issue.Key, notice)
	}
	return intake.Result{}, e.enqueue(ctx, tx, issue.Key, record.ControllerNotice(notice))
}

// claimWriteRefusedReason is the reason of a claim-write-refused notice, built from the fact's
// fields alone: what the store refused and what the daemon did, then what each reader does. The
// architect's part is left out where no architect is told (tellsArchitect). The controller's part
// names supervise's two log lines whole (supervise.RefusedWriteLine, supervise.RereadLine): the
// refused write, with its store call, states, SQLSTATE and constraint, and the read of the claim's
// row after it. The constraint is the server's name for it or the store's rule word, so it is
// quoted as a Go string (strconv.Quote), as the session faults quote their detail: a quote or a
// newline in it stays inside the sentence. A refusal with no SQLSTATE is the store's own, and the
// reason says what the store found: another delivery in the claim's row than the one a retirement
// deletes (supervise.RuleOtherDelivery), which the store found by its statements, or else a row it
// refused before it sent a statement.
func claimWriteRefusedReason(issue string, fact intake.ClaimWriteRefused, tellsArchitect bool) string {
	var out strings.Builder
	fmt.Fprintf(&out, "The daemon did not keep the new state of the %s claim of %s at generation %d, because the store refused the claim write. ",
		fact.Role, issue, fact.Generation)
	fmt.Fprintf(&out, "The store call was %s. The state in the store is %s, and the refused state was %s. ", fact.Store, fact.Stored, fact.Refused)
	switch {
	case fact.SQLState == "" && fact.Constraint == supervise.RuleOtherDelivery:
		fmt.Fprintf(&out, "The store found that the claim's row holds another delivery than the one the daemon retired, so there is no SQLSTATE, and the constraint is the store's rule %s. ",
			strconv.Quote(fact.Constraint))
	case fact.SQLState == "":
		fmt.Fprintf(&out, "The store refused the write before it sent a statement, so there is no SQLSTATE, and the constraint is the store's rule %s. ",
			strconv.Quote(fact.Constraint))
	case fact.Constraint == "":
		fmt.Fprintf(&out, "The SQLSTATE is %s, and the server named no constraint. ", fact.SQLState)
	default:
		fmt.Fprintf(&out, "The SQLSTATE is %s, and the constraint is %s. ", fact.SQLState, strconv.Quote(fact.Constraint))
	}
	out.WriteString("The daemon put the claim back to the row in the store, and it asks the agent for its state. ")
	if tellsArchitect {
		out.WriteString("Architect: act only if the role stays stuck for more than one probe interval (probe_interval_seconds). " +
			"Then send the claim and this notice to the controller. ")
	}
	fmt.Fprintf(&out, "Controller: treat this as a defect of the daemon. In the daemon's log, find the lines %s and %s for this claim. "+
		"File the defect with the claim, the SQLSTATE and the constraint.", strconv.Quote(supervise.RefusedWriteLine), strconv.Quote(supervise.RereadLine))
	return out.String()
}

// memoryGuardKill tells the role whose process an issue pod's memory guard ended, or a microVM
// pod's own kernel stopped, why that process is gone (intake.MemoryGuardKill): one role message on
// that role's own topic, enqueued in the fact's transaction as every role message is (tellChecks,
// tellGateMoved), so a fact that rolls back tells nobody and the outbox carries the telling across
// a restart. The topic is the session's claim token, the role the launcher's connection
// authenticated for, and never one the report named. A role whose session holds no topic when the
// row runs is told nothing, and the outbox finishes the row (roleMessage); the kill's line in the
// pod's own log stays.
//
// The report's cause chooses the note: the kernel's (kernelKillNote) for
// shimwire.MemoryKillCauseKernel, a command of the role's; the kernel's for one of the processes
// that run the role's session (kernelProtectedKillNote) for
// shimwire.MemoryKillCauseKernelProtected; the guard's of the role's own agent (guardAgentKillNote)
// for shimwire.MemoryKillCauseGuardAgent; and the guard's (memoryGuardNote) for
// shimwire.MemoryKillCauseGuard, the only other cause the launcher session lets through
// (shimwire.LauncherMemoryKill.Validate). The line logged names the cause. The note is all this
// handler does: the agent's end ends the role's generation, and the role starts again in its own
// session through that generation's exit (supervise's died), as for any exit of a role's process.
//
// An issue the daemon does not record has no role of the workflow's to tell, so the fact is
// logged and dropped.
func (e *Engine) memoryGuardKill(ctx context.Context, tx pgx.Tx, fact intake.MemoryGuardKill) (intake.Result, error) {
	report := fact.Report
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil {
		return intake.Result{}, err
	}
	if issue == nil {
		e.logOnCommit(ctx, "workflow: a memory guard kill names an issue the daemon does not record, so no role is told",
			"issue", fact.Issue, "role", fact.Token, "pod", fact.PodUID, "guard", report.Guard, "sequence", report.Sequence, "pid", report.PID, "cause", report.Cause)
		return intake.Result{}, nil
	}
	var note, told string
	switch report.Cause {
	case shimwire.MemoryKillCauseKernel:
		note, told = kernelKillNote(report), "workflow: the role whose process the pod's kernel stopped is told why"
	case shimwire.MemoryKillCauseKernelProtected:
		note, told = kernelProtectedKillNote(report), "workflow: the role whose session's own process the pod's kernel stopped is told why"
	case shimwire.MemoryKillCauseGuardAgent:
		note, told = guardAgentKillNote(report), "workflow: the role whose agent the memory guard stopped is told why"
	default:
		note, told = memoryGuardNote(report), "workflow: the role whose process the memory guard ended is told why"
	}
	if err := e.enqueue(ctx, tx, issue.Key, record.RoleMessage{Role: string(fact.Token), Body: note}); err != nil {
		return intake.Result{}, err
	}
	e.logOnCommit(ctx, told,
		"issue", issue.Key, "role", fact.Token, "pod", fact.PodUID, "guard", report.Guard, "sequence", report.Sequence, "pid", report.PID,
		"cause", report.Cause, "sizeBytes", report.SizeBytes, "readingBytes", report.ReadingBytes, "counterBytes", report.CounterBytes,
		"limitBytes", report.LimitBytes)
	return intake.Result{}, nil
}

// The ends of the notes of a role's process stopped for memory. memoryKillGoesOn says what goes
// on after a command of the role's is stopped, in the guard's note and the kernel's note of a
// command; it is not true of a process that runs the role's session, whose note says what happens
// instead (kernelProtectedKillEnd). memoryKillHeavyWork, where heavy work runs instead, ends every
// note.
const (
	memoryKillGoesOn    = "The pod's other processes and your session go on. "
	memoryKillHeavyWork = "Heavy work — a build, a whole test suite, anything that needs much memory — runs where your deployment's instructions say, not in this pod: " +
		"read skill://legion-worker/references/tools.md before you run it again."
)

// kernelProtectedKillEnd is what a role reads of one of the processes that run its session
// stopped by the pod's kernel (shimwire.MemoryKillCauseKernelProtected): the role-init, the shim,
// the agent and the helpers the launcher's classifier protects. The agent's end ends the shim's
// (the shim returns the agent's exit), the shim's ends the role-init's, which ends every process
// of the role with it, and the launcher reports that generation's exit. The daemon reads that as
// the role's process gone, as it reads every exit a role's process makes on its own: it takes
// back the task the turn was running, charges one launch failure, and relaunches the same
// session, which is sent that task again, or fails the claim where the launch failures have
// reached their limit (supervise's died, interrupted, relaunchAfterFailure), what
// memoryKillRelaunch says. A helper of the agent's may end alone, which is why the note says what
// follows only of the agent.
const kernelProtectedKillEnd = "It was one of the processes that run your session, not a command you ran. " +
	"If it was your agent, your turn ended with it, and so did every other process of your role. " + memoryKillRelaunch

// memoryKillRelaunch is what a role reads of what follows the end of its agent's process, which
// ends its generation: one account, so every note of such an end says the same.
const memoryKillRelaunch = "The daemon then starts the same session again and sends again any task that the turn was running. " +
	"It counts each such exit of a role's process as a failed launch, and at the limit of failed launches it fails your claim instead. "

// guardAgentKillNote is what a role reads when a gVisor issue pod's memory guard stopped its own
// agent, the Oh My Pi process its shim started (shimwire.MemoryKillCauseGuardAgent): that the
// guard stopped it, with the agent's executable, its size and the pod's reading against its limit,
// as memoryGuardNote writes them; why, in words true at both places the guard does so, where the
// commands it may end held less than its floor and where the wait after a kill passed with the
// reading not fallen while the commands held more: the pod stayed near its limit, the agent had
// grown by the floor or more since the pod's stay near the limit began, and ending the role's
// commands would not have freed that memory; that the turn and every process of the role ended
// with it, since the agent's end ends the generation; what follows (memoryKillRelaunch); and where
// heavy work runs instead. It never says the session goes on.
func guardAgentKillNote(report shimwire.LauncherMemoryKill) string {
	return "The launcher's memory guard stopped your agent with SIGKILL because the pod stayed near its memory limit: " +
		memoryGuardHeldSentence(report) +
		"Your agent had grown by the guard's floor (floor_percent of the limit) or more since the pod's memory first came near the limit, " +
		"and ending your commands would not have freed that memory: they held too little of it, or none of them grew while the memory went on rising. " +
		"Your turn ended with your agent, and so did every other process of your role. " + memoryKillRelaunch + memoryKillHeavyWork
}

// memoryGuardNote is what a role reads when the memory guard ended one of its processes: which
// process, how much it held, how near the limit the pod was, that nothing else of the role
// stopped, and where heavy work runs instead. The sizes are binary units a reader can compare at
// a glance (binarySize); the process is named by its executable as the launcher sent it, the base
// name escaped and cut to shimwire.MemoryKillExecutableBytes there, with none of its arguments,
// which the role that started it already has, set as a code span nothing in it can end
// (codeSpan).
func memoryGuardNote(report shimwire.LauncherMemoryKill) string {
	return "The launcher's memory guard stopped one of your processes with SIGKILL because the pod was near its memory limit: " +
		memoryGuardHeldSentence(report) + memoryKillGoesOn + memoryKillHeavyWork
}

// memoryGuardHeldSentence is the sentence of a memory guard kill note that names the process, how
// much anonymous memory it held, and the pod's anonymous memory reading against its limit, in
// binary units (binarySize) with the executable as a code span (codeSpan).
func memoryGuardHeldSentence(report shimwire.LauncherMemoryKill) string {
	return fmt.Sprintf("%s (pid %d) held %s of anonymous memory while the pod's anonymous memory read %s of its %s limit. ",
		codeSpan(report.Executable), report.PID, binarySize(report.SizeBytes), binarySize(report.ReadingBytes), binarySize(report.LimitBytes))
}

// kernelKillNote is what a role reads when a microVM pod's own kernel stopped one of its commands
// because the pod ran out of memory (shimwire.MemoryKillCauseKernel): which process, how much it
// held, the pod's memory counter against its limit (kernelKillLead), that nothing else of the role
// stopped, and where heavy work runs instead.
func kernelKillNote(report shimwire.LauncherMemoryKill) string {
	return kernelKillLead(report) + memoryKillGoesOn + memoryKillHeavyWork
}

// kernelProtectedKillNote is what a role reads when a microVM pod's own kernel stopped one of the
// processes that run its session (shimwire.MemoryKillCauseKernelProtected): which process, how
// much it held, the pod's memory counter against its limit (kernelKillLead), what that process's
// end does to the role (kernelProtectedKillEnd), and where heavy work runs instead. It never says
// the session goes on, which the end of the agent's own process makes false.
func kernelProtectedKillNote(report shimwire.LauncherMemoryKill) string {
	return kernelKillLead(report) + kernelProtectedKillEnd + memoryKillHeavyWork
}

// kernelKillLead opens each note of a process the pod's kernel stopped: which process, how much it
// held, and the pod's memory counter against its limit, the process and the sizes written as
// memoryGuardNote writes them.
func kernelKillLead(report shimwire.LauncherMemoryKill) string {
	return fmt.Sprintf("The pod's kernel stopped one of your processes because the pod ran out of memory: "+
		"%s (pid %d) held %s when the pod's memory read %s of its %s limit. ",
		codeSpan(report.Executable), report.PID, binarySize(report.SizeBytes), binarySize(report.CounterBytes), binarySize(report.LimitBytes))
}

// controllerMemoryGuardKill tells the project's controller which of its own programs the memory
// guard of the controller's pod ended, or the pod's own kernel stopped, and why
// (intake.ControllerMemoryGuardKill): one controller notice of kind memory-guard-kill, filed under
// the project key as a tick is, and enqueued in the fact's transaction, so a fact that rolls back
// tells nobody and the outbox carries the telling across a restart. No architect is told: the
// controller's pod is of no issue, and the program was the controller's.
//
// The report's cause chooses the note, as memoryGuardKill's does. The controller's pod in gVisor
// runs the guard, whose reports carry no cause; the controller's pod in a microVM runs the guest
// watch over the launcher's controllerClassifier in its place, and reports the kernel's kills
// with their causes, where the daemon's acknowledgement carried KernelKills (runtime/sandbox's
// launcherHelloAck sets it on the controller's). So the kernel's note of a command
// (controllerKernelKillNote) answers shimwire.MemoryKillCauseKernel; the kernel's note of one of
// the processes that run the controller's session (controllerKernelProtectedKillNote) answers
// shimwire.MemoryKillCauseKernelProtected; and the guard's (controllerMemoryGuardNote) answers
// shimwire.MemoryKillCauseGuard, the only other cause the launcher session lets through
// (shimwire.LauncherMemoryKill.Validate). The line logged names the cause.
//
// Each kill is a row of its own, written here and never through admission's wakeController,
// whose rule keeps one unsent notice per kind and project: a second kill while the first one's
// notice waits is a second program ended, and the controller must hear of each. What keeps one
// kill to one row however often its report arrives is the fact's event id (the daemon's
// memoryGuardKillEventID), which ApplyFact applies once.
//
// The token is the session's, the claim the launcher's connection authenticated for. A token that
// is not this project's controller's (claim.ControllerToken of the project as every token spells
// it, claim.ProjectToken, which is how the sandbox names the controller pod's claim) is no kill of
// this controller's program: the runtime hands only the controller's pod a session of no issue, so
// it is logged and dropped rather than told to a reader whose program it was not.
func (e *Engine) controllerMemoryGuardKill(ctx context.Context, tx pgx.Tx, fact intake.ControllerMemoryGuardKill) (intake.Result, error) {
	report := fact.Report
	project, err := claim.ProjectToken(e.cfg.Project)
	if err != nil {
		return intake.Result{}, err
	}
	if fact.Token != claim.ControllerToken(project) {
		e.logOnCommit(ctx, "workflow: a controller memory guard kill names a token that is not this project's controller, so nobody is told",
			"role", fact.Token, "pod", fact.PodUID, "guard", report.Guard, "sequence", report.Sequence, "pid", report.PID, "cause", report.Cause)
		return intake.Result{}, nil
	}
	var note, told string
	switch report.Cause {
	case shimwire.MemoryKillCauseKernel:
		note, told = controllerKernelKillNote(report), "workflow: the controller whose program the pod's kernel stopped is told why"
	case shimwire.MemoryKillCauseKernelProtected:
		note, told = controllerKernelProtectedKillNote(report), "workflow: the controller is told why the pod's kernel stopped one of the processes that run its session"
	default:
		note, told = controllerMemoryGuardNote(report), "workflow: the controller whose program the memory guard ended is told why"
	}
	if err := e.enqueue(ctx, tx, e.cfg.Project, record.ControllerNotice(record.Notice{
		Kind: record.MemoryGuardKillNotice, Role: claim.RoleController, Reason: note})); err != nil {
		return intake.Result{}, err
	}
	e.logOnCommit(ctx, told,
		"role", fact.Token, "pod", fact.PodUID, "guard", report.Guard, "sequence", report.Sequence, "pid", report.PID,
		"cause", report.Cause, "sizeBytes", report.SizeBytes, "readingBytes", report.ReadingBytes, "counterBytes", report.CounterBytes,
		"limitBytes", report.LimitBytes)
	return intake.Result{}, nil
}

// The ends of the controller's notes of a process stopped for memory, which it reads in place of
// a role's (memoryKillGoesOn, memoryKillHeavyWork). The controller has no worker's tools
// reference, and its skill has no section for this notice, so each note gives its own brief
// advice and points to no skill (dispatch://INFRA-3368/ask/aa99c6ba-8a58-4830-998c-7f8102f65dd0).
// controllerMemoryKillGoesOn says what goes on after a command of the controller's is stopped, in
// the guard's note and the kernel's note of a command; it is not true of a process that runs the
// controller's session, whose note says what happens instead (controllerKernelProtectedKillEnd).
// controllerMemoryKillRunAgain, what to run in place of the same program, ends both notes of a
// command.
const (
	controllerMemoryKillGoesOn   = "Your session and the pod's other processes go on. "
	controllerMemoryKillRunAgain = "Do not run the same program again unchanged: bound its output (a page, a limit, a stream), " +
		"or send heavy work where your deployment's instructions say."
)

// controllerKernelProtectedKillEnd is what the controller reads of one of the processes that run
// its session stopped by its microVM pod's kernel (shimwire.MemoryKillCauseKernelProtected): the
// shim and its direct children, the agent among them, which the launcher's controllerClassifier
// marks as the session's. The controller's pod has no role-init: its shim is the launcher's
// generation itself. The agent's end ends the shim's (the shim returns the agent's exit), and the
// shim's is the generation's exit: the launcher, the container's PID 1, ends what the generation
// left (cleanExitedGeneration) and reports that exit. The daemon reads that as the controller's
// process gone, as it reads every exit of that process (supervise's died): it takes back the task
// the turn was running, charges one launch failure and relaunches the same session, and where the
// claim's budget has run out and the claim fails, the controller keeper retries it with fresh
// budgets after a wait (the daemon's controllerKeeper). Either way the same session starts again,
// which is all the note says of it. A helper of the agent's may end alone, which is why the note
// says what follows only of the agent. It never says the session goes on, which the end of the
// agent's own process makes false, and it does not say "do not run the same program again", since
// the process was not one the controller ran.
const controllerKernelProtectedKillEnd = "It was one of the processes that run your session, not a command you ran. " +
	"If it was your agent, your turn ended with it, and so did every command it was running. " +
	"The daemon then starts the same session again, as it does after any exit of your session's process. " +
	"Bound the output of what you run (a page, a limit, a stream), and send heavy work where your deployment's instructions say."

// controllerMemoryGuardNote is the reason of the notice the controller reads when the memory guard
// of its pod ended one of its programs: which process, how much it held, how near the limit the
// pod was, that its session and the pod's other processes go on (controllerMemoryKillGoesOn), and
// what to run in place of the same program (controllerMemoryKillRunAgain). It is written as
// memoryGuardNote is: sizes in binary units (binarySize), and the process by its executable alone
// in a code span (codeSpan), with none of its arguments.
func controllerMemoryGuardNote(report shimwire.LauncherMemoryKill) string {
	return "The launcher's memory guard stopped one of your processes with SIGKILL because your pod was near its memory limit: " +
		memoryGuardHeldSentence(report) + controllerMemoryKillGoesOn + controllerMemoryKillRunAgain
}

// controllerKernelKillNote is the reason of the notice the controller reads when its microVM
// pod's own kernel stopped one of its commands because the pod ran out of memory
// (shimwire.MemoryKillCauseKernel): which process, how much it held, the pod's memory counter
// against its limit, as kernelKillNote's lead gives them (kernelKillLead), then what the guard's
// note says after its lead: that the controller's session and the pod's other processes go on,
// and what to run in place of the same program.
func controllerKernelKillNote(report shimwire.LauncherMemoryKill) string {
	return kernelKillLead(report) + controllerMemoryKillGoesOn + controllerMemoryKillRunAgain
}

// controllerKernelProtectedKillNote is the reason of the notice the controller reads when its
// microVM pod's own kernel stopped one of the processes that run its session
// (shimwire.MemoryKillCauseKernelProtected): which process, how much it held, the pod's memory
// counter against its limit (kernelKillLead), and what that process's end does to the controller
// (controllerKernelProtectedKillEnd), as kernelProtectedKillNote tells a role.
func controllerKernelProtectedKillNote(report shimwire.LauncherMemoryKill) string {
	return kernelKillLead(report) + controllerKernelProtectedKillEnd
}

// codeSpan is text as one Markdown code span that nothing in text ends early or spreads over
// lines. The fence is one backtick longer than the longest run of backticks text holds, so a
// backtick in a file name is text inside the span; text that begins or ends with a backtick, or
// that begins and ends with a space, is padded with one space on each side, which a Markdown
// reader strips, and empty text is one space, since two backticks alone are no span. Every
// character that does not print is written as its Go escape (`\n`, `\x1b`, `\u202e`): the
// launcher sends none (it escapes each), but the note is read into an agent's prompt, so its
// shape rests on this daemon and not on the sender being Legion's own launcher, as the session
// facts' quoted details do (sessionLost).
func codeSpan(text string) string {
	var inner strings.Builder
	longest, run := 0, 0
	for _, r := range text {
		if r == '`' {
			run++
			longest = max(longest, run)
		} else {
			run = 0
		}
		if !unicode.IsPrint(r) {
			quoted := strconv.QuoteRune(r)
			inner.WriteString(quoted[1 : len(quoted)-1])
			continue
		}
		inner.WriteRune(r)
	}
	body := inner.String()
	switch {
	case body == "":
		body = " "
	case strings.HasPrefix(body, "`") || strings.HasSuffix(body, "`") ||
		(strings.HasPrefix(body, " ") && strings.HasSuffix(body, " ")):
		body = " " + body + " "
	}
	fence := strings.Repeat("`", longest+1)
	return fence + body + fence
}

// binaryUnits are the units binarySize writes a size of a KiB or more in, smallest first.
var binaryUnits = []string{"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}

// binarySize is a size in bytes as a person reads one: in the largest binary unit it reaches, with
// two decimals (3.13 GiB, 812.40 MiB), and in whole bytes below a KiB. A value that two decimals
// would round up to 1024.00 is written in the next unit, as 1.00.
func binarySize(bytes uint64) string {
	if bytes < 1024 {
		return fmt.Sprintf("%d B", bytes)
	}
	value, unit := float64(bytes)/1024, 0
	for value >= 1023.995 && unit < len(binaryUnits)-1 {
		value /= 1024
		unit++
	}
	return fmt.Sprintf("%.2f %s", value, binaryUnits[unit])
}

// noticeFailure is the failure record the notices of fact carry: the cause the site that failed
// the claim chose, the sentence it wrote beside that word, and the four counts the failure left,
// each against the limit it ran out at (record.NoticeFailure). Deaths are measured against the
// launch failure limit, as the supervisor measures them (supervise.Limits).
//
// The hold and the worker-died are built from this one value, so the two cannot name the same
// failure differently. It is nil for a fact carrying no cause — a failure recorded before the
// daemon kept one, replayed at a boot — and such a notice carries no failure record at all rather
// than a record of zeroes, which would read as a claim that failed with every budget untouched.
func noticeFailure(fact intake.ClaimFailed) *record.NoticeFailure {
	if fact.Cause == "" {
		return nil
	}
	return &record.NoticeFailure{
		Cause:          string(fact.Cause),
		Detail:         fact.Reason,
		LaunchFailures: record.FailureBudget{Count: fact.Budgets.LaunchFailures, Limit: fact.Limits.LaunchFailures},
		Deaths:         record.FailureBudget{Count: fact.Budgets.Deaths, Limit: fact.Limits.LaunchFailures},
		PromptFailures: record.FailureBudget{Count: fact.Budgets.PromptFailures, Limit: fact.Limits.PromptFailures},
		PromptRetires:  record.FailureBudget{Count: fact.Budgets.PromptRetires, Limit: fact.Limits.PromptRetires},
		// What the runtime and the launcher last said of this claim, each where it recorded one:
		// the cause word says which ended it, and these say what the two events were (R6).
		Death:        fact.Death,
		StartFailure: fact.StartFailure,
	}
}

// retryOrEscalate is the architect's decision on a held issue: a retry restores the phase the
// hold is from and starts its role again (retryPhase), and an escalation records the reason
// `escalated` and tells the controller (escalateHold). A hold its plan holds the issue in, a
// stopped task or a parent held for its children, is neither one's to release, and both are
// refused (planHoldRefusal) with nothing changed. The decision is of one held task (heldScope),
// read on the copy of the issue read for it, whatever the plan's count of tasks: the task it
// names, else the one held task of the run. A decision that names no task while two or more are
// held is refused TASK_REQUIRED, and one that names a task that does not stand held, as no task of
// a run with no plan rows does, is refused TASK_NOT_AT_PHASE, each changing nothing. A decision
// where no task stands held changes nothing.
func (e *Engine) retryOrEscalate(ctx context.Context, tx pgx.Tx, fact intake.RetryOrEscalate) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	s, refusal, err := e.heldScope(ctx, tx, *issue, fact.Task)
	if err != nil || refusal != nil || !standsHeld(s.issue) {
		return intake.Result{Refusal: refusal}, err
	}
	if refusal, err := e.planHoldRefusal(ctx, tx, s); err != nil || refusal != nil {
		return intake.Result{Refusal: refusal}, err
	}
	switch fact.Decision {
	case intake.EscalateDecision:
		return intake.Result{}, e.escalateHold(ctx, tx, s, fact.Reason)
	case intake.RetryDecision:
		if lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree); err != nil || lingers {
			return intake.Result{}, err
		}
		// The role the hold is from is the role of the step that works the held task there
		// (heldStepRole), read once: the refusal compares the claim of that role's step, and
		// retryHold starts that role again.
		role, err := heldStepRole(ctx, e.store, tx, s.issue)
		if err != nil {
			return intake.Result{}, err
		}
		if refusal, err := e.stepMovedRefusal(ctx, tx, s, role, fact.Claim); err != nil || refusal != nil {
			return intake.Result{Refusal: refusal}, err
		}
		return intake.Result{}, e.retryHold(ctx, tx, s, role, fact)
	default:
		return intake.Result{}, nil
	}
}

// escalateHold records the owner's escalation of the hold of s's task, why being its own words.
// The hold is recorded on the issue as well as sent: the controller reads holds from the record at
// every start, so an escalation made while none ran still reaches it. The held task takes the
// reason too (holdTask), so its hold reads as its issue's, and the issue is written where its tasks
// put it (putScope). The held notice names the task and its step where the plan holds several
// (heldSummary).
func (e *Engine) escalateHold(ctx context.Context, tx pgx.Tx, s TaskScope, why string) error {
	escalated := *s.issue.Hold
	escalated.Reason = record.HoldEscalated
	s.issue.Hold = &escalated
	if s.walk.State == record.TaskHeld {
		if err := e.holdTask(ctx, tx, &s, record.HoldEscalated); err != nil {
			return err
		}
	}
	if _, err := e.putScope(ctx, tx, &s); err != nil {
		return err
	}
	// The escalation is a line of its own once the fact commits, as the hold's beginning is
	// (claimFailed): it is the moment the hold became the controller's to act on. The role is
	// the held phase's, as the held notice names it (HeldNotice).
	held, err := HeldNotice(ctx, e.store, tx, s.issue)
	if err != nil {
		return err
	}
	e.logOnCommit(ctx, phaseHeldLine, "issue", s.issue.Key, "tree", s.issue.Tree, "from", held.Phase,
		"role", held.Role, "reason", held.Reason)
	// The architect's own words where it named any, beside the cause the hold already names: the
	// controller must act on this hold, and why the architect escalated it is what it acts on.
	// They travel in a field of their own, since Reason is the word `escalated` both agents' texts
	// branch on (record.Notice.Escalation).
	return e.noticeWithController(ctx, tx, s.issue.Key, record.Notice{Kind: "held", Phase: escalated.From,
		Reason: string(record.HoldEscalated), Escalation: why, Summary: heldSummary(s)})
}

// retryHold is the owner's retry of the hold of s's task (fact): it restores the phase the hold is
// from and starts role, the role of the step the hold keeps there (heldStepRole), again
// (retryPhaseAs).
func (e *Engine) retryHold(ctx context.Context, tx pgx.Tx, s TaskScope, role claim.Role, fact intake.RetryOrEscalate) error {
	// The architect's own words where it named any, which the restarted role's task and the log
	// line for the release both carry; a decision that names none keeps the daemon's.
	_, err := e.retryPhaseAs(ctx, tx, s, role, cmp.Or(fact.Reason, "retry held phase"), false)
	return err
}

// stepMovedRefusal refuses a restart of role's step of s's task asked for one claim, asked, where
// the record names another claim on that step now (ScopeWorker, the worker of the step of s's
// task, over the issue's phases rows), read here under the fact's lock: the start the restart
// queues on that task hands the step's entry to that other claim, whose step was entered for it
// after the caller read the step, and starting it again would send the retry's task to an agent
// the caller did not ask about. Where two tasks each stand at a step of one role, the claim is
// held to the worker of s's task's step, never to the role's latest row across the issue. A restart
// that names no claim is the architect's of the role's step as it stands, and is never refused
// here. The operator's retry names its claim's token whole, the role's own included (api's
// restartWorkedPhase, intake.RestartPhase.Claim), so a step that moved from the role's own claim to
// a numbered agent's is refused too. An issue whose key names no claim (recordsSteps) has no worker
// to refuse a restart for.
func (e *Engine) stepMovedRefusal(ctx context.Context, tx pgx.Tx, s TaskScope, role claim.Role, asked claim.Token) (*intake.Refusal, error) {
	if asked == "" || !recordsSteps(s.issue) {
		return nil, nil
	}
	now, err := e.scopeWorkerOf(ctx, tx, s, role, nil)
	if err != nil || now == asked {
		return nil, err
	}
	return refused("PHASE_NOT_RESTARTED", fmt.Sprintf("the %s's step of %s is the claim %s's now, not %s's, so nothing restarted it",
		role, s.issue.Key, now, asked)).Refusal, nil
}

// restartPhase is the operator's retry of a phase worker through `legion claims retry` (api's
// retryClaim): the worker failed, or an operator stopped it, and a stop is no death, so no hold
// may be waiting for its architect to decide. The phase the worker works is started again, which
// is what gives it the task of that phase; an issue held for this role is restored from its hold
// first, as the architect's retry does. One whose phase another role works, or that has left the
// workflow, is refused, since starting that phase under this claim's name would run the wrong
// role. A restart that asks for a new session (`--fresh-session`) says so on the start it
// queues, so the claim forgets its recorded session in the retry that start makes and no refusal
// above can leave a session discarded for a restart that never happened. An issue its plan holds
// is refused as the architect's retry is (planHoldRefusal). The phase is that of the step the
// restart's claim runs (scopeOfRole: the claim's step, else the step the role runs), or of the held
// or stopped task whose step is the role's, read for that step's task, so the restart releases and
// starts that task alone; a role that runs no step of the plan and stands at no held or stopped one
// is read on the task that stands where the issue stands, whose phase the role works or not.
// scopeOfRole reads all three on one read of the plan, the last through standingScopeOn.
func (e *Engine) restartPhase(ctx context.Context, tx pgx.Tx, fact intake.RestartPhase) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	s, err := e.scopeOfRole(ctx, tx, *issue, fact.Role, fact.Claim)
	if err != nil {
		return intake.Result{}, err
	}
	view := s.issue
	working := record.StandsAt(view)
	works, err := record.WorksAt(ctx, e.store, tx, view, working, fact.Role)
	if err != nil {
		return intake.Result{}, err
	}
	if !InWorkflow(*issue) || !works {
		return refused("PHASE_NOT_RESTARTED", fmt.Sprintf("the %s does not work %s's phase %s, so nothing restarted it",
			fact.Role, issue.Key, working)), nil
	}
	if refusal, err := e.planHoldRefusal(ctx, tx, s); err != nil || refusal != nil {
		return intake.Result{Refusal: refusal}, err
	}
	lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree)
	if err != nil {
		return intake.Result{}, err
	}
	if lingers {
		return refusedLingering(*issue, fmt.Sprintf("the operator's restart of the %s", fact.Role)), nil
	}
	if refusal, err := e.stepMovedRefusal(ctx, tx, s, fact.Role, fact.Claim); err != nil || refusal != nil {
		return intake.Result{Refusal: refusal}, err
	}
	_, err = e.retryPhase(ctx, tx, s, operatorRetryReason, fact.FreshSession)
	return intake.Result{}, err
}

// retryPhase gives s's task back the phase it stands at (record.StandsAt) — a held task leaves its
// hold for that phase, as record.PlacedAt's rule has a put-back of a held phase read it — and
// starts that phase's worker, told why it runs again. It re-decides no CI
// result: a settlement that reached the issue while it was held moved nothing, as it would
// have moved nothing had it arrived with the issue in its phase (dispatch://INFRA-714/spec
// R1), so there is no standing red left for the retry to act on, and the restored worker reads
// the head's checks itself. From
// reviewing a review round held open may already have both of its halves - the reviewer
// completed before the hold, and its review was recorded while held - and ends here
// (reviewRound); the reviewer is started only if the round is still open, since a second
// completion of the same commit would be refused as not new. A round its reviewer completed that
// nothing would end is stuck: the reviewer's task says why, so the restarted reviewer decides
// it. The architect, who ordered the retry, is told nothing: a notice now would read as the
// reviewer's answer to its request. The pull request the round and the restarted worker's task
// read is the one of s's task (childrenHoldingSamePhaseStart, scopePullRequest): of one task of a
// plan of several, that task's own; of a plan of one task, and of a run with no plan rows, the
// issue's.
//
// freshSession is the operator's `--fresh-session`: the start it queues retries the claim in a
// new session rather than the one it recorded. An architect's retry of a held phase asks for
// none, and resumes the recorded session, whatever the claim's run of refused turns (supervise's
// freshSession).
//
// The release is logged as it commits: the issue, the phase it comes back to and the reason,
// which is the architect's own words where its retry named any. An issue that was held logs the
// release of its hold; one that stood in its phase, as an operator's stop leaves it, was held by
// nothing, so it logs a restart of that phase instead and never a release
// (dispatch://INFRA-5649 R2).
//
// A release is a phase start like any other (dispatch://INFRA-3320 R9): a release into planning
// through accepting of a parent whose Dispatch child is open moves it to awaiting_children instead,
// holding the retried phase with the task the retry would have given its worker (task) and the
// retry's reason (awaitChildren), and starts nobody. The round of a reviewing release is not read
// then: the held reviewing goes back as the first step of its walk after the implementer's
// (record.ReturnStep), testing on today's line, whatever that round came to. A retry of testing
// tells the tester of a parent to test the head merged with its base's tip, as every testing task
// of a parent does: the restart's start ends the task the retry composes with that sentence
// (restart, withBaseMergeRun).
// The release restarts the held phase on the entry it was raised on (restart raises none), so a
// phase whose role stands on an entry a role's move back raised out of retro or merging is
// restarted whatever its children are, as the admission pass leaves it (acceptedEntry,
// StopForChildren): R9 holds only the starts each from a phase before retro.
//
// Its callers have established that the tree does not linger, which is what holds every member
// where it stood.
//
// It answers the phase the issue ends in, which the caller that must write a status of its own
// reads (releaseHeldRoot): the phase it works, where nothing moved, awaiting_children where a
// child holds the start, and otherwise the phase the move took the issue to, read back from the
// record because the move's own row chose that target (transition).
func (e *Engine) retryPhase(ctx context.Context, tx pgx.Tx, s TaskScope, reason string, freshSession bool) (phase.Phase, error) {
	// The role of the step that works the task at the phase it stands at (heldStepRole), read
	// before any hold is cleared.
	role, err := heldStepRole(ctx, e.store, tx, s.issue)
	if err != nil {
		return "", err
	}
	return e.retryPhaseAs(ctx, tx, s, role, reason, freshSession)
}

// retryPhaseAs is retryPhase that starts role, the role of the step that works s's task at the
// phase it stands at (record.StandsAt), which its caller read before any hold was cleared
// (heldStepRole).
func (e *Engine) retryPhaseAs(ctx context.Context, tx pgx.Tx, s TaskScope, role claim.Role, reason string, freshSession bool) (phase.Phase, error) {
	held := s.issue.Phase == phase.Held
	from := record.StandsAt(s.issue)
	var err error
	// The retry moves no task (moveTask): from is the phase the task's place derives
	// (record.PlacedAt) wherever the run has plan rows, since its callers release or refuse a
	// parent held for its children, the one issue whose two phases differ, before they reach here
	// (releaseHeldRoot, planHoldRefusal), so the task never moved. The held task is released at that
	// place first (releaseTask), so it runs again as the issue does. Its running steps are read
	// again with the hold gone, so a reader of the issue after the release reads them as a fresh
	// read gives, none of them held.
	if held {
		if err := e.releaseTask(ctx, tx, &s); err != nil {
			return "", err
		}
	}
	s.issue.Phase, s.issue.Hold = from, nil
	if s.issue.Running, err = e.store.RunningSteps(ctx, tx, s.issue); err != nil {
		return "", err
	}
	issue := s.issue
	// The daemon's own line for the release (R11), written whether or not a worker is started
	// below: the hold is gone either way, and the reason is the one the restarted role's task
	// carries. An issue no hold held writes the restart of its phase.
	if held {
		e.logOnCommit(ctx, "workflow: a held phase is released", "issue", issue.Key, "phase", from, "reason", reason)
	} else {
		e.logOnCommit(ctx, "workflow: a phase its issue stands in is restarted", "issue", issue.Key, "phase", from, "reason", reason)
	}
	open, pr, err := e.childrenHoldingSamePhaseStart(ctx, tx, s)
	if err != nil {
		return "", err
	}
	if len(open) > 0 {
		at, err := e.standingPart(ctx, tx, s, nil)
		if err != nil {
			return "", err
		}
		return phase.AwaitingChildren, e.awaitChildren(ctx, tx, s, childrenHold{Start: from,
			Task: task(issue, at, record.PhaseRow{}, pr, reason), Cause: reason, Open: open, Readmission: readmissionIn(ctx, issue.Key)})
	}
	if _, err := e.putScope(ctx, tx, &s); err != nil {
		return "", err
	}
	issue = s.issue
	// The retry puts the issue back in the phase its worker failed in, which is a phase write
	// like any other, so it is a movement (the rule in dispatchIssue).
	if err := e.store.MarkIssueMoved(ctx, tx, issue.Key, e.now()); err != nil {
		return "", err
	}
	if from == phase.Reviewing {
		reviewer, err := e.phaseRowOn(ctx, tx, issue, s.walk, claim.RoleReviewer)
		if err != nil {
			return "", err
		}
		// The retry tells nothing of a stuck round: passed as its own before, it is stuck the same way.
		r := e.reviewRound(issue, reviewer, pr)
		settled, err := e.settleRound(ctx, tx, s, reviewer, pr, r, "")
		if err != nil {
			return "", err
		}
		if settled {
			return e.phaseNow(ctx, tx, issue)
		}
		if r.outcome == roundStuck {
			reason += ": " + r.reason
		}
	}
	if err := e.restart(ctx, tx, s, role, func(at Standing) string {
		return task(issue, at, record.PhaseRow{}, pr, reason)
	}, freshSession); err != nil {
		return "", err
	}
	// The release puts the issue back in the phase the hold is from, which is no move between
	// phases, so the merge forward stands as the hold left it; but the worker it starts again is
	// held as a worker a move starts is, where the merge of the head is owed to another role
	// (holdStartedWorker). Unlike the move into merging (askMergerAtEntry), it sends no ask: an
	// issue held from merging stands in merging while it is held (record.StandsAt), so no row of
	// the merger's ask ended for want of merging (leftMergeForwardAt), and a merge owed to the
	// worker it starts again is asked at the ready of that worker's new launch
	// (askAgainAtLaunch). Then it queues the reconcile of the tree's news as a move does after its
	// start (queueMovedNews).
	if err := e.holdStartedWorker(ctx, tx, issue, pr, nil); err != nil {
		return "", err
	}
	return from, e.queueMovedNews(ctx, tx, issue)
}

// backwardRefusal is why the guard refuses fact, and "" where it does not: the one sentence that
// names which of the guard's readings failed. served is whether the table holds a backward row of
// the issue's phase for the move's target. two is, where the move names step and more than one
// earlier place of w's task runs as step, the two of them nearest where the task stands, the lower
// first (Walk.backwardPlace): the move does not say which, and the refusal names those two and the
// report that names one.
//
// It is a function of the issue, its walk and the fact alone and reads no pull request, so the
// rule that a merged change never moves back is none of its readings: backward, which holds the
// transaction, reads the issue's pull request after this answers "" and refuses that move itself.
func backwardRefusal(issue record.Issue, w Walk, fact intake.BackwardMove, served bool, two []record.TaskPlace) string {
	roles := issue.RolesAt(issue.Phase)
	switch {
	case fact.To == "":
		return fmt.Sprintf("a backward move names the phase it moves to; the %s's move of %s named none, so it changed nothing",
			fact.Requester, issue.Key)
	case len(two) == 2:
		return fmt.Sprintf("task %s of %s has more than one earlier step that runs as step; the two nearest are %d (%s) and %d (%s), "+
			"so a move back to step does not say which one the task returns to; this move changed nothing. The agent of a step names "+
			"the place with handoff_complete, the verdict fail and returnTo.",
			w.Task, issue.Key, two[0].Position, w.Steps[two[0].Position-1].Role, two[1].Position, w.Steps[two[1].Position-1].Role)
	case !served:
		return fmt.Sprintf("a backward move reaches an earlier phase, and no backward row of %s serves %s; the %s's move of %s changed nothing",
			issue.Phase, fact.To, fact.Requester, issue.Key)
	case !slices.Contains(roles, fact.Requester):
		owners := "no role's"
		if len(roles) > 0 {
			names := make([]string, len(roles))
			for i, role := range roles {
				names[i] = string(role)
			}
			owners = "the " + strings.Join(names, " and the ") + "'s"
		}
		return fmt.Sprintf("a backward move is the role running the issue's phase: %s of %s is %s, so the %s's move to %s changed nothing",
			issue.Phase, issue.Key, owners, fact.Requester, fact.To)
	}
	return ""
}

// phaseNow is the phase issue stands in now, read back after a move wrote it (retryPhase, and
// the first step StartFirstPhase reports): the move's own row decides which phase it reaches, so
// the record is asked rather than the target named here a second time. An issue the move took
// out of the record stands where the caller last wrote it.
func (e *Engine) phaseNow(ctx context.Context, tx pgx.Tx, issue record.Issue) (phase.Phase, error) {
	moved, err := e.store.Issue(ctx, tx, issue.Key)
	if err != nil || moved == nil {
		return issue.Phase, err
	}
	return moved.Phase, nil
}

// backward applies a backward move (request_backward_move): the role running the issue's phase
// sends it back to an earlier phase, with its reason. It is refused BACKWARD_REFUSED, changing
// nothing, where the table's guard refuses it (backwardRefusal), and where the issue's pull
// request has merged, in whichever phase the issue stands: a merged change never moves back.
// GitHub reopens no merged pull request and its change is already on the base branch, so an
// earlier phase has no pull request left to carry new work; that work goes to an issue whose pull
// request is still open, which the architect decides.
func (e *Engine) backward(ctx context.Context, tx pgx.Tx, fact intake.BackwardMove) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	// The move is of one task's step (backwardScope), whatever the plan's count of tasks: the rest
	// of this handler reads the copy of the issue read for that task, which stands in its own phase,
	// and its walk, read once, for the refusal of a parent waiting on its children
	// (waitingRefusal) and for the table below.
	s, refusal, err := e.backwardScope(ctx, tx, *issue, fact)
	if err != nil || refusal != nil {
		return intake.Result{Refusal: refusal}, err
	}
	view, w := s.issue, s.walk
	issue = &view
	// A parent waiting on its children stands in no phase a move back acts on, so the move is
	// refused with the wait's own code before the table is read, which would only say that no
	// backward row serves the phase (dispatch://INFRA-3320 R11).
	if issue.Phase == phase.AwaitingChildren {
		return e.waitingRefusal(ctx, tx, *issue, w, actBackwardMove, fact.Requester)
	}
	// The table is the guard, and it reads three things: the move names a target, a backward row
	// of the issue's phase serves that target - anything but an earlier phase has none - and the
	// caller is the role running that phase. An empty target is read first, since the row lookup
	// takes it to match any row.
	//
	// The refusal says which of the three failed, because the three are different mistakes and a
	// sentence naming only the last had two readers of this file guess wrong on one day: a target
	// the table does not serve is the caller's own phase misread, while a requester mismatch is a
	// role acting on a phase that is not its own.
	//
	// The table is the one of the issue's walk, so a move back to a phase its task's line does not
	// hold is served by no row. The move reaches the one place of its task that runs as its target
	// before where the task stands in the issue's phase (backwardPlace); where the task stands at no
	// place of that phase, or no earlier place or more than one runs as the target, no row serves it.
	target, found, two := w.backwardPlace(issue.Phase, fact.To)
	served := false
	if found {
		_, served = w.row(issue.Phase, TriggerBackward, target, Snapshot{Phase: issue.Phase})
	}
	if why := backwardRefusal(*issue, w, fact, served, two); why != "" {
		return refused("BACKWARD_REFUSED", why), nil
	}
	// The merge of the task's own pull request refuses the move in every phase: in merging, which
	// the merged pull request has finished (PhaseFinished) and which the merge leaves for verifying
	// (closeMerged), and in an earlier phase whose pull request merged early, which the architect is
	// told of (merged). A merge into another issue's branch (record.PullRequest.MergedIntoIssueBase)
	// is no merge of the issue and refuses nothing.
	pr, err := e.scopePullRequestRow(ctx, tx, s)
	if err != nil {
		return intake.Result{}, err
	}
	if record.IssueMerged(pr) {
		return refused("BACKWARD_REFUSED", fmt.Sprintf("the %s's move of %s to %s changed nothing: its pull request has merged; a merged change never moves back",
			fact.Requester, issue.Key, fact.To)), nil
	}
	// The move posts its reason on the issue, so a reason Dispatch would refuse there is refused
	// here, before anything moves (backwardReasonRefusal).
	if code, why := backwardReasonRefusal(issue.Phase, fact.To, fact.Reason); code != "" {
		return refused(code, why), nil
	}
	lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree)
	if err != nil {
		return intake.Result{}, err
	}
	if lingers {
		return refusedLingering(*issue, fmt.Sprintf("the %s's backward move to %s", fact.Requester, fact.To)), nil
	}
	row, rowPlace, rowFound, err := e.stepRowOn(ctx, tx, *issue, w, fact.Requester)
	if err != nil {
		return intake.Result{}, err
	}
	// A phase worker's move is the decision of a turn on the task of the entry its claim serves
	// (PhaseEntry, which its route read). An entry raised since — the phase handed to the role
	// again after the work went back, while that turn still ran — is work that turn never saw, and
	// the move would send it back on a reason written about the work before it. So the move is
	// judged here, on the row this transaction reads, before anything is written, and refused
	// where the row stands on a later entry. The refusal is spent: each request of `phase/backward`
	// is a fact of its own id (api's requestFactID), so no later call is answered under the refused
	// one's.
	if fact.PhaseEntry != 0 && fact.PhaseEntry < row.Entry {
		return intake.Result{Refusal: staleBackwardMove(issue.Key, fact.Requester, issue.Phase, row.Entry, fact.PhaseEntry)}, nil
	}
	// A phase worker's move is its step's worker's decision: two claims of one issue can hold one
	// role (record.WorkerClaim), and the move names the claim that asked it (By). A claim that does
	// not work the step (stepWorkerOf, record.StepWorkerAt) works nothing the move would send back,
	// so its move is refused, unspent. A row that runs no step of the plan names no worker, and a
	// move that names no claim, from a route before the claim was carried, is judged by its role as
	// before.
	if fact.Requester != claim.RoleArchitect && fact.By != "" && row.StepTask != "" {
		worker, err := stepWorkerOf(*issue, w, fact.Requester, row, rowPlace, rowFound)
		if err != nil {
			return intake.Result{}, err
		}
		if fact.By != worker {
			return intake.Result{Refusal: refused("BACKWARD_REFUSED", fmt.Sprintf(
				"%s is a claim of the %s of %s, and %s works its step: only that claim's move sends the step back; this move changed nothing",
				fact.By, fact.Requester, issue.Key, worker)).Refusal, Unspent: true}, nil
		}
	}
	return intake.Result{}, e.transition(ctx, tx, s, TriggerBackward, target, row, pr, fact.Reason)
}

// staleBackwardMove is the 409 BACKWARD_REFUSED refusal of requester's move of issue back from p,
// made in a turn on entry served of its phase while its phases row stands on entry current: the
// phase was handed to the role again after that turn took its task, so the move is no answer for
// the work the current entry's task asks for, and it changed nothing. The worker does what a
// worker refused a completion of an entry behind does (intake.StaleEntry): it ends the turn, and
// the current entry's task, owed to its claim, comes by itself.
func staleBackwardMove(issue string, requester claim.Role, p phase.Phase, current, served int64) *intake.Refusal {
	return &intake.Refusal{Status: 409, Code: "BACKWARD_REFUSED", Message: fmt.Sprintf(
		"%s handed the %s phase %s again: this move back is of entry %d, which is %d behind the entry %d the phase is on, so it changed nothing. "+
			"End this turn without moving the issue. The task of the entry the phase is on is owed to this claim, and the daemon sends it by itself: judge that task's work at the head it names, and move the issue back in its turn if that work calls for it",
		issue, requester, p, served, current-served, current)}
}

// endChildrenFirst is what the refusals over children, sign_off's and close_root's while an issue
// beneath is still in the workflow (one that waits in verifying refuses close_root's alone) or a
// Dispatch child is open (acceptanceHolds), tell the architect to do: wait for its status write to
// be taken, end a child by that write (record.EndChildRule), and ask the person about a child that
// no move fits. hold is what the architect holds until the person answers.
func endChildrenFirst(hold string) string {
	return endChildWords + " When a child can neither finish nor take one of these moves, ask the person. Hold the " + hold + " until they answer."
}

// endChildWords is the sentence on a status the daemon has not taken yet, then the rules for
// ending a child (record.StatusNotTakenYet, record.EndChildRule), which the architect's refusals
// over children still in the workflow and the retro-held notice carry. endChildrenFirst puts it
// before its sentence on asking the person (sign_off's and close_root's refusals,
// acceptanceHolds); the architect's WAITING_ON_CHILDREN refusal (waitingRefusal) and
// retroHeldNotice end with it. The notices over open children end a child by childrenLeave
// instead.
const endChildWords = record.StatusNotTakenYet + " " + record.EndChildRule

// endRootWords is who ends a root whose merge moves nothing, a merge into another issue's branch
// (record.PullRequest.MergedIntoIssueBase): the end of the notice of that merge
// (otherIssueBaseReason) and of a carried root's task in merging (writeCarriedPhase).
const endRootWords = "A person closes the root issue. `close_root` refuses it once its phase has started."

// childrenLeave is what the awaiting-children notice (awaitingChildrenNotice) and the
// children-first notice (ChildrenFirstNotice) say of ending a child: a child of another project is
// not the architect's to release or end (otherProjectChild), and a released child and an
// unreleased one leave by the architect's own status write, by the rules for ending a child
// (record.EndChildRule).
const childrenLeave = otherProjectChild + " A child you released and a child you did not release leave by the same status write. " + record.EndChildRule

// otherProjectChild is what each text that tells a parent's architect to release and run each
// open Dispatch child says of a child of another project, which counts as an open child of the
// parent though no act of the parent's tree moves it: the children-first and the awaiting-children
// notices (childrenLeave), the sign-off's and the close's refusals over an open Dispatch child and
// the retro-held notice of a parent such a child holds (childrenAcceptedAfter, acceptanceHolds),
// the WAITING_ON_CHILDREN refusal (waitingRefusal), and the review-cap notice to the architect,
// not the cap's post on the issue (recordRound).
const otherProjectChild = "A child of another project is not yours to release or end: it runs as the top of a tree of its own, in its own project, " +
	"once it has the legion label, and its own architect or a person moves it."

// The three holds on an issue's acceptance (signOff) and on a root's close (closeRoot) after the
// work under it, by their refusal codes, in the order the daemon answers them when more than one
// holds (dispatch://INFRA-3320, R8).
const (
	signOffChildInWorkflow = "SIGNOFF_CHILD_IN_WORKFLOW"
	signOffRestingRoot     = "SIGNOFF_RESTING_ROOT_IN_WORKFLOW"
	signOffChildOpen       = "SIGNOFF_CHILD_OPEN"
)

// acceptanceHold is the first of the three holds that holds an issue's acceptance or its close
// (acceptanceHeld): its refusal code, "" for none, and the issues it names, each as the refusal
// names it.
type acceptanceHold struct {
	code  string
	names string
}

// The words each hold acceptanceHeld answers names its issues with: the clause every text that
// names the issues of a hold reads before them (holdTexts.holding, and its refusals).
const (
	beneathHolding   = "these issues beneath it are still in the workflow"
	restingHolding   = "these roots that rest on its approval are still in the workflow"
	openChildHolding = "these Dispatch children of it are open"
)

// holding is what holds the issue h holds, in the words the refusals of h use, followed by each
// issue h names: "these issues beneath it are still in the workflow: LEGION-209". The retro-held
// notice (retroHeldNotice), the refusal of a release of that hold and the reason beside a todo
// set back on a held root (heldParentWait) read it.
func (h acceptanceHold) holding() string {
	return acceptanceHolds[h.code].holding + ": " + h.names
}

// The sentences that more than one text of the holds acceptanceHeld answers says
// (acceptanceHolds): beneathAccepted, what a parent with issues beneath it is accepted after;
// restingAfter, a format of the issue's key, the start of why a resting root holds the issue,
// which restingAcceptedAfter (the sign-off's refusal and the retro-held notice) and the close's
// refusal end each in its own words; restingTreeMover, who moves a resting root; and
// childrenAcceptedAfter and ownTreeChildMover, what the sign-off's refusal over an open Dispatch
// child and the retro-held notice of a parent such a child holds tell the owner.
const (
	beneathAccepted       = "A parent is accepted only once no issue beneath it is still in the workflow and not in verifying"
	restingAfter          = "The design-gate step of each rests on an approval of %[1]s, so %[1]s"
	restingTreeMover      = "Each is a tree of its own: its own architect, or a person, moves it."
	restingAcceptedAfter  = restingAfter + " is accepted after them. " + restingTreeMover
	childrenAcceptedAfter = "A parent is accepted after its children, a child that runs as a tree of its own included: run each one to done, releasing one that was never released. " + otherProjectChild
	ownTreeChildMover     = "A child that runs as a tree of its own is moved by its own architect or a person."
)

// architectAct is an act a hold on an issue refuses, named as the request that makes it names it:
// the sign-off (signOff) and the close of a root (closeRoot), which an acceptance hold refuses
// (acceptanceHold.refusal), and the move back (backward, an architect's or a worker's) and the
// owner's stop of a task (taskStopped), which a parent's wait on its children refuses with the
// sign-off (waitingRefusal).
type architectAct string

const (
	actSignOff      architectAct = "sign_off"
	actCloseRoot    architectAct = "close_root"
	actBackwardMove architectAct = "request_backward_move"
	actStopTask     architectAct = "stop_task"
)

// holdTexts is what one hold acceptanceHeld answers says wherever it is named. holding is the
// clause every text that names the hold's issues reads before them (acceptanceHold.holding).
// refusals is the refusal text of each act the hold refuses (acceptanceHold.refusal): a format of
// the issue's key (%[1]s) and the names the hold carries (%[2]s), and a sign-off's of the step a
// held acceptance goes back to (%[3]s, heldAcceptanceBack); the two holds over children end with
// endChildrenFirst's words, which carry no formatting verb. retro is what the retro-held notice of
// a parent the hold holds before its retro tells the owner to do about its issues
// (retroHeldNotice), a format of the parent's key (%[1]s) that the notice's own format carries,
// and childRules says that notice ends with the rules for ending a child (endChildWords).
type holdTexts struct {
	holding    string
	refusals   map[architectAct]string
	retro      string
	childRules bool
}

// acceptanceHolds is the texts of each hold acceptanceHeld answers, by its code: the one place a
// hold's words are written, which its refusals (acceptanceHold.refusal), the words naming what
// holds a parent before its retro (acceptanceHold.holding) and that parent's retro-held notice
// (retroHeldNotice) all read. So a hold added to acceptanceHeld is written here for each of them,
// which TestEveryAcceptanceHoldRefusesBothActs holds every entry to, and one the table misses for
// an act still refuses that act (acceptanceHold.refusal).
var acceptanceHolds = map[string]holdTexts{
	signOffChildInWorkflow: {
		holding: beneathHolding,
		refusals: map[architectAct]string{
			actSignOff:   "%[1]s is not accepted while " + beneathHolding + ": %[2]s. " + beneathAccepted + ", on a head that need not carry its children's merges, once each check a role runs has a pass at that head whose observed line names a base commit that carries every needed child's merge. Run each one to done: unless the pull request of %[1]s has merged, the next admission pass moves it to awaiting_children, and once no child under it is open it goes back by itself to the start it held%[3]s; otherwise sign off again. " + endChildrenFirst("acceptance"),
			actCloseRoot: "%[1]s is not closed while " + beneathHolding + ": %[2]s. Closing it would linger the tree and stop them mid-turn. Close the tree again when each of them has left the workflow. " + endChildrenFirst("close"),
		},
		retro:      beneathAccepted + ". Run each one to done, or end it.",
		childRules: true,
	},
	signOffRestingRoot: {
		holding: restingHolding,
		refusals: map[architectAct]string{
			actSignOff:   "%[1]s is not accepted while " + restingHolding + ": %[2]s. " + restingAcceptedAfter + " Sign off again once each one is done or out of the workflow",
			actCloseRoot: "%[1]s is not closed while " + restingHolding + ": %[2]s. " + restingAfter + " closes after them. " + restingTreeMover + " Close the tree again once each one is done or out of the workflow",
		},
		retro: restingAcceptedAfter,
	},
	signOffChildOpen: {
		holding: openChildHolding,
		refusals: map[architectAct]string{
			actSignOff:   "%[1]s is not accepted while " + openChildHolding + ": %[2]s. " + childrenAcceptedAfter + " Unless the pull request of %[1]s has merged, the next admission pass moves it to awaiting_children, and once no child under it is open it goes back by itself to the start it held%[3]s; otherwise sign off again. " + ownTreeChildMover + " " + endChildrenFirst("acceptance"),
			actCloseRoot: "%[1]s is not closed while " + openChildHolding + ": %[2]s. A parent closes after its children, and a child that was never released holds the close until it is done or in icebox: close the tree again once none of them is open. " + otherProjectChild + " " + ownTreeChildMover + " " + endChildrenFirst("close"),
		},
		retro:      childrenAcceptedAfter + " " + ownTreeChildMover,
		childRules: true,
	},
}

// refusal is the refusal of act on the issue key that h makes, and false where h holds nothing:
// the hold's own code with that act's text (acceptanceHolds), back being the words of the step a
// held acceptance of key goes back to (heldAcceptanceBack), which only a sign-off's text reads.
// A hold the table names no text of for act refuses it all the same, with its code and the issues
// it names, so no hold lets a sign-off or a close through for want of its words.
func (h acceptanceHold) refusal(act architectAct, key, back string) (intake.Result, bool) {
	if h.code == "" {
		return intake.Result{}, false
	}
	text, ok := acceptanceHolds[h.code].refusals[act]
	if !ok {
		return refused(h.code, fmt.Sprintf("%s is held by %s, which names %s, so this %s changed nothing", key, h.code, h.names, act)), true
	}
	return refused(h.code, fmt.Sprintf(text, key, h.names, back)), true
}

// heldAcceptanceBack is the words a sign-off's refusal over children adds to the start a parent
// held in accepting goes back to once no child under it is open: the first step of w, the walk of
// its run, after the implementer's (record.ReturnStep), so ", a held acceptance as testing" on
// today's line, and nothing on a walk with no step between the implementer's and the owner's
// acceptance, where it goes back to accepting, the start it held.
func heldAcceptanceBack(w Walk) string {
	if back := record.ReturnStep(w.steps(), phase.Accepting); back != phase.Accepting {
		return ", a held acceptance as " + string(back)
	}
	return ""
}

// acceptanceHeld reads the three holds on issue's acceptance and on its close, in R8's order, and
// answers the first that holds; each later one is read only when the one before it holds nothing.
// First, an issue beneath it in its own tree whose work has still to happen (record.WorkBeneath,
// SIGNOFF_CHILD_IN_WORKFLOW): a child in verifying has merged its work and holds no acceptance
// (D10), though close_root, which ends the tree, refuses on it first (OpenBeneath). Then a root
// of any tree whose design-gate step rests on its approval and is still in the workflow
// (record.RestingRoots, SIGNOFF_RESTING_ROOT_IN_WORKFLOW): the checks
// of the issues under an ancestor prove its requirements together, so it is accepted only after
// them. Then a Dispatch child of it that is still open, one that runs as a tree of its own included
// (childrenOpen, SIGNOFF_CHILD_OPEN). A root that rests on the issue's approval and is a Dispatch
// child of it is named by the second, as it holds there first. It is the one statement of the
// rule for the sign-off (signOff), the close of a root (closeRoot), and the retro of a parent that
// no sign-off accepts, which it holds (retroHeld) and releases (StartHeldRetro).
func (e *Engine) acceptanceHeld(ctx context.Context, tx pgx.Tx, issue record.Issue) (acceptanceHold, error) {
	members, err := e.treeMembers(ctx, tx, issue)
	if err != nil {
		return acceptanceHold{}, err
	}
	return e.acceptanceHeldOver(ctx, tx, issue, members)
}

// acceptanceHeldOver is acceptanceHeld over the members of issue's tree its caller already read
// (treeMembers), so a caller that reads them for a rule of its own, as closeRootRefusal does for
// the issues beneath a root (record.OpenBeneath), reads the tree once.
func (e *Engine) acceptanceHeldOver(ctx context.Context, tx pgx.Tx, issue record.Issue, members []record.Issue) (acceptanceHold, error) {
	if open := record.WorkBeneath(issue, members); len(open) > 0 {
		return acceptanceHold{code: signOffChildInWorkflow, names: strings.Join(open, ", ")}, nil
	}
	resting, err := record.RestingRoots(ctx, tx, e.store, issue.Key)
	if err != nil {
		return acceptanceHold{}, err
	}
	if len(resting) > 0 {
		return acceptanceHold{code: signOffRestingRoot, names: restingNames(resting)}, nil
	}
	children, err := e.childrenOpen(ctx, tx, issue, members)
	if err != nil || len(children) == 0 {
		return acceptanceHold{}, err
	}
	return acceptanceHold{code: signOffChildOpen, names: openChildNames(children)}, nil
}

// childrenOpen is each Dispatch child of issue that is still open (record.ChildOpen), with the
// status Dispatch shows it in, whether the daemon released it, and the issue above it its own
// blocked_by link names, in key order: what the daemon's mirror of Dispatch's issues shows under
// issue (Store.DispatchChildren), judged with the daemon's own record of each child, so a child
// that runs as a tree of its own is open while it is in the workflow there, and a child filed and
// never released is open until it is closed or in icebox. The judgement is the admission pass's
// own of every started parent (record.OpenChildWaits), which leaves out a child of issue's own
// tree that the daemon itself holds at admitted under an accepted ancestor, as OpenBeneath leaves
// it out: otherwise the sign-off's hold would wait on a child that the daemon's own hold keeps
// from starting while that ancestor stands in retro or merging (record.HeldUnderAccepted,
// record.AcceptedPhase). members is issue's tree where the caller has read it already
// (acceptanceHeld), and nil for one to read it only when Dispatch shows a child under issue at
// all, which is what the guard on every phase start reads (childrenHolding).
func (e *Engine) childrenOpen(ctx context.Context, tx pgx.Tx, issue record.Issue, members []record.Issue) ([]record.OpenChild, error) {
	mirrored, err := e.store.DispatchChildren(ctx, tx, []string{issue.Key})
	if err != nil {
		return nil, err
	}
	rows := mirrored[issue.Key]
	if len(rows) == 0 {
		return nil, nil
	}
	if members == nil {
		if members, err = e.treeMembers(ctx, tx, issue); err != nil {
			return nil, err
		}
	}
	waits, err := record.OpenChildWaits(ctx, tx, e.store, e.cfg.Project, members, map[string][]record.DispatchIssueRow{issue.Key: rows}, nil)
	return waits[issue.Key].Open, err
}

// signOff is the architect's acceptance of the step before it: it moves the issue from accepting
// to the task's next step, or to merging, with the retro beside it, where the acceptance is the task's last step (the default
// steps), and starts that step's role told the report of the step the owner accepted: the handoff
// on the phases row of the role of the step before accepting, with the pull request. An issue with
// no plan rows walks today's line, where that step is the review, so its retro is told the
// review's handoff, as the approval told it before acceptance existed. Outside accepting it
// changes nothing and says so.
//
// It is refused while any issue beneath the one being accepted whose work has still to happen is
// in the workflow (record.WorkBeneath, through acceptanceHeld), with SIGNOFF_CHILD_IN_WORKFLOW
// naming them, since a parent is accepted only once the work of every issue beneath it has
// happened (dispatch://INFRA-980): a child that waits in verifying has merged its work and holds
// no sign-off (D10), though the issue's own close waits for it. It is accepted on a head
// that need not carry its children's merges, once each check a role runs has a pass at that head
// whose observed line names a base commit that carries every needed child's merge, and no base
// carries that merge before the child merges: accepted first, the parent would reach retro and the
// merge with no check of it run on its children's work, which is what dispatch://INFRA-980
// forbids. The acceptance was held this way once before (dispatch://INFRA-229) and the hold was
// taken off because a parent's approved pull request then waited outside the merge queue and went
// stale against its base. Now no phase of a parent starts while an open child stands under it, and
// the admission pass that sees one moves a parent in accepting to awaiting_children, where it holds
// no slot and from which it comes back as the first step of its walk after the implementer's,
// testing on today's line, whose round runs on its head merged with the base's tip once that tip
// carries the children's merges (dispatch://INFRA-3320 R9, R12). So the refusal is the backstop
// for a sign-off that comes before that pass, and the hold itself for a parent whose pull request
// has merged, which the wait leaves where it stands.
//
// Past that, it is refused while a root whose step rests on the issue's approval is still in the
// workflow (SIGNOFF_RESTING_ROOT_IN_WORKFLOW), and then while a Dispatch child of the issue is open
// (SIGNOFF_CHILD_OPEN), each naming what holds it, in that order (acceptanceHeld,
// dispatch://INFRA-3320 R8): the issue's requirements are proved by the checks of the issues under
// it together, so it is accepted after them, before the admission pass that would move it. A
// parent that the wait has already moved stands in awaiting_children, no phase that sign_off acts
// on, and is refused with the wait's own code, naming its open children (waitingRefusal, R11).
// The judgement is SignOffRefusal's, which the sign_off route asks first in a read-only
// transaction of its own, before it writes anything in Dispatch.
//
// The wait is the issue's own and is read first, before any task: a parent in awaiting_children is
// refused with the wait's code whatever its tasks stand at. Then an issue no task of which stands
// at accepting is refused SIGNOFF_OUTSIDE_ACCEPTING, naming the issue's phase; a run with no plan
// rows stands at accepting only in that phase (actScope). The sign-off is of the task it names or
// the one task at accepting, read on the copy of the issue read for it, whatever the plan's count
// of tasks; a call naming no task while two or more stand there is refused TASK_REQUIRED, and one
// naming a task not at accepting, or any task of a run with no plan rows, is refused
// TASK_NOT_AT_PHASE, each changing nothing.
func (e *Engine) signOff(ctx context.Context, tx pgx.Tx, fact intake.SignOff) (intake.Result, error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return intake.Result{}, err
	}
	s, refusal, err := e.signOffRefusal(ctx, tx, *issue, fact.Task)
	if err != nil || refusal != nil {
		return intake.Result{Refusal: refusal}, err
	}
	view, w := s.issue, s.walk
	issue = &view
	accepted, err := acceptedRoleOn(*issue, w)
	if err != nil {
		return intake.Result{}, err
	}
	report, err := e.phaseRowOn(ctx, tx, *issue, w, accepted)
	if err != nil {
		return intake.Result{}, err
	}
	pr, err := e.scopePullRequestRow(ctx, tx, s)
	if err != nil {
		return intake.Result{}, err
	}
	// A sign-off that accepts the issue is taken, so the acceptance its route sent is recorded: the
	// set-back of retro the route queued before its write, and any session's set-back of a retro,
	// which the acceptance now stands for, are dropped in this transaction (the API's queueSetBack),
	// so no release, an earlier one after a rollback included, writes them. A sign-off its plan moves
	// to a later step accepts nothing and keeps them: a session's retro is still set back.
	if signOffAccepts(*issue, w, pr) {
		if err := e.store.DropSetBacksOver(ctx, tx, issue.Key, PhaseStatus(phase.Retro)); err != nil {
			return intake.Result{}, err
		}
	}
	// The move into merging this sign-off owes takes the obligation (followsSignOff), wherever it
	// comes: the next move, one past later steps, or a held parent's release.
	place, _ := w.PlaceOf(phase.Accepting)
	if err := e.store.MarkSignedOff(ctx, tx, issue.Key, place.StepPlace(w.Task), issue.Generation); err != nil {
		return intake.Result{}, err
	}
	return intake.Result{}, e.transition(ctx, tx, s, TriggerSignOff, record.TaskPlace{}, report, pr, "")
}

// acceptedRoleOn is the role of the step the owner's acceptance of issue accepts on w, the walk of
// its run: the step before the acceptance's place on the task of w, by place and never by type, so
// the step after the sign-off reads the report the owner read. An issue with no plan rows walks
// today's line on today's steps (todaysWalk), where the review stands before accepting.
func acceptedRoleOn(issue record.Issue, w Walk) (claim.Role, error) {
	place, ok := w.PlaceOf(phase.Accepting)
	if !ok || place.Position < 2 {
		return "", fmt.Errorf("sign off %s: task %s of its line %v has no step before its acceptance", issue.Key, w.Task, w.Line)
	}
	return claim.Role(w.Steps[place.Position-2].Role), nil
}

// oweSlot records the approval with a request for admission to account for its slot in this
// fact. It updates the issue too, so a start written before admission sees the binding.
func (e *Engine) oweSlot(ctx context.Context, tx pgx.Tx, issue *record.Issue, binding record.SlotBinding) error {
	binding.Owed = true
	if err := e.store.BindSlot(ctx, tx, issue.Key, binding); err != nil {
		return err
	}
	issue.SlotBinding = &binding
	noteSlotOwed(ctx)
	return nil
}

// SignOffRefusal is the refusal the architect's sign_off fact meets as the daemon records its
// issue now, nil where the sign-off is taken: the fences every architect's request meets
// (requestRefusal: the tree's architect, the generation and the run of accepting the route read),
// then every hold of signOff, read and never written, so the sign_off route judges a sign-off in a
// read-only transaction before it writes anything in Dispatch, and the fact judges it again in its
// own. It reads the task the fact names, or the one task at accepting (signOffRefusal), and judges
// the sign-off on that task's copy, walk and pull-request row (scopePullRequestRow), as signOff
// moves it. accepts says whether the sign-off accepts the issue (signOffAccepts): only such a
// sign-off writes retro in Dispatch ahead of its fact, and one its plan moves to a later step writes
// nothing ahead, since its transition's status row writes that step's status. An issue the daemon
// does not record is refused nothing and answers accepts, for the fact's handler to decide.
func (e *Engine) SignOffRefusal(ctx context.Context, tx pgx.Tx, fact intake.SignOff) (refusal *intake.Refusal, accepts bool, err error) {
	issue, err := e.store.Issue(ctx, tx, fact.Issue)
	if err != nil || issue == nil {
		return nil, err == nil, err
	}
	if refusal, err := e.requestRefusal(ctx, tx, fact); err != nil || refusal != nil {
		return refusal, false, err
	}
	s, refusal, err := e.signOffRefusal(ctx, tx, *issue, fact.Task)
	if err != nil || refusal != nil {
		return refusal, false, err
	}
	pr, err := e.scopePullRequestRow(ctx, tx, s)
	if err != nil {
		return nil, false, err
	}
	return nil, signOffAccepts(s.issue, s.walk, pr), nil
}

// signOffAccepts says whether the sign-off of issue, the copy read for the task the sign-off
// accepts, moves it into a phase that shows retro, the acceptance's status (PhaseStatus), by the
// row of w, that task's walk, that transition takes, read with the snapshot transition reads it
// with (transitionSnapshot) and pr, that task's pull-request row the caller read
// (scopePullRequestRow). A plan can put the owner's acceptance before a tester's or a reviewer's
// step (plan's validate), and the sign-off then moves the issue to that step, which the daemon
// records as no acceptance.
func signOffAccepts(issue record.Issue, w Walk, pr *record.PullRequest) bool {
	row, ok := w.row(issue.Phase, TriggerSignOff, record.TaskPlace{}, transitionSnapshot(issue, pr))
	return ok && PhaseStatus(row.To) == PhaseStatus(phase.Retro)
}

// transitionSnapshot is the snapshot a transition of issue, a task's copy, looks its walk's row up
// with, pr that task's pull-request row: the one builder transition and signOffAccepts share, so
// the judgement of whether a sign-off accepts reads the row the transition takes. transition adds
// to it whether the close waits (Snapshot.CloseWaits) for a merge alone, which no sign-off's row
// reads.
func transitionSnapshot(issue record.Issue, pr *record.PullRequest) Snapshot {
	return Snapshot{Phase: issue.Phase, HasOpenOrMergedPR: record.LetsImplementationMove(pr)}
}

// signOffRefusal is SignOffRefusal of issue as the caller read it, and, where it refuses nothing,
// the scope of the task the sign-off accepts: task, the one the fact names, or, where it names
// none, the one task that stands at accepting (actScope, which refuses TASK_REQUIRED where two or
// more do, and TASK_NOT_AT_PHASE for a named task elsewhere or any task of a run with no plan
// rows), whose copy the holds are read on. The wait's refusal reads the walk of the task the issue
// stands in (standingScope).
func (e *Engine) signOffRefusal(ctx context.Context, tx pgx.Tx, issue record.Issue, task string) (TaskScope, *intake.Refusal, error) {
	if issue.Phase == phase.AwaitingChildren {
		waiting, err := e.standingScope(ctx, tx, issue)
		if err != nil {
			return TaskScope{}, nil, err
		}
		result, err := e.waitingRefusal(ctx, tx, issue, waiting.walk, actSignOff, claim.RoleArchitect)
		return TaskScope{}, result.Refusal, err
	}
	s, ok, refusal, err := e.actScope(ctx, tx, issue, task, phase.Accepting)
	if err != nil || refusal != nil {
		return TaskScope{}, refusal, err
	}
	if !ok {
		return TaskScope{}, refused("SIGNOFF_OUTSIDE_ACCEPTING", fmt.Sprintf("%s is in phase %s, not accepting; this sign-off changed nothing", issue.Key, issue.Phase)).Refusal, nil
	}
	held, err := e.acceptanceHeld(ctx, tx, s.issue)
	if err != nil {
		return TaskScope{}, nil, err
	}
	if held.code != "" {
		refusal, _ := held.refusal(actSignOff, s.issue.Key, heldAcceptanceBack(s.walk))
		return TaskScope{}, refusal.Refusal, nil
	}
	return s, nil, nil
}

// followsSignOff takes what the task's move into to finds of the owner's sign-off
// (record.Store.TakeSignOff): only the first move into merging at the generation of the latest
// sign-off takes it, and the take is undone with the move's transaction.
func (e *Engine) followsSignOff(ctx context.Context, tx pgx.Tx, s TaskScope, to phase.Phase) (record.SignOffTaken, error) {
	if to != phase.Merging {
		return record.SignOffTaken{}, nil
	}
	place, ok := s.walk.PlaceOf(phase.Accepting)
	if !ok {
		return record.SignOffTaken{}, nil
	}
	return e.store.TakeSignOff(ctx, tx, s.issue.Key, place.StepPlace(s.walk.Task), s.issue.Generation)
}

// UnprovedStartLine is the line of a merger's start that carries no sign-off mark because the
// backfill could prove neither that an earlier release's sign-off was owed nor that it was used.
// The line does not say which queue the launch waits in: a waiting message or a charged death
// still puts it first (supervise's WakeQueue).
const UnprovedStartLine = "workflow: the merger's start has no proved sign-off priority: the records prove neither that an earlier release's sign-off is owed nor that a move into merging used it"

// logUnprovedStart names, once its move has committed, the merger's start of s that carries no
// sign-off mark for an unproved sign-off (record.SignOffTaken.Unproved): the issue, its generation,
// the merger's claim, the reason and the count of such starts since this engine was built. The
// take cleared the sign-off with the move, so no later move names it again.
func (e *Engine) logUnprovedStart(ctx context.Context, s TaskScope, reason string) error {
	merger, err := stepClaim(s.issue, s.issue.Key, claim.RoleMerger)
	if err != nil {
		return err
	}
	issue, generation := s.issue.Key, s.issue.Generation
	store.OnCommit(ctx, func() {
		e.log.Warn(UnprovedStartLine, "issue", issue, "generation", generation, "claim", string(merger), "reason", reason,
			"sinceBoot", e.unprovedStarts.Add(1))
	})
	return nil
}

func (e *Engine) transition(ctx context.Context, tx pgx.Tx, s TaskScope, trigger TriggerKind, target record.TaskPlace, handoff record.PhaseRow, pr *record.PullRequest, reason string) error {
	// The row comes from the table of the task's walk: the line of its plan's task, or today's
	// line for a run with no plan rows (Walk). issue and w are s's copy and walk, read again from s
	// after the move writes s below.
	issue, w := s.issue, s.walk
	// ended is the role whose step this move ends, read once on s's copy before the move: the role
	// the step at the task's place names (Walk.endingRole), so a step of the task is never read as
	// another task's step at the same phase.
	ended := w.endingRole(issue.Phase)
	snapshot := transitionSnapshot(issue, pr)
	// The merge's two rows are chosen by whether the close waits (closeWait): the predicate is read
	// as at an entry into verifying now, so no read made before the merge counts, and a merge alone
	// closes nothing (D4, "A merge is not sufficient by itself").
	if trigger == TriggerPullRequestMerged {
		view, err := e.closeWaitFrom(ctx, tx, issue, e.now())
		if err != nil {
			return err
		}
		snapshot.CloseWaits = !view.wait.Done()
	}
	row, ok := w.row(issue.Phase, trigger, target, snapshot)
	// A failed step of a task with plan rows that names no step to return to returns its work to
	// the step its plan reads, or its task stops where no step before it can take the work
	// (returnOf). A step with no step before it has no row of its fail at all, and stops the same
	// way (returnsUnnamed).
	if !ok && !w.returnsUnnamed(issue, trigger, target) {
		return nil
	}
	if lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree); err != nil || lingers {
		return err
	}
	row, stops, err := w.returnOf(issue, trigger, target, row, snapshot)
	if err != nil {
		return err
	}
	if stops {
		return e.stopUnreturned(ctx, tx, s, endOfTransition(w, trigger, record.PlacedAt(issue), stepSite{}, handoff))
	}
	// A move back out of merging into the task's steps, including one that stops the task at a step
	// of a role the deployment no longer defines (stopLostRole), ends the open retro beside the merge
	// of its run stopped, as a return (endRetroAtReturn), since the merger sent the work back.
	movedBack := w.MovesBack(row)
	if issue.Phase == phase.Merging && movedBack {
		if err := e.endRetroAtReturn(ctx, tx, issue); err != nil {
			return err
		}
	}
	// A move into the step of a role the deployment no longer defines starts no role: the task
	// stops where it stands, naming the step (stopLostRole), and the step it stood at ends as the
	// move would have ended it. A move to done moves into no step: the last step of a line with no
	// merge stays the task's place (Row.ToPlace), and nothing starts there.
	if lost, ok := w.lostAt(row.ToPlace, e.cfg.Deployment); ok && row.To != phase.Done {
		return e.stopLostRole(ctx, tx, s, lost, endOfTransition(w, trigger, record.PlacedAt(issue), stepSite{}, handoff))
	}
	if trigger == TriggerReviewApproved && pr != nil && handoff.Decision != nil && e.cfg.SlotRule.OrMain().BindsPastReview {
		binding := record.SlotBinding{Tree: issue.Tree, Generation: issue.Generation, Task: w.Task,
			PullRequest: pr.Number, ReviewEntry: handoff.Entry, Head: handoff.Decision.Head, ApprovedAt: e.now()}
		if err := e.oweSlot(ctx, tx, &s.issue, binding); err != nil {
			return err
		}
		issue = s.issue
	}
	// Two counters move here, and they count different things. Every move back to an earlier phase
	// counts the task a pass: the tester's fail, a review's request for changes and a worker's
	// backward move. The pass tells each pass through a phase from the last
	// (api/handoff.go): a move that counted none would give a completion reporting the last pass's
	// carrying commit that pass's key, answered as already received instead of refused as a handoff
	// not written anew. The move's two phases go with the pass, because the move is counted under
	// its own pair and a hook of the deployment stands on that pair (recordPass,
	// fireWorkBackHooks), so a hook sees every way the work goes back and not the review's alone.
	// The round is the review's alone — it counts the review rounds review_round_cap bounds, so
	// only a review that requested changes moves it, and a send-back for anything else leaves it
	// where it stands. An open, unwithdrawn merge request at the current head excuses both the
	// cap's round and the pair's move (recordRound, recordPass), but not the task's pass. The
	// counters live on the walk's plan task, or on the implementer's phase row without a plan
	// (record.Store.ReturnCounts).
	//
	// The same reading goes onto the entry the start below raises, in this transaction, because
	// it is the one thing the entry fence cannot read from anywhere else: a phase re-entered by a
	// move back asks for its work to be done again, and the completion of the entry before it
	// does not answer for that however its commit reads (record.PhaseRow.EntryMovedBack,
	// intake.EntryFence, which the completion route and the workflow's handoff both judge). It is
	// read above (movedBack), where a move back out of merging also ends the retro beside the
	// merge, and not below, because issue.Phase is moved onto row.To a few lines down, which would
	// leave the start comparing a phase with itself; the start is handed it with the phase the
	// move left (enter). A move back is one by the order of the walk's task (Walk.MovesBack),
	// its places for an issue with plan rows, so a task in another order than today's counts its
	// own moves back, a move from one step that runs as step back to another counts as one, and an
	// issue with no plan rows counts by today's line.
	//
	// A parent with an open Dispatch child starts no phase of planning through accepting
	// (dispatch://INFRA-3320 R9): the guard reads its open children after the row is chosen
	// (childrenHolding), and where one holds the start the parent moves to awaiting_children in
	// its place (holdForChildren), whatever its tree's design gate reads. It is read before the
	// counts because the counts run as they run today and say that the parent waits (R10): a move
	// back still counts its pass and its pair, but no hook of the deployment fires while no role
	// of the parent has a phase (recordPass), and a request for changes still counts its round,
	// whose cap message says the parent waits on its children rather than that its worker
	// started (recordRound).
	open, err := e.childrenHolding(ctx, tx, issue, row.To, pr)
	if err != nil {
		return err
	}
	// A move back out of the retro or the merge is a return for a cause that stays, and it carries
	// each open defect reported in this generation (carryReturn), which the start task of the phase
	// it reaches names: the returned work takes them, and this generation's merge ends them (D7).
	var carried []record.Defect
	if movedBack {
		if err := e.recordPass(ctx, tx, s, issue.Phase, row.To, pr, len(open) > 0); err != nil {
			return err
		}
		if record.AcceptedPhase(record.StandsAt(issue)) {
			if carried, err = e.carryReturn(ctx, tx, issue); err != nil {
				return err
			}
		}
	}
	if trigger == TriggerReviewRejected {
		if err := e.recordRound(ctx, tx, issue, w, pr, open); err != nil {
			return err
		}
	}
	// A parent the guard holds moves into awaiting_children in place of the start of row.To, on
	// the walk the row came from: the move names the end of the step the issue stood in as the move
	// would have, a tester's pass as passed and a fail as failed, since the parent's wait in
	// awaiting_children is what follows the step, not how it ended (holdForChildren).
	if len(open) > 0 {
		return e.holdForChildren(ctx, tx, s, trigger, row.To, row.ToPlace, handoff, pr, reason, open, ended)
	}
	// A parent whose last step is not the owner's acceptance moves into its retro by that step's
	// pass or by a move back out of merging, or into merging by that pass on the line of the retro
	// beside the merge (Walk.afterSteps), and while any of the three holds on its acceptance holds
	// it — an issue beneath it whose work has still to happen (record.WorkBeneath), a root that
	// rests on its approval still in the workflow, an open Dispatch child of it — Legion holds it
	// before its retro, and its merge on that line, instead (retroHeld, holdBeforeRetro).
	held, err := e.retroHeld(ctx, tx, issue, w, row.To)
	if err != nil {
		return err
	}
	if held.code != "" {
		return e.holdBeforeRetro(ctx, tx, s, trigger, row.To, row.ToPlace, handoff, pr, reason, held, ended)
	}
	// A merge whose close waits stands the issue in verifying, where no role works and nothing
	// starts (enterVerifying). Only the task that merges walks the merge (plan.Line), so s is that
	// task, done at its merge, the row's own place (Row.ToPlace).
	if row.To == phase.Verifying {
		return e.enterVerifying(ctx, tx, s, trigger, row.ToPlace, handoff, pr)
	}
	from, written, err := e.arrive(ctx, tx, &s, trigger, row.To, row.ToPlace, nil, handoff, pr, reason)
	if err != nil {
		return err
	}
	issue, w = s.issue, s.walk
	// The move out of admitted is where the run's work starts, and so where the plan it carries
	// out is written (WritePlan): the run's plan node, the plan whose first step is the start below.
	// The node, the move's write and the start each read w, the walk this transition read once.
	if trigger == TriggerGateOpened {
		if err := e.writePlanOn(ctx, tx, issue, w); err != nil {
			return err
		}
	}
	// No transition stops a worker: the role whose phase this ends keeps its process, claim and
	// session until its issue closes (leave), and its phase entry ends here, not its process. The
	// workspace passes to the next role at the completion this move records, which the worker reports
	// once its handoff is committed and pushed, so the next role's start may run while that worker's
	// turn is still finishing (the issue's lifecycle lane runs its supervise rows one at a time,
	// oldest due first, and a start waits for no turn to end). From then on
	// the finished role answers questions read-only: a completion it reports is refused, since it no
	// longer works the issue's phase (handoff), and a task queued for a phase the issue has left is
	// dropped rather than sent (supervise.Deps's PhaseHolds). A move between two phases of one role -
	// retro back to implementing on the implementer's own backward move - hands the running worker
	// the new phase's task once its turn is over, as any start of a working claim does. A move no
	// completion records - the review App's decision on a round the reviewer had not completed -
	// starts the next role the same way: that role keeps its turn, its jobs, its process and its
	// session, and the start waits for none of them.
	//
	// The rest of the move is the part a move into a phase shares with the release of a parent held
	// before its retro (startMove): the end of the waits on an issue the move accepts, the clear of
	// the starting role's handoff, the start of the phase's step, the retro beside the merge, the
	// news, the move's notice, which the release has none of, the merge forward and the take of a
	// merge already made.
	//
	// starting is the role the move starts and whose handoff startMove clears, read after arrive, on
	// the walk moveTask moved: the role the step at the task's new place names (Walk.endingRole, the
	// role whose step a later move of the task out of that phase ends), so a step of the task is
	// never read as another task's step at the same phase, as startAgent reads the role whose token
	// it names. A move of the table can enter a step of a role the deployment defines (phase.Step),
	// which phase.RoleFor names no role for, so only the moved task's step names its role; the
	// release of a held parent enters only the retro or the merge, and reads its role by phase
	// (StartHeldRetro). Where the step's agent does a step of another task, the step waits for it
	// (waitForAgent) and keeps this start whole: the report of the step that ended and the pull
	// request, the move's reason, and its mark of a move back with the phase it left, which the
	// start after the wait tells and raises in its turn. The gate's opening of a next change starts
	// its first phase, whose task names each reason the change carries, whatever its kind
	// (carriedByChange, D7), and a move back out of the retro or the merge names the defects it
	// carries (withCarried).
	starting := w.endingRole(issue.Phase)
	changing, err := e.carriedByChange(ctx, tx, trigger, issue)
	if err != nil {
		return err
	}
	if err := e.startMove(ctx, tx, s, pr, moveStart{into: row.To, role: starting,
		start: record.WaitedStart{StartReport: startReport(issue, handoff, pr),
			StartReason: withChangeReasons(withCarried(reason, carried), changing), StepWaitFrom: from, StartMovedBack: movedBack},
		notice: noticeFor(trigger, issue, from, row.To, handoff, reason, ended)}); err != nil {
		return err
	}
	// The issue leaves the workflow where its tasks put it in done (putScope): the move of the
	// one task of an issue to done, and of the last task of a plan of several, whose others are
	// each done. A task that does not merge is done at its last step while another task waits or
	// runs, and the issue goes on: each task whose needs that move made done starts, on the plan the
	// move's write read (startReady). The merge's move to done, where the close waits for nothing,
	// is the first: the task that merges is the last task of its plan to be done. A merge already
	// made enters merging, never done, so the move that takes it (startMove, closeMerged) is the end
	// of its move.
	if written.Phase == phase.Done {
		return e.leave(ctx, tx, written, "done")
	}
	if w.State == record.TaskDone {
		return e.startReady(ctx, tx, written, s.plan, trigger, fmt.Sprintf("task %s passed its last step", w.Task))
	}
	return nil
}

// moveStart is what a caller of startMove says of its move: into, the phase the move entered;
// role, the role whose handoff startMove clears and whose worker start starts there with start,
// what the start tells and raises (record.WaitedStart: the report of the step that ended with the
// pull request, the move's reason, the phase the move left and whether it went back,
// Walk.MovesBack), which a step that waits for its agent keeps whole for the start after the wait;
// notice, the notice of the move, which Engine.notice sends after the news and which the zero
// Notice leaves unsent; and skipsMergeForward, a move that leaves the record's merge forward as it
// stands, where every other move applies the merge policy of the phase it entered
// (mergeForwardOnEntry).
type moveStart struct {
	into              phase.Phase
	role              claim.Role
	start             record.WaitedStart
	notice            record.Notice
	skipsMergeForward bool
}

// startMove starts what the move of s's task into move.into starts once the move is written, on s,
// the scope of that task as the move left it (its copy of the issue and its walk), with pr, the
// pull request of s's task as the caller read it, nil for none. It is the one body of that part of
// a move, which every move of the table that enters the phase its row names (transition) and the
// release of a parent held before its retro (StartHeldRetro) both run, so each change to it reaches
// both; what one caller does otherwise its call says, beside it. In its order:
//
//   - The end of the waits on issue, where the move leaves it accepted (record.Accepted): an issue
//     the daemon moves into retro or merging leaves R1's first condition, and every step of another
//     root that waits on it as an ancestor ends its wait (endPendingOn, movedAccepted;
//     dispatch://INFRA-3320). A step that stands open on it stays open (R3). The release hands in
//     its parent standing in its retro or its merge with no hold, so accepted as the pass of its
//     last step makes it.
//   - The clear of the handoff move.role reported for its previous phase (clearHandoff), so that
//     role's recorded handoff is always its current phase's.
//   - The start of the step of the phase entered. A pull request GitHub already merged when the
//     issue reaches merging (record.MergedInMerging) leaves no merger to start: the merge step is
//     one of two a move starts that no phase worker's start begins, so it starts here under the
//     agent its step names (startStandingStep), and its close ends it. Every other move starts
//     what a move into its phase starts (start): the phase's worker, and for accepting, whose role
//     is the architect, a child's failed architect started again and the accepting step. The
//     merger's start that the first move into merging after the owner's latest sign-off owes
//     carries that sign-off's mark (followsSignOff); one whose earlier-release sign-off the
//     backfill could not prove carries none, and the log names it (logUnprovedStart).
//   - On the line of the retro beside the merge, a move into merging gives the implementer the
//     retro of the run as a task of no phase beside the merger it started, or beside a merge GitHub
//     already made, before the move takes that merge, so the retro goes on while the issue waits in
//     verifying (giveRetroBesideMerge).
//   - The reconcile of the tree's news (queueMovedNews), then the move's notice.
//   - The merge forward (mergeForwardOnEntry): a move into implementing drops it, a move while
//     another role's merge forward of the head is open holds the worker it starts, and a move at a
//     head held in a confirmed conflict asks for it where the merge comes next. It comes after the
//     start, so the worker of the phase entered is started before the hold that tells it to wait
//     for the merge.
//   - The take of a merge already made where the move takes it (mergeClosesAtMove, closeMerged):
//     the merge's own move, into verifying, where the close waits, or into done, where it waits
//     for nothing. A merge into another issue's branch takes nothing, and the issue stays in
//     merging until a person for a root, or a person or its architect for a child, writes done and
//     ends the standing step. The issues beneath the issue are a term of what its close waits for
//     (record.CloseFacts.Beneath), so the issue waits for them in verifying, and the document of
//     its close wait names them (enterVerifying).
func (e *Engine) startMove(ctx context.Context, tx pgx.Tx, s TaskScope, pr *record.PullRequest, move moveStart) error {
	issue, w := s.issue, s.walk
	if record.Accepted(issue) {
		if err := e.endPendingOn(ctx, tx, issue.Key, movedAccepted(issue.Key, move.into)); err != nil {
			return err
		}
	}
	if _, err := e.clearHandoff(ctx, tx, issue, w, move.role); err != nil {
		return err
	}
	// Taken before the branch, so a merge GitHub already made consumes the sign-off too and leaves
	// it to no later merger start.
	taken, err := e.followsSignOff(ctx, tx, s, move.into)
	if err != nil {
		return err
	}
	if record.MergedInMerging(pr, move.into) {
		if err := e.startStandingStep(ctx, tx, s); err != nil {
			return err
		}
	} else if err := e.startWith(ctx, tx, s, move.role, move.start, startMarks{afterSignOff: taken.Owed}); err != nil {
		return err
	} else if taken.Unproved != "" && move.role == claim.RoleMerger {
		if err := e.logUnprovedStart(ctx, s, taken.Unproved); err != nil {
			return err
		}
	}
	if w.RetroBesideMerge && move.into == phase.Merging {
		if err := e.giveRetroBesideMerge(ctx, tx, s, pr); err != nil {
			return err
		}
	}
	if err := e.queueMovedNews(ctx, tx, issue); err != nil {
		return err
	}
	if err := e.notice(ctx, tx, issue.Key, move.notice); err != nil {
		return err
	}
	if !move.skipsMergeForward {
		if err := e.mergeForwardOnEntry(ctx, tx, s); err != nil {
			return err
		}
	}
	if !mergeClosesAtMove(pr, move.into) {
		return nil
	}
	return e.closeMerged(ctx, tx, s, pr)
}

// mergeClosesAtMove is whether a move into into takes the merge of its issue on pr, its pull
// request row, nil for none: pr merged before the move into merging (record.MergedInMerging), into
// no other Legion issue's branch (record.PullRequest.MergedIntoIssueBase). The move takes it
// (closeMerged): the issue waits in verifying for its close, or closes where its close waits for
// nothing. A merge into such a branch takes nothing, at the move as at the merge (merged) and the
// boot's sweep (sweepMerged): the issue stays in merging. It is the statement that the move's take
// (startMove) and the task of the retro beside the merge (handRetroTask) read, so that the task
// says the merger merges beside it only where a merger starts.
func mergeClosesAtMove(pr *record.PullRequest, into phase.Phase) bool {
	return record.MergedInMerging(pr, into) && !pr.MergedIntoIssueBase
}

// arrive writes the move of s's task into to, at place on s's walk, on trigger, in the caller's
// transaction, and answers the phase the copy moved from and the issue as written: the end of the
// step the copy stood in (nameMoveEnd, on the copy as it stood: before the phase write, and before
// the start that follows ends that run and begins its own), the task's move with the copy's phase
// (moveTask, to the place the caller names), the Dispatch status (Engine.status, with reason, the
// move's own, where moveReason posts one), and the issue's write and its mark of movement. A hold,
// where one is given, overlays the phase the task's new place derives, which its From names, and
// holds the task too (holdTask), whose hold the issue's derivation reads, for every run with plan
// rows. Its running steps are then read again under that hold (readRunning), whatever the hold,
// since moveTask read them with no hold: the task's hold marks its step held
// (record.RunningStep.Held), and a parent's hold for its children from merging reads its step at
// its retro (record.RunningOf), so the caller reads on the copy it holds the steps a fresh read of
// it gives. Wherever the issue's write puts the issue in held, the hold it stands in is dated
// (holdBegan): the hold
// given, or another task's hold where the move leaves no task running, as a task's move to done
// does while another task stands stopped. holdBegan reads the phase the issue's record stood in
// before the write. Where the run has plan rows and its tasks put the issue in held, that phase is
// read from the record, since s's copy stands where the moved task stood, so an issue that stood
// held already keeps the moment its hold began; a run with no plan rows writes its copy as the
// record. s's copy is left standing where its task now stands. The status written is the one of
// the phase the issue's write puts it in, read once on the copy and the tasks as the move leaves
// them (tasksStanding), carrying the move's reason, in one row, whatever the plan's count of
// tasks; the write (putStanding) then writes none of its own. So a move of one task of a parent
// that waits on its children over another task's held start writes no status: the issue stays in
// awaiting_children. For a plan of one task and a run with no plan rows that phase is to, or held
// where a hold is given. A move to verifying puts the issue there over its done tasks
// (derivedStanding), with verifying's status.
func (e *Engine) arrive(ctx context.Context, tx pgx.Tx, s *TaskScope, trigger TriggerKind, to phase.Phase, place record.TaskPlace,
	hold *record.Hold, handoff record.PhaseRow, pr *record.PullRequest, reason string) (phase.Phase, record.Issue, error) {
	issue, w := &s.issue, &s.walk
	// The task of a merged issue is done at its merge, whether the issue closes there or waits in
	// verifying for its close.
	state := record.TaskRunning
	if to == phase.Done || to == phase.Verifying {
		state = record.TaskDone
	}
	said := moveReason(trigger, issue.Phase, to, reason)
	if err := e.nameMoveEnd(ctx, *w, *issue, trigger, placeNamed(place, to), handoff); err != nil {
		return "", record.Issue{}, err
	}
	from := issue.Phase
	if err := e.moveTask(ctx, tx, s, to, place, state); err != nil {
		return "", record.Issue{}, err
	}
	issue.Hold = nil
	if hold != nil {
		overlay := *hold
		overlay.From = issue.Phase
		issue.Phase, issue.Hold = phase.Held, &overlay
		if err := e.holdTask(ctx, tx, s, overlay.Reason); err != nil {
			return "", record.Issue{}, err
		}
		// moveTask read the running steps with no hold, and the task's hold marks its step held
		// (record.RunningStep.Held), so they are read again under the hold: at the phase the hold
		// is from, or at the retro for a parent held for its children from merging
		// (record.RunningOf).
		if err := e.readRunning(ctx, tx, issue); err != nil {
			return "", record.Issue{}, err
		}
	}
	// This is the one write that moves an issue into a phase of its own, so it is where the issue's
	// run earns record.Issue.TakenBack: it has stood in a phase. The mark is a fact about that run,
	// not about the issue's history. It lasts as long as the run's record does — through the phase's
	// end and its root's leave into a linger, and into the generation re-admission opens when Legion
	// takes that same tree back, which is the work the mark was earned by and so starts again whatever
	// its links say. Every other path that opens a run starts it clean: a child's re-entry into its
	// tree (enterChild) and a child handed over as a root of its own without its run
	// (admit.Admission.readmit). The invariant: no issue is exempt from the blocker check unless the
	// run it is exempt for is the run it arrived with.
	if issue.CarriesRun() {
		issue.TakenBack = true
	}
	at, held, stored, err := e.tasksStanding(ctx, tx, *s)
	if err != nil {
		return "", record.Issue{}, err
	}
	status := PhaseStatus(at)
	if err := e.status(ctx, tx, *issue, status, said); err != nil {
		return "", record.Issue{}, err
	}
	if status != "" {
		issue.Status = status
	}
	// left is the phase the issue's record stood in before this write, which holdBegan reads. A
	// copy read for one task of a plan stands where that task stood (scopeStanding), not where the
	// issue did: an issue already held for another task stays held, and its hold keeps the moment
	// it began. So where the tasks put the issue in held, left is read from the record, as stopTask
	// reads it. A run with no plan rows writes its copy as the record, so its copy's phase is the
	// record's.
	left := from
	if s.plan != nil && at == phase.Held {
		stood, err := e.store.Issue(ctx, tx, issue.Key)
		if err != nil {
			return "", record.Issue{}, err
		}
		if stood == nil {
			return "", record.Issue{}, fmt.Errorf("move task %s of %s: the record holds no such issue", w.Task, issue.Key)
		}
		left = stood.Phase
	}
	written, err := e.putStanding(ctx, tx, s, at, held, stored)
	if err != nil {
		return "", record.Issue{}, err
	}
	// The issue has moved: this is the write that takes it into another phase, the plainest
	// movement there is (the rule, and what is left unmarked, in dispatchIssue).
	if err := e.store.MarkIssueMoved(ctx, tx, issue.Key, e.now()); err != nil {
		return "", record.Issue{}, err
	}
	// Two of the four moves into held, each of which dates its hold (holdBegan), are this write
	// where it puts the issue in held: the hold the move writes, a parent's before its retro
	// (holdBeforeRetro), and another task's hold where the move leaves no task running, as a task's
	// move to done does while another task stands stopped. The hold begins now, unless the issue
	// stood held already (left): its hold keeps the moment it began. A hold the write leaves on the
	// copy alone, while another task's running phase decides where the issue stands
	// (tasksStanding), holds no issue and dates none.
	if standsHeld(written) {
		if err := e.holdBegan(ctx, tx, issue.Key, left); err != nil {
			return "", record.Issue{}, err
		}
	}
	// The move out of admitted is where the run starts, for the issue and each issue above it
	// (markRunStarted). The start writes the run's row of run_retros, and with it the line the run
	// walks (record.RunRetro.RetroBesideMerge), while s's walk and its plan were read before that row
	// stood, when a run with no row reads as a run whose row holds retro_beside_merge false
	// (walkOfTask, walkLine): so both take the line the row now records, which the start that
	// follows the move tells its worker (stepsLine), and a task startReady starts after this one on
	// the same plan walks too.
	if from == phase.Admitted && issue.CarriesRun() {
		if err := e.markRunStarted(ctx, tx, *issue); err != nil {
			return "", record.Issue{}, err
		}
		if w.Stored {
			run, err := e.store.RunRetro(ctx, tx, issue.Key, issue.Generation)
			if err != nil {
				return "", record.Issue{}, err
			}
			if run != nil && run.RetroBesideMerge != w.RetroBesideMerge {
				w.walkLine(run.RetroBesideMerge)
				s.plan.RetroBesideMerge = run.RetroBesideMerge
			}
		}
	}
	// The journal names the task, and the phase the issue stands in beside the task's, only where
	// the plan holds a choice of tasks (textNamesTask): a plan of one task, and a run with no plan
	// rows, name neither.
	if !textNamesTask(*s) {
		e.logOnCommit(ctx, "workflow: phase changed", "issue", issue.Key, "tree", issue.Tree, "from", from, "to", to, "trigger", trigger, "status", written.Status)
	} else {
		e.logOnCommit(ctx, "workflow: phase changed", "issue", issue.Key, "tree", issue.Tree, "task", w.Task, "from", from, "to", to, "trigger", trigger,
			"status", written.Status, "issuePhase", written.Phase)
	}
	return from, written, nil
}

// markRunStarted records that issue's run started now, at its own first phase: the run of issue
// and the run each issue above it in its tree stands in (record.Above), since a run is started by
// its own first phase or by the first phase of an issue beneath it. A tree's root has none above
// it, so its tree's members are not read. A run the record already holds as started keeps its
// first moment (record.Store.MarkRunStarted), so a parent started by its child keeps that start at
// its own first phase. It is what the close reads to decide that the run owes its retro
// (retroAtClose).
func (e *Engine) markRunStarted(ctx context.Context, tx pgx.Tx, issue record.Issue) error {
	now := e.now()
	if err := e.store.MarkRunStarted(ctx, tx, issue.Key, issue.Generation, issue.Tree, now); err != nil || claim.IsTreeRoot(issue.Key, issue.Tree) {
		return err
	}
	members, err := e.treeMembers(ctx, tx, issue)
	if err != nil {
		return err
	}
	for _, above := range record.Above(issue, members) {
		if err := e.store.MarkRunStarted(ctx, tx, above.Key, above.Generation, above.Tree, now); err != nil {
			return err
		}
	}
	return nil
}

// holdBeforeRetro is the move of a parent into to, its retro, by the pass of its task's last step
// or by a move back out of merging (TriggerBackward), on a task whose last step is not the owner's
// acceptance while held, the first of the three holds on its acceptance, holds it (retroHeld): the
// task moves to its retro's place and the issue stands in held for its children
// (record.HoldForChildren) instead. The hold writes no status, since held has none, starts no
// retro, which starts once none of the three holds it (StartHeldRetro), and keeps the last step's
// handoff for the retro's task, which no clear of a handoff takes. The architect is told the move
// and the hold, naming what holds the parent and the move that entered the hold (tellRetroHeld,
// trigger). The hold asks nothing of the merge forward: the retro is where the merge comes next
// (classify.MergeComesNext), where a move asks nothing (mergeForwardOnEntry). An ask made in
// implementing stays on the record, neither the hold nor its release (StartHeldRetro) asks it
// again, and the move into merging asks the merger. On the line of the retro beside the merge, to
// is merging, which the pass of the last step moves into: the task moves to its merge's place, the
// hold is from merging, and the parent is held before its merge and its retro, which its release
// starts together (StartHeldRetro).
func (e *Engine) holdBeforeRetro(ctx context.Context, tx pgx.Tx, s TaskScope, trigger TriggerKind, to phase.Phase, place record.TaskPlace,
	handoff record.PhaseRow, pr *record.PullRequest, reason string, held acceptanceHold, ended claim.Role) error {
	from, _, err := e.arrive(ctx, tx, &s, trigger, to, place, &record.Hold{Reason: record.HoldForChildren}, handoff, pr, reason)
	if err != nil {
		return err
	}
	issue, w := s.issue, s.walk
	e.logOnCommit(ctx, "workflow: a parent is held before its retro", "issue", issue.Key, "tree", issue.Tree,
		"task", w.Task, "hold", held.code, "holding", held.names)
	if err := e.notice(ctx, tx, issue.Key, noticeFor(trigger, issue, from, to, handoff, reason, ended)); err != nil {
		return err
	}
	return e.tellRetroHeld(ctx, tx, issue, w, held, trigger)
}

// queueMovedNews queues the reconcile of issue's tree's news of its approved design
// (record.QueueDesignNews) when the move just written leaves the holder of issue's phase owed news
// (record.OwedNews over the record as the move leaves it). A phase worker's start carries what its
// holder is owed (the daemon's start executor), but no start carries news into accepting, since
// the engine starts no architect (start): the reconcile is what sends an owed member in accepting
// its news, as a task to the architect that owns it, beside the phase-finished notice. A move into
// any other phase queues it too, so news whose change set no start could carry yet is sent once
// the reconcile has recorded it.
//
// Each release out of held calls it after the start of the phase it releases into, as a move does
// (startAtFirstStep, retryPhase, StartHeldRetro): a hold owes the issue nothing (record.OwedNews names a
// held issue UntoldHeld), so a version approved while it was held can reach the holder of the
// phase entered with no change set recorded, which that start cannot carry and the reconcile
// records and sends.
func (e *Engine) queueMovedNews(ctx context.Context, tx pgx.Tx, issue record.Issue) error {
	facts, err := record.TreeNewsFacts(ctx, e.store, tx, e.cfg.Steps, issue.Tree)
	if err != nil {
		return err
	}
	if _, owes := record.OwedNews(facts).Member(issue.Key); owes {
		return record.QueueDesignNews(ctx, e.store, tx, issue.Tree, e.now())
	}
	return nil
}

// noticeFor is what a transition of issue on trigger out of from into to tells the architect: that
// from finished, with its worker's handoff. Three moves tell it nothing (a notice of no kind, which
// notice drops). The first is its own sign-off, whose only recipient would be the architect that
// just acted. The second is the merge that closes the issue, whose close tells the architect above
// a child child-closed itself (leave) and closes the child's own architect with its other claims,
// and suspends a root's architect with the rest of its tree. The third is a child's gate opening,
// the move out of admitted that starts the child's first phase (StartFirstPhase). That start tells
// the architect above the child with a child-status (ChildStartedNotice), and the child's own
// architect, which the move starts (gateOpened), learns of the child from its catch-up.
//
// The gate's opening is the one move out of admitted (Table). On a tree's own root it tells the
// root's own architect, and its notice names no role: a phase-finished names the worker whose phase
// ended, and admitted has none, since its role is the architect, the role that reads this notice.
//
// A worker's own backward move (TriggerBackward, request_backward_move) keeps the phase-finished
// kind the architect's prompt routes on, and says in its reason what happened and who asked: the
// phase it moved the issue to, the role that moved it and the words that role gave. The handoff
// row a move writes is empty, so without that reason the architect reads a completion with no
// summary and no verdict and cannot tell it from a worker that finished its phase.
//
// ended is the role whose step the move ends, read on the moved task's walk before the move
// (Walk.endingRole).
func noticeFor(trigger TriggerKind, issue record.Issue, from, to phase.Phase, handoff record.PhaseRow, reason string, ended claim.Role) record.Notice {
	switch trigger {
	case TriggerGateOpened:
		if !claim.IsTreeRoot(issue.Key, issue.Tree) {
			return record.Notice{}
		}
		return record.Notice{Kind: "phase-finished", Phase: from, Summary: handoff.Summary, Verdict: handoff.Verdict}
	case TriggerBackward:
		return record.Notice{Kind: "phase-finished", Role: ended, Phase: from,
			Reason: fmt.Sprintf("moved back to %s by the %s: %s", to, ended, reason)}
	case TriggerSignOff, TriggerPullRequestMerged:
		return record.Notice{}
	}
	return record.Notice{Kind: "phase-finished", Role: ended, Phase: from, Summary: handoff.Summary, Verdict: handoff.Verdict}
}

// StartFirstPhase starts the first phase of one issue the waiting line has just given a slot to.
// For a child it also starts the child's own architect, which owns the child while it holds its
// role, and tells the architect above the child that it started (ChildStartedNotice). It is the
// half of the old gate-opening behaviour that needs a slot, and it is deliberately the only half
// here.
//
// It is the one place a child's first phase starts the child's architect (a later phase start
// starts a failed one again, reviveArchitect), because every door into a child's run — an
// architect's release_children or rerun_child, a person's todo under a live tree, the close of the
// last issue a child waited on — reaches the child's first phase only here. A start in each door
// would start an architect for a child that then waits at admitted for a slot, and build a pod
// for it. The start is the plain one (gateOpened's), with no task: the architect's catch-up at
// its launch's ready tells it the child and every issue under it (claimReady). Starting a claim
// that already exists resumes its session, so a child that comes back — a rerun, a person's move
// back to todo — gets the architect that worked it before (in a new session once supervise's
// Machine.forgetSession has dropped the old one). A root's architect is admission's, started
// when its tree was admitted, so a root's first phase starts no architect.
//
// It replaces the two doors that used to start a first phase themselves, the gate's opening
// (advanceAdmittedTree) and a child's release (enterChild), which are gone. Neither could stay:
// an issue that started at its gate's opening would be in a worker phase with no slot, and would
// then join the line's first part by the moment its gate opened rather than by its tree root's
// Dispatch rank, so a tree that keeps filing children would take the slots a higher-ranked root
// is waiting for. An issue that has not started waits at admitted in the line's second part,
// which is ordered by that rank, and this is where it starts.
//
// Choosing the issues — a member of a live tree, standing where enterChild left it
// (phase.Admitted) with its tree's design gate open and no unfinished Dispatch issue of its own
// — happens outside the cap loop, once per admission pass, over the facts that pass already read
// (record.Waiting and the mirror rows admission loads beside it). That selection needs no slot
// and costs nothing, so a pass that stops at a held candidate still makes it, and the state's
// `blocked` still reports exactly what the deciders decided.
//
// The start itself, the child's architect's start, its log line and the notice all say that the
// issue starts its first step, so all of them wait for the slot and travel together: told for an
// issue that got no slot, the notice would tell the architect above the child that a child began
// work it has not begun, and the architect would run for a child that does none. A pass that stops
// at a held candidate therefore withholds the starts and the notice of them alike, which is the
// honest set. The notice names the phase the move reached (phaseNow), the first step of the child's
// plan, which is planning only on today's default steps.
//
// waited is every issue the mirror row still names, in Dispatch's own order, all of them done by
// now — or empty, when the issue named none or someone took its blocked-by links off while it
// waited, which the notice's reason says instead. A child's move out of admitted tells nobody
// (noticeFor), so this child-status is the one notice of its start. A tree's own root gets no
// notice here: the architect this would tell is the root's own, which the phase-finished of the
// move out of admitted already tells (noticeFor).
//
// A first step whose role the engine's deployment no longer defines starts nothing: the move into
// it (startReady) stops the task where it stands, at admitted, and holds the issue where no other
// task of it runs (stopLostRole), whose owner the task-stopped notice tells. So a held issue is
// told no start and logs none here, a root as well as a child. The start of a child's own
// architect, which the gate's opening queues before the move (gateOpened), stays: that architect
// owns the stopped child, and its next version of the plan starts the task again.
func (e *Engine) StartFirstPhase(ctx context.Context, tx pgx.Tx, issue record.Issue, waited []string) error {
	if err := e.gateOpened(ctx, tx, issue); err != nil {
		return err
	}
	first, err := e.phaseNow(ctx, tx, issue)
	if err != nil {
		return err
	}
	if first == phase.Held {
		return nil
	}
	if claim.IsTreeRoot(issue.Key, issue.Tree) {
		e.logOnCommit(ctx, "workflow: the root of this tree takes its slot and starts its own first phase", "issue", issue.Key)
		return nil
	}
	if len(waited) == 0 {
		e.logOnCommit(ctx, "workflow: this child names no issue it waits on any longer, so it starts",
			"issue", issue.Key, "tree", issue.Tree)
	} else {
		e.logOnCommit(ctx, "workflow: every issue this child waited on is done, so it starts",
			"issue", issue.Key, "tree", issue.Tree, "blockers", waited)
	}
	return e.notice(ctx, tx, issue.Key, ChildStartedNotice(issue.Key, issue.Tree, first, waited))
}

// gateOpened moves an admitted member of a tree whose gate is open into the first step of its
// plan, behind a row creating its branch (record.IssueBranch): its first worker's start waits for
// that row, so no worker's push is the one that creates the branch. A member whose earlier row a
// linger dropped, or one admitted before the daemon queued such rows, gets its row here. The plan
// is settled first (planFirstStep). issue stands at admitted: it is a member the waiting line
// offers its first step (record.LineFirstPhase). Whatever the plan's count of tasks, each task
// whose needs are done starts at its first step (startReady), which writes the plan node after the
// first task's status and tells the architect the gate's opening once, after that task's start
// (noticeFor). The gate's opening is the move out of admitted (Table's one row of
// TriggerGateOpened): an issue that has left admitted starts nothing and tells nothing at a second
// opening, and a tree that lingers starts nothing, as no move runs in it. A run with no plan rows,
// which the first step settles for no issue Legion records, moves out of admitted on today's line
// (transition on noPlanScope).
//
// A child's own architect starts between the branch row and the first worker's start
// (StartFirstPhase says why here): the plain start (childArchitectStart), with no phase, task,
// entry or slot mark, so it waits for the branch row as every start of the issue does and for no
// slot. It is queued before the first worker's start because the outbox runs an issue's starts one
// at a time, oldest first, so the architect's claim exists by that worker's launch. That is the
// order the outbox tries, not one it holds to: a start that fails and backs off holds back none of
// the rows behind it.
func (e *Engine) gateOpened(ctx context.Context, tx pgx.Tx, issue record.Issue) error {
	if err := e.planFirstStep(ctx, tx, issue); err != nil {
		return err
	}
	if err := e.enqueue(ctx, tx, issue.Key, record.IssueBranchOf(issue)); err != nil {
		return err
	}
	if !claim.IsTreeRoot(issue.Key, issue.Tree) {
		if err := e.enqueue(ctx, tx, issue.Key, childArchitectStart(issue)); err != nil {
			return err
		}
	}
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return err
	}
	if stored == nil {
		return e.transition(ctx, tx, noPlanScope(issue), TriggerGateOpened, record.TaskPlace{}, record.PhaseRow{}, nil, "")
	}
	if lingers, err := record.TreeLingers(ctx, e.store, tx, issue.Tree); err != nil || lingers || issue.Phase != phase.Admitted {
		return err
	}
	return e.startReady(ctx, tx, issue, stored, TriggerGateOpened, "the design gate opened")
}

// stopLostRole stops s's task, whose step at lost names a role the engine's deployment no longer
// defines (Walk.lostAt): the deployment the engine was given dropped the role while a task still
// had a step of it to run. The task stops where it stands as stop_task stops it (stopTask), its
// step ending as end says, with the reason that names the step and the role, and the task's owner
// is told once, in a task-stopped notice that names the lost role. The owner's next version of the
// plan, or a person who defines the role again and sets the root back to todo, starts the task
// again. s's copy stands where a hold can stand (stopRefusal answers nothing for it), so a refusal
// of the stop is an error, as stopUnreturned's is.
func (e *Engine) stopLostRole(ctx context.Context, tx pgx.Tx, s TaskScope, lost record.TaskPlace, end StepEnd) error {
	why, told := lostStop(s.issue, s.walk, lost)
	refusal, err := e.stopTask(ctx, tx, s, why, told.Reason, end)
	if err != nil {
		return err
	}
	if refusal != nil {
		return fmt.Errorf("stop task %s of %s at its lost role: %s", s.walk.Task, s.issue.Key, refusal.Message)
	}
	return e.notice(ctx, tx, s.issue.Key, told)
}

// keepLostStop answers a person's todo on a root held for its stopped task, s's, when a step of
// the task names a role the engine's deployment no longer defines (Walk.lostFrom from step 1, since
// every step of the task runs again once it goes on): nothing starts, and the stop stands, now for
// that step, which the owner's next version of the plan or the role defined again ends. A task its
// owner stopped before the role was lost, which the boot leaves as it stands (stopLostRoles), takes
// the lost step's reason here. The issue is written where its tasks put it (putScope), held for the
// stop, with the observation the todo brought, which s's copy carries; the status the record keeps
// is written back over the todo with the stop's reason, as a todo on a root held for its children
// has its status written back; and the owner is told again, in the task-stopped notice that names
// the role. Nothing moved, so no movement is marked and no process is stopped: the stop that held
// the issue stopped it.
func (e *Engine) keepLostStop(ctx context.Context, tx pgx.Tx, s TaskScope, lost record.TaskPlace, fact intake.DispatchIssue) error {
	why, told := lostStop(s.issue, s.walk, lost)
	if err := e.store.StopTask(ctx, tx, s.issue.Key, s.issue.Generation, s.walk.Task, why); err != nil {
		return err
	}
	kept := s.issue.Status
	s.walk.State, s.walk.StoppedReason = record.TaskStopped, why
	if _, err := e.putScope(ctx, tx, &s); err != nil {
		return err
	}
	e.logOnCommit(ctx, "workflow: a todo starts no task whose step names a role the deployment no longer defines; the task stays stopped",
		"issue", s.issue.Key, "tree", s.issue.Tree, "task", s.walk.Task, "step", lost.Position, "reason", why)
	if err := e.enqueue(ctx, tx, s.issue.Key, record.OrdinaryStatusWrite(kept, fact.Status, told.Reason)); err != nil {
		return err
	}
	return e.notice(ctx, tx, s.issue.Key, told)
}

// lostStop is the stop of w's task of issue, the copy read for it, for its step at lost, whose role
// the engine's deployment no longer defines: the task's reason, which names the step and the role,
// and the task-stopped notice that tells the task's owner, which names the role, the place the copy
// stands and that reason.
func lostStop(issue record.Issue, w Walk, lost record.TaskPlace) (string, record.Notice) {
	role := w.Steps[lost.Position-1].Role
	why := fmt.Sprintf("step %d names the role %s, which the deployment no longer defines", lost.Position, role)
	return why, record.Notice{Kind: "task-stopped", Role: claim.Role(role), Phase: record.StandsAt(issue),
		Reason: fmt.Sprintf("task %s of %s was stopped: %s", w.Task, issue.Key, why)}
}

// stopLostRoles stops, at the daemon's boot, each task of each issue of the project in the workflow
// that still has a step to run of a role the engine's deployment no longer defines
// (Walk.lostStep), running, held or waiting, each on its own scope (scopes), read again from the
// record once a stop of another task of its issue wrote the issue (scopeAgain): an engine's
// deployment is set when it is built (New), so a boot is where a role leaves the deployment while
// the store still names it. A task whose copy its plan already holds (planHold) has nothing to
// stop: a todo on its root keeps it stopped while one of its steps names a lost role
// (keepLostStop). A task whose stop cannot stand where its copy stands now, since no hold is from
// that phase, is passed over with one log line: the pass reads the stop's refusal first
// (stopRefusal), as stopTask does, for a root that waits on a person before its first step in
// awaiting_person and for a parent that waits in awaiting_children. Each stops later, on the move
// onto its lost step (transition), which for the parent may be its return out of
// awaiting_children (ReturnFromChildren).
func (e *Engine) stopLostRoles(ctx context.Context, tx pgx.Tx) error {
	issues, err := e.store.Issues(ctx, tx)
	if err != nil {
		return err
	}
	for _, issue := range issues {
		if issue.Project != e.cfg.Project || issue.Phase == phase.Done || record.OutOfWorkflow(issue.Status) {
			continue
		}
		scopes, err := e.scopes(ctx, tx, issue)
		if err != nil {
			return err
		}
		stopped := false
		for _, s := range scopes {
			if stopped {
				if s, err = e.scopeAgain(ctx, tx, s); err != nil {
					return err
				}
			}
			if planHold(s.issue, s.walk.Stored) {
				continue
			}
			lost, ok := s.walk.lostStep(e.cfg.Deployment)
			if !ok {
				continue
			}
			if refusal := stopRefusal(s.issue, s.walk.Task); refusal != nil {
				e.logOnCommit(ctx, "workflow: a task whose step names a role the deployment no longer defines is not stopped where it stands",
					"issue", issue.Key, "task", s.walk.Task, "step", lost.Position, "reason", refusal.Message)
				continue
			}
			if err := e.stopLostRole(ctx, tx, s, lost, stepStopped); err != nil {
				return err
			}
			stopped = true
		}
	}
	return nil
}

// everyClaim enqueues op for every claim of issue but except, the claims whose work goes on after
// the request (claimTargets), one row for each, on issue's tree and generation. A row of a stored
// claim names it (record.SuperviseRequest.Claim) beside its stored role only where it is not that
// role's own token (record.SuperviseClaimNamed); a row of a role's own claim, and a row of a role
// whose worker claim is no stored claim, name the role alone, and a reader of a row's claim reads
// such a row as the role's own claim (record.SuperviseRequest.ClaimOf). So with no plan that names
// a key no row carries a claim. The executor acts on the claim each row stands for (the daemon's
// outbox, by ClaimOf), so a row that names a stored claim reaches that claim.
func (e *Engine) everyClaim(ctx context.Context, tx pgx.Tx, issue record.Issue, op record.SuperviseOp, reason string, except ...claim.Token) error {
	targets, err := e.claimTargets(ctx, tx, issue, except...)
	if err != nil {
		return err
	}
	for _, target := range targets {
		if err := e.enqueue(ctx, tx, issue.Key, record.SuperviseRequest{Op: op, Tree: issue.Tree, Role: target.role, Claim: target.token,
			Generation: issue.Generation, Reason: reason}); err != nil {
			return err
		}
	}
	return nil
}

// claimNamed is the claim a supervise row of role on issue names for token, the claim the row is
// for (record.SuperviseRequest.Claim): none where token is role's own token, token otherwise
// (record.SuperviseClaimNamed under issue's project token), as everyClaim's rows name theirs. The
// executor reads a row that names none as the role's own token (record.SuperviseRequest.ClaimOf),
// so every row for a claim that is not that token names it: the worker on a role's step
// (workerNamed), the retro's agent after a close (openRetroAfterClose), a released claim a wake
// brings back (wakeReleased).
func claimNamed(issue record.Issue, role claim.Role, token claim.Token) (claim.Token, error) {
	project, err := claim.ProjectToken(issue.Project)
	if err != nil {
		return "", err
	}
	return record.SuperviseClaimNamed(project, issue.Key, role, token)
}

// stepWorker is the claim of the worker on role's step. An issue whose key names no claim
// (recordsSteps) has no worker. Read the worker from workers if the caller already read the
// issue's phases rows in this fact, or from the record in tx otherwise (workerClaim).
func (e *Engine) stepWorker(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role, workers *stepWorkers) (claim.Token, error) {
	if !recordsSteps(issue) {
		return "", nil
	}
	if workers != nil {
		return workers.of(role)
	}
	return e.workerClaim(ctx, tx, issue, role)
}

// workerNamed is the claim a supervise row for the worker on role's step of issue names
// (claimNamed of stepWorker): none for the role's own token, or if the issue has no worker.
func (e *Engine) workerNamed(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role, workers *stepWorkers) (claim.Token, error) {
	worker, err := e.stepWorker(ctx, tx, issue, role, workers)
	if err != nil {
		return "", err
	}
	return claimNamed(issue, role, worker)
}

// ScopeWorker is the claim of the worker on role's step of s's task, read from rows, the issue's
// phases rows: the worker of that step (stepWorkerOf, record.StepWorkerAt) over role's row where
// s's task stands (roleRowIn, the one rule of a role's row on a walk). A task's scope reads its own
// task's row, so where two tasks of one plan each stand at a step of one role, each names the claim
// of its own step. A scope with no plan rows reads the role's row now (record.RowNow).
func ScopeWorker(s TaskScope, role claim.Role, rows []record.PhaseRow) (claim.Token, error) {
	row, place, found := roleRowIn(rows, s.issue, s.walk, role)
	return stepWorkerOf(s.issue, s.walk, role, row, place, found)
}

// StepWorker is one of an issue's open steps as OpenStepWorkers names it.
type StepWorker struct {
	Step  record.RunningStep
	Scope TaskScope
	Token claim.Token
	Row   record.PhaseRow
}

// OpenStepWorkers is the worker of each of issue's open steps (OpenStepsOf, in task id order), on
// stored, the plan of issue's run, and rows, its phases rows: the step; the scope of its task, at
// the phase the step runs as (scopeOfStepOn); the claim of the worker on that step, ScopeWorker on
// that scope; and the step's role's row read from that scope, stamped with the issue and the role
// (phaseRowIn). A claim that works two of the steps is named once, for the first. It is the one rule
// by which a repair that starts or weighs a phase worker takes the worker's claim, its row and the
// scope its start is built on, each of one step: admission's selection of phase workers, for its
// owed-entry repair and the tick's silent list (admit's phaseWorkersOf), the boot's resume
// (suspendedPhaseOwners) and the silence repairs (phaseWorkerRecord). So where two tasks each stand
// at a step of one role, each step's start carries its own task's claim, row and entry, never the
// role's row now across the issue, and a repair that starts from a claim takes the step whose
// worker that claim is, as the ready of a claim does (readyStepOf).
func OpenStepWorkers(issue record.Issue, stored *record.StoredPlan, rows []record.PhaseRow) ([]StepWorker, error) {
	var workers []StepWorker
	for _, step := range OpenStepsOf(issue) {
		s, err := scopeOfStepOn(issue, stored, step)
		if err != nil {
			return nil, err
		}
		token, err := ScopeWorker(s, step.Role, rows)
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(workers, func(named StepWorker) bool { return named.Token == token }) {
			continue
		}
		workers = append(workers, StepWorker{Step: step, Scope: s, Token: token, Row: phaseRowIn(rows, s.issue, s.walk, step.Role)})
	}
	return workers, nil
}

// openStepWorkers is OpenStepWorkers over issue's phases rows and the plan of its run, read from
// the record in tx: the reading of one issue that the boot's resume (suspendedPhaseOwners) and the
// silence repairs (phaseWorkerRecord) both make, where admission reads the rows and the plans of
// all its candidates in one statement each (admit's readSteps).
func (e *Engine) openStepWorkers(ctx context.Context, tx pgx.Tx, issue record.Issue) ([]StepWorker, error) {
	rows, err := e.store.Phases(ctx, tx, issue.Key)
	if err != nil {
		return nil, fmt.Errorf("read the phases rows of %s: %w", issue.Key, err)
	}
	stored, err := e.store.Plan(ctx, tx, issue.Key, issue.Generation)
	if err != nil {
		return nil, err
	}
	return OpenStepWorkers(issue, stored, rows)
}

// scopeWorkerOf is ScopeWorker over the issue's phases rows: from workers where the caller read
// them in this fact, from the record in tx otherwise.
func (e *Engine) scopeWorkerOf(ctx context.Context, tx pgx.Tx, s TaskScope, role claim.Role, workers *stepWorkers) (claim.Token, error) {
	if workers != nil {
		return ScopeWorker(s, role, workers.rows)
	}
	rows, err := e.store.Phases(ctx, tx, s.issue.Key)
	if err != nil {
		return "", fmt.Errorf("read the phases rows of %s: %w", s.issue.Key, err)
	}
	return ScopeWorker(s, role, rows)
}

// scopeWorkerNamed is the claim a supervise row for the worker on role's step of s's task names
// (claimNamed of ScopeWorker, through scopeWorkerOf): none for the role's own token, or where the
// issue records no steps.
func (e *Engine) scopeWorkerNamed(ctx context.Context, tx pgx.Tx, s TaskScope, role claim.Role, workers *stepWorkers) (claim.Token, error) {
	if !recordsSteps(s.issue) {
		return "", nil
	}
	worker, err := e.scopeWorkerOf(ctx, tx, s, role, workers)
	if err != nil {
		return "", err
	}
	return claimNamed(s.issue, role, worker)
}

// claimOf is the claim a row or fact of role on issue that names named stands for: named, or the
// role's own token where it names none (record.ClaimOrOwn under issue's project token), as a writer
// names a claim only where it is not that token (claimNamed).
func claimOf(issue record.Issue, role claim.Role, named claim.Token) (claim.Token, error) {
	project, err := claim.ProjectToken(issue.Project)
	if err != nil {
		return "", err
	}
	return record.ClaimOrOwn(project, issue.Key, role, named)
}

// claimWorks is whether the claim a fact of role on issue names (claimOf: named, else the role's
// own token) is the claim of the worker on role's step (Engine.workerClaim, read in tx): a fact of
// another claim of the role, two of which an issue can hold, is no fact of the step's worker. A
// reader that holds the fact's task reads claimWorksOn.
func (e *Engine) claimWorks(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role, named claim.Token) (bool, error) {
	of, err := claimOf(issue, role, named)
	if err != nil {
		return false, err
	}
	worker, err := e.workerClaim(ctx, tx, issue, role)
	return err == nil && worker == of, err
}

// claimWorksOn is claimWorks on s's task: whether the claim a fact of role names (claimOf) is the
// claim of the worker on role's step of s's task (ScopeWorker, over the issue's phases rows read in
// tx), so where two tasks each stand at a step of one role, a fact of one task's claim is no fact
// of the other task's worker.
func (e *Engine) claimWorksOn(ctx context.Context, tx pgx.Tx, s TaskScope, role claim.Role, named claim.Token) (bool, error) {
	of, err := claimOf(s.issue, role, named)
	if err != nil {
		return false, err
	}
	worker, err := e.scopeWorkerOf(ctx, tx, s, role, nil)
	return err == nil && worker == of, err
}

// claimTarget is one claim a request for every claim of an issue reaches: a stored claim by its
// token with its stored role, the token "" where it is that role's own (record.SuperviseClaimNamed),
// or the worker on a role's step that no stored claim is, for a claim that comes up after the read,
// named as a stored claim is.
type claimTarget struct {
	role  claim.Role
	token claim.Token
}

// claimTargets is every claim of issue a request for all of them reaches (everyClaim, and the
// linger's tree close, closeTreeRows), but except: each stored claim of issue
// (record.Store.IssueClaims), named by its token only where it is not its role's own, whether or
// not its agent ever reported a handoff — its architect among them, which admission starts with a
// root's tree and a child's first phase start starts for a child (StartFirstPhase). Two claims can
// hold one role (record.WorkerClaim), so a list of roles names no claim the issue holds twice and
// none of them once. except is the
// claims left out, none for none: the
// claims whose work goes on after a close, the claim of the worker on a merged child's checking
// role's step (Engine.checkRole), whose claim the check's own close retires (closeCheck), and the
// agent of a retro after the close (record.RunRetro.Agent), whose end retires it
// (finishRetroAfterClose).
//
// A claim can also come up after this read: a start already past its fences when the request's
// fact commits brings its claim up later, with no row of its own. So each role the issue can hold
// (record.IssueRoles: Legion's own and each role of the deployment that ran on it) whose worker
// claim (stepWorker) is neither empty, one of the stored claims, nor one of except is a target
// by that worker claim. Name it only where it is not the role's own token. The executor treats a
// request for a claim that does not exist as done.
func (e *Engine) claimTargets(ctx context.Context, tx pgx.Tx, issue record.Issue, except ...claim.Token) ([]claimTarget, error) {
	workers, err := e.workersOf(ctx, tx, issue)
	if err != nil {
		return nil, err
	}
	claims, err := e.store.IssueClaims(ctx, tx, workers.project, issue.Key)
	if err != nil {
		return nil, err
	}
	var targets []claimTarget
	// The excepted claims count as reached, so no row by role reaches them either.
	named := make(map[claim.Token]bool, len(claims)+len(except))
	for _, token := range except {
		named[token] = token != ""
	}
	for _, c := range claims {
		if named[c.Token] {
			continue
		}
		token, err := record.SuperviseClaimNamed(workers.project, issue.Key, c.Role, c.Token)
		if err != nil {
			return nil, fmt.Errorf("the claim %s of %s: %w", c.Token, issue.Key, err)
		}
		targets = append(targets, claimTarget{role: c.Role, token: token})
		named[c.Token] = true
	}
	for _, role := range record.IssueRoles(workers.rows) {
		worker, err := e.stepWorker(ctx, tx, issue, role, &workers)
		if err != nil {
			return nil, fmt.Errorf("the %s of %s: %w", role, issue.Key, err)
		}
		if worker != "" && !named[worker] {
			token, err := record.SuperviseClaimNamed(workers.project, issue.Key, role, worker)
			if err != nil {
				return nil, fmt.Errorf("the %s of %s: %w", role, issue.Key, err)
			}
			targets = append(targets, claimTarget{role: role, token: token})
		}
	}
	return targets, nil
}

// phaseRow is role's phases row of issue where its task stands (roleRowIn, record.RoleRowAt),
// stamped with the issue and the role, also where the record holds none: every caller that writes
// the row back writes the row the role's next entry raises, and a caller that only reads it reads
// the zero value of each field. issue is the record as the caller read it in tx.
func (e *Engine) phaseRow(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role) (record.PhaseRow, error) {
	s, err := e.standingScope(ctx, tx, issue)
	if err != nil {
		return record.PhaseRow{}, err
	}
	return e.phaseRowOn(ctx, tx, s.issue, s.walk, role)
}

// phaseRowOn is phaseRow on w, the walk of issue's run as the caller holds it in tx, so a caller
// that read the walk reads it once.
func (e *Engine) phaseRowOn(ctx context.Context, tx pgx.Tx, issue record.Issue, w Walk, role claim.Role) (record.PhaseRow, error) {
	row, _, _, err := e.stepRowOn(ctx, tx, issue, w, role)
	return row, err
}

// stepRowOn is phaseRowOn with the place of the row in the task and how it was found (stepRowIn),
// by which the step-worker fences name the worker of the row's step (stepWorkerOf).
func (e *Engine) stepRowOn(ctx context.Context, tx pgx.Tx, issue record.Issue, w Walk, role claim.Role) (record.PhaseRow, record.TaskPlace, record.RowFound, error) {
	rows, err := e.store.Phases(ctx, tx, issue.Key)
	if err != nil {
		return record.PhaseRow{}, record.TaskPlace{}, 0, err
	}
	row, place, found := stepRowIn(rows, issue, w, role)
	return row, place, found, nil
}

// phaseRowIn is phaseRowOn on rows, issue's phases rows as the caller read them in tx, so a caller
// that reads two rows, or the rows for something else too, reads them once.
func phaseRowIn(rows []record.PhaseRow, issue record.Issue, w Walk, role claim.Role) record.PhaseRow {
	row, _, _ := stepRowIn(rows, issue, w, role)
	return row
}

// stepRowIn is role's row among rows, issue's phases rows, where the task of w stands, with its
// place in the task and how it was found (roleRowIn), stamped with the issue and the role, also
// where the record holds none.
func stepRowIn(rows []record.PhaseRow, issue record.Issue, w Walk, role claim.Role) (record.PhaseRow, record.TaskPlace, record.RowFound) {
	row, place, found := roleRowIn(rows, issue, w, role)
	row.Issue, row.Role = issue.Key, role
	return row, place, found
}

// roleRowIn is role's row among rows, issue's phases rows, where the task of w, the walk of
// issue's run, stands, with its place in the task and how it was found (record.RoleRowAt): the one
// rule of the row every read and write of a role on a walk reads and every entry of a role raises.
// A walk with no plan rows reads no task, so each role reads its one row (record.RowNow).
func roleRowIn(rows []record.PhaseRow, issue record.Issue, w Walk, role claim.Role) (record.PhaseRow, record.TaskPlace, record.RowFound) {
	var task string
	if w.Stored {
		task = w.Task
	}
	return record.RoleRowAt(rows, role, task, w.Place, w.Steps, w.Merges, record.StandsAt(issue))
}

// workerClaim is the claim of the agent that works role's step of issue now, read from the issue's
// phases rows in tx under issue's project token (record.ReadWorkerClaim over the engine's store):
// what the engine tells a role's worker reaches that agent, a numbered agent of the role included.
// Where the role's row runs no step of the plan, it is the role's own token.
func (e *Engine) workerClaim(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role) (claim.Token, error) {
	project, err := claim.ProjectToken(issue.Project)
	if err != nil {
		return "", err
	}
	return record.ReadWorkerClaim(ctx, e.store, tx, project, issue.Key, role)
}

// rowWorker is the claim of the agent that works role's step, read from row, the one row of role
// the caller holds — the role's row now or the row an entry raises (enter), or the row where the
// task stands (phaseRowOn) — as record.WorkerClaimOfRow reads it: row.Claim where that row runs a
// step of the plan and names a claim of issue's project, the role's own token otherwise, so a row
// that runs a step but names none reads as the role's own claim's step rather than no worker's.
func rowWorker(issue record.Issue, role claim.Role, row record.PhaseRow) (claim.Token, error) {
	project, err := claim.ProjectToken(issue.Project)
	if err != nil {
		return "", err
	}
	return record.WorkerClaimOfRow(project, issue.Key, role, row)
}

// stepWorkerOf is the claim of the agent that works role's step at place of the task of w, the walk
// of issue's run, where roleRowIn found role's row there as row, found: record.StepWorkerAt under
// issue's project token, on w's steps.
func stepWorkerOf(issue record.Issue, w Walk, role claim.Role, row record.PhaseRow, place record.TaskPlace, found record.RowFound) (claim.Token, error) {
	project, err := claim.ProjectToken(issue.Project)
	if err != nil {
		return "", err
	}
	return record.StepWorkerAt(project, issue.Key, role, row, found, place, w.Steps)
}

// stepWorkers is one read of an issue's phases rows under its project token, what
// record.WorkerClaim reads of the issue: each reader that asks for the workers of several roles of
// one issue, or for a role's worker and its row, in one fact, reads the rows once under the fact
// lock (the ready of a claim, claimReady, hands its read to each reader of it).
type stepWorkers struct {
	issue   string
	project string
	rows    []record.PhaseRow
}

// workersOf reads issue's phases rows in tx (stepWorkers), failing as record.ReadWorkerClaim fails.
func (e *Engine) workersOf(ctx context.Context, tx pgx.Tx, issue record.Issue) (stepWorkers, error) {
	return readStepWorkers(ctx, e.store, tx, issue)
}

// readStepWorkers is Engine.workersOf through phases, for a reader with no engine (askAgain's
// from the daemon's executor, MergeForwardAskEnded).
func readStepWorkers(ctx context.Context, phases record.PhaseReader, tx pgx.Tx, issue record.Issue) (stepWorkers, error) {
	project, err := claim.ProjectToken(issue.Project)
	if err != nil {
		return stepWorkers{}, err
	}
	rows, err := phases.Phases(ctx, tx, issue.Key)
	if err != nil {
		return stepWorkers{}, fmt.Errorf("read the phases rows of %s: %w", issue.Key, err)
	}
	return stepWorkers{issue: issue.Key, project: project, rows: rows}, nil
}

// of is the claim of the worker on role's step (record.WorkerClaim over the rows read).
func (w stepWorkers) of(role claim.Role) (claim.Token, error) {
	return record.WorkerClaim(w.project, w.issue, role, w.rows)
}

// issueForBranch is the issue whose branch branch is (claim.BranchIssue): the issue's own branch
// (claim.IssueBranch) and each task's branch (claim.TaskBranch) are the issue's, whether or not a
// task of its plan holds that branch now, which pullRequestOpened judges. It answers the issue
// when it is recorded on repo, as its record keeps GitHub's spelling (record.Issue.GitHubRepo),
// compared as sameRepository compares two names — without case, as GitHub compares names, and a
// configured rename's two names as one repository: a pull request on legion/<KEY> or
// legion/<KEY>.<slug> in another repository is never <KEY>'s.
func (e *Engine) issueForBranch(ctx context.Context, tx pgx.Tx, repo, branch string) (*record.Issue, error) {
	key, ok := claim.BranchIssue(branch)
	if !ok {
		return nil, nil
	}
	issue, err := e.store.Issue(ctx, tx, key)
	if err != nil || issue == nil || !e.sameRepository(issue.GitHubRepo, repo) {
		return nil, err
	}
	return issue, nil
}

// pullRequest is the recorded pull request number of repo, when its issue is recorded on repo.
// The read is made under the name the fact carries and then, when it finds nothing, under the
// other name of the pair that names it (pullRequestUnder): a record keeps the repository it was
// written under until the daemon's one-time rename pass writes the pair's `to` over it, so a pull
// request already open when its repository was transferred is recorded under the name it moved
// from while every event after names the one it moved to. A deployment that configures no rename
// makes exactly the one query it always made; a configured one makes the second only when the
// first finds nothing, which is the common case — an event of a pull request this daemon does not
// record at all.
func (e *Engine) pullRequest(ctx context.Context, tx pgx.Tx, repo string, number int) (*record.PullRequest, error) {
	return e.pullRequestUnder(ctx, tx, repo, func(name string) (*record.PullRequest, error) {
		return e.store.PullRequestByNumber(ctx, tx, name, number)
	})
}

// pullRequestByBranch is the recorded pull request of repo on branch, when its issue is recorded
// on repo. It reads under the same names as pullRequest, in the same order and for the same
// reason.
func (e *Engine) pullRequestByBranch(ctx context.Context, tx pgx.Tx, repo, branch string) (*record.PullRequest, error) {
	return e.pullRequestUnder(ctx, tx, repo, func(name string) (*record.PullRequest, error) {
		return e.store.PullRequestByBranch(ctx, tx, name, branch)
	})
}

// pullRequestRow and pullRequestRowByBranch are what pullRequest and pullRequestByBranch answer,
// read under the same names and owned by the same rule, as the pull request's row alone
// (record.Store.PullRequestRowByNumber, PullRequestRowByBranch): with none of what it remembers of
// its settled heads, for a fact's handling that never writes the record back and reads neither
// its SettledHeads nor its head run's Settled.
func (e *Engine) pullRequestRow(ctx context.Context, tx pgx.Tx, repo string, number int) (*record.PullRequest, error) {
	return e.pullRequestUnder(ctx, tx, repo, func(name string) (*record.PullRequest, error) {
		return e.store.PullRequestRowByNumber(ctx, tx, name, number)
	})
}

func (e *Engine) pullRequestRowByBranch(ctx context.Context, tx pgx.Tx, repo, branch string) (*record.PullRequest, error) {
	return e.pullRequestUnder(ctx, tx, repo, func(name string) (*record.PullRequest, error) {
		return e.store.PullRequestRowByBranch(ctx, tx, name, branch)
	})
}

// pullRequestUnder is the pull request read finds under repo and then, when it finds nothing,
// under the other name of the pair that names repo (ghrepo.Under), when its issue is recorded on
// repo (ownPullRequest).
func (e *Engine) pullRequestUnder(ctx context.Context, tx pgx.Tx, repo string, read func(name string) (*record.PullRequest, error)) (*record.PullRequest, error) {
	pr, err := ghrepo.Under(e.cfg.RepositoryRenames, repo, read)
	if err != nil || pr == nil {
		return nil, err
	}
	return e.ownPullRequest(ctx, tx, pr, repo)
}

// ownPullRequest is pr when the issue it is recorded for is recorded on repo, as its record keeps
// GitHub's spelling and sameRepository compares it, and nil otherwise: a GitHub fact applies to an
// issue only when it names the issue's repository.
func (e *Engine) ownPullRequest(ctx context.Context, tx pgx.Tx, pr *record.PullRequest, repo string) (*record.PullRequest, error) {
	issue, err := e.store.Issue(ctx, tx, pr.Issue)
	if err != nil || issue == nil || !e.sameRepository(issue.GitHubRepo, repo) {
		return nil, err
	}
	return pr, nil
}

// treeMembers is every issue of root's tree, the root included, read by tree (record.Store.TreeIssues),
// never from the project's whole record.
func (e *Engine) treeMembers(ctx context.Context, tx pgx.Tx, root record.Issue) ([]record.Issue, error) {
	return e.store.TreeIssues(ctx, tx, root.Tree)
}
